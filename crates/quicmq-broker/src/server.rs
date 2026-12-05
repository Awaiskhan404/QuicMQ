//! The [`Broker`]: binds the QUIC endpoint (and optional WebSocket listener)
//! and accepts connections.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use quinn::Endpoint;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, info, warn};

use crate::auth::Authenticator;
use crate::config::{BrokerConfig, WebSocketTls};
use crate::connection::{BrokerContext, ConnectionHandler};
use crate::control::ConnectionRegistry;
use crate::delivery::DeliveryClassResolver;
use crate::error::BrokerError;
use crate::handle::BrokerHandle;
use crate::hooks::{AllowAll, Hooks};
use crate::rate_limit::PublishLimiter;
use crate::registry::Registry;
use crate::tls;
use crate::websocket::WsListener;

/// How long [`Broker::run`] waits, after shutdown is requested, for in-flight
/// connection handlers to finish their teardown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// How often idle publish-limit buckets are dropped.
const LIMIT_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// A running quicmq broker.
///
/// Construct one with [`Broker::bind`], which opens the QUIC endpoint (and the
/// WebSocket listener, if configured) so the bound addresses are known, then
/// drive it with [`Broker::run`].
pub struct Broker {
    endpoint: Endpoint,
    websocket: Option<WsListener>,
    registry: Arc<Registry>,
    config: Arc<BrokerConfig>,
    cancel: CancellationToken,
    /// Every connection handler task, so shutdown can wait for them.
    tracker: TaskTracker,
    /// Verifies each connection's token; `None` admits every connection as
    /// the anonymous principal.
    authenticator: Option<Arc<dyn Authenticator>>,
    /// Lifecycle and authorization callbacks; [`AllowAll`] by default.
    hooks: Arc<dyn Hooks>,
    /// Live connections, shared with every [`BrokerHandle`].
    connections: Arc<ConnectionRegistry>,
    /// The token buckets of [`BrokerConfig::publish_limits`].
    publish_limits: Arc<PublishLimiter>,
}

impl Broker {
    /// Binds the QUIC endpoint described by `config` without yet accepting
    /// connections.
    ///
    /// Binding eagerly lets callers read [`Broker::local_addr`] — useful when
    /// the config requests an ephemeral port (`127.0.0.1:0`), as the test
    /// suite does.
    ///
    /// On startup the existing WAL under `config.wal_dir` is scanned so the
    /// message-id sequence resumes from one past the highest persisted id rather
    /// than resetting to `0` and colliding with replayed entries. This is async
    /// because that scan reads the WAL.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] if the TLS certificate cannot be built, a
    /// socket cannot be bound, or the WAL cannot be scanned.
    pub async fn bind(config: BrokerConfig) -> Result<Self, BrokerError> {
        let identity = tls::load_identity(&config.certificate)?;
        let server_config = tls::server_config(&identity)?;
        let endpoint = Endpoint::server(server_config, config.listen_addr).map_err(|source| {
            BrokerError::Bind {
                addr: config.listen_addr,
                source,
            }
        })?;

        let websocket = match &config.websocket {
            Some(ws) => {
                let listener = tokio::net::TcpListener::bind(ws.listen_addr)
                    .await
                    .map_err(|source| BrokerError::WebSocketBind {
                        addr: ws.listen_addr,
                        source,
                    })?;
                let acceptor = match ws.tls {
                    WebSocketTls::BrokerCertificate => Some(tls::websocket_acceptor(&identity)?),
                    WebSocketTls::Plain => None,
                };
                Some(WsListener {
                    listener,
                    acceptor,
                    config: ws.clone(),
                })
            }
            None => None,
        };

        // Resume the id sequence from the WAL so ids stay unique across restarts.
        let start_id = Registry::next_id_from_wal(&config.wal_dir).await?;

        // The registry's batched WAL writers attach to this token, so it must be
        // created before the registry rather than inline in the struct literal.
        let cancel = CancellationToken::new();
        let registry = Registry::new(
            config.priority_channel_capacity,
            config.wal_dir.clone(),
            config.max_segment_bytes,
            config.batch.clone(),
            cancel.clone(),
            start_id,
        )
        .with_ephemeral_capacity(config.ephemeral_queue_capacity)
        .with_metric_labels(config.metric_labels.clone());
        registry.set_resolver(Arc::new(config.delivery_classes.clone()));
        let registry = Arc::new(registry);
        let publish_limits = Arc::new(PublishLimiter::new(config.publish_limits.clone()));
        Ok(Self {
            endpoint,
            websocket,
            registry,
            config: Arc::new(config),
            cancel,
            tracker: TaskTracker::new(),
            authenticator: None,
            hooks: Arc::new(AllowAll),
            connections: Arc::new(ConnectionRegistry::default()),
            publish_limits,
        })
    }

    /// Returns an in-process handle for publishing and subscribing without a
    /// network connection.
    ///
    /// Available as soon as the broker is bound — before [`run`](Self::run) —
    /// so hooks constructed afterwards can hold one. In-process operations are
    /// trusted and bypass authentication and hooks; see [`BrokerHandle`].
    pub fn handle(&self) -> BrokerHandle {
        BrokerHandle::new(
            Arc::clone(&self.registry),
            Arc::clone(&self.config),
            self.cancel.clone(),
            Arc::clone(&self.connections),
        )
    }

    /// Decides each topic's [`DeliveryClass`](crate::DeliveryClass) with
    /// `resolver` instead of [`BrokerConfig::delivery_classes`].
    ///
    /// A topic's class is resolved once, when the broker first sees the topic,
    /// so install the resolver before [`run`](Self::run) and before any
    /// in-process use of the broker.
    pub fn with_delivery_class_resolver(self, resolver: Arc<dyn DeliveryClassResolver>) -> Self {
        self.registry.set_resolver(resolver);
        self
    }

    /// Installs lifecycle and authorization hooks for network connections,
    /// replacing the default [`AllowAll`]. Call before [`run`](Self::run).
    ///
    /// See [`Hooks`] for when each callback runs.
    pub fn with_hooks(mut self, hooks: Arc<dyn Hooks>) -> Self {
        self.hooks = hooks;
        self
    }

    /// Requires every connection to authenticate with `authenticator`.
    ///
    /// Once set, the first frame on each connection (QUIC or WebSocket) must
    /// be `AUTH` and be accepted within [`BrokerConfig::auth_timeout`];
    /// otherwise the client receives an `AUTHENTICATION_FAILED` error and the
    /// connection is closed. Call before [`run`](Self::run).
    pub fn with_authenticator(mut self, authenticator: Arc<dyn Authenticator>) -> Self {
        self.authenticator = Some(authenticator);
        self
    }

    /// Returns the address the endpoint is actually bound to.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError::Tls`] only if the endpoint has no local address,
    /// which should not happen for a successfully bound server.
    pub fn local_addr(&self) -> Result<SocketAddr, BrokerError> {
        self.endpoint
            .local_addr()
            .map_err(|e| BrokerError::Tls(format!("endpoint has no local address: {e}")))
    }

    /// Returns the address the WebSocket listener is bound to, or `None` when
    /// no WebSocket listener is configured.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError::WebSocketBind`] only if the bound listener has
    /// no local address, which should not happen.
    pub fn local_websocket_addr(&self) -> Result<Option<SocketAddr>, BrokerError> {
        match &self.websocket {
            Some(ws) => {
                ws.listener
                    .local_addr()
                    .map(Some)
                    .map_err(|source| BrokerError::WebSocketBind {
                        addr: ws.config.listen_addr,
                        source,
                    })
            }
            None => Ok(None),
        }
    }

    /// Returns a handle that, when cancelled, triggers graceful shutdown.
    ///
    /// Cloning the token is cheap; call `.cancel()` on the clone from anywhere
    /// to stop the broker's [`run`](Self::run) loop.
    pub fn shutdown_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Accepts connections until the shutdown token is cancelled.
    ///
    /// Each accepted connection is handled in its own task. On shutdown the
    /// loop stops accepting, signals in-flight handlers via their child tokens,
    /// closes the endpoint, and waits (bounded) for every handler to finish its
    /// teardown before returning.
    ///
    /// # Errors
    ///
    /// Returns [`BrokerError`] only for unrecoverable endpoint failures.
    /// Per-connection errors are handled inside the connection tasks and never
    /// bubble up here.
    pub async fn run(mut self) -> Result<(), BrokerError> {
        let local = self.local_addr()?;
        info!(%local, "broker listening");

        // Everything a connection handler needs, fixed from here on.
        let ctx = Arc::new(BrokerContext {
            registry: Arc::clone(&self.registry),
            config: Arc::clone(&self.config),
            authenticator: self.authenticator.clone(),
            hooks: Arc::clone(&self.hooks),
            connections: Arc::clone(&self.connections),
            publish_limits: Arc::clone(&self.publish_limits),
        });

        // Idle publish-limit buckets carry no state; drop them now and then.
        let sweeper = (!self.publish_limits.is_empty()).then(|| {
            let limits = Arc::clone(&self.publish_limits);
            let cancel = self.cancel.child_token();
            tokio::spawn(async move {
                let mut tick = tokio::time::interval(LIMIT_SWEEP_INTERVAL);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    tokio::select! {
                        _ = tick.tick() => limits.sweep(),
                        _ = cancel.cancelled() => return,
                    }
                }
            })
        });

        let websocket_task = match self.websocket.take() {
            Some(ws) => Some(self.spawn_websocket_listener(ws, Arc::clone(&ctx))?),
            None => None,
        };

        // Start the Prometheus scrape endpoint if configured. The recorder is
        // installed here (process-global, once) and the endpoint runs in its own
        // task cancelled by the broker's shutdown token. A bind failure on the
        // metrics port is fatal: the operator asked for metrics, so failing to
        // serve them should not be silent.
        let metrics_task = match self.config.metrics_addr {
            Some(addr) => {
                let handle = crate::metrics::install_recorder()?;
                let cancel = self.cancel.child_token();
                Some(tokio::spawn(async move {
                    if let Err(e) = crate::metrics::serve(addr, handle, cancel).await {
                        tracing::error!(error = %e, "metrics endpoint stopped with error");
                    }
                }))
            }
            None => {
                crate::metrics::log_disabled();
                None
            }
        };

        loop {
            tokio::select! {
                incoming = self.endpoint.accept() => {
                    match incoming {
                        Some(incoming) => self.spawn_connection(incoming, Arc::clone(&ctx)),
                        // `None` means the endpoint was closed.
                        None => break,
                    }
                }
                _ = self.cancel.cancelled() => {
                    debug!("shutdown requested; halting accept loop");
                    break;
                }
            }
        }

        // Let in-flight connections finish first: each handler observes its
        // child token, tells its client (GOAWAY or ERROR), flushes, and
        // closes its own connection. Only then is the QUIC endpoint closed,
        // which would otherwise cut those final frames off.
        if let Some(task) = websocket_task {
            let _ = task.await;
        }
        self.tracker.close();
        if tokio::time::timeout(SHUTDOWN_GRACE, self.tracker.wait())
            .await
            .is_err()
        {
            warn!(
                remaining = self.tracker.len(),
                "connection handlers still running after shutdown grace period"
            );
        }
        self.endpoint.close(0u32.into(), b"broker shutting down");
        self.endpoint.wait_idle().await;

        // The metrics endpoint shares the broker's cancellation token, so the
        // `wait_idle` above has already signalled it to stop; await its task so
        // shutdown is clean. A JoinError is not actionable here.
        if let Some(task) = metrics_task {
            let _ = task.await;
        }
        if let Some(task) = sweeper {
            let _ = task.await;
        }

        info!("broker stopped");
        Ok(())
    }

    /// Spawns a task that completes the handshake and serves one connection.
    fn spawn_connection(&self, incoming: quinn::Incoming, ctx: Arc<BrokerContext>) {
        let cancel = self.cancel.child_token();

        // Each connection is independent and self-contained. Its lifetime is
        // bounded by the client and by `cancel`; the tracker lets shutdown wait
        // for it without retaining a JoinHandle per connection.
        self.tracker.spawn(async move {
            let connection = match incoming.await {
                Ok(connection) => connection,
                Err(e) => {
                    debug!(error = %e, "handshake failed");
                    return;
                }
            };
            ConnectionHandler::new(ctx, cancel)
                .run_quic(connection)
                .await;
        });
    }

    /// Starts the WebSocket accept loop as its own task.
    fn spawn_websocket_listener(
        &self,
        ws: WsListener,
        ctx: Arc<BrokerContext>,
    ) -> Result<tokio::task::JoinHandle<()>, BrokerError> {
        let addr = ws
            .listener
            .local_addr()
            .map_err(|source| BrokerError::WebSocketBind {
                addr: ws.config.listen_addr,
                source,
            })?;
        let scheme = match ws.acceptor {
            Some(_) => "wss",
            None => "ws",
        };
        info!(%addr, scheme, "websocket listener started");

        let cancel = self.cancel.clone();
        let WsListener {
            listener,
            acceptor,
            config: ws_config,
        } = ws;
        Ok(tokio::spawn(crate::websocket::accept_loop(
            listener,
            self.tracker.clone(),
            cancel.clone(),
            move |stream, peer| {
                ConnectionHandler::new(Arc::clone(&ctx), cancel.child_token()).run_websocket(
                    stream,
                    peer,
                    ws_config.clone(),
                    acceptor.clone(),
                )
            },
        )))
    }
}
