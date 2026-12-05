//! Client configuration and TLS setup.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

use quinn::crypto::rustls::QuicClientConfig;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};

use crate::error::ClientError;

/// The unspecified local address, OS-chosen port, of `target`'s family.
fn local_bind_addr(target: &SocketAddr) -> SocketAddr {
    use std::net::{Ipv4Addr, Ipv6Addr};
    match target {
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    }
}

/// The ALPN protocol identifier; must match the broker's.
const ALPN: &[u8] = b"quicmq/1";

/// The default bound on [`QuicMQClient::connect`](crate::QuicMQClient::connect):
/// transport setup plus, when a token is configured, authentication.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// The default bound on waiting for the broker's reply to a request-scoped
/// operation ([`subscribe_with`](crate::QuicMQClient::subscribe_with),
/// [`unsubscribe`](crate::QuicMQClient::unsubscribe),
/// [`publish_acked`](crate::QuicMQClient::publish_acked)).
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

/// The default time a WebSocket client waits without receiving anything from
/// the broker before treating the connection as lost. The broker pings idle
/// WebSocket clients every 20 seconds by default.
pub const DEFAULT_WEBSOCKET_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Which transport a [`crate::QuicMQClient`] connects over.
///
/// Both carry the identical frame protocol and expose the identical client
/// API, so an application can fall back from QUIC to WebSocket (for example on
/// networks that block UDP) by changing only its [`ClientConfig`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// QUIC (the default): one control stream plus one stream per
    /// subscription, so a slow topic never delays another.
    #[default]
    Quic,
    /// A WebSocket (`wss://` or `ws://`) to the broker's WebSocket listener.
    /// All topics share the one connection.
    WebSocket(WebSocketOptions),
}

impl Transport {
    /// WebSocket over TLS (`wss://`) with default options.
    pub fn websocket() -> Self {
        Transport::WebSocket(WebSocketOptions::default())
    }
}

/// Options for [`Transport::WebSocket`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebSocketOptions {
    /// Use TLS (`wss://`). Defaults to `true`. Set `false` only for a broker
    /// listener deliberately configured for plain `ws://`, such as one behind a
    /// TLS-terminating proxy on a trusted network.
    pub tls: bool,
    /// The HTTP request path for the upgrade. Defaults to `/`. The broker
    /// accepts any path; a fronting proxy may route on it.
    pub path: String,
    /// How long to wait without any traffic from the broker before treating
    /// the connection as lost. Must exceed the broker's ping interval.
    pub idle_timeout: Duration,
}

impl Default for WebSocketOptions {
    fn default() -> Self {
        Self {
            tls: true,
            path: "/".to_string(),
            idle_timeout: DEFAULT_WEBSOCKET_IDLE_TIMEOUT,
        }
    }
}

/// An opaque authentication token. Its `Debug` output is redacted so a
/// logged [`ClientConfig`] never leaks credentials.
#[derive(Clone, PartialEq, Eq)]
struct AuthToken(Bytes);

impl std::fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AuthToken(<redacted {} bytes>)", self.0.len())
    }
}

/// Configuration for a [`crate::QuicMQClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// The broker's socket address: its QUIC endpoint, or its WebSocket
    /// listener when [`Transport::WebSocket`] is selected.
    pub server_addr: SocketAddr,
    /// The server name presented in the TLS SNI / certificate check (and the
    /// WebSocket `Host` header).
    server_name: String,
    /// Whether to accept any server certificate without verification.
    accept_any_cert: bool,
    /// The transport to connect over.
    transport: Transport,
    /// Bound on the whole of `connect`.
    connect_timeout: Duration,
    /// Credentials sent in an `AUTH` frame on connect, if any.
    auth_token: Option<AuthToken>,
    /// Bound on waiting for the reply to a request-scoped operation.
    request_timeout: Duration,
}

impl ClientConfig {
    /// Creates a client configuration for the given broker address.
    ///
    /// Certificate verification is enabled by default and the server name
    /// defaults to `localhost`. For local development against a self-signed
    /// broker, call [`danger_accept_any_certificate`](Self::danger_accept_any_certificate).
    pub fn new(server_addr: SocketAddr) -> Self {
        Self {
            server_addr,
            server_name: "localhost".to_string(),
            accept_any_cert: false,
            transport: Transport::Quic,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            auth_token: None,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
        }
    }

    /// Bounds the wait for the broker's reply to each request-scoped
    /// operation (`SUBSCRIBE_OK`, `UNSUBSCRIBE_OK`, `PUBLISH_OK` or the
    /// matching `ERROR`). Defaults to [`DEFAULT_REQUEST_TIMEOUT`].
    pub fn with_request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    /// Returns the request timeout.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// Sets the token sent to the broker on connect.
    ///
    /// With a token set, [`connect`](crate::QuicMQClient::connect) sends it as
    /// the connection's first frame (`AUTH`) and returns only once the broker
    /// has accepted it, or fails with
    /// [`ClientError::AuthenticationFailed`] if the broker rejects it. The
    /// token is opaque to quicmq; its format is whatever the broker's
    /// authenticator expects. It is never printed by `Debug`.
    pub fn with_auth_token(mut self, token: impl Into<Bytes>) -> Self {
        self.auth_token = Some(AuthToken(token.into()));
        self
    }

    /// Returns the configured authentication token, if any.
    pub fn auth_token(&self) -> Option<&Bytes> {
        self.auth_token.as_ref().map(|t| &t.0)
    }

    /// Selects the transport. The default is [`Transport::Quic`].
    ///
    /// `server_addr` must point at the matching broker listener: the QUIC
    /// endpoint for QUIC, the WebSocket listener for WebSocket.
    pub fn with_transport(mut self, transport: Transport) -> Self {
        self.transport = transport;
        self
    }

    /// Returns the selected transport.
    pub fn transport(&self) -> &Transport {
        &self.transport
    }

    /// Bounds the whole of [`connect`](crate::QuicMQClient::connect) —
    /// transport handshake and, when a token is set, authentication. Defaults
    /// to [`DEFAULT_CONNECT_TIMEOUT`].
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Returns the connect timeout.
    pub fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    /// Sets the server name used for the TLS certificate check and SNI.
    pub fn with_server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = name.into();
        self
    }

    /// Disables certificate verification.
    ///
    /// This accepts **any** certificate the broker presents, defeating the
    /// authentication TLS provides. It exists solely for local development
    /// against the self-signed certificate the broker generates at startup.
    /// Never enable this in production: use a broker certificate issued by a
    /// real CA and leave verification on.
    pub fn danger_accept_any_certificate(mut self) -> Self {
        self.accept_any_cert = true;
        self
    }

    /// Returns the configured server name.
    pub(crate) fn server_name(&self) -> &str {
        &self.server_name
    }

    /// Builds a configured quinn [`Endpoint`](quinn::Endpoint) bound to an
    /// ephemeral local address.
    pub(crate) fn build_endpoint(&self) -> Result<quinn::Endpoint, ClientError> {
        let crypto = self.rustls_config(ALPN)?;
        let quic_crypto = QuicClientConfig::try_from(crypto)
            .map_err(|e| ClientError::Tls(format!("failed to build QUIC crypto: {e}")))?;
        let client_config = quinn::ClientConfig::new(Arc::new(quic_crypto));

        // Bind to the unspecified local address of the broker's address
        // family, with an OS-chosen port, so IPv6 brokers are reachable too.
        let bind_addr = local_bind_addr(&self.server_addr);
        let mut endpoint =
            quinn::Endpoint::client(bind_addr).map_err(|e| ClientError::Endpoint(e.to_string()))?;
        endpoint.set_default_client_config(client_config);
        Ok(endpoint)
    }

    /// Builds the rustls client configuration, offering `alpn`.
    pub(crate) fn rustls_config(&self, alpn: &[u8]) -> Result<rustls::ClientConfig, ClientError> {
        let mut config = if self.accept_any_cert {
            rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
                .with_no_client_auth()
        } else {
            // Verify against the platform's native root store.
            let mut roots = rustls::RootCertStore::empty();
            let native = rustls_native_certs::load_native_certs();
            for cert in native.certs {
                // Skip certs the platform store can't parse rather than fail.
                let _ = roots.add(cert);
            }
            rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth()
        };
        config.alpn_protocols = vec![alpn.to_vec()];
        Ok(config)
    }
}

/// A certificate verifier that accepts any server certificate.
///
/// Used only when [`ClientConfig::danger_accept_any_certificate`] is set. It
/// asserts every verification call succeeds without inspecting the chain.
#[derive(Debug)]
struct AcceptAnyServerCert;

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        // Advertise the common schemes; the assertions above accept all of them.
        vec![
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::ED25519,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> ClientConfig {
        ClientConfig::new("127.0.0.1:4242".parse().expect("addr"))
    }

    #[test]
    fn binds_the_local_socket_in_the_broker_address_family() {
        let v4 = local_bind_addr(&"203.0.113.7:4242".parse().expect("addr"));
        assert!(v4.is_ipv4() && v4.ip().is_unspecified() && v4.port() == 0);
        let v6 = local_bind_addr(&"[2001:db8::1]:4242".parse().expect("addr"));
        assert!(v6.is_ipv6() && v6.ip().is_unspecified() && v6.port() == 0);
    }

    #[test]
    fn defaults_to_quic_without_a_token() {
        let config = config();
        assert_eq!(config.transport(), &Transport::Quic);
        assert!(config.auth_token().is_none());
        assert_eq!(config.connect_timeout(), DEFAULT_CONNECT_TIMEOUT);
    }

    #[test]
    fn auth_token_is_stored_and_redacted_in_debug_output() {
        let config = config().with_auth_token(Bytes::from_static(b"s3cret-token"));
        assert_eq!(
            config.auth_token(),
            Some(&Bytes::from_static(b"s3cret-token"))
        );
        let debug = format!("{config:?}");
        assert!(
            !debug.contains("s3cret"),
            "token leaked into Debug: {debug}"
        );
        assert!(debug.contains("redacted 12 bytes"));
    }

    #[test]
    fn websocket_transport_defaults_to_tls_on_root_path() {
        let config = config().with_transport(Transport::websocket());
        match config.transport() {
            Transport::WebSocket(options) => {
                assert!(options.tls);
                assert_eq!(options.path, "/");
                assert_eq!(options.idle_timeout, DEFAULT_WEBSOCKET_IDLE_TIMEOUT);
            }
            other => panic!("expected WebSocket, got {other:?}"),
        }
    }
}
