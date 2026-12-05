//! Connection authentication: turning a client token into a `Principal`.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use uuid::Uuid;

use crate::transport::TransportKind;

/// What kind of party a [`Principal`] represents.
///
/// The broker itself attaches no meaning to the kind beyond
/// [`PrincipalKind::Anonymous`]; it exists so an embedder's policy can treat,
/// for example, end users and backend services differently.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PrincipalKind {
    /// A connection to a broker with no authenticator configured.
    Anonymous,
    /// An end user, or a device acting for one.
    User,
    /// A backend service or other machine identity.
    Service,
    /// An embedder-defined kind.
    Other(Arc<str>),
}

/// The authenticated identity a connection is bound to for its lifetime.
///
/// Cheap to clone: the id and attributes are reference-counted.
#[derive(Clone, PartialEq, Eq)]
pub struct Principal {
    id: Arc<str>,
    kind: PrincipalKind,
    attributes: Arc<BTreeMap<String, String>>,
}

impl Principal {
    /// The id of [`Principal::anonymous`].
    pub const ANONYMOUS_ID: &'static str = "anonymous";

    /// Creates a principal with a stable `id` and a `kind`.
    ///
    /// The id is what the broker reports to the client in `AUTH_OK` and what
    /// hooks typically key policy on; it should be stable for the same party
    /// across connections.
    pub fn new(id: impl Into<String>, kind: PrincipalKind) -> Self {
        Self {
            id: Arc::from(id.into()),
            kind,
            attributes: Arc::new(BTreeMap::new()),
        }
    }

    /// Shorthand for `Principal::new(id, PrincipalKind::User)`.
    pub fn user(id: impl Into<String>) -> Self {
        Self::new(id, PrincipalKind::User)
    }

    /// Shorthand for `Principal::new(id, PrincipalKind::Service)`.
    pub fn service(id: impl Into<String>) -> Self {
        Self::new(id, PrincipalKind::Service)
    }

    /// The principal every connection is bound to when the broker has no
    /// authenticator.
    pub fn anonymous() -> Self {
        Self::new(Self::ANONYMOUS_ID, PrincipalKind::Anonymous)
    }

    /// Adds a free-form attribute (for example a tenant or a role), replacing
    /// any previous value for `key`.
    pub fn with_attribute(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        Arc::make_mut(&mut self.attributes).insert(key.into(), value.into());
        self
    }

    /// The principal's stable id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The id as the shared string the principal holds (cloning it is a
    /// reference-count bump).
    pub(crate) fn shared_id(&self) -> &Arc<str> {
        &self.id
    }

    /// The principal's kind.
    pub fn kind(&self) -> &PrincipalKind {
        &self.kind
    }

    /// Returns `true` for [`Principal::anonymous`]-kind principals.
    pub fn is_anonymous(&self) -> bool {
        self.kind == PrincipalKind::Anonymous
    }

    /// Returns the value of attribute `key`, if set.
    pub fn attribute(&self, key: &str) -> Option<&str> {
        self.attributes.get(key).map(String::as_str)
    }

    /// Returns every attribute, ordered by key.
    pub fn attributes(&self) -> &BTreeMap<String, String> {
        &self.attributes
    }
}

impl fmt::Debug for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Principal")
            .field("id", &&*self.id)
            .field("kind", &self.kind)
            .field("attributes", &*self.attributes)
            .finish()
    }
}

/// Facts about a connection, passed to the [`Authenticator`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ConnectionInfo {
    /// A unique id for this connection, also used as the `connection_id`
    /// tracing field and the `subscriber_id` metric label.
    pub id: Uuid,
    /// The transport the client connected over.
    pub transport: TransportKind,
    /// The client's address as seen by the broker. Behind a proxy this is the
    /// proxy's address.
    pub remote_addr: SocketAddr,
}

impl ConnectionInfo {
    /// Builds a `ConnectionInfo`. The broker constructs these itself; this is
    /// public so embedders can unit-test their authenticators and hooks.
    pub fn new(id: Uuid, transport: TransportKind, remote_addr: SocketAddr) -> Self {
        Self {
            id,
            transport,
            remote_addr,
        }
    }
}

/// Why an [`Authenticator`] rejected a token.
///
/// The reason is sent to the client in the `ERROR` frame, so it must not
/// contain secrets or internal details.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{reason}")]
pub struct AuthError {
    reason: String,
}

impl AuthError {
    /// Creates a rejection with a client-visible `reason`.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// The client-visible reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Verifies a connection's token and decides who the connection is.
///
/// When a broker is given an [`Authenticator`] (see
/// [`Broker::with_authenticator`](crate::Broker::with_authenticator)), the first
/// frame on every connection must be `AUTH`, carrying an opaque token, and it
/// must arrive within [`BrokerConfig::auth_timeout`](crate::BrokerConfig). The
/// broker passes the token to the authenticator; on success the connection is
/// bound to the returned principal for its whole lifetime and the broker
/// replies `AUTH_OK`. Anything else — a different first frame, a rejected
/// token, a timeout — earns an `ERROR` with code `AUTHENTICATION_FAILED`, after
/// which the broker closes the connection.
///
/// Without an authenticator every connection is bound to
/// [`Principal::anonymous`] and no `AUTH` frame is required.
///
/// Called once per connection, with the payload of its `AUTH` frame. The
/// broker bounds the call by
/// [`BrokerConfig::auth_timeout`](crate::BrokerConfig) (together with the wait
/// for the frame itself), so an implementation that blocks too long simply
/// fails the connection. The token's size is capped by
/// [`BrokerConfig::max_auth_token_bytes`](crate::BrokerConfig) before this is
/// called.
///
/// Implement it with [`async_trait`](crate::async_trait):
///
/// ```
/// use quicmq_broker::{async_trait, AuthError, Authenticator, ConnectionInfo, Principal};
///
/// struct SharedSecret;
///
/// #[async_trait]
/// impl Authenticator for SharedSecret {
///     async fn authenticate(
///         &self,
///         token: &[u8],
///         _connection: &ConnectionInfo,
///     ) -> Result<Principal, AuthError> {
///         match token {
///             b"letmein" => Ok(Principal::service("ops")),
///             _ => Err(AuthError::new("unknown token")),
///         }
///     }
/// }
/// ```
#[async_trait]
pub trait Authenticator: Send + Sync + 'static {
    /// Returns the principal `token` identifies, or why it is rejected.
    async fn authenticate(
        &self,
        token: &[u8],
        connection: &ConnectionInfo,
    ) -> Result<Principal, AuthError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn principal_accessors_and_attributes() {
        let p = Principal::user("u-1")
            .with_attribute("tenant", "t9")
            .with_attribute("tenant", "t10");
        assert_eq!(p.id(), "u-1");
        assert_eq!(p.kind(), &PrincipalKind::User);
        assert_eq!(p.attribute("tenant"), Some("t10"));
        assert_eq!(p.attribute("missing"), None);
        assert_eq!(p.attributes().len(), 1);
        assert!(!p.is_anonymous());
    }

    #[test]
    fn anonymous_principal() {
        let p = Principal::anonymous();
        assert_eq!(p.id(), Principal::ANONYMOUS_ID);
        assert!(p.is_anonymous());
    }

    #[test]
    fn cloned_principals_share_attributes_until_modified() {
        let a = Principal::service("svc").with_attribute("role", "x");
        let b = a.clone().with_attribute("role", "y");
        assert_eq!(a.attribute("role"), Some("x"));
        assert_eq!(b.attribute("role"), Some("y"));
    }

    #[test]
    fn auth_error_carries_its_reason() {
        let e = AuthError::new("expired");
        assert_eq!(e.reason(), "expired");
        assert_eq!(e.to_string(), "expired");
    }
}
