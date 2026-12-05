//! TLS setup for the QUIC endpoint and the optional `wss://` listener.
//!
//! In development the broker generates a self-signed certificate for
//! `localhost` at startup. Production deployments load a real certificate and
//! key from disk via [`CertificateConfig::Files`]. The certificate is loaded
//! (or generated) once, so both listeners present the same identity.

use std::sync::Arc;
use std::time::Duration;

use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::config::CertificateConfig;
use crate::error::BrokerError;

/// The ALPN protocol identifier negotiated by quicmq endpoints.
///
/// Both broker and client must advertise this for the QUIC handshake to
/// succeed.
pub const ALPN: &[u8] = b"quicmq/1";

/// How long a connection may be idle before QUIC tears it down.
///
/// Five minutes gives a truly dead connection time to be reaped while keeping a
/// quiet-but-live subscriber connected. Paired with [`KEEP_ALIVE_INTERVAL`],
/// which sends transport-level keepalives well within this window.
const MAX_IDLE_TIMEOUT: Duration = Duration::from_secs(300);

/// How often QUIC sends a transport-level keepalive on an otherwise idle
/// connection. Must be comfortably below [`MAX_IDLE_TIMEOUT`].
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(20);

/// The ALPN protocol identifier offered on the `wss://` listener.
const WEBSOCKET_ALPN: &[u8] = b"http/1.1";

/// The broker's certificate chain and private key.
pub struct Identity {
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

/// Loads or generates the broker identity described by `cert_config`.
pub fn load_identity(cert_config: &CertificateConfig) -> Result<Identity, BrokerError> {
    let (chain, key) = match cert_config {
        CertificateConfig::SelfSigned => self_signed()?,
        CertificateConfig::Files {
            cert_path,
            key_path,
        } => load_from_files(cert_path, key_path)?,
    };
    Ok(Identity { chain, key })
}

/// Builds the rustls server config for the `wss://` listener from `identity`.
pub fn websocket_acceptor(identity: &Identity) -> Result<tokio_rustls::TlsAcceptor, BrokerError> {
    let mut crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(identity.chain.clone(), identity.key.clone_key())
        .map_err(|e| BrokerError::Tls(format!("invalid certificate or key: {e}")))?;
    crypto.alpn_protocols = vec![WEBSOCKET_ALPN.to_vec()];
    Ok(tokio_rustls::TlsAcceptor::from(Arc::new(crypto)))
}

/// Builds a quinn [`ServerConfig`](quinn::ServerConfig) from `identity`.
pub fn server_config(identity: &Identity) -> Result<quinn::ServerConfig, BrokerError> {
    let mut crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(identity.chain.clone(), identity.key.clone_key())
        .map_err(|e| BrokerError::Tls(format!("invalid certificate or key: {e}")))?;
    crypto.alpn_protocols = vec![ALPN.to_vec()];

    let quic_crypto = QuicServerConfig::try_from(crypto)
        .map_err(|e| BrokerError::Tls(format!("failed to build QUIC crypto: {e}")))?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_crypto));

    // Keep idle subscriber connections alive: a 5-minute idle ceiling for truly
    // dead peers, with transport-level keepalives every 20s so a quiet but live
    // connection never trips the timeout.
    let mut transport_config = quinn::TransportConfig::default();
    // `MAX_IDLE_TIMEOUT` is a fixed valid constant, so converting it to quinn's
    // `IdleTimeout` cannot fail; the expect documents that invariant.
    transport_config.max_idle_timeout(Some(
        MAX_IDLE_TIMEOUT
            .try_into()
            .expect("300s is a valid idle timeout"),
    ));
    transport_config.keep_alive_interval(Some(KEEP_ALIVE_INTERVAL));
    server_config.transport_config(Arc::new(transport_config));

    Ok(server_config)
}

/// Generates a self-signed certificate for `localhost`.
fn self_signed() -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), BrokerError> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .map_err(|e| BrokerError::Tls(format!("failed to generate self-signed cert: {e}")))?;

    let cert_der = CertificateDer::from(cert.cert);
    let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));
    Ok((vec![cert_der], key_der))
}

/// Loads a PEM certificate chain and private key from disk.
fn load_from_files(
    cert_path: &std::path::Path,
    key_path: &std::path::Path,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), BrokerError> {
    let cert_pem = std::fs::read(cert_path).map_err(|source| BrokerError::CertIo {
        path: cert_path.display().to_string(),
        source,
    })?;
    let key_pem = std::fs::read(key_path).map_err(|source| BrokerError::CertIo {
        path: key_path.display().to_string(),
        source,
    })?;

    let chain = rustls_pemfile::certs(&mut cert_pem.as_slice())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| BrokerError::Tls(format!("failed to parse certificate chain: {e}")))?;
    if chain.is_empty() {
        return Err(BrokerError::Tls(
            "certificate file contained no certificates".into(),
        ));
    }

    let key = rustls_pemfile::private_key(&mut key_pem.as_slice())
        .map_err(|e| BrokerError::Tls(format!("failed to parse private key: {e}")))?
        .ok_or_else(|| BrokerError::Tls("key file contained no private key".into()))?;

    Ok((chain, key))
}
