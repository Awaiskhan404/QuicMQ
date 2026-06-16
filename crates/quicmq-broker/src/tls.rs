//! TLS setup for the QUIC endpoint.
//!
//! In development the broker generates a self-signed certificate for
//! `localhost` at startup. Production deployments load a real certificate and
//! key from disk via [`CertificateConfig::Files`].

use std::sync::Arc;

use quinn::crypto::rustls::QuicServerConfig;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};

use crate::config::CertificateConfig;
use crate::error::BrokerError;

/// The ALPN protocol identifier negotiated by quicmq endpoints.
///
/// Both broker and client must advertise this for the QUIC handshake to
/// succeed.
pub const ALPN: &[u8] = b"quicmq/1";

/// Builds a quinn [`ServerConfig`](quinn::ServerConfig) from the broker's
/// [`CertificateConfig`].
pub fn server_config(cert_config: &CertificateConfig) -> Result<quinn::ServerConfig, BrokerError> {
    let (chain, key) = match cert_config {
        CertificateConfig::SelfSigned => self_signed()?,
        CertificateConfig::Files {
            cert_path,
            key_path,
        } => load_from_files(cert_path, key_path)?,
    };

    let mut crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|e| BrokerError::Tls(format!("invalid certificate or key: {e}")))?;
    crypto.alpn_protocols = vec![ALPN.to_vec()];

    let quic_crypto = QuicServerConfig::try_from(crypto)
        .map_err(|e| BrokerError::Tls(format!("failed to build QUIC crypto: {e}")))?;
    Ok(quinn::ServerConfig::with_crypto(Arc::new(quic_crypto)))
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
