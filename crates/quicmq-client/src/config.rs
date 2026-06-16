//! Client configuration and TLS setup.

use std::net::SocketAddr;
use std::sync::Arc;

use quinn::crypto::rustls::QuicClientConfig;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};

use crate::error::ClientError;

/// The ALPN protocol identifier; must match the broker's.
const ALPN: &[u8] = b"quicmq/1";

/// Configuration for a [`crate::QuicMQClient`].
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// The broker's socket address.
    pub server_addr: SocketAddr,
    /// The server name presented in the TLS SNI / certificate check.
    server_name: String,
    /// Whether to accept any server certificate without verification.
    accept_any_cert: bool,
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
        }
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
        let crypto = self.rustls_config()?;
        let quic_crypto = QuicClientConfig::try_from(crypto)
            .map_err(|e| ClientError::Tls(format!("failed to build QUIC crypto: {e}")))?;
        let client_config = quinn::ClientConfig::new(Arc::new(quic_crypto));

        // Bind to an unspecified local IPv4 address with an OS-chosen port.
        let bind_addr: SocketAddr = "0.0.0.0:0"
            .parse()
            .map_err(|e| ClientError::Endpoint(format!("invalid bind address: {e}")))?;
        let mut endpoint =
            quinn::Endpoint::client(bind_addr).map_err(|e| ClientError::Endpoint(e.to_string()))?;
        endpoint.set_default_client_config(client_config);
        Ok(endpoint)
    }

    /// Builds the rustls client configuration.
    fn rustls_config(&self) -> Result<rustls::ClientConfig, ClientError> {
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
        config.alpn_protocols = vec![ALPN.to_vec()];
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
