//! Optional TLS listener for the RuChat server.
//!
//! When a TLS certificate + key are supplied, every accepted TCP connection is
//! upgraded to TLS before the WebSocket handshake happens.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use rustls::crypto::ring;
use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use rustls::server::ServerConfig;
use sha2::Digest;
use tokio_rustls::server::{Accept, TlsAcceptor};

/// Bound the TLS handshake time to prevent slowloris-style stalls.
pub const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// TLS listener backed by a PEM certificate + private key.
#[derive(Clone)]
pub struct TlsServer {
    pub(crate) acceptor: TlsAcceptor,
    cert: CertificateDer<'static>,
}

impl TlsServer {
    /// Load a PEM certificate + private key pair and build the TLS listener.
    pub fn load(cert_path: &Path, key_path: &Path) -> Result<Self> {
        let cert = CertificateDer::from_pem_file(cert_path)
            .context("failed to read the TLS certificate")?;
        let key = PrivateKeyDer::from_pem_file(key_path).context("failed to read the TLS key")?;

        let provider = Arc::new(ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS protocol versions")?
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key.clone_key())
            .context("failed to install the TLS certificate")?;

        let config = Arc::new(config);
        Ok(Self {
            acceptor: TlsAcceptor::from(config.clone()),
            cert,
        })
    }

    /// SHA-256 fingerprint (lowercase hex) of the leaf certificate.
    pub fn fingerprint(&self) -> String {
        hex::encode(sha2::Sha256::digest(&self.cert))
    }

    /// Perform the TLS handshake on `stream`.
    pub async fn accept(
        &self,
        stream: tokio::net::TcpStream,
    ) -> Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>> {
        let accept: Accept<tokio::net::TcpStream> = self.acceptor.accept(stream);
        accept.await.context("TLS handshake failed").map(|s| s)
    }
}
