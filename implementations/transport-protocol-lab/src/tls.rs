//! Self-signed TLS 1.3 material and `quinn` endpoint/client configs (rustls 0.23, ring provider).
//!
//! Client configs build a real rustls `RootCertStore` containing the generated
//! self-signed certificate — tests and bench clients do NOT disable verification.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use quinn::rustls::{self, RootCertStore};
use quinn::VarInt;

/// Server certificate + QUIC server configuration pair.
pub struct ServerTls {
    /// Quinn server configuration (ALPN `h3`, 0-RTT enabled).
    pub server_config: quinn::ServerConfig,
    /// DER-encoded self-signed leaf certificate (add to client `RootCertStore`).
    pub cert_der: quinn::rustls::pki_types::CertificateDer<'static>,
    /// PEM-encoded certificate (usable by `curl --cacert`).
    pub cert_pem: String,
}

#[allow(deprecated)] // quinn default enables rustls-ring; avoiding aws-lc-rs dependency
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

fn transport_config() -> Arc<quinn::TransportConfig> {
    let mut t = quinn::TransportConfig::default();
    t.max_concurrent_bidi_streams(VarInt::from_u32(512));
    t.stream_receive_window(VarInt::from_u32(8 * 1024 * 1024));
    t.receive_window(VarInt::from_u32(32 * 1024 * 1024));
    Arc::new(t)
}

/// Generate a self-signed certificate for `localhost` (DNS SAN) and build server TLS config.
pub fn generate_server_tls() -> Result<ServerTls> {
    let generated = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .context("rcgen self-signed cert")?;
    let cert_der = generated.cert.der().clone();
    let cert_pem = generated.cert.pem();
    let key_der = quinn::rustls::pki_types::PrivateKeyDer::Pkcs8(
        quinn::rustls::pki_types::PrivatePkcs8KeyDer::from(generated.key_pair.serialize_der()),
    );

    let provider = ring_provider();
    let builder = rustls::ServerConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("rustls TLS1.3 versions")?;
    let mut tls = builder
        .with_no_client_auth()
        .with_single_cert(vec![cert_der.clone()], key_der)
        .context("rustls server cert chain")?;
    tls.alpn_protocols = vec![b"h3".to_vec()];
    // rustls permits 0-RTT only with stateful resumption (`!ticketer.enabled()`), backed
    // by its in-memory session cache. Keep the default `NeverProducesTickets` ticketer:
    // rustls then issues stateful session-ID tickets (`send_tls13_tickets = 2`) rather
    // than self-encrypted tickets. Enlarge the cache for repeated bench resumptions.
    tls.session_storage = rustls::server::ServerSessionMemoryCache::new(1024);
    // rustls requires QUIC max_early_data_size to be 0 or u32::MAX.
    tls.max_early_data_size = u32::MAX;

    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .context("QuicServerConfig conversion")?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    server_config.transport_config(transport_config());

    Ok(ServerTls {
        server_config,
        cert_der,
        cert_pem,
    })
}

/// Bind a server `quinn::Endpoint` on `addr` (use port `0` for an ephemeral loopback port).
pub fn server_endpoint(addr: SocketAddr) -> Result<(quinn::Endpoint, ServerTls)> {
    let tls = generate_server_tls()?;
    let endpoint = quinn::Endpoint::server(tls.server_config.clone(), addr)
        .context("binding quinn server endpoint")?;
    Ok((endpoint, tls))
}

/// Build a client `quinn::ClientConfig` trusting `cert_der` via `RootCertStore`.
///
/// `enable_early_data` turns on rustls early data so `Connecting::into_0rtt()` can
/// send HTTP/3 requests before the resumption handshake completes.
pub fn client_config(
    cert_der: &quinn::rustls::pki_types::CertificateDer<'static>,
    enable_early_data: bool,
) -> Result<quinn::ClientConfig> {
    let tls = client_tls_config(cert_der, enable_early_data)?;
    let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .context("QuicClientConfig conversion")?;
    let mut cfg = quinn::ClientConfig::new(Arc::new(crypto));
    cfg.transport_config(transport_config());
    Ok(cfg)
}

/// Build the underlying rustls `ClientConfig` (ALPN `h3`, `RootCertStore` trust root,
/// early data flag) before wrapping in a `quinn::ClientConfig`.
pub fn client_tls_config(
    cert_der: &quinn::rustls::pki_types::CertificateDer<'static>,
    enable_early_data: bool,
) -> Result<quinn::rustls::ClientConfig> {
    let mut roots = RootCertStore::empty();
    roots.add(cert_der.clone()).context("adding root cert")?;
    let provider = ring_provider();
    let builder = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("rustls TLS1.3 versions")?;
    let mut tls = builder.with_root_certificates(roots).with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    tls.enable_early_data = enable_early_data;

    Ok(tls)
}

/// Create a client `quinn::Endpoint` bound to `bind_addr` with a configured trust root.
pub fn client_endpoint(
    bind_addr: SocketAddr,
    cert_der: &quinn::rustls::pki_types::CertificateDer<'static>,
    enable_early_data: bool,
) -> Result<quinn::Endpoint> {
    let mut endpoint = quinn::Endpoint::client(bind_addr).context("binding quinn client")?;
    endpoint.set_default_client_config(client_config(cert_der, enable_early_data)?);
    Ok(endpoint)
}
