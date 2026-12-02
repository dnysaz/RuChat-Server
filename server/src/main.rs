//! RuChat server binary — run this on the VPS.

use anyhow::{bail, Context, Result};
use clap::Parser;
use ruchat_server::tls::TlsServer;
use ruchat_server::{serve, ServerConfig};
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;
use tokio::net::TcpListener;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(name = "ruchat-server", version, about = "RuChat server (WebSocket + API key)")]
struct Args {
    /// Bind address. Use 0.0.0.0:PORT to make it reachable from the internet.
    #[arg(short = 'l', long, default_value = "0.0.0.0:9001")]
    addr: String,

    /// File where the API key is stored. Created automatically if missing.
    #[arg(short = 'k', long, default_value = "ruchat-api.key")]
    key_file: std::path::PathBuf,

    /// Use an API key from an argument/env instead of reading the key file.
    #[arg(short = 'a', long, env = "RUCHAT_API_KEY")]
    api_key: Option<String>,

    /// Generate a new API key (overwrites the file) and exit.
    #[arg(long)]
    new_key: bool,

    /// Print the active API key and exit.
    #[arg(long)]
    show_key: bool,

    /// Maximum number of online clients. 0 = unlimited.
    #[arg(long, default_value_t = 0)]
    max_clients: usize,

    /// Disconnect clients idle for N seconds. 0 = disabled.
    #[arg(long, default_value_t = 300)]
    idle_timeout: u64,

    /// Path to the TLS certificate (PEM). Requires --tls-key.
    #[arg(long)]
    tls_cert: Option<PathBuf>,

    /// Path to the TLS private key (PEM). Requires --tls-cert.
    #[arg(long)]
    tls_key: Option<PathBuf>,

    /// Print the TLS certificate SHA-256 fingerprint and exit.
    #[arg(long)]
    show_fingerprint: bool,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt().with_max_level(tracing::Level::INFO).init();
    let args = Args::parse();

    let key = match args.api_key.clone() {
        Some(key) => {
            let key = key.trim().to_string();
            if key.len() < 16 {
                bail!("API key too short (minimum 16 characters)");
            }
            key
        }
        None => {
            if args.show_key && !args.new_key && !args.key_file.exists() {
                bail!(
                    "key file '{}' does not exist yet. Run once without --show-key to create it",
                    args.key_file.display()
                );
            }
            load_or_create_key(&args.key_file, args.new_key)?
        }
    };

    if args.show_key {
        println!("{key}");
        return Ok(());
    }

    let tls_cert = args.tls_cert.clone();
    let tls_key = args.tls_key.clone();
    let tls: Option<TlsServer> = if tls_cert.is_some() || tls_key.is_some() {
        if tls_cert.is_none() || tls_key.is_none() {
            bail!("--tls-cert and --tls-key must be used together");
        }
        let cert_path = tls_cert.clone().unwrap();
        let key_path = tls_key.clone().unwrap();
        let tls_server = TlsServer::load(&cert_path, &key_path).context("failed to load the TLS listener")?;
        info!("TLS certificate fingerprint: {}", tls_server.fingerprint());
        Some(tls_server)
    } else {
        None
    };

    if args.show_fingerprint {
        let tls_server = TlsServer::load(
            &tls_cert.clone().unwrap_or_default(),
            &tls_key.clone().unwrap_or_default(),
        )
        .context("failed to load the TLS certificate")?;
        println!("{}", tls_server.fingerprint());
        return Ok(());
    }

    let cfg = ServerConfig {
        api_key: key.clone(),
        max_clients: args.max_clients,
        idle_timeout: (args.idle_timeout > 0).then(|| Duration::from_secs(args.idle_timeout)),
    };

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to create tokio runtime")?;

    rt.block_on(async move {
        let listener = TcpListener::bind(&args.addr)
            .await
            .with_context(|| format!("failed to bind to {}", args.addr))?;
        let local = listener.local_addr()?;

        info!("RuChat server v{} ready", env!("CARGO_PKG_VERSION"));
        info!("listen      : {local}");
        if let Some(_tls_server) = &tls {
            info!("TLS         : enabled");
        }
        info!("API key file: {}", args.key_file.display());
        let bind = format!("{}:{}", local.ip(), local.port());
        info!(
            "client      : ruchat-client --server {} --api-key <key> --cert-fingerprint <fingerprint>",
            bind
        );
        if args.max_clients == 0 {
            info!("max clients : unlimited");
        } else {
            info!("max clients : {}", args.max_clients);
        }

        serve(listener, cfg, tls).await
    })
}

/// Read the API key from the file; create a new one (mode 0600) if missing/requested.
fn load_or_create_key(path: &std::path::Path, rotate: bool) -> Result<String> {
    if !rotate {
        if let Ok(text) = std::fs::read_to_string(path) {
            let key = text.trim().to_string();
            if key.len() >= 32 {
                return Ok(key);
            }
            warn!(
                "key in '{}' is too short, generating a new one",
                path.display()
            );
        }
    }

    let key = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());

    if let Some(dir) = path.parent() {
        if !dir.as_os_str().is_empty() {
            std::fs::create_dir_all(dir)
                .with_context(|| format!("failed to create directory {}", dir.display()))?;
        }
    }

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(path)
        .with_context(|| format!("failed to write key to {}", path.display()))?;
    writeln!(file, "{key}")?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }

    info!("new API key created at {}", path.display());
    Ok(key)
}
