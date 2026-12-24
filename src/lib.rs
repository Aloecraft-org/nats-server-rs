//! A minimal core NATS server.
//!
//! It speaks the NATS client protocol (INFO, CONNECT, PUB, HPUB, SUB,
//! UNSUB, MSG, HMSG, PING, PONG, +OK, -ERR) well enough for the official
//! clients: publish and subscribe, wildcards, queue groups, request-reply
//! with no-responders, headers, token or user/password auth, keepalive,
//! and slow-consumer cutoff. Not built: TLS, JetStream, clustering, leaf
//! nodes, accounts, NKEY/JWT auth, the monitoring port.
//!
//! Surface:
//! - `Server::bind(Config)`: listen; `Server::local_addr()`: where.
//! - `Server::serve()`: accept connections until the process ends.
//! - `Server::serve_until(shutdown)`: the same, until `shutdown` completes;
//!   then every connection is closed.
//! - `client::Client`: a small client for this protocol, over the same
//!   parser.
//! - `Config`: what a deployment sets; `Config::default()` is loopback port
//!   4222 with no auth.
//! - `Auth`: no auth, a token, or one user and password.
//!
//! Configurable values (the defaults in `Config::default()`):
//! - `DEFAULT_ADDR`: loopback, so a server is not reachable from other
//!   hosts unless it is told to be.
//! - `DEFAULT_MAX_PAYLOAD`, `DEFAULT_PING_INTERVAL`, `DEFAULT_MAX_PINGS_OUT`,
//!   `DEFAULT_AUTH_TIMEOUT`, `DEFAULT_OUTBOUND_QUEUE`.
//!
//! Modules: `proto` (parsing and frames, both directions), `subject`
//! (validity and matching), `router` (subscriptions and delivery), `conn`
//! (one client connection, server side), `client` (the client).

pub mod client;
pub mod proto;
pub mod router;
pub mod subject;

mod conn;

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;

/// Loopback on the standard NATS port.
pub const DEFAULT_ADDR: &str = "127.0.0.1:4222";
/// The largest message payload a client may publish: 1 MiB, as in
/// nats-server.
pub const DEFAULT_MAX_PAYLOAD: usize = 1024 * 1024;
/// How often the server pings a quiet client, as in nats-server.
pub const DEFAULT_PING_INTERVAL: Duration = Duration::from_secs(120);
/// Unanswered pings before a connection is closed as stale.
pub const DEFAULT_MAX_PINGS_OUT: u32 = 2;
/// How long a client has to send CONNECT when auth is required.
pub const DEFAULT_AUTH_TIMEOUT: Duration = Duration::from_secs(2);
/// Frames held for one client before it is cut off as a slow consumer.
pub const DEFAULT_OUTBOUND_QUEUE: usize = 65536;

#[derive(Clone, Debug)]
pub struct Config {
    pub addr: SocketAddr,
    /// Sent in INFO as `server_name`.
    pub name: String,
    pub auth: Auth,
    pub max_payload: usize,
    pub ping_interval: Duration,
    pub max_pings_out: u32,
    pub auth_timeout: Duration,
    pub outbound_queue: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Auth {
    None,
    /// CONNECT must carry `auth_token` equal to this.
    Token(String),
    /// CONNECT must carry this `user` and `pass`.
    User {
        user: String,
        pass: String,
    },
}

impl Default for Config {
    fn default() -> Self {
        Config {
            addr: DEFAULT_ADDR.parse().expect("DEFAULT_ADDR parses"),
            name: "nats-server-rs".into(),
            auth: Auth::None,
            max_payload: DEFAULT_MAX_PAYLOAD,
            ping_interval: DEFAULT_PING_INTERVAL,
            max_pings_out: DEFAULT_MAX_PINGS_OUT,
            auth_timeout: DEFAULT_AUTH_TIMEOUT,
            outbound_queue: DEFAULT_OUTBOUND_QUEUE,
        }
    }
}

pub struct Server {
    listener: TcpListener,
    shared: Arc<Shared>,
}

/// What every connection reads.
struct Shared {
    config: Config,
    server_id: String,
    router: router::Router,
    next_id: AtomicU64,
    /// Set once the server stops; every connection watches it.
    stopped: tokio::sync::watch::Sender<bool>,
}

impl Server {
    pub async fn bind(config: Config) -> io::Result<Server> {
        let listener = TcpListener::bind(config.addr).await?;
        Ok(Server {
            listener,
            shared: Arc::new(Shared {
                server_id: server_id(),
                config,
                router: router::Router::default(),
                next_id: AtomicU64::new(1),
                stopped: tokio::sync::watch::channel(false).0,
            }),
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub async fn serve(self) -> io::Result<()> {
        self.serve_until(std::future::pending()).await
    }

    /// Stops accepting once `shutdown` completes, and closes every
    /// connection: a server that has stopped carries no more messages.
    pub async fn serve_until(self, shutdown: impl Future<Output = ()>) -> io::Result<()> {
        let local = self.listener.local_addr()?;
        tokio::pin!(shutdown);
        loop {
            let (stream, peer) = tokio::select! {
                accepted = self.listener.accept() => accepted?,
                () = &mut shutdown => {
                    self.shared.stopped.send_replace(true);
                    return Ok(());
                }
            };
            let _ = stream.set_nodelay(true);
            let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(conn::run(self.shared.clone(), id, stream, peer, local));
        }
    }
}

/// A server id unique enough to tell two runs apart in a client's logs.
fn server_id() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!("N{:X}{:X}", nanos, std::process::id())
}
