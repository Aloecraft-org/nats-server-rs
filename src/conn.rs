//! One client connection: sends INFO, reads operations, writes frames.
//!
//! Surface:
//! - `run(shared, id, stream, peer, local)`: the connection's whole life.
//!
//! The reader (this task) handles each operation in turn; a writer task
//! drains the connection's outbound queue to the socket. Everything sent
//! to this client, its own PONGs and errors included, goes through that
//! queue so frames never interleave.
//!
//! What ends a connection: the client closing, the server stopping, a
//! `proto::Fatal` (sent as `-ERR` first), the router reporting a slow
//! consumer, or too many unanswered pings. A non-fatal error (an invalid subject, say) is sent as
//! `-ERR` and the connection stays up, as in nats-server.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, Notify};
use tokio::time::{self, Instant};

use crate::proto::{self, Fatal, Op};
use crate::router::{Conn, Message};
use crate::{subject, Auth, Shared};

/// How long the writer may take to flush a closing connection's last frames.
const CLOSE_FLUSH: Duration = Duration::from_secs(1);

pub async fn run(
    shared: Arc<Shared>,
    id: u64,
    stream: TcpStream,
    peer: SocketAddr,
    local: SocketAddr,
) {
    let (mut rd, wr) = stream.into_split();
    let (tx, rx) = mpsc::channel(shared.config.outbound_queue);
    let writer = tokio::spawn(write_loop(wr, rx));
    let slow = Arc::new(Notify::new());
    shared.router.join(
        id,
        Conn {
            tx: tx.clone(),
            slow: slow.clone(),
            headers: false,
            echo: true,
        },
    );

    let mut c = Client {
        shared: &shared,
        id,
        tx: &tx,
        connected: false,
        verbose: false,
        pedantic: false,
        headers: false,
        no_responders: false,
    };
    let _ = tx.send(c.info(peer, local)).await;
    let end = c.read_loop(&mut rd, &slow).await;

    shared.router.leave(id);
    if let Err(fatal) = end {
        let _ = tx.try_send(proto::err(fatal.text()));
    }
    drop(tx);
    let _ = time::timeout(CLOSE_FLUSH, writer).await;
}

struct Client<'a> {
    shared: &'a Shared,
    id: u64,
    tx: &'a mpsc::Sender<Bytes>,
    connected: bool,
    verbose: bool,
    pedantic: bool,
    headers: bool,
    no_responders: bool,
}

impl Client<'_> {
    fn info(&self, peer: SocketAddr, local: SocketAddr) -> Bytes {
        let cfg = &self.shared.config;
        let mut info = serde_json::json!({
            "server_id": self.shared.server_id,
            "server_name": cfg.name,
            "version": env!("CARGO_PKG_VERSION"),
            "proto": 1,
            "host": local.ip().to_string(),
            "port": local.port(),
            "headers": true,
            "max_payload": cfg.max_payload,
            "client_id": self.id,
            "client_ip": peer.ip().to_string(),
        });
        if cfg.auth != Auth::None {
            info["auth_required"] = true.into();
        }
        format!("INFO {info}\r\n").into()
    }

    // depth: reading and keepalive

    async fn read_loop(
        &mut self,
        rd: &mut tokio::net::tcp::OwnedReadHalf,
        slow: &Notify,
    ) -> Result<(), Fatal> {
        let cfg = &self.shared.config;
        let auth_required = cfg.auth != Auth::None;
        let auth_deadline = time::sleep(cfg.auth_timeout);
        tokio::pin!(auth_deadline);
        let mut ping = time::interval_at(Instant::now() + cfg.ping_interval, cfg.ping_interval);
        let mut pings_out = 0u32;
        let mut buf = BytesMut::with_capacity(4096);
        let mut stopped = self.shared.stopped.subscribe();

        loop {
            tokio::select! {
                _ = async { let _ = stopped.wait_for(|s| *s).await; } => return Ok(()),
                read = rd.read_buf(&mut buf) => {
                    match read {
                        Ok(0) | Err(_) => return Ok(()),
                        Ok(_) => {}
                    }
                    while let Some(op) = proto::parse(&mut buf, cfg.max_payload)? {
                        if matches!(op, Op::Pong) {
                            pings_out = 0;
                        }
                        self.handle(op, auth_required).await?;
                    }
                }
                _ = ping.tick() => {
                    if pings_out >= cfg.max_pings_out {
                        return Err(Fatal::Stale);
                    }
                    pings_out += 1;
                    self.send(Bytes::from_static(b"PING\r\n")).await;
                }
                () = &mut auth_deadline, if auth_required && !self.connected => {
                    return Err(Fatal::AuthTimeout);
                }
                () = slow.notified() => return Err(Fatal::SlowConsumer),
            }
        }
    }

    // depth: operations

    async fn handle(&mut self, op: Op, auth_required: bool) -> Result<(), Fatal> {
        if auth_required && !self.connected && !matches!(op, Op::Connect(_)) {
            return Err(Fatal::Auth);
        }
        match op {
            Op::Connect(opts) => {
                if !self.authorized(&opts) {
                    return Err(Fatal::Auth);
                }
                self.connected = true;
                self.verbose = opts.verbose;
                self.pedantic = opts.pedantic;
                self.headers = opts.headers;
                self.no_responders = opts.headers && opts.no_responders;
                self.shared
                    .router
                    .set_options(self.id, opts.headers, opts.echo);
            }
            Op::Ping => self.send(Bytes::from_static(b"PONG\r\n")).await,
            Op::Pong => {}
            Op::Sub {
                subject,
                queue,
                sid,
            } => {
                if !subject::valid_filter(&subject) {
                    self.send(proto::err("'Invalid Subject'")).await;
                    return Ok(());
                }
                if queue.as_deref().is_some_and(|q| !subject::valid_token(q)) {
                    self.send(proto::err("'Invalid Queue Name'")).await;
                    return Ok(());
                }
                self.shared
                    .router
                    .subscribe(self.id, &sid, &subject, queue.as_deref());
            }
            Op::Unsub { sid, max } => self.shared.router.unsubscribe(self.id, &sid, max),
            Op::Pub {
                subject,
                reply,
                payload,
            } => self.publish(&subject, reply.as_deref(), 0, &payload).await,
            Op::HPub {
                subject,
                reply,
                header_len,
                payload,
            } => {
                self.publish(&subject, reply.as_deref(), header_len, &payload)
                    .await
            }
        }
        if self.verbose {
            self.send(Bytes::from_static(b"+OK\r\n")).await;
        }
        Ok(())
    }

    async fn publish(&self, subject: &str, reply: Option<&str>, header_len: usize, payload: &[u8]) {
        // Pedantic clients get wildcard subjects refused; others have them
        // delivered as literals, as nats-server does.
        let valid = if self.pedantic {
            subject::valid_subject(subject)
        } else {
            subject::valid_filter(subject)
        };
        if !valid || reply.is_some_and(|r| !subject::valid_subject(r)) {
            return self.send(proto::err("'Invalid Publish Subject'")).await;
        }
        let delivered = self.shared.router.publish(&Message {
            from: self.id,
            subject,
            reply,
            header_len,
            payload,
        });
        if delivered == 0 && self.no_responders {
            if let Some(reply) = reply {
                self.shared.router.no_responders(self.id, reply);
            }
        }
    }

    fn authorized(&self, opts: &proto::Connect) -> bool {
        match &self.shared.config.auth {
            Auth::None => true,
            Auth::Token(t) => opts.auth_token.as_deref().is_some_and(|o| same(o, t)),
            Auth::User { user, pass } => {
                let u = opts.user.as_deref().is_some_and(|o| same(o, user));
                let p = opts.pass.as_deref().is_some_and(|o| same(o, pass));
                u & p
            }
        }
    }

    async fn send(&self, frame: Bytes) {
        let _ = self.tx.send(frame).await;
    }
}

/// Compares secrets in time that does not depend on where they differ.
fn same(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

// depth: writing

async fn write_loop(wr: tokio::net::tcp::OwnedWriteHalf, mut rx: mpsc::Receiver<Bytes>) {
    let mut wr = BufWriter::new(wr);
    while let Some(frame) = rx.recv().await {
        if wr.write_all(&frame).await.is_err() {
            return;
        }
        while let Ok(frame) = rx.try_recv() {
            if wr.write_all(&frame).await.is_err() {
                return;
            }
        }
        if wr.flush().await.is_err() {
            return;
        }
    }
    let _ = wr.shutdown().await;
}
