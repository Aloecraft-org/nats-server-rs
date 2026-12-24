//! A small NATS client, over the same parser and frames as the server.
//!
//! Surface:
//! - `Client::connect(addr, options)`: dial, log in, and start the
//!   connection's two tasks. `addr` is `host:port`.
//! - `Client::publish` / `publish_with`: PUB, or HPUB when there are
//!   headers.
//! - `Client::subscribe`: SUB; the `Subscription` it returns is where the
//!   messages arrive. `Client::subscribe_into` sends them to a channel the
//!   caller already holds, so several subscriptions can share one reader.
//! - `Client::unsubscribe`: UNSUB, now or after a number of messages.
//! - `Client::request`: publish with a reply subject and wait for one
//!   answer.
//! - `Client::flush`: wait until the server has read everything sent so far.
//! - `Client::close`: end the connection. `Client::closed`: why it ended,
//!   once it has. `Client::info`: what the server said about itself.
//! - `Options`, `Message`, `Error`.
//!
//! Configurable values (the defaults in `Options::default()`):
//! - `DEFAULT_CONNECT_TIMEOUT`, `DEFAULT_SUBSCRIPTION_QUEUE`,
//!   `DEFAULT_OUTBOUND_QUEUE`.
//! - `INBOX_PREFIX`: where `request` listens for its answer.
//!
//! A subscription that is not read holds up the whole connection once its
//! queue is full: the reader waits for room, and a server that is still
//! sending will close the connection as a slow consumer. Nothing is dropped
//! on this side.
//!
//! Not built: TLS, reconnecting, NKEY/JWT auth, pinging the server (the
//! server pings, and this client answers).

use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, watch};

use crate::proto::{self, headers, Connect, Info, ServerOp};
use crate::{subject, Auth};

/// How long `connect` may take: the dial, INFO, CONNECT and the first PONG.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Messages one `subscribe` holds before the connection waits for its
/// reader.
pub const DEFAULT_SUBSCRIPTION_QUEUE: usize = 1024;
/// Frames waiting to be written before `publish` waits.
pub const DEFAULT_OUTBOUND_QUEUE: usize = 1024;
/// The first token of the subjects `request` listens on, as in the
/// official clients.
pub const INBOX_PREFIX: &str = "_INBOX";

/// The payload limit used until INFO says the server's.
const INFO_MAX: usize = 1024 * 1024;

#[derive(Clone, Debug)]
pub struct Options {
    /// Sent in CONNECT as `name`.
    pub name: Option<String>,
    pub auth: Auth,
    /// Whether this connection's own publishes come back to its
    /// subscriptions.
    pub echo: bool,
    pub connect_timeout: Duration,
    pub subscription_queue: usize,
    pub outbound_queue: usize,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            name: None,
            auth: Auth::None,
            echo: true,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            subscription_queue: DEFAULT_SUBSCRIPTION_QUEUE,
            outbound_queue: DEFAULT_OUTBOUND_QUEUE,
        }
    }
}

/// One message a subscription got.
#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    pub subject: String,
    /// The subscription it came through.
    pub sid: u64,
    /// Where an answer goes, if the publisher asked for one.
    pub reply: Option<String>,
    /// The status of a message the server wrote itself, such as 503 for a
    /// request no one answered.
    pub status: Option<u16>,
    pub headers: Vec<(String, String)>,
    pub payload: Bytes,
}

#[derive(Debug)]
pub enum Error {
    /// The dial or the socket.
    Io(std::io::Error),
    /// The server said something this client cannot read.
    Protocol(String),
    /// The server refused: the text of its `-ERR`.
    Server(String),
    /// The connection has ended: why.
    Closed(String),
    /// Not a subject, a filter, a queue name or a header that can be sent.
    Invalid(String),
    /// Larger than the server's `max_payload`.
    TooLarge {
        size: usize,
        max: usize,
    },
    Timeout,
    /// A request no subscription was there to answer.
    NoResponders,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(e) => write!(f, "{e}"),
            Error::Protocol(what) => write!(f, "the server sent {what}"),
            Error::Server(text) => write!(f, "the server refused: {text}"),
            Error::Closed(why) => write!(f, "the connection has ended: {why}"),
            Error::Invalid(what) => write!(f, "{what}"),
            Error::TooLarge { size, max } => {
                write!(f, "{size} bytes is more than the server's limit of {max}")
            }
            Error::Timeout => write!(f, "timed out"),
            Error::NoResponders => write!(f, "no one is subscribed to answer"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

/// A connection. Clones share it; it ends when `close` is called or the
/// last clone and subscription are dropped.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

struct Inner {
    info: Info,
    options: Options,
    /// Frames for the writer task. Dropped senders end it.
    tx: mpsc::Sender<Bytes>,
    next_sid: AtomicU64,
    state: Arc<Mutex<State>>,
    /// Told to stop by `close`.
    stop: watch::Sender<bool>,
    /// Unique to this connection, so its inboxes are its own.
    inbox: String,
    next_inbox: AtomicU64,
}

#[derive(Default)]
struct State {
    subs: HashMap<u64, mpsc::Sender<Message>>,
    /// One per PING sent and not yet answered, oldest first.
    pongs: VecDeque<oneshot::Sender<()>>,
    /// The last `-ERR` the server sent.
    last_error: Option<String>,
    /// Why the connection ended, once it has.
    closed: Option<String>,
}

/// Where one subscription's messages arrive. Dropping it unsubscribes.
pub struct Subscription {
    sid: u64,
    rx: mpsc::Receiver<Message>,
    client: Client,
}

impl Subscription {
    pub fn sid(&self) -> u64 {
        self.sid
    }

    /// The next message, or `None` once the subscription or the connection
    /// has ended.
    pub async fn next(&mut self) -> Option<Message> {
        self.rx.recv().await
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        if lock(&self.client.inner.state)
            .subs
            .remove(&self.sid)
            .is_some()
        {
            let _ = self
                .client
                .inner
                .tx
                .try_send(proto::unsub(&self.sid.to_string(), None));
        }
    }
}

impl Client {
    pub async fn connect(addr: &str, options: Options) -> Result<Client, Error> {
        let timeout = options.connect_timeout;
        match tokio::time::timeout(timeout, Client::open(addr, options)).await {
            Ok(result) => result,
            Err(_) => Err(Error::Timeout),
        }
    }

    pub fn info(&self) -> &Info {
        &self.inner.info
    }

    pub async fn publish(&self, subject: &str, payload: &[u8]) -> Result<(), Error> {
        self.publish_with(subject, None, &[], payload).await
    }

    /// Publishes with a reply subject, headers, or both.
    pub async fn publish_with(
        &self,
        subject: &str,
        reply: Option<&str>,
        fields: &[(String, String)],
        payload: &[u8],
    ) -> Result<(), Error> {
        if !subject::valid_subject(subject) {
            return Err(Error::Invalid(format!("'{subject}' is not a subject")));
        }
        if let Some(r) = reply.filter(|r| !subject::valid_subject(r)) {
            return Err(Error::Invalid(format!("'{r}' is not a reply subject")));
        }
        let frame = if fields.is_empty() {
            self.fits(payload.len())?;
            proto::publish(subject, reply, payload)
        } else {
            if !self.inner.info.headers {
                return Err(Error::Invalid("the server does not take headers".into()));
            }
            if let Some((n, _)) = fields.iter().find(|(n, v)| !headers::valid(n, v)) {
                return Err(Error::Invalid(format!("'{n}' is not a header to send")));
            }
            let block = headers::encode(fields);
            self.fits(block.len() + payload.len())?;
            proto::hpublish(subject, reply, &block, payload)
        };
        self.send(frame).await
    }

    pub async fn subscribe(
        &self,
        filter: &str,
        queue: Option<&str>,
    ) -> Result<Subscription, Error> {
        let (tx, rx) = mpsc::channel(self.inner.options.subscription_queue.max(1));
        let sid = self.subscribe_into(filter, queue, tx).await?;
        Ok(Subscription {
            sid,
            rx,
            client: self.clone(),
        })
    }

    /// Subscribes, with the messages sent to `into`. Returns the
    /// subscription's id, which each `Message` carries. It ends on
    /// `unsubscribe`, or once `into`'s receiver is dropped.
    pub async fn subscribe_into(
        &self,
        filter: &str,
        queue: Option<&str>,
        into: mpsc::Sender<Message>,
    ) -> Result<u64, Error> {
        if !subject::valid_filter(filter) {
            return Err(Error::Invalid(format!(
                "'{filter}' is not a subject to subscribe to"
            )));
        }
        if let Some(q) = queue.filter(|q| !subject::valid_token(q)) {
            return Err(Error::Invalid(format!("'{q}' is not a queue name")));
        }
        let sid = self.inner.next_sid.fetch_add(1, Ordering::Relaxed);
        lock(&self.inner.state).subs.insert(sid, into);
        if let Err(e) = self.send(proto::sub(filter, queue, &sid.to_string())).await {
            lock(&self.inner.state).subs.remove(&sid);
            return Err(e);
        }
        Ok(sid)
    }

    /// Ends a subscription now, or with `after` once it has had that many
    /// messages in all.
    pub async fn unsubscribe(&self, sid: u64, after: Option<u64>) -> Result<(), Error> {
        if after.is_none() {
            lock(&self.inner.state).subs.remove(&sid);
        }
        self.send(proto::unsub(&sid.to_string(), after)).await
    }

    /// Publishes to `subject` and waits up to `timeout` for one answer.
    pub async fn request(
        &self,
        subject: &str,
        fields: &[(String, String)],
        payload: &[u8],
        timeout: Duration,
    ) -> Result<Message, Error> {
        let n = self.inner.next_inbox.fetch_add(1, Ordering::Relaxed);
        let inbox = format!("{}.{n}", self.inner.inbox);
        let mut sub = self.subscribe(&inbox, None).await?;
        self.unsubscribe(sub.sid, Some(1)).await?;
        self.publish_with(subject, Some(&inbox), fields, payload)
            .await?;
        match tokio::time::timeout(timeout, sub.next()).await {
            Err(_) => Err(Error::Timeout),
            Ok(None) => Err(self.ended()),
            Ok(Some(m)) if m.status == Some(503) => Err(Error::NoResponders),
            Ok(Some(m)) => Ok(m),
        }
    }

    /// Waits until the server has read everything sent before this call:
    /// a PING, and its PONG.
    pub async fn flush(&self) -> Result<(), Error> {
        let (tx, rx) = oneshot::channel();
        // The lock is held across the queueing so pongs line up with pings.
        let queued = {
            let mut st = lock(&self.inner.state);
            if let Some(why) = &st.closed {
                return Err(Error::Closed(why.clone()));
            }
            st.pongs.push_back(tx);
            let ping = Bytes::from_static(b"PING\r\n");
            let queued = self.inner.tx.try_send(ping).is_ok();
            if !queued {
                st.pongs.pop_back();
            }
            queued
        };
        if !queued {
            return self.flush_slowly().await;
        }
        rx.await.map_err(|_| self.ended())
    }

    /// Why the connection ended, once it has.
    pub fn closed(&self) -> Option<String> {
        lock(&self.inner.state).closed.clone()
    }

    /// The last error the server reported, such as an invalid subject. A
    /// server reports these some time after the publish that caused them.
    pub fn last_error(&self) -> Option<String> {
        lock(&self.inner.state).last_error.clone()
    }

    /// Ends the connection. What was already queued is written first.
    pub fn close(&self) {
        self.inner.stop.send_replace(true);
    }

    // depth: opening

    async fn open(addr: &str, options: Options) -> Result<Client, Error> {
        let stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
        let (mut rd, mut wr) = stream.into_split();
        let mut buf = BytesMut::with_capacity(4096);

        let info = match read_op(&mut rd, &mut buf, INFO_MAX).await? {
            ServerOp::Info(info) => *info,
            other => return Err(Error::Protocol(format!("{other:?} before INFO"))),
        };
        if info.tls_required {
            return Err(Error::Protocol(
                "an INFO that requires TLS, which this client does not have".into(),
            ));
        }
        let mut connect = Connect {
            name: options.name.clone(),
            echo: options.echo,
            headers: info.headers,
            no_responders: info.headers,
            ..Connect::default()
        };
        match &options.auth {
            Auth::None => {}
            Auth::Token(t) => connect.auth_token = Some(t.clone()),
            Auth::User { user, pass } => {
                connect.user = Some(user.clone());
                connect.pass = Some(pass.clone());
            }
        }
        wr.write_all(&proto::connect(&connect)).await?;
        wr.write_all(b"PING\r\n").await?;
        // The PONG says CONNECT was accepted; a refusal is an -ERR instead.
        let max = info.max_payload.max(1);
        loop {
            match read_op(&mut rd, &mut buf, max).await? {
                ServerOp::Pong => break,
                ServerOp::Err(text) => return Err(Error::Server(text)),
                ServerOp::Ping => wr.write_all(b"PONG\r\n").await?,
                ServerOp::Ok | ServerOp::Info(_) => {}
                other => return Err(Error::Protocol(format!("{other:?} before PONG"))),
            }
        }

        let (tx, rx) = mpsc::channel(options.outbound_queue.max(1));
        let (stop, stopped) = watch::channel(false);
        let state = Arc::new(Mutex::new(State::default()));
        tokio::spawn(write_loop(wr, rx, stopped.clone()));
        tokio::spawn(read_loop(rd, buf, max, state.clone(), tx.clone(), stopped));
        Ok(Client {
            inner: Arc::new(Inner {
                info,
                options,
                tx,
                next_sid: AtomicU64::new(1),
                state,
                stop,
                inbox: format!("{INBOX_PREFIX}.{}", unique()),
                next_inbox: AtomicU64::new(1),
            }),
        })
    }

    // depth: sending

    async fn send(&self, frame: Bytes) -> Result<(), Error> {
        if let Some(why) = self.closed() {
            return Err(Error::Closed(why));
        }
        self.inner.tx.send(frame).await.map_err(|_| self.ended())
    }

    /// `flush` when the outbound queue was full: wait for room, without
    /// the state lock, then register the pong. Frames queued in between
    /// are still ahead of the PING, so the wait still covers them.
    async fn flush_slowly(&self) -> Result<(), Error> {
        let permit = self.inner.tx.reserve().await.map_err(|_| self.ended())?;
        let (tx, rx) = oneshot::channel();
        {
            let mut st = lock(&self.inner.state);
            st.pongs.push_back(tx);
            permit.send(Bytes::from_static(b"PING\r\n"));
        }
        rx.await.map_err(|_| self.ended())
    }

    fn fits(&self, size: usize) -> Result<(), Error> {
        let max = self.inner.info.max_payload;
        if max > 0 && size > max {
            return Err(Error::TooLarge { size, max });
        }
        Ok(())
    }

    fn ended(&self) -> Error {
        Error::Closed(
            self.closed()
                .unwrap_or_else(|| "the connection is closing".into()),
        )
    }
}

/// A token no other connection will have: the hasher std seeds from the
/// system's randomness, over the time and the process.
fn unique() -> String {
    let mut h = std::collections::hash_map::RandomState::new().build_hasher();
    h.write_u128(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0),
    );
    h.write_u32(std::process::id());
    format!("{:016X}", h.finish())
}

fn lock(state: &Mutex<State>) -> std::sync::MutexGuard<'_, State> {
    state.lock().unwrap_or_else(|p| p.into_inner())
}

// depth: reading

/// The next whole operation, reading more as needed.
async fn read_op(
    rd: &mut OwnedReadHalf,
    buf: &mut BytesMut,
    max_payload: usize,
) -> Result<ServerOp, Error> {
    loop {
        match proto::parse_server(buf, max_payload) {
            Ok(Some(op)) => return Ok(op),
            Ok(None) => {}
            Err(fatal) => {
                return Err(Error::Protocol(format!(
                    "a line it cannot read ({fatal:?})"
                )))
            }
        }
        if rd.read_buf(buf).await? == 0 {
            return Err(Error::Closed("the server closed the connection".into()));
        }
    }
}

async fn read_loop(
    mut rd: OwnedReadHalf,
    mut buf: BytesMut,
    max_payload: usize,
    state: Arc<Mutex<State>>,
    tx: mpsc::Sender<Bytes>,
    mut stopped: watch::Receiver<bool>,
) {
    let why = loop {
        let op = tokio::select! {
            op = read_op(&mut rd, &mut buf, max_payload) => op,
            () = stop_asked(&mut stopped) => break "closed by its owner".to_string(),
        };
        let delivered = match op {
            Ok(ServerOp::Msg {
                subject,
                sid,
                reply,
                payload,
            }) => deliver(&state, &tx, subject, sid, reply, 0, payload, &mut stopped).await,
            Ok(ServerOp::HMsg {
                subject,
                sid,
                reply,
                header_len,
                payload,
            }) => {
                deliver(
                    &state,
                    &tx,
                    subject,
                    sid,
                    reply,
                    header_len,
                    payload,
                    &mut stopped,
                )
                .await
            }
            Ok(ServerOp::Ping) => tx.send(Bytes::from_static(b"PONG\r\n")).await.is_ok(),
            Ok(ServerOp::Pong) => {
                if let Some(waiter) = lock(&state).pongs.pop_front() {
                    let _ = waiter.send(());
                }
                true
            }
            Ok(ServerOp::Err(text)) => {
                lock(&state).last_error = Some(text);
                true
            }
            Ok(ServerOp::Ok | ServerOp::Info(_)) => true,
            Err(Error::Closed(why)) => {
                // A server says why before it closes: that is the reason.
                break match lock(&state).last_error.clone() {
                    Some(text) => format!("the server closed the connection: {text}"),
                    None => why,
                };
            }
            Err(e) => break e.to_string(),
        };
        if !delivered {
            break "closed by its owner".to_string();
        }
    };
    let mut st = lock(&state);
    st.closed = Some(why);
    // Dropping these ends every `Subscription::next` and `flush`.
    st.subs.clear();
    st.pongs.clear();
}

/// Hands a message to its subscription, waiting for room. `false` once the
/// connection is closing.
#[allow(clippy::too_many_arguments)]
async fn deliver(
    state: &Mutex<State>,
    tx: &mpsc::Sender<Bytes>,
    subject: String,
    sid: String,
    reply: Option<String>,
    header_len: usize,
    payload: Bytes,
    stopped: &mut watch::Receiver<bool>,
) -> bool {
    let Ok(id) = sid.parse::<u64>() else {
        return true;
    };
    let Some(into) = lock(state).subs.get(&id).cloned() else {
        // Unsubscribed while this one was on its way.
        return true;
    };
    let block = (header_len > 0)
        .then(|| headers::decode(&payload[..header_len]))
        .flatten()
        .unwrap_or_default();
    let message = Message {
        subject,
        sid: id,
        reply,
        status: block.status,
        headers: block.fields,
        payload: payload.slice(header_len..),
    };
    tokio::select! {
        sent = into.send(message) => {
            if sent.is_err() {
                // Its reader is gone: stop the server sending more.
                lock(state).subs.remove(&id);
                return tx.send(proto::unsub(&sid, None)).await.is_ok();
            }
            true
        }
        () = stop_asked(stopped) => false,
    }
}

// depth: writing

/// Writes frames until the connection is closed or dropped, then what is
/// already queued, then closes the socket.
async fn write_loop(
    wr: OwnedWriteHalf,
    mut rx: mpsc::Receiver<Bytes>,
    mut stopped: watch::Receiver<bool>,
) {
    let mut wr = BufWriter::new(wr);
    loop {
        let frame = tokio::select! {
            frame = rx.recv() => frame,
            () = stop_asked(&mut stopped) => None,
        };
        let Some(frame) = frame else { break };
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
    while let Ok(frame) = rx.try_recv() {
        if wr.write_all(&frame).await.is_err() {
            return;
        }
    }
    let _ = wr.shutdown().await;
}

/// Completes once `close` was called or the last `Client` was dropped.
async fn stop_asked(stopped: &mut watch::Receiver<bool>) {
    let _ = stopped.wait_for(|s| *s).await;
}
