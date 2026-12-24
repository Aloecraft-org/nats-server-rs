//! Who is connected and what they subscribe to; routes a published message
//! to the subscriptions it reaches.
//!
//! Surface:
//! - `Router::join` / `leave`: a connection arrives or goes.
//! - `Router::set_options`: what a connection's CONNECT asked for (headers,
//!   echo).
//! - `Router::subscribe` / `unsubscribe`: SUB and UNSUB.
//! - `Router::publish`: PUB and HPUB; returns how many subscriptions got it.
//!
//! Delivery: every plain subscription that matches gets the message, and
//! each queue group with a matching member gets it once, through one of
//! its members in turn. A connection that cannot keep up (its outbound
//! queue is full) is told to close as a slow consumer, as in nats-server.
//!
//! Subscriptions are scanned in full on every publish. That is fine for
//! the small deployments this server is for; a subject tree would replace
//! the scan if it is not.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::sync::{mpsc, Notify};

use crate::proto;
use crate::subject;

pub type ClientId = u64;

/// What the router holds for one connection.
pub struct Conn {
    pub tx: mpsc::Sender<Bytes>,
    /// Told when the connection must close as a slow consumer.
    pub slow: Arc<Notify>,
    pub headers: bool,
    pub echo: bool,
}

struct Sub {
    subject: String,
    queue: Option<String>,
    /// Messages delivered so far.
    delivered: u64,
    /// The subscription ends once `delivered` reaches it (UNSUB with a max).
    max: Option<u64>,
}

#[derive(Default)]
struct State {
    conns: HashMap<ClientId, Conn>,
    subs: HashMap<(ClientId, String), Sub>,
    /// Turns queue group delivery among members.
    turn: usize,
}

#[derive(Clone, Default)]
pub struct Router {
    state: Arc<Mutex<State>>,
}

/// One message to route.
pub struct Message<'a> {
    pub from: ClientId,
    pub subject: &'a str,
    pub reply: Option<&'a str>,
    /// Bytes of `payload` that are the header block (0 for PUB).
    pub header_len: usize,
    pub payload: &'a [u8],
}

impl Router {
    pub fn join(&self, id: ClientId, conn: Conn) {
        self.lock().conns.insert(id, conn);
    }

    pub fn leave(&self, id: ClientId) {
        let mut st = self.lock();
        st.conns.remove(&id);
        st.subs.retain(|(c, _), _| *c != id);
    }

    pub fn set_options(&self, id: ClientId, headers: bool, echo: bool) {
        if let Some(c) = self.lock().conns.get_mut(&id) {
            c.headers = headers;
            c.echo = echo;
        }
    }

    /// A second SUB with the same sid replaces the first, as in nats-server.
    pub fn subscribe(&self, id: ClientId, sid: &str, subject: &str, queue: Option<&str>) {
        self.lock().subs.insert(
            (id, sid.to_string()),
            Sub {
                subject: subject.to_string(),
                queue: queue.map(Into::into),
                delivered: 0,
                max: None,
            },
        );
    }

    /// With `max`, the subscription ends once it has had `max` messages in
    /// all, counting those it had before the UNSUB, as in nats-server. If it
    /// already has, it ends now.
    pub fn unsubscribe(&self, id: ClientId, sid: &str, max: Option<u64>) {
        let mut st = self.lock();
        let key = (id, sid.to_string());
        let keep = match (max, st.subs.get_mut(&key)) {
            (Some(n), Some(s)) if n > s.delivered => {
                s.max = Some(n);
                true
            }
            _ => false,
        };
        if !keep {
            st.subs.remove(&key);
        }
    }

    // depth: routing

    /// Routes `m`. Returns how many subscriptions it was delivered to.
    pub fn publish(&self, m: &Message) -> usize {
        let mut st = self.lock();
        let st = &mut *st;
        let echo_of = |c: ClientId| c != m.from || st.conns.get(&m.from).is_none_or(|c| c.echo);

        let mut plain: Vec<(ClientId, String)> = Vec::new();
        let mut groups: HashMap<&str, Vec<(ClientId, String)>> = HashMap::new();
        for ((cid, sid), sub) in &st.subs {
            if !echo_of(*cid) || !subject::matches(&sub.subject, m.subject) {
                continue;
            }
            match &sub.queue {
                None => plain.push((*cid, sid.clone())),
                Some(q) => groups
                    .entry(q.as_str())
                    .or_default()
                    .push((*cid, sid.clone())),
            }
        }
        let mut chosen = plain;
        for (_, mut members) in groups {
            members.sort();
            let pick = st.turn % members.len();
            st.turn = st.turn.wrapping_add(1);
            chosen.push(members.swap_remove(pick));
        }

        let mut slow = Vec::new();
        for key in &chosen {
            let (cid, sid) = key;
            let Some(conn) = st.conns.get(cid) else {
                continue;
            };
            let frame = if conn.headers && m.header_len > 0 {
                proto::hmsg(m.subject, sid, m.reply, m.header_len, m.payload)
            } else {
                proto::msg(m.subject, sid, m.reply, &m.payload[m.header_len..])
            };
            if conn.tx.try_send(frame).is_err() {
                slow.push(conn.slow.clone());
            }
            if let Some(sub) = st.subs.get_mut(key) {
                sub.delivered += 1;
                if sub.max.is_some_and(|max| sub.delivered >= max) {
                    st.subs.remove(key);
                }
            }
        }
        for s in slow {
            s.notify_one();
        }
        chosen.len()
    }

    /// Tells `id` no one answered its request: a 503 status on every one of
    /// its own subscriptions that `reply` reaches, as nats-server does for a
    /// client that asked for `no_responders`.
    pub fn no_responders(&self, id: ClientId, reply: &str) {
        const STATUS: &[u8] = b"NATS/1.0 503\r\n\r\n";
        let st = self.lock();
        let Some(conn) = st.conns.get(&id) else {
            return;
        };
        for ((cid, sid), sub) in &st.subs {
            if *cid == id && subject::matches(&sub.subject, reply) {
                let _ = conn
                    .tx
                    .try_send(proto::hmsg(reply, sid, None, STATUS.len(), STATUS));
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
}
