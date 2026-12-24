//! The client protocol, both directions: what each side sends, parsed from
//! a byte buffer, and the frames each side writes.
//!
//! Surface:
//! - `parse(buf, max_payload)`: what a server reads. Takes one whole
//!   operation off the front of `buf`, or `None` until one has arrived.
//! - `parse_server(buf, max_payload)`: what a client reads, the same way.
//! - `Op`: the operations a client sends, one variant each:
//!   CONNECT, PUB, HPUB, SUB, UNSUB, PING, PONG.
//! - `ServerOp`: the operations a server sends, one variant each:
//!   INFO, MSG, HMSG, PING, PONG, +OK, -ERR.
//! - `Connect`: the CONNECT options this server reads and this client
//!   sends. `Info`: the INFO fields this client reads.
//! - `Fatal`: the errors that end a connection, with the `-ERR` text each
//!   sends.
//! - Frames a server writes: `msg`, `hmsg`, `err`. Frames a client writes:
//!   `connect`, `publish`, `hpublish`, `sub`, `unsub`.
//! - `headers::encode` / `headers::decode`: the header block of HPUB and
//!   HMSG.
//! - `MAX_CONTROL_LINE`: the longest operation line before its payload.
//!
//! Operation names are case-insensitive. A line ends with `\r\n`; a bare
//! `\n` is accepted too, as nats-server does for telnet users.

use bytes::{Buf, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

/// The longest operation line, payload not counted, as in nats-server.
pub const MAX_CONTROL_LINE: usize = 4096;

#[derive(Debug, PartialEq)]
pub enum Op {
    Connect(Box<Connect>),
    /// `payload` is the message body.
    Pub {
        subject: String,
        reply: Option<String>,
        payload: Bytes,
    },
    /// `payload` is the header block followed by the body;
    /// `header_len` says where the body starts.
    HPub {
        subject: String,
        reply: Option<String>,
        header_len: usize,
        payload: Bytes,
    },
    Sub {
        subject: String,
        queue: Option<String>,
        sid: String,
    },
    Unsub {
        sid: String,
        max: Option<u64>,
    },
    Ping,
    Pong,
}

/// What a server sends.
#[derive(Debug, PartialEq)]
pub enum ServerOp {
    Info(Box<Info>),
    /// `payload` is the message body.
    Msg {
        subject: String,
        sid: String,
        reply: Option<String>,
        payload: Bytes,
    },
    /// `payload` is the header block followed by the body;
    /// `header_len` says where the body starts.
    HMsg {
        subject: String,
        sid: String,
        reply: Option<String>,
        header_len: usize,
        payload: Bytes,
    },
    Ping,
    Pong,
    Ok,
    /// The text after `-ERR `, quotes removed.
    Err(String),
}

/// CONNECT options. Fields this server does not read are ignored.
#[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
#[serde(default)]
pub struct Connect {
    pub verbose: bool,
    pub pedantic: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pass: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default = "yes")]
    pub echo: bool,
    pub headers: bool,
    pub no_responders: bool,
}

/// INFO fields. Fields this client does not read are ignored.
#[derive(Debug, Default, Clone, PartialEq, Deserialize)]
#[serde(default)]
pub struct Info {
    pub server_id: String,
    pub server_name: String,
    pub version: String,
    pub headers: bool,
    pub max_payload: usize,
    pub auth_required: bool,
    pub tls_required: bool,
}

fn yes() -> bool {
    true
}

/// An error that ends the connection.
#[derive(Debug, PartialEq)]
pub enum Fatal {
    UnknownOp,
    ControlLine,
    MaxPayload,
    /// A line this server cannot read, such as a missing argument.
    Parse,
    Auth,
    AuthTimeout,
    Stale,
    SlowConsumer,
}

impl Fatal {
    /// The text after `-ERR `, as nats-server words it.
    pub fn text(&self) -> &'static str {
        match self {
            Fatal::UnknownOp => "'Unknown Protocol Operation'",
            Fatal::ControlLine => "'Maximum Control Line Exceeded'",
            Fatal::MaxPayload => "'Maximum Payload Violation'",
            Fatal::Parse => "'Unknown Protocol Operation'",
            Fatal::Auth => "'Authorization Violation'",
            Fatal::AuthTimeout => "'Authentication Timeout'",
            Fatal::Stale => "'Stale Connection'",
            Fatal::SlowConsumer => "'Slow Consumer'",
        }
    }
}

// depth: parsing

/// Takes one operation off the front of `buf`. `Ok(None)` means wait for
/// more bytes; nothing is consumed then.
pub fn parse(buf: &mut BytesMut, max_payload: usize) -> Result<Option<Op>, Fatal> {
    let Some(line) = take_line(buf)? else {
        return Ok(None);
    };
    let Line { nl, name, rest } = &line;
    let (nl, rest) = (*nl, rest.as_str());
    let args: Vec<&str> = rest.split_ascii_whitespace().collect();

    let op = match name.as_str() {
        "CONNECT" => {
            let opts: Connect = serde_json::from_str(rest).map_err(|_| Fatal::Parse)?;
            Op::Connect(Box::new(opts))
        }
        "PING" => Op::Ping,
        "PONG" => Op::Pong,
        "SUB" => match args[..] {
            [subject, sid] => Op::Sub {
                subject: subject.into(),
                queue: None,
                sid: sid.into(),
            },
            [subject, queue, sid] => Op::Sub {
                subject: subject.into(),
                queue: Some(queue.into()),
                sid: sid.into(),
            },
            _ => return Err(Fatal::Parse),
        },
        "UNSUB" => match args[..] {
            [sid] => Op::Unsub {
                sid: sid.into(),
                max: None,
            },
            [sid, max] => Op::Unsub {
                sid: sid.into(),
                max: Some(max.parse().map_err(|_| Fatal::Parse)?),
            },
            _ => return Err(Fatal::Parse),
        },
        "PUB" => {
            let (subject, reply, size) = match args[..] {
                [s, n] => (s, None, n),
                [s, r, n] => (s, Some(r), n),
                _ => return Err(Fatal::Parse),
            };
            let size: usize = size.parse().map_err(|_| Fatal::Parse)?;
            if size > max_payload {
                return Err(Fatal::MaxPayload);
            }
            let Some(payload) = take_payload(buf, nl + 1, size)? else {
                return Ok(None);
            };
            return Ok(Some(Op::Pub {
                subject: subject.into(),
                reply: reply.map(Into::into),
                payload,
            }));
        }
        "HPUB" => {
            let (subject, reply, hsize, size) = match args[..] {
                [s, h, n] => (s, None, h, n),
                [s, r, h, n] => (s, Some(r), h, n),
                _ => return Err(Fatal::Parse),
            };
            let header_len: usize = hsize.parse().map_err(|_| Fatal::Parse)?;
            let size: usize = size.parse().map_err(|_| Fatal::Parse)?;
            if header_len > size {
                return Err(Fatal::Parse);
            }
            if size > max_payload {
                return Err(Fatal::MaxPayload);
            }
            let Some(payload) = take_payload(buf, nl + 1, size)? else {
                return Ok(None);
            };
            return Ok(Some(Op::HPub {
                subject: subject.into(),
                reply: reply.map(Into::into),
                header_len,
                payload,
            }));
        }
        "" => {
            // An empty line: nothing to do, as nats-server treats it.
            buf.advance(nl + 1);
            return parse(buf, max_payload);
        }
        _ => return Err(Fatal::UnknownOp),
    };
    buf.advance(nl + 1);
    Ok(Some(op))
}

/// Takes one operation a server sent off the front of `buf`. `Ok(None)`
/// means wait for more bytes; nothing is consumed then. `Fatal::Parse` is a
/// line this client cannot read.
pub fn parse_server(buf: &mut BytesMut, max_payload: usize) -> Result<Option<ServerOp>, Fatal> {
    let Some(line) = take_line(buf)? else {
        return Ok(None);
    };
    let Line { nl, name, rest } = &line;
    let (nl, rest) = (*nl, rest.as_str());
    let args: Vec<&str> = rest.split_ascii_whitespace().collect();
    let size_of = |n: &str| -> Result<usize, Fatal> {
        let size: usize = n.parse().map_err(|_| Fatal::Parse)?;
        if size > max_payload {
            return Err(Fatal::MaxPayload);
        }
        Ok(size)
    };

    let op = match name.as_str() {
        "INFO" => ServerOp::Info(Box::new(
            serde_json::from_str(rest).map_err(|_| Fatal::Parse)?,
        )),
        "PING" => ServerOp::Ping,
        "PONG" => ServerOp::Pong,
        "+OK" => ServerOp::Ok,
        "-ERR" => ServerOp::Err(rest.trim_matches('\'').to_string()),
        "MSG" => {
            let (subject, sid, reply, size) = match args[..] {
                [s, sid, n] => (s, sid, None, n),
                [s, sid, r, n] => (s, sid, Some(r), n),
                _ => return Err(Fatal::Parse),
            };
            let size = size_of(size)?;
            let Some(payload) = take_payload(buf, nl + 1, size)? else {
                return Ok(None);
            };
            return Ok(Some(ServerOp::Msg {
                subject: subject.into(),
                sid: sid.into(),
                reply: reply.map(Into::into),
                payload,
            }));
        }
        "HMSG" => {
            let (subject, sid, reply, hsize, size) = match args[..] {
                [s, sid, h, n] => (s, sid, None, h, n),
                [s, sid, r, h, n] => (s, sid, Some(r), h, n),
                _ => return Err(Fatal::Parse),
            };
            let header_len: usize = hsize.parse().map_err(|_| Fatal::Parse)?;
            let size = size_of(size)?;
            if header_len > size {
                return Err(Fatal::Parse);
            }
            let Some(payload) = take_payload(buf, nl + 1, size)? else {
                return Ok(None);
            };
            return Ok(Some(ServerOp::HMsg {
                subject: subject.into(),
                sid: sid.into(),
                reply: reply.map(Into::into),
                header_len,
                payload,
            }));
        }
        "" => {
            buf.advance(nl + 1);
            return parse_server(buf, max_payload);
        }
        _ => return Err(Fatal::UnknownOp),
    };
    buf.advance(nl + 1);
    Ok(Some(op))
}

/// One operation line, read but not yet consumed: the buffer still holds
/// it, so an operation whose payload has not arrived can be left whole.
struct Line {
    /// Where the line's `\n` is in the buffer.
    nl: usize,
    /// The operation's name, upper case.
    name: String,
    /// Everything after the name, trimmed.
    rest: String,
}

fn take_line(buf: &BytesMut) -> Result<Option<Line>, Fatal> {
    let Some(nl) = buf.iter().position(|&b| b == b'\n') else {
        if buf.len() > MAX_CONTROL_LINE {
            return Err(Fatal::ControlLine);
        }
        return Ok(None);
    };
    if nl > MAX_CONTROL_LINE {
        return Err(Fatal::ControlLine);
    }
    let line_end = if nl > 0 && buf[nl - 1] == b'\r' {
        nl - 1
    } else {
        nl
    };
    let line = std::str::from_utf8(&buf[..line_end]).map_err(|_| Fatal::Parse)?;
    let line = line.trim_start();
    let (name, rest) = match line.find(|c: char| c.is_ascii_whitespace()) {
        Some(i) => (&line[..i], line[i..].trim()),
        None => (line, ""),
    };
    Ok(Some(Line {
        nl,
        name: name.to_ascii_uppercase(),
        rest: rest.to_string(),
    }))
}

/// The `size` bytes after the line ending at `start`, then `\r\n`. Consumes
/// the line, the payload and its ending, or nothing if they have not all
/// arrived.
fn take_payload(buf: &mut BytesMut, start: usize, size: usize) -> Result<Option<Bytes>, Fatal> {
    let end = start + size;
    if buf.len() < end + 2 {
        return Ok(None);
    }
    if &buf[end..end + 2] != b"\r\n" {
        return Err(Fatal::Parse);
    }
    buf.advance(start);
    let payload = buf.split_to(size).freeze();
    buf.advance(2);
    Ok(Some(payload))
}

// depth: writing

/// `MSG <subject> <sid> [reply] <size>\r\n<payload>\r\n`
pub fn msg(subject: &str, sid: &str, reply: Option<&str>, payload: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(subject.len() + sid.len() + payload.len() + 32);
    out.extend_from_slice(b"MSG ");
    out.extend_from_slice(subject.as_bytes());
    out.push(b' ');
    out.extend_from_slice(sid.as_bytes());
    if let Some(r) = reply {
        out.push(b' ');
        out.extend_from_slice(r.as_bytes());
    }
    out.extend_from_slice(format!(" {}\r\n", payload.len()).as_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(b"\r\n");
    out.into()
}

/// `HMSG <subject> <sid> [reply] <header size> <total size>\r\n<headers><payload>\r\n`
pub fn hmsg(
    subject: &str,
    sid: &str,
    reply: Option<&str>,
    header_len: usize,
    payload: &[u8],
) -> Bytes {
    let mut out = Vec::with_capacity(subject.len() + sid.len() + payload.len() + 40);
    out.extend_from_slice(b"HMSG ");
    out.extend_from_slice(subject.as_bytes());
    out.push(b' ');
    out.extend_from_slice(sid.as_bytes());
    if let Some(r) = reply {
        out.push(b' ');
        out.extend_from_slice(r.as_bytes());
    }
    out.extend_from_slice(format!(" {} {}\r\n", header_len, payload.len()).as_bytes());
    out.extend_from_slice(payload);
    out.extend_from_slice(b"\r\n");
    out.into()
}

/// `-ERR <text>\r\n`
pub fn err(text: &str) -> Bytes {
    format!("-ERR {text}\r\n").into()
}

/// `CONNECT <json>\r\n`
pub fn connect(opts: &Connect) -> Bytes {
    let json = serde_json::to_string(opts).expect("CONNECT options are plain JSON");
    format!("CONNECT {json}\r\n").into()
}

/// `PUB <subject> [reply] <size>\r\n<payload>\r\n`
pub fn publish(subject: &str, reply: Option<&str>, payload: &[u8]) -> Bytes {
    let head = match reply {
        Some(r) => format!("PUB {subject} {r} {}\r\n", payload.len()),
        None => format!("PUB {subject} {}\r\n", payload.len()),
    };
    framed(head, &[payload])
}

/// `HPUB <subject> [reply] <header size> <total size>\r\n<headers><payload>\r\n`
pub fn hpublish(subject: &str, reply: Option<&str>, headers: &[u8], payload: &[u8]) -> Bytes {
    let (h, total) = (headers.len(), headers.len() + payload.len());
    let head = match reply {
        Some(r) => format!("HPUB {subject} {r} {h} {total}\r\n"),
        None => format!("HPUB {subject} {h} {total}\r\n"),
    };
    framed(head, &[headers, payload])
}

/// `SUB <subject> [queue] <sid>\r\n`
pub fn sub(subject: &str, queue: Option<&str>, sid: &str) -> Bytes {
    match queue {
        Some(q) => format!("SUB {subject} {q} {sid}\r\n"),
        None => format!("SUB {subject} {sid}\r\n"),
    }
    .into()
}

/// `UNSUB <sid> [max]\r\n`
pub fn unsub(sid: &str, max: Option<u64>) -> Bytes {
    match max {
        Some(n) => format!("UNSUB {sid} {n}\r\n"),
        None => format!("UNSUB {sid}\r\n"),
    }
    .into()
}

fn framed(head: String, parts: &[&[u8]]) -> Bytes {
    let mut out = head.into_bytes();
    for part in parts {
        out.extend_from_slice(part);
    }
    out.extend_from_slice(b"\r\n");
    out.into()
}

// depth: headers

/// The header block of HPUB and HMSG: a `NATS/1.0` line, which a server's
/// own messages end with a status, then `Name: value` lines and an empty
/// one.
pub mod headers {
    /// The first line of every header block.
    pub const VERSION: &str = "NATS/1.0";

    /// A header block, read.
    #[derive(Debug, Default, Clone, PartialEq)]
    pub struct Block {
        /// The status a server put on the first line, such as 503 for a
        /// request no one answered.
        pub status: Option<u16>,
        /// The words after the status, if any.
        pub description: Option<String>,
        /// In the order sent. A name may repeat.
        pub fields: Vec<(String, String)>,
    }

    /// Whether `name` and `value` can go in a block: a name with no colon,
    /// space or control character, a value with no line break.
    pub fn valid(name: &str, value: &str) -> bool {
        !name.is_empty()
            && !name.bytes().any(|b| b == b':' || b <= b' ' || b == 0x7f)
            && !value.bytes().any(|b| b == b'\r' || b == b'\n')
    }

    /// The block for `fields`. The caller checks each with [`valid`].
    pub fn encode(fields: &[(String, String)]) -> Vec<u8> {
        let mut out = format!("{VERSION}\r\n");
        for (name, value) in fields {
            out.push_str(&format!("{name}: {value}\r\n"));
        }
        out.push_str("\r\n");
        out.into_bytes()
    }

    /// Reads a block. `None` if it does not start with [`VERSION`] or is
    /// not text.
    pub fn decode(block: &[u8]) -> Option<Block> {
        let text = std::str::from_utf8(block).ok()?;
        let mut lines = text.split("\r\n");
        let first = lines.next()?.strip_prefix(VERSION)?.trim();
        let mut out = Block::default();
        if !first.is_empty() {
            let (code, words) = match first.split_once(' ') {
                Some((c, w)) => (c, Some(w.trim())),
                None => (first, None),
            };
            out.status = Some(code.parse().ok()?);
            out.description = words.filter(|w| !w.is_empty()).map(String::from);
        }
        for line in lines {
            if let Some((name, value)) = line.split_once(':') {
                out.fields.push((name.trim().into(), value.trim().into()));
            }
        }
        Some(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(input: &str) -> Result<Option<Op>, Fatal> {
        parse(&mut BytesMut::from(input), 1024)
    }

    #[test]
    fn simple_ops() {
        assert_eq!(one("PING\r\n"), Ok(Some(Op::Ping)));
        assert_eq!(one("pong\n"), Ok(Some(Op::Pong)));
        assert_eq!(one("PING"), Ok(None));
        assert_eq!(one("NOPE\r\n"), Err(Fatal::UnknownOp));
    }

    #[test]
    fn sub_and_unsub() {
        assert_eq!(
            one("SUB foo.* q 7\r\n"),
            Ok(Some(Op::Sub {
                subject: "foo.*".into(),
                queue: Some("q".into()),
                sid: "7".into()
            }))
        );
        assert_eq!(
            one("UNSUB 7 3\r\n"),
            Ok(Some(Op::Unsub {
                sid: "7".into(),
                max: Some(3)
            }))
        );
        assert_eq!(one("SUB foo\r\n"), Err(Fatal::Parse));
    }

    #[test]
    fn pub_waits_for_payload() {
        let mut buf = BytesMut::from("PUB foo r 5\r\nhel");
        assert_eq!(parse(&mut buf, 1024), Ok(None));
        assert_eq!(buf.len(), 16, "nothing consumed while waiting");
        buf.extend_from_slice(b"lo\r\nPING\r\n");
        assert_eq!(
            parse(&mut buf, 1024),
            Ok(Some(Op::Pub {
                subject: "foo".into(),
                reply: Some("r".into()),
                payload: Bytes::from_static(b"hello")
            }))
        );
        assert_eq!(parse(&mut buf, 1024), Ok(Some(Op::Ping)));
        assert!(buf.is_empty());
    }

    #[test]
    fn payload_limits() {
        assert_eq!(one("PUB foo 2000\r\n"), Err(Fatal::MaxPayload));
        assert_eq!(one("PUB foo 2\r\nabc\r\n"), Err(Fatal::Parse));
        let long = format!("SUB {} 1", "a".repeat(MAX_CONTROL_LINE + 1));
        assert_eq!(one(&long), Err(Fatal::ControlLine));
    }

    #[test]
    fn hpub() {
        let h = "NATS/1.0\r\nA: b\r\n\r\n";
        let input = format!("HPUB foo {} {}\r\n{h}hi\r\n", h.len(), h.len() + 2);
        let Ok(Some(Op::HPub {
            header_len,
            payload,
            ..
        })) = one(&input)
        else {
            panic!("no HPUB");
        };
        assert_eq!(header_len, h.len());
        assert_eq!(&payload[header_len..], b"hi");
    }

    #[test]
    fn connect_defaults() {
        let Ok(Some(Op::Connect(c))) = one("CONNECT {\"verbose\":true,\"lang\":\"rust\"}\r\n")
        else {
            panic!("no CONNECT");
        };
        assert!(c.verbose);
        assert!(c.echo, "echo defaults to true");
        assert!(!c.headers);
    }

    fn server(input: &str) -> Result<Option<ServerOp>, Fatal> {
        parse_server(&mut BytesMut::from(input), 1024)
    }

    #[test]
    fn what_a_server_sends() {
        assert_eq!(server("PING\r\n"), Ok(Some(ServerOp::Ping)));
        assert_eq!(server("+OK\r\n"), Ok(Some(ServerOp::Ok)));
        assert_eq!(
            server("-ERR 'Authorization Violation'\r\n"),
            Ok(Some(ServerOp::Err("Authorization Violation".into())))
        );
        let Ok(Some(ServerOp::Info(info))) =
            server("INFO {\"server_id\":\"N1\",\"headers\":true,\"max_payload\":9,\"x\":1}\r\n")
        else {
            panic!("no INFO");
        };
        assert_eq!(
            (info.server_id.as_str(), info.headers, info.max_payload),
            ("N1", true, 9)
        );
        assert_eq!(server("SUB foo 1\r\n"), Err(Fatal::UnknownOp));
    }

    #[test]
    fn msg_and_hmsg_round_trip_through_the_frames_a_server_writes() {
        let mut buf = BytesMut::from(&msg("a.b", "7", Some("r"), b"hello")[..]);
        let h = headers::encode(&[("A".into(), "b".into())]);
        let mut both = h.clone();
        both.extend_from_slice(b"hi");
        buf.extend_from_slice(&hmsg("a.c", "8", None, h.len(), &both));
        assert_eq!(
            parse_server(&mut buf, 1024),
            Ok(Some(ServerOp::Msg {
                subject: "a.b".into(),
                sid: "7".into(),
                reply: Some("r".into()),
                payload: Bytes::from_static(b"hello")
            }))
        );
        let Ok(Some(ServerOp::HMsg {
            header_len,
            payload,
            ..
        })) = parse_server(&mut buf, 1024)
        else {
            panic!("no HMSG");
        };
        let block = headers::decode(&payload[..header_len]).unwrap();
        assert_eq!(block.fields, vec![("A".to_string(), "b".to_string())]);
        assert_eq!(&payload[header_len..], b"hi");
        assert!(buf.is_empty());
    }

    #[test]
    fn what_a_client_writes_is_what_a_server_reads() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&connect(&Connect {
            auth_token: Some("t".into()),
            echo: true,
            headers: true,
            ..Connect::default()
        }));
        buf.extend_from_slice(&sub("foo.*", Some("q"), "3"));
        buf.extend_from_slice(&unsub("3", Some(2)));
        buf.extend_from_slice(&publish("foo.a", Some("r"), b"x"));
        buf.extend_from_slice(&hpublish("foo.b", None, b"NATS/1.0\r\n\r\n", b"y"));
        let mut ops = Vec::new();
        while let Some(op) = parse(&mut buf, 1024).unwrap() {
            ops.push(op);
        }
        assert_eq!(ops.len(), 5);
        let Op::Connect(c) = &ops[0] else {
            panic!("no CONNECT");
        };
        assert_eq!(c.auth_token.as_deref(), Some("t"));
        assert!(c.headers && c.echo && c.user.is_none());
        assert_eq!(
            ops[2],
            Op::Unsub {
                sid: "3".into(),
                max: Some(2)
            }
        );
        assert!(matches!(&ops[4], Op::HPub { header_len: 12, .. }));
    }

    #[test]
    fn a_status_line_is_read() {
        let b = headers::decode(b"NATS/1.0 503\r\n\r\n").unwrap();
        assert_eq!((b.status, b.description), (Some(503), None));
        let b = headers::decode(b"NATS/1.0 408 Request Timeout\r\nX: 1\r\n\r\n").unwrap();
        assert_eq!(b.status, Some(408));
        assert_eq!(b.description.as_deref(), Some("Request Timeout"));
        assert_eq!(b.fields.len(), 1);
        assert!(headers::decode(b"HTTP/1.1 200\r\n\r\n").is_none());
        assert!(!headers::valid("a:b", "x") && !headers::valid("a", "x\ny"));
    }
}
