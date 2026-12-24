//! The client protocol: what a client sends, parsed from a byte buffer, and
//! the lines the server writes back.
//!
//! Surface:
//! - `parse(buf, max_payload)`: takes one whole operation off the front of
//!   `buf`, or `None` until one has arrived.
//! - `Op`: the operations a client sends, one variant each:
//!   CONNECT, PUB, HPUB, SUB, UNSUB, PING, PONG.
//! - `Connect`: the CONNECT options this server reads.
//! - `Fatal`: the errors that end a connection, with the `-ERR` text each
//!   sends.
//! - `MAX_CONTROL_LINE`: the longest operation line before its payload.
//!
//! Operation names are case-insensitive. A line ends with `\r\n`; a bare
//! `\n` is accepted too, as nats-server does for telnet users.

use bytes::{Buf, Bytes, BytesMut};
use serde::Deserialize;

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

/// CONNECT options. Fields this server does not read are ignored.
#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default)]
pub struct Connect {
    pub verbose: bool,
    pub pedantic: bool,
    pub auth_token: Option<String>,
    pub user: Option<String>,
    pub pass: Option<String>,
    pub name: Option<String>,
    #[serde(default = "yes")]
    pub echo: bool,
    pub headers: bool,
    pub no_responders: bool,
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
    // Owned, so the buffer can be consumed while the line's arguments are
    // still in use.
    let line = std::str::from_utf8(&buf[..line_end])
        .map_err(|_| Fatal::Parse)?
        .to_string();
    let line = line.trim_start();
    let (name, rest) = match line.find(|c: char| c.is_ascii_whitespace()) {
        Some(i) => (&line[..i], line[i..].trim()),
        None => (line, ""),
    };
    let name = name.to_ascii_uppercase();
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
}
