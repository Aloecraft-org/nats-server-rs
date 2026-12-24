//! The wire protocol by hand, as a telnet user would type it: the edges a
//! client library hides (errors, keepalive, verbose mode, cutoffs).

use std::time::Duration;

use nats_server::{Auth, Config, Server};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

const WAIT: Duration = Duration::from_secs(5);

async fn start(config: Config) -> std::net::SocketAddr {
    let server = Server::bind(Config {
        addr: "127.0.0.1:0".parse().unwrap(),
        ..config
    })
    .await
    .unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(server.serve());
    addr
}

struct Raw {
    rd: BufReader<tokio::net::tcp::OwnedReadHalf>,
    wr: tokio::net::tcp::OwnedWriteHalf,
}

impl Raw {
    /// Connects and reads the INFO line.
    async fn open(addr: std::net::SocketAddr) -> (Raw, serde_json::Value) {
        let (rd, wr) = TcpStream::connect(addr).await.unwrap().into_split();
        let mut raw = Raw {
            rd: BufReader::new(rd),
            wr,
        };
        let info = raw.line().await;
        let json = info.strip_prefix("INFO ").expect("INFO first");
        (raw, serde_json::from_str(json).unwrap())
    }

    async fn send(&mut self, s: &str) {
        self.wr.write_all(s.as_bytes()).await.unwrap();
    }

    /// The next line, without its ending; "" once the server has closed.
    async fn line(&mut self) -> String {
        let mut s = String::new();
        tokio::time::timeout(WAIT, self.rd.read_line(&mut s))
            .await
            .expect("a line in time")
            .unwrap();
        s.trim_end().to_string()
    }

    async fn closed(&mut self) -> bool {
        let mut rest = Vec::new();
        matches!(
            tokio::time::timeout(WAIT, self.rd.read_to_end(&mut rest)).await,
            Ok(Ok(_))
        )
    }
}

#[tokio::test]
async fn info_then_ping_pong() {
    let addr = start(Config::default()).await;
    let (mut c, info) = Raw::open(addr).await;
    assert_eq!(info["headers"], true);
    assert_eq!(info["max_payload"], nats_server::DEFAULT_MAX_PAYLOAD);
    assert!(info.get("auth_required").is_none());
    c.send("ping\r\n").await;
    assert_eq!(c.line().await, "PONG");
}

#[tokio::test]
async fn pub_sub_by_hand_and_verbose() {
    let addr = start(Config::default()).await;
    let (mut c, _) = Raw::open(addr).await;
    c.send("CONNECT {\"verbose\":true}\r\n").await;
    assert_eq!(c.line().await, "+OK");
    c.send("SUB greet.* 9\r\n").await;
    assert_eq!(c.line().await, "+OK");
    c.send("PUB greet.joe inbox.1 5\r\nhello\r\n").await;
    assert_eq!(c.line().await, "MSG greet.joe 9 inbox.1 5");
    assert_eq!(c.line().await, "hello");
    assert_eq!(c.line().await, "+OK");
}

#[tokio::test]
async fn headers_stripped_for_a_client_without_them() {
    let addr = start(Config::default()).await;
    let (mut sub, _) = Raw::open(addr).await;
    sub.send("SUB h 1\r\nPING\r\n").await;
    assert_eq!(sub.line().await, "PONG");
    let (mut publ, _) = Raw::open(addr).await;
    let h = "NATS/1.0\r\nA: b\r\n\r\n";
    publ.send(&format!(
        "CONNECT {{\"headers\":true}}\r\nHPUB h {} {}\r\n{h}hi\r\n",
        h.len(),
        h.len() + 2
    ))
    .await;
    assert_eq!(sub.line().await, "MSG h 1 2");
    assert_eq!(sub.line().await, "hi");
}

#[tokio::test]
async fn echo_off_skips_own_messages() {
    let addr = start(Config::default()).await;
    let (mut c, _) = Raw::open(addr).await;
    c.send("CONNECT {\"echo\":false}\r\nSUB e 1\r\nPUB e 1\r\nx\r\nPING\r\n")
        .await;
    assert_eq!(c.line().await, "PONG");
}

#[tokio::test]
async fn invalid_subject_is_not_fatal() {
    let addr = start(Config::default()).await;
    let (mut c, _) = Raw::open(addr).await;
    c.send("SUB foo..bar 1\r\n").await;
    assert_eq!(c.line().await, "-ERR 'Invalid Subject'");
    c.send("PING\r\n").await;
    assert_eq!(c.line().await, "PONG");
}

#[tokio::test]
async fn unknown_operation_closes() {
    let addr = start(Config::default()).await;
    let (mut c, _) = Raw::open(addr).await;
    c.send("HELLO\r\n").await;
    assert_eq!(c.line().await, "-ERR 'Unknown Protocol Operation'");
    assert!(c.closed().await);
}

#[tokio::test]
async fn payload_over_the_limit_closes() {
    let addr = start(Config {
        max_payload: 8,
        ..Config::default()
    })
    .await;
    let (mut c, info) = Raw::open(addr).await;
    assert_eq!(info["max_payload"], 8);
    c.send("PUB big 9\r\n123456789\r\n").await;
    assert_eq!(c.line().await, "-ERR 'Maximum Payload Violation'");
    assert!(c.closed().await);
}

#[tokio::test]
async fn auth_required_before_anything_else() {
    let addr = start(Config {
        auth: Auth::Token("t".into()),
        ..Config::default()
    })
    .await;
    let (mut c, info) = Raw::open(addr).await;
    assert_eq!(info["auth_required"], true);
    c.send("SUB x 1\r\n").await;
    assert_eq!(c.line().await, "-ERR 'Authorization Violation'");
    assert!(c.closed().await);

    let (mut c, _) = Raw::open(addr).await;
    c.send("CONNECT {\"auth_token\":\"nope\"}\r\n").await;
    assert_eq!(c.line().await, "-ERR 'Authorization Violation'");
    assert!(c.closed().await);

    let (mut c, _) = Raw::open(addr).await;
    c.send("CONNECT {\"auth_token\":\"t\"}\r\nPING\r\n").await;
    assert_eq!(c.line().await, "PONG");
}

#[tokio::test]
async fn auth_timeout() {
    let addr = start(Config {
        auth: Auth::Token("t".into()),
        auth_timeout: Duration::from_millis(100),
        ..Config::default()
    })
    .await;
    let (mut c, _) = Raw::open(addr).await;
    assert_eq!(c.line().await, "-ERR 'Authentication Timeout'");
    assert!(c.closed().await);
}

#[tokio::test]
async fn unanswered_pings_close_a_stale_connection() {
    let addr = start(Config {
        ping_interval: Duration::from_millis(50),
        max_pings_out: 2,
        ..Config::default()
    })
    .await;
    let (mut c, _) = Raw::open(addr).await;
    assert_eq!(c.line().await, "PING");
    assert_eq!(c.line().await, "PING");
    assert_eq!(c.line().await, "-ERR 'Stale Connection'");
    assert!(c.closed().await);
}

#[tokio::test]
async fn answered_pings_keep_a_connection() {
    let addr = start(Config {
        ping_interval: Duration::from_millis(50),
        max_pings_out: 1,
        ..Config::default()
    })
    .await;
    let (mut c, _) = Raw::open(addr).await;
    for _ in 0..4 {
        assert_eq!(c.line().await, "PING");
        c.send("PONG\r\n").await;
    }
}

#[tokio::test]
async fn slow_consumer_is_cut_off() {
    let addr = start(Config {
        outbound_queue: 4,
        ..Config::default()
    })
    .await;
    let (mut slow, _) = Raw::open(addr).await;
    slow.send("SUB flood 1\r\nPING\r\n").await;
    assert_eq!(slow.line().await, "PONG");

    // The slow client stops reading; a fast one publishes until the
    // server gives up on it.
    let (mut fast, _) = Raw::open(addr).await;
    let chunk = "x".repeat(64 * 1024);
    let frame = format!("PUB flood {}\r\n{chunk}\r\n", chunk.len());
    for _ in 0..2000 {
        fast.send(&frame).await;
    }
    fast.send("PING\r\n").await;
    assert_eq!(fast.line().await, "PONG", "the publisher is not punished");

    // The slow client stops being fed: its connection closes long before
    // all 2000 messages could reach it.
    let mut all = Vec::new();
    let read = tokio::time::timeout(WAIT, slow.rd.read_to_end(&mut all)).await;
    assert!(read.is_ok(), "the slow client was never closed");
    assert!(
        all.len() < 2000 * chunk.len(),
        "the slow client got everything"
    );
}
