//! This crate's own client against this crate's server, and against the
//! official client through it.

use std::time::Duration;

use futures_util::StreamExt;
use nats_server::client::{Client, Error, Options};
use nats_server::{Auth, Config, Server};
use tokio::sync::{mpsc, oneshot};

const WAIT: Duration = Duration::from_secs(5);

/// A server on a free loopback port: its `host:port`, and what stops it.
async fn start(config: Config) -> (String, oneshot::Sender<()>) {
    let server = Server::bind(Config {
        addr: "127.0.0.1:0".parse().unwrap(),
        ..config
    })
    .await
    .unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve_until(async {
        let _ = stopped.await;
    }));
    (addr, stop)
}

async fn connect(addr: &str) -> Client {
    Client::connect(addr, Options::default()).await.unwrap()
}

fn fields(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect()
}

#[tokio::test]
async fn publish_and_subscribe_with_wildcards() {
    let (addr, _stop) = start(Config::default()).await;
    let a = connect(&addr).await;
    let b = connect(&addr).await;
    let mut exact = b.subscribe("orders.new", None).await.unwrap();
    let mut tail = b.subscribe("orders.>", None).await.unwrap();
    let mut other = b.subscribe("users.*", None).await.unwrap();
    b.flush().await.unwrap();
    a.publish("orders.new", b"one").await.unwrap();
    a.publish("orders.eu.new", b"two").await.unwrap();

    let m = tokio::time::timeout(WAIT, exact.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (m.subject.as_str(), &m.payload[..]),
        ("orders.new", &b"one"[..])
    );
    assert_eq!(m.sid, exact.sid());
    let m = tokio::time::timeout(WAIT, tail.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"one");
    let m = tokio::time::timeout(WAIT, tail.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(m.subject, "orders.eu.new");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), other.next())
            .await
            .is_err(),
        "users.* got an orders message"
    );
}

#[tokio::test]
async fn several_subscriptions_share_one_reader() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let (tx, mut rx) = mpsc::channel(16);
    let one = c.subscribe_into("a", None, tx.clone()).await.unwrap();
    let two = c.subscribe_into("b", None, tx).await.unwrap();
    c.publish("b", b"x").await.unwrap();
    c.publish("a", b"y").await.unwrap();
    let first = tokio::time::timeout(WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((first.sid, second.sid), (two, one));
}

#[tokio::test]
async fn queue_group_delivers_each_message_once() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let (tx, mut rx) = mpsc::channel(64);
    for _ in 0..3 {
        c.subscribe_into("work", Some("crew"), tx.clone())
            .await
            .unwrap();
    }
    for _ in 0..12 {
        c.publish("work", b"job").await.unwrap();
    }
    c.flush().await.unwrap();
    let mut got = 0;
    while tokio::time::timeout(Duration::from_millis(200), rx.recv())
        .await
        .is_ok()
    {
        got += 1;
    }
    assert_eq!(got, 12);
}

#[tokio::test]
async fn request_and_reply_with_headers() {
    let (addr, _stop) = start(Config::default()).await;
    let asker = connect(&addr).await;
    let answerer = connect(&addr).await;
    let mut sub = answerer.subscribe("time.now", None).await.unwrap();
    answerer.flush().await.unwrap();
    let serving = answerer.clone();
    tokio::spawn(async move {
        let m = sub.next().await.unwrap();
        assert_eq!(m.headers, fields(&[("Trace", "t-1")]));
        serving
            .publish_with(
                &m.reply.unwrap(),
                None,
                &fields(&[("Zone", "utc")]),
                b"noon",
            )
            .await
            .unwrap();
    });
    let answer = asker
        .request("time.now", &fields(&[("Trace", "t-1")]), b"?", WAIT)
        .await
        .unwrap();
    assert_eq!(&answer.payload[..], b"noon");
    assert_eq!(answer.headers, fields(&[("Zone", "utc")]));
    assert_eq!(answer.status, None);
}

#[tokio::test]
async fn a_request_no_one_answers_says_so_at_once() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let started = std::time::Instant::now();
    let answer = c.request("nobody.home", &[], b"?", WAIT).await;
    assert!(matches!(answer, Err(Error::NoResponders)), "{answer:?}");
    assert!(started.elapsed() < WAIT, "it waited for the timeout");
}

#[tokio::test]
async fn a_request_times_out_when_the_answer_never_comes() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let _deaf = c.subscribe("slow", None).await.unwrap();
    let answer = c
        .request("slow", &[], b"?", Duration::from_millis(100))
        .await;
    assert!(matches!(answer, Err(Error::Timeout)), "{answer:?}");
}

#[tokio::test]
async fn unsubscribe_now_and_after_a_count() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let mut sub = c.subscribe("n", None).await.unwrap();
    c.unsubscribe(sub.sid(), Some(2)).await.unwrap();
    for _ in 0..5 {
        c.publish("n", b"x").await.unwrap();
    }
    c.flush().await.unwrap();
    assert!(sub.next().await.is_some());
    assert!(tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .is_some());
    assert!(
        tokio::time::timeout(Duration::from_millis(200), sub.next())
            .await
            .is_err(),
        "a third message after UNSUB 2"
    );

    let (tx, mut rx) = mpsc::channel(4);
    let sid = c.subscribe_into("m", None, tx).await.unwrap();
    c.unsubscribe(sid, None).await.unwrap();
    c.publish("m", b"x").await.unwrap();
    c.flush().await.unwrap();
    assert!(rx.recv().await.is_none(), "its sender is dropped with it");
}

#[tokio::test]
async fn token_and_password_auth() {
    let (addr, _stop) = start(Config {
        auth: Auth::Token("s3cret".into()),
        ..Config::default()
    })
    .await;
    let with = |auth| Options {
        auth,
        ..Options::default()
    };
    let ok = Client::connect(&addr, with(Auth::Token("s3cret".into()))).await;
    assert!(ok.is_ok());
    assert!(ok.unwrap().info().auth_required);
    for auth in [Auth::Token("wrong".into()), Auth::None] {
        match Client::connect(&addr, with(auth)).await {
            Err(Error::Server(text)) => assert_eq!(text, "Authorization Violation"),
            other => panic!("not refused: {:?}", other.err()),
        }
    }

    let (addr, _stop) = start(Config {
        auth: Auth::User {
            user: "alice".into(),
            pass: "pw".into(),
        },
        ..Config::default()
    })
    .await;
    let alice = |pass: &str| {
        with(Auth::User {
            user: "alice".into(),
            pass: pass.into(),
        })
    };
    assert!(Client::connect(&addr, alice("pw")).await.is_ok());
    assert!(Client::connect(&addr, alice("no")).await.is_err());
}

#[tokio::test]
async fn what_cannot_be_sent_is_refused_before_it_is() {
    let (addr, _stop) = start(Config {
        max_payload: 8,
        ..Config::default()
    })
    .await;
    let c = connect(&addr).await;
    assert!(matches!(
        c.publish("a b", b"").await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.publish("a.*", b"").await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.subscribe("a.>.b", None).await.map(|_| ()),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        c.publish("a", b"123456789").await,
        Err(Error::TooLarge { size: 9, max: 8 })
    ));
    assert!(matches!(
        c.publish_with("a", None, &fields(&[("bad name", "v")]), b"")
            .await,
        Err(Error::Invalid(_))
    ));
    c.flush().await.unwrap();
    assert_eq!(c.closed(), None, "none of those reached the server");
}

#[tokio::test]
async fn close_ends_the_connection_and_says_who_did() {
    let (addr, _stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let mut sub = c.subscribe("x", None).await.unwrap();
    c.close();
    assert!(tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .is_none());
    assert_eq!(c.closed().as_deref(), Some("closed by its owner"));
    assert!(matches!(c.publish("x", b"").await, Err(Error::Closed(_))));
    assert!(matches!(c.flush().await, Err(Error::Closed(_))));
}

#[tokio::test]
async fn a_server_that_stops_closes_its_connections() {
    let (addr, stop) = start(Config::default()).await;
    let c = connect(&addr).await;
    let mut sub = c.subscribe("x", None).await.unwrap();
    c.flush().await.unwrap();
    stop.send(()).unwrap();
    assert!(tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        c.closed().as_deref(),
        Some("the server closed the connection")
    );
    assert!(Client::connect(&addr, Options::default()).await.is_err());
}

#[tokio::test]
async fn a_logged_in_client_outlives_the_auth_deadline() {
    let (addr, _stop) = start(Config {
        auth: Auth::Token("t".into()),
        auth_timeout: Duration::from_millis(50),
        ..Config::default()
    })
    .await;
    let c = Client::connect(
        &addr,
        Options {
            auth: Auth::Token("t".into()),
            ..Options::default()
        },
    )
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    c.flush().await.unwrap();
}

#[tokio::test]
async fn it_talks_to_the_official_client_through_the_server() {
    let (addr, _stop) = start(Config::default()).await;
    let ours = connect(&addr).await;
    let theirs = async_nats::connect(format!("nats://{addr}")).await.unwrap();

    // Theirs asks, ours answers.
    let mut sub = ours.subscribe("svc.echo", Some("workers")).await.unwrap();
    ours.flush().await.unwrap();
    let answering = ours.clone();
    tokio::spawn(async move {
        while let Some(m) = sub.next().await {
            let mut back = m.payload.to_vec();
            back.reverse();
            answering.publish(&m.reply.unwrap(), &back).await.unwrap();
        }
    });
    let answer = tokio::time::timeout(WAIT, theirs.request("svc.echo", "abc".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&answer.payload[..], b"cba");

    // Ours asks, theirs answers, with headers both ways.
    let mut their_sub = theirs.subscribe("svc.shout").await.unwrap();
    theirs.flush().await.unwrap();
    let their_client = theirs.clone();
    tokio::spawn(async move {
        let m = their_sub.next().await.unwrap();
        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Seen", m.headers.unwrap().get("Id").unwrap().as_str());
        their_client
            .publish_with_headers(m.reply.unwrap(), headers, "LOUD".into())
            .await
            .unwrap();
    });
    let answer = ours
        .request("svc.shout", &fields(&[("Id", "42")]), b"loud", WAIT)
        .await
        .unwrap();
    assert_eq!(&answer.payload[..], b"LOUD");
    assert_eq!(answer.headers, fields(&[("Seen", "42")]));
}
