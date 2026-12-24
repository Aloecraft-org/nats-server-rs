//! The official Rust client (async-nats) against this server: what a user
//! of NATS would actually do.

use std::time::Duration;

use futures_util::StreamExt;
use nats_server::{Auth, Config, Server};

async fn start(config: Config) -> String {
    let server = Server::bind(Config {
        addr: "127.0.0.1:0".parse().unwrap(),
        ..config
    })
    .await
    .unwrap();
    let url = format!("nats://{}", server.local_addr().unwrap());
    tokio::spawn(server.serve());
    url
}

const WAIT: Duration = Duration::from_secs(5);

#[tokio::test]
async fn publish_and_subscribe_with_wildcards() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let mut exact = nc.subscribe("orders.new").await.unwrap();
    let mut star = nc.subscribe("orders.*").await.unwrap();
    let mut tail = nc.subscribe("orders.>").await.unwrap();
    let mut other = nc.subscribe("users.*").await.unwrap();
    nc.publish("orders.new", "one".into()).await.unwrap();
    nc.publish("orders.eu.new", "two".into()).await.unwrap();
    nc.flush().await.unwrap();

    let m = tokio::time::timeout(WAIT, exact.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"one");
    let m = tokio::time::timeout(WAIT, star.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"one");
    let m = tokio::time::timeout(WAIT, tail.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"one");
    let m = tokio::time::timeout(WAIT, tail.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"two");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), other.next())
            .await
            .is_err(),
        "users.* got an orders message"
    );
}

#[tokio::test]
async fn two_connections() {
    let url = start(Config::default()).await;
    let a = async_nats::connect(&url).await.unwrap();
    let b = async_nats::connect(&url).await.unwrap();
    let mut sub = b.subscribe("chat").await.unwrap();
    b.flush().await.unwrap();
    a.publish("chat", "hi".into()).await.unwrap();
    let m = tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"hi");
}

#[tokio::test]
async fn queue_group_delivers_each_message_once() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let mut w1 = nc.queue_subscribe("jobs", "workers".into()).await.unwrap();
    let mut w2 = nc.queue_subscribe("jobs", "workers".into()).await.unwrap();
    let mut watcher = nc.subscribe("jobs").await.unwrap();
    nc.flush().await.unwrap();
    for i in 0..20 {
        nc.publish("jobs", format!("{i}").into()).await.unwrap();
    }
    nc.flush().await.unwrap();

    for _ in 0..20 {
        tokio::time::timeout(WAIT, watcher.next())
            .await
            .unwrap()
            .unwrap();
    }
    let (mut n1, mut n2) = (0, 0);
    while n1 + n2 < 20 {
        tokio::select! {
            Some(_) = w1.next() => n1 += 1,
            Some(_) = w2.next() => n2 += 1,
            _ = tokio::time::sleep(WAIT) => panic!("only {} of 20 jobs arrived", n1 + n2),
        }
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), async {
            tokio::select! { _ = w1.next() => {}, _ = w2.next() => {} }
        })
        .await
        .is_err(),
        "a job was delivered twice"
    );
    assert!(n1 > 0 && n2 > 0, "one worker got everything: {n1} / {n2}");
}

#[tokio::test]
async fn request_reply() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let mut service = nc.subscribe("time.now").await.unwrap();
    let responder = nc.clone();
    tokio::spawn(async move {
        while let Some(m) = service.next().await {
            let reply = m.reply.unwrap();
            responder.publish(reply, "noon".into()).await.unwrap();
        }
    });
    nc.flush().await.unwrap();
    let answer = tokio::time::timeout(WAIT, nc.request("time.now", "".into()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&answer.payload[..], b"noon");
}

#[tokio::test]
async fn request_with_no_responders_fails_fast() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let err = tokio::time::timeout(WAIT, nc.request("nobody.home", "".into()))
        .await
        .expect("no-responders should answer before the client's timeout")
        .unwrap_err();
    assert_eq!(err.kind(), async_nats::RequestErrorKind::NoResponders);
}

#[tokio::test]
async fn headers_round_trip() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let mut sub = nc.subscribe("h").await.unwrap();
    nc.flush().await.unwrap();
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Trace-Id", "abc123");
    nc.publish_with_headers("h", headers, "body".into())
        .await
        .unwrap();
    let m = tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"body");
    let got = m.headers.unwrap();
    assert_eq!(got.get("Trace-Id").unwrap().as_str(), "abc123");
}

#[tokio::test]
async fn token_auth() {
    let url = start(Config {
        auth: Auth::Token("s3cret".into()),
        ..Config::default()
    })
    .await;
    let ok = async_nats::ConnectOptions::with_token("s3cret".into())
        .connect(&url)
        .await
        .unwrap();
    ok.flush().await.unwrap();

    let bad = async_nats::ConnectOptions::with_token("wrong".into())
        .connect(&url)
        .await;
    assert!(bad.is_err(), "a wrong token was let in");
}

#[tokio::test]
async fn user_and_password_auth() {
    let url = start(Config {
        auth: Auth::User {
            user: "alice".into(),
            pass: "pw".into(),
        },
        ..Config::default()
    })
    .await;
    let nc = async_nats::ConnectOptions::with_user_and_password("alice".into(), "pw".into())
        .connect(&url)
        .await
        .unwrap();
    let mut sub = nc.subscribe("x").await.unwrap();
    nc.publish("x", "y".into()).await.unwrap();
    let m = tokio::time::timeout(WAIT, sub.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&m.payload[..], b"y");

    let wrong = async_nats::ConnectOptions::with_user_and_password("alice".into(), "no".into())
        .connect(&url)
        .await;
    assert!(wrong.is_err(), "a wrong password was let in");
}

#[tokio::test]
async fn unsubscribe_after_max() {
    let url = start(Config::default()).await;
    let nc = async_nats::connect(&url).await.unwrap();
    let mut sub = nc.subscribe("limited").await.unwrap();
    sub.unsubscribe_after(2).await.unwrap();
    nc.flush().await.unwrap();
    for i in 0..5 {
        nc.publish("limited", format!("{i}").into()).await.unwrap();
    }
    nc.flush().await.unwrap();
    let mut got = Vec::new();
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(500), sub.next()).await {
        got.push(m.payload);
    }
    assert_eq!(got.len(), 2);
}
