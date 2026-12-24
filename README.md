# nats-server-rs

A minimal core [NATS](https://nats.io) server in Rust. The official
clients connect to it unchanged.

Built: publish and subscribe, `*` and `>` wildcards, queue groups,
request-reply with no-responders, headers, token or user/password auth,
keepalive pings, slow-consumer cutoff.

Not built: TLS, JetStream, clustering, leaf nodes, accounts, NKEY/JWT
auth, the monitoring port.

## Run it

```sh
cargo run --release -- -p 4222
```

It listens on loopback by default; pass `-a 0.0.0.0` to accept other
hosts. Auth secrets are read from files:

```sh
nats-server-rs --token-file ./token
nats-server-rs --user alice --pass-file ./password
```

## Embed it

```rust
let server = nats_server::Server::bind(nats_server::Config::default()).await?;
server.serve().await?;
```

## The client

`nats_server::client` is a small client over the same parser: publish,
subscribe, request, headers, token or user/password auth. Not built: TLS,
reconnecting.

```rust
use nats_server::client::{Client, Options};

let nc = Client::connect("127.0.0.1:4222", Options::default()).await?;
let mut sub = nc.subscribe("orders.>", None).await?;
nc.publish("orders.new", b"one").await?;
let message = sub.next().await;
```

## Test

```sh
cargo test
```

`tests/client.rs` drives the server with the official `async-nats`
client; `tests/raw.rs` types the wire protocol by hand;
`tests/own_client.rs` drives it with this crate's client, alone and
beside the official one.
