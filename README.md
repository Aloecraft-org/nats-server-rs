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

## Test

```sh
cargo test
```

`tests/client.rs` drives the server with the official `async-nats`
client; `tests/raw.rs` types the wire protocol by hand.
