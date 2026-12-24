//! `nats-server-rs`: run the server from the command line.
//!
//! Surface (the flags):
//! - `-a, --addr <ip>`: address to listen on (default 127.0.0.1).
//! - `-p, --port <port>`: port to listen on (default 4222).
//! - `--name <name>`: the server name clients see.
//! - `--token-file <path>`: require this token (the file's first line).
//! - `--user <user> --pass-file <path>`: require this user and password.
//! - `--max-payload <bytes>`: largest message a client may publish.
//!
//! Secrets are read from files, not flags, so they stay out of the process
//! list. Errors are printed and the process exits with status 2.

use std::net::{IpAddr, SocketAddr};
use std::process::ExitCode;

use nats_server::{Auth, Config, Server};

const USAGE: &str = "usage: nats-server-rs [-a ADDR] [-p PORT] [--name NAME] \
[--token-file PATH | --user USER --pass-file PATH] [--max-payload BYTES]";

fn main() -> ExitCode {
    let config = match parse(std::env::args().skip(1)) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("nats-server-rs: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let rt = tokio::runtime::Runtime::new().expect("a tokio runtime");
    rt.block_on(async {
        let server = match Server::bind(config).await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("nats-server-rs: listen: {e}");
                return ExitCode::from(2);
            }
        };
        if let Ok(addr) = server.local_addr() {
            eprintln!("nats-server-rs: listening on {addr}");
        }
        match server.serve().await {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("nats-server-rs: {e}");
                ExitCode::from(2)
            }
        }
    })
}

// depth: flags

fn parse(mut args: impl Iterator<Item = String>) -> Result<Config, String> {
    let mut config = Config::default();
    let mut ip: IpAddr = config.addr.ip();
    let mut port = config.addr.port();
    let mut token_file = None;
    let mut user = None;
    let mut pass_file = None;
    while let Some(flag) = args.next() {
        let mut value = || args.next().ok_or(format!("{flag} needs a value"));
        match flag.as_str() {
            "-a" | "--addr" => ip = value()?.parse().map_err(|e| format!("--addr: {e}"))?,
            "-p" | "--port" => port = value()?.parse().map_err(|e| format!("--port: {e}"))?,
            "--name" => config.name = value()?,
            "--token-file" => token_file = Some(value()?),
            "--user" => user = Some(value()?),
            "--pass-file" => pass_file = Some(value()?),
            "--max-payload" => {
                config.max_payload = value()?
                    .parse()
                    .map_err(|e| format!("--max-payload: {e}"))?
            }
            "-h" | "--help" => return Err("help".into()),
            other => return Err(format!("unknown flag {other}")),
        }
    }
    config.addr = SocketAddr::new(ip, port);
    config.auth = match (token_file, user, pass_file) {
        (None, None, None) => Auth::None,
        (Some(t), None, None) => Auth::Token(secret(&t)?),
        (None, Some(user), Some(p)) => Auth::User {
            user,
            pass: secret(&p)?,
        },
        _ => return Err("use --token-file, or --user with --pass-file".into()),
    };
    Ok(config)
}

/// The first line of `path`, which must not be empty.
fn secret(path: &str) -> Result<String, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?;
    let line = text.lines().next().unwrap_or("").to_string();
    if line.is_empty() {
        return Err(format!("{path}: empty"));
    }
    Ok(line)
}
