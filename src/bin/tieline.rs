//! Run a checkpointed coordination service or call any Tieline endpoint.
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    env,
    io::{self, Write},
    time::Duration,
};
use tieline::{CapabilityScope, Client, Grant, Request, ServerConfig, agents};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    session_id: String,
    agent: String,
    token: String,
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn serve(socket: String, dir: String) -> Result<()> {
    let entries: Vec<Credential> = serde_json::from_reader(io::stdin().lock())?;
    let mut identities: Vec<(Grant, agents::Identity)> = Vec::new();
    for entry in entries {
        if entry.token.is_empty()
            || identities
                .iter()
                .any(|(g, _)| g.matches_token(Some(&entry.token)))
        {
            return Err("empty or duplicate credential".into());
        }
        let who = agents::Identity {
            session_id: entry.session_id,
            agent: entry.agent,
        };
        if !who.is_valid() {
            return Err("invalid session or agent name".into());
        }
        identities.push((
            Grant::permanent(CapabilityScope::ReadWrite).with_token(entry.token),
            who,
        ));
    }
    if identities.is_empty() {
        return Err("no identities configured".into());
    }
    let _server = agents::bind_persistent(
        ServerConfig::new(socket),
        512,
        4096,
        dir,
        move |token, _| {
            identities
                .iter()
                .find(|(grant, _)| grant.matches_token(token))
                .map(|(_, who)| who.clone())
        },
    )?;
    println!("ready");
    io::stdout().flush()?;
    loop {
        std::thread::park();
    }
}

fn run_op(
    socket: &str,
    session: &str,
    op: &str,
    mut params: Value,
    cursor: Option<u64>,
) -> Result<Value> {
    params["session_id"] = json!(session);
    let mut req = Request::new(op, params).with_token(env::var("TIELINE_TOKEN")?);
    req.cursor = cursor;
    let reply = Client::new(socket).call(&req)?;
    if let Some(e) = reply.error {
        return Err(e.message.into());
    }
    Ok(reply.data.ok_or("empty response")?)
}

fn trace(socket: &str, session: &str) -> Result<()> {
    let mut cursor = 0;
    loop {
        let page = run_op(socket, session, "trace", json!({}), Some(cursor))?;
        if page["truncated"] == true {
            eprintln!("older entries expired");
        }
        for row in page["rows"].as_array().ok_or("missing rows")? {
            println!("{row}");
        }
        cursor = page["cursor"].as_u64().ok_or("invalid cursor")?;
        if page["head"] == cursor {
            return Ok(());
        }
    }
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let token = env::var("TIELINE_TOKEN").ok();
    const USAGE: &str = concat!(
        "usage: tieline serve SOCKET DIRECTORY < credentials.json | ",
        "call SOCKET < request.json | listen SOCKET TOPIC [CURSOR EPOCH] | ",
        "trace SOCKET SESSION | capsule export SOCKET SESSION TASK | capsule import SOCKET SESSION"
    );
    match args.as_slice() {
        [cmd, socket, session] if cmd == "trace" => trace(socket, session),
        [cmd, action, socket, session, task] if cmd == "capsule" && action == "export" => {
            println!(
                "{}",
                run_op(
                    socket,
                    session,
                    "capsule.export",
                    json!({"task":task}),
                    None
                )?
            );
            Ok(())
        }
        [cmd, action, socket, session] if cmd == "capsule" && action == "import" => {
            let capsule: Value = serde_json::from_reader(io::stdin().lock())?;
            println!(
                "{}",
                run_op(
                    socket,
                    session,
                    "capsule.import",
                    json!({"capsule":capsule}),
                    None
                )?
            );
            Ok(())
        }
        [cmd, socket, dir] if cmd == "serve" => serve(socket.clone(), dir.clone()),
        [cmd, socket] if cmd == "call" => {
            let mut req: Request = serde_json::from_reader(io::stdin().lock())?;
            if token.is_some() {
                req.token = token;
            }
            let timeout = Duration::from_millis(req.timeout_ms.unwrap_or(30000).min(600000) + 2000);
            let result = Client::new(socket).with_timeout(timeout).call(&req)?;
            println!("{}", serde_json::to_string(&result)?);
            if !result.ok {
                std::process::exit(1);
            }
            Ok(())
        }
        [cmd, socket, topic, rest @ ..] if cmd == "listen" => {
            let (cursor, epoch) = match rest {
                [] => (0, None),
                [n, epoch] => (n.parse()?, Some(epoch.as_str())),
                _ => return Err("expected cursor and epoch".into()),
            };
            let mut output = io::stdout().lock();
            Client::new(socket).follow(
                &[topic],
                cursor,
                epoch,
                token.as_deref(),
                |epoch, event| {
                    let frame = json!({"epoch":epoch,"frame":event});
                    writeln!(output, "{frame}")?;
                    output.flush()?;
                    Ok(true)
                },
            )?;
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}
