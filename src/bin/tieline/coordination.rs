//! Coordination client commands and optional persistent server.
use super::{Result, help};
use serde_json::{Value, json};
#[cfg(feature = "persistence")]
use std::io::Write;
use std::{
    env,
    io::{self, IsTerminal},
};
#[cfg(feature = "persistence")]
use tieline::{CapabilityScope, Grant, ServerConfig, agents};
use tieline::{Client, Request};
#[cfg(feature = "persistence")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Credential {
    session_id: String,
    agent: String,
    token: String,
}

#[cfg(feature = "persistence")]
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
    let _server = agents::bind_persistent_authorized(
        ServerConfig::new(socket),
        512,
        4096,
        dir,
        move |token: Option<&str>, _| {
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
    let mut req = Request::new(op, params).with_token(
        env::var("TIELINE_TOKEN").map_err(|_| "Set TIELINE_TOKEN to authenticate this session.")?,
    );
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

pub(super) fn run(args: &[String]) -> Result<()> {
    let cmd = &args[0];
    match args {
        #[cfg(not(feature = "persistence"))]
        [cmd, ..] if cmd == "serve" => Err(help::unavailable().into()),
        #[cfg(feature = "persistence")]
        [cmd, _, _] if cmd == "serve" && io::stdin().is_terminal() => {
            Err(help::invalid(cmd, "Pipe a credential array on stdin.").into())
        }
        [cmd, action, _, _]
            if cmd == "capsule" && action == "import" && io::stdin().is_terminal() =>
        {
            Err(help::invalid("capsule import", "Pipe a capsule on stdin.").into())
        }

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
        #[cfg(feature = "persistence")]
        [cmd, socket, dir] if cmd == "serve" => serve(socket.clone(), dir.clone()),
        _ => {
            let topic = match args {
                [_, action, ..]
                    if cmd == "capsule" && matches!(action.as_str(), "import" | "export") =>
                {
                    format!("capsule {action}")
                }
                _ => cmd.to_string(),
            };
            Err(help::invalid(&topic, "Missing or unexpected arguments.").into())
        }
    }
}
