//! Session-scoped CLI. Resolve identity and perform the action on the same connection.
use super::{Result, help, output::Output};
use serde_json::json;
use std::env;
use tieline::{Client, Request};

type Action<'a> = (String, serde_json::Value, Option<(&'static str, &'a str)>);

fn action<'a>(cmd: &str, args: &'a [String]) -> Result<Action<'a>> {
    Ok(match (cmd, args) {
        ("whoami", []) => ("agent.identity".into(), json!({}), None),
        ("ping", [to, id]) => ("agent.ping".into(), json!({"id":id}), Some(("to", to))),
        ("access", [op, rest @ ..]) if op == "list" && rest.len() <= 1 => {
            ("grant.list".into(), json!({"after":rest.first()}), None)
        }
        ("access", [op, id]) if op == "get" => ("grant.get".into(), json!({"id":id}), None),
        ("access", [op, id, revision]) if matches!(op.as_str(), "approve" | "deny" | "revoke") => (
            format!("grant.{op}"),
            json!({"id":id,"revision":revision}),
            None,
        ),
        ("access", [op, name, resource, action, seconds, id, rest @ ..])
            if matches!(op.as_str(), "request" | "create" | "policy") && rest.len() <= 1 =>
        {
            let seconds = seconds
                .parse::<u64>()
                .ok()
                .filter(|n| (1..=3600).contains(n))
                .ok_or_else(|| help::invalid(cmd, "Expected 1..3600 seconds."))?;
            let key = if op == "request" { "owner" } else { "subject" };
            (
                format!("grant.{op}"),
                json!({"resource":resource,"action":action,"id":id,
                "ttl_ms":seconds*1000,"reason":rest.first().map_or("",String::as_str)}),
                Some((key, name)),
            )
        }
        _ => return Err(help::invalid(cmd, "Missing or unexpected arguments.").into()),
    })
}

pub(super) fn run(cmd: &str, args: &[String], output: Output) -> Result<()> {
    let (op, mut params, peer) = action(cmd, args)?;
    let socket = env::var_os("TIELINE_SOCKET").ok_or("Set TIELINE_SOCKET.")?;
    let token = env::var("TIELINE_TOKEN").map_err(|_| "Set TIELINE_TOKEN.")?;
    let mut client = Client::new(socket).connect_session()?;
    let identity = client.call(&Request::new("agent.identity", json!({})).with_token(&token))?;
    if cmd == "whoami" || !identity.ok {
        return output.reply(identity, false);
    }
    let session = identity
        .data
        .as_ref()
        .and_then(|d| d["session_id"].as_str())
        .ok_or("Missing session ID")?;
    params["session_id"] = json!(session);
    if let Some((key, name)) = peer {
        let local = match name.split_once('/') {
            Some((scope, name)) if scope == session => name,
            Some(_) => return Err("Participant belongs to another session.".into()),
            None => name,
        };
        params[key] = json!(local);
    }
    output.reply(
        client.call(&Request::new(op, params).with_token(token))?,
        false,
    )
}
