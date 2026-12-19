//! Inspect or call any Tieline endpoint.
mod coordination;
mod help;
mod inspect;
mod output;
mod participant;

use output::Output;
use serde_json::json;
use std::{
    env,
    io::{self, IsTerminal, Write},
    process::ExitCode,
    time::Duration,
};
use tieline::{Client, Request};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if e.downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::BrokenPipe)
            {
                return ExitCode::SUCCESS;
            }
            eprintln!("error: {e}");
            if e.is::<help::Usage>() {
                ExitCode::from(2)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

fn run() -> Result<()> {
    let mut args: Vec<_> = env::args().skip(1).collect();
    let output = Output::parse(&mut args)?;
    if help::requested(&args)? {
        return Ok(());
    }
    let token = env::var("TIELINE_TOKEN").ok();
    let cmd = &args[0];
    for flag in &args[1..] {
        if flag.starts_with('-')
            && flag.len() > 1
            && !(matches!(cmd.as_str(), "doctor" | "check")
                && matches!(flag.as_str(), "--socket" | "--topic" | "--probe-limit"))
        {
            return Err(help::invalid(cmd, &format!("Unknown option {flag:?}.")).into());
        }
    }
    match args.as_slice() {
        [_, rest @ ..] if matches!(cmd.as_str(), "whoami" | "ping" | "access") => {
            participant::run(cmd, rest, output)
        }
        [_] if matches!(cmd.as_str(), "discover" | "doctor") => {
            inspect::discover(cmd == "doctor", output)
        }
        [_, rest @ ..] if matches!(cmd.as_str(), "check" | "doctor") => {
            inspect::run(cmd, rest, token.as_deref(), output)
        }
        [_, target, rest @ ..] if cmd == "watch" && rest.len() <= 1 => {
            let mut session = Client::new(inspect::resolve(target)?).connect_session()?;
            let topic = rest.first().map_or("*", String::as_str);
            session.subscribe_with_token(&[topic], token.as_deref())?;
            if output == Output::Human {
                eprintln!("Watching {topic:?} on {target:?}. Press Ctrl+C to stop.")
            }
            let mut out = io::stdout().lock();
            session.listen(|ev| {
                if output == Output::Json {
                    serde_json::to_writer(&mut out, &ev)?;
                    writeln!(out)?;
                } else {
                    let seq = ev.seq.map(|n| format!("#{n}")).unwrap_or_default();
                    writeln!(out, "{seq:>7}  {}  {}", output::plain(&ev.event), ev.data)?;
                }
                out.flush()
            })?;
            Ok(())
        }
        [_, target, rest @ ..] if cmd == "call" || cmd == "describe" => {
            let mut req = request(cmd, rest)?;
            if token.is_some() {
                req.token = token;
            }
            let timeout = Duration::from_millis(req.timeout_ms.unwrap_or(30000).min(600000) + 2000);
            let result = Client::new(inspect::resolve(target)?)
                .with_timeout(timeout)
                .call(&req)
                .map_err(|e| {
                    format!(
                        "Cannot call {target:?} ({e}). Run 'tieline discover' to check the target."
                    )
                })?;
            output.reply(result, cmd == "describe")
        }
        [_, socket, topic, rest @ ..] if cmd == "listen" => {
            let (cursor, epoch) = match rest {
                [] => (0, None),
                [n, epoch] => (
                    n.parse().map_err(|_| {
                        help::invalid(cmd, "Cursor must be a non-negative integer.")
                    })?,
                    Some(epoch.as_str()),
                ),
                _ => return Err(help::invalid(cmd, "Provide cursor and epoch together.").into()),
            };
            let mut out = io::stdout().lock();
            Client::new(socket).follow(
                &[topic],
                cursor,
                epoch,
                token.as_deref(),
                |epoch, event| {
                    let frame = json!({"epoch":epoch,"frame":event});
                    writeln!(out, "{frame}")?;
                    out.flush()?;
                    Ok(true)
                },
            )?;
            Ok(())
        }
        _ if matches!(cmd.as_str(), "serve" | "capsule" | "trace") => coordination::run(&args),
        _ => Err(help::invalid(cmd, "Missing or unexpected arguments.").into()),
    }
}

fn request(cmd: &str, rest: &[String]) -> Result<Request> {
    let req = match (cmd, rest) {
        ("describe", []) => Request::new("describe", json!({})),
        ("call", []) if !io::stdin().is_terminal() => {
            let input = io::stdin().lock();
            serde_json::from_reader(input).map_err(|e| {
                if e.is_eof() {
                    help::invalid(cmd, "Provide an operation or pipe a complete JSON request.")
                } else {
                    help::invalid(cmd, &format!("Invalid request on stdin ({e})."))
                }
            })?
        }
        ("call", [op]) => Request::new(op, json!({})),
        ("call", [op, params]) => Request::new(
            op,
            serde_json::from_str(params)
                .map_err(|e| help::invalid(cmd, &format!("Invalid JSON parameters ({e}).")))?,
        ),
        _ => {
            return Err(
                help::invalid(cmd, "Expected a target and the arguments shown below.").into(),
            );
        }
    };
    Ok(req)
}
