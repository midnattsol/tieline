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
    let cmd = args[0].as_str();
    let rest = &args[1..];
    validate_flags(cmd, rest)?;
    match (cmd, rest) {
        ("whoami" | "ping" | "access", _) => participant::run(cmd, rest, output),
        ("discover" | "doctor", []) => inspect::discover(cmd == "doctor", output),
        ("check" | "doctor", _) => inspect::run(cmd, rest, token.as_deref(), output),
        ("watch", [target, topics @ ..]) if topics.len() <= 1 => {
            watch(target, topics, token.as_deref(), output)
        }
        ("call" | "describe", [target, args @ ..]) => call(cmd, target, args, token, output),
        ("listen", [socket, topic, tail @ ..]) => listen(socket, topic, tail, token.as_deref()),
        ("serve" | "capsule" | "trace", _) => coordination::run(cmd, rest),
        _ => Err(help::invalid(cmd, "Missing or unexpected arguments.").into()),
    }
}

fn validate_flags(cmd: &str, args: &[String]) -> Result<()> {
    for flag in args {
        if flag.starts_with('-')
            && flag.len() > 1
            && !(matches!(cmd, "doctor" | "check")
                && matches!(flag.as_str(), "--socket" | "--topic" | "--probe-limit"))
        {
            return Err(help::invalid(cmd, &format!("Unknown option {flag:?}.")).into());
        }
    }
    Ok(())
}

fn watch(target: &str, rest: &[String], token: Option<&str>, output: Output) -> Result<()> {
    let mut session = Client::new(inspect::resolve(target)?).connect_session()?;
    let topic = rest.first().map_or("*", String::as_str);
    session.subscribe_with_token(&[topic], token)?;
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

fn call(
    cmd: &str,
    target: &str,
    rest: &[String],
    token: Option<String>,
    output: Output,
) -> Result<()> {
    let mut req = request(cmd, rest)?;
    if token.is_some() {
        req.token = token;
    }
    let timeout = Duration::from_millis(req.timeout_ms.unwrap_or(30000).min(600000) + 2000);
    let client = Client::new(inspect::resolve(target)?).with_timeout(timeout);
    let result = if cmd == "describe" {
        client.describe(&req)
    } else {
        client.call(&req)
    }
    .map_err(|e| {
        format!("Cannot call {target:?} ({e}). Run 'tieline discover' to check the target.")
    })?;
    output.reply(result, cmd == "describe")
}

fn listen(socket: &str, topic: &str, rest: &[String], token: Option<&str>) -> Result<()> {
    let (cursor, epoch) = match rest {
        [] => (0, None),
        [n, epoch] => (
            n.parse()
                .map_err(|_| help::invalid("listen", "Cursor must be a non-negative integer."))?,
            Some(epoch.as_str()),
        ),
        _ => return Err(help::invalid("listen", "Provide cursor and epoch together.").into()),
    };
    let mut out = io::stdout().lock();
    Client::new(socket).follow(&[topic], cursor, epoch, token, |epoch, event| {
        let frame = json!({"epoch":epoch,"frame":event});
        writeln!(out, "{frame}")?;
        out.flush()?;
        Ok(true)
    })?;
    Ok(())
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
