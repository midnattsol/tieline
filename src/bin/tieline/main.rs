//! Inspect or call any Tieline endpoint.
mod coordination;
mod inspect;
use serde_json::json;
use std::{
    env,
    io::{self, Write},
    time::Duration,
};
use tieline::{Client, Request};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const USAGE: &str = concat!(
    "tieline discover | doctor [TARGET] | describe TARGET | check [--socket] TARGET [--topic TOPIC] [--probe-limit]\n",
    "tieline watch TARGET [TOPIC] | call TARGET OP [PARAMS_JSON] | call TARGET < request.json\n",
    "tieline listen SOCKET TOPIC [CURSOR EPOCH] | trace SOCKET SESSION\n",
    "tieline capsule export SOCKET SESSION TASK | capsule import SOCKET SESSION\n",
    "tieline serve SOCKET DIRECTORY < credentials.json (requires persistence)\n",
    "TARGET is a socket path, service name or tool@pid. Set TIELINE_TOKEN for a single target."
);
fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let token = env::var("TIELINE_TOKEN").ok();
    match args.as_slice() {
        [cmd] if matches!(cmd.as_str(), "-h" | "--help" | "help") => {
            println!("{USAGE}");
            Ok(())
        }
        [cmd] if matches!(cmd.as_str(), "discover" | "doctor") => {
            inspect::discover(cmd == "doctor")
        }
        [cmd, rest @ ..] if matches!(cmd.as_str(), "check" | "doctor") => {
            inspect::run(cmd, rest, token.as_deref())
        }
        [cmd, target, rest @ ..] if cmd == "watch" && rest.len() <= 1 => {
            let mut session = Client::new(inspect::resolve(target)?).connect_session()?;
            let topic = rest.first().map_or("*", String::as_str);
            session.subscribe_with_token(&[topic], token.as_deref())?;
            let mut out = io::stdout().lock();
            session.listen(|ev| tieline::write_frame(&mut out, &ev).map_err(io::Error::other))?;
            Ok(())
        }
        [cmd, target, rest @ ..] if cmd == "call" || cmd == "describe" => {
            let socket = inspect::resolve(target)?;
            let mut req = match (cmd.as_str(), rest) {
                ("describe", []) => Request::new("describe", json!({})),
                ("call", []) => serde_json::from_reader(io::stdin().lock())?,
                ("call", [op]) => Request::new(op, json!({})),
                ("call", [op, params]) => Request::new(op, serde_json::from_str(params)?),
                _ => return Err(USAGE.into()),
            };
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
        _ => coordination::run(&args),
    }
}
