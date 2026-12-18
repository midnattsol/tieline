//! Forward ordered notifications to a harness over stdout. Pass the last
//! processed sequence and epoch on restart. Never pass tokens via argv.

use std::{
    env,
    io::{self, Write},
};
use tieline::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = env::args().skip(1);
    let path = args.next().ok_or("missing socket")?;
    let topic = args.next().ok_or("missing topic")?;
    let cursor = args
        .next()
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    let epoch = args.next();
    if cursor > 0 && epoch.is_none() {
        return Err("missing epoch".into());
    }
    let token = env::var("TIELINE_TOKEN").ok();
    let mut session = Client::new(path).connect_session()?;
    let sub = session.subscribe_from(&[&topic], cursor, epoch.as_deref(), token.as_deref())?;
    let mut output = io::stdout().lock();
    session.listen(|event| {
        let frame = serde_json::json!({"epoch":sub.epoch,"frame":event});
        writeln!(output, "{frame}")?;
        output.flush()
    })?;
    Err("subscription closed".into())
}
