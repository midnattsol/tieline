//! Terminal views. Pipes keep the original compact JSON frames.
use super::{Result, help::Usage};
use serde_json::Value;
use std::{
    env,
    io::{self, IsTerminal},
};
use tieline::{Manifest, OpEffect, Response};

pub(super) fn heading(text: &str) -> String {
    if io::stdout().is_terminal()
        && env::var_os("NO_COLOR").is_none()
        && env::var("TERM").as_deref() != Ok("dumb")
    {
        format!("\x1b[1m{text}\x1b[0m")
    } else {
        text.to_owned()
    }
}

// Service names, summaries and paths can contain terminal control sequences.
pub(super) fn plain(s: &str) -> String {
    s.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Output {
    Json,
    Human,
}

impl Output {
    pub fn parse(args: &mut Vec<String>) -> Result<Self> {
        let mut selected = None;
        let mut i = 0;
        while i < args.len() {
            let mode = match args[i].as_str() {
                "--json" => Self::Json,
                "--human" => Self::Human,
                _ => {
                    i += 1;
                    continue;
                }
            };
            if selected.replace(mode).is_some() {
                return Err(Usage("Choose one output format, --json or --human.".into()).into());
            }
            args.remove(i);
        }
        Ok(selected.unwrap_or_else(|| {
            if io::stdout().is_terminal() {
                Self::Human
            } else {
                Self::Json
            }
        }))
    }

    pub fn reply(self, mut reply: Response, describe: bool) -> Result<()> {
        if self == Self::Json {
            println!("{}", serde_json::to_string(&reply)?);
        } else if let Some(error) = reply.error {
            return Err(format!("{:?}  {}", error.code, plain(&error.message)).into());
        } else if describe {
            let manifest = Manifest::from_description(reply.data.take().ok_or("Empty manifest")?)?;
            println!(
                "{}  {}  ·  {}",
                heading(&plain(&manifest.tool)),
                plain(&manifest.version),
                plain(&manifest.protocol)
            );
            if let Some(ws) = manifest.workspace {
                println!("Workspace  {}", plain(&ws))
            }
            println!("\n{}  ({})", heading("Operations"), manifest.ops.len());
            for op in manifest.ops {
                let mode = match op.effective_effect() {
                    OpEffect::ReadOnly => "read",
                    OpEffect::Propose => "propose",
                    OpEffect::Write => "write",
                    OpEffect::Destructive => "destructive",
                };
                println!(
                    "  {mode:12}{}",
                    plain(if op.usage.is_empty() {
                        &op.op
                    } else {
                        &op.usage
                    })
                );
                if !op.summary.is_empty() {
                    println!("              {}", plain(&op.summary))
                }
            }
            println!("\nUse --json for the full manifest and schemas.");
        } else {
            println!("{}", serde_json::to_string_pretty(&reply)?);
        }
        if !reply.ok {
            std::process::exit(1)
        }
        Ok(())
    }

    pub fn report(self, r: &Value) {
        if self == Self::Json {
            println!("{r}");
            return;
        }
        let text = |key: &str| plain(r[key].as_str().unwrap_or_default());
        println!(
            "{}  {}  ·  {}  ·  {} operations",
            heading(&text("tool")),
            text("version"),
            text("protocol"),
            r["operations"]
        );
        println!(
            "  Describe      {:.2} ms  ·  {} bytes",
            r["describe_us"].as_f64().unwrap_or_default() / 1000.,
            r["response_bytes"]
        );
        if let Some(caps) = r["capabilities"].as_object() {
            let enabled: Vec<_> = caps
                .iter()
                .filter(|(_, v)| v.as_bool() == Some(true) || v.is_array())
                .map(|(k, _)| k.as_str())
                .collect();
            if !enabled.is_empty() {
                println!("  Capabilities  {}", enabled.join(", "))
            }
            if let Some(limit) = caps.get("max_frame_bytes") {
                println!("  Frame limit   {limit} bytes")
            }
        }
        if let Some(checks) = r["passed"].as_array() {
            for check in checks.iter().filter_map(Value::as_str) {
                println!("  [ok]  {}", check.replace('_', " "));
            }
        }
    }
}
