//! Command catalog shared by the overview, detailed help and usage errors.
use super::output::heading;
use std::fmt;

const VERSION: &str = env!("CARGO_PKG_VERSION");

struct Command {
    name: &'static str,
    syntax: &'static str,
    summary: &'static str,
    notes: &'static str,
    example: &'static str,
}

const COMMANDS: &[Command] = &[
    Command {
        name: "discover",
        syntax: "",
        summary: "Find local services and their socket paths",
        notes: "Lists services in the runtime directory without sending credentials.\nUse the target from this list with describe, doctor or call.",
        example: "tieline discover\ntieline discover --json",
    },
    Command {
        name: "describe",
        syntax: "<target>",
        summary: "List operations, effects and arguments",
        notes: "Each operation shows its declared effect and arguments. Use --json for\nthe full manifest, including schemas supplied by the service.",
        example: "tieline describe edda\ntieline describe ./myapp.sock --json",
    },
    Command {
        name: "call",
        syntax: "<target> <operation> [params]\n       tieline call <target> < request.json",
        summary: "Run an operation with optional JSON parameters",
        notes: "Quote JSON as one shell argument. Parameters default to {}. Omit the\noperation to pipe a complete request. Check describe before a write.\nKeep credentials out of arguments. Use TIELINE_TOKEN for one target.",
        example: "tieline call edda list\ntieline call edda read '{\"pane_id\":2,\"lines\":20}'\ntieline call ./myapp.sock < request.json",
    },
    Command {
        name: "watch",
        syntax: "<target> [topic]",
        summary: "Stream new events as they happen",
        notes: "The default topic is *. Quote wildcards to protect them from your shell.\nPress Ctrl+C to stop. Use listen to resume from a checkpoint.",
        example: "tieline watch edda 'pane.*'\ntieline watch edda pane.failed --json",
    },
    Command {
        name: "listen",
        syntax: "<socket> <topic> [cursor epoch]",
        summary: "Replay retained events and reconnect automatically",
        notes: "Requires replay support. Supply the last processed sequence and its\nepoch together. Without them the first cursor is 0. If history has\nexpired, refresh the resource and obtain a new checkpoint.\nOutput contains one JSON object per event with epoch and frame.",
        example: "tieline listen ./myapp.sock 'task.*'\ntieline listen ./myapp.sock 'task.*' 42 epoch-1",
    },
    Command {
        name: "doctor",
        syntax: "[target]",
        summary: "Check connectivity, latency and capabilities",
        notes: "Omit the target to inspect all discovered services anonymously.\nSpecify one target to use TIELINE_TOKEN.",
        example: "tieline doctor\ntieline doctor edda",
    },
    Command {
        name: "check",
        syntax: "<target> [--topic <topic>] [--probe-limit]",
        summary: "Test protocol compatibility",
        notes: "Checks the manifest, request IDs and session reuse. Tests cancellation\nof a completed request when advertised. Only completed checks are shown.\n\n  --socket <path>   Use an explicit socket instead of a service name\n  --topic <topic>   Check subscriptions and replay when available\n  --probe-limit     Test the frame limit on an isolated fixture only\n                    Sends a padded request and one oversized request",
        example: "tieline check edda --topic 'pane.*'\ntieline check --socket ./fixture.sock --probe-limit",
    },
    Command {
        name: "whoami",
        syntax: "",
        summary: "Show my authenticated session address",
        notes: "Uses TIELINE_SOCKET and TIELINE_TOKEN for a single coordinator.",
        example: "tieline whoami",
    },
    Command {
        name: "ping",
        syntax: "<participant> <message-id>",
        summary: "Notify a participant without sending text",
        notes: "Set TIELINE_SOCKET and TIELINE_TOKEN. Reuse the ID only for retries.",
        example: "tieline ping project/reviewer build_42",
    },
    Command {
        name: "access",
        syntax: "list [after] | get <id> | approve|deny|revoke <id> <revision>\n       tieline access request|create|policy <participant> <resource> <action> <seconds> <id> [reason]",
        summary: "Request, grant and revoke temporary access",
        notes: "Uses TIELINE_SOCKET and TIELINE_TOKEN. Request names the owner. Create and policy name the recipient. Use 1 to 3600 seconds. A policy approves future matching requests. Use the revision from the record you reviewed with access get.",
        example: "tieline access request builder index inspect 300 r1 review\ntieline access get r1\ntieline access approve r1 42-1723000000-1\ntieline access revoke r1 42-1723000000-1",
    },
    Command {
        name: "trace",
        syntax: "<socket> <session>",
        summary: "Read a coordination session's activity",
        notes: "Requires TIELINE_TOKEN. Prints one JSON record per line.",
        example: "tieline trace ./agents.sock project",
    },
    Command {
        name: "capsule",
        syntax: "<export|import> ...",
        summary: "Transfer task context between sessions",
        notes: "Requires TIELINE_TOKEN. Use a private file for exported context.\n\n  export <socket> <session> <task>   Write a capsule to stdout\n  import <socket> <session>          Read a capsule from stdin",
        example: "tieline capsule export ./agents.sock project task-1 > task.json\ntieline capsule import ./agents.sock project < task.json",
    },
    Command {
        name: "serve",
        syntax: "<socket> <directory> < credentials.json",
        summary: "Start a persistent coordination service",
        notes: "Use a private state directory and a JSON array of credentials on stdin.\nEach entry needs session_id, agent and a unique secret token.\nThe server prints ready when it starts. Press Ctrl+C to stop.",
        example: "tieline serve ./agents.sock ./state < credentials.json",
    },
    Command {
        name: "capsule export",
        syntax: "<socket> <session> <task> > task.json",
        summary: "Save a task capsule as JSON",
        notes: "Requires TIELINE_TOKEN. Store the resulting file privately.",
        example: "tieline capsule export ./agents.sock project task-1 > task.json",
    },
    Command {
        name: "capsule import",
        syntax: "<socket> <session> < task.json",
        summary: "Read a task capsule from stdin",
        notes: "Requires TIELINE_TOKEN. Pipe a capsule created by capsule export.",
        example: "tieline capsule import ./agents.sock project < task.json",
    },
];

const TARGET: &str = "A target is a service name, tool@pid or socket path.";
const INSTALL: &str = "This build lacks the persistent server. Install it with\n  cargo install tieline --features persistence --force";

#[derive(Debug)]
pub(super) struct Usage(pub String);
impl fmt::Display for Usage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for Usage {}

fn lookup(name: &str) -> Result<&'static Command, Usage> {
    COMMANDS.iter().find(|c| c.name == name).ok_or_else(|| {
        let kind = if name.starts_with('-') {
            "option"
        } else {
            "command"
        };
        Usage(format!(
            "Unknown {kind} {name:?}. Run 'tieline --help' to see available commands."
        ))
    })
}

pub(super) fn invalid(name: &str, reason: &str) -> Usage {
    match lookup(name) {
        Ok(c) => Usage(format!(
            "{reason}\n\nUsage  tieline {} {}\nTry 'tieline {} --help' for examples.",
            c.name, c.syntax, c.name
        )),
        Err(err) => err,
    }
}

#[cfg(not(feature = "persistence"))]
pub(super) fn unavailable() -> Usage {
    Usage(INSTALL.into())
}

fn overview() {
    println!(
        "{} {VERSION}    Inspect and call local services.",
        heading("Tieline")
    );
    println!(
        "{}  tieline <command> [arguments] [--json | --human]",
        heading("Usage")
    );
    for c in COMMANDS.iter().filter(|c| !c.name.contains(' ')) {
        if c.name == "serve" && !cfg!(feature = "persistence") {
            continue;
        }
        let section = match c.name {
            "discover" => "Services",
            "watch" => "Events",
            "doctor" => "Diagnostics",
            "whoami" => "Agent coordination",
            _ => "",
        };
        if !section.is_empty() {
            println!("\n{}", heading(section));
        }
        println!("  {:12}{}", c.name, c.summary);
    }
    println!(
        "\n{}  tieline discover    ·    tieline describe edda    ·    tieline call -h",
        heading("Try")
    );
    println!("Use 'tieline help <command>' for examples or 'tieline --version'.");
}

fn details(name: &str) -> Result<(), Usage> {
    let c = lookup(name)?;
    println!("{}  {}\n", heading(&format!("tieline {name}")), c.summary);
    println!(
        "{}  tieline {name} {}\n\n{}",
        heading("Usage"),
        c.syntax,
        c.notes
    );
    if c.syntax.contains("<target>") {
        println!("\n{TARGET}\n--json emits compact JSON. --human forces terminal formatting.");
    }
    if name == "discover" {
        println!("\n--json emits one object per service. --human prints a service list.")
    }
    if name == "serve" && !cfg!(feature = "persistence") {
        println!("\n{INSTALL}")
    }
    println!(
        "\n{}\n  {}",
        heading("Examples"),
        c.example.replace('\n', "\n  ")
    );
    Ok(())
}

pub(super) fn requested(args: &[String]) -> Result<bool, Usage> {
    let Some(cmd) = args.first() else {
        overview();
        return Ok(true);
    };
    match cmd.as_str() {
        "-V" | "--version" if args.len() == 1 => println!("tieline {VERSION}"),
        "help" | "--help" | "-h" => {
            if args.len() == 1 {
                overview()
            } else {
                details(&args[1..].join(" "))?
            }
        }
        _ if args.iter().any(|a| matches!(a.as_str(), "-h" | "--help")) => {
            if cmd == "capsule" && args.len() > 2 && matches!(args[1].as_str(), "import" | "export")
            {
                details(&format!("capsule {}", args[1]))?;
            } else {
                details(cmd)?;
            }
        }
        _ => {
            lookup(cmd)?;
            return Ok(false);
        }
    }
    Ok(true)
}
