//! Help, diagnostics and the boundary between human and machine output.
use std::process::Command;

fn run(args: &[&str], code: i32) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_tieline"))
        .args(args)
        .env_remove("TIELINE_TOKEN")
        .env("NO_COLOR", "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(code), "{args:?} {output:?}");
    let (result, other) = if code == 0 {
        (output.stdout, output.stderr)
    } else {
        (output.stderr, output.stdout)
    };
    assert!(other.is_empty(), "{args:?}");
    let text = String::from_utf8(result).unwrap();
    assert!(!text.contains('\x1b'));
    text
}

#[test]
fn overview_and_command_help_are_local() {
    let help = run(&[], 0);
    assert_eq!(help, run(&["--help"], 0));
    assert!(help.contains("Services") && help.contains("Diagnostics"));
    assert_eq!(help.contains("  serve "), cfg!(feature = "persistence"));
    assert_eq!(
        run(&["-V"], 0),
        format!("tieline {}\n", env!("CARGO_PKG_VERSION"))
    );
    for cmd in [
        "discover", "describe", "call", "watch", "listen", "check", "doctor", "trace", "capsule",
        "serve",
    ] {
        let text = run(&[cmd, "--help"], 0);
        assert!(text.contains("Examples") && text.contains("Usage"));
        assert_eq!(text, run(&["help", cmd], 0));
    }
    assert_eq!(
        run(&["capsule", "export", "-h"], 0),
        run(&["help", "capsule", "export"], 0)
    );
}

#[test]
fn usage_errors_are_specific_and_do_not_contact_services() {
    assert!(run(&["not-a-command"], 2).contains("Unknown command"));
    assert!(run(&["call"], 2).contains("tieline call --help"));
    assert!(run(&["check", "missing", "--topic"], 2).contains("--topic"));
    assert!(run(&["call", "missing", "read", "{"], 2).contains("Invalid JSON"));
    assert!(run(&["call", "missing"], 2).contains("pipe"));
    assert!(run(&["discover", "--human", "--json"], 2).contains("format"));
    assert!(run(&["trace", "missing", "session"], 1).contains("TIELINE_TOKEN"));
    #[cfg(not(feature = "persistence"))]
    assert!(run(&["serve"], 2).contains("--features persistence"));
}

#[cfg(unix)]
#[test]
fn terminal_and_pipe_views_of_the_same_service() {
    use serde_json::json;
    use tieline::{Manifest, Response, Server, ServerConfig};
    let dir = std::env::temp_dir().join(format!("tieline-ux-{}", std::process::id()));
    let socket = dir.join("demo.sock");
    let target = socket.to_str().unwrap();
    let server = Server::bind(ServerConfig::new(&socket), |_| {
        Response::ok(json!(Manifest::new("demo", "1", vec![])))
    })
    .unwrap();
    let view = run(&["describe", target, "--human"], 0);
    assert!(view.contains("Operations"));
    let pipe = run(&["describe", target], 0);
    assert_eq!(pipe, run(&["--json", "describe", target], 0));
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&pipe).unwrap()["data"]["tool"],
        "demo"
    );
    assert!(run(&["check", target, "--human"], 0).contains("[ok]  manifest"));
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}
