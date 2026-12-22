//! Emit two JSON-RPC responses for comparing catalog size with a host tokenizer.
//! This fixture registers three local services with twenty operations each.
use serde_json::json;
use tieline::mcp_bridge::handle_mcp_line;
use tieline::{Hub, Manifest, OpEffect, OpSpec, Response, Server, ServerConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pid = std::process::id();
    #[cfg(not(windows))]
    let directory = std::env::temp_dir().join(format!("tl-catalog-{pid}"));
    let mut hub = Hub::new();
    let mut servers = Vec::new();
    for tool in ["editor", "runner", "tracker"] {
        let ops = (0..20)
            .map(|index| {
                let write = index % 2 == 1;
                let verb = if write { "update" } else { "inspect" };
                let op = format!("item{index}.{verb}");
                OpSpec {
                    usage: format!("{op} <workspace> <item> [--detail]"),
                    summary: format!("Use {tool} to {verb} an item in the selected workspace."),
                    op,
                    requires_write: write,
                    effect: if write {
                        OpEffect::Write
                    } else {
                        OpEffect::ReadOnly
                    },
                    idempotent: !write,
                    params_schema: None,
                }
            })
            .collect();
        let manifest = Manifest::new(tool, "1", ops).with_workspace("/workspace");
        #[cfg(not(windows))]
        let path = directory.join(format!("{tool}.sock"));
        #[cfg(windows)]
        let path = tieline::tieline_pipe_path(tool, pid);
        servers.push(Server::bind(ServerConfig::new(&path), move |_| {
            Response::ok(json!(manifest))
        })?);
        assert!(hub.register_socket(tool, path));
    }
    for (id, method) in [(1, "initialize"), (2, "tools/list")] {
        let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}});
        let response = handle_mcp_line(&mut hub, &request.to_string(), |_, _, _| {
            Err("catalog fixture only".into())
        })
        .unwrap();
        println!("{response}");
    }
    drop(servers);
    #[cfg(not(windows))]
    std::fs::remove_dir(directory)?;
    Ok(())
}
