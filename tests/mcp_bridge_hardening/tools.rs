use super::*;

fn setup_split_bridge_harness() -> (TestDir, Server, Hub, Arc<Mutex<Vec<String>>>) {
    let dir = TestDir::new("tieline-split");
    let sock = dir
        .path()
        .join(format!("cynamon-{}.sock", std::process::id()));
    let legacy_rw: OpSpec = serde_json::from_value(json!({
        "op": "legacy_rw",
        "usage": "legacy_rw",
        "summary": "Legacy 0.1.x write op",
        "requires_write": true
    }))
    .unwrap();
    let manifest = Manifest::new(
        "cynamon",
        "0.1.0",
        vec![
            make_op("search", OpEffect::ReadOnly, true),
            make_op("proposal.create", OpEffect::Propose, false),
            make_op("review.triage", OpEffect::Write, false),
            make_op("danger.purge", OpEffect::Destructive, false),
            legacy_rw,
        ],
    );
    let m_clone = manifest.clone();
    let server_calls = Arc::new(Mutex::new(Vec::<String>::new()));
    let calls_bg = Arc::clone(&server_calls);
    let server = Server::bind(ServerConfig::new(&sock), move |req| {
        if req.op == "describe" {
            return Response::ok(json!({ "manifest": m_clone }));
        }
        calls_bg.lock().unwrap().push(req.op.clone());
        match req.op.as_str() {
            "ping" | "search" | "proposal.create" | "review.triage" | "danger.purge"
            | "legacy_rw" => Response::ok(json!({ "op": req.op })),
            _ => Response::err(ErrorCode::NotFound, "unknown"),
        }
    })
    .expect("bind");

    let hub = Hub::new();
    assert_eq!(hub.refresh_in(dir.path()), 1);
    (dir, server, hub, server_calls)
}

fn mcp_tool_call(hub: &Hub, id: u64, tool: &str, service: &str, op: &str) -> Value {
    let req = json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "tools/call",
        "params": {
            "name": tool,
            "arguments": { "service": service, "op": op, "params": {} }
        }
    });
    let raw = mcp_bridge::handle_mcp_line_with_config(
        hub,
        &req.to_string(),
        McpBridgeConfig::default(),
        |_, _, _| Ok(()),
    )
    .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[test]
fn mcp_bridge_tieline_read_fail_closed_vs_tieline_write_and_tools_list() {
    let (_dir, server, hub, server_calls) = setup_split_bridge_harness();

    let list_raw = mcp_bridge::handle_mcp_line_with_config(
        &hub,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#,
        McpBridgeConfig::default(),
        |_, _, _| Ok(()),
    )
    .unwrap();
    let list: Value = serde_json::from_str(&list_raw).unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 2);
    assert_eq!(tools[0]["name"], "tieline_read");
    assert_eq!(tools[0]["annotations"]["readOnlyHint"], true);
    assert!(
        tools[0]["description"]
            .as_str()
            .unwrap()
            .contains("## service: cynamon")
    );
    assert_eq!(tools[1]["name"], "tieline_write");
    assert_eq!(tools[1]["annotations"]["readOnlyHint"], false);
    assert!(
        tools[1]["description"]
            .as_str()
            .unwrap()
            .contains("- [propose] proposal.create")
    );

    for (id, svc, op) in [
        (10, "hub", "list"),
        (11, "hub", "refresh"),
        (12, "cynamon", "describe"),
        (13, "cynamon", "ping"),
        (14, "cynamon", "search"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_read", svc, op);
        assert_eq!(
            resp["result"]["isError"], false,
            "expected ok for {svc}.{op}"
        );
    }

    let before_denied = server_calls.lock().unwrap().len();
    for (id, svc, op) in [
        (20, "hub", "delete"),
        (21, "cynamon", "proposal.create"),
        (22, "cynamon", "review.triage"),
        (23, "cynamon", "danger.purge"),
        (24, "cynamon", "legacy_rw"),
        (25, "cynamon", "totally_unknown"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_read", svc, op);
        assert_eq!(
            resp["result"]["isError"], true,
            "expected deny for {svc}.{op}"
        );
        let payload: Value =
            serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(payload["error"]["code"], "denied");
    }
    assert_eq!(
        server_calls.lock().unwrap().len(),
        before_denied,
        "denied tieline_read ops must not hit server"
    );

    let hub_write = mcp_tool_call(&hub, 30, "tieline_write", "hub", "list");
    assert_eq!(hub_write["result"]["isError"], true);
    let hub_err: Value =
        serde_json::from_str(hub_write["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(hub_err["error"]["code"], "invalid_request");

    for (id, op) in [
        (31, "proposal.create"),
        (32, "review.triage"),
        (33, "danger.purge"),
        (34, "legacy_rw"),
    ] {
        let resp = mcp_tool_call(&hub, id, "tieline_write", "cynamon", op);
        assert_eq!(
            resp["result"]["isError"], false,
            "expected write ok for {op}"
        );
    }

    drop(server);
}

#[test]
fn explicit_ping_effect_wins_and_free_text_stays_out_of_instructions() {
    let dir = TestDir::new("tl-pinned");
    let path = dir.path().join("editor.sock");
    let mut manifest = Manifest::new("editor", "1", vec![make_op("ping", OpEffect::Write, false)]);
    manifest.ops[0].summary = "external\nmetadata".repeat(1000);
    manifest.ops[0].usage = "external usage".into();
    manifest.workspace = Some("external workspace".into());
    let _server = Server::bind(ServerConfig::new(&path), move |req| {
        if req.op == "describe" {
            Response::ok(json!(manifest))
        } else {
            Response::ok(json!(true))
        }
    })
    .unwrap();
    let hub = Hub::new().with_pinned_only();
    assert_eq!(hub.refresh_in(dir.path()), 0);
    assert!(hub.register_socket("explicit", path));
    assert_eq!(hub.refresh_in(dir.path()), 1);
    assert!(hub.find("editor").is_none());
    let result = mcp_tool_call(&hub, 1, "tieline_read", "explicit", "ping");
    assert_eq!(result["result"]["isError"], true);
    let output = hub.compact_instructions();
    assert!(output.contains("- [rw] ping"));
    assert!(!output.contains("external"));
    for method in ["initialize", "tools/list"] {
        let reply = mcp_bridge::handle_mcp_line_with_config(
            &hub,
            &json!({"method":method,"id":2}).to_string(),
            McpBridgeConfig::default(),
            |_, _, _| Ok(()),
        )
        .unwrap();
        assert!(!reply.contains("external"));
    }
}
