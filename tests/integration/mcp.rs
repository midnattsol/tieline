use super::*;
fn mcp_text(resp: &serde_json::Value) -> &str {
    resp["result"]["content"][0]["text"].as_str().unwrap()
}

fn call_mcp(
    hub: &Hub,
    line: &str,
    config: tieline::mcp_bridge::McpBridgeConfig,
) -> serde_json::Value {
    let raw = tieline::mcp_bridge::handle_mcp_line_with_config(hub, line, config, |_, _, _| Ok(()))
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[test]
fn mcp_bridge_handles_ping_hub_list_and_tieline_read_write() {
    use tieline::mcp_bridge::McpBridgeConfig;

    let dir = std::env::temp_dir().join(format!("tieline-mcp-{}", std::process::id()));
    let sock = dir.join(format!("edda-{}.sock", std::process::id()));

    let manifest = Manifest::new(
        "edda",
        "0.1.0",
        vec![OpSpec {
            op: "list".to_owned(),
            usage: "list".to_owned(),
            summary: "List panes".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: true,
            params_schema: None,
        }],
    );
    let m_clone = manifest.clone();
    let server = Server::bind(ServerConfig::new(&sock), move |req| match req.op.as_str() {
        "describe" => Response::ok(json!({ "manifest": m_clone })),
        "list" => Response::ok(json!({ "panes": [42] })),
        _ => Response::err(ErrorCode::NotFound, "unknown"),
    })
    .expect("bind");

    let hub = Hub::new();
    assert_eq!(hub.refresh_in(&dir), 1);
    let cfg = McpBridgeConfig::default();

    let ping = call_mcp(&hub, r#"{"jsonrpc":"2.0","id":0,"method":"ping"}"#, cfg);
    assert_eq!(ping["result"], json!({}));

    let hub_list = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"tieline_read","arguments":{"service":"hub","op":"list"}}}"#,
        cfg,
    );
    assert_eq!(hub_list["result"]["isError"], false);
    assert!(mcp_text(&hub_list).contains("edda"));

    let init = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
        cfg,
    );
    assert!(
        init["result"]["instructions"]
            .as_str()
            .unwrap()
            .contains("## service: edda")
    );

    let tools = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
        cfg,
    );
    let tool_arr = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tool_arr.len(), 2);
    assert_eq!(tool_arr[0]["name"], "tieline_read");
    assert_eq!(tool_arr[0]["annotations"]["readOnlyHint"], true);
    assert_eq!(tool_arr[1]["name"], "tieline_write");
    assert_eq!(tool_arr[1]["annotations"]["readOnlyHint"], false);

    let call = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"tieline_read","arguments":{"service":"edda","op":"list","params":{}}}}"#,
        cfg,
    );
    assert_eq!(call["result"]["isError"], false);
    assert!(mcp_text(&call).contains("42"));

    // Legacy `tieline_call` is disabled by default, enabled via `McpBridgeConfig`.
    let legacy_disabled = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"tieline_call","arguments":{"service":"edda","op":"list"}}}"#,
        cfg,
    );
    assert_eq!(legacy_disabled["error"]["code"], -32602);

    let legacy_cfg = McpBridgeConfig {
        expose_legacy_tieline_call: true,
    };
    let legacy_tools = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":6,"method":"tools/list"}"#,
        legacy_cfg,
    );
    let legacy_arr = legacy_tools["result"]["tools"].as_array().unwrap();
    assert_eq!(legacy_arr.len(), 3);
    assert_eq!(legacy_arr[2]["name"], "tieline_call");

    let legacy_call = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"tieline_call","arguments":{"service":"edda","op":"list","params":{}}}}"#,
        legacy_cfg,
    );
    assert_eq!(legacy_call["result"]["isError"], false);
    assert!(mcp_text(&legacy_call).contains("42"));

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn hub_socket_tokens_inject_into_mcp_bridge_without_leaking_across_sockets() {
    use tieline::mcp_bridge::McpBridgeConfig;

    let dir = std::env::temp_dir().join(format!("tieline-hub-tok-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let sock_a = dir.join("svc-a.sock");
    let sock_b = dir.join("svc-b.sock");

    let m_a = Manifest::new(
        "a",
        "0.2.1",
        vec![OpSpec {
            op: "read".to_owned(),
            usage: "read".to_owned(),
            summary: "Read data".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: true,
            params_schema: None,
        }],
    );
    let srv_a = Server::bind(ServerConfig::new(&sock_a), move |req| {
        if req.token.as_deref() != Some("secret-a") {
            return Response::err(ErrorCode::Denied, "missing or invalid token");
        }
        match req.op.as_str() {
            "describe" => Response::ok(json!({ "manifest": m_a })),
            "read" => Response::ok(json!({ "ok": true })),
            _ => Response::err(ErrorCode::NotFound, "unknown"),
        }
    })
    .expect("bind svc a");

    let m_b = Manifest::new("b", "0.2.1", Vec::new());
    let srv_b = Server::bind(ServerConfig::new(&sock_b), move |req| {
        match req.op.as_str() {
            "describe" => Response::ok(json!({ "manifest": m_b })),
            "echo" => Response::ok(json!({ "token": req.token })),
            _ => Response::err(ErrorCode::NotFound, "unknown"),
        }
    })
    .expect("bind svc b");

    let hub = Hub::new();
    assert!(hub.register_socket_with_token("a", sock_a.clone(), "secret-a"));
    assert!(hub.register_socket("b", sock_b.clone()));

    let call_a = call_mcp(
        &hub,
        r#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"tieline_read","arguments":{"service":"a","op":"read","params":{}}}}"#,
        McpBridgeConfig::default(),
    );
    assert_eq!(call_a["result"]["isError"], false);

    let call_b = hub.call("b", &Request::new("echo", json!({})));
    assert!(call_b.ok);
    assert!(call_b.data.unwrap()["token"].is_null());

    let explicit_wrong = hub.call("a", &Request::new("read", json!({})).with_token("wrong"));
    assert!(!explicit_wrong.ok);
    assert_eq!(explicit_wrong.error.unwrap().code, ErrorCode::Denied);

    assert!(hub.clear_socket_token(&sock_a));
    let after_clear = hub.call("a", &Request::new("read", json!({})));
    assert!(!after_clear.ok);
    assert_eq!(after_clear.error.unwrap().code, ErrorCode::Denied);

    drop(srv_a);
    drop(srv_b);
    let _ = std::fs::remove_dir_all(&dir);
}
