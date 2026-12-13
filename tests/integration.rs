//! Integration tests for `tieline` (`protocol`, `transport`, `hub`, and `mcp-bridge`).

use serde_json::json;
use tieline::{CapabilityScope, Grant, GrantTable, Manifest, OpEffect, OpSpec, slice_delta_lines};

#[cfg(unix)]
use tieline::{
    Client, ErrorCode, Event, EventSender, Hub, Request, Response, Server, ServerConfig,
    StreamFrame, discover_services_in,
};

#[test]
fn grant_table_enforces_scope_ttl_token_and_pid() {
    let mut table = GrantTable::default();
    assert!(!table.allows_read("pane:1"));
    assert!(!table.allows_write("pane:1"));

    table.set(
        "pane:1",
        Grant {
            scope: CapabilityScope::ReadOnly,
            expires_at_unix: Some(1_000),
            token: None,
            allowed_pid: None,
        },
    );
    assert_eq!(table.scope_for_at("pane:1", 999), CapabilityScope::ReadOnly);
    assert_eq!(table.scope_for_at("pane:1", 1_000), CapabilityScope::None);

    table.set(
        "pane:secret",
        Grant::permanent(CapabilityScope::ReadWrite)
            .with_token("tok-123")
            .with_pid(4242),
    );
    assert!(!table.allows_read_with_token("pane:secret", None));
    assert!(!table.allows_read_with_token("pane:secret", Some("wrong")));
    assert_eq!(
        table.scope_for_full("pane:secret", 100, Some("tok-123"), Some(9999)),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("pane:secret", 100, Some("tok-123"), Some(4242)),
        CapabilityScope::ReadWrite
    );

    table.set("pane:2", Grant::permanent(CapabilityScope::ReadWrite));
    assert!(table.allows_read("pane:2"));
    assert!(table.allows_write("pane:2"));
    assert!(table.revoke("pane:2"));
    assert!(!table.allows_read("pane:2"));
}

#[test]
fn delta_slice_tracks_cursor_and_respects_utf8_byte_budget() {
    let lines: Vec<String> = vec![
        "line 0".to_owned(),
        "line 1".to_owned(),
        "error: café 💥".to_owned(),
    ];
    let d1 = slice_delta_lines(&lines, 10, None, 1024);
    assert_eq!(d1.next_cursor, 13);
    assert!(!d1.truncated);
    assert_eq!(d1.text, "line 0\nline 1\nerror: café 💥");

    let d2 = slice_delta_lines(&lines, 10, Some(13), 1024);
    assert_eq!(d2.text, "");
    assert_eq!(d2.next_cursor, 13);

    let d3 = slice_delta_lines(&lines, 10, Some(10), 10);
    assert!(d3.truncated);
    assert!(d3.text.len() <= 10);
    assert!(d3.text.ends_with("💥"));
}

#[test]
fn manifest_compact_text_is_concise_and_omits_schema() {
    let m = Manifest::new(
        "edda",
        "0.1.0",
        vec![
            OpSpec {
                op: "list".to_owned(),
                usage: "list".to_owned(),
                summary: "List tabs and panes".to_owned(),
                requires_write: false,
                effect: OpEffect::ReadOnly,
                idempotent: true,
                params_schema: Some(json!({ "type": "object", "properties": {} })),
            },
            OpSpec {
                op: "send".to_owned(),
                usage: "send <pane> <text>".to_owned(),
                summary: "Write text to a shared pane".to_owned(),
                requires_write: true,
                effect: OpEffect::Write,
                idempotent: false,
                params_schema: None,
            },
        ],
    )
    .with_workspace("/home/user/repo");
    let text = m.to_compact_text();
    assert!(text.contains("edda 0.1.0 (tieline/1) [/home/user/repo]"));
    assert!(text.contains("[ro] list:"));
    assert!(text.contains("[rw] send <pane> <text>:"));
    assert!(!text.contains("properties"));
}

#[cfg(unix)]
#[test]
fn unix_socket_server_client_roundtrip_and_permissions() {
    use std::os::unix::fs::PermissionsExt;

    let dir = std::env::temp_dir().join(format!("tieline-test-{}", std::process::id()));
    let sock = dir.join("test.sock");
    let latest = dir.join("latest.sock");

    let server = Server::bind(
        ServerConfig::new(&sock).with_latest_symlink(&latest),
        |req| match req.op.as_str() {
            "ping" => Response::ok(json!({ "pong": true })),
            "delta" => Response::ok_delta(json!({ "text": "hello" }), 42, false),
            _ => Response::err(ErrorCode::NotFound, "unknown op"),
        },
    )
    .expect("bind server");

    let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    let client = Client::new(&latest);
    let r1 = client.call(&Request::new("ping", json!({}))).unwrap();
    assert!(r1.ok);
    assert_eq!(r1.data, Some(json!({ "pong": true })));

    let r2 = client
        .call(
            &Request::new("delta", json!({}))
                .with_cursor(10)
                .with_max_bytes(512),
        )
        .unwrap();
    assert!(r2.ok);
    assert_eq!(r2.cursor, Some(42));
    assert_eq!(r2.truncated, Some(false));

    let r3 = client.call(&Request::new("nope", json!({}))).unwrap();
    assert!(!r3.ok);
    assert_eq!(r3.error.unwrap().code, ErrorCode::NotFound);

    drop(server);
    assert!(!sock.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn bind_directly_in_shared_temp_dir_does_not_fail_parent_chmod() {
    use std::os::unix::fs::PermissionsExt;

    let sock = std::env::temp_dir().join(format!("tieline-direct-{}.sock", std::process::id()));
    let server = Server::bind(ServerConfig::new(&sock), |_req| {
        Response::ok(json!({ "ok": true }))
    })
    .expect("bind directly in temp dir");

    let mode = std::fs::metadata(&sock).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    let resp = Client::new(&sock)
        .call(&Request::new("ping", json!({})))
        .expect("call");
    assert!(resp.ok);

    drop(server);
    assert!(!sock.exists());
}

#[cfg(unix)]
#[test]
fn persistent_session_peer_cred_and_service_discovery_work() {
    let dir = std::env::temp_dir().join(format!("tieline-disc-{}", std::process::id()));
    let sock = dir.join(format!("edda-{}.sock", std::process::id()));
    let stale = dir.join("dead-999999.sock");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&stale, b"").unwrap();

    let server = Server::bind_with_peer(ServerConfig::new(&sock), |req, peer| {
        Response::ok(json!({
            "op": req.op,
            "uid": peer.uid,
            "has_pid": peer.pid.is_some(),
        }))
    })
    .expect("bind");

    let found = discover_services_in(&dir);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].tool, "edda");
    assert_eq!(found[0].pid, Some(std::process::id()));

    let mut session = Client::new(&sock).connect_session().expect("session");
    let a = session.call(&Request::new("one", json!({}))).unwrap();
    let b = session.call(&Request::new("two", json!({}))).unwrap();
    let a_data = a.data.unwrap();
    assert_eq!(a_data["op"], "one");
    #[cfg(target_os = "linux")]
    assert_eq!(a_data["has_pid"], true);
    assert_eq!(b.data.unwrap()["op"], "two");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn streaming_server_pushes_events_to_persistent_session() {
    let dir = std::env::temp_dir().join(format!("tieline-stream-{}", std::process::id()));
    let sock = dir.join("stream.sock");

    let server = Server::bind_streaming(ServerConfig::new(&sock), |req, _peer, events| {
        if req.op == "subscribe" {
            let _ = events.send(
                &Event::new("output", json!({ "line": "step 1" }))
                    .with_cursor(1)
                    .with_seq(1),
            );
            let _ = events.send(
                &Event::new("output", json!({ "line": "step 2" }))
                    .with_cursor(2)
                    .with_seq(2),
            );
            Response::ok(json!({ "subscribed": true }))
        } else {
            Response::err(ErrorCode::NotFound, "unknown")
        }
    })
    .expect("bind streaming");

    let mut session = Client::new(&sock).connect_session().expect("session");
    session
        .send_request(&Request::new("subscribe", json!({})))
        .unwrap();

    let e1 = session.read_event().unwrap().expect("event 1");
    let e2 = session.read_event().unwrap().expect("event 2");
    assert_eq!(e1.event, "output");
    assert_eq!(e1.data["line"], "step 1");
    assert_eq!(e2.cursor, Some(2));
    assert_eq!(e2.seq, Some(2));

    let ack = match session.read_frame().unwrap() {
        Some(StreamFrame::Response(r)) => r,
        other => panic!("expected final response, got {other:?}"),
    };
    assert!(ack.ok);

    drop(session);
    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn event_sender_marks_closed_when_client_disconnects() {
    let dir = std::env::temp_dir().join(format!("tieline-closed-{}", std::process::id()));
    let sock = dir.join("closed.sock");
    let saved: std::sync::Arc<std::sync::Mutex<Option<EventSender>>> =
        std::sync::Arc::new(std::sync::Mutex::new(None));
    let saved_bg = std::sync::Arc::clone(&saved);

    let server = Server::bind_streaming(ServerConfig::new(&sock), move |_req, _peer, events| {
        *saved_bg.lock().unwrap() = Some(events.clone());
        Response::ok(json!({ "ok": true }))
    })
    .expect("bind");

    let mut session = Client::new(&sock).connect_session().expect("session");
    assert!(session.call(&Request::new("hi", json!({}))).unwrap().ok);
    let sender = saved.lock().unwrap().clone().expect("captured sender");
    assert!(!sender.is_closed());

    drop(session);
    for _ in 0..40 {
        if sender.is_closed() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(sender.is_closed());

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn cancel_op_aborts_in_flight_blocking_wait() {
    let dir = std::env::temp_dir().join(format!("tieline-cancel-{}", std::process::id()));
    let sock = dir.join("cancel.sock");

    let server = Server::bind_streaming(ServerConfig::new(&sock), |req, _peer, events| {
        if req.op == "wait" {
            for _ in 0..200 {
                if events.is_cancelled() {
                    return Response::err(ErrorCode::Cancelled, "wait aborted by client");
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Response::ok(json!({ "timed_out": true }))
        } else {
            Response::ok(json!({}))
        }
    })
    .expect("bind");

    let sock_clone = sock.clone();
    let waiter = std::thread::spawn(move || {
        Client::new(&sock_clone)
            .call(&Request::new("wait", json!({})).with_id(77))
            .unwrap()
    });

    std::thread::sleep(std::time::Duration::from_millis(40));
    let cancel_resp = Client::new(&sock).cancel(77).unwrap();
    assert!(cancel_resp.ok);
    assert_eq!(cancel_resp.data.unwrap()["cancelled"], true);

    let wait_resp = waiter.join().unwrap();
    assert!(!wait_resp.ok);
    assert_eq!(wait_resp.error.unwrap().code, ErrorCode::Cancelled);

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn hub_discovers_preserves_pinned_selects_workspace_and_enforces_auth_hook() {
    let dir = std::env::temp_dir().join(format!("tieline-hub-{}", std::process::id()));
    let sock = dir.join(format!("edda-{}.sock", std::process::id()));

    let manifest = Manifest::new(
        "edda",
        "0.1.0",
        vec![
            OpSpec {
                op: "list".to_owned(),
                usage: "list".to_owned(),
                summary: "List panes".to_owned(),
                requires_write: false,
                effect: OpEffect::ReadOnly,
                idempotent: true,
                params_schema: None,
            },
            OpSpec {
                op: "send".to_owned(),
                usage: "send <id> <text>".to_owned(),
                summary: "Send text".to_owned(),
                requires_write: true,
                effect: OpEffect::Write,
                idempotent: false,
                params_schema: None,
            },
        ],
    )
    .with_workspace("/home/user/cynamon");

    let m_clone = manifest.clone();
    let server = Server::bind(ServerConfig::new(&sock), move |req| match req.op.as_str() {
        "describe" => Response::ok(json!({ "manifest": m_clone })),
        "list" => Response::ok(json!({ "panes": [1, 2] })),
        "send" => Response::ok(json!({ "sent": true })),
        _ => Response::err(ErrorCode::NotFound, "unknown"),
    })
    .expect("bind");

    let hub = Hub::default();
    assert_eq!(hub.refresh_in(&dir), 1);
    // Calling `refresh()` remembers `dir` and keeps discovered services intact.
    assert_eq!(hub.refresh(), 1);
    let picked = hub
        .select_for_workspace("edda", "/home/user/cynamon/crates/cynamon")
        .expect("matched workspace");
    assert_eq!(picked.id, "edda");
    assert!(hub.compact_instructions().contains("## service: edda"));

    let r_read = hub.call_with_auth("edda", &Request::new("list", json!({})), |_, _, spec| {
        if spec.is_some_and(OpSpec::is_write) {
            Err("write denied by harness".to_owned())
        } else {
            Ok(())
        }
    });
    assert!(r_read.ok);

    let r_write = hub.call_with_auth("edda", &Request::new("send", json!({})), |_, _, spec| {
        if spec.is_some_and(OpSpec::is_write) {
            Err("write denied by harness".to_owned())
        } else {
            Ok(())
        }
    });
    assert!(!r_write.ok);
    assert_eq!(r_write.error.unwrap().code, ErrorCode::Denied);

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(all(unix, feature = "mcp-bridge"))]
fn mcp_text(resp: &serde_json::Value) -> &str {
    resp["result"]["content"][0]["text"].as_str().unwrap()
}

#[cfg(all(unix, feature = "mcp-bridge"))]
fn call_mcp(
    hub: &Hub,
    line: &str,
    config: tieline::mcp_bridge::McpBridgeConfig,
) -> serde_json::Value {
    let raw = tieline::mcp_bridge::handle_mcp_line_with_config(hub, line, config, |_, _, _| Ok(()))
        .unwrap();
    serde_json::from_str(&raw).unwrap()
}

#[cfg(all(unix, feature = "mcp-bridge"))]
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
fn grant_table_named_grants_isolate_concurrent_sessions_on_same_resource() {
    let mut table = GrantTable::default();
    assert!(table.is_empty());

    table.insert_grant(
        "sess-plan",
        "ws:/repo",
        Grant::with_ttl_secs(CapabilityScope::ReadOnly, 60).with_token("tok-ro"),
    );
    table.insert_grant(
        "sess-auto",
        "ws:/repo",
        Grant::with_ttl_secs(CapabilityScope::ReadWrite, 60).with_token("tok-rw"),
    );
    assert_eq!(table.len(), 2);

    let now = tieline::unix_now_secs();
    assert_eq!(
        table.scope_for_full("ws:/repo", now, None, None),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-rw"), None),
        CapabilityScope::ReadWrite
    );
    assert_eq!(
        table.max_scope_for_caller(now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );
    assert_eq!(
        table.max_scope_for_caller(now, Some("tok-rw"), None),
        CapabilityScope::ReadWrite
    );

    assert!(table.revoke_grant("sess-auto"));
    assert_eq!(table.len(), 1);
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-rw"), None),
        CapabilityScope::None
    );
    assert_eq!(
        table.scope_for_full("ws:/repo", now, Some("tok-ro"), None),
        CapabilityScope::ReadOnly
    );

    table.insert_grant(
        "sess-expired",
        "ws:/repo",
        Grant {
            scope: CapabilityScope::ReadWrite,
            expires_at_unix: Some(1),
            token: Some("tok-old".to_owned()),
            allowed_pid: None,
        },
    );
    table.prune_expired();
    assert_eq!(table.len(), 1);
}

#[cfg(all(unix, feature = "mcp-bridge"))]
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
