//! # skald
//!
//! A fast, zero-bloat, capability-scoped local NDJSON protocol for tools and AI agent harnesses.
//!
//! Designed as a lightweight alternative to MCP for local tools (terminals, editors, harnesses,
//! daemons):
//! - **Compact manifests** (~60 tokens vs multi-KB JSON Schemas).
//! - **Delta cursors & byte budgets** (`cursor` + `max_bytes`) so agents never re-read stale output.
//! - **Per-resource capability grants** (`ReadOnly` / `ReadWrite` with optional TTL expiration).
//! - **Hardened Unix-socket transport** (`0700` dir, `0600` socket, bounded line reads, bounded concurrency).

pub mod hub;
#[cfg(feature = "mcp-bridge")]
pub mod mcp_bridge;
pub mod protocol;
pub mod transport;

pub use hub::{Hub, HubService};
pub use protocol::{
    CapabilityScope, DeltaSlice, ErrorCode, ErrorInfo, Event, Grant, GrantTable, Manifest, OpSpec,
    Request, Response, StreamFrame, WaitCondition, slice_delta_lines, unix_now_secs,
};
#[cfg(unix)]
pub use transport::verify_peer_credentials;
pub use transport::{
    CancelToken, Client, DEFAULT_MAX_CONCURRENT_CLIENTS, DEFAULT_MAX_LINE_BYTES, EventSender,
    PeerCred, Server, ServerConfig, ServiceEndpoint, Session, TransportError, discover_services,
    discover_services_in, read_bounded_line, resolve_socket_path, skald_pipe_path,
    skald_runtime_dir, write_frame,
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn grant_table_enforces_scope_and_ttl_expiration() {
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

        // Reading again from next_cursor returns empty delta.
        let d2 = slice_delta_lines(&lines, 10, Some(13), 1024);
        assert_eq!(d2.text, "");
        assert_eq!(d2.next_cursor, 13);

        // Tight byte budget keeps the tail on a valid UTF-8 boundary.
        let d3 = slice_delta_lines(&lines, 10, Some(10), 10);
        assert!(d3.truncated);
        assert!(d3.text.len() <= 10);
        assert!(d3.text.ends_with("💥"));
    }

    #[test]
    fn manifest_compact_text_is_concise() {
        let m = Manifest::new(
            "edda",
            "0.1.0",
            vec![
                OpSpec {
                    op: "list".to_owned(),
                    usage: "list".to_owned(),
                    summary: "List tabs and panes".to_owned(),
                    requires_write: false,
                    params_schema: Some(json!({ "type": "object", "properties": {} })),
                },
                OpSpec {
                    op: "send".to_owned(),
                    usage: "send <pane> <text>".to_owned(),
                    summary: "Write text to a shared pane".to_owned(),
                    requires_write: true,
                    params_schema: None,
                },
            ],
        )
        .with_workspace("/home/user/repo");
        let text = m.to_compact_text();
        assert!(text.contains("edda 0.1.0 (skald/1) [/home/user/repo]"));
        assert!(text.contains("[ro] list:"));
        assert!(text.contains("[rw] send <pane> <text>:"));
        // Compact text must omit verbose JSON schema.
        assert!(!text.contains("properties"));
    }

    #[cfg(unix)]
    #[test]
    fn unix_socket_server_client_roundtrip_and_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = std::env::temp_dir().join(format!("skald-test-{}", std::process::id()));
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
    fn persistent_session_peer_cred_and_service_discovery_work() {
        let dir = std::env::temp_dir().join(format!("skald-disc-{}", std::process::id()));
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

        let client = Client::new(&sock);
        let mut session = client.connect_session().expect("session");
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
        let dir = std::env::temp_dir().join(format!("skald-stream-{}", std::process::id()));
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
        let dir = std::env::temp_dir().join(format!("skald-closed-{}", std::process::id()));
        let sock = dir.join("closed.sock");
        let saved: std::sync::Arc<std::sync::Mutex<Option<EventSender>>> =
            std::sync::Arc::new(std::sync::Mutex::new(None));
        let saved_bg = std::sync::Arc::clone(&saved);

        let server =
            Server::bind_streaming(ServerConfig::new(&sock), move |_req, _peer, events| {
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
        let dir = std::env::temp_dir().join(format!("skald-cancel-{}", std::process::id()));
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

        // Wait briefly for `wait` to register, then cancel it from a parallel client call.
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
    fn hub_discovers_selects_workspace_and_enforces_auth_hook() {
        let dir = std::env::temp_dir().join(format!("skald-hub-{}", std::process::id()));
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
                    params_schema: None,
                },
                OpSpec {
                    op: "send".to_owned(),
                    usage: "send <id> <text>".to_owned(),
                    summary: "Send text".to_owned(),
                    requires_write: true,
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

        let mut hub = Hub::default();
        assert_eq!(hub.refresh_in(&dir), 1);
        let picked = hub
            .select_for_workspace("edda", "/home/user/cynamon/crates/cynamon")
            .expect("matched workspace");
        assert_eq!(picked.id, "edda");
        assert!(hub.compact_instructions().contains("## service: edda"));

        // Sibling directory with shared string prefix (`/cynamon-v2`) must NOT match `/cynamon`
        // when another exact workspace is present; verify component-level matching directly.
        assert!(
            !std::path::Path::new("/home/user/cynamon-v2")
                .starts_with(std::path::Path::new("/home/user/cynamon"))
        );

        // Auth hook blocks write ops while allowing read ops.
        let r_read = hub.call_with_auth("edda", &Request::new("list", json!({})), |_, _, spec| {
            if spec.is_some_and(|s| s.requires_write) {
                Err("write denied by harness".to_owned())
            } else {
                Ok(())
            }
        });
        assert!(r_read.ok);

        let r_write = hub.call_with_auth("edda", &Request::new("send", json!({})), |_, _, spec| {
            if spec.is_some_and(|s| s.requires_write) {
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
    #[test]
    fn mcp_bridge_exposes_single_meta_tool_and_routes_calls() {
        let dir = std::env::temp_dir().join(format!("skald-mcp-{}", std::process::id()));
        let sock = dir.join(format!("edda-{}.sock", std::process::id()));

        let manifest = Manifest::new(
            "edda",
            "0.1.0",
            vec![OpSpec {
                op: "list".to_owned(),
                usage: "list".to_owned(),
                summary: "List panes".to_owned(),
                requires_write: false,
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

        let mut hub = Hub::new();
        assert_eq!(hub.refresh_in(&dir), 1);

        let ping_raw = mcp_bridge::handle_mcp_line(
            &mut hub,
            r#"{"jsonrpc":"2.0","id":0,"method":"ping"}"#,
            |_, _, _| Ok(()),
        )
        .unwrap();
        let ping: serde_json::Value = serde_json::from_str(&ping_raw).unwrap();
        assert_eq!(ping["result"], json!({}));

        let hub_list_raw = mcp_bridge::handle_mcp_line(
            &mut hub,
            r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"skald_call","arguments":{"service":"hub","op":"list"}}}"#,
            |_, _, _| Ok(()),
        )
        .unwrap();
        let hub_list: serde_json::Value = serde_json::from_str(&hub_list_raw).unwrap();
        assert_eq!(hub_list["result"]["isError"], false);
        assert!(
            hub_list["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("edda")
        );

        let init_raw = mcp_bridge::handle_mcp_line(
            &mut hub,
            r#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#,
            |_, _, _| Ok(()),
        )
        .unwrap();
        let init: serde_json::Value = serde_json::from_str(&init_raw).unwrap();
        assert!(
            init["result"]["instructions"]
                .as_str()
                .unwrap()
                .contains("## service: edda")
        );

        let tools_raw = mcp_bridge::handle_mcp_line(
            &mut hub,
            r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#,
            |_, _, _| Ok(()),
        )
        .unwrap();
        let tools: serde_json::Value = serde_json::from_str(&tools_raw).unwrap();
        assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 1);
        assert_eq!(tools["result"]["tools"][0]["name"], "skald_call");

        let call_raw = mcp_bridge::handle_mcp_line(
            &mut hub,
            r#"{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"skald_call","arguments":{"service":"edda","op":"list","params":{}}}}"#,
            |_, _, _| Ok(()),
        )
        .unwrap();
        let call: serde_json::Value = serde_json::from_str(&call_raw).unwrap();
        assert_eq!(call["result"]["isError"], false);
        assert!(
            call["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("42")
        );

        drop(server);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
