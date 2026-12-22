use super::*;
use serde_json::Value;
use std::process::Command;

fn bind(dir: &Temp, bytes: usize) -> Server {
    let mut cfg = ServerConfig::new(dir.socket());
    cfg.max_line_bytes = bytes;
    agents::bind(cfg, 20, 200, |token, _| {
        Some(agents::Identity {
            agent: token?.into(),
            session_id: "s".into(),
        })
    })
    .unwrap()
}

fn cli(dir: &Temp, cmd: &str) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_tieline"))
        .arg(cmd)
        .arg(dir.socket())
        .arg("--json")
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
    serde_json::from_slice(&out.stdout).unwrap()
}

#[test]
fn small_coordinator_reports_its_catalog() {
    let dir = Temp::new();
    let _server = bind(&dir, 4096);
    let client = dir.client().with_max_line_bytes(4096);
    let hello = client
        .call(&Request::new("hello", json!({"versions":["tieline/1"]})))
        .unwrap();
    assert_eq!(hello.data.unwrap()["max_line_bytes"], 4096);
    let request = req("describe").with_id(u64::MAX);
    let mut session = client.connect_session().unwrap();
    let mut cursor = 0;
    let mut ops = Vec::new();
    loop {
        let mut query = request.clone();
        if cursor != 0 {
            query.cursor = Some(cursor);
        }
        let reply = session.call(&query).unwrap();
        assert!(reply.ok);
        assert_eq!(reply.id, Some(u64::MAX));
        assert!(session.last_frame_bytes() <= 4096);
        let page = Manifest::from_description(reply.data.unwrap()).unwrap();
        page.validate().unwrap();
        assert!(!page.ops.is_empty());
        ops.extend(page.ops);
        assert_eq!(reply.cursor, Some(ops.len() as u64));
        if cursor == 0 {
            assert_eq!(reply.truncated, Some(true));
        }
        cursor = reply.cursor.unwrap();
        if reply.truncated == Some(false) {
            break;
        }
    }
    let end = session.call(&request.clone().with_cursor(cursor)).unwrap();
    assert_eq!(end.truncated, Some(false));
    assert_eq!(end.data.unwrap()["manifest"]["ops"], json!([]));
    for bad in [
        request.clone().with_cursor(cursor + 1),
        request.clone().with_max_bytes(20),
    ] {
        assert_eq!(
            session.call(&bad).unwrap().error.unwrap().code,
            ErrorCode::InvalidRequest
        );
    }
    let reference = Temp::new();
    let _full = bind(&reference, DEFAULT_MAX_LINE_BYTES);
    let whole = reference.client().call(&request).unwrap();
    assert!(whole.truncated.is_none());
    let mut expected = whole.data.unwrap();
    expected["manifest"]["metadata"]["capabilities"]["max_frame_bytes"] = json!(4096);
    let manifest = Manifest::from_description(expected.clone()).unwrap();
    assert_eq!(ops, manifest.ops);
    assert_eq!(
        session.describe(&request).unwrap().data.as_ref(),
        Some(&expected)
    );
    let sized = request.clone().with_max_bytes(1024);
    let first = client.call(&sized).unwrap().data.unwrap();
    assert!(serde_json::to_vec(&first).unwrap().len() <= 1024);
    assert_eq!(
        client.describe(&sized).unwrap().data.as_ref(),
        Some(&expected)
    );
    let hub = Hub::new().with_pinned_only().with_max_line_bytes(4096);
    assert!(hub.register_socket("agents", dir.socket()));
    assert_eq!(hub.resolve("agents").unwrap().manifest, manifest);
    assert_eq!(cli(&dir, "describe")["data"], expected);
    assert_eq!(cli(&dir, "check")["operations"], ops.len());
}

fn call(client: &Client, who: &str, op: &str, mut params: Value) -> Value {
    params["session_id"] = json!("s");
    let result = client
        .call(&Request::new(op, params).with_token(who).with_id(u64::MAX))
        .unwrap();
    assert!(result.ok, "{op}: {result:?}");
    result.data.unwrap()
}

#[test]
fn snapshot_and_each_list_resume_after_long_ids() {
    let dir = Temp::new();
    let _server = bind(&dir, 4096);
    let c = dir.client().with_max_line_bytes(4096);
    let keys: Vec<_> = (0..35).map(|i| format!("k{i:0127}")).collect();
    let jobs: Vec<_> = (0..35).map(|i| format!("z{i:0127}")).collect();
    for (id, job) in keys.iter().zip(&jobs) {
        call(&c, "a", "agent.ping", json!({"id":id,"to":"b"}));
        call(
            &c,
            "a",
            "task.update",
            json!({"id":id,"files":[],"progress":"x","pending_tests":[],"revision":0}),
        );
        call(
            &c,
            "a",
            "handoff",
            json!({"id":id,"task":id,"revision":1,"to":"b","objective":"next"}),
        );
        call(
            &c,
            "a",
            "grant.request",
            json!({"id":id,"owner":"b","resource":"index","action":"read","ttl_ms":60000}),
        );
        call(
            &c,
            id,
            "agent.register",
            json!({"ttl_ms":60000,"capabilities":[]}),
        );
        call(
            &c,
            "a",
            "task.enqueue",
            json!({"id":job,"objective":"ship"}),
        );
    }
    let snapshot = call(&c, "b", "agent.snapshot", json!({}));
    for (op, key, field) in [
        ("task.list", "tasks", "ids"),
        ("agent.pending", "messages", "ids"),
        ("handoff.pending", "handoffs", "ids"),
        ("grant.list", "", "ids"),
        ("agent.find", "", "agents"),
        ("task.queue", "", "ids"),
    ] {
        let mut ids = Vec::new();
        if !key.is_empty() {
            assert_eq!(snapshot["more"][key], true);
            ids.extend(snapshot[key].as_array().unwrap().iter().cloned());
            assert!(!ids.is_empty());
        }
        let mut pages = 0;
        loop {
            let part = call(&c, "b", op, json!({"after":ids.last()}));
            let batch = part[field].as_array().unwrap();
            assert!(!batch.is_empty() && batch.len() < 100);
            ids.extend(batch.iter().cloned());
            pages += 1;
            assert!(pages < 10);
            if part["more"] != true {
                break;
            }
        }
        assert!(pages > 1);
        let want = match op {
            "task.list" => json!([keys.clone(), jobs.clone()].concat()),
            "task.queue" => json!(jobs),
            _ => json!(keys),
        };
        assert_eq!(Value::Array(ids), want, "{op}");
    }
}

#[test]
fn resource_with_escaped_summary_and_long_owner_still_has_room_for_text() {
    let dir = Temp::new();
    let _server = bind(&dir, 4096);
    let c = dir.client().with_max_line_bytes(4096);
    let owner = "a".repeat(128);
    let resource = call(
        &c,
        &owner,
        "resource.put",
        json!({"id":"log","text":"🐈","summary":"\u{1}".repeat(328)}),
    );
    let page = call(&c, &owner, "resource.read", json!({"ref":resource["ref"]}));
    assert_eq!(page["text"], "🐈");
}

#[test]
fn broken_continuations_never_register_a_partial_service() {
    for fault in [
        "cursor",
        "identity",
        "duplicate",
        "missing_flag",
        "policy",
        "empty",
    ] {
        let dir = Temp::new();
        let _s = Server::bind(ServerConfig::new(dir.socket()), move |r| {
            let first = r.cursor.is_none();
            let name = if first || fault == "duplicate" {
                "first"
            } else {
                "next"
            };
            let op = json!({"op":name,"usage":name,"summary":"","requires_write":!first});
            let mut page = json!({"protocol":"tieline/1","tool":"test","version":"1","ops":[op]});
            if !first {
                match fault {
                    "identity" => page["tool"] = json!("other"),
                    "empty" => page["ops"] = json!([]),
                    "policy" => {
                        page["metadata"] = json!({"capabilities":{"projection":["absent"]}})
                    }
                    _ => {}
                }
            }
            if !first && fault == "missing_flag" {
                return Response::ok(page);
            }
            Response::ok_delta(page, if first || fault == "cursor" { 1 } else { 2 }, first)
        })
        .unwrap();
        let hub = Hub::new().with_pinned_only();
        assert!(!hub.register_socket("test", dir.socket()), "{fault}");
        assert!(hub.services().is_empty());
    }
}

#[test]
fn all_catalog_pages_share_a_deadline_and_authentication() {
    let dir = Temp::new();
    let _s = Server::bind(ServerConfig::new(dir.socket()), |request| {
        if request.token.as_deref() != Some("fixture") || request.id != Some(37) {
            return Response::err(ErrorCode::Denied, "expected the same token and ID");
        }
        let next = request.cursor.unwrap_or(0) + 1;
        if request.params["slow"] == true {
            thread::sleep(ms(120));
        }
        let op =
            json!({"op":format!("op{next}"),"usage":"fixture","summary":"","requires_write":false});
        let data = json!({"tool":"test","protocol":"tieline/1","version":"1","ops":[op]});
        Response::ok_delta(data, next, next < 3)
    })
    .unwrap();
    let mut request = req("describe").with_token("fixture").with_id(37);
    let reply = dir.client().describe(&request).unwrap();
    assert_eq!(reply.id, Some(37));
    assert_eq!(reply.data.unwrap()["ops"].as_array().unwrap().len(), 3);
    request.params["slow"] = json!(true);
    let result = dir.client().with_timeout(ms(250)).describe(&request);
    assert!(matches!(result,Err(TransportError::Io(e)) if e.kind()==std::io::ErrorKind::TimedOut));
}
