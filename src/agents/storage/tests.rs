use super::*;

fn apply_and_check(runtime: &Runtime, agent: &str, op: &str, mut params: Value) -> Value {
    let cursor = params
        .as_object_mut()
        .unwrap()
        .remove("offset")
        .and_then(|v| v.as_u64());
    let mut req = Request::new(op, params);
    req.cursor = cursor;
    let response = runtime
        .run(
            &Identity {
                agent: agent.into(),
                session_id: "s".into(),
            },
            req,
        )
        .unwrap();
    let recovered = runtime.store.as_ref().unwrap().load().unwrap().unwrap();
    assert_eq!(
        json!(recovered),
        json!(*runtime.state.lock().unwrap()),
        "{op}"
    );
    response
}

#[test]
fn replay_matches_live_state_after_each_mutation() {
    let dir = std::env::temp_dir().join(format!(
        "tieline-deltas-{}-{}",
        std::process::id(),
        registry::now()
    ));
    let mut runtime = Runtime::new(4, 100);
    let store = Store::open(&dir).unwrap();
    store.save(runtime.state.get_mut().unwrap()).unwrap();
    runtime.store = Some(store);
    let request = |agent, op, params| apply_and_check(&runtime, agent, op, params);
    let large = "🐈".repeat(8192);
    let wal_size = || dir.join("updates.wal").metadata().unwrap().len();
    request(
        "a",
        "agent.register",
        json!({"capabilities":["rust"],"ttl_ms":60000}),
    );
    request(
        "a",
        "agent.question",
        json!({"id":"q","to":"b","text":large}),
    );
    let before = wal_size();
    request("b", "agent.ack", json!({"id":"q"}));
    assert!(wal_size() - before < 4096);
    request(
        "b",
        "agent.answer",
        json!({"id":"a","to":"a","reply_to":"q","text":"ok"}),
    );
    request("a", "agent.unregister", json!({}));
    request(
        "a",
        "resource.put",
        json!({"id":"log","more":true,"text":large}),
    );
    let before = wal_size();
    request(
        "a",
        "resource.put",
        json!({"id":"log","text":"tail","offset":large.len()}),
    );
    assert!(wal_size() - before < 4096);
    request(
        "a",
        "task.update",
        json!({"id":"t","revision":0,"files":["lib.rs"],"progress":"ready","pending_tests":[]}),
    );
    request(
        "a",
        "context.set",
        json!({"task":"t","revision":1,"notes":{"objective":"build"}}),
    );
    request(
        "a",
        "lease.acquire",
        json!({"resource":"lib.rs","ttl_ms":60000}),
    );
    request(
        "a",
        "handoff",
        json!({"id":"h","task":"t","to":"b","revision":2,"objective":"ship"}),
    );
    request("b", "handoff.accept", json!({"id":"h"}));
    request("a", "task.enqueue", json!({"id":"job","objective":"build"}));
    let job = request("b", "task.claim", json!({"key":"first","ttl_ms":60000}));
    request(
        "b",
        "task.complete",
        json!({"id":"job","fence":job["fence"]}),
    );
    request(
        "a",
        "maintenance.prune",
        json!({"before_ms":registry::now()}),
    );
    drop(runtime);
    fs::remove_dir_all(dir).unwrap();
}
