use super::*;

fn durable_runtime(history: usize, limit: usize, dir: &Path) -> io::Result<Runtime> {
    let mut runtime = Runtime::new(history, limit);
    runtime.restore_store(dir)?;
    runtime
        .store
        .as_ref()
        .unwrap()
        .save(runtime.state.get_mut().unwrap(), || Ok(()))?;
    Ok(runtime)
}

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
    store
        .save(runtime.state.get_mut().unwrap(), || Ok(()))
        .unwrap();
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
    request("a", "agent.ack", json!({"id":"a"}));
    let before = wal_size();
    let archived = request(
        "a",
        "maintenance.prune",
        json!({"before_ms":registry::now()}),
    );
    assert_eq!(archived["archived"], 2);
    assert!(wal_size() - before < 4096);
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

fn durable_test() -> (PathBuf, Runtime) {
    let dir = std::env::temp_dir().join(format!("tl-wal-{}", crate::new_generation()));
    let runtime = durable_runtime(8, 1024, &dir).unwrap();
    (dir, runtime)
}

fn ping(runtime: &Runtime, id: u64) {
    runtime
        .run(
            &Identity {
                agent: "a".into(),
                session_id: "s".into(),
            },
            Request::new("agent.ping", json!({"id":format!("m{id}"),"to":"b"})),
        )
        .unwrap();
}

#[test]
fn rejects_partial_backups_and_non_monotonic_transactions() {
    let (dir, runtime) = durable_test();
    ping(&runtime, 1);
    ping(&runtime, 2);
    let path = dir.join("updates.wal");
    let store = runtime.store.as_ref().unwrap();
    let wal = fs::read_to_string(&path).unwrap();
    let restored = store.load().unwrap().unwrap();
    // Simulate the interval after the snapshot rename and before WAL trimming.
    checkpoint::snapshot(&dir, &restored).unwrap();
    assert_eq!(store.load().unwrap().unwrap().transaction, 2);
    ping(&runtime, 3);
    assert_eq!(store.load().unwrap().unwrap().transaction, 3);
    let mut file = OpenOptions::new().append(true).open(&path).unwrap();
    file.write_all(wal.as_bytes()).unwrap();
    drop(file);
    assert!(store.load().is_err());
    fs::remove_file(path).unwrap();
    assert!(store.load().is_err());
    drop(runtime);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn checkpoint_keeps_concurrent_suffix_and_restart_trims_torn_tail() {
    let (dir, runtime) = durable_test();
    for i in 1..=337 {
        ping(&runtime, i);
    }
    let store = runtime.store.as_ref().unwrap();
    let restored = store.load().unwrap().unwrap();
    assert_eq!(json!(restored), json!(*runtime.state.lock().unwrap()));
    let path = dir.join("updates.wal");
    assert_eq!(fs::read_to_string(&path).unwrap().lines().count(), 17);
    drop(runtime);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"{")
        .unwrap();
    let next = durable_runtime(8, 1024, &dir).unwrap();
    assert_eq!(json!(restored), json!(*next.state.lock().unwrap()));
    assert_eq!(path.metadata().unwrap().len(), 0);
    ping(&next, 338);
    drop(next);
    let next = durable_runtime(8, 1024, &dir).unwrap();
    assert_eq!(next.state.lock().unwrap().transaction, 338);
    drop(next);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn failed_compaction_stops_serving_and_preserves_synced_writes() {
    let (dir, runtime) = durable_test();
    let temp = dir.join("state.json.tmp");
    fs::create_dir(&temp).unwrap();
    for i in 1..=64 {
        ping(&runtime, i);
    }
    assert!(runtime.store.as_ref().unwrap().writer.finish().is_err());
    let result = runtime.run(
        &Identity {
            agent: "a".into(),
            session_id: "s".into(),
        },
        Request::new("metrics", json!({})),
    );
    assert_eq!(result.unwrap_err().error.unwrap().code, ErrorCode::Internal);
    drop(runtime);
    fs::remove_dir(temp).unwrap();
    let recovered = durable_runtime(8, 1024, &dir).unwrap();
    assert_eq!(recovered.state.lock().unwrap().transaction, 64);
    drop(recovered);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn legacy_checkpoint_without_journal_upgrades_once_and_restores_answer_reservations() {
    let (dir, runtime) = durable_test();
    apply_and_check(
        &runtime,
        "a",
        "agent.question",
        json!({"id":"q","to":"b","text":"old"}),
    );
    apply_and_check(
        &runtime,
        "a",
        "task.update",
        json!({"id":"old","revision":0,"files":[],
            "pending_tests":[],"status":"done","progress":"complete"}),
    );
    let mut legacy = json!(*runtime.state.lock().unwrap());
    let epoch = legacy["epoch"].clone();
    legacy.as_object_mut().unwrap().remove("journal_required");
    let session = &mut legacy["sessions"]["s"];
    session.as_object_mut().unwrap().remove("archived");
    session.as_object_mut().unwrap().remove("finished_tasks");
    session["messages"]["q"]
        .as_object_mut()
        .unwrap()
        .remove("generation");
    legacy["events"][0]["data"]
        .as_object_mut()
        .unwrap()
        .remove("generation");
    drop(runtime);
    checkpoint::snapshot(&dir, &legacy).unwrap();
    let journal = dir.join("updates.wal");
    fs::remove_file(&journal).unwrap();
    let upgraded = durable_runtime(8, 2, &dir).unwrap();
    {
        let state = upgraded.state.lock().unwrap();
        assert_eq!(epoch, state.epoch);
        assert!(state.journal_required);
        assert_eq!(state.sessions["s"].unanswered, 1);
        assert!(state.sessions["s"].finished_tasks.contains_key("old"));
        assert!(state.sessions["s"].messages["q"].generation.is_empty());
    }
    assert!(journal.exists());
    apply_and_check(
        &upgraded,
        "b",
        "agent.answer",
        json!({"id":"r","reply_to":"q","reply_generation":"","to":"a","text":"ok"}),
    );
    apply_and_check(&upgraded, "a", "agent.ack", json!({"id":"r"}));
    apply_and_check(
        &upgraded,
        "a",
        "maintenance.prune",
        json!({"before_ms":registry::now()}),
    );
    drop(upgraded);
    let restored = durable_runtime(8, 2, &dir).unwrap();
    assert_eq!(restored.state.lock().unwrap().sessions["s"].unanswered, 0);
    let metrics = apply_and_check(&restored, "b", "metrics", json!({}));
    assert_eq!(metrics["capacity"]["messages"], 0);
    assert_eq!(metrics["capacity"]["archived_text_bytes"], 5);
    let old = apply_and_check(&restored, "a", "agent.get", json!({"id":"r"}));
    assert_eq!(old["message"]["text"], "ok");
    apply_and_check(
        &restored,
        "a",
        "agent.question",
        json!({"id":"next","to":"b","text":"ready?"}),
    );
    let deleted = apply_and_check(
        &restored,
        "a",
        "maintenance.prune",
        json!({"before_ms":registry::now(),"answered":true}),
    );
    assert_eq!(deleted["messages"], 2);
    drop(restored);
    fs::remove_file(&journal).unwrap();
    assert!(durable_runtime(8, 2, &dir).is_err());
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn recovery_never_takes_over_a_different_or_live_socket() {
    use std::os::unix::fs::MetadataExt;
    use std::os::unix::net::UnixListener;
    let (dir, runtime) = durable_test();
    let store = runtime.store.as_ref().unwrap();
    let path = dir.join("server.sock");
    let listener = UnixListener::bind(&path).unwrap();
    let entry = fs::symlink_metadata(&path).unwrap();
    store
        .remember_socket(&path, (entry.dev(), entry.ino()))
        .unwrap();
    store.recover_socket(&path).unwrap();
    assert!(path.exists());
    drop(listener);
    fs::rename(&path, dir.join("old.sock")).unwrap();
    drop(UnixListener::bind(&path).unwrap());
    store.recover_socket(&path).unwrap();
    assert!(path.exists());
    fs::rename(&path, dir.join("replacement.sock")).unwrap();
    fs::write(&path, b"preserve").unwrap();
    store.recover_socket(&path).unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"preserve");
    drop(runtime);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn rejects_archive_index_that_hides_a_pending_message() {
    let (dir, runtime) = durable_test();
    apply_and_check(&runtime, "a", "agent.ping", json!({"id":"p","to":"b"}));
    let mut damaged = json!(*runtime.state.lock().unwrap());
    damaged["sessions"]["s"]["archived"] = json!({"p":null});
    drop(runtime);
    checkpoint::snapshot(&dir, &damaged).unwrap();
    let error = durable_runtime(8, 1024, &dir).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("incomplete archived message pair")
    );
    fs::remove_dir_all(dir).unwrap();
}
