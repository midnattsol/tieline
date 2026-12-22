use super::*;
use serde_json::Value;

#[path = "quotas.rs"]
mod quotas;

fn agent_server(d: &Temp, limit: usize) -> Server {
    agents::bind(ServerConfig::new(d.socket()), 100, limit, |t, _| {
        Some(agents::Identity {
            agent: t?.into(),
            session_id: "s".into(),
        })
    })
    .unwrap()
}
fn action(d: &Temp, a: &str, op: &str, mut p: Value) -> Response {
    p["session_id"] = json!("s");
    d.client().call(&Request::new(op, p).with_token(a)).unwrap()
}
#[test]
fn handoff_preserves_consistent_notes() {
    let d = Temp::new();
    let _s = agent_server(&d, 10);
    assert!(
        action(
            &d,
            "a",
            "task.update",
            json!({"id":"t","files":[],"progress":"x","pending_tests":[],"revision":0})
        )
        .ok
    );
    assert!(action(&d,"a","context.set",json!({"task":"t","revision":1,"notes":{"history":["previous"],"decisions":["design"],"blockers":["test"]}})).ok);
    assert!(
        action(
            &d,
            "a",
            "handoff",
            json!({"task":"t","revision":2,"id":"h","to":"b","objective":"next"})
        )
        .ok
    );
    assert!(action(&d, "b", "handoff.accept", json!({"id":"h"})).ok);
    let notes = action(&d, "b", "capsule.export", json!({"task":"t"}))
        .data
        .unwrap()["notes"]
        .clone();
    assert_eq!(notes["history"], json!([]));
    assert_eq!(notes["blockers"], json!([]));
    assert_eq!(notes["decisions"], json!(["design"]));
}
#[test]
fn answers_possible_after_pruning_old_conversations() {
    let d = Temp::new();
    let _s = agent_server(&d, 2);
    assert!(
        action(
            &d,
            "a",
            "agent.question",
            json!({"id":"q","to":"b","text":"ok?"})
        )
        .ok
    );
    assert!(
        action(
            &d,
            "b",
            "agent.answer",
            json!({"id":"r","to":"a","text":"yes","reply_to":"q"})
        )
        .ok
    );
    assert!(action(&d, "a", "agent.ack", json!({"id":"r"})).ok);
    let t = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64;
    let before = value(&d, "b", "agent.get", json!({"id":"q"}));
    for (a, moved) in [("a", 2), ("b", 0)] {
        let report = value(&d, a, "maintenance.prune", json!({"before_ms":t}));
        assert_eq!(report["messages"], 0);
        assert_eq!(report["archived"], moved);
    }
    let r = action(
        &d,
        "a",
        "agent.question",
        json!({"id":"next","to":"b","text":"ok?"}),
    );
    assert!(r.ok, "{r:?}");
    value(
        &d,
        "b",
        "agent.answer",
        json!({"id":"r2","to":"a","text":"yes","reply_to":"next"}),
    );
    assert_eq!(value(&d, "b", "agent.get", json!({"id":"q"})), before);
    let original = json!({"id":"q","to":"b","text":"ok?"});
    assert_eq!(value(&d, "a", "agent.question", original)["answer_id"], "r");
    assert_eq!(
        value(&d, "a", "agent.get", json!({"id":"r"}))["message"]["text"],
        "yes"
    );
    assert!(!action(&d, "c", "agent.get", json!({"id":"q"})).ok);
    value(&d, "a", "agent.ack", json!({"id":"r2"}));
    let full = value(&d, "a", "maintenance.prune", json!({"before_ms":now_ms()}));
    assert_eq!(full["archive_full"], true);
    assert_eq!(full["archived"], 0);
    let capacity = &value(&d, "a", "metrics", json!({}))["capacity"];
    assert_eq!(capacity["messages"], 2);
    assert_eq!(capacity["sender_messages"], 1);
    assert_eq!(capacity["archived_messages"], 2);
    assert_eq!(capacity["archived_text_bytes"], 6);
    assert_eq!(value(&d, "b", "agent.get", json!({"id":"q"})), before);
    let delete = value(
        &d,
        "a",
        "maintenance.prune",
        json!({"before_ms":now_ms(),"answered":true}),
    );
    assert_eq!(delete["messages"], 4);
    for id in ["q", "r", "next", "r2"] {
        assert_eq!(
            action(&d, "a", "agent.get", json!({"id":id}))
                .error
                .unwrap()
                .code,
            ErrorCode::NotFound
        );
    }
}
#[test]
fn independent_file_lease_survives_task_completion() {
    let d = Temp::new();
    let _s = agent_server(&d, 10);
    let mut task = json!({"id":"t","files":["f"],"progress":"x","pending_tests":[],"revision":0});
    assert!(action(&d, "a", "task.update", task.clone()).ok);
    let l = json!({"resource":"f","ttl_ms":10000});
    let fence = action(&d, "a", "lease.acquire", l.clone()).data.unwrap()["fence"].clone();
    task["revision"] = json!(1);
    task["status"] = json!("done");
    assert!(action(&d, "a", "task.update", task).ok);
    let still = action(&d, "a", "lease.get", l);
    assert_eq!(still.data.unwrap_or_default()["fence"], fence);
}
#[test]
fn wait_cursor_is_resumable_when_commit_has_several_events() {
    let d = Temp::new();
    let (paused, observed) = std::sync::mpsc::channel();
    let (resume, go) = std::sync::mpsc::channel();
    let go = std::sync::Mutex::new(go);
    let n = AtomicUsize::new(0);
    let _s = agents::bind(ServerConfig::new(d.socket()), 100, 10, move |t, _| {
        if t == Some("observer") && n.fetch_add(1, Ordering::SeqCst) == 1 {
            paused.send(()).unwrap();
            let _ = go.lock().unwrap().recv_timeout(ms(1500));
        }
        Some(agents::Identity {
            agent: t?.into(),
            session_id: "s".into(),
        })
    })
    .unwrap();
    assert!(
        action(
            &d,
            "a",
            "task.update",
            json!({"id":"t","files":[],"progress":"x","pending_tests":[],"revision":0})
        )
        .ok
    );
    assert!(
        action(
            &d,
            "a",
            "handoff",
            json!({"task":"t","revision":1,"id":"h","to":"b","objective":"next"})
        )
        .ok
    );
    let mut obs = d.client().connect_session().unwrap();
    obs.subscribe_with_token(
        &["agent.s.observer.*", "coordination.s.*"],
        Some("observer"),
    )
    .unwrap();
    let p = d.socket();
    let join = thread::spawn(move || {
        Client::new(p)
            .call(
                &Request::new("handoff.accept", json!({"session_id":"s","id":"h"})).with_token("b"),
            )
            .unwrap()
    });
    observed.recv_timeout(ms(1000)).unwrap();
    let r = d
        .client()
        .call(
            &Request::new(
                "wait",
                json!({"session_id":"s","any":[{"event":"agent.handoff"}]}),
            )
            .with_token("a")
            .with_cursor(2)
            .with_timeout_ms(100),
        )
        .unwrap()
        .data
        .unwrap();
    let seq = r["cursor"].as_u64().unwrap();
    let result = d.client().connect_session().unwrap().subscribe_from(
        &["agent.s.a.*"],
        seq,
        r["epoch"].as_str(),
        Some("a"),
    );
    let parallel = action(&d, "b", "agent.ping", json!({"id":"concurrent","to":"a"}));
    resume.send(()).unwrap();
    assert!(parallel.ok);
    assert!(join.join().unwrap().ok);
    let after = d
        .client()
        .connect_session()
        .unwrap()
        .subscribe_from(&["agent.s.a.*"], seq, r["epoch"].as_str(), Some("a"))
        .unwrap();
    assert_eq!(after.replayed, 1);
    assert!(result.is_ok());
}
#[test]
fn invalid_subscription_id_must_not_remove_all() {
    let d = Temp::new();
    let bus = EventBus::new();
    let _s = Server::bind(
        ServerConfig::new(d.socket()).with_event_bus(bus.clone()),
        |_| Response::ok(json!({})),
    )
    .unwrap();
    let mut c = d.client().connect_session().unwrap();
    c.subscribe(&["a"]).unwrap();
    c.subscribe(&["b"]).unwrap();
    let r = c
        .call(&Request::new("unsubscribe", json!({"subscription_id":"1"})))
        .unwrap();
    assert_eq!(bus.subscriber_count(), 2, "{r:?}");
}
#[cfg(feature = "persistence")]
#[test]
fn control_restore_after_reopening_uses_same_epoch() {
    let d = Temp::new();
    let auth = |t: Option<&str>, _| {
        Some(agents::Identity {
            agent: t?.into(),
            session_id: "s".into(),
        })
    };
    let bind =
        || agents::bind_persistent(ServerConfig::new(d.socket()), 100, 20, d.0.join("db"), auth);
    let s = bind().unwrap();
    assert!(action(&d, "a", "agent.ping", json!({"to":"b","id":"m"})).ok);
    let point = action(&d, "b", "agent.snapshot", json!({})).data.unwrap();
    assert!(s.shutdown(ms(1500)));
    let _next = bind().unwrap();
    assert_eq!(
        point,
        action(&d, "b", "agent.snapshot", json!({})).data.unwrap()
    );
}

#[test]
fn reject_too_small_coordinator_frames() {
    let d = Temp::new();
    let mut cfg = ServerConfig::new(d.socket());
    cfg.max_line_bytes = 4095;
    assert!(agents::bind(cfg, 10, 10, |_, _| None).is_err());
}

fn value(dir: &Temp, agent: &str, op: &str, params: Value) -> Value {
    let result = action(dir, agent, op, params);
    assert!(result.ok, "{op}: {:?}", result.error);
    result.data.unwrap()
}

fn now_ms() -> u64 {
    std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as u64
}

#[test]
fn reservations_survive_competing_sends_and_ack_checks_generation() {
    let d = Temp::new();
    let _server = agent_server(&d, 2);
    value(
        &d,
        "a",
        "agent.question",
        json!({"id":"q","to":"b","text":"old"}),
    );
    let before = value(&d, "b", "agent.get", json!({"id":"q"}))["message"]["generation"].clone();
    let blocked = action(&d, "c", "agent.ping", json!({"id":"x","to":"b"}));
    assert_eq!(blocked.error_reason(), Some("session_capacity"));
    assert_eq!(blocked.error.unwrap().code, ErrorCode::Busy);
    let metrics = value(&d, "a", "metrics", json!({"sizes":true}));
    assert_eq!(metrics["capacity"]["answers_reserved"], 1);
    assert!(metrics["session_json_bytes"].as_u64().unwrap() > 0);
    value(
        &d,
        "b",
        "agent.answer",
        json!({"id":"r","to":"a","text":"yes","reply_to":"q"}),
    );
    let prune = |who| {
        value(
            &d,
            who,
            "maintenance.prune",
            json!({"before_ms":now_ms(),"answered":true}),
        )
    };
    assert_eq!(prune("a")["messages"], 0);
    value(&d, "a", "agent.ack", json!({"id":"r"}));
    assert_eq!(prune("b")["messages"], 0);
    assert_eq!(
        value(&d, "a", "maintenance.prune", json!({"before_ms":now_ms()}))["messages"],
        0
    );
    assert_eq!(prune("a")["messages"], 2);
    value(
        &d,
        "a",
        "agent.question",
        json!({"id":"q","to":"b","text":"new"}),
    );
    assert!(!action(&d, "b", "agent.ack", json!({"id":"q","generation":before})).ok);
    let answer = |generation| {
        action(
            &d,
            "b",
            "agent.answer",
            json!({"id":"r","to":"a","text":"yes","reply_to":"q","reply_generation":generation}),
        )
    };
    assert_eq!(answer(before).error.unwrap().code, ErrorCode::NotFound);
    assert_eq!(
        value(&d, "b", "agent.get", json!({"id":"q"}))["message"]["delivered"],
        false
    );
    let current = value(&d, "b", "agent.get", json!({"id":"q"}))["message"]["generation"].clone();
    assert!(answer(current.clone()).ok);
    assert!(answer(current).ok);
}

#[test]
fn stale_offer_has_one_effective_status_and_prune_respects_references() {
    let d = Temp::new();
    let _server = agent_server(&d, 10);
    let reference = value(
        &d,
        "a",
        "resource.put",
        json!({"id":"doc","text":"report","readers":["b"]}),
    )["ref"]
        .clone();
    let mut task = json!({"id":"t","revision":0,"files":[],"progress":"x","pending_tests":[]});
    value(&d, "a", "task.update", task.clone());
    let offer =
        json!({"id":"h","task":"t","revision":1,"to":"b","objective":"next","refs":[reference]});
    let first = value(&d, "a", "handoff", offer.clone());
    task["revision"] = json!(1);
    task["status"] = json!("done");
    value(&d, "a", "task.update", task);
    assert_eq!(value(&d, "a", "handoff", offer.clone())["status"], "stale");
    assert_eq!(
        value(&d, "b", "handoff.get", json!({"id":"h"}))["status"],
        "stale"
    );
    assert_eq!(
        value(&d, "b", "handoff.pending", json!({}))["ids"],
        json!([])
    );
    let clean = |closed| {
        value(
            &d,
            "a",
            "maintenance.prune",
            json!({"before_ms":now_ms(),
        "sealed_resources":true,"done_tasks":true,"closed_handoffs":closed}),
        )
    };
    let preserved = clean(false);
    assert_eq!(preserved["tasks"], 0);
    assert_eq!(preserved["sealed_resources"], 0);
    let cleaned = clean(true);
    for key in ["tasks", "handoffs", "sealed_resources"] {
        assert_eq!(cleaned[key], 1);
    }
    value(
        &d,
        "a",
        "task.update",
        json!({"id":"t","revision":0,"files":[],"progress":"other","pending_tests":[]}),
    );
    value(
        &d,
        "a",
        "handoff",
        json!({"id":"h","task":"t","revision":1,"to":"b","objective":"other"}),
    );
    assert!(
        !action(
            &d,
            "b",
            "handoff.accept",
            json!({"id":"h","generation":first["generation"]})
        )
        .ok
    );
}

#[test]
fn offer_distinguishes_explicit_empty_notes_and_omissions_across_retries() {
    let d = Temp::new();
    let _server = agent_server(&d, 10);
    value(
        &d,
        "a",
        "task.update",
        json!({"id":"t","revision":0,"files":[],"progress":"x","pending_tests":[]}),
    );
    value(
        &d,
        "a",
        "context.set",
        json!({"task":"t","revision":1,"notes":{
        "decisions":["design"],"completed":["first"],"pending":["next"],"refs":["local"],
        "history":["history"],"errors":["private"]}}),
    );
    let input =
        json!({"task":"t","id":"h","to":"b","revision":2,"objective":"ship","completed":[]});
    let first = value(&d, "a", "handoff", input.clone());
    assert_eq!(first["proposal"]["completed"], json!([]));
    assert_eq!(first["proposal"]["decisions"], json!(["design"]));
    assert_eq!(first["proposal"]["pending"], json!(["next"]));
    assert_eq!(first["proposal"]["refs"], json!([]));
    assert_eq!(first, value(&d, "b", "handoff.get", json!({"id":"h"})));
    let accepted = value(
        &d,
        "b",
        "handoff.accept",
        json!({"id":"h","generation":first["generation"]}),
    );
    assert_eq!(accepted, value(&d, "a", "handoff", input));
    let notes = value(&d, "b", "capsule.export", json!({"task":"t"}))["notes"].clone();
    assert_eq!(notes["errors"], json!([]));
    assert_eq!(notes["completed"], json!([]));
    assert_eq!(notes["pending"], json!(["next"]));
}

#[test]
fn equal_priority_jobs_are_fifo_and_higher_priority_still_wins() {
    let d = Temp::new();
    let _server = agent_server(&d, 20);
    for (id, priority) in [("a", 1), ("z", 1), ("b", 2)] {
        value(
            &d,
            "a",
            "task.enqueue",
            json!({"id":id,"objective":"build","priority":priority}),
        );
    }
    for (n, id) in ["b", "a", "z"].iter().enumerate() {
        let job = value(&d, "b", "task.claim", json!({"ttl_ms":10000}));
        assert_eq!(job["spec"]["id"], *id);
        value(
            &d,
            "b",
            "task.complete",
            json!({"id":id,"fence":job["fence"]}),
        );
        value(
            &d,
            "a",
            "task.enqueue",
            json!({"id":format!("zz{n}"),"objective":"build","priority":1}),
        );
    }
}

#[test]
fn smaller_frame_budget_handles_escaped_resource_pages_and_large_trace_rows() {
    let d = Temp::new();
    let mut cfg = ServerConfig::new(d.socket());
    cfg.max_line_bytes = 42_000;
    let _server = agents::bind(cfg, 10, 110, |t, _| {
        Some(agents::Identity {
            agent: t?.into(),
            session_id: "s".into(),
        })
    })
    .unwrap();
    let mut offset = 0;
    for i in 0..4 {
        let put = Request::new(
            "resource.put",
            json!({"id":"res","session_id":"s",
            "text":"\u{1}".repeat(6000),"more":i!=3}),
        )
        .with_cursor(offset)
        .with_token("a");
        assert!(d.client().call(&put).unwrap().ok);
        offset += 6000;
    }
    let mut read = 0;
    while read < offset {
        let req = Request::new(
            "resource.read",
            json!({"ref":"tieline://s/res","session_id":"s"}),
        )
        .with_token("a")
        .with_cursor(read)
        .with_max_bytes(32768);
        let reply = d.client().call(&req).unwrap();
        assert!(reply.ok);
        let next = reply.cursor.unwrap();
        assert!(next > read);
        assert_eq!(
            reply.data.unwrap()["text"].as_str().unwrap().len() as u64,
            next - read
        );
        read = next;
    }
    assert_eq!(read, offset);
    let agent = "a".repeat(128);
    for i in 0..100 {
        value(
            &d,
            &agent,
            "task.update",
            json!({"id":format!("{i:0128}"),"revision":0,"files":[],
            "progress":"ok","pending_tests":[],"_meta":{"correlation":"c".repeat(128),"parent":"p".repeat(128)}}),
        );
    }
    let trace = value(&d, &agent, "trace", json!({}));
    let first = trace["cursor"].as_u64().unwrap();
    assert!(first > 0 && first < trace["head"].as_u64().unwrap());
    assert_eq!(trace["rows"].as_array().unwrap().len() as u64, first - 4);
}
