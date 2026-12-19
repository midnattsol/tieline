use super::*;

#[test]
fn jobs_enforce_dependencies_priorities_and_fences() {
    let f = Fixture::new("jobs");
    let spec =
        json!({"id":"build","objective":"build","priority":5,"max_attempts":2,"backoff_ms":10});
    for _ in 0..2 {
        f.call("a", "task.enqueue", spec.clone());
    }
    f.call(
        "a",
        "task.enqueue",
        json!({"id":"deploy","objective":"deploy","depends":["build"],"priority":99}),
    );
    assert_eq!(
        f.fail(
            "a",
            "task.enqueue",
            json!({"id":"cycle","depends":["cycle"],"objective":"no"})
        ),
        ErrorCode::InvalidRequest
    );
    let first = f.call("b", "task.claim", json!({"ttl_ms":80}));
    assert_eq!(first["spec"]["id"], "build");
    assert_eq!(
        f.fail("c", "task.claim", json!({"ttl_ms":1000})),
        ErrorCode::NotFound
    );
    f.call(
        "b",
        "task.heartbeat",
        json!({"id":"build","ttl_ms":40,"fence":first["fence"]}),
    );
    let wait = f
        .request(
            "c",
            "wait",
            json!({"any":[{"task":"build","status":"queued"}]}),
        )
        .with_timeout_ms(2000);
    assert!(f.send(wait).ok);
    let second = f.call("c", "task.claim", json!({"ttl_ms":2000}));
    assert_eq!(second["attempt"], 2);
    assert_eq!(
        f.fail(
            "b",
            "task.complete",
            json!({"id":"build","fence":first["fence"]})
        ),
        ErrorCode::Denied
    );
    f.call(
        "c",
        "task.fail",
        json!({"id":"build","fence":second["fence"],"detail":"compiler"}),
    );
    assert_eq!(
        f.call("a", "task.queue", json!({"status":"dead"}))["ids"],
        json!(["build"])
    );
    f.call("a", "task.retry", json!({"id":"build"}));
    let third = f.call("b", "task.claim", json!({"ttl_ms":1000}));
    for _ in 0..2 {
        f.call(
            "b",
            "task.complete",
            json!({"id":"build","fence":third["fence"]}),
        );
    }
    assert_eq!(
        f.call("c", "task.claim", json!({"ttl_ms":2000}))["spec"]["id"],
        "deploy"
    );
}

#[test]
fn claims_are_idempotent_concurrent_and_prunable() {
    let f = Fixture::new("claims");
    for id in ["one", "two", "three"] {
        f.call(
            "a",
            "task.enqueue",
            json!({"id":id,"objective":"test","priority":if id=="one"{10}else{1}}),
        );
    }
    let params = json!({"ttl_ms":5000,"key":"stable"});
    let job = f.call("b", "task.claim", params.clone());
    assert_eq!(job["spec"]["id"], "one");
    assert_eq!(f.call("b", "task.claim", params.clone()), job);
    f.call("b", "task.claim", json!({"ttl_ms":5000}));
    assert_eq!(
        f.fail("b", "task.claim", json!({"ttl_ms":5000})),
        ErrorCode::Busy
    );
    f.call(
        "b",
        "task.complete",
        json!({"id":"one","fence":job["fence"]}),
    );
    assert_eq!(f.fail("b", "task.claim", params), ErrorCode::InvalidRequest);
    let cutoff = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert_eq!(
        f.call("c", "maintenance.prune", json!({"before_ms":cutoff}))["jobs"],
        0
    );
    assert_eq!(
        f.call("a", "maintenance.prune", json!({"before_ms":cutoff}))["jobs"],
        1
    );
    std::thread::scope(|s| {
        let workers: Vec<_> = ["c", "d", "e", "f"]
            .iter()
            .map(|name| {
                s.spawn(|| {
                    f.send(f.request(name, "task.claim", json!({"ttl_ms":5000})))
                        .ok
                })
            })
            .collect();
        assert_eq!(
            workers
                .into_iter()
                .map(|w| w.join().unwrap())
                .filter(|ok| *ok)
                .count(),
            1
        );
    });
}
