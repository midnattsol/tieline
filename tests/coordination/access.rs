use super::*;

#[test]
fn private_read_is_checked_on_every_page() {
    let f = Fixture::new("grant-read");
    assert_eq!(
        f.call("builder", "agent.identity", json!({}))["address"],
        "work/builder"
    );
    let key = f.call(
        "builder",
        "resource.put",
        json!({"id":"log","text":"private log"}),
    )["ref"]
        .clone();
    let read = json!({"ref":key});
    let ask = json!({"id":"r","resource":key,"action":"read","owner":"builder","ttl_ms":60000,"reason":"review"});
    let mut id = json!({"id":"r"});
    assert_eq!(
        f.fail("review", "resource.read", read.clone()),
        ErrorCode::NotFound
    );
    let snap = f.call("builder", "agent.snapshot", json!({}));
    for _ in 0..2 {
        assert_eq!(
            f.call("review", "grant.request", ask.clone())["status"],
            "pending"
        );
    }
    id["revision"] = f.call("builder", "grant.get", id.clone())["revision"].clone();
    let req = Request::wake(
        "work",
        snap["epoch"].as_str().unwrap(),
        snap["cursor"].as_u64().unwrap(),
    )
    .with_token("builder")
    .with_timeout_ms(1000);
    assert_eq!(f.send(req).data.unwrap()["cursor"], 1);
    assert_eq!(
        f.call("builder", "grant.list", json!({}))["ids"],
        json!(["r"])
    );
    assert_eq!(
        f.fail("other", "grant.get", id.clone()),
        ErrorCode::NotFound
    );
    assert_eq!(
        f.fail("review", "grant.approve", id.clone()),
        ErrorCode::Denied
    );
    assert_eq!(
        f.fail("stranger", "grant.approve", id.clone()),
        ErrorCode::Denied
    );
    assert_eq!(
        f.call("builder", "grant.approve", id.clone())["status"],
        "active"
    );
    assert_eq!(
        f.call("review", "resource.read", read.clone())["text"],
        "private log"
    );
    assert_eq!(
        f.fail("other", "resource.read", read.clone()),
        ErrorCode::NotFound
    );
    f.call("builder", "grant.revoke", id.clone());
    assert_eq!(
        f.fail("review", "resource.info", read.clone()),
        ErrorCode::NotFound
    );
    assert_eq!(
        f.send(f.request("review", "resource.read", read).with_cursor(2))
            .error
            .unwrap()
            .code,
        ErrorCode::NotFound
    );
    assert_eq!(f.call("review", "grant.request", ask)["status"], "revoked");
    assert_eq!(
        f.fail("builder", "grant.approve", id),
        ErrorCode::InvalidRequest
    );
}

#[test]
fn policy_is_scoped_to_host_subject_resource_and_action() {
    let f = Fixture::new("grant-policy");
    let rule =
        json!({"id":"p","subject":"worker","resource":"build","action":"inspect","ttl_ms":60000});
    let ask = json!({"id":"a","owner":"host","resource":"build","action":"inspect","ttl_ms":10000});
    let check = json!({"subject":"worker","resource":"build","action":"inspect"});
    let allows = |who| f.call(who, "grant.check", check.clone())["allowed"] == true;
    let policy = f.call("host", "grant.policy", rule);
    assert!(!allows("host"));
    let grant = f.call("worker", "grant.request", ask.clone());
    assert_eq!(grant["policy_id"], "p");
    assert!(allows("host"));
    assert!(!allows("other"));
    for (name, field, value) in [
        ("worker", "resource", json!("source")),
        ("worker", "action", json!("execute")),
        ("other", "action", json!("inspect")),
        ("worker", "ttl_ms", json!(61000)),
    ] {
        let mut req = ask.clone();
        req["id"] = json!(format!("{name}_{field}"));
        req[field] = value;
        let pending = f.call(name, "grant.request", req);
        assert_eq!(pending["status"], "pending");
        f.call(
            "host",
            "grant.deny",
            json!({"id":pending["spec"]["id"],"revision":pending["revision"]}),
        );
    }
    f.call(
        "host",
        "grant.revoke",
        json!({"id":"p","revision":policy["revision"]}),
    );
    assert!(!allows("host"));
    let direct =
        json!({"id":"temp","subject":"worker","resource":"build","action":"inspect","ttl_ms":30});
    f.call("host", "grant.create", direct);
    assert!(allows("host"));
    std::thread::sleep(Duration::from_millis(40));
    assert!(!allows("host"));
    assert_eq!(
        f.call("worker", "grant.get", json!({"id":"temp"}))["status"],
        "expired"
    );
}

#[test]
fn single_use_ticket_can_revalidate_without_redeeming_twice() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Tickets(AtomicBool);
    impl agents::Authorizer for Tickets {
        fn resolve(&self, token: Option<&str>, peer: tieline::PeerCred) -> Option<Identity> {
            if token == Some("ticket") {
                return (!self.0.swap(true, Ordering::SeqCst))
                    .then(|| resolve(Some("worker"), peer).unwrap());
            }
            resolve(token, peer)
        }
        fn revalidate(&self, token: Option<&str>, _: tieline::PeerCred, who: &Identity) -> bool {
            token == Some("ticket") && who.agent == "worker" && self.0.load(Ordering::SeqCst)
        }
    }
    let dir = std::env::temp_dir().join(format!("tl-ticket-{}", std::process::id()));
    let path = dir.join("a.sock");
    let server = agents::bind_authorized(
        ServerConfig::new(&path),
        8,
        8,
        Tickets(AtomicBool::new(false)),
    )
    .unwrap();
    let f = Fixture {
        client: Client::new(path),
        server: Some(server),
        dir,
    };
    let snap = f.call("host", "agent.snapshot", json!({}));
    f.call("host", "agent.ping", json!({"id":"one","to":"worker"}));
    let req = Request::wake("work", snap["epoch"].as_str().unwrap(), 0)
        .with_token("ticket")
        .with_timeout_ms(500);
    assert!(f.send(req.clone()).ok);
    assert_eq!(f.send(req).error.unwrap().code, ErrorCode::Denied);
}

#[test]
fn pending_handoff_rechecks_access_before_changing_owner() {
    let f = Fixture::new("grant-transfer");
    f.task(0, "active");
    let key = f.call("a", "resource.put", json!({"id":"log","text":"private"}))["ref"].clone();
    let mut permission =
        json!({"id":"g1","subject":"b","resource":key,"action":"read","ttl_ms":60000});
    let first = f.call("a", "grant.create", permission.clone());
    f.call(
        "a",
        "handoff",
        json!({"id":"offer","task":"t","revision":1,"to":"b","objective":"review","refs":[key]}),
    );
    f.call(
        "a",
        "grant.revoke",
        json!({"id":"g1","revision":first["revision"]}),
    );
    let offer = json!({"id":"offer"});
    assert_eq!(
        f.fail("b", "handoff.accept", offer.clone()),
        ErrorCode::Denied
    );
    assert_eq!(f.call("a", "task.get", json!({"id":"t"}))["owner"], "a");
    assert_eq!(
        f.call("b", "handoff.get", offer.clone())["status"],
        "pending"
    );
    permission["id"] = json!("g2");
    let second = f.call("a", "grant.create", permission);
    assert_eq!(f.call("b", "handoff.accept", offer)["status"], "accepted");
    f.call(
        "a",
        "grant.revoke",
        json!({"id":"g2","revision":second["revision"]}),
    );
    assert_eq!(
        f.call("b", "handoff.accept", json!({"id":"offer"}))["status"],
        "accepted"
    );
}

#[test]
fn old_decision_cannot_approve_reused_request_id() {
    let f = Fixture::new("grant-generation");
    let mut ask =
        json!({"id":"r","owner":"host","resource":"index","action":"inspect","ttl_ms":10});
    let first = f.call("worker", "grant.request", ask.clone());
    let mut decision = json!({"id":"r","revision":first["revision"]});
    std::thread::sleep(Duration::from_millis(25));
    assert_eq!(
        f.call(
            "worker",
            "maintenance.prune",
            json!({"before_ms":first["expires_ms"]})
        )["grants"],
        1
    );
    ask["ttl_ms"] = json!(60000);
    ask["resource"] = json!("logs");
    let current = f.call("worker", "grant.request", ask);
    for op in ["grant.approve", "grant.deny", "grant.revoke"] {
        assert_eq!(
            f.fail("host", op, decision.clone()),
            ErrorCode::InvalidRequest
        );
    }
    assert_eq!(
        f.call("host", "grant.get", json!({"id":"r"}))["status"],
        "pending"
    );
    assert_ne!(first["revision"], current["revision"]);
    assert_eq!(
        f.fail("host", "grant.approve", json!({"id":"r"})),
        ErrorCode::InvalidRequest
    );
    decision["revision"] = current["revision"].clone();
    for _ in 0..2 {
        assert_eq!(
            f.call("host", "grant.approve", decision.clone())["status"],
            "active"
        );
    }
}
