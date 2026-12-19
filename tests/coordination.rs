//! Exercise the coordination contract through real local sockets.
#![cfg(all(unix, feature = "agents"))]
use serde_json::{Value, json};
use std::time::Duration;
use tieline::{
    Client, ErrorCode, Request, Response, ServerConfig,
    agents::{self, Identity},
};

fn resolve(token: Option<&str>, _: tieline::PeerCred) -> Option<Identity> {
    let agent = token?;
    Some(Identity {
        session_id: if agent == "stranger" {
            "elsewhere"
        } else {
            "work"
        }
        .into(),
        agent: agent.into(),
    })
}

struct Fixture {
    client: Client,
    server: Option<tieline::Server>,
    dir: std::path::PathBuf,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("tl-{name}-{}", std::process::id()));
        let path = dir.join("a.sock");
        let server = agents::bind(ServerConfig::new(&path), 32, 100, resolve).unwrap();
        Self {
            client: Client::new(path),
            server: Some(server),
            dir,
        }
    }
    fn request(&self, token: &str, op: &str, mut params: Value) -> Request {
        params["session_id"] = json!("work");
        Request::new(op, params).with_token(token)
    }
    fn send(&self, req: Request) -> Response {
        self.client.call(&req).unwrap()
    }
    fn call(&self, token: &str, op: &str, params: Value) -> Value {
        let r = self.send(self.request(token, op, params));
        assert!(r.ok, "{op}: {:?}", r.error);
        r.data.unwrap()
    }
    fn fail(&self, token: &str, op: &str, params: Value) -> ErrorCode {
        self.send(self.request(token, op, params))
            .error
            .unwrap()
            .code
    }
    fn task(&self, revision: u64, status: &str) {
        self.call("a","task.update",json!({"id":"t","revision":revision,"files":["parser.rs"],"pending_tests":["cargo test"],"progress":"ok","status":status}));
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.take();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn handoff_checks_revision_and_recipient() {
    let f = Fixture::new("transfer");
    f.task(0, "active");
    let mut offer = json!({"id":"h","task":"t","to":"b","revision":1,"objective":"ship","decisions":["no dependencies"]});
    f.call("a", "handoff", offer.clone());
    let id = json!({"id":"h"});
    assert_eq!(f.fail("c", "handoff.get", id.clone()), ErrorCode::Denied);
    assert_eq!(f.fail("a", "handoff.accept", id.clone()), ErrorCode::Denied);
    assert_eq!(
        f.call("b", "agent.snapshot", json!({}))["handoffs"],
        json!(["h"])
    );
    f.task(1, "active");
    assert_eq!(
        f.fail("b", "handoff.accept", id.clone()),
        ErrorCode::InvalidRequest
    );
    f.call("a", "handoff.cancel", id);
    offer["revision"] = json!(2);
    offer["id"] = json!("next");
    f.call("a", "handoff", offer);
    f.call(
        "a",
        "lease.acquire",
        json!({"resource":"parser.rs","ttl_ms":10000}),
    );
    for _ in 0..2 {
        f.call("b", "handoff.accept", json!({"id":"next"}));
    }
    let task = f.call("b", "task.get", json!({"id":"t"}));
    assert_eq!(task["owner"], "b");
    assert_eq!(task["task"]["revision"], 3);
    assert_eq!(
        f.fail("a", "task.update", task["task"].clone()),
        ErrorCode::Denied
    );
    f.call(
        "b",
        "lease.acquire",
        json!({"resource":"parser.rs","ttl_ms":10000}),
    );
}

#[test]
fn resource_read_is_scoped_chunked_and_utf8_safe() {
    let f = Fixture::new("ref");
    let meta = f.call(
        "a",
        "resource.put",
        json!({"id":"log","readers":["b"],"text":"a🐈","more":true}),
    );
    let key = json!({"ref":meta["ref"]});
    assert_eq!(
        f.fail("b", "resource.read", key.clone()),
        ErrorCode::NotFound
    );
    let next = f.request("a", "resource.put", json!({"id":"log","text":"z"}));
    assert!(!f.send(next.clone()).ok);
    assert!(f.send(next.with_cursor(5)).ok);
    assert_eq!(
        f.fail("c", "resource.info", key.clone()),
        ErrorCode::NotFound
    );
    let read = f.request("b", "resource.read", key);
    let page = f.send(read.clone().with_max_bytes(4));
    assert_eq!(page.data.unwrap()["text"], "a");
    assert_eq!(page.cursor, Some(1));
    assert!(!f.send(read.clone().with_cursor(2)).ok);
    assert!(!f.send(read.clone().with_cursor(1).with_max_bytes(2)).ok);
    assert_eq!(f.send(read.with_cursor(1)).data.unwrap()["text"], "🐈z");
    f.task(0, "active");
    assert_eq!(f.fail("a","handoff",json!({"id":"h","to":"c","revision":1,"task":"t","objective":"ship","refs":[meta["ref"]]})),ErrorCode::Denied);
}

#[test]
fn leased_resource_expires_and_old_fence_cannot_release_new_owner() {
    let f = Fixture::new("lease");
    let lease = json!({"resource":"a","ttl_ms":200});
    let old = f.call("a", "lease.acquire", lease.clone());
    assert_eq!(f.fail("b", "lease.acquire", lease.clone()), ErrorCode::Busy);
    let renewal = json!({"resource":"a","ttl_ms":50,"fence":old["fence"]});
    assert_eq!(
        f.fail("b", "lease.renew", renewal.clone()),
        ErrorCode::Denied
    );
    f.call("a", "lease.renew", renewal.clone());
    let wait = f
        .request("b", "wait", json!({"any":[{"event":"lease.free"}]}))
        .with_cursor(0)
        .with_timeout_ms(2000);
    assert_eq!(f.send(wait).data.unwrap()["event"]["data"]["resource"], "a");
    let new = f.call("a", "lease.acquire", lease);
    assert_ne!(old["fence"], new["fence"]);
    assert_eq!(f.fail("a", "lease.release", renewal), ErrorCode::Denied);
    f.call(
        "a",
        "lease.release",
        json!({"resource":"a","fence":new["fence"]}),
    );
    f.call("b", "wait", json!({"any":[{"free":"a"}]}));
}

#[test]
fn discovery_and_compound_wait_observe_only_own_session() {
    let f = Fixture::new("wait");
    f.call(
        "a",
        "agent.register",
        json!({"capabilities":["rust","review"],"ttl_ms":60000}),
    );
    let query = json!({"capabilities":["rust"],"status":"available"});
    assert_eq!(
        f.call("b", "agent.find", query.clone())["agents"],
        json!(["a"])
    );
    assert_eq!(
        f.fail("stranger", "agent.find", query.clone()),
        ErrorCode::Denied
    );
    f.call("a", "agent.unregister", json!({}));
    assert_eq!(f.call("b", "agent.find", query)["agents"], json!([]));
    let any = json!({"any":[{"event":"build.failed"},{"task":"t","status":"done"}]});
    let wait = f
        .request("b", "wait", any.clone())
        .with_timeout_ms(2000)
        .with_cursor(0);
    std::thread::scope(|s| {
        let waiter = s.spawn(|| f.send(wait));
        f.call(
            "a",
            "agent.signal",
            json!({"id":"sig","event":"build.failed","text":"error","to":"b"}),
        );
        assert_eq!(waiter.join().unwrap().data.unwrap()["index"], 0);
    });
    let other = f
        .request("c", "wait", any.clone())
        .with_timeout_ms(10)
        .with_cursor(0);
    assert_eq!(f.send(other).error.unwrap().code, ErrorCode::Timeout);
    f.task(0, "done");
    assert_eq!(f.call("c", "wait", any)["index"], 1);
    let cancel = f
        .request("c", "wait", json!({"any":[{"event":"agent.answer"}]}))
        .with_timeout_ms(2000)
        .with_id(42);
    std::thread::scope(|s| {
        let waiter = s.spawn(|| f.send(cancel));
        for _ in 0..50 {
            if f.client.cancel(42).unwrap().data.unwrap()["cancelled"] == true {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            waiter.join().unwrap().error.unwrap().code,
            ErrorCode::Cancelled
        );
    });
}

#[cfg(feature = "persistence")]
#[test]
fn durable_writer_excludes_competitors_and_fails_closed() {
    let mut f = Fixture::new("store");
    f.server.take();
    let dir = f.dir.join("store");
    let path = f.dir.join("a.sock");
    f.server =
        Some(agents::bind_persistent(ServerConfig::new(&path), 10, 10, &dir, resolve).unwrap());
    assert!(
        agents::bind_persistent(
            ServerConfig::new(f.dir.join("b.sock")),
            10,
            10,
            &dir,
            resolve
        )
        .is_err()
    );
    let question = json!({"id":"q","to":"b","text":"ready?"});
    f.call("a", "agent.question", question);
    let bytes = std::fs::read(dir.join("state.json")).unwrap();
    std::fs::rename(dir.join("updates.wal"), dir.join("saved.wal")).unwrap();
    std::fs::create_dir(dir.join("updates.wal")).unwrap();
    assert_eq!(
        f.fail("b", "agent.ack", json!({"id":"q"})),
        ErrorCode::Internal
    );
    assert_eq!(
        f.fail("a", "agent.get", json!({"id":"q"})),
        ErrorCode::Internal
    );
    assert_eq!(std::fs::read(dir.join("state.json")).unwrap(), bytes);
}

#[test]
fn wait_preserves_sequence_across_alternatives_and_snapshot_subscription() {
    let f = Fixture::new("order");
    let snapshot = f.call("b", "agent.snapshot", json!({}));
    let cursor = snapshot["cursor"].as_u64().unwrap();
    let epoch = snapshot["epoch"].as_str().unwrap();
    f.call(
        "a",
        "agent.progress",
        json!({"id":"first","text":"running","to":"b"}),
    );
    f.call(
        "a",
        "agent.done",
        json!({"id":"second","text":"finished","to":"b"}),
    );
    let req = f
        .request(
            "b",
            "wait",
            json!({"any":[{"event":"agent.done"},{"event":"agent.progress"}],"epoch":epoch}),
        )
        .with_timeout_ms(1000);
    let first = f.send(req.clone().with_cursor(cursor)).data.unwrap();
    assert_eq!(first["index"], 1);
    let second = f
        .send(req.with_cursor(first["cursor"].as_u64().unwrap()))
        .data
        .unwrap();
    assert_eq!(second["index"], 0);
    f.task(0, "active");
    let mut session = f.client.connect_session().unwrap();
    let sub = session
        .subscribe_from(
            &["agent.work.b.*", "coordination.work.*"],
            cursor,
            Some(epoch),
            Some("b"),
        )
        .unwrap();
    assert_eq!(sub.replayed, 3);
    f.task(1, "done");
    for i in 1..=4 {
        let frame = session.read_event().unwrap().unwrap();
        assert_eq!(frame.seq, Some(i));
        if i >= 3 {
            assert_eq!(frame.event, "coordination.work.task.changed");
        }
    }
}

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
fn capsules_exclude_credentials_and_context_respects_budget() {
    let f = Fixture::new("capsule");
    f.task(0, "active");
    let params = json!({"task":"t","revision":1,"notes":{"objective":"go","blockers":["compile"],"history":["x".repeat(8192)]},"_meta":{"correlation":"build","tokens":100}});
    f.call("a", "context.set", params);
    let result = f.call(
        "a",
        "context.read",
        json!({"task":"t","priority":["blockers"],"max_tokens":20,"bytes_per_token":2}),
    );
    assert!(result["context"].to_string().len() <= 40);
    assert_eq!(result["context"]["blockers"], json!(["compile"]));
    assert_eq!(
        f.fail("b", "capsule.export", json!({"task":"t"})),
        ErrorCode::Denied
    );
    let mut capsule = f.call("a", "capsule.export", json!({"task":"t"}));
    assert!(capsule.get("token").is_none());
    capsule["task"]["id"] = json!("copy");
    capsule["token"] = json!("secret");
    assert_eq!(
        f.fail("b", "capsule.import", json!({"capsule":capsule})),
        ErrorCode::InvalidRequest
    );
    capsule.as_object_mut().unwrap().remove("token");
    f.call("b", "capsule.import", json!({"capsule":capsule}));
    assert_eq!(f.call("b", "task.get", json!({"id":"copy"}))["owner"], "b");
    let trace = f.call("a", "trace", json!({"correlation":"build"}));
    assert_eq!(trace["rows"][0]["tokens"], 100);
    assert!(!trace.to_string().contains("compile"));
    assert_eq!(
        f.call("b", "trace", json!({"correlation":"build"}))["rows"],
        json!([])
    );
}

#[test]
fn revoke_closes_subscriber_and_hello_negotiates() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let mut f = Fixture::new("revoke");
    f.server.take();
    let enabled = Arc::new(AtomicBool::new(true));
    let flag = enabled.clone();
    let server = agents::bind(
        ServerConfig::new(f.dir.join("a.sock")),
        10,
        10,
        move |token, p| {
            if token == Some("b") && !flag.load(Ordering::Acquire) {
                None
            } else {
                resolve(token, p)
            }
        },
    )
    .unwrap();
    let mut s = f.client.connect_session().unwrap();
    s.subscribe_from(&["agent.work.b.*"], 0, None, Some("b"))
        .unwrap();
    enabled.store(false, Ordering::Release);
    assert_eq!(server.revoke_unauthorized(), 1);
    assert!(
        s.read_event_timeout(Duration::from_secs(1))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.call(
            "a",
            "hello",
            json!({"versions":["tieline/1"],"require":["queue"]})
        )["protocol"],
        "tieline/1"
    );
    assert_eq!(
        f.fail("a", "hello", json!({"versions":["tieline/2"]})),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        f.fail(
            "a",
            "hello",
            json!({"versions":["tieline/1"],"require":["unknown"]})
        ),
        ErrorCode::InvalidRequest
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

#[path = "coordination/wake.rs"]
mod wake;

#[path = "coordination/access.rs"]
mod access;
