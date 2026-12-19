use super::*;

#[test]
fn silent_wake_coalesces_private_mail_and_preserves_receipts() {
    let f = Fixture::new("wake");
    let snap = f.call("editor", "agent.snapshot", json!({}));
    let wake = |agent, cursor| {
        f.request(
            agent,
            "agent.wake",
            json!({"epoch":snap["epoch"],"from":["builder"]}),
        )
        .with_cursor(cursor)
        .with_timeout_ms(20)
    };
    let ping = json!({"id":"build1","to":"editor"});
    assert_eq!(
        f.fail(
            "builder",
            "agent.ping",
            json!({"id":"bad","to":"editor","text":"input"})
        ),
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        f.fail("stranger", "agent.ping", ping.clone()),
        ErrorCode::Denied
    );
    f.call("other", "agent.ping", json!({"id":"other","to":"editor"}));
    f.call(
        "builder",
        "agent.progress",
        json!({"id":"progress","to":"editor","text":"private"}),
    );
    assert_eq!(
        f.send(wake("editor", 0)).error.unwrap().code,
        ErrorCode::Timeout
    );
    for _ in 0..2 {
        assert_eq!(
            f.call("builder", "agent.ping", ping.clone())["status"],
            "accepted"
        );
    }
    f.call(
        "builder",
        "agent.done",
        json!({"id":"done","to":"editor","text":"secret"}),
    );
    let point = f.send(wake("editor", 0)).data.unwrap();
    assert_eq!(point, json!({"epoch":snap["epoch"],"cursor":4}));
    assert_eq!(
        f.send(wake("other", 0)).error.unwrap().code,
        ErrorCode::Timeout
    );
    assert_eq!(
        f.send(wake("editor", 4)).error.unwrap().code,
        ErrorCode::Timeout
    );
    assert_eq!(
        f.call("editor", "agent.pending", json!({}))["ids"],
        json!(["build1", "done", "other", "progress"])
    );
    f.call("editor", "agent.ack", json!({"id":"build1"}));
    assert_eq!(f.call("builder", "agent.ping", ping)["status"], "delivered");
    let req = f
        .request(
            "editor",
            "agent.wake",
            json!({"epoch":snap["epoch"],"kinds":["signal"]}),
        )
        .with_cursor(4)
        .with_timeout_ms(2000);
    std::thread::scope(|s| {
        let waiter = s.spawn(|| f.send(req));
        f.call(
            "builder",
            "agent.signal",
            json!({"id":"sig","event":"test.done","to":"editor","text":"ok"}),
        );
        assert_eq!(waiter.join().unwrap().data.unwrap()["cursor"], 6);
    });
}

#[test]
fn wake_never_silently_skips_a_gap() {
    let f = Fixture::new("wake-gap");
    let epoch = f.call("b", "agent.snapshot", json!({}))["epoch"].clone();
    for i in 0..33 {
        f.call("a", "agent.ping", json!({"id":i.to_string(),"to":"b"}));
    }
    for params in [
        json!({"epoch":epoch}),
        json!({"epoch":"wrong"}),
        json!({"epoch":epoch,"from":[]}),
        json!({"epoch":epoch,"kinds":["unknown"]}),
    ] {
        let req = f.request("b", "agent.wake", params).with_cursor(0);
        assert_eq!(f.send(req).error.unwrap().code, ErrorCode::InvalidRequest);
    }
    assert_eq!(
        f.call("b", "agent.snapshot", json!({}))["messages"]
            .as_array()
            .unwrap()
            .len(),
        33
    );
}

#[test]
fn revoked_tool_cannot_receive_a_late_wake() {
    for wake in [true, false] {
        check_retired(wake);
    }
}

fn check_retired(wake: bool) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    };
    let dir = std::env::temp_dir().join(format!("tl-retire-{}", std::process::id()));
    let path = dir.join("a.sock");
    let (checked, ready) = mpsc::channel();
    let active = Arc::new(AtomicBool::new(true));
    let auth = active.clone();
    let server = agents::bind_authorized(
        ServerConfig::new(&path),
        8,
        8,
        move |token: Option<&str>, peer| {
            if token == Some("tool") {
                if !auth.load(Ordering::Acquire) {
                    return None;
                }
                checked.send(()).unwrap();
            }
            resolve(token, peer)
        },
    )
    .unwrap();
    let f = Fixture {
        client: Client::new(path),
        server: Some(server),
        dir,
    };
    let snap = f.call("tool", "agent.snapshot", json!({}));
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    let req = if wake {
        Request::wake("work", snap["epoch"].as_str().unwrap(), 0)
    } else {
        Request::new(
            "wait",
            json!({"session_id":"work","any":[{"event":"agent.ping"}]}),
        )
        .with_cursor(0)
    }
    .with_token("tool")
    .with_timeout_ms(2000);
    std::thread::scope(|s| {
        let waiter = s.spawn(|| f.send(req));
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        active.store(false, Ordering::Release);
        assert!(
            f.send(Request::ping("work", "tool", "id").with_token("host"))
                .ok
        );
        assert_eq!(
            waiter.join().unwrap().error.unwrap().code,
            ErrorCode::Denied
        );
    });
}
