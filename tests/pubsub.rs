//! Integration tests for `tieline` pub-sub (`EventBus`, `subscribe`, `unsubscribe`, `Hub::subscribe`).

#![cfg(unix)]

use std::time::Duration;

use serde_json::json;
use tieline::{EventBus, Hub, Manifest, OpEffect, OpSpec, Response, Server, ServerConfig};

fn spawn_pubsub_server(
    dir: &std::path::Path,
    name: &str,
    io_timeout: Duration,
    bus: EventBus,
) -> (Server, std::path::PathBuf) {
    let sock = dir.join(format!("{name}-{}.sock", std::process::id()));
    let manifest = Manifest::new(
        name,
        "0.2.0",
        vec![OpSpec {
            op: "ping".to_owned(),
            usage: "ping".to_owned(),
            summary: "Ping".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: true,
            params_schema: None,
        }],
    );
    let mut cfg = ServerConfig::new(&sock).with_event_bus(bus);
    cfg.io_timeout = io_timeout;
    let server = Server::bind(cfg, move |req| match req.op.as_str() {
        "describe" => Response::ok(json!({ "manifest": manifest })),
        "ping" => Response::ok(json!({ "pong": true })),
        _ => Response::err(tieline::ErrorCode::NotFound, "unknown"),
    })
    .expect("bind pubsub server");
    (server, sock)
}

#[test]
fn pubsub_filters_topics_deduplicates_session_and_isolates_unsubscribe() {
    let dir = std::env::temp_dir().join(format!("tieline-pubsub-1-{}", std::process::id()));
    let bus = EventBus::new();
    let (server, _sock) = spawn_pubsub_server(&dir, "cynamon", Duration::from_secs(2), bus.clone());

    let hub = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub.refresh_in(&dir), 1);

    let (mut s_rev, sub_rev) = hub.subscribe("cynamon", &["review.*"]).expect("sub review");
    // Overlapping wildcard on the same session must still receive each event only once.
    let _sub_all_same = s_rev.subscribe(&["*"]).expect("sub star on same session");
    let (mut s_prop, sub_prop) = hub
        .subscribe("cynamon", &["proposal.created"])
        .expect("sub proposal");
    assert_eq!(bus.subscriber_count(), 3);

    // Client 1 cannot unsubscribe client 2's subscription ID.
    assert_eq!(s_rev.unsubscribe(Some(sub_prop)).expect("unsub foreign"), 0);
    assert_eq!(bus.subscriber_count(), 3);

    assert_eq!(bus.publish("review.completed", json!({ "id": "r1" })), 1);
    let ev1 = s_rev
        .read_event_timeout(Duration::from_secs(1))
        .expect("read ev1")
        .expect("ev1 present");
    assert_eq!(ev1.event, "review.completed");
    assert_eq!(ev1.data["id"], "r1");
    assert_eq!(ev1.seq, Some(1));

    assert_eq!(bus.publish("proposal.created", json!({ "id": "p1" })), 2);
    let ev_prop = s_prop
        .read_event_timeout(Duration::from_secs(1))
        .expect("read proposal")
        .expect("ev_prop present");
    assert_eq!(ev_prop.event, "proposal.created");
    assert_eq!(ev_prop.seq, Some(2));

    let ev_rev_also = s_rev
        .read_event_timeout(Duration::from_secs(1))
        .expect("read proposal on star sub")
        .expect("ev present");
    assert_eq!(ev_rev_also.event, "proposal.created");

    assert_eq!(s_rev.unsubscribe(Some(sub_rev)).expect("unsub rev"), 1);
    assert_eq!(s_rev.unsubscribe(None).expect("unsub rest"), 1);
    drop(s_prop);
    // Publishing prunes the disconnected session cleanly.
    let _ = bus.publish("proposal.created", json!({ "id": "p2" }));
    assert_eq!(bus.subscriber_count(), 0);

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn subscribed_session_survives_server_io_timeout() {
    let dir = std::env::temp_dir().join(format!("tieline-pubsub-2-{}", std::process::id()));
    let bus = EventBus::new();
    let (server, _sock) =
        spawn_pubsub_server(&dir, "cynamon", Duration::from_millis(80), bus.clone());

    let hub = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub.refresh_in(&dir), 1);

    let (mut session, _sub) = hub.subscribe("cynamon", &["review.*"]).expect("subscribe");
    // Sleep longer than server `io_timeout` (80ms) to verify the subscription keeps the stream alive.
    std::thread::sleep(Duration::from_millis(200));

    assert_eq!(
        bus.publish("review.completed", json!({ "id": "r-late" })),
        1
    );
    let ev = session
        .read_event_timeout(Duration::from_secs(1))
        .expect("read after idle")
        .expect("event present");
    assert_eq!(ev.event, "review.completed");
    assert_eq!(ev.data["id"], "r-late");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn slow_subscriber_times_out_and_gets_pruned_without_blocking_healthy_peer() {
    let dir = std::env::temp_dir().join(format!("tieline-pubsub-3-{}", std::process::id()));
    let bus = EventBus::new().with_publish_timeout(Duration::from_millis(50));
    let (server, _sock) = spawn_pubsub_server(&dir, "cynamon", Duration::from_secs(5), bus.clone());

    let hub = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub.refresh_in(&dir), 1);

    let (_stalled, _sub_stalled) = hub.subscribe("cynamon", &["flood.*"]).expect("sub stalled");
    let (mut healthy, _sub_healthy) = hub
        .subscribe("cynamon", &["healthy.*"])
        .expect("sub healthy");
    assert_eq!(bus.subscriber_count(), 2);

    // Flood the stalled subscriber's socket buffer until the 50ms publish timeout triggers and prunes it.
    let big_payload = "x".repeat(64 * 1024);
    let mut pruned = false;
    for i in 0..128 {
        if bus.publish("flood.chunk", json!({ "i": i, "blob": big_payload })) == 0 {
            pruned = true;
            break;
        }
    }
    assert!(pruned, "stalled subscriber should time out and be pruned");
    assert_eq!(bus.subscriber_count(), 1);

    assert_eq!(bus.publish("healthy.ping", json!({ "ok": true })), 1);
    let ev = healthy
        .read_event_timeout(Duration::from_secs(1))
        .expect("read healthy event")
        .expect("healthy event present");
    assert_eq!(ev.event, "healthy.ping");
    assert_eq!(ev.data["ok"], true);

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn event_bus_subscribe_auth_enforces_token_and_allows_hub_socket_token() {
    let dir = std::env::temp_dir().join(format!("tieline-pubsub-4-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let bus = EventBus::new().with_subscribe_auth(|req, _peer| {
        if req.token.as_deref() == Some("sub-secret") {
            Ok(())
        } else {
            Err("missing subscribe token".to_owned())
        }
    });
    let (server, sock) = spawn_pubsub_server(&dir, "cynamon", Duration::from_secs(2), bus.clone());

    let hub_anon = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub_anon.refresh_in(&dir), 1);
    let Err(err) = hub_anon.subscribe("cynamon", &["review.*"]) else {
        panic!("expected unauthenticated subscribe to be denied");
    };
    assert!(matches!(
        err,
        tieline::TransportError::Io(ref io_err) if io_err.kind() == std::io::ErrorKind::PermissionDenied
    ));

    let hub_authed = Hub::new().with_timeout(Duration::from_secs(2));
    assert!(hub_authed.register_socket_with_token("cynamon", sock, "sub-secret"));
    let (mut session, _sub) = hub_authed
        .subscribe("cynamon", &["review.*"])
        .expect("authed subscribe");
    assert_eq!(
        bus.publish("review.completed", json!({ "id": "r-auth" })),
        1
    );

    let ev = session
        .read_event_timeout(Duration::from_secs(1))
        .expect("read authed event")
        .expect("event present");
    assert_eq!(ev.event, "review.completed");
    assert_eq!(ev.data["id"], "r-auth");

    drop(server);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn replay_filters_preserves_resource_cursor_and_detects_gaps() {
    let dir = std::env::temp_dir().join(format!("tieline-replay-{}", std::process::id()));
    let bus = EventBus::with_history(3);
    let (server, sock) = spawn_pubsub_server(&dir, "replay", Duration::from_secs(2), bus.clone());
    let client = tieline::Client::new(sock);
    let connect = || client.connect_session().unwrap();
    bus.publish("other", json!(0));
    bus.publish_event(
        tieline::Event::new("task.a", json!(1))
            .with_cursor(888)
            .with_seq(42),
    );
    bus.publish("other", json!(2));
    let mut session = connect();
    let sub = session
        .subscribe_from(&["task.*", "task.a"], 0, None, None)
        .unwrap();
    assert_eq!((sub.head, sub.replayed), (3, 1));
    bus.publish("task.b", json!(3));
    let a = session.read_event().unwrap().unwrap();
    assert_eq!((a.seq, a.cursor), (Some(2), Some(888)));
    assert_eq!(session.read_event().unwrap().unwrap().seq, Some(4));
    drop(session);
    bus.publish("task.c", json!(4));
    for (cursor, epoch) in [(1, &*sub.epoch), (6, &*sub.epoch), (4, "wrong")] {
        assert!(
            connect()
                .subscribe_from(&["*"], cursor, Some(epoch), None)
                .is_err()
        );
    }
    let mut fresh = connect();
    let resumed = fresh
        .subscribe_from(&["task.*"], 4, Some(&sub.epoch), None)
        .unwrap();
    assert_eq!(resumed.replayed, 1);
    assert_eq!(fresh.read_event().unwrap().unwrap().seq, Some(5));
    drop(fresh);
    drop(server);
    let next = EventBus::with_history(3);
    let (server, _) = spawn_pubsub_server(&dir, "replay", Duration::from_secs(2), next.clone());
    next.publish("task.new", json!(6));
    assert!(
        connect()
            .subscribe_from(&["*"], 0, Some(&sub.epoch), None)
            .is_err()
    );
    assert_eq!(next.subscriber_count(), 0);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn replay_to_live_is_ordered_during_concurrent_publishes() {
    let dir = std::env::temp_dir().join(format!("tieline-race-{}", std::process::id()));
    let bus = EventBus::with_history(400);
    let (server, _) = spawn_pubsub_server(&dir, "race", Duration::from_secs(2), bus.clone());
    let hub = Hub::new();
    hub.refresh_in(&dir);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..100 {
                    bus.publish("x", json!(1));
                }
            });
        }
        let (mut session, _) = hub.subscribe_from("race", &["*"], 0, None).unwrap();
        for seq in 1..=400 {
            assert_eq!(session.read_event().unwrap().unwrap().seq, Some(seq));
        }
    });
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn subscriptions_reject_unavailable_replay_and_dispatch_to_listener() {
    let dir = std::env::temp_dir().join(format!("tieline-listen-{}", std::process::id()));
    let bus = EventBus::new();
    let (server, sock) = spawn_pubsub_server(&dir, "live", Duration::from_secs(2), bus.clone());
    let mut session = tieline::Client::new(sock).connect_session().unwrap();
    assert!(session.subscribe_from(&["*"], 0, None, None).is_err());
    assert_eq!(bus.subscriber_count(), 0);
    session.subscribe(&["*"]).unwrap();
    assert_eq!(bus.publish("wake", json!(1)), 1);
    let mut seen = false;
    let result = session.listen(|ev| {
        seen = ev.event == "wake";
        Err(std::io::Error::other("stop"))
    });
    assert!(result.is_err() && seen);
    drop(session);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn bounded_delivery_disconnects_stalled_reader_without_losing_healthy_subscription() {
    let dir = std::env::temp_dir().join(format!("tieline-bounded-{}", std::process::id()));
    let bus = EventBus::with_history(20).with_delivery_queue(2);
    let (server, sock) = spawn_pubsub_server(&dir, "bounded", Duration::from_secs(2), bus.clone());
    let client = tieline::Client::new(sock);
    let mut stalled = client.connect_session().unwrap();
    let mut active = client.connect_session().unwrap();
    stalled.subscribe(&["blocked"]).unwrap();
    active.subscribe(&["healthy"]).unwrap();
    for _ in 0..50 {
        bus.publish("blocked", json!("x".repeat(120000)));
        if bus.subscriber_count() == 1 {
            break;
        }
    }
    assert_eq!(bus.subscriber_count(), 1);
    assert_eq!(bus.publish("healthy", json!("ready")), 1);
    assert_eq!(
        active
            .read_event_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap()
            .data,
        "ready"
    );
    drop((stalled, active, server));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn filters_apply_to_replay_live_and_overlapping_subscriptions() {
    for capacity in [0, 4] {
        let dir =
            std::env::temp_dir().join(format!("tieline-filter-{capacity}-{}", std::process::id()));
        let bus = EventBus::with_history(10)
            .with_delivery_queue(capacity)
            .with_event_filter(|_, req, event| req.token.as_deref() == event.data.as_str());
        let (server, sock) =
            spawn_pubsub_server(&dir, "filtered", Duration::from_secs(2), bus.clone());
        let mut s = tieline::Client::new(sock).connect_session().unwrap();
        bus.publish("edit", json!("private"));
        bus.publish("edit", json!("a"));
        let sub = s.subscribe_from(&["*"], 0, None, Some("a")).unwrap();
        assert_eq!(sub.replayed, 1);
        assert_eq!(
            s.read_event_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap()
                .seq,
            Some(2)
        );
        s.subscribe_with_token(&["edit"], Some("b")).unwrap();
        assert_eq!(bus.publish("edit", json!("private")), 0);
        assert_eq!(bus.publish("edit", json!("b")), 1);
        assert_eq!(
            s.read_event_timeout(Duration::from_secs(1))
                .unwrap()
                .unwrap()
                .seq,
            Some(4)
        );
        drop((s, server));
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[test]
fn latest_coalesces_only_pending_state_and_preserves_history() {
    use std::sync::{Arc, Mutex, mpsc};
    let (started, ready) = mpsc::channel();
    let (resume, gate) = mpsc::channel();
    let gate = Arc::new(Mutex::new(gate));
    let dir = std::env::temp_dir().join(format!("tieline-burst-{}", std::process::id()));
    let bus = EventBus::with_history(4)
        .with_delivery_queue(3)
        .with_event_filter(move |_, _, e| {
            if e.event == "hold" && std::thread::current().name() == Some("tieline-delivery") {
                started.send(()).unwrap();
                gate.lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(10))
                    .unwrap();
            }
            true
        });
    let (server, sock) = spawn_pubsub_server(&dir, "burst", Duration::from_secs(2), bus.clone());
    let client = tieline::Client::new(sock);
    let mut s = client.connect_session().unwrap();
    s.subscribe(&["*"]).unwrap();
    bus.publish("hold", json!(0));
    ready.recv_timeout(Duration::from_secs(2)).unwrap();
    bus.publish_latest("state", 1, json!(0));
    bus.publish("question", json!(1));
    bus.publish_latest("state", 2, json!(2));
    for n in 1..=10000 {
        assert_eq!(bus.publish_latest("state", 1, json!(n)), 1);
    }
    resume.send(()).unwrap();
    for seq in [1, 3, 4, 10004] {
        assert_eq!(
            s.read_event_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap()
                .seq,
            Some(seq)
        );
    }
    let mut replay = client.connect_session().unwrap();
    assert_eq!(
        replay
            .subscribe_from(&["*"], 10000, None, None)
            .unwrap()
            .replayed,
        4
    );
    for seq in 10001..=10004 {
        assert_eq!(
            replay
                .read_event_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap()
                .seq,
            Some(seq)
        );
    }
    drop((s, replay, server));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn shared_frame_respects_each_writer_limit_and_preserves_history() {
    for capacity in [0, 4] {
        let dir = std::env::temp_dir().join(format!("tl-limit-{capacity}-{}", std::process::id()));
        let bus = EventBus::with_history(4).with_delivery_queue(capacity);
        let bind = |name: &str, limit| {
            let path = dir.join(name);
            let mut cfg = ServerConfig::new(&path).with_event_bus(bus.clone());
            cfg.max_line_bytes = limit;
            let server = Server::bind(cfg, |_| Response::ok(json!({}))).unwrap();
            (server, tieline::Client::new(path))
        };
        let (large_server, large) = bind("large.sock", 8192);
        let (small_server, small) = bind("small.sock", 1024);
        let mut a = large.connect_session().unwrap();
        let mut b = small.connect_session().unwrap();
        let mut c = large.connect_session().unwrap();
        for session in [&mut a, &mut b, &mut c] {
            session.subscribe(&["build"]).unwrap();
        }
        let payload = json!("雪\n".repeat(512));
        bus.publish("build", payload.clone());
        let timeout = Duration::from_secs(2);
        assert!(b.read_event_timeout(timeout).unwrap().is_none());
        let mut replay = large.connect_session().unwrap();
        assert_eq!(
            replay
                .subscribe_from(&["build"], 0, None, None)
                .unwrap()
                .replayed,
            1
        );
        for session in [&mut a, &mut c, &mut replay] {
            let event = session.read_event_timeout(timeout).unwrap().unwrap();
            assert_eq!(event.seq, Some(1));
            assert_eq!(event.data, payload);
        }
        drop((a, b, c, replay, large_server, small_server));
        std::fs::remove_dir(dir).unwrap();
    }
}
