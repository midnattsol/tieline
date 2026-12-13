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
