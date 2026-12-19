use super::*;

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
