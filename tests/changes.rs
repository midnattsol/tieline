//! Change detection at the publisher, before fan-out and replay.
use serde_json::json;
use tieline::{Event, EventBus};

fn pane(id: u64, status: &str) -> Event {
    Event::new(
        format!("pane.{status}"),
        json!({"pane_id":id,"status":status,"title":"shell"}),
    )
}

#[test]
fn suppression_is_lazy_scoped_and_bounded() {
    let bus = EventBus::new();
    let states = bus.changes(2);
    let clone = states.clone();
    let update = |id, v| states.publish_if_changed(id, v, || pane(id, v));
    assert_eq!(update(1, "working"), Some(0));
    assert_eq!(update(2, "working"), Some(0));
    assert_eq!(
        clone.publish_if_changed(1, "working", || panic!("duplicate built")),
        None
    );
    assert_eq!(update(1, "done"), Some(0));
    assert_eq!(update(3, "failed"), Some(0));
    assert!(!clone.forget(&1));
    assert!(clone.forget(&2));
    assert!(!states.forget(&2));
    assert_eq!(update(2, "working"), Some(0));
    assert_eq!(update(3, "failed"), None);
    assert_eq!(update(1, "done"), Some(0));
    assert!(states.forget(&2));
    assert_eq!(
        bus.changes(1)
            .publish_if_changed(1, "done", || pane(1, "done")),
        Some(0)
    );
    let always = bus.changes(0);
    for _ in 0..2 {
        assert_eq!(
            always.publish_if_changed(1, true, || pane(1, "working")),
            Some(0)
        );
        assert!(!always.forget(&1));
    }
}

#[test]
fn concurrent_observers_build_once_per_transition() {
    use std::sync::{
        Barrier,
        atomic::{AtomicUsize, Ordering},
    };
    let states = EventBus::new().changes(1);
    let builds = AtomicUsize::new(0);
    let barrier = Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let publisher = states.clone();
            let (gate, total) = (&barrier, &builds);
            scope.spawn(move || {
                for i in 0..100 {
                    gate.wait();
                    publisher.publish_if_changed(7, i % 2, || {
                        total.fetch_add(1, Ordering::Relaxed);
                        Event::new("state", json!(i % 2))
                    });
                }
            });
        }
    });
    assert_eq!(builds.into_inner(), 100);
}

#[cfg(unix)]
mod sockets {
    use super::*;
    use std::time::{Duration, Instant};
    use tieline::{Client, Response, Server, ServerConfig, Session};

    fn fixture(name: &str, bus: &EventBus) -> (Server, Client, std::path::PathBuf) {
        let dir =
            std::env::temp_dir().join(format!("tieline-changes-{name}-{}", std::process::id()));
        let path = dir.join("events.sock");
        let server = Server::bind(ServerConfig::new(&path).with_event_bus(bus.clone()), |_| {
            Response::ok(json!({}))
        })
        .unwrap();
        (
            server,
            Client::new(path).with_timeout(Duration::from_secs(3)),
            dir,
        )
    }

    fn expect(session: &mut Session, seq: u64, status: &str) {
        let event = session.read_event().unwrap().unwrap();
        assert_eq!(event.seq, Some(seq));
        assert_eq!(event.event, format!("pane.{status}"));
        assert_eq!(event.data["status"], status);
    }

    #[test]
    fn replay_and_live_keep_transitions_and_respect_filters() {
        let bus = EventBus::with_history(4).with_event_filter(|_, _, e| e.data["pane_id"] == 1);
        let states = bus.changes(4);
        let publish = |id, status| states.publish_if_changed(id, status, || pane(id, status));
        for status in ["working", "working", "done", "working", "working"] {
            publish(1, status);
        }
        publish(2, "private");
        let (server, client, dir) = fixture("live", &bus);
        let mut session = client.connect_session().unwrap();
        let ack = session.subscribe_from(&["pane.*"], 0, None, None).unwrap();
        assert_eq!((ack.replayed, ack.head), (3, 4));
        expect(&mut session, 1, "working");
        expect(&mut session, 2, "done");
        expect(&mut session, 3, "working");
        assert_eq!(publish(1, "working"), None);
        assert!(states.forget(&1));
        assert_eq!(publish(1, "working"), Some(1));
        expect(&mut session, 5, "working");
        drop((session, server));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    #[ignore = "manual comparison with an application-owned HashMap over a Unix socket"]
    fn measure_pane_transitions() {
        use std::collections::HashMap;
        let mut samples = [Vec::new(), Vec::new()];
        for round in 0..10 {
            for step in 0..2 {
                let mode = (round + step) % 2;
                let bus = EventBus::with_history(256);
                let (server, client, dir) = fixture(&format!("bench-{round}-{mode}"), &bus);
                let mut session = client.connect_session().unwrap();
                session.subscribe(&["pane.*"]).unwrap();
                let reader = std::thread::spawn(move || {
                    for seq in 1..=10_000 {
                        expect(
                            &mut session,
                            seq,
                            if seq % 2 == 1 { "working" } else { "done" },
                        );
                    }
                });
                let states = bus.changes(256);
                let mut last = HashMap::new();
                let start = Instant::now();
                let mut sent = 0;
                for i in 0..100_000 {
                    let id = std::hint::black_box(1u64);
                    let status = if i / 10 % 2 == 0 { "working" } else { "done" };
                    if mode == 0 {
                        if last.get(&id) == Some(&status) {
                            continue;
                        }
                        last.insert(id, status);
                        sent += bus.publish_event(pane(id, status));
                    } else {
                        sent += states
                            .publish_if_changed(id, status, || pane(id, status))
                            .unwrap_or(0);
                    }
                }
                reader.join().unwrap();
                let elapsed = start.elapsed().as_secs_f64() * 1000.;
                assert_eq!(sent, 10_000);
                if round > 0 {
                    samples[mode].push(elapsed);
                }
                drop(server);
                let _ = std::fs::remove_dir_all(dir);
            }
        }
        for (label, mut times) in ["local HashMap", "publish_if_changed"]
            .into_iter()
            .zip(samples)
        {
            times.sort_by(f64::total_cmp);
            println!(
                "{label}: median {:.2} ms, range {:.2}..{:.2} ms",
                times[4], times[0], times[8]
            );
        }
    }
}
