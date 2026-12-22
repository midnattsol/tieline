//! Exercise the real named pipe transport on the Windows CI runner.
#![cfg(windows)]
use serde_json::json;
use std::io;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};
use tieline::{
    Client, ErrorCode, EventBus, Request, Response, Server, ServerConfig, TransportError,
    discover_services, tieline_pipe_path,
};

#[cfg(feature = "persistence")]
#[test]
fn rejected_pipe_and_frame_limit_preserve_durable_replay() {
    use std::fs;
    use tieline::{PeerCred, agents};

    fn identity(token: Option<&str>, _: PeerCred) -> Option<agents::Identity> {
        Some(agents::Identity {
            agent: token?.into(),
            session_id: "s".into(),
        })
    }

    let pid = std::process::id();
    let path = tieline_pipe_path("windows-durable", pid);
    let dir = std::env::temp_dir().join(format!("tieline-durable-{pid}"));
    let bind = |cfg, history| agents::bind_persistent(cfg, history, 16, &dir, identity);
    let config = ServerConfig::new(&path);
    let server = bind(config.clone(), 16).unwrap();
    let client = Client::new(&path);
    for id in ["one", "two", "three"] {
        let req =
            Request::new("agent.ping", json!({"session_id":"s","to":"b","id":id})).with_token("a");
        assert!(client.call(&req).unwrap().ok);
    }
    let point = client
        .call(&Request::new("agent.snapshot", json!({"session_id":"s"})).with_token("b"))
        .unwrap()
        .data
        .unwrap();
    assert_eq!(point["cursor"], 3);
    assert!(server.shutdown(Duration::from_secs(2)));
    let files = || ["state.json", "updates.wal"].map(|file| fs::read(dir.join(file)).unwrap());
    let before = files();
    let other = Server::bind(config.clone(), |_| Response::ok(json!(null))).unwrap();
    assert!(bind(config.clone(), 1).is_err());
    assert_eq!(files(), before);
    assert!(other.shutdown(Duration::from_secs(2)));
    let mut invalid = config.clone();
    invalid.max_line_bytes = 4095;
    assert!(bind(invalid, 1).is_err());
    assert_eq!(files(), before);
    let server = bind(config, 16).unwrap();
    let mut session = client.connect_session().unwrap();
    let ack = session
        .subscribe_from(&["agent.s.b.*"], 1, point["epoch"].as_str(), Some("b"))
        .unwrap();
    assert_eq!(ack.replayed, 2);
    for seq in [2, 3] {
        assert_eq!(session.read_event().unwrap().unwrap().seq, Some(seq));
    }
    drop(session);
    assert!(server.shutdown(Duration::from_secs(2)));
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn first_instance_is_exclusive_and_discoverable() {
    let pid = std::process::id();
    let path = tieline_pipe_path("windows-round-trip", pid);
    let bind = || {
        Server::bind_with_peer(ServerConfig::new(&path), |req, peer| {
            Response::ok(json!({"pid":peer.pid,"op":req.op}))
        })
    };
    let server = bind().unwrap();
    assert!(bind().is_err());
    assert!(
        discover_services()
            .iter()
            .any(|e| e.socket_path == path && e.tool == "windows-round-trip" && e.pid == Some(pid))
    );
    let mut session = Client::new(&path).connect_session().unwrap();
    for op in ["first", "second"] {
        let reply = session.call(&Request::new(op, json!({}))).unwrap();
        assert_eq!(reply.data.unwrap(), json!({"pid":pid,"op":op}));
    }
    assert!(server.shutdown(Duration::from_secs(2)));
    assert!(session.call(&Request::new("closed", json!({}))).is_err());
    drop(session);
    assert!(bind().unwrap().shutdown(Duration::from_secs(2)));
}

#[test]
fn idle_poll_then_replay_live_and_disconnect_with_a_retained_sender() {
    let path = tieline_pipe_path("windows-replay", std::process::id());
    let bus = EventBus::with_history(4).with_delivery_queue(4);
    bus.publish("item", json!(1));
    let (keep, held) = mpsc::channel();
    let cfg = ServerConfig::new(&path).with_event_bus(bus.clone());
    let server = Server::bind_streaming(cfg, move |_, _, events| {
        keep.send(events.clone()).unwrap();
        Response::ok(json!({}))
    })
    .unwrap();
    let mut session = Client::new(&path)
        .with_timeout(Duration::from_secs(2))
        .connect_session()
        .unwrap();
    session.call(&Request::new("keep", json!({}))).unwrap();
    let held = held.recv_timeout(Duration::from_secs(1)).unwrap();
    let ack = session.subscribe_from(&["item"], 0, None, None).unwrap();
    assert_eq!(ack.replayed, 1);
    assert_eq!(session.read_event().unwrap().unwrap().seq, Some(1));
    let idle = session.read_event_timeout(Duration::from_millis(40));
    assert!(matches!(idle, Err(TransportError::Io(e)) if e.kind()==io::ErrorKind::TimedOut));
    assert_eq!(bus.publish("item", json!(2)), 1);
    assert_eq!(session.read_event().unwrap().unwrap().seq, Some(2));
    assert!(server.shutdown(Duration::from_secs(2)));
    assert!(held.is_closed());
    match session.read_frame() {
        Ok(None) => {}
        Err(TransportError::Io(e)) => assert_ne!(e.kind(), io::ErrorKind::TimedOut),
        other => panic!("expected disconnected pipe, got {other:?}"),
    }
}

#[test]
fn timed_out_read_invalidates_session_and_shutdown_interrupts_idle_clients() {
    let path = tieline_pipe_path("windows-timeout", std::process::id());
    let server = Server::bind_streaming(ServerConfig::new(&path), |_, _, events| {
        let start = Instant::now();
        while !events.is_cancelled() && start.elapsed() < Duration::from_secs(4) {
            thread::sleep(Duration::from_millis(5));
        }
        Response::ok(json!({}))
    })
    .unwrap();
    let client = Client::new(&path);
    let mut stalled = client.connect_session().unwrap();
    let _idle = client.connect_session().unwrap();
    let start = Instant::now();
    let result = stalled.call_with_events(
        &Request::new("wait", json!({})),
        Duration::from_millis(120),
        |_| {},
    );
    assert!(matches!(result,Err(TransportError::Io(e)) if e.kind()==io::ErrorKind::TimedOut));
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(stalled.call(&Request::new("retry", json!({}))).is_err());
    assert!(server.shutdown(Duration::from_secs(2)));
}

#[test]
fn cancel_is_available_when_the_only_ordinary_worker_is_busy() {
    let path = tieline_pipe_path("windows-cancel", std::process::id());
    let (begin, started) = mpsc::channel();
    let mut cfg = ServerConfig::new(&path);
    cfg.max_concurrent_clients = 1;
    let server = Server::bind_streaming(cfg, move |_, _, events| {
        begin.send(()).unwrap();
        let start = Instant::now();
        while !events.is_cancelled() && start.elapsed() < Duration::from_secs(4) {
            thread::sleep(Duration::from_millis(5));
        }
        Response::err(ErrorCode::Cancelled, "done")
    })
    .unwrap();
    let caller = Client::new(&path);
    let worker = thread::spawn(move || caller.call(&Request::new("wait", json!({})).with_id(15)));
    started.recv_timeout(Duration::from_secs(2)).unwrap();
    let reply = Client::new(&path).cancel(15).unwrap();
    assert_eq!(reply.data.unwrap()["cancelled"], true);
    assert_eq!(
        worker.join().unwrap().unwrap().error.unwrap().code,
        ErrorCode::Cancelled
    );
    assert!(server.shutdown(Duration::from_secs(2)));
}
