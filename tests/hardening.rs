//! Transport, `Session::call_with_events`, and `Hub` retry hardening tests for `tieline` 0.1.0.

#![cfg(unix)]

use std::collections::HashMap;
use std::io::{self, BufReader};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::json;
use tieline::{
    Client, ErrorCode, Event, Hub, Manifest, OpEffect, OpSpec, Request, Response, Server,
    ServerConfig, TransportError, prune_stale_sockets_in, read_bounded_line, write_frame,
};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(1);

struct TestDir {
    path: PathBuf,
}

impl TestDir {
    fn new(prefix: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn make_op(op: &str, effect: OpEffect, idempotent: bool) -> OpSpec {
    OpSpec {
        op: op.to_owned(),
        usage: op.to_owned(),
        summary: format!("{op} op"),
        requires_write: !matches!(effect, OpEffect::ReadOnly),
        effect,
        idempotent,
        params_schema: None,
    }
}

fn spawn_drop_once_server(
    sock: &Path,
    manifest: Manifest,
    counts: Arc<Mutex<HashMap<String, usize>>>,
    drop_ops: &'static [&'static str],
) -> (Arc<AtomicBool>, thread::JoinHandle<()>) {
    let listener = UnixListener::bind(sock).expect("bind raw listener");
    listener.set_nonblocking(true).expect("set nonblocking");
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let dropped_once = Arc::new(Mutex::new(HashMap::<String, bool>::new()));

    let handle = thread::spawn(move || {
        while !stop_bg.load(Ordering::Acquire) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let counts = Arc::clone(&counts);
                    let dropped_once = Arc::clone(&dropped_once);
                    let manifest = manifest.clone();
                    let stop_conn = Arc::clone(&stop_bg);
                    thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
                        let mut reader = BufReader::new(stream.try_clone().expect("clone stream"));
                        while !stop_conn.load(Ordering::Acquire) {
                            let line = match read_bounded_line(&mut reader, 64 * 1024) {
                                Ok(Some(l)) => l,
                                _ => break,
                            };
                            let req: Request = serde_json::from_str(&line).expect("parse req");
                            if req.op == "describe" {
                                let _ = write_frame(
                                    &mut stream,
                                    &Response::ok(json!({ "manifest": manifest })).with_id(req.id),
                                );
                                continue;
                            }
                            if req.op == "ping" {
                                let _ = write_frame(
                                    &mut stream,
                                    &Response::ok(json!({ "pong": true })).with_id(req.id),
                                );
                                continue;
                            }
                            {
                                let mut c = counts.lock().unwrap();
                                *c.entry(req.op.clone()).or_insert(0) += 1;
                            }
                            if drop_ops.contains(&req.op.as_str()) {
                                let mut d = dropped_once.lock().unwrap();
                                let already = d.get(&req.op).copied().unwrap_or(false);
                                if !already {
                                    d.insert(req.op.clone(), true);
                                    break;
                                }
                            }
                            let _ = write_frame(
                                &mut stream,
                                &Response::ok(json!({ "op": req.op })).with_id(req.id),
                            );
                        }
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });

    (stop, handle)
}

#[test]
fn hub_no_blind_retry_on_write_or_destructive_after_send_but_retries_read_and_idempotent() {
    let dir = TestDir::new("tieline-retry");
    let sock = dir.path().join(format!("svc-{}.sock", std::process::id()));
    let manifest = Manifest::new(
        "svc",
        "0.1.0",
        vec![
            make_op("ro_op", OpEffect::ReadOnly, false),
            make_op("rw_op", OpEffect::Write, false),
            make_op("destr_op", OpEffect::Destructive, false),
            make_op("idem_rw_op", OpEffect::Write, true),
        ],
    );
    let counts = Arc::new(Mutex::new(HashMap::new()));
    let (stop, handle) = spawn_drop_once_server(
        &sock,
        manifest,
        Arc::clone(&counts),
        &["ro_op", "rw_op", "destr_op", "idem_rw_op"],
    );

    let hub = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub.refresh_in(dir.path()), 1);

    // Non-idempotent Write: prime cached session, drop after send -> MUST NOT retry.
    assert!(hub.call("svc", &Request::new("ping", json!({}))).ok);
    let rw_resp = hub.call("svc", &Request::new("rw_op", json!({})));
    assert!(!rw_resp.ok);
    assert_eq!(counts.lock().unwrap().get("rw_op").copied(), Some(1));

    // Non-idempotent Destructive: prime cached session, drop after send -> MUST NOT retry.
    assert!(hub.call("svc", &Request::new("ping", json!({}))).ok);
    let destr_resp = hub.call("svc", &Request::new("destr_op", json!({})));
    assert!(!destr_resp.ok);
    assert_eq!(counts.lock().unwrap().get("destr_op").copied(), Some(1));

    // ReadOnly: prime cached session, drop after send -> reconnects, retries, and succeeds.
    assert!(hub.call("svc", &Request::new("ping", json!({}))).ok);
    let ro_resp = hub.call("svc", &Request::new("ro_op", json!({})));
    assert!(ro_resp.ok);
    assert_eq!(counts.lock().unwrap().get("ro_op").copied(), Some(2));

    // Write + idempotent: true -> reconnects, retries, and succeeds.
    assert!(hub.call("svc", &Request::new("ping", json!({}))).ok);
    let idem_resp = hub.call("svc", &Request::new("idem_rw_op", json!({})));
    assert!(idem_resp.ok);
    assert_eq!(counts.lock().unwrap().get("idem_rw_op").copied(), Some(2));

    stop.store(true, Ordering::Release);
    let _ = handle.join();
}

#[test]
fn hub_before_send_failure_reconnects_and_executes_write_once() {
    let dir = TestDir::new("tieline-beforesend");
    let sock = dir.path().join(format!("svc-{}.sock", std::process::id()));
    let manifest = Manifest::new(
        "svc",
        "0.1.0",
        vec![make_op("rw_op", OpEffect::Write, false)],
    );
    let listener = UnixListener::bind(&sock).expect("bind");
    let rw_count = Arc::new(AtomicUsize::new(0));
    let rw_count_bg = Arc::clone(&rw_count);
    let closed_ping_conn = Arc::new(AtomicBool::new(false));
    let closed_ping_bg = Arc::clone(&closed_ping_conn);

    let handle = thread::spawn(move || {
        // Conn 1: describe
        let (mut s1, _) = listener.accept().expect("accept describe");
        let mut r1 = BufReader::new(s1.try_clone().unwrap());
        let line = read_bounded_line(&mut r1, 64 * 1024).unwrap().unwrap();
        let req: Request = serde_json::from_str(&line).unwrap();
        write_frame(
            &mut s1,
            &Response::ok(json!({ "manifest": manifest })).with_id(req.id),
        )
        .unwrap();
        drop(r1);
        drop(s1);

        // Conn 2: ping, then immediately close so pooled session gets EPIPE before next send
        let (mut s2, _) = listener.accept().expect("accept ping");
        let mut r2 = BufReader::new(s2.try_clone().unwrap());
        let line = read_bounded_line(&mut r2, 64 * 1024).unwrap().unwrap();
        let req: Request = serde_json::from_str(&line).unwrap();
        write_frame(
            &mut s2,
            &Response::ok(json!({ "pong": true })).with_id(req.id),
        )
        .unwrap();
        drop(r2);
        drop(s2);
        closed_ping_bg.store(true, Ordering::Release);

        // Conn 3: fresh reconnect for rw_op
        let (mut s3, _) = listener.accept().expect("accept rw_op");
        let mut r3 = BufReader::new(s3.try_clone().unwrap());
        let line = read_bounded_line(&mut r3, 64 * 1024).unwrap().unwrap();
        let req: Request = serde_json::from_str(&line).unwrap();
        assert_eq!(req.op, "rw_op");
        rw_count_bg.fetch_add(1, Ordering::AcqRel);
        write_frame(
            &mut s3,
            &Response::ok(json!({ "executed": true })).with_id(req.id),
        )
        .unwrap();
    });

    let hub = Hub::new().with_timeout(Duration::from_secs(2));
    assert_eq!(hub.refresh_in(dir.path()), 1);
    assert!(hub.call("svc", &Request::new("ping", json!({}))).ok);
    while !closed_ping_conn.load(Ordering::Acquire) {
        thread::sleep(Duration::from_millis(5));
    }
    thread::sleep(Duration::from_millis(15));

    let resp = hub.call("svc", &Request::new("rw_op", json!({})));
    assert!(
        resp.ok,
        "BeforeSend failure must reconnect and execute once"
    );
    assert_eq!(rw_count.load(Ordering::Acquire), 1);

    let _ = handle.join();
}

#[test]
fn session_call_with_events_streams_enforces_deadline_and_validates_id() {
    let dir = TestDir::new("tieline-events");
    let sock = dir.path().join("events.sock");

    let server = Server::bind_streaming(ServerConfig::new(&sock), |req, _peer, events| {
        if req.op == "stream" {
            let _ = events.send(&Event::heartbeat("review.wait", 100));
            let _ = events.send(&Event::progress("reviewing", "halfway", 1, 2));
            Response::ok(json!({ "done": true }))
        } else if req.op == "slow" {
            for _ in 0..100 {
                if events.is_closed() {
                    break;
                }
                thread::sleep(Duration::from_millis(20));
            }
            Response::ok(json!({ "late": true }))
        } else {
            Response::err(ErrorCode::NotFound, "unknown")
        }
    })
    .expect("bind streaming");

    let mut session = Client::new(&sock).connect_session().expect("connect");
    let mut seen = Vec::new();
    let resp = session
        .call_with_events(
            &Request::new("stream", json!({})).with_id(11),
            Duration::from_secs(2),
            |ev| seen.push(ev),
        )
        .expect("stream call");
    assert!(resp.ok);
    assert_eq!(resp.id, Some(11));
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].event, "heartbeat");
    assert_eq!(seen[0].data["elapsed_ms"], 100);
    assert_eq!(seen[1].event, "progress");
    assert_eq!(seen[1].data["current"], 1);
    assert_eq!(seen[1].data["total"], 2);

    // Small max_total_timeout aborts before slow handler finishes without EINVAL/panic.
    let start = Instant::now();
    let err = session
        .call_with_events(
            &Request::new("slow", json!({})).with_id(12),
            Duration::from_millis(80),
            |_| {},
        )
        .expect_err("slow op must hit total deadline");
    assert!(start.elapsed() < Duration::from_millis(800));
    assert!(matches!(
        err,
        TransportError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut
    ));

    // Tiny 1ms and Duration::ZERO deadlines never panic or fail with EINVAL.
    let mut zero_session = Client::new(&sock).connect_session().expect("connect");
    let zero_err = zero_session
        .call_with_events(&Request::new("slow", json!({})), Duration::ZERO, |_| {})
        .expect_err("zero deadline times out");
    assert!(matches!(
        zero_err,
        TransportError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut
    ));
    let tiny_err = zero_session
        .call_with_events(
            &Request::new("slow", json!({})),
            Duration::from_millis(1),
            |_| {},
        )
        .expect_err("1ms deadline times out");
    assert!(matches!(
        tiny_err,
        TransportError::Io(ref e) if e.kind() == io::ErrorKind::TimedOut
    ));
    drop(zero_session);
    drop(session);
    drop(server);

    // Mismatched response ID returns InvalidData when req.id.is_some().
    let mismatch_sock = dir.path().join("mismatch.sock");
    let listener = UnixListener::bind(&mismatch_sock).expect("bind mismatch");
    let h = thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut r = BufReader::new(s.try_clone().unwrap());
        let _ = read_bounded_line(&mut r, 64 * 1024);
        write_frame(&mut s, &Response::ok(json!({})).with_id(Some(999))).unwrap();
    });
    let mut s = Client::new(&mismatch_sock).connect_session().unwrap();
    let id_err = s
        .call_with_events(
            &Request::new("ping", json!({})).with_id(42),
            Duration::from_secs(2),
            |_| {},
        )
        .expect_err("mismatched response id must error");
    assert!(matches!(
        id_err,
        TransportError::Io(ref e) if e.kind() == io::ErrorKind::InvalidData
    ));
    let _ = h.join();
}

#[test]
fn handler_panic_returns_internal_error_and_releases_client_slot() {
    let dir = TestDir::new("tieline-panic");
    let sock = dir.path().join("panic.sock");
    let mut cfg = ServerConfig::new(&sock);
    cfg.max_concurrent_clients = 1;

    let server = Server::bind(cfg, |req| match req.op.as_str() {
        "boom" => panic!("intentional handler panic"),
        "ping" => Response::ok(json!({ "pong": true })),
        _ => Response::err(ErrorCode::NotFound, "unknown"),
    })
    .expect("bind");

    let mut session = Client::new(&sock).connect_session().expect("connect");
    let boom = session
        .call(&Request::new("boom", json!({})).with_id(5))
        .expect("panic must return structured error");
    assert!(!boom.ok);
    assert_eq!(boom.id, Some(5));
    assert_eq!(boom.error.unwrap().code, ErrorCode::Internal);

    // Same session still works after panic.
    let ok = session
        .call(&Request::new("ping", json!({})).with_id(6))
        .expect("follow-up ping");
    assert!(ok.ok);
    drop(session);

    // Client slot must be released so a new client can connect (max_concurrent_clients = 1).
    let mut connected = false;
    for _ in 0..40 {
        if let Ok(r) = Client::new(&sock).call(&Request::new("ping", json!({})))
            && r.ok
        {
            connected = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(connected, "client slot must not leak after handler panic");
    drop(server);
}

#[test]
fn event_sender_detects_peer_disconnect_without_heartbeats() {
    let dir = TestDir::new("tieline-poll-hup");
    let sock = dir.path().join("hup.sock");
    let detected = Arc::new(AtomicBool::new(false));
    let detected_bg = Arc::clone(&detected);

    let server = Server::bind_streaming(ServerConfig::new(&sock), move |req, _peer, events| {
        if req.op == "silent_wait" {
            for _ in 0..100 {
                if events.is_cancelled() {
                    detected_bg.store(true, Ordering::Release);
                    return Response::err(ErrorCode::Cancelled, "peer disconnected");
                }
                thread::sleep(Duration::from_millis(10));
            }
            Response::ok(json!({ "timed_out": true }))
        } else {
            Response::ok(json!({}))
        }
    })
    .expect("bind");

    let mut session = Client::new(&sock).connect_session().expect("connect");
    session
        .send_request(&Request::new("silent_wait", json!({})).with_id(1))
        .expect("send request");
    thread::sleep(Duration::from_millis(30));
    // Drop client abruptly without sending `cancel` and without server emitting heartbeats.
    drop(session);

    for _ in 0..50 {
        if detected.load(Ordering::Acquire) {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        detected.load(Ordering::Acquire),
        "silent handler must detect peer disconnect via poll"
    );
    drop(server);
}

#[test]
fn oversized_response_returns_internal_error_and_keeps_session_alive() {
    let dir = TestDir::new("tieline-resp-limit");
    let sock = dir.path().join("limit.sock");
    let mut cfg = ServerConfig::new(&sock);
    cfg.max_line_bytes = 2048;

    let server = Server::bind(cfg, |req| match req.op.as_str() {
        "huge" => Response::ok(json!({ "blob": "a".repeat(4096) })),
        "ping" => Response::ok(json!({ "pong": true })),
        _ => Response::err(ErrorCode::NotFound, "unknown"),
    })
    .expect("bind");

    let mut session = Client::new(&sock)
        .with_max_line_bytes(2048)
        .connect_session()
        .expect("connect");
    let err_resp = session
        .call(&Request::new("huge", json!({})).with_id(10))
        .expect("oversized response must degrade to Internal error");
    assert!(!err_resp.ok);
    assert_eq!(err_resp.id, Some(10));
    let info = err_resp.error.expect("error info");
    assert_eq!(info.code, ErrorCode::Internal);
    assert!(info.message.contains("2048"));

    let ok = session
        .call(&Request::new("ping", json!({})).with_id(11))
        .expect("session must stay alive after oversized response");
    assert!(ok.ok);
    drop(server);
}

#[test]
fn prune_stale_sockets_removes_dead_pid_sockets_only() {
    let dir = TestDir::new("tieline-prune");
    let dead_sock = dir.path().join("dead-999999.sock");
    let live_sock = dir.path().join(format!("live-{}.sock", std::process::id()));
    let regular_file = dir.path().join("not-a-sock-999999.sock");

    // Create a real Unix socket for the dead PID, then drop the listener leaving the stale file.
    let dead_listener = UnixListener::bind(&dead_sock).expect("bind dead sock");
    drop(dead_listener);
    let _live_listener = UnixListener::bind(&live_sock).expect("bind live sock");
    std::fs::write(&regular_file, b"regular").expect("write regular file");

    let pruned = prune_stale_sockets_in(dir.path());
    assert_eq!(pruned, 1);
    assert!(!dead_sock.exists(), "dead-PID socket must be pruned");
    assert!(live_sock.exists(), "live-PID socket must remain");
    assert!(regular_file.exists(), "regular file must not be deleted");
}
