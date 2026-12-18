//! Optional server utilities and wire compatibility.
use serde_json::json;
use std::time::Duration;
use tieline::{
    ErrorCode, IdempotencyCache, Request, Response, slice_delta_forward, slice_json_items,
};

#[test]
fn forward_pages_preserve_utf8_gaps_and_json_boundaries() {
    let source = "error\n🚀é\nok";
    let mut cursor = 0;
    let mut result = String::new();
    loop {
        let p = slice_delta_forward(source, 10, Some(cursor), 4).unwrap();
        assert_eq!(p.gap, cursor == 0);
        result.push_str(p.data);
        cursor = p.next_cursor;
        if !p.truncated {
            break;
        }
    }
    assert_eq!(result, source);
    assert_eq!(cursor, 10 + source.len() as u64);
    assert!(slice_delta_forward(source, 10, Some(16), 3).is_err());
    assert!(slice_delta_forward(source, 10, Some(17), 20).is_err());
    assert!(slice_delta_forward(source, u64::MAX, None, 0).is_err());
    let items = ["a", "\n", "💡"];
    let p = slice_json_items(&items, 7, Some(1), 0, 10).unwrap();
    assert_eq!(p.data, &items[..2]);
    assert!(p.gap && p.truncated);
    assert_eq!(p.next_cursor, 9);
    assert!(slice_json_items(&items, 7, Some(9), 1, 7).is_err());
    assert_eq!(
        slice_json_items(&items, 7, Some(9), 1, 8).unwrap().data,
        &items[2..]
    );
}

#[test]
fn retry_keys_are_scoped_bounded_and_expire() {
    let cache = IdempotencyCache::new(2, Duration::from_secs(30));
    let req = Request::new("write", json!({}));
    assert_eq!(
        serde_json::to_value(&req).unwrap(),
        json!({"op":"write","params":{}})
    );
    let req = req.with_idempotency_key("key").with_id(1);
    let ok = || Response::ok(json!(1));
    let fail = || Response::err(ErrorCode::Internal, "failed");
    assert!(cache.execute("a", &req, ok).ok);
    assert!(!cache.execute("b", &req, fail).ok);
    assert!(!cache.execute("b", &req, ok).ok);
    let retry = req.clone().with_id(2).with_token("renewed");
    assert_eq!(cache.execute("a", &retry, fail), ok().with_id(Some(2)));
    assert_eq!(
        cache.execute("c", &req, ok).error.unwrap().code,
        ErrorCode::Busy
    );
    let mut conflict = req.clone();
    conflict.params = json!({"other":true});
    assert_eq!(
        cache.execute("a", &conflict, ok).error.unwrap().code,
        ErrorCode::InvalidRequest
    );
    let short = IdempotencyCache::new(1, Duration::from_millis(1));
    assert!(short.execute("a", &req, ok).ok);
    std::thread::sleep(Duration::from_millis(4));
    assert!(!short.execute("a", &req, fail).ok);
}

#[test]
fn concurrent_duplicate_does_not_run_twice() {
    let cache = IdempotencyCache::new(1, Duration::from_secs(30));
    let req = Request::new("run", json!({})).with_idempotency_key("x");
    let gate = std::sync::Barrier::new(2);
    std::thread::scope(|s| {
        let first = s.spawn(|| {
            cache.execute("a", &req, || {
                gate.wait();
                gate.wait();
                Response::ok(json!(true))
            })
        });
        gate.wait();
        let second = cache.execute("a", &req, || Response::ok(json!(false)));
        gate.wait();
        assert_eq!(second.error.unwrap().code, ErrorCode::Busy);
        assert!(first.join().unwrap().ok);
    });
}

#[cfg(unix)]
#[test]
fn wait_reports_progress_once_and_heartbeats_until_timeout() {
    use tieline::{Client, Event, Server, ServerConfig, WaitContext};
    let dir = std::env::temp_dir().join(format!("tieline-wait-helper-{}", std::process::id()));
    let sock = dir.join("wait.sock");
    let server = Server::bind_streaming(ServerConfig::new(&sock), |_, _, events| {
        let state = std::sync::Mutex::new(());
        let changed = std::sync::Condvar::new();
        let mut wait = WaitContext::new(events, "pending", Duration::from_millis(150))
            .with_heartbeat(Duration::from_millis(15));
        let mut guard = state.lock().unwrap();
        loop {
            let progress = Event::progress("pending", "waiting", 0, 1);
            guard = match wait.park(
                &state,
                &changed,
                guard,
                Duration::from_secs(1),
                Some(progress),
            ) {
                Ok(g) => g,
                Err(r) => return r,
            };
        }
    })
    .unwrap();
    let mut session = Client::new(&sock).connect_session().unwrap();
    let mut frames = vec![];
    let result = session
        .call_with_events(
            &Request::new("wait", json!({})),
            Duration::from_secs(2),
            |e| frames.push(e.event),
        )
        .unwrap();
    assert_eq!(result.error.unwrap().code, ErrorCode::Timeout);
    assert_eq!(frames.iter().filter(|e| *e == "progress").count(), 1);
    assert!(frames.iter().any(|e| e == "heartbeat"));
    drop((session, server));
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn lost_reply_retries_on_new_socket_recheck_permissions() {
    use std::io::Write;
    use std::os::unix::net::UnixStream;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tieline::{Client, Server, ServerConfig};
    let dir = std::env::temp_dir().join(format!("tieline-retry-{}", std::process::id()));
    let sock = dir.join("retry.sock");
    let cache = IdempotencyCache::new(4, Duration::from_secs(30));
    let calls = AtomicUsize::new(0);
    let (done, rx) = std::sync::mpsc::channel();
    let server = Server::bind(ServerConfig::new(&sock), move |req| {
        if req.token.as_deref() != Some("valid") {
            return Response::err(ErrorCode::Denied, "denied");
        }
        let response = cache.execute("alice/project", &req, || {
            Response::ok(json!(calls.fetch_add(1, Ordering::SeqCst)))
        });
        done.send(()).unwrap();
        response
    })
    .unwrap();
    let request = Request::new("create", json!({}))
        .with_id(8)
        .with_token("valid")
        .with_idempotency_key("abc");
    let mut raw = UnixStream::connect(&sock).unwrap();
    writeln!(raw, "{}", serde_json::to_string(&request).unwrap()).unwrap();
    rx.recv_timeout(Duration::from_secs(2)).unwrap();
    drop(raw);
    let client = Client::new(&sock);
    assert_eq!(
        client
            .call(&request.clone().with_token("revoked"))
            .unwrap()
            .error
            .unwrap()
            .code,
        ErrorCode::Denied
    );
    let reply = client.call(&request.with_id(9)).unwrap();
    assert_eq!(reply, Response::ok(json!(0)).with_id(Some(9)));
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

#[cfg(unix)]
#[test]
fn wait_can_be_cancelled_from_another_socket() {
    use tieline::{Client, Server, ServerConfig, WaitContext};
    let dir = std::env::temp_dir().join(format!("tieline-wait-cancel-{}", std::process::id()));
    let sock = dir.join("wait.sock");
    let (tx, rx) = std::sync::mpsc::channel();
    let server = Server::bind_streaming(ServerConfig::new(&sock), move |_, _, events| {
        let state = std::sync::Mutex::new(());
        let changed = std::sync::Condvar::new();
        let mut wait = WaitContext::new(events, "pending", Duration::from_secs(3));
        let mut guard = state.lock().unwrap();
        tx.send(()).unwrap();
        loop {
            guard = match wait.park(&state, &changed, guard, Duration::MAX, None) {
                Ok(g) => g,
                Err(r) => return r,
            };
        }
    })
    .unwrap();
    let client = Client::new(&sock);
    std::thread::scope(|s| {
        let pending = s.spawn(|| {
            client
                .call(&Request::new("wait", json!({})).with_id(88))
                .unwrap()
        });
        rx.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(client.cancel(88).unwrap().ok);
        assert_eq!(
            pending.join().unwrap().error.unwrap().code,
            ErrorCode::Cancelled
        );
    });
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}
