use super::*;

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
                    // BSD sockets inherit the nonblocking listener flag.
                    stream.set_nonblocking(false).expect("blocking session");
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
    assert!(ro_resp.ok, "{ro_resp:?}");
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
