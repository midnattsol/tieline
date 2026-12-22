use super::*;
use std::io::{self, Read};
use std::sync::mpsc;

#[test]
fn refresh_during_an_active_call_does_not_restore_the_retired_stream() {
    let dir = Temp::new();
    let _old = Server::bind_streaming(ServerConfig::new(dir.socket()), |r, _, events| {
        if r.op == "describe" {
            return Response::ok(json!(Manifest::new("editor", "1", vec![])));
        }
        if r.op == "rotate" {
            events.send(&Event::new("rotate", json!({}))).unwrap();
        }
        Response::ok(json!("old"))
    })
    .unwrap();
    let hub = Hub::new().with_pinned_only();
    assert!(hub.register_socket("editor", dir.socket()));
    assert_eq!(hub.call("editor", &req("warm")).data, Some(json!("old")));
    let mut replacement = None;
    let r = hub.call_with_events(
        "editor",
        &req("rotate"),
        ms(2000),
        |_, _, _| Ok(()),
        |_| {
            fs::rename(dir.socket(), dir.0.join("old.sock")).unwrap();
            replacement = Some(svc(&dir, "/new", "tieline/1"));
            assert_eq!(hub.refresh(), 1);
        },
    );
    assert_eq!(r.data, Some(json!("old")));
    assert_eq!(hub.call("editor", &req("save")).data, Some(json!("/new")));
    drop(replacement);
    assert!(!hub.register_socket("editor", dir.socket()));
    assert!(hub.find("editor").is_none());
}

#[test]
fn route_changed_during_authorization_fails_before_sending() {
    let dir = Temp::new();
    let old = svc(&dir, "/old", "tieline/1");
    let hub = Hub::new().with_pinned_only();
    assert!(hub.register_socket("editor", dir.socket()));
    let mut replacement = None;
    let r = hub.call_with_auth("editor", &req("save"), |_, _, _| {
        fs::rename(dir.socket(), dir.0.join("old.sock")).unwrap();
        replacement = Some(svc(&dir, "/new", "tieline/1"));
        assert!(hub.register_socket("editor", dir.socket()));
        Ok(())
    });
    assert_eq!(r.error.unwrap().code, ErrorCode::Busy);
    assert_eq!(hub.call("editor", &req("save")).data, Some(json!("/new")));
    drop(old);
}

#[test]
fn local_limit_rejection_is_invalid_request_without_a_retry() {
    let dir = Temp::new();
    let _server = svc(&dir, "/new", "tieline/1");
    let hub = Hub::new().with_max_line_bytes(1024);
    assert!(hub.register_socket("editor", dir.socket()));
    assert!(hub.call("editor", &req("warm")).ok);
    let r = hub.call(
        "editor",
        &Request::new("ping", json!({"payload": "a".repeat(1024)})),
    );
    assert_eq!(r.error.unwrap().code, ErrorCode::InvalidRequest);
}

#[test]
fn shutdown_cancels_the_active_handler_and_reports_noncooperation() {
    for cooperative in [true, false] {
        let d = Temp::new();
        let (ready, rx) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = release.clone();
        let s = Server::bind_streaming(ServerConfig::new(d.socket()), move |_, _, events| {
            let token = events.cancel_token();
            ready.send(()).unwrap();
            let start = Instant::now();
            while !flag.load(Ordering::Acquire) && start.elapsed() < ms(3000) {
                if cooperative && token.is_cancelled() {
                    break;
                }
                thread::sleep(ms(2));
            }
            done.send(token.is_cancelled()).unwrap();
            Response::ok(json!({}))
        })
        .unwrap();
        let mut c = d.client().connect_session().unwrap();
        c.send_request(&req("wait").with_id(7)).unwrap();
        rx.recv_timeout(ms(1000)).unwrap();
        let drained = s.shutdown(if cooperative { ms(1000) } else { ms(30) });
        release.store(true, Ordering::Release);
        assert_eq!(drained, cooperative);
        assert!(finished.recv_timeout(ms(1000)).unwrap());
        assert!(!d.socket().exists());
    }
}

#[test]
fn an_idle_subscriber_cannot_dispatch_a_suffix_as_a_new_request() {
    let d = Temp::new();
    let mut cfg = ServerConfig::new(d.socket()).with_event_bus(EventBus::new());
    cfg.io_timeout = ms(40);
    let (sent, received) = mpsc::channel();
    let _s = Server::bind(cfg, move |r| {
        sent.send(r.op).unwrap();
        Response::ok(json!({}))
    })
    .unwrap();
    let mut stream = UnixStream::connect(d.socket()).unwrap();
    stream.set_read_timeout(Some(ms(1000))).unwrap();
    write_frame(&mut stream, &req("subscribe")).unwrap();
    let ack = read_bounded_line(&mut BufReader::new(&stream), 4096)
        .unwrap()
        .unwrap();
    assert!(serde_json::from_str::<Response>(&ack).unwrap().ok);
    stream.write_all(b"{\"op\":").unwrap();
    assert_eq!(stream.read(&mut [0]).unwrap(), 0);
    let _ = write_frame(&mut stream, &req("save"));
    assert!(received.recv_timeout(ms(80)).is_err());
}

#[test]
fn malformed_utf8_is_rejected_without_mutating_the_request() {
    let mut line = b"{\"op\":\"save\xff\"}\n".as_slice();
    let err = read_bounded_line(&mut line, 4096).unwrap_err();
    assert!(matches!(err, TransportError::Io(e) if e.kind() == io::ErrorKind::InvalidData));
}

#[test]
fn reject_invalid_replay_ack_and_nonmonotonic_delivery() {
    let d = Temp::new();
    let server = fake(
        &d,
        vec![(
            "{\"ok\":true,\"data\":{\"epoch\":\"old\",\"head\":2,\"replayed\":3,\"subscription_id\":1}}\n",
            0,
        )],
    );
    let mut session = d.client().connect_session().unwrap();
    assert!(
        session
            .subscribe_from(&["*"], 0, Some("old"), None)
            .is_err()
    );
    assert!(session.send_request(&req("other")).is_err());
    server.join().unwrap();

    let d = Temp::new();
    let server = fake(
        &d,
        vec![(
            r#"{"ok":true,"data":{"epoch":"old","head":3,"replayed":2,"subscription_id":1}}
{"event":"x","seq":2}
{"event":"x","seq":2}
"#,
            0,
        )],
    );
    let mut seen = Vec::new();
    let err = d
        .client()
        .follow(&["x"], 0, Some("old"), None, |_, e| {
            seen.push(e.seq);
            Ok(seen.len() < 2)
        })
        .unwrap_err();
    assert!(matches!(err, TransportError::Io(e) if e.kind() == io::ErrorKind::InvalidData));
    assert_eq!(seen, [Some(2)]);
    server.join().unwrap();
}

#[test]
fn rejected_resume_exposes_structured_reason() {
    let d = Temp::new();
    let cfg = ServerConfig::new(d.socket()).with_event_bus(EventBus::with_history(2));
    let _server = Server::bind(cfg, |_| Response::ok(json!({}))).unwrap();
    let mut c = d.client().connect_session().unwrap();
    let e = c
        .subscribe_from(&["*"], 0, Some("retired"), None)
        .unwrap_err();
    assert_eq!(e.error_reason(), Some("stream_reset"));
    let e = c.subscribe_from(&["*"], 1, None, None).unwrap_err();
    assert_eq!(e.error_reason(), Some("cursor_future"));
}
