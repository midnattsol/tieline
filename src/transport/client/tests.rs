use super::*;
use crate::protocol::ErrorCode;
use serde_json::json;

fn make_pair_session(server_frames: Vec<String>) -> (Session, std::thread::JoinHandle<()>) {
    let (client_sock, mut server_sock) = UnixStream::pair().expect("unix pair");
    let _ = client_sock.set_read_timeout(Some(Duration::from_secs(2)));
    let writer = client_sock.try_clone().expect("clone writer");
    let timeout_stream = client_sock.try_clone().expect("clone timeout");
    let handle = std::thread::spawn(move || {
        let mut r = BufReader::new(server_sock.try_clone().expect("clone reader"));
        let _ = read_bounded_line(&mut r, DEFAULT_MAX_LINE_BYTES);
        for frame in server_frames {
            let _ = server_sock.write_all(frame.as_bytes());
            let _ = server_sock.write_all(b"\n");
            let _ = server_sock.flush();
        }
    });
    let session = Session {
        last_frame_bytes: 0,
        reader: BufReader::new(Box::new(client_sock)),
        writer: Box::new(writer),
        max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        io_timeout: Duration::from_secs(2),
        set_read_timeout: Some(Box::new(move |d| timeout_stream.set_read_timeout(d))),
    };
    (session, handle)
}

#[test]
fn call_with_events_checks_id_and_zero_timeout_guard() {
    let ev = serde_json::to_string(&Event::heartbeat("wait", 10)).unwrap();
    let bad_resp =
        serde_json::to_string(&Response::ok(json!({ "x": 1 })).with_id(Some(99))).unwrap();
    let (mut session, handle) = make_pair_session(vec![ev, bad_resp]);
    let mut seen = Vec::new();
    let err = session
        .call_with_events(
            &Request::new("wait", json!({})).with_id(7),
            Duration::from_secs(2),
            |e| seen.push(e.event),
        )
        .expect_err("mismatched response id must error");
    assert_eq!(seen, vec!["heartbeat"]);
    assert!(err.to_string().contains("response id mismatch"));
    let _ = handle.join();

    let (mut zero_session, zero_handle) = make_pair_session(vec![]);
    let err = zero_session
        .call_with_events(&Request::new("ping", json!({})), Duration::ZERO, |_| {})
        .expect_err("zero timeout must immediately time out");
    match err {
        TransportError::Io(e) => assert_eq!(e.kind(), io::ErrorKind::TimedOut),
        other => panic!("expected TimedOut, got {other:?}"),
    }
    let _ = zero_handle.join();

    let err_resp = Response::err(ErrorCode::Timeout, "server timeout").with_id(Some(1));
    assert_eq!(err_resp.error.unwrap().code, ErrorCode::Timeout);
}

#[test]
fn write_frame_classified_treats_partial_write_and_timeout_as_ambiguous_after_send() {
    struct ScriptedWriter {
        first_write: Option<io::Result<usize>>,
        second_write: Option<io::Result<usize>>,
        flush_err: Option<io::ErrorKind>,
    }

    impl Write for ScriptedWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if let Some(res) = self.first_write.take() {
                return res;
            }
            if let Some(res) = self.second_write.take() {
                return res;
            }
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            if let Some(kind) = self.flush_err.take() {
                return Err(io::Error::from(kind));
            }
            Ok(())
        }
    }

    let req = Request::new("rw_op", json!({}));

    // 0 bytes written + BrokenPipe => clean BeforeSend (safe to reconnect & execute once).
    let mut w_pipe = ScriptedWriter {
        first_write: Some(Err(io::Error::from(io::ErrorKind::BrokenPipe))),
        second_write: None,
        flush_err: None,
    };
    assert!(matches!(
        write_frame_classified(&mut w_pipe, &req),
        Err(CallError::BeforeSend(_))
    ));

    // 0 bytes written + TimedOut => ambiguous AfterSend (never blindly retry writes).
    let mut w_timeout = ScriptedWriter {
        first_write: Some(Err(io::Error::from(io::ErrorKind::TimedOut))),
        second_write: None,
        flush_err: None,
    };
    assert!(matches!(
        write_frame_classified(&mut w_timeout, &req),
        Err(CallError::AfterSend(_))
    ));

    // Partial write (>0 bytes) + BrokenPipe => ambiguous AfterSend.
    let mut w_partial = ScriptedWriter {
        first_write: Some(Ok(5)),
        second_write: Some(Err(io::Error::from(io::ErrorKind::BrokenPipe))),
        flush_err: None,
    };
    assert!(matches!(
        write_frame_classified(&mut w_partial, &req),
        Err(CallError::AfterSend(_))
    ));

    // Full write + flush error => ambiguous AfterSend.
    let mut w_flush = ScriptedWriter {
        first_write: None,
        second_write: None,
        flush_err: Some(io::ErrorKind::BrokenPipe),
    };
    assert!(matches!(
        write_frame_classified(&mut w_flush, &req),
        Err(CallError::AfterSend(_))
    ));
}
