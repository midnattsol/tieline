//! Synchronous, zero-runtime `Client` and persistent `Session` over local IPC.

use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::net::UnixStream;

use crate::protocol::{Event, Request, Response, StreamFrame};

use super::framing::{read_bounded_line, write_frame};
use super::{DEFAULT_MAX_LINE_BYTES, TransportError};

/// Hard upper bound for total per-call deadline in [`Session::call_with_events`].
pub const MAX_CALL_TIMEOUT: Duration = Duration::from_secs(600);

pub(crate) enum CallError {
    BeforeSend(TransportError),
    AfterSend(TransportError),
}

type TimeoutSetter = Box<dyn Fn(Option<Duration>) -> io::Result<()> + Send>;

/// Persistent local `tieline` session keeping a single IPC stream open across multiple calls
/// and asynchronous push [`Event`] frames.
pub struct Session {
    reader: BufReader<Box<dyn io::Read + Send>>,
    writer: Box<dyn Write + Send>,
    max_line_bytes: usize,
    io_timeout: Duration,
    set_read_timeout: Option<TimeoutSetter>,
}

impl Session {
    /// Hard upper bound for total per-call deadline in [`Self::call_with_events`].
    pub const MAX_CALL_TIMEOUT: Duration = MAX_CALL_TIMEOUT;

    /// Sends a request without waiting for a response (useful before reading streamed events).
    pub fn send_request(&mut self, req: &Request) -> Result<(), TransportError> {
        write_frame(&mut self.writer, req)
    }

    /// Reads the next NDJSON frame ([`Response`] or push [`Event`]) from the session.
    pub fn read_frame(&mut self) -> Result<Option<StreamFrame>, TransportError> {
        let Some(line) = read_bounded_line(&mut self.reader, self.max_line_bytes)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_str(&line)?))
    }

    /// Reads the next asynchronous push [`Event`] from a subscribed session.
    pub fn read_event(&mut self) -> Result<Option<Event>, TransportError> {
        loop {
            match self.read_frame()? {
                Some(StreamFrame::Event(ev)) => return Ok(Some(ev)),
                Some(StreamFrame::Response(_)) => continue,
                None => return Ok(None),
            }
        }
    }

    /// Blocks on a dedicated subscription without an idle read deadline.
    /// A harness can dispatch each frame to its own wake-up mechanism.
    /// Returns on disconnect, callback error or transport failure.
    pub fn listen(
        &mut self,
        mut on_event: impl FnMut(Event) -> io::Result<()>,
    ) -> Result<(), TransportError> {
        self.apply_read_timeout(None);
        let result = (|| {
            while let Some(event) = self.read_event()? {
                on_event(event)?;
            }
            Ok(())
        })();
        self.restore_read_timeout();
        result
    }

    /// Reads the next push [`Event`] waiting up to `timeout` before returning `TimedOut`.
    pub fn read_event_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<Event>, TransportError> {
        self.apply_read_timeout(Some(timeout));
        let res = self.read_event();
        self.restore_read_timeout();
        res
    }

    /// Subscribes this persistent session to `topics` via the built-in `"subscribe"` op.
    ///
    /// Returns the assigned `subscription_id` on success.
    pub fn subscribe(&mut self, topics: &[&str]) -> Result<u64, TransportError> {
        self.subscribe_with_token(topics, None)
    }

    /// Subscribes this persistent session to `topics`, attaching an optional bearer `token` to
    /// the built-in `"subscribe"` request.
    ///
    /// Returns the assigned `subscription_id` on success.
    pub fn subscribe_with_token(
        &mut self,
        topics: &[&str],
        token: Option<&str>,
    ) -> Result<u64, TransportError> {
        let mut req = Request::new("subscribe", serde_json::json!({ "topics": topics }));
        if let Some(tok) = token {
            req = req.with_token(tok);
        }
        let resp = self.call(&req)?;
        if !resp.ok {
            let msg = resp
                .error
                .map(|e| e.message)
                .unwrap_or_else(|| "subscribe rejected".to_owned());
            return Err(TransportError::Io(io::Error::new(
                io::ErrorKind::PermissionDenied,
                msg,
            )));
        }
        resp.data
            .as_ref()
            .and_then(|d| d.get("subscription_id"))
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| {
                TransportError::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "missing subscription_id in subscribe response",
                ))
            })
    }

    /// Requests ordered replay on a fresh session. Pass zero for the beginning,
    /// or the last processed sequence and its epoch to resume. Discard the
    /// session on error (older servers may ignore the cursor).
    pub fn subscribe_from(
        &mut self,
        topics: &[&str],
        cursor: u64,
        epoch: Option<&str>,
        token: Option<&str>,
    ) -> Result<crate::ReplaySubscription, TransportError> {
        let mut req =
            Request::new("subscribe", serde_json::json!({"topics":topics})).with_cursor(cursor);
        if let Some(epoch) = epoch {
            req.params["epoch"] = epoch.into();
        }
        req.token = token.map(str::to_owned);
        let resp = self.call(&req)?;
        if let Some(err) = resp.error {
            let kind = match err.code {
                crate::ErrorCode::Denied => io::ErrorKind::PermissionDenied,
                crate::ErrorCode::Busy => io::ErrorKind::WouldBlock,
                _ => io::ErrorKind::InvalidInput,
            };
            return Err(io::Error::new(kind, err.message).into());
        }
        Ok(serde_json::from_value(resp.data.unwrap_or_default())?)
    }

    /// Unsubscribes `subscription_id` (or all subscriptions on this session when `None`).
    pub fn unsubscribe(&mut self, subscription_id: Option<u64>) -> Result<usize, TransportError> {
        let params = match subscription_id {
            Some(id) => serde_json::json!({ "subscription_id": id }),
            None => serde_json::json!({}),
        };
        let resp = self.call(&Request::new("unsubscribe", params))?;
        if !resp.ok {
            let msg = resp
                .error
                .map(|e| e.message)
                .unwrap_or_else(|| "unsubscribe rejected".to_owned());
            return Err(TransportError::Io(io::Error::other(msg)));
        }
        Ok(resp
            .data
            .as_ref()
            .and_then(|d| d.get("removed"))
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0) as usize)
    }

    /// Sends a request and waits for its matching [`Response`], delivering push [`Event`] frames
    /// to `on_event` until `max_total_timeout` (clamped to [`Self::MAX_CALL_TIMEOUT`]) elapses.
    pub fn call_with_events<F>(
        &mut self,
        req: &Request,
        max_total_timeout: Duration,
        on_event: F,
    ) -> Result<Response, TransportError>
    where
        F: FnMut(Event),
    {
        self.call_with_events_classified(req, max_total_timeout, on_event)
            .map_err(|err| match err {
                CallError::BeforeSend(e) | CallError::AfterSend(e) => e,
            })
    }

    pub(crate) fn call_with_events_classified<F>(
        &mut self,
        req: &Request,
        max_total_timeout: Duration,
        mut on_event: F,
    ) -> Result<Response, CallError>
    where
        F: FnMut(Event),
    {
        let effective_timeout = max_total_timeout.min(MAX_CALL_TIMEOUT);
        let deadline = Instant::now()
            .checked_add(effective_timeout)
            .ok_or_else(|| {
                CallError::BeforeSend(TransportError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "call timeout overflows Instant",
                )))
            })?;

        write_frame_classified(&mut self.writer, req)?;

        let res = self.read_response_until_deadline(req.id, deadline, &mut on_event);
        self.restore_read_timeout();
        res.map_err(CallError::AfterSend)
    }

    /// Same as [`Self::call_with_events_classified`], returning `(before_send, TransportError)`
    /// across the private `transport::client` module boundary.
    pub(crate) fn call_with_events_split<F>(
        &mut self,
        req: &Request,
        max_total_timeout: Duration,
        on_event: F,
    ) -> Result<Response, (bool, TransportError)>
    where
        F: FnMut(Event),
    {
        self.call_with_events_classified(req, max_total_timeout, on_event)
            .map_err(|err| match err {
                CallError::BeforeSend(e) => (true, e),
                CallError::AfterSend(e) => (false, e),
            })
    }

    /// Sends a request and waits for its matching [`Response`] (skipping interleaved push events).
    pub fn call(&mut self, req: &Request) -> Result<Response, TransportError> {
        self.call_with_events(req, self.io_timeout, |_| {})
    }

    fn read_response_until_deadline<F>(
        &mut self,
        req_id: Option<u64>,
        deadline: Instant,
        on_event: &mut F,
    ) -> Result<Response, TransportError>
    where
        F: FnMut(Event),
    {
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(TransportError::Io(io::Error::from(io::ErrorKind::TimedOut)));
            }
            self.apply_read_timeout(Some(remaining.min(self.io_timeout)));

            match self.read_frame() {
                Ok(Some(StreamFrame::Event(ev))) => on_event(ev),
                Ok(Some(StreamFrame::Response(resp))) => {
                    if req_id.is_some() && resp.id != req_id {
                        return Err(TransportError::Io(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "response id mismatch: expected {:?}, got {:?}",
                                req_id, resp.id
                            ),
                        )));
                    }
                    return Ok(resp);
                }
                Ok(None) => {
                    return Err(TransportError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "server closed connection without response",
                    )));
                }
                Err(TransportError::Io(e))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) =>
                {
                    if Instant::now() >= deadline {
                        return Err(TransportError::Io(io::Error::from(io::ErrorKind::TimedOut)));
                    }
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn apply_read_timeout(&self, timeout: Option<Duration>) {
        if let Some(ref setter) = self.set_read_timeout {
            let _ = setter(timeout);
        }
    }

    fn restore_read_timeout(&self) {
        self.apply_read_timeout(Some(self.io_timeout));
    }
}

fn write_frame_classified<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<(), CallError> {
    let mut json = serde_json::to_string(value)
        .map_err(|e| CallError::BeforeSend(TransportError::Serde(e)))?;
    json.push('\n');
    let bytes = json.as_bytes();
    let mut written = 0usize;
    while written < bytes.len() {
        match writer.write(&bytes[written..]) {
            Ok(0) => {
                let err = TransportError::Io(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole frame",
                ));
                return Err(if written == 0 {
                    CallError::BeforeSend(err)
                } else {
                    CallError::AfterSend(err)
                });
            }
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                let clean_before = written == 0
                    && matches!(
                        e.kind(),
                        io::ErrorKind::BrokenPipe
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                            | io::ErrorKind::NotConnected
                    );
                let err = TransportError::Io(e);
                return Err(if clean_before {
                    CallError::BeforeSend(err)
                } else {
                    CallError::AfterSend(err)
                });
            }
        }
    }
    writer
        .flush()
        .map_err(|e| CallError::AfterSend(TransportError::Io(e)))
}

/// Synchronous, zero-runtime `tieline` client over a local Unix socket or Windows Named Pipe.
pub struct Client {
    socket_path: PathBuf,
    timeout: Duration,
    max_line_bytes: usize,
}

impl Client {
    /// Creates a client targeting `socket_path` with a 30s default I/O timeout.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            timeout: Duration::from_secs(30),
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Overrides the per-call read/write timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Overrides the maximum NDJSON line length accepted from the server (minimum 1024 bytes).
    pub fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes.max(1024);
        self
    }

    /// Returns the target socket or Named Pipe path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Opens a persistent [`Session`] to the server.
    #[cfg(unix)]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        let stream = UnixStream::connect(&self.socket_path)?;
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));
        let writer = stream.try_clone()?;
        let timeout_stream = stream.try_clone()?;
        let set_read_timeout: TimeoutSetter =
            Box::new(move |dur| timeout_stream.set_read_timeout(dur));
        Ok(Session {
            reader: BufReader::new(Box::new(stream)),
            writer: Box::new(writer),
            max_line_bytes: self.max_line_bytes,
            io_timeout: self.timeout,
            set_read_timeout: Some(set_read_timeout),
        })
    }

    /// Opens a persistent [`Session`] to a Windows Named Pipe server.
    #[cfg(windows)]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&self.socket_path)?;
        let writer = file.try_clone()?;
        Ok(Session {
            reader: BufReader::new(Box::new(file)),
            writer: Box::new(writer),
            max_line_bytes: self.max_line_bytes,
            io_timeout: self.timeout,
            set_read_timeout: None,
        })
    }

    /// Unsupported on platforms without Unix sockets or Windows Named Pipes.
    #[cfg(not(any(unix, windows)))]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        Err(TransportError::UnsupportedPlatform)
    }

    /// Reconnects an ordered subscription after transient transport failures.
    /// Return false from the callback to stop. Save the epoch and event sequence
    /// after processing. Authentication errors and expired cursors stop the loop.
    pub fn follow(
        &self,
        topics: &[&str],
        mut cursor: u64,
        epoch: Option<&str>,
        token: Option<&str>,
        mut receive: impl FnMut(&str, Event) -> io::Result<bool>,
    ) -> Result<(), TransportError> {
        let mut epoch = epoch.map(str::to_owned);
        let mut failures = 0;
        loop {
            let mut callback_error = None;
            let result = (|| -> Result<(), TransportError> {
                let mut session = self.connect_session()?;
                let sub = session.subscribe_from(topics, cursor, epoch.as_deref(), token)?;
                epoch = Some(sub.epoch.clone());
                let mut remaining = sub.replayed;
                if remaining == 0 {
                    cursor = sub.head;
                }
                session.apply_read_timeout(None);
                while let Some(ev) = session.read_event()? {
                    let seq = ev.seq.ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "missing sequence")
                    })?;
                    failures = 0;
                    match receive(&sub.epoch, ev) {
                        Ok(false) => return Ok(()),
                        Err(e) => {
                            callback_error = Some(e);
                            return Ok(());
                        }
                        Ok(true) => {}
                    }
                    cursor = seq;
                    if remaining > 0 {
                        remaining -= 1;
                        if remaining == 0 {
                            cursor = sub.head;
                        }
                    }
                }
                Err(io::Error::from(io::ErrorKind::UnexpectedEof).into())
            })();
            if let Some(e) = callback_error {
                return Err(e.into());
            }
            match result {
                Err(TransportError::Io(ref e))
                    if failures < 8
                        && matches!(
                            e.kind(),
                            io::ErrorKind::NotFound
                                | io::ErrorKind::ConnectionRefused
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::UnexpectedEof
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::WouldBlock
                                | io::ErrorKind::BrokenPipe
                        ) =>
                {
                    std::thread::sleep(Duration::from_millis((50u64 << failures).min(2000)));
                    failures += 1;
                }
                other => return other,
            }
        }
    }

    /// Executes a single request/response call over a fresh connection.
    pub fn call(&self, req: &Request) -> Result<Response, TransportError> {
        let mut session = self.connect_session()?;
        session.call(req)
    }

    /// Sends a built-in `"cancel"` request for an in-flight operation `target_id` on the server.
    pub fn cancel(&self, target_id: u64) -> Result<Response, TransportError> {
        self.call(&Request::cancel(target_id))
    }
}

#[cfg(all(test, unix))]
mod tests {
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
}
