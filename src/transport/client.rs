//! Synchronous, zero-runtime `Client` and persistent `Session` over local IPC.

use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[cfg(unix)]
use std::os::unix::net::UnixStream;

use crate::protocol::{Event, Request, Response, StreamFrame};

use super::framing;
use super::{DEFAULT_MAX_LINE_BYTES, TransportError};

/// Hard upper bound for total per-call deadline in [`Session::call_with_events`].
pub const MAX_CALL_TIMEOUT: Duration = Duration::from_secs(600);

pub(crate) enum CallError {
    BeforeSend(TransportError),
    AfterSend(TransportError),
}

mod description;
mod stream;
use stream::{Stream, remaining};

#[derive(Debug)]
struct ResumeError {
    message: String,
    reason: String,
}
impl std::fmt::Display for ResumeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for ResumeError {}

impl TransportError {
    /// Machine-readable server reason for a rejected replay request, if supplied.
    pub fn error_reason(&self) -> Option<&str> {
        let Self::Io(error) = self else { return None };
        Some(&error.get_ref()?.downcast_ref::<ResumeError>()?.reason)
    }
}

/// Persistent local `tieline` session keeping a single IPC stream open across multiple calls
/// and asynchronous push [`Event`] frames.
pub struct Session {
    reader: BufReader<Stream>,
    last_frame_bytes: usize,
    scratch: Vec<u8>,
    invalid: bool,
    max_line_bytes: usize,
    io_timeout: Duration,
}

impl Session {
    /// Hard upper bound for total per-call deadline in [`Self::call_with_events`].
    pub const MAX_CALL_TIMEOUT: Duration = MAX_CALL_TIMEOUT;

    /// Sends a request without waiting for a response (useful before reading streamed events).
    pub fn send_request(&mut self, req: &Request) -> Result<(), TransportError> {
        self.ensure_open()?;
        self.reader.get_mut().deadline = Some(Instant::now() + self.io_timeout);
        let result = framing::write_using(
            self.reader.get_mut(),
            req,
            self.max_line_bytes,
            &mut self.scratch,
        );
        if matches!(result, Err(TransportError::Io(_))) {
            self.invalidate();
        }
        result
    }

    fn ensure_open(&self) -> Result<(), TransportError> {
        if self.invalid {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "session invalidated; reconnect before sending",
            )
            .into());
        }
        Ok(())
    }

    fn invalidate(&mut self) {
        self.invalid = true;
        self.reader.get_mut().close();
    }

    /// Reads the next response or event. Discard a session on framing errors.
    pub fn read_frame(&mut self) -> Result<Option<StreamFrame>, TransportError> {
        self.ensure_open()?;
        self.reader.get_mut().deadline = Some(Instant::now() + self.io_timeout);
        self.next_frame()
    }

    fn next_frame(&mut self) -> Result<Option<StreamFrame>, TransportError> {
        loop {
            remaining(self.reader.get_ref().deadline)?;
            let line = match framing::read_line(
                &mut self.reader,
                self.max_line_bytes,
                &mut self.scratch,
            ) {
                Ok(Some(line)) => line,
                Ok(None) => {
                    self.invalidate();
                    return Ok(None);
                }
                Err(err) => {
                    if !self.scratch.is_empty()
                        || !matches!(&err,TransportError::Io(e) if e.kind()==io::ErrorKind::TimedOut)
                    {
                        self.invalidate()
                    }
                    return Err(err);
                }
            };
            if line.trim().is_empty() {
                continue;
            }
            self.last_frame_bytes = line.len();
            let frame = serde_json::from_str(line);
            if frame.is_err() {
                self.invalidate()
            }
            if let Err(e) = remaining(self.reader.get_ref().deadline) {
                self.invalidate();
                return Err(e.into());
            }
            return Ok(Some(frame?));
        }
    }

    /// Byte length of the last received JSON line without the line terminator.
    pub fn last_frame_bytes(&self) -> usize {
        self.last_frame_bytes
    }

    /// Reads the next asynchronous push [`Event`] from a subscribed session.
    pub fn read_event(&mut self) -> Result<Option<Event>, TransportError> {
        self.read_event_timeout(self.io_timeout)
    }

    fn next_event(&mut self) -> Result<Option<Event>, TransportError> {
        self.ensure_open()?;
        loop {
            match self.next_frame()? {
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
        self.reader.get_mut().deadline = None;
        while let Some(event) = self.next_event()? {
            on_event(event)?
        }
        Ok(())
    }

    /// Reads the next event within the given time. An idle timeout before
    /// any bytes arrive leaves the subscription usable.
    pub fn read_event_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<Event>, TransportError> {
        self.reader.get_mut().deadline = Instant::now().checked_add(timeout);
        self.next_event()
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
        let id = resp
            .data
            .as_ref()
            .and_then(|d| d.get("subscription_id"))
            .and_then(serde_json::Value::as_u64);
        id.ok_or_else(|| {
            self.invalidate();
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
        if let Some(ref err) = resp.error {
            let kind = match err.code {
                crate::ErrorCode::Denied => io::ErrorKind::PermissionDenied,
                crate::ErrorCode::Busy => io::ErrorKind::WouldBlock,
                _ => io::ErrorKind::InvalidInput,
            };
            if let Some(reason) = resp.error_reason() {
                return Err(io::Error::new(
                    kind,
                    ResumeError {
                        message: err.message.clone(),
                        reason: reason.into(),
                    },
                )
                .into());
            }
            return Err(io::Error::new(kind, err.message.clone()).into());
        }
        let sub =
            serde_json::from_value::<crate::ReplaySubscription>(resp.data.unwrap_or_default());
        match sub {
            Ok(s)
                if resp.ok
                    && !s.epoch.is_empty()
                    && epoch.is_none_or(|e| s.epoch == e)
                    && s.head
                        .checked_sub(cursor)
                        .is_some_and(|n| s.replayed as u64 <= n) =>
            {
                Ok(s)
            }
            other => {
                self.invalidate();
                Err(match other {
                    Err(e) => e.into(),
                    _ => {
                        io::Error::new(io::ErrorKind::InvalidData, "invalid replay acknowledgement")
                            .into()
                    }
                })
            }
        }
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

    /// An error after sending invalidates the session. Reconnect before any new call.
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

        self.ensure_open().map_err(CallError::BeforeSend)?;
        remaining(Some(deadline)).map_err(|e| CallError::BeforeSend(e.into()))?;
        self.reader.get_mut().deadline = Some(deadline);
        // Keep this set on unwind too. A callback panic leaves an unread reply.
        self.invalid = true;
        if let Err(e) = write_frame_classified(
            self.reader.get_mut(),
            req,
            &mut self.scratch,
            self.max_line_bytes,
        ) {
            if matches!(
                e,
                CallError::BeforeSend(TransportError::FrameTooLarge(_) | TransportError::Serde(_))
            ) {
                self.invalid = false;
            } else {
                self.invalidate();
            }
            return Err(e);
        }

        let res = self.read_response_until_deadline(req.id, deadline, &mut on_event);
        if res.is_err() {
            self.invalidate()
        } else {
            self.invalid = false
        }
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

            match self.next_frame() {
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
                Err(e) => return Err(e),
            }
        }
    }
}

fn write_frame_classified<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
    bytes: &mut Vec<u8>,
    limit: usize,
) -> Result<(), CallError> {
    framing::encode(bytes, value).map_err(|e| CallError::BeforeSend(TransportError::Serde(e)))?;
    if bytes.len() - 1 > limit {
        return Err(CallError::BeforeSend(TransportError::FrameTooLarge(limit)));
    }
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

mod endpoint;
pub use endpoint::Client;
#[cfg(all(test, unix))]
mod tests;
