use super::*;

/// Thread-safe handle allowing a streaming `tieline` server to push asynchronous [`Event`] frames
/// onto a connected client's persistent session and observe disconnect or cancellation.
#[derive(Clone)]
pub struct EventSender {
    pub(super) writer: Arc<Mutex<Box<dyn Write + Send>>>,
    closed: Arc<AtomicBool>,
    #[cfg(any(unix, windows))]
    pub(super) active_cancel: Arc<cancellation::Active>,
    #[cfg(not(any(unix, windows)))]
    active_cancel: CancelToken,
    pub(super) max_line_bytes: usize,
    #[cfg(unix)]
    pub(super) peer_stream: Arc<UnixStream>,
    #[cfg(windows)]
    pub(super) peer_stream: crate::transport::windows::Pipe,
    #[cfg(any(unix, windows))]
    pub(super) io_timeout: Duration,
}

impl EventSender {
    #[cfg(windows)]
    pub(super) fn new(
        writer: crate::transport::windows::Pipe,
        io_timeout: Duration,
        max_line_bytes: usize,
    ) -> Self {
        Self {
            peer_stream: writer.clone(),
            io_timeout,
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::default(),
            max_line_bytes,
        }
    }

    #[cfg(unix)]
    pub(super) fn new_unix(
        writer: crate::transport::unix::SharedStream,
        io_timeout: Duration,
        max_line_bytes: usize,
    ) -> Self {
        Self {
            peer_stream: writer.0.clone(),
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::default(),
            max_line_bytes,
            io_timeout,
        }
    }

    /// Returns `true` once the client session has disconnected or closed.
    pub fn is_closed(&self) -> bool {
        let closed = self.closed.load(Ordering::Acquire);
        #[cfg(windows)]
        if !closed && self.peer_stream.is_closed() {
            self.mark_closed();
            return true;
        }
        #[cfg(unix)]
        if !closed && is_unix_peer_disconnected(&self.peer_stream) {
            self.mark_closed();
            return true;
        }
        closed
    }

    /// Returns `true` if the current in-flight request was cancelled (`op: "cancel"`) or closed.
    pub fn is_cancelled(&self) -> bool {
        self.is_closed() || self.active_cancel.is_cancelled()
    }

    /// Returns a cloneable [`CancelToken`] for the current in-flight request.
    pub fn cancel_token(&self) -> CancelToken {
        #[cfg(any(unix, windows))]
        return self.active_cancel.token();
        #[cfg(not(any(unix, windows)))]
        self.active_cancel.clone()
    }

    pub(super) fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn disconnect(&self) {
        self.mark_closed();
        #[cfg(windows)]
        self.peer_stream.disconnect();
        #[cfg(unix)]
        {
            let _ = self.peer_stream.shutdown(std::net::Shutdown::Both);
        }
    }

    pub(crate) fn same_session(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.writer, &other.writer)
    }

    /// Pushes a single NDJSON [`Event`] frame to the connected client.
    pub fn send(&self, event: &Event) -> Result<(), TransportError> {
        self.send_inner(event, None, None, None)
    }

    /// Pushes a single NDJSON [`Event`] frame with a bounded write timeout,
    /// preventing slow or stalled consumers from blocking fan-out publishers.
    pub fn send_timeout(&self, event: &Event, timeout: Duration) -> Result<(), TransportError> {
        self.send_inner(event, Some(timeout), None, None)
    }

    pub(crate) fn send_published(
        &self,
        event: &Event,
        timeout: Duration,
        encoded: Option<&std::sync::OnceLock<Vec<u8>>>,
        active: &AtomicBool,
    ) -> Result<(), TransportError> {
        self.send_inner(event, Some(timeout), encoded, Some(active))
    }

    fn send_inner(
        &self,
        event: &Event,
        timeout: Option<Duration>,
        encoded: Option<&std::sync::OnceLock<Vec<u8>>>,
        active: Option<&AtomicBool>,
    ) -> Result<(), TransportError> {
        if self.is_closed() {
            return Err(TransportError::Io(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "client session closed",
            )));
        }
        let mut w = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // The unsubscribe acknowledgement uses this writer too. A delivery
        // is either fully before that acknowledgement or suppressed here.
        if active.is_some_and(|a| !a.load(Ordering::Acquire)) {
            return Ok(());
        }
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        #[cfg(any(unix, windows))]
        if let Some(override_dur) = timeout {
            let _ = self.peer_stream.set_write_timeout(Some(override_dur));
        }
        #[cfg(not(any(unix, windows)))]
        let _ = timeout;
        let res = if let Some(cache) = encoded {
            let frame = cache.get_or_init(|| {
                let mut bytes = Vec::with_capacity(128);
                framing::encode(&mut bytes, event).expect("event contains only JSON values");
                bytes
            });
            framing::write_encoded(&mut *w, frame, self.max_line_bytes)
        } else {
            write_bounded_frame(&mut *w, event, self.max_line_bytes)
        };
        #[cfg(any(unix, windows))]
        if timeout.is_some() {
            let _ = self.peer_stream.set_write_timeout(Some(self.io_timeout));
        }
        if matches!(res, Err(TransportError::Io(_) | TransportError::Serde(_))) {
            self.mark_closed();
        }
        res
    }

    #[cfg(any(unix, windows))]
    pub(super) fn send_response(&self, resp: &Response) -> Result<(), TransportError> {
        self.send_response_using(resp, &mut Vec::new())
    }

    #[cfg(any(unix, windows))]
    pub(super) fn send_response_using(
        &self,
        resp: &Response,
        buf: &mut Vec<u8>,
    ) -> Result<(), TransportError> {
        let mut w = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = match framing::write_using(&mut *w, resp, self.max_line_bytes, buf) {
            Err(TransportError::FrameTooLarge(limit)) => {
                let fallback = Response::err(
                    ErrorCode::Internal,
                    format!("response exceeds {limit} byte limit"),
                )
                .with_id(resp.id);
                write_frame(&mut *w, &fallback)
            }
            other => other,
        };
        if res.is_err() {
            self.mark_closed();
        }
        res
    }
}

#[cfg(unix)]
fn is_unix_peer_disconnected(stream: &UnixStream) -> bool {
    use std::os::unix::io::AsRawFd;

    let mut pfd = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    if unsafe { libc::poll(&raw mut pfd, 1, 0) } <= 0 {
        return false;
    }
    if pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) != 0 {
        return true;
    }
    // On Linux an empty peek also means SHUT_WR, which still permits replies.
    #[cfg(not(target_os = "macos"))]
    return false;
    #[cfg(target_os = "macos")]
    {
        // Darwin may report EOF as readability alone. Peek without consuming
        // a queued request or blocking if a concurrent reader drained it.
        if pfd.revents & libc::POLLIN == 0 {
            return false;
        }
        let mut byte = 0u8;
        let n = unsafe {
            libc::recv(
                pfd.fd,
                (&raw mut byte).cast(),
                1,
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        n == 0
    }
}
