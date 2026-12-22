use super::*;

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
            timeout: crate::transport::DEFAULT_CLIENT_TIMEOUT,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Overrides the per-call read/write timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Overrides the maximum NDJSON line length sent or received (minimum 1024 bytes).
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
        let socket = crate::transport::unix::connect(&self.socket_path, self.timeout)?;
        Ok(self.session(Stream {
            socket,
            deadline: None,
        }))
    }

    #[cfg(all(unix, test))]
    pub(super) fn session_from_stream(
        &self,
        stream: UnixStream,
    ) -> Result<Session, TransportError> {
        stream.set_nonblocking(true)?;
        Ok(self.session(Stream {
            socket: stream,
            deadline: None,
        }))
    }

    /// Opens a persistent session to a Windows Named Pipe.
    #[cfg(windows)]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        let socket = crate::transport::windows::Pipe::open(&self.socket_path, self.timeout)?;
        Ok(self.session(Stream {
            socket: Some(socket),
            deadline: None,
        }))
    }

    #[cfg(any(unix, windows))]
    fn session(&self, stream: Stream) -> Session {
        Session {
            reader: BufReader::new(stream),
            invalid: false,
            last_frame_bytes: 0,
            scratch: Vec::new(),
            max_line_bytes: self.max_line_bytes,
            io_timeout: self.timeout.min(MAX_CALL_TIMEOUT),
        }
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
                session.reader.get_mut().deadline = None;
                while let Some(ev) = session.next_event()? {
                    let seq = ev.seq.ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "missing sequence")
                    })?;
                    if seq <= cursor || (seq <= sub.head) != (remaining > 0) {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "invalid event sequence",
                        )
                        .into());
                    }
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
        let start = Instant::now();
        let mut session = self.connect_session()?;
        let left = self
            .timeout
            .min(MAX_CALL_TIMEOUT)
            .saturating_sub(start.elapsed());
        session.call_with_events(req, left, |_| {})
    }

    /// Fetch all pages of a `describe` request on one connection under one
    /// deadline. Use [`Self::call`] for individual wire pages.
    pub fn describe(&self, req: &Request) -> Result<Response, TransportError> {
        let deadline = Instant::now() + self.timeout.min(MAX_CALL_TIMEOUT);
        self.connect_session()?.describe_until(req, deadline)
    }

    /// Sends a built-in `"cancel"` request for an in-flight operation `target_id` on the server.
    pub fn cancel(&self, target_id: u64) -> Result<Response, TransportError> {
        self.call(&Request::cancel(target_id))
    }
}
