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
        Ok(self.session_from_stream(UnixStream::connect(&self.socket_path)?))
    }

    #[cfg(unix)]
    pub(super) fn session_from_stream(&self, stream: UnixStream) -> Session {
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));
        let stream = crate::transport::unix::SharedStream(stream.into());
        let writer = stream.clone();
        let timeout_stream = stream.0.clone();
        let set_read_timeout: TimeoutSetter =
            Box::new(move |dur| timeout_stream.set_read_timeout(dur));
        Session {
            last_frame_bytes: 0,
            scratch: Vec::new(),
            reader: BufReader::new(Box::new(stream)),
            writer: Box::new(writer),
            max_line_bytes: self.max_line_bytes,
            io_timeout: self.timeout,
            set_read_timeout: Some(set_read_timeout),
        }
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
            last_frame_bytes: 0,
            scratch: Vec::new(),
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
