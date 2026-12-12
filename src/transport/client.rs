//! Synchronous, zero-runtime `Client` and persistent `Session` over local IPC.

use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::net::UnixStream;

use crate::protocol::{Event, Request, Response, StreamFrame};

use super::framing::{read_bounded_line, write_frame};
use super::{DEFAULT_MAX_LINE_BYTES, TransportError};

/// Persistent local `skald` session keeping a single IPC stream open across multiple calls
/// and asynchronous push [`Event`] frames.
pub struct Session {
    reader: BufReader<Box<dyn io::Read + Send>>,
    writer: Box<dyn Write + Send>,
    max_line_bytes: usize,
}

impl Session {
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

    /// Sends a request and waits for its matching [`Response`] (skipping interleaved push events).
    pub fn call(&mut self, req: &Request) -> Result<Response, TransportError> {
        write_frame(&mut self.writer, req)?;
        loop {
            match self.read_frame()? {
                Some(StreamFrame::Response(resp)) => return Ok(resp),
                Some(StreamFrame::Event(_)) => continue,
                None => {
                    return Err(TransportError::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "server closed connection without response",
                    )));
                }
            }
        }
    }
}

/// Synchronous, zero-runtime `skald` client over a local Unix socket or Windows Named Pipe.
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
        Ok(Session {
            reader: BufReader::new(Box::new(stream)),
            writer: Box::new(writer),
            max_line_bytes: self.max_line_bytes,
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
        })
    }

    /// Unsupported on platforms without Unix sockets or Windows Named Pipes.
    #[cfg(not(any(unix, windows)))]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        Err(TransportError::UnsupportedPlatform)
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
