//! Local `tieline` NDJSON server, cooperative cancellation, and streaming `EventSender`.

use std::io::{self, BufReader, Write};
use std::path::{Path, PathBuf};
#[cfg(any(unix, windows))]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(unix)]
use std::thread;
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};

use crate::protocol::{ErrorCode, Event, Request, Response};
use crate::pubsub::EventBus;

#[cfg(unix)]
use super::discovery::verify_peer_credentials;
use super::framing::{self, write_bounded_frame, write_frame};
use super::{DEFAULT_MAX_CONCURRENT_CLIENTS, DEFAULT_MAX_LINE_BYTES, PeerCred, TransportError};

/// Cooperative cancellation handle for in-flight blocking requests (e.g. `wait`).
#[derive(Clone, Default)]
pub struct CancelToken {
    flag: Arc<AtomicBool>,
}

impl CancelToken {
    /// Marks the associated operation as cancelled.
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }

    /// Returns `true` once [`Self::cancel`] has been called.
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

/// Thread-safe handle allowing a streaming `tieline` server to push asynchronous [`Event`] frames
/// onto a connected client's persistent session and observe disconnect or cancellation.
#[derive(Clone)]
pub struct EventSender {
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
    closed: Arc<AtomicBool>,
    active_cancel: Arc<cancellation::Active>,
    max_line_bytes: usize,
    #[cfg(unix)]
    peer_stream: Arc<UnixStream>,
    #[cfg(unix)]
    io_timeout: Duration,
}

impl EventSender {
    #[cfg(windows)]
    pub(super) fn new<W: Write + Send + 'static>(writer: W, max_line_bytes: usize) -> Self {
        Self {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::default(),
            max_line_bytes,
        }
    }

    #[cfg(unix)]
    pub(super) fn new_unix(
        writer: super::unix::SharedStream,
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
        self.active_cancel.token()
    }

    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn disconnect(&self) {
        self.mark_closed();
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
        self.send_inner(event, None, None)
    }

    /// Pushes a single NDJSON [`Event`] frame with a bounded write timeout (Unix sockets),
    /// preventing slow or stalled consumers from blocking fan-out publishers.
    pub fn send_timeout(&self, event: &Event, timeout: Duration) -> Result<(), TransportError> {
        self.send_inner(event, Some(timeout), None)
    }

    pub(crate) fn send_published(
        &self,
        event: &Event,
        timeout: Duration,
        encoded: Option<&std::sync::OnceLock<Vec<u8>>>,
    ) -> Result<(), TransportError> {
        self.send_inner(event, Some(timeout), encoded)
    }

    fn send_inner(
        &self,
        event: &Event,
        timeout: Option<Duration>,
        encoded: Option<&std::sync::OnceLock<Vec<u8>>>,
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
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
        #[cfg(unix)]
        if let Some(override_dur) = timeout {
            let _ = self.peer_stream.set_write_timeout(Some(override_dur));
        }
        #[cfg(not(unix))]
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
        #[cfg(unix)]
        if timeout.is_some() {
            let _ = self.peer_stream.set_write_timeout(Some(self.io_timeout));
        }
        if matches!(res, Err(TransportError::Io(_) | TransportError::Serde(_))) {
            self.mark_closed();
        }
        res
    }

    fn send_response(&self, resp: &Response) -> Result<(), TransportError> {
        self.send_response_using(resp, &mut Vec::new())
    }

    fn send_response_using(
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

/// Configuration for binding a `tieline` local server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    /// Filesystem path of the Unix socket or Windows Named Pipe.
    pub socket_path: PathBuf,
    /// Optional atomic symlink updated to point to `socket_path` (Unix only).
    pub latest_symlink: Option<PathBuf>,
    /// Maximum concurrent client worker threads allowed.
    pub max_concurrent_clients: usize,
    /// Maximum NDJSON request line length in bytes.
    pub max_line_bytes: usize,
    /// Per-connection read/write timeout.
    pub io_timeout: Duration,
    /// Optional pub-sub [`EventBus`] enabling built-in `"subscribe"` / `"unsubscribe"` ops.
    pub event_bus: Option<EventBus>,
}

impl ServerConfig {
    /// Transport capabilities for a describe handler. Add operation-specific
    /// features only for handlers that implement them.
    pub fn capabilities(&self) -> crate::Capabilities {
        crate::Capabilities {
            subscriptions: self.event_bus.is_some(),
            replay: self
                .event_bus
                .as_ref()
                .is_some_and(EventBus::supports_replay),
            cancellation: true,
            max_frame_bytes: Some(self.max_line_bytes.max(1024)),
            ..Default::default()
        }
    }

    /// Creates a server configuration with hardened defaults.
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            latest_symlink: None,
            max_concurrent_clients: DEFAULT_MAX_CONCURRENT_CLIENTS,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            io_timeout: Duration::from_secs(35),
            event_bus: None,
        }
    }

    /// Configures an atomic `latest` symlink pointing to `socket_path`.
    pub fn with_latest_symlink(mut self, path: impl Into<PathBuf>) -> Self {
        self.latest_symlink = Some(path.into());
        self
    }

    /// Attaches an [`EventBus`] so clients can subscribe to server-pushed topic events.
    pub fn with_event_bus(mut self, bus: EventBus) -> Self {
        self.event_bus = Some(bus);
        self
    }
}

/// Running local `tieline` NDJSON server. Cleans up its socket file cleanly on [`Drop`].
pub struct Server {
    pub(super) socket_path: PathBuf,
    #[cfg(unix)]
    pub(super) latest_symlink: Option<PathBuf>,
    pub(super) shutdown: Arc<AtomicBool>,
    pub(super) event_bus: Option<EventBus>,
    pub(crate) managed_bus: bool,
}

impl Server {
    /// Returns the bound socket or Named Pipe path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    /// Returns the attached [`EventBus`], if configured via [`ServerConfig::with_event_bus`].
    pub fn event_bus(&self) -> Option<&EventBus> {
        if self.managed_bus {
            None
        } else {
            self.event_bus.as_ref()
        }
    }

    /// Re-evaluate the authorization hook and disconnect revoked subscribers now.
    pub fn revoke_unauthorized(&self) -> usize {
        self.event_bus
            .as_ref()
            .map_or(0, EventBus::revoke_unauthorized)
    }

    /// Binds a local `tieline` server with a simple `Request -> Response` handler.
    pub fn bind<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request) -> Response + Send + Sync + 'static,
    {
        Self::bind_with_peer(config, move |req, _peer| handler(req))
    }

    /// Binds a local `tieline` server whose handler also receives kernel-verified [`PeerCred`].
    pub fn bind_with_peer<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred) -> Response + Send + Sync + 'static,
    {
        Self::bind_streaming(config, move |req, peer, _events| handler(req, peer))
    }

    /// Binds a local `tieline` server whose handler receives an [`EventSender`] for push streaming
    /// and cooperative cancellation.
    #[cfg(unix)]
    pub fn bind_streaming<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        let listener = bind_unix_listener(&config)?;

        let clients = Connections::new(&config, handler);
        let shutdown = clients.shutdown.clone();
        thread::Builder::new()
            .name("tieline-accept".to_owned())
            .spawn(move || {
                // Blocking `accept()` = 0 wakeups / 0% CPU when idle; `Drop` wakes it cleanly.
                for incoming in listener.incoming() {
                    if clients.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    let mut stream = match incoming {
                        Ok(s) => s,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(err) => {
                            if clients.shutdown.load(Ordering::Acquire) {
                                break;
                            }
                            // Resource exhaustion makes accept fail immediately until
                            // another connection closes. Avoid spinning a CPU meanwhile.
                            if matches!(
                                err.raw_os_error(),
                                Some(libc::EMFILE | libc::ENFILE | libc::ENOMEM | libc::ENOBUFS)
                            ) {
                                thread::sleep(Duration::from_millis(25));
                            }
                            continue;
                        }
                    };
                    if clients.shutdown.load(Ordering::Acquire) {
                        break;
                    }
                    let peer = match verify_peer_credentials(&stream) {
                        Ok(p) => p,
                        Err(e) => {
                            let _ = write_frame(
                                &mut stream,
                                &Response::err(ErrorCode::Denied, e.to_string()),
                            );
                            continue;
                        }
                    };
                    clients.accept(stream, peer);
                }
            })?;

        Ok(Self {
            socket_path: config.socket_path,
            latest_symlink: config.latest_symlink,
            shutdown,
            managed_bus: false,
            event_bus: config.event_bus,
        })
    }

    /// Binds a Windows Named Pipe `tieline` server with streaming and cancellation support.
    #[cfg(windows)]
    pub fn bind_streaming<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        super::windows::bind_named_pipe(config, handler)
    }

    /// Unsupported on platforms without Unix sockets or Windows Named Pipes.
    #[cfg(not(any(unix, windows)))]
    pub fn bind_streaming<F>(_config: ServerConfig, _handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        Err(TransportError::UnsupportedPlatform)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        #[cfg(unix)]
        {
            let _ = UnixStream::connect(&self.socket_path);
            let _ = std::fs::remove_file(&self.socket_path);
            if let Some(ref sym) = self.latest_symlink
                && std::fs::read_link(sym).ok().as_deref() == Some(self.socket_path.as_path())
            {
                let _ = std::fs::remove_file(sym);
            }
        }
        #[cfg(windows)]
        {
            // Connect once to unblock a pending `ConnectNamedPipe` call in the accept loop.
            let _ = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&self.socket_path);
        }
    }
}

#[cfg(any(unix, windows))]
struct SessionCleanupGuard<'a> {
    events: &'a EventSender,
    event_bus: Option<&'a EventBus>,
}

#[cfg(any(unix, windows))]
impl Drop for SessionCleanupGuard<'_> {
    fn drop(&mut self) {
        self.events.mark_closed();
        if let Some(bus) = self.event_bus {
            bus.unsubscribe_sender(self.events);
        }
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

#[cfg(unix)]
fn bind_unix_listener(config: &ServerConfig) -> Result<UnixListener, TransportError> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    if let Some(parent) = config.socket_path.parent()
        && !parent.as_os_str().is_empty()
    {
        let existed = parent.exists();
        std::fs::create_dir_all(parent)?;
        let should_chmod = if !existed {
            true
        } else if let Ok(meta) = std::fs::metadata(parent) {
            let euid = unsafe { libc::geteuid() };
            // Avoid tightening shared/sticky directories like `/tmp` or dirs owned by another user.
            meta.uid() == euid && (meta.mode() & 0o1000) == 0
        } else {
            false
        };
        if should_chmod {
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    let _ = std::fs::remove_file(&config.socket_path);

    let listener = UnixListener::bind(&config.socket_path)?;
    if let Err(e) =
        std::fs::set_permissions(&config.socket_path, std::fs::Permissions::from_mode(0o600))
    {
        let _ = std::fs::remove_file(&config.socket_path);
        return Err(TransportError::Io(e));
    }

    if let Some(ref sym) = config.latest_symlink {
        let tmp = sym.with_extension(format!("tmp.{}", std::process::id()));
        let _ = std::fs::remove_file(&tmp);
        if std::os::unix::fs::symlink(&config.socket_path, &tmp).is_ok() {
            let _ = std::fs::rename(&tmp, sym);
        }
    }
    Ok(listener)
}

mod cancellation;
#[cfg(any(unix, windows))]
mod session;
#[cfg(any(unix, windows))]
pub(super) use session::Connections;
