//! Local `tieline` NDJSON server, cooperative cancellation, and streaming `EventSender`.

use std::collections::HashMap;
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
use super::framing::{read_bounded_line, write_bounded_frame, write_frame};
use super::{DEFAULT_MAX_CONCURRENT_CLIENTS, DEFAULT_MAX_LINE_BYTES, PeerCred, TransportError};

#[cfg(any(unix, windows))]
pub(super) type InFlightMap = Mutex<HashMap<(Option<u32>, u64), Vec<CancelToken>>>;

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
    active_cancel: Arc<Mutex<CancelToken>>,
    max_line_bytes: usize,
    #[cfg(unix)]
    peer_stream: Option<(Duration, Arc<UnixStream>)>,
}

impl EventSender {
    #[cfg(windows)]
    pub(super) fn new<W: Write + Send + 'static>(writer: W, max_line_bytes: usize) -> Self {
        Self {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::new(Mutex::new(CancelToken::default())),
            max_line_bytes,
        }
    }

    #[cfg(unix)]
    pub(super) fn new_unix(
        writer: UnixStream,
        io_timeout: Duration,
        max_line_bytes: usize,
    ) -> io::Result<Self> {
        let peer_stream = Arc::new(writer.try_clone()?);
        Ok(Self {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::new(Mutex::new(CancelToken::default())),
            max_line_bytes,
            peer_stream: Some((io_timeout, peer_stream)),
        })
    }

    /// Returns `true` once the client session has disconnected or closed.
    pub fn is_closed(&self) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return true;
        }
        #[cfg(unix)]
        if let Some((_, ref stream)) = self.peer_stream
            && is_unix_peer_disconnected(stream)
        {
            self.mark_closed();
            return true;
        }
        false
    }

    /// Returns `true` if the current in-flight request was cancelled (`op: "cancel"`) or closed.
    pub fn is_cancelled(&self) -> bool {
        self.is_closed() || self.active_cancel.lock().is_ok_and(|t| t.is_cancelled())
    }

    /// Returns a cloneable [`CancelToken`] for the current in-flight request.
    pub fn cancel_token(&self) -> CancelToken {
        self.active_cancel
            .lock()
            .map(|t| t.clone())
            .unwrap_or_default()
    }

    fn set_cancel_token(&self, token: CancelToken) {
        if let Ok(mut slot) = self.active_cancel.lock() {
            *slot = token;
        }
    }

    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn disconnect(&self) {
        self.mark_closed();
        #[cfg(unix)]
        if let Some((_, stream)) = &self.peer_stream {
            let _ = stream.shutdown(std::net::Shutdown::Both);
        }
    }

    pub(crate) fn same_session(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.writer, &other.writer)
    }

    /// Pushes a single NDJSON [`Event`] frame to the connected client.
    pub fn send(&self, event: &Event) -> Result<(), TransportError> {
        self.send_inner(event, None)
    }

    /// Pushes a single NDJSON [`Event`] frame with a bounded write timeout (Unix sockets),
    /// preventing slow or stalled consumers from blocking fan-out publishers.
    pub fn send_timeout(&self, event: &Event, timeout: Duration) -> Result<(), TransportError> {
        self.send_inner(event, Some(timeout))
    }

    fn send_inner(&self, event: &Event, timeout: Option<Duration>) -> Result<(), TransportError> {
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
        if let (Some(override_dur), Some((_, stream))) = (timeout, &self.peer_stream) {
            let _ = stream.set_write_timeout(Some(override_dur));
        }
        #[cfg(not(unix))]
        let _ = timeout;
        let res = write_bounded_frame(&mut *w, event, self.max_line_bytes);
        #[cfg(unix)]
        if let (Some(_), Some((default_dur, stream))) = (timeout, &self.peer_stream) {
            let _ = stream.set_write_timeout(Some(*default_dur));
        }
        if matches!(res, Err(TransportError::Io(_) | TransportError::Serde(_))) {
            self.mark_closed();
        }
        res
    }

    fn send_response(&self, resp: &Response) -> Result<(), TransportError> {
        let mut w = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = match write_bounded_frame(&mut *w, resp, self.max_line_bytes) {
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

        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_bg = Arc::clone(&shutdown);
        let active_clients = Arc::new(AtomicUsize::new(0));
        let in_flight: Arc<InFlightMap> = Arc::new(Mutex::new(HashMap::new()));
        let event_bus = config.event_bus.clone();
        let bus_bg = event_bus.clone();
        let handler = Arc::new(handler);
        let max_clients = config.max_concurrent_clients.max(1);
        let max_line = config.max_line_bytes.max(1024);
        let io_timeout = config.io_timeout;

        thread::Builder::new()
            .name("tieline-accept".to_owned())
            .spawn(move || {
                // Blocking `accept()` = 0 wakeups / 0% CPU when idle; `Drop` wakes it cleanly.
                for incoming in listener.incoming() {
                    if shutdown_bg.load(Ordering::Acquire) {
                        break;
                    }
                    let mut stream = match incoming {
                        Ok(s) => s,
                        Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                        Err(_) => {
                            if shutdown_bg.load(Ordering::Acquire) {
                                break;
                            }
                            continue;
                        }
                    };
                    if shutdown_bg.load(Ordering::Acquire) {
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
                    let prev = active_clients.fetch_add(1, Ordering::AcqRel);
                    if prev >= max_clients {
                        active_clients.fetch_sub(1, Ordering::AcqRel);
                        let _ = write_frame(
                            &mut stream,
                            &Response::err(ErrorCode::Busy, "too many concurrent clients"),
                        );
                        continue;
                    }
                    let h = Arc::clone(&handler);
                    let slot = ClientSlotGuard::new(Arc::clone(&active_clients));
                    let reg = Arc::clone(&in_flight);
                    let bus_conn = bus_bg.clone();
                    let stop_conn = Arc::clone(&shutdown_bg);
                    let _ = thread::Builder::new()
                        .name("tieline-client".to_owned())
                        .spawn(move || {
                            let _slot = slot;
                            handle_connection(
                                stream,
                                peer,
                                h.as_ref(),
                                &reg,
                                bus_conn.as_ref(),
                                &stop_conn,
                                max_line,
                                io_timeout,
                            );
                        });
                }
            })?;

        Ok(Self {
            socket_path: config.socket_path,
            latest_symlink: config.latest_symlink,
            shutdown,
            managed_bus: false,
            event_bus,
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
pub(super) struct ClientSlotGuard(Arc<AtomicUsize>);

#[cfg(any(unix, windows))]
impl ClientSlotGuard {
    pub(super) fn new(counter: Arc<AtomicUsize>) -> Self {
        Self(counter)
    }
}

#[cfg(any(unix, windows))]
impl Drop for ClientSlotGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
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
        events: 0,
        revents: 0,
    };
    let rc = unsafe { libc::poll(&raw mut pfd, 1, 0) };
    rc > 0 && (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
}

#[cfg(any(unix, windows))]
struct CancelGuard<'a> {
    in_flight: &'a InFlightMap,
    key: Option<(Option<u32>, u64)>,
    token: CancelToken,
}

#[cfg(any(unix, windows))]
impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key
            && let Ok(mut map) = self.in_flight.lock()
            && let Some(list) = map.get_mut(&key)
        {
            list.retain(|t| !Arc::ptr_eq(&t.flag, &self.token.flag));
            if list.is_empty() {
                map.remove(&key);
            }
        }
    }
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

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
fn handle_connection<F>(
    stream: UnixStream,
    peer: PeerCred,
    handler: &F,
    in_flight: &InFlightMap,
    event_bus: Option<&EventBus>,
    shutdown: &AtomicBool,
    max_line: usize,
    io_timeout: Duration,
) where
    F: Fn(Request, PeerCred, &EventSender) -> Response,
{
    let _ = stream.set_read_timeout(Some(io_timeout));
    let _ = stream.set_write_timeout(Some(io_timeout));
    let Ok(writer_stream) = stream.try_clone() else {
        return;
    };
    let Ok(events) = EventSender::new_unix(writer_stream, io_timeout, max_line) else {
        return;
    };
    let mut reader = BufReader::new(stream);
    handle_stream_loop(
        &mut reader,
        &events,
        peer,
        handler,
        in_flight,
        event_bus,
        shutdown,
        max_line,
    );
}

#[cfg(any(unix, windows))]
fn handle_cancel_request(req: &Request, peer: PeerCred, in_flight: &InFlightMap) -> Response {
    let target = req
        .params
        .get("target_id")
        .and_then(serde_json::Value::as_u64);
    let cancelled = target
        .and_then(|tid| in_flight.lock().ok()?.get(&(peer.pid, tid)).cloned())
        .map(|tokens| {
            for tok in &tokens {
                tok.cancel();
            }
            !tokens.is_empty()
        })
        .unwrap_or(false);
    Response::ok(serde_json::json!({
        "cancelled": cancelled,
        "target_id": target,
    }))
    .with_id(req.id)
}

#[cfg(any(unix, windows))]
fn subscribe(
    req: &Request,
    peer: PeerCred,
    events: &EventSender,
    bus: &EventBus,
) -> Result<(), TransportError> {
    if let Err(reason) = bus.authorize_subscribe(req, peer) {
        return events.send_response(&Response::err(ErrorCode::Denied, reason).with_id(req.id));
    }
    let topics = match req.params.get("topics") {
        None => Vec::new(),
        Some(value) => match serde_json::from_value::<Vec<String>>(value.clone()) {
            Ok(t) => t,
            Err(_) => {
                return events.send_response(
                    &Response::err(ErrorCode::InvalidRequest, "expected string topics")
                        .with_id(req.id),
                );
            }
        },
    };
    // Lock before registration so even an immediate live publish follows replay.
    let mut writer = events
        .writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (response, replay) = bus
        .register(events, topics, req, peer)
        .unwrap_or_else(|err| (err, vec![]));
    let result = (|| {
        write_bounded_frame(
            &mut *writer,
            &response.with_id(req.id),
            events.max_line_bytes,
        )?;
        // Bound the time a live publisher can spend waiting for a slow replay.
        let started = std::time::Instant::now();
        let budget = bus.publish_timeout();
        for event in replay {
            if events.is_closed()
                || bus.authorize_subscribe(req, peer).is_err()
                || !bus.visible(peer, req, &event)
            {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
            }
            let remaining = budget.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(io::Error::from(io::ErrorKind::TimedOut).into());
            }
            #[cfg(unix)]
            if let Some((_, stream)) = &events.peer_stream {
                stream.set_write_timeout(Some(remaining))?;
            }
            write_bounded_frame(&mut *writer, &*event, events.max_line_bytes)?;
        }
        #[cfg(unix)]
        if let Some((timeout, stream)) = &events.peer_stream {
            stream.set_write_timeout(Some(*timeout))?;
        }
        Ok(())
    })();
    // Invalidate the sender before releasing the writer to queued live events.
    if result.is_err() {
        events.disconnect();
    }
    result
}

#[cfg(any(unix, windows))]
fn unsubscribe(req: &Request, events: &EventSender, bus: &EventBus) -> Response {
    let removed = match req
        .params
        .get("subscription_id")
        .and_then(serde_json::Value::as_u64)
    {
        Some(id) => usize::from(bus.unsubscribe_for_sender(events, id)),
        None => bus.unsubscribe_sender(events),
    };
    Response::ok(serde_json::json!({ "removed": removed })).with_id(req.id)
}

#[cfg(any(unix, windows))]
#[allow(clippy::too_many_arguments)]
pub(super) fn handle_stream_loop<R, F>(
    reader: &mut BufReader<R>,
    events: &EventSender,
    peer: PeerCred,
    handler: &F,
    in_flight: &InFlightMap,
    event_bus: Option<&EventBus>,
    shutdown: &AtomicBool,
    max_line: usize,
) where
    R: io::Read,
    F: Fn(Request, PeerCred, &EventSender) -> Response,
{
    let _cleanup = SessionCleanupGuard { events, event_bus };
    loop {
        match read_bounded_line(reader, max_line) {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                let resp = match serde_json::from_str::<Request>(&line) {
                    Ok(req) if req.op == "cancel" => handle_cancel_request(&req, peer, in_flight),
                    Ok(req) => {
                        if let Some(bus) = event_bus
                            && req.op == "subscribe"
                        {
                            if subscribe(&req, peer, events, bus).is_err() {
                                break;
                            }
                            continue;
                        } else if let Some(bus) = event_bus
                            && req.op == "unsubscribe"
                        {
                            unsubscribe(&req, events, bus)
                        } else {
                            let req_id = req.id;
                            let token = CancelToken::default();
                            events.set_cancel_token(token.clone());
                            let key = req_id.map(|id| (peer.pid, id));
                            if let Some(k) = key
                                && let Ok(mut map) = in_flight.lock()
                            {
                                map.entry(k).or_default().push(token.clone());
                            }
                            let _guard = CancelGuard {
                                in_flight,
                                key,
                                token,
                            };
                            match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                handler(req, peer, events)
                            })) {
                                Ok(r) => r.with_id(req_id),
                                Err(_) => Response::err(ErrorCode::Internal, "handler panicked")
                                    .with_id(req_id),
                            }
                        }
                    }
                    Err(e) => {
                        Response::err(ErrorCode::InvalidRequest, format!("invalid json: {e}"))
                    }
                };
                if events.send_response(&resp).is_err() {
                    break;
                }
            }
            Ok(None) => break,
            Err(TransportError::FrameTooLarge(limit)) => {
                let _ = events.send_response(&Response::err(
                    ErrorCode::InvalidRequest,
                    format!("request exceeds {limit} byte limit"),
                ));
                break;
            }
            Err(TransportError::Io(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) && !shutdown.load(Ordering::Acquire)
                    && !events.is_closed()
                    && event_bus.is_some_and(|bus| bus.has_active_for(events)) =>
            {
                continue;
            }
            Err(_) => break,
        }
    }
}
