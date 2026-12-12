//! Secure local Unix-socket NDJSON transport for `skald` servers and clients.
//!
//! Enforces `0700` socket directories, `0600` socket permissions (fail-closed), kernel-level
//! peer UID/PID verification (`SO_PEERCRED` / `getpeereid`), bounded frame reads, bounded
//! worker concurrency, persistent client sessions, and multi-tool service discovery.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};

use crate::protocol::{ErrorCode, Event, Request, Response, StreamFrame};

/// Default maximum NDJSON line size (256 KiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 256 * 1024;
/// Default maximum concurrent client connections.
pub const DEFAULT_MAX_CONCURRENT_CLIENTS: usize = 16;

/// Kernel-verified identity of a connected local Unix socket peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerCred {
    pub uid: u32,
    pub pid: Option<u32>,
}

/// Discovered live `skald` service endpoint in the standard runtime directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceEndpoint {
    pub tool: String,
    pub pid: Option<u32>,
    pub socket_path: PathBuf,
}

#[derive(Debug)]
pub enum TransportError {
    Io(io::Error),
    Serde(serde_json::Error),
    FrameTooLarge(usize),
    PeerUnauthorized { peer_uid: u32, expected_uid: u32 },
    UnsupportedPlatform,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::Serde(e) => write!(f, "json error: {e}"),
            Self::FrameTooLarge(limit) => write!(f, "frame exceeds {limit} byte limit"),
            Self::PeerUnauthorized {
                peer_uid,
                expected_uid,
            } => write!(
                f,
                "peer uid {peer_uid} does not match expected uid {expected_uid}"
            ),
            Self::UnsupportedPlatform => write!(f, "unix sockets are unsupported on this platform"),
        }
    }
}

impl std::error::Error for TransportError {}

impl From<io::Error> for TransportError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for TransportError {
    fn from(e: serde_json::Error) -> Self {
        Self::Serde(e)
    }
}

/// Verifies that the connected Unix socket peer belongs to the current effective user
/// and returns its kernel-verified UID and PID (when available on the OS).
#[cfg(unix)]
pub fn verify_peer_credentials(stream: &UnixStream) -> Result<PeerCred, TransportError> {
    use std::os::unix::io::AsRawFd;

    let expected_uid = unsafe { libc::geteuid() };

    #[cfg(target_os = "linux")]
    let cred = {
        let mut ucred = libc::ucred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut ucred).cast::<libc::c_void>(),
                &raw mut len,
            )
        };
        if rc != 0 {
            return Err(TransportError::Io(io::Error::last_os_error()));
        }
        PeerCred {
            uid: ucred.uid,
            pid: (ucred.pid > 0).then_some(ucred.pid as u32),
        }
    };

    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    let cred = {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &raw mut euid, &raw mut egid) };
        if rc != 0 {
            return Err(TransportError::Io(io::Error::last_os_error()));
        }
        PeerCred {
            uid: euid,
            pid: None,
        }
    };

    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )))]
    let cred = PeerCred {
        uid: expected_uid,
        pid: None,
    };

    if cred.uid != expected_uid {
        return Err(TransportError::PeerUnauthorized {
            peer_uid: cred.uid,
            expected_uid,
        });
    }
    Ok(cred)
}

/// Standard shared runtime directory for `skald` service discovery (`$XDG_RUNTIME_DIR/skald`).
pub fn skald_runtime_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(xdg).join("skald");
    }
    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0u32;
    std::env::temp_dir().join(format!("skald-{uid}"))
}

/// Discovers live `skald` services registered in the standard runtime directory.
pub fn discover_services() -> Vec<ServiceEndpoint> {
    discover_services_in(&skald_runtime_dir())
}

/// Discovers live `skald` services registered inside `dir` (filtering out stale dead sockets).
pub fn discover_services_in(dir: &Path) -> Vec<ServiceEndpoint> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".sock") else {
            continue;
        };
        if stem == "latest" {
            continue;
        }
        let (tool, pid) = match stem.rsplit_once('-') {
            Some((t, p)) if !t.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
                (t.to_owned(), p.parse::<u32>().ok())
            }
            _ => (stem.to_owned(), None),
        };
        #[cfg(unix)]
        {
            if let Some(p) = pid {
                // Zero-connect kernel PID liveness check avoids waking server accept/worker threads.
                let alive = unsafe { libc::kill(p as libc::pid_t, 0) } == 0
                    || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
                if !alive {
                    continue;
                }
            } else if UnixStream::connect(&path).is_err() {
                continue;
            }
        }
        out.push(ServiceEndpoint {
            tool,
            pid,
            socket_path: path,
        });
    }
    out.sort_by(|a, b| a.tool.cmp(&b.tool).then(a.pid.cmp(&b.pid)));
    out
}

/// Reads a single `\n`-terminated UTF-8 line from `reader` without ever buffering more than
/// `max_bytes` bytes (protects against OOM from malicious/buggy peers).
pub fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>, TransportError> {
    let mut buf = Vec::new();
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(nl) = available.iter().position(|&b| b == b'\n') {
            if buf.len() + nl > max_bytes {
                return Err(TransportError::FrameTooLarge(max_bytes));
            }
            buf.extend_from_slice(&available[..nl]);
            reader.consume(nl + 1);
            break;
        }
        if buf.len() + available.len() > max_bytes {
            return Err(TransportError::FrameTooLarge(max_bytes));
        }
        buf.extend_from_slice(available);
        let len = available.len();
        reader.consume(len);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    Ok(Some(String::from_utf8_lossy(&buf).into_owned()))
}

/// Writes a serialized NDJSON response/request frame followed by `\n` in a single write syscall.
pub fn write_frame<W: Write, T: serde::Serialize>(
    writer: &mut W,
    value: &T,
) -> Result<(), TransportError> {
    let mut json = serde_json::to_string(value)?;
    json.push('\n');
    writer.write_all(json.as_bytes())?;
    writer.flush()?;
    Ok(())
}

/// Resolves a socket path from an environment variable or fallback path.
pub fn resolve_socket_path(env_var: &str, fallback: Option<PathBuf>) -> Option<PathBuf> {
    if let Some(p) = std::env::var_os(env_var).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(p));
    }
    fallback
}

/// Returns the canonical Windows Named Pipe path for a `skald` tool instance.
pub fn skald_pipe_path(tool: &str, pid: u32) -> PathBuf {
    PathBuf::from(format!(r"\\.\pipe\skald-{tool}-{pid}"))
}

/// Cooperative cancellation handle for in-flight blocking requests (e.g. `wait`).
#[derive(Clone, Default)]
pub struct CancelToken {
    flag: Arc<AtomicBool>,
}

impl CancelToken {
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
    }

    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire)
    }
}

/// Thread-safe handle allowing a streaming `skald` server to push asynchronous `Event` frames
/// onto a connected client's persistent `Session`, and to observe client disconnect or explicit
/// `cancel` requests for the currently running operation.
#[derive(Clone)]
pub struct EventSender {
    writer: Arc<Mutex<Box<dyn Write + Send>>>,
    closed: Arc<AtomicBool>,
    active_cancel: Arc<Mutex<CancelToken>>,
}

impl EventSender {
    fn new<W: Write + Send + 'static>(writer: W) -> Self {
        Self {
            writer: Arc::new(Mutex::new(Box::new(writer))),
            closed: Arc::new(AtomicBool::new(false)),
            active_cancel: Arc::new(Mutex::new(CancelToken::default())),
        }
    }

    /// Returns `true` once the client session has disconnected or closed.
    /// Background publisher threads should check this to exit cleanly without leaking.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Returns `true` if the current in-flight request was explicitly cancelled (`op: "cancel"`)
    /// OR the client disconnected.
    pub fn is_cancelled(&self) -> bool {
        self.is_closed() || self.active_cancel.lock().is_ok_and(|t| t.is_cancelled())
    }

    /// Returns a cloneable `CancelToken` for the current in-flight request.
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

    /// Pushes a single NDJSON `Event` frame to the connected client.
    pub fn send(&self, event: &Event) -> Result<(), TransportError> {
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
        let res = write_frame(&mut *w, event);
        if res.is_err() {
            self.mark_closed();
        }
        res
    }

    fn send_response(&self, resp: &Response) -> Result<(), TransportError> {
        let mut w = self
            .writer
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let res = write_frame(&mut *w, resp);
        if res.is_err() {
            self.mark_closed();
        }
        res
    }
}

/// Persistent local `skald` session keeping a single IPC stream open across multiple calls
/// and asynchronous push `Event` frames (Unix sockets on Linux/macOS, Named Pipes on Windows).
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

    /// Reads the next NDJSON frame (`Response` or push `Event`) from the session.
    pub fn read_frame(&mut self) -> Result<Option<StreamFrame>, TransportError> {
        let Some(line) = read_bounded_line(&mut self.reader, self.max_line_bytes)? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_str(&line)?))
    }

    /// Reads the next asynchronous push `Event` from a subscribed session.
    pub fn read_event(&mut self) -> Result<Option<Event>, TransportError> {
        loop {
            match self.read_frame()? {
                Some(StreamFrame::Event(ev)) => return Ok(Some(ev)),
                Some(StreamFrame::Response(_)) => continue,
                None => return Ok(None),
            }
        }
    }

    /// Sends a request and waits for its matching `Response` (skipping any interleaved push events).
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

/// Synchronous, zero-runtime `skald` client over a local Unix socket.
pub struct Client {
    socket_path: PathBuf,
    timeout: Duration,
    max_line_bytes: usize,
}

impl Client {
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            timeout: Duration::from_secs(30),
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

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

    #[cfg(not(any(unix, windows)))]
    pub fn connect_session(&self) -> Result<Session, TransportError> {
        Err(TransportError::UnsupportedPlatform)
    }

    pub fn call(&self, req: &Request) -> Result<Response, TransportError> {
        let mut session = self.connect_session()?;
        session.call(req)
    }

    /// Sends a built-in `"cancel"` request for an in-flight operation `target_id` on the server
    /// (safe to call from another thread while a `Session` is blocked in `wait`).
    pub fn cancel(&self, target_id: u64) -> Result<Response, TransportError> {
        self.call(&Request::cancel(target_id))
    }
}

/// Configuration for binding a `skald` local server.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub socket_path: PathBuf,
    pub latest_symlink: Option<PathBuf>,
    pub max_concurrent_clients: usize,
    pub max_line_bytes: usize,
    pub io_timeout: Duration,
}

impl ServerConfig {
    pub fn new(socket_path: impl Into<PathBuf>) -> Self {
        Self {
            socket_path: socket_path.into(),
            latest_symlink: None,
            max_concurrent_clients: DEFAULT_MAX_CONCURRENT_CLIENTS,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            io_timeout: Duration::from_secs(35),
        }
    }

    pub fn with_latest_symlink(mut self, path: impl Into<PathBuf>) -> Self {
        self.latest_symlink = Some(path.into());
        self
    }
}

/// Running local `skald` NDJSON server. Cleans up its socket file cleanly on `Drop`.
pub struct Server {
    socket_path: PathBuf,
    latest_symlink: Option<PathBuf>,
    shutdown: Arc<AtomicBool>,
}

impl Server {
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    pub fn bind<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request) -> Response + Send + Sync + 'static,
    {
        Self::bind_with_peer(config, move |req, _peer| handler(req))
    }

    pub fn bind_with_peer<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred) -> Response + Send + Sync + 'static,
    {
        Self::bind_streaming(config, move |req, peer, _events| handler(req, peer))
    }

    /// Binds a `skald` server whose handler receives an `EventSender` capable of pushing
    /// asynchronous `Event` frames onto subscribed persistent client sessions.
    #[cfg(unix)]
    pub fn bind_streaming<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        use std::os::unix::fs::PermissionsExt;

        if let Some(parent) = config.socket_path.parent() {
            std::fs::create_dir_all(parent)?;
            std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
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

        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_bg = Arc::clone(&shutdown);
        let active_clients = Arc::new(AtomicUsize::new(0));
        let in_flight: Arc<InFlightMap> = Arc::new(Mutex::new(HashMap::new()));
        let handler = Arc::new(handler);
        let max_clients = config.max_concurrent_clients.max(1);
        let max_line = config.max_line_bytes.max(1024);
        let io_timeout = config.io_timeout;

        thread::Builder::new()
            .name("skald-accept".to_owned())
            .spawn(move || {
                // Blocking `accept()` = 0 wakeups / 0% CPU when idle; `Drop` wakes it via self-connect.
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
                    let counter = Arc::clone(&active_clients);
                    let reg = Arc::clone(&in_flight);
                    let _ = thread::Builder::new()
                        .name("skald-client".to_owned())
                        .spawn(move || {
                            handle_connection(stream, peer, h.as_ref(), &reg, max_line, io_timeout);
                            counter.fetch_sub(1, Ordering::AcqRel);
                        });
                }
            })?;

        Ok(Self {
            socket_path: config.socket_path,
            latest_symlink: config.latest_symlink,
            shutdown,
        })
    }

    #[cfg(windows)]
    pub fn bind_streaming<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        win_pipe::bind_named_pipe(config, handler)
    }

    #[cfg(not(any(unix, windows)))]
    pub fn bind_streaming<F>(_config: ServerConfig, _handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        Err(TransportError::UnsupportedPlatform)
    }
}

#[cfg(any(unix, windows))]
type InFlightMap = Mutex<HashMap<(Option<u32>, u64), Vec<CancelToken>>>;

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
fn handle_connection<F>(
    stream: UnixStream,
    peer: PeerCred,
    handler: &F,
    in_flight: &InFlightMap,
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
    let events = EventSender::new(writer_stream);
    let mut reader = BufReader::new(stream);
    handle_stream_loop(&mut reader, &events, peer, handler, in_flight, max_line);
}

#[cfg(any(unix, windows))]
fn handle_stream_loop<R, F>(
    reader: &mut BufReader<R>,
    events: &EventSender,
    peer: PeerCred,
    handler: &F,
    in_flight: &InFlightMap,
    max_line: usize,
) where
    R: io::Read,
    F: Fn(Request, PeerCred, &EventSender) -> Response,
{
    loop {
        match read_bounded_line(reader, max_line) {
            Ok(Some(line)) => {
                if line.trim().is_empty() {
                    continue;
                }
                let resp = match serde_json::from_str::<Request>(&line) {
                    Ok(req) if req.op == "cancel" => {
                        let req_id = req.id;
                        let target = req
                            .params
                            .get("target_id")
                            .and_then(serde_json::Value::as_u64);
                        // Scope cancellation strictly to the caller's kernel-verified PID so two
                        // distinct clients reusing `id: 1` can never cancel each other.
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
                        .with_id(req_id)
                    }
                    Ok(req) => {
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
                        handler(req, peer, events).with_id(req_id)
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
            Err(_) => break,
        }
    }
    events.mark_closed();
}

#[cfg(windows)]
mod win_pipe {
    use super::*;
    use std::ffi::OsStr;
    use std::fs::File;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::FromRawHandle;

    const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;
    const PIPE_TYPE_BYTE: u32 = 0x0000_0000;
    const PIPE_READMODE_BYTE: u32 = 0x0000_0000;
    const PIPE_WAIT: u32 = 0x0000_0000;
    const PIPE_REJECT_REMOTE_CLIENTS: u32 = 0x0000_0008;
    const PIPE_UNLIMITED_INSTANCES: u32 = 255;
    const ERROR_PIPE_CONNECTED: i32 = 535;
    const INVALID_HANDLE_VALUE: *mut std::ffi::c_void = -1isize as *mut std::ffi::c_void;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn CreateNamedPipeW(
            name: *const u16,
            open_mode: u32,
            pipe_mode: u32,
            max_instances: u32,
            out_buf: u32,
            in_buf: u32,
            default_timeout: u32,
            security: *mut std::ffi::c_void,
        ) -> *mut std::ffi::c_void;
        fn ConnectNamedPipe(pipe: *mut std::ffi::c_void, overlapped: *mut std::ffi::c_void) -> i32;
        fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
    }

    pub fn bind_named_pipe<F>(config: ServerConfig, handler: F) -> Result<Server, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        let wide_name: Vec<u16> = OsStr::new(&config.socket_path)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_bg = Arc::clone(&shutdown);
        let active_clients = Arc::new(AtomicUsize::new(0));
        let in_flight: Arc<InFlightMap> = Arc::new(Mutex::new(HashMap::new()));
        let handler = Arc::new(handler);
        let max_clients = config.max_concurrent_clients.max(1);
        let max_line = config.max_line_bytes.max(1024);

        thread::Builder::new()
            .name("skald-win-accept".to_owned())
            .spawn(move || {
                while !shutdown_bg.load(Ordering::Acquire) {
                    let handle = unsafe {
                        CreateNamedPipeW(
                            wide_name.as_ptr(),
                            PIPE_ACCESS_DUPLEX,
                            PIPE_TYPE_BYTE
                                | PIPE_READMODE_BYTE
                                | PIPE_WAIT
                                | PIPE_REJECT_REMOTE_CLIENTS,
                            PIPE_UNLIMITED_INSTANCES,
                            64 * 1024,
                            64 * 1024,
                            0,
                            std::ptr::null_mut(),
                        )
                    };
                    if handle == INVALID_HANDLE_VALUE || handle.is_null() {
                        break;
                    }
                    let ok = unsafe { ConnectNamedPipe(handle, std::ptr::null_mut()) } != 0
                        || io::Error::last_os_error().raw_os_error() == Some(ERROR_PIPE_CONNECTED);
                    if !ok || shutdown_bg.load(Ordering::Acquire) {
                        unsafe {
                            CloseHandle(handle);
                        }
                        continue;
                    }
                    let file = unsafe { File::from_raw_handle(handle) };
                    let prev = active_clients.fetch_add(1, Ordering::AcqRel);
                    if prev >= max_clients {
                        active_clients.fetch_sub(1, Ordering::AcqRel);
                        continue;
                    }
                    let h = Arc::clone(&handler);
                    let counter = Arc::clone(&active_clients);
                    let reg = Arc::clone(&in_flight);
                    let _ = thread::Builder::new()
                        .name("skald-win-client".to_owned())
                        .spawn(move || {
                            if let Ok(writer) = file.try_clone() {
                                let events = EventSender::new(writer);
                                let mut reader = BufReader::new(file);
                                let peer = PeerCred { uid: 0, pid: None };
                                handle_stream_loop(
                                    &mut reader,
                                    &events,
                                    peer,
                                    h.as_ref(),
                                    &reg,
                                    max_line,
                                );
                            }
                            counter.fetch_sub(1, Ordering::AcqRel);
                        });
                }
            })?;

        Ok(Server {
            socket_path: config.socket_path,
            latest_symlink: None,
            shutdown,
        })
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        #[cfg(unix)]
        {
            // Wake the blocking `accept()` call cleanly so the accept thread exits immediately.
            let _ = UnixStream::connect(&self.socket_path);
        }
        let _ = std::fs::remove_file(&self.socket_path);
        if let Some(ref sym) = self.latest_symlink
            && std::fs::read_link(sym).ok().as_deref() == Some(self.socket_path.as_path())
        {
            let _ = std::fs::remove_file(sym);
        }
    }
}
