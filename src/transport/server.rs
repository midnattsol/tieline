//! Local `tieline` NDJSON server, cooperative cancellation, and streaming `EventSender`.

#[cfg(any(unix, windows))]
use std::io::BufReader;
use std::io::{self, Write};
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

#[cfg(any(unix, windows))]
use crate::protocol::ErrorCode;
use crate::protocol::{Event, Request, Response};
use crate::pubsub::EventBus;

#[cfg(unix)]
use super::discovery::verify_peer_credentials;
#[cfg(any(unix, windows))]
use super::framing::write_frame;
use super::framing::{self, write_bounded_frame};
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

mod sender;
pub use sender::EventSender;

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
    _endpoint: endpoint::Endpoint,
    #[cfg(unix)]
    stop: UnixStream,
    #[cfg(windows)]
    pub(super) stop: super::windows::Signal,
    #[cfg(any(unix, windows))]
    pub(super) sessions: Arc<session::Sessions>,
    pub(super) listener: Option<std::thread::JoinHandle<()>>,
    pub(super) shutdown: Arc<AtomicBool>,
    pub(super) event_bus: Option<EventBus>,
    pub(crate) managed_bus: bool,
}

impl Server {
    /// Returns the bound socket or Named Pipe path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }

    #[cfg(all(unix, feature = "persistence"))]
    pub(crate) fn endpoint_identity(&self) -> (u64, u64) {
        self._endpoint.owned_identity()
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
    pub fn bind_streaming<F>(config: ServerConfig, handler: F) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        Self::bind_initialized(config, |_| Ok(handler))
    }

    // Reserve the endpoint and start the listener thread before committing any
    // durable state. The accept loop (including built-in subscribe) receives
    // its handler only after initialization succeeds. If initialization fails,
    // dropping the sender here releases the thread before Server::drop joins it.
    #[cfg(any(unix, windows))]
    pub(super) fn launch<F>(
        &mut self,
        config: &ServerConfig,
        init: impl FnOnce(&Self) -> Result<F, TransportError>,
        name: &str,
        accept: impl FnOnce(Arc<Connections<F>>) + Send + 'static,
    ) -> Result<(), TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        let (ready, wait) = std::sync::mpsc::channel();
        self.listener = Some(
            std::thread::Builder::new()
                .name(name.into())
                .spawn(move || {
                    if let Ok(clients) = wait.recv() {
                        accept(clients);
                    }
                })?,
        );
        let handler = init(self)?;
        ready
            .send(Connections::new(self, config, handler))
            .map_err(|_| io::Error::other("listener exited during initialization"))?;
        Ok(())
    }

    #[cfg(unix)]
    pub(crate) fn bind_initialized<F>(
        config: ServerConfig,
        init: impl FnOnce(&Self) -> Result<F, TransportError>,
    ) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        let (listener, endpoint) = endpoint::Endpoint::bind(&config)?;
        let (stop, wake) = UnixStream::pair()?;
        let mut server = Self {
            socket_path: config.socket_path.clone(),
            _endpoint: endpoint,
            stop,
            sessions: Arc::default(),
            listener: None,
            shutdown: Arc::default(),
            managed_bus: false,
            event_bus: config.event_bus.clone(),
        };
        server.launch(&config, init, "tieline-accept", move |clients| {
            // Wait for either an incoming connection or an explicit stop signal.
            while !clients.shutdown.load(Ordering::Acquire) {
                match endpoint::wait(&listener, &wake) {
                    Ok(false) => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                    Ok(true) => {}
                }
                let incoming = listener.accept().map(|(s, _)| s);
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
                if stream.set_nonblocking(false).is_err() {
                    continue;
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
        server._endpoint.started();
        Ok(server)
    }

    #[cfg(windows)]
    pub(crate) fn bind_initialized<F>(
        config: ServerConfig,
        init: impl FnOnce(&Self) -> Result<F, TransportError>,
    ) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        super::windows::bind_named_pipe(config, init)
    }

    /// Unsupported on platforms without Unix sockets or Windows Named Pipes.
    #[cfg(not(any(unix, windows)))]
    pub(crate) fn bind_initialized<F>(
        _config: ServerConfig,
        _init: impl FnOnce(&Self) -> Result<F, TransportError>,
    ) -> Result<Self, TransportError>
    where
        F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
    {
        Err(TransportError::UnsupportedPlatform)
    }
}

impl Server {
    /// Stop admitting requests, disconnect sessions and wait for worker cleanup.
    /// Call from outside handlers. A non-cooperative handler can outlive the timeout.
    pub fn shutdown(mut self, timeout: Duration) -> bool {
        self.stop_accepting();
        #[cfg(any(unix, windows))]
        return self.sessions.wait(timeout);
        #[cfg(not(any(unix, windows)))]
        {
            let _ = timeout;
            true
        }
    }

    fn stop_accepting(&mut self) {
        if self.shutdown.swap(true, Ordering::AcqRel) {
            return;
        }
        #[cfg(any(unix, windows))]
        self.sessions.stop();
        #[cfg(unix)]
        let _ = self.stop.shutdown(std::net::Shutdown::Both);
        #[cfg(windows)]
        self.stop.set();
        if let Some(listener) = self.listener.take() {
            let _ = listener.join();
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop_accepting();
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
mod endpoint;
#[cfg(unix)]
pub(crate) use endpoint::remove_stale as recover_endpoint;

#[cfg(any(unix, windows))]
mod cancellation;
#[cfg(any(unix, windows))]
pub(super) mod session;
#[cfg(any(unix, windows))]
use session::Connections;

#[cfg(all(unix, test))]
#[test]
fn subscriptions_wait_for_initialization() {
    use std::io::{BufRead, Read};
    let path = std::env::temp_dir().join(format!("tl-init-{}.sock", std::process::id()));
    let config = ServerConfig::new(path).with_event_bus(EventBus::new());
    let mut pending = None;
    let _server = Server::bind_initialized(config, |server| {
        let mut client = UnixStream::connect(server.socket_path())?;
        client.set_read_timeout(Some(Duration::from_millis(40)))?;
        client.write_all(b"{\"op\":\"subscribe\",\"params\":{\"topics\":[\"item\"]}}\n")?;
        assert!(matches!(client.read(&mut [0]), Err(e)
            if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut)));
        pending = Some(client);
        Ok(|_, _, _: &EventSender| Response::ok(serde_json::json!({})))
    })
    .unwrap();
    let client = pending.unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut reply = String::new();
    BufReader::new(client).read_line(&mut reply).unwrap();
    assert!(serde_json::from_str::<Response>(&reply).unwrap().ok);
}
