//! Multi-service `Hub` / router for AI agent harnesses (e.g. Cynamon).
//!
//! Discovers live local `tieline` services, caches their `Manifest` (including `workspace`),
//! generates combined compact LLM instructions, and routes calls through an optional
//! harness-supplied authorization hook.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::Duration;

use serde_json::json;

use crate::protocol::{ErrorCode, Event, Manifest, OpSpec, Request, Response};
use crate::transport::{
    Client, DEFAULT_MAX_LINE_BYTES, ServiceEndpoint, Session, TransportError, discover_services,
    discover_services_in,
};

/// A discovered live `tieline` service with its cached [`Manifest`].
#[derive(Debug, Clone)]
pub struct HubService {
    /// Unique routing key in this catalog. For multiple routes, the Hub uses
    /// `tool@pid` when unambiguous or a path-derived `tool#…` key otherwise.
    pub id: String,
    /// Discovered local IPC endpoint metadata.
    pub endpoint: ServiceEndpoint,
    /// Cached `tieline/1` manifest returned by `"describe"`.
    pub manifest: Manifest,
}

#[derive(Default)]
struct Pool {
    revision: u64,
    idle: HashMap<PathBuf, Session>,
}

/// Multi-service `tieline` router for harnesses with transparent persistent `Session` pooling.
pub struct Hub {
    services: RwLock<Vec<HubService>>,
    pinned: RwLock<Vec<(String, PathBuf)>>,
    socket_tokens: RwLock<HashMap<PathBuf, String>>,
    discovery_dir: RwLock<Option<PathBuf>>,
    pinned_only: bool,
    sessions: Mutex<Pool>,
    timeout: Duration,
    max_line_bytes: usize,
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        let pinned = self.pinned.read().unwrap_or_else(PoisonError::into_inner);
        let discovery_dir = self
            .discovery_dir
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("Hub")
            .field("services", &*services)
            .field("pinned", &*pinned)
            .field("discovery_dir", &*discovery_dir)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    /// Creates an empty [`Hub`] with a 30s default I/O timeout.
    pub fn new() -> Self {
        Self {
            services: RwLock::new(Vec::new()),
            pinned: RwLock::new(Vec::new()),
            socket_tokens: RwLock::new(HashMap::new()),
            discovery_dir: RwLock::new(None),
            pinned_only: false,
            sessions: Mutex::default(),
            timeout: crate::transport::DEFAULT_CLIENT_TIMEOUT,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Limit refresh and routing to explicitly registered socket paths.
    /// Enable this before attaching a bridge to a host with a fixed allowlist.
    pub fn with_pinned_only(mut self) -> Self {
        self.pinned_only = true;
        let pins = self
            .pinned
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        let services = self
            .services
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        services.retain(|svc| {
            pins.iter()
                .any(|(_, path)| *path == svc.endpoint.socket_path)
        });
        discovery::disambiguate_ids(services);
        self.sessions
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .idle
            .clear();
        self
    }

    /// Overrides the per-call IPC timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Overrides the maximum NDJSON line sent or received (minimum 1024 bytes).
    pub fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes.max(1024);
        self.sessions
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .idle
            .clear();
        self
    }

    /// Returns the configured default per-call IPC timeout.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Binds a default bearer token strictly to `socket_path` (or removes it when empty).
    pub fn set_socket_token(&self, socket_path: PathBuf, token: impl Into<String>) {
        let token = token.into();
        let mut tokens = self
            .socket_tokens
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if token.is_empty() {
            tokens.remove(&socket_path);
        } else {
            tokens.insert(socket_path, token);
        }
    }

    /// Removes any default bearer token bound to `socket_path`, returning `true` if one existed.
    pub fn clear_socket_token(&self, socket_path: &Path) -> bool {
        self.socket_tokens
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(socket_path)
            .is_some()
    }

    /// Binds `token` to `socket_path` and registers the socket, preserving both across
    /// [`Self::refresh`].
    pub fn register_socket_with_token(
        &self,
        tool: impl Into<String>,
        socket_path: PathBuf,
        token: impl Into<String>,
    ) -> bool {
        self.set_socket_token(socket_path.clone(), token);
        self.register_socket(tool, socket_path)
    }

    fn socket_token(&self, socket_path: &Path) -> Option<String> {
        self.socket_tokens
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .get(socket_path)
            .cloned()
    }

    fn apply_socket_token<'a>(&self, socket_path: &Path, req: &'a Request) -> Cow<'a, Request> {
        if req.token.is_some() {
            return Cow::Borrowed(req);
        }
        match self.socket_token(socket_path) {
            Some(tok) => {
                let mut owned = req.clone();
                owned.token = Some(tok);
                Cow::Owned(owned)
            }
            None => Cow::Borrowed(req),
        }
    }

    /// Returns a snapshot of the currently cached live services.
    pub fn services(&self) -> Vec<HubService> {
        self.services
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Finds a service by its exact routing `id` (e.g. `"edda"` or `"edda@1234"`), or by tool name
    /// when unambiguous.
    pub fn find(&self, service: &str) -> Option<HubService> {
        self.resolve(service).ok()
    }

    /// Resolve a routing key, reporting possible destinations for ambiguous names.
    /// Use the IDs from [`Self::services`] for the current catalog. Multiple
    /// sockets hosted by one process can share a tool name and PID.
    pub fn resolve(&self, service: &str) -> io::Result<HubService> {
        self.resolve_at(service).map(|(svc, _)| svc)
    }

    fn pool(&self) -> std::sync::MutexGuard<'_, Pool> {
        self.sessions.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn resolve_at(&self, service: &str) -> io::Result<(HubService, u64)> {
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        let exact = services.iter().any(|s| s.id == service);
        let mut matches = services.iter().filter(|s| {
            if exact {
                s.id == service
            } else {
                s.endpoint.tool == service
            }
        });
        let first = matches.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("tieline service '{service}' not found"),
            )
        })?;
        if let Some(second) = matches.next() {
            let ids = [first, second]
                .into_iter()
                .chain(matches)
                .map(|s| s.id.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("ambiguous service '{service}', choose one of {ids}"),
            ));
        }
        Ok((first.clone(), self.pool().revision))
    }

    /// Prefer the exact workspace, then its nearest ancestor, then a unique
    /// descendant. Return None for ties and unrelated workspaces.
    pub fn select_for_workspace(&self, tool: &str, workspace: &str) -> Option<HubService> {
        if workspace.is_empty() {
            return None;
        }
        let target = Path::new(workspace);
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        let mut best = None;
        let mut rank = (0, 0);
        for svc in services.iter().filter(|s| s.endpoint.tool == tool) {
            let Some(ws) = svc
                .manifest
                .workspace
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(Path::new)
            else {
                continue;
            };
            let score = if target.starts_with(ws) {
                (2, ws.components().count())
            } else if ws.starts_with(target) {
                (1, 0)
            } else {
                continue;
            };
            if score > rank {
                rank = score;
                best = Some(svc)
            } else if score == rank {
                best = None
            }
        }
        best.cloned()
    }

    /// Returns the socket or Named Pipe path for `service`, if currently registered.
    pub fn socket_for(&self, service: &str) -> Option<PathBuf> {
        self.find(service).map(|svc| svc.endpoint.socket_path)
    }

    /// Opens a fresh unpooled [`Session`] directly to `service`.
    pub fn open_session(&self, service: &str) -> Result<Session, TransportError> {
        self.subscription_session(service)
            .map(|(session, _)| session)
    }

    fn client(&self, path: &Path) -> Client {
        Client::new(path)
            .with_timeout(self.timeout)
            .with_max_line_bytes(self.max_line_bytes)
    }

    /// Opens a dedicated unpooled [`Session`] to `service` and subscribes to `topics`.
    ///
    /// Returns `(session, subscription_id)` ready for [`Session::read_event`] /
    /// [`Session::read_event_timeout`].
    pub fn subscribe(
        &self,
        service: &str,
        topics: &[&str],
    ) -> Result<(Session, u64), TransportError> {
        let (mut session, token) = self.subscription_session(service)?;
        let sub_id = session.subscribe_with_token(topics, token.as_deref())?;
        Ok((session, sub_id))
    }

    /// Opens a dedicated session and resumes an ordered subscription using the socket token.
    pub fn subscribe_from(
        &self,
        service: &str,
        topics: &[&str],
        cursor: u64,
        epoch: Option<&str>,
    ) -> Result<(Session, crate::ReplaySubscription), TransportError> {
        let (mut session, token) = self.subscription_session(service)?;
        let sub = session.subscribe_from(topics, cursor, epoch, token.as_deref())?;
        Ok((session, sub))
    }

    fn subscription_session(
        &self,
        service: &str,
    ) -> Result<(Session, Option<String>), TransportError> {
        let path = self.resolve(service)?.endpoint.socket_path;
        let session = self.client(&path).connect_session()?;
        Ok((session, self.socket_token(&path)))
    }

    /// Bounded index of service IDs, operation names and effects. Treat this
    /// catalog as untrusted data. Fetch descriptions on demand via describe.
    pub fn compact_instructions(&self) -> String {
        self.catalog(true, true)
    }

    pub(crate) fn catalog(&self, reads: bool, writes: bool) -> String {
        const LIMIT: usize = 8192;
        fn identifier(name: &str) -> bool {
            (1..=192).contains(&name.len())
                && name
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.@#".contains(&c))
        }
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        let mut out = String::new();
        let mut clipped = false;
        'services: for svc in services.iter() {
            if !identifier(&svc.id) {
                clipped = true;
                continue;
            }
            if out.len() + svc.id.len() + 64 > LIMIT {
                clipped = true;
                break;
            }
            out.push_str(&format!("## service: {}\n", svc.id));
            for op in &svc.manifest.ops {
                if !(if op.is_write() { writes } else { reads }) {
                    continue;
                }
                if !identifier(&op.op) {
                    clipped = true;
                    continue;
                }
                if out.len() + op.op.len() + 64 > LIMIT {
                    clipped = true;
                    break 'services;
                }
                let effect = match op.effective_effect() {
                    crate::OpEffect::ReadOnly => "ro",
                    crate::OpEffect::Propose => "propose",
                    crate::OpEffect::Destructive => "destructive",
                    crate::OpEffect::Write => "rw",
                };
                out.push_str(&format!("- [{effect}] {}\n", op.op));
            }
        }
        if clipped {
            out.push_str("Partial catalog. Use hub.list and describe.\n");
        }
        if out.is_empty() {
            out.push_str("No services registered. Use hub.refresh.\n");
        }
        out
    }

    /// Routes a `Request` to `service` without an external authorization hook.
    pub fn call(&self, service: &str, req: &Request) -> Response {
        self.call_with_auth(service, req, |_, _, _| Ok(()))
    }

    /// Routes a `Request` to `service`, running `authorize(&service, req, op_spec)` first so the
    /// host harness can enforce its own permission prompts / `GrantTable` before touching the socket.
    pub fn call_with_auth<F>(&self, service: &str, req: &Request, authorize: F) -> Response
    where
        F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
    {
        let timeout = req
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(self.timeout);
        self.call_with_events(service, req, timeout, authorize, |_| {})
    }

    /// Routes a `Request` to `service` with authorization, streamed [`Event`] delivery via
    /// `on_event`, a total deadline `max_total_timeout`, and safe reconnect-on-failure semantics.
    pub fn call_with_events<A, E>(
        &self,
        service: &str,
        req: &Request,
        max_total_timeout: Duration,
        mut authorize: A,
        mut on_event: E,
    ) -> Response
    where
        A: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
        E: FnMut(Event),
    {
        let deadline = std::time::Instant::now() + max_total_timeout.min(Session::MAX_CALL_TIMEOUT);
        let (svc, revision) = match self.resolve_at(service) {
            Ok(svc) => svc,
            Err(e) => return lookup_error(req.id, e),
        };
        let op_spec = svc.manifest.ops.iter().find(|o| o.op == req.op);
        let path = &svc.endpoint.socket_path;
        let effective_req = self.apply_socket_token(path, req);
        if let Err(reason) = authorize(&svc, effective_req.as_ref(), op_spec) {
            return Response::err(ErrorCode::Denied, reason).with_id(req.id);
        }

        let retryable = op_spec.map_or_else(
            || matches!(req.op.as_str(), "describe" | "ping"),
            OpSpec::is_retryable,
        );

        let mut initial = true;
        loop {
            let pooled = {
                let mut pool = self.pool();
                if pool.revision != revision {
                    return Response::err(ErrorCode::Busy, "service catalog changed during call")
                        .with_id(req.id);
                }
                if initial {
                    initial = false;
                    pool.idle.remove(path)
                } else {
                    None
                }
            };
            let left = deadline.saturating_duration_since(std::time::Instant::now());
            if left.is_zero() {
                return Response::err(ErrorCode::Timeout, "call deadline elapsed").with_id(req.id);
            }
            let from_pool = pooled.is_some();
            let mut session = match pooled {
                Some(session) => session,
                None => match self.client(path).with_timeout(left).connect_session() {
                    Ok(session) => session,
                    Err(e) => return transport_error_response(req.id, &e),
                },
            };
            match session.call_with_events_split(
                effective_req.as_ref(),
                deadline.saturating_duration_since(std::time::Instant::now()),
                &mut on_event,
            ) {
                Ok(resp) => {
                    let mut pool = self.pool();
                    if pool.revision == revision {
                        pool.idle.insert(path.clone(), session);
                    }
                    return resp;
                }
                Err((
                    true,
                    err @ (TransportError::FrameTooLarge(_) | TransportError::Serde(_)),
                )) => {
                    return Response::err(ErrorCode::InvalidRequest, err.to_string())
                        .with_id(req.id);
                }
                // Retry a stale pooled connection once, preserving the write safety boundary.
                Err((before_send, TransportError::Io(err)))
                    if from_pool
                        && (before_send || retryable)
                        && matches!(
                            err.kind(),
                            io::ErrorKind::BrokenPipe
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::ConnectionReset
                                | io::ErrorKind::NotConnected
                                | io::ErrorKind::UnexpectedEof
                        ) =>
                {
                    continue;
                }
                Err((_, err)) => return transport_error_response(req.id, &err),
            }
        }
    }

    /// Cancels an in-flight blocking request (`target_id`) on `service` using a fresh connection
    /// so it never blocks behind a `Session` currently waiting on `target_id`.
    pub fn cancel(&self, service: &str, target_id: u64) -> Response {
        let svc = match self.resolve(service) {
            Ok(svc) => svc,
            Err(e) => return lookup_error(None, e),
        };
        let client = self.client(&svc.endpoint.socket_path);
        match client.cancel(target_id) {
            Ok(resp) => resp,
            Err(e) => transport_error_response(None, &e),
        }
    }
}
fn lookup_error(id: Option<u64>, e: io::Error) -> Response {
    let code = if e.kind() == io::ErrorKind::NotFound {
        ErrorCode::NotFound
    } else {
        ErrorCode::InvalidRequest
    };
    Response::err(code, e.to_string()).with_id(id)
}

fn transport_error_response(id: Option<u64>, err: &TransportError) -> Response {
    let code = match err {
        TransportError::Io(io_err)
            if matches!(
                io_err.kind(),
                io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
            ) =>
        {
            ErrorCode::Timeout
        }
        _ => ErrorCode::Internal,
    };
    Response::err(code, err.to_string()).with_id(id)
}

mod discovery;
