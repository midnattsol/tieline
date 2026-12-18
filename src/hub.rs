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
    /// Stable routing key (e.g. `"edda"` when unique, or `"edda@1234"` when multiple instances exist).
    pub id: String,
    /// Discovered local IPC endpoint metadata.
    pub endpoint: ServiceEndpoint,
    /// Cached `tieline/1` manifest returned by `"describe"`.
    pub manifest: Manifest,
}

/// Multi-service `tieline` router for harnesses with transparent persistent `Session` pooling.
pub struct Hub {
    services: RwLock<Vec<HubService>>,
    pinned: RwLock<Vec<(String, PathBuf)>>,
    socket_tokens: RwLock<HashMap<PathBuf, String>>,
    discovery_dir: RwLock<Option<PathBuf>>,
    sessions: Mutex<HashMap<PathBuf, Session>>,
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
            sessions: Mutex::new(HashMap::new()),
            timeout: Duration::from_secs(30),
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
        }
    }

    /// Overrides the per-call IPC timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Overrides the maximum NDJSON line length accepted by pooled and fresh sessions (minimum 1024 bytes).
    pub fn with_max_line_bytes(mut self, max_line_bytes: usize) -> Self {
        self.max_line_bytes = max_line_bytes.max(1024);
        self
    }

    /// Returns the configured default per-call IPC timeout.
    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Scans the configured discovery directory (or `$XDG_RUNTIME_DIR/tieline` by default) plus any
    /// sockets registered via `register_socket`, queries `"describe"` on each live service, and
    /// refreshes the cached service table.
    pub fn refresh(&self) -> usize {
        let dir = self
            .discovery_dir
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let endpoints = match dir {
            Some(ref d) => discover_services_in(d),
            None => discover_services(),
        };
        self.load_endpoints(endpoints)
    }

    /// Scans a specific directory `dir` (and remembers it for subsequent `refresh()` calls).
    pub fn refresh_in(&self, dir: &Path) -> usize {
        {
            let mut guard = self
                .discovery_dir
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = Some(dir.to_path_buf());
        }
        let endpoints = discover_services_in(dir);
        self.load_endpoints(endpoints)
    }

    /// Registers and pins a single known socket path directly (e.g. `$EDDA_SOCKET`) so subsequent
    /// `refresh()` calls preserve it.
    pub fn register_socket(&self, tool: impl Into<String>, socket_path: PathBuf) -> bool {
        let tool = tool.into();
        {
            let mut pinned = self.pinned.write().unwrap_or_else(PoisonError::into_inner);
            if !pinned.iter().any(|(_, p)| p == &socket_path) {
                pinned.push((tool.clone(), socket_path.clone()));
            }
        }
        let endpoint = ServiceEndpoint {
            tool,
            pid: None,
            socket_path,
        };
        if let Some(manifest) = self.fetch_manifest(&endpoint) {
            let mut services = self
                .services
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            let id = endpoint.tool.clone();
            services.retain(|s| s.endpoint.socket_path != endpoint.socket_path);
            services.push(HubService {
                id,
                endpoint,
                manifest,
            });
            disambiguate_ids(&mut services);
            true
        } else {
            false
        }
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
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        services
            .iter()
            .find(|s| s.id == service)
            .or_else(|| services.iter().find(|s| s.endpoint.tool == service))
            .cloned()
    }

    /// Picks the best matching service for `tool` and `workspace` (matching component-aligned
    /// path ancestry first, then falling back to the first instance of `tool`).
    pub fn select_for_workspace(&self, tool: &str, workspace: &str) -> Option<HubService> {
        let target = Path::new(workspace);
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        services
            .iter()
            .filter(|s| s.endpoint.tool == tool)
            .find(|s| {
                s.manifest.workspace.as_deref().is_some_and(|w| {
                    let wp = Path::new(w);
                    wp == target || wp.starts_with(target) || target.starts_with(wp)
                })
            })
            .or_else(|| services.iter().find(|s| s.endpoint.tool == tool))
            .cloned()
    }

    /// Returns the socket or Named Pipe path for `service`, if currently registered.
    pub fn socket_for(&self, service: &str) -> Option<PathBuf> {
        self.find(service).map(|svc| svc.endpoint.socket_path)
    }

    /// Opens a fresh unpooled [`Session`] directly to `service`.
    pub fn open_session(&self, service: &str) -> Result<Session, TransportError> {
        let Some(path) = self.socket_for(service) else {
            return Err(TransportError::Io(io::Error::new(
                io::ErrorKind::NotFound,
                format!("tieline service '{service}' not found"),
            )));
        };
        Client::new(path)
            .with_timeout(self.timeout)
            .with_max_line_bytes(self.max_line_bytes)
            .connect_session()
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
        let path = self.socket_for(service).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("tieline service '{service}' not found"),
            )
        })?;
        let session = Client::new(&path)
            .with_timeout(self.timeout)
            .with_max_line_bytes(self.max_line_bytes)
            .connect_session()?;
        Ok((session, self.socket_token(&path)))
    }

    /// Generates combined compact LLM instructions for all discovered services (~70 tokens each).
    pub fn compact_instructions(&self) -> String {
        let services = self.services.read().unwrap_or_else(PoisonError::into_inner);
        if services.is_empty() {
            return "No local tieline services discovered yet. Call service=\"hub\", op=\"refresh\" to re-scan once a tool starts.\n".to_owned();
        }
        let mut out = String::new();
        for svc in services.iter() {
            out.push_str(&format!("## service: {}\n", svc.id));
            out.push_str(&svc.manifest.to_compact_text());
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
        let Some(svc) = self.find(service) else {
            return Response::err(
                ErrorCode::NotFound,
                format!("tieline service '{service}' not found"),
            )
            .with_id(req.id);
        };
        let op_spec = svc.manifest.ops.iter().find(|o| o.op == req.op);
        let path = &svc.endpoint.socket_path;
        let effective_req = self.apply_socket_token(path, req);
        if let Err(reason) = authorize(&svc, effective_req.as_ref(), op_spec) {
            return Response::err(ErrorCode::Denied, reason).with_id(req.id);
        }

        let retryable = matches!(req.op.as_str(), "describe" | "ping")
            || op_spec.is_some_and(OpSpec::is_retryable);

        let cached = self
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(path);
        if let Some(mut session) = cached {
            match session.call_with_events_split(
                effective_req.as_ref(),
                max_total_timeout,
                &mut on_event,
            ) {
                Ok(resp) => {
                    self.sessions
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(path.clone(), session);
                    return resp;
                }
                Err((true, _)) => {}
                Err((false, err)) if !retryable => {
                    return transport_error_response(req.id, &err);
                }
                Err((false, _)) => {}
            }
        }

        let client = Client::new(path)
            .with_timeout(self.timeout)
            .with_max_line_bytes(self.max_line_bytes);
        match client.connect_session() {
            Ok(mut session) => {
                match session.call_with_events_split(
                    effective_req.as_ref(),
                    max_total_timeout,
                    &mut on_event,
                ) {
                    Ok(resp) => {
                        self.sessions
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .insert(path.clone(), session);
                        resp
                    }
                    Err((_, e)) => transport_error_response(req.id, &e),
                }
            }
            Err(e) => transport_error_response(req.id, &e),
        }
    }

    /// Cancels an in-flight blocking request (`target_id`) on `service` using a fresh connection
    /// so it never blocks behind a `Session` currently waiting on `target_id`.
    pub fn cancel(&self, service: &str, target_id: u64) -> Response {
        let Some(svc) = self.find(service) else {
            return Response::err(
                ErrorCode::NotFound,
                format!("tieline service '{service}' not found"),
            );
        };
        let client = Client::new(&svc.endpoint.socket_path)
            .with_timeout(self.timeout)
            .with_max_line_bytes(self.max_line_bytes);
        match client.cancel(target_id) {
            Ok(resp) => resp,
            Err(e) => transport_error_response(None, &e),
        }
    }

    fn load_endpoints(&self, mut endpoints: Vec<ServiceEndpoint>) -> usize {
        let pinned = self
            .pinned
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for (tool, path) in pinned {
            if !endpoints.iter().any(|e| e.socket_path == path) {
                endpoints.push(ServiceEndpoint {
                    tool,
                    pid: None,
                    socket_path: path,
                });
            }
        }

        let mut next_services = Vec::new();
        for endpoint in endpoints {
            if let Some(manifest) = self.fetch_manifest(&endpoint) {
                let id = endpoint.tool.clone();
                next_services.push(HubService {
                    id,
                    endpoint,
                    manifest,
                });
            }
        }
        disambiguate_ids(&mut next_services);

        self.sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        let len = next_services.len();
        *self
            .services
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next_services;
        len
    }

    fn fetch_manifest(&self, endpoint: &ServiceEndpoint) -> Option<Manifest> {
        let client = Client::new(&endpoint.socket_path)
            .with_timeout(self.timeout.min(Duration::from_secs(2)))
            .with_max_line_bytes(self.max_line_bytes);
        let mut req = Request::new("describe", json!({}));
        if let Some(tok) = self.socket_token(&endpoint.socket_path) {
            req = req.with_token(tok);
        }
        let resp = client.call(&req).ok()?;
        if !resp.ok {
            return None;
        }
        let data = resp.data?;
        // Support both `{ "manifest": { ... } }` (Edda style) and direct `Manifest` JSON.
        if let Some(m) = data.get("manifest")
            && let Ok(parsed) = serde_json::from_value::<Manifest>(m.clone())
        {
            return Some(parsed);
        }
        serde_json::from_value::<Manifest>(data).ok()
    }
}

fn disambiguate_ids(services: &mut [HubService]) {
    let mut counts = HashMap::<String, usize>::new();
    for s in services.iter() {
        *counts.entry(s.endpoint.tool.clone()).or_insert(0) += 1;
    }
    for (idx, s) in services.iter_mut().enumerate() {
        if counts.get(&s.endpoint.tool).copied().unwrap_or(0) > 1 {
            s.id = match s.endpoint.pid {
                Some(pid) => format!("{}@{pid}", s.endpoint.tool),
                None => format!("{}#{idx}", s.endpoint.tool),
            };
        } else {
            s.id = s.endpoint.tool.clone();
        }
    }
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
