//! Multi-service `Hub` / router for AI agent harnesses (e.g. Cynamon).
//!
//! Discovers live local `skald` services, caches their `Manifest` (including `workspace`),
//! generates combined compact LLM instructions, and routes calls through an optional
//! harness-supplied authorization hook.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use serde_json::json;

use crate::protocol::{ErrorCode, Manifest, OpSpec, Request, Response};
use crate::transport::{Client, ServiceEndpoint, Session, discover_services, discover_services_in};

/// A discovered live `skald` service with its cached [`Manifest`].
#[derive(Debug, Clone)]
pub struct HubService {
    /// Stable routing key (e.g. `"edda"` when unique, or `"edda@1234"` when multiple instances exist).
    pub id: String,
    /// Discovered local IPC endpoint metadata.
    pub endpoint: ServiceEndpoint,
    /// Cached `skald/1` manifest returned by `"describe"`.
    pub manifest: Manifest,
}

/// Multi-service `skald` router for harnesses with transparent persistent `Session` pooling.
pub struct Hub {
    services: Vec<HubService>,
    pinned: Vec<(String, PathBuf)>,
    discovery_dir: Option<PathBuf>,
    sessions: Mutex<HashMap<PathBuf, Session>>,
    timeout: Duration,
}

impl std::fmt::Debug for Hub {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hub")
            .field("services", &self.services)
            .field("pinned", &self.pinned)
            .field("discovery_dir", &self.discovery_dir)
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
            services: Vec::new(),
            pinned: Vec::new(),
            discovery_dir: None,
            sessions: Mutex::new(HashMap::new()),
            timeout: Duration::from_secs(30),
        }
    }

    /// Overrides the per-call IPC timeout.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Scans the configured discovery directory (or `$XDG_RUNTIME_DIR/skald` by default) plus any
    /// sockets registered via `register_socket`, queries `"describe"` on each live service, and
    /// refreshes the cached service table.
    pub fn refresh(&mut self) -> usize {
        let endpoints = match &self.discovery_dir {
            Some(dir) => discover_services_in(dir),
            None => discover_services(),
        };
        self.load_endpoints(endpoints)
    }

    /// Scans a specific directory `dir` (and remembers it for subsequent `refresh()` calls).
    pub fn refresh_in(&mut self, dir: &Path) -> usize {
        self.discovery_dir = Some(dir.to_path_buf());
        let endpoints = discover_services_in(dir);
        self.load_endpoints(endpoints)
    }

    /// Registers and pins a single known socket path directly (e.g. `$EDDA_SOCKET`) so subsequent
    /// `refresh()` calls preserve it.
    pub fn register_socket(&mut self, tool: impl Into<String>, socket_path: PathBuf) -> bool {
        let tool = tool.into();
        if !self.pinned.iter().any(|(_, p)| p == &socket_path) {
            self.pinned.push((tool.clone(), socket_path.clone()));
        }
        let endpoint = ServiceEndpoint {
            tool,
            pid: None,
            socket_path,
        };
        if let Some(manifest) = self.fetch_manifest(&endpoint) {
            let id = endpoint.tool.clone();
            self.services
                .retain(|s| s.endpoint.socket_path != endpoint.socket_path);
            self.services.push(HubService {
                id,
                endpoint,
                manifest,
            });
            self.disambiguate_ids();
            true
        } else {
            false
        }
    }

    /// Returns the currently cached live services.
    pub fn services(&self) -> &[HubService] {
        &self.services
    }

    /// Finds a service by its exact routing `id` (e.g. `"edda"` or `"edda@1234"`), or by tool name
    /// when unambiguous.
    pub fn find(&self, service: &str) -> Option<&HubService> {
        self.services
            .iter()
            .find(|s| s.id == service)
            .or_else(|| self.services.iter().find(|s| s.endpoint.tool == service))
    }

    /// Picks the best matching service for `tool` and `workspace` (matching component-aligned
    /// path ancestry first, then falling back to the first instance of `tool`).
    pub fn select_for_workspace(&self, tool: &str, workspace: &str) -> Option<&HubService> {
        let target = Path::new(workspace);
        self.services
            .iter()
            .filter(|s| s.endpoint.tool == tool)
            .find(|s| {
                s.manifest.workspace.as_deref().is_some_and(|w| {
                    let wp = Path::new(w);
                    wp == target || wp.starts_with(target) || target.starts_with(wp)
                })
            })
            .or_else(|| self.services.iter().find(|s| s.endpoint.tool == tool))
    }

    /// Generates combined compact LLM instructions for all discovered services (~70 tokens each).
    pub fn compact_instructions(&self) -> String {
        if self.services.is_empty() {
            return "No local skald services discovered yet. Call service=\"hub\", op=\"refresh\" to re-scan once a tool starts.\n".to_owned();
        }
        let mut out = String::new();
        for svc in &self.services {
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
    pub fn call_with_auth<F>(&self, service: &str, req: &Request, mut authorize: F) -> Response
    where
        F: FnMut(&HubService, &Request, Option<&OpSpec>) -> Result<(), String>,
    {
        let Some(svc) = self.find(service) else {
            return Response::err(
                ErrorCode::NotFound,
                format!("skald service '{service}' not found"),
            )
            .with_id(req.id);
        };
        let op_spec = svc.manifest.ops.iter().find(|o| o.op == req.op);
        if let Err(reason) = authorize(svc, req, op_spec) {
            return Response::err(ErrorCode::Denied, reason).with_id(req.id);
        }

        let path = &svc.endpoint.socket_path;
        // Reuse a pooled persistent `Session` when available; on broken pipe / restart, reconnect once.
        let cached = self
            .sessions
            .lock()
            .ok()
            .and_then(|mut map| map.remove(path));
        if let Some(mut session) = cached
            && let Ok(resp) = session.call(req)
        {
            if let Ok(mut map) = self.sessions.lock() {
                map.insert(path.clone(), session);
            }
            return resp;
        }

        let client = Client::new(path).with_timeout(self.timeout);
        match client.connect_session() {
            Ok(mut session) => match session.call(req) {
                Ok(resp) => {
                    if let Ok(mut map) = self.sessions.lock() {
                        map.insert(path.clone(), session);
                    }
                    resp
                }
                Err(e) => Response::err(ErrorCode::Internal, e.to_string()).with_id(req.id),
            },
            Err(e) => Response::err(ErrorCode::Internal, e.to_string()).with_id(req.id),
        }
    }

    /// Cancels an in-flight blocking request (`target_id`) on `service` using a fresh connection
    /// so it never blocks behind a `Session` currently waiting on `target_id`.
    pub fn cancel(&self, service: &str, target_id: u64) -> Response {
        let Some(svc) = self.find(service) else {
            return Response::err(
                ErrorCode::NotFound,
                format!("skald service '{service}' not found"),
            );
        };
        let client = Client::new(&svc.endpoint.socket_path).with_timeout(self.timeout);
        match client.cancel(target_id) {
            Ok(resp) => resp,
            Err(e) => Response::err(ErrorCode::Internal, e.to_string()),
        }
    }

    fn load_endpoints(&mut self, mut endpoints: Vec<ServiceEndpoint>) -> usize {
        self.services.clear();
        if let Ok(mut map) = self.sessions.lock() {
            map.clear();
        }
        for (tool, path) in &self.pinned {
            if !endpoints.iter().any(|e| &e.socket_path == path) {
                endpoints.push(ServiceEndpoint {
                    tool: tool.clone(),
                    pid: None,
                    socket_path: path.clone(),
                });
            }
        }
        for endpoint in endpoints {
            if let Some(manifest) = self.fetch_manifest(&endpoint) {
                let id = endpoint.tool.clone();
                self.services.push(HubService {
                    id,
                    endpoint,
                    manifest,
                });
            }
        }
        self.disambiguate_ids();
        self.services.len()
    }

    fn fetch_manifest(&self, endpoint: &ServiceEndpoint) -> Option<Manifest> {
        let client = Client::new(&endpoint.socket_path)
            .with_timeout(self.timeout.min(Duration::from_secs(2)));
        let resp = client.call(&Request::new("describe", json!({}))).ok()?;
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

    fn disambiguate_ids(&mut self) {
        let mut counts = std::collections::HashMap::<String, usize>::new();
        for s in &self.services {
            *counts.entry(s.endpoint.tool.clone()).or_insert(0) += 1;
        }
        for (idx, s) in self.services.iter_mut().enumerate() {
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
}
