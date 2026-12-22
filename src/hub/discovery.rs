use super::*;

impl Hub {
    /// Scans the configured discovery directory (or `$XDG_RUNTIME_DIR/tieline` by default) plus any
    /// sockets registered via `register_socket`, queries `"describe"` on each live service, and
    /// refreshes the cached service table.
    pub fn refresh(&self) -> usize {
        if self.pinned_only {
            return self.load_endpoints(Vec::new());
        }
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
        if self.pinned_only {
            return self.load_endpoints(Vec::new());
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
            if let Some((name, _)) = pinned.iter_mut().find(|(_, p)| p == &socket_path) {
                name.clone_from(&tool);
            } else {
                pinned.push((tool.clone(), socket_path.clone()));
            }
        }
        let endpoint = ServiceEndpoint {
            tool,
            pid: None,
            socket_path,
        };
        let manifest = self.fetch_manifest(&endpoint);
        let mut services = self
            .services
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        // A re-registration replaces the old binding even if describe failed.
        // Keep the pin for refresh, but never retain a stale manifest or stream.
        if !self
            .pinned
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|(tool, path)| *path == endpoint.socket_path && *tool == endpoint.tool)
        {
            return false;
        }
        let mut pool = self.pool();
        pool.idle.remove(&endpoint.socket_path);
        pool.revision = pool.revision.wrapping_add(1);
        services.retain(|s| s.endpoint.socket_path != endpoint.socket_path);
        let registered = manifest.is_some();
        if let Some(manifest) = manifest {
            let id = endpoint.tool.clone();
            services.push(HubService {
                id,
                endpoint,
                manifest,
            });
        }
        disambiguate_ids(&mut services);
        registered
    }

    fn load_endpoints(&self, mut endpoints: Vec<ServiceEndpoint>) -> usize {
        let revision = self.pool().revision;
        let pinned = self
            .pinned
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        for (tool, path) in pinned {
            if let Some(endpoint) = endpoints.iter_mut().find(|e| e.socket_path == path) {
                endpoint.tool = tool;
            } else {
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

        let mut services = self
            .services
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        let mut pool = self.pool();
        // A registration or fresher catalog won the race with discovery.
        if pool.revision == revision {
            pool.revision = revision.wrapping_add(1);
            pool.idle.clear();
            *services = next_services;
        }
        services.len()
    }

    fn fetch_manifest(&self, endpoint: &ServiceEndpoint) -> Option<Manifest> {
        let client = self
            .client(&endpoint.socket_path)
            .with_timeout(self.timeout.min(Duration::from_secs(2)));
        let mut req = Request::new("describe", json!({}));
        if let Some(tok) = self.socket_token(&endpoint.socket_path) {
            req = req.with_token(tok);
        }
        let resp = client.describe(&req).ok()?;
        if !resp.ok {
            return None;
        }
        let manifest = Manifest::from_description(resp.data?).ok()?;
        manifest.validate().ok()?;
        Some(manifest)
    }
}

pub(super) fn disambiguate_ids(services: &mut [HubService]) {
    let mut counts = HashMap::<String, usize>::new();
    for s in services.iter() {
        *counts.entry(s.endpoint.tool.clone()).or_insert(0) += 1;
    }
    for s in services.iter_mut() {
        if counts.get(&s.endpoint.tool).copied().unwrap_or(0) > 1 {
            s.id = match s.endpoint.pid {
                Some(pid) => format!("{}@{pid}", s.endpoint.tool),
                None => {
                    // Independent of directory order and unrelated services.
                    use std::hash::{DefaultHasher, Hash, Hasher};
                    let mut h = DefaultHasher::new();
                    s.endpoint.socket_path.hash(&mut h);
                    format!("{}#{}", s.endpoint.tool, h.finish())
                }
            };
        } else {
            s.id = s.endpoint.tool.clone();
        }
    }
}
