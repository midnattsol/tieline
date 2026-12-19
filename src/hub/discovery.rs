use super::*;

impl Hub {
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
        let client = self
            .client(&endpoint.socket_path)
            .with_timeout(self.timeout.min(Duration::from_secs(2)));
        let mut req = Request::new("describe", json!({}));
        if let Some(tok) = self.socket_token(&endpoint.socket_path) {
            req = req.with_token(tok);
        }
        let resp = client.call(&req).ok()?;
        if !resp.ok {
            return None;
        }
        Manifest::from_description(resp.data?).ok()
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
