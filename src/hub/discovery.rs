use super::*;

// Compare the socket currently reached by a path, without changing the path
// used to connect or look up a token. Resolve aliases again on every refresh.
#[derive(PartialEq, Eq, Hash)]
enum Target {
    #[cfg(unix)]
    Socket(u64, u64),
    Path(PathBuf),
}

fn target(path: &Path) -> Target {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};
        if let Ok(meta) = path.metadata()
            && meta.file_type().is_socket()
        {
            return Target::Socket(meta.dev(), meta.ino());
        }
    }
    Target::Path(path.to_owned())
}

// An anonymous discovery can yield to a pin. Never collapse distinct
// explicit names or discard a path-specific credential in favor of another.
fn same_route(
    current: &ServiceEndpoint,
    pinned: bool,
    candidate: &ServiceEndpoint,
    candidate_pinned: bool,
    tokens: &HashMap<PathBuf, String>,
) -> bool {
    if current.socket_path == candidate.socket_path {
        return true;
    }
    if pinned && candidate_pinned && current.tool != candidate.tool {
        return false;
    }
    match (
        tokens.get(&current.socket_path),
        tokens.get(&candidate.socket_path),
    ) {
        (None, None) => true,
        (None, Some(_)) => !pinned && candidate_pinned,
        (Some(_), None) => pinned && !candidate_pinned,
        (Some(a), Some(b)) => crate::protocol::constant_time_eq(a.as_bytes(), b.as_bytes()),
    }
}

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
    /// `refresh()` calls preserve it. A pin takes precedence over discovery
    /// of the same Unix socket, including via a symlink.
    pub fn register_socket(&self, tool: impl Into<String>, socket_path: PathBuf) -> bool {
        let tool = tool.into();
        {
            let mut pinned = self.pinned.write().unwrap_or_else(PoisonError::into_inner);
            // The most recent equivalent pin wins both here and on refresh.
            pinned.retain(|(_, path)| *path != socket_path);
            pinned.push((tool.clone(), socket_path.clone()));
        }
        let mut endpoint = ServiceEndpoint {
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
        let pinned = self.pinned.read().unwrap_or_else(PoisonError::into_inner);
        if !pinned
            .iter()
            .any(|(tool, path)| *path == endpoint.socket_path && *tool == endpoint.tool)
        {
            return false;
        }
        let key = target(&endpoint.socket_path);
        let tokens = self
            .socket_tokens
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let mut pool = self.pool();
        pool.idle.remove(&endpoint.socket_path);
        pool.revision = pool.revision.wrapping_add(1);
        services.retain(|s| {
            let path = &s.endpoint.socket_path;
            if *path == endpoint.socket_path {
                return false;
            }
            if target(path) != key {
                return true;
            }
            let explicit = pinned.iter().any(|(_, p)| p == path);
            if !same_route(&s.endpoint, explicit, &endpoint, true, &tokens) {
                return true;
            }
            endpoint.pid = s.endpoint.pid;
            pool.idle.remove(path);
            false
        });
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

    fn routes(&self, discovered: Vec<ServiceEndpoint>) -> Vec<ServiceEndpoint> {
        let pinned = self
            .pinned
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let tokens = self
            .socket_tokens
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        let pins = pinned
            .into_iter()
            .map(|(tool, socket_path)| ServiceEndpoint {
                tool,
                socket_path,
                pid: None,
            });
        let mut groups = HashMap::<Target, Vec<usize>>::new();
        let mut routes: Vec<(ServiceEndpoint, bool)> = Vec::new();
        // Choose explicit paths first. Several discovered names can then
        // resolve to the same pin without replacing each other.
        for (endpoint, explicit) in pins
            .map(|e| (e, true))
            .chain(discovered.into_iter().map(|e| (e, false)))
        {
            let group = groups.entry(target(&endpoint.socket_path)).or_default();
            if let Some(&i) = group
                .iter()
                .filter(|&&i| same_route(&routes[i].0, routes[i].1, &endpoint, explicit, &tokens))
                .min_by_key(|&&i| routes[i].0.socket_path != endpoint.socket_path)
            {
                if explicit {
                    routes[i].0 = endpoint;
                } else if endpoint.pid.is_some() {
                    routes[i].0.pid = endpoint.pid;
                }
            } else {
                group.push(routes.len());
                routes.push((endpoint, explicit));
            }
        }
        routes.into_iter().map(|(endpoint, _)| endpoint).collect()
    }

    fn load_endpoints(&self, endpoints: Vec<ServiceEndpoint>) -> usize {
        let revision = self.pool().revision;
        let mut next_services = Vec::new();
        for endpoint in self.routes(endpoints) {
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
    use std::collections::HashSet;
    use std::hash::{DefaultHasher, Hash, Hasher};

    // One process can bind multiple sockets under the same tool name.
    // Count how many routes each name and each (name, PID) pair identify.
    let mut names = HashMap::<_, usize>::new();
    let mut pids = HashMap::<_, usize>::new();
    let mut routes = Vec::with_capacity(services.len());
    for service in services {
        let endpoint = &service.endpoint;
        let tool = endpoint.tool.as_str();
        *names.entry(tool).or_default() += 1;
        if let Some(pid) = endpoint.pid {
            *pids.entry((tool, pid)).or_default() += 1;
        }
        routes.push((endpoint, &mut service.id));
    }

    // Reserve even ambiguous bare names. Otherwise an exact generated ID
    // could silently win over the user's requested tool in resolve_at.
    let mut by_path = Vec::new();
    for (endpoint, id) in routes {
        let tool = endpoint.tool.as_str();
        if names[tool] == 1 {
            id.clone_from(&endpoint.tool);
            continue;
        }
        if let Some(pid) = endpoint.pid
            && pids[&(tool, pid)] == 1
        {
            *id = format!("{tool}@{pid}");
            if !names.contains_key(id.as_str()) {
                continue;
            }
        }
        by_path.push((endpoint, id));
    }

    // Break path hash ties deterministically without reordering the catalog.
    by_path.sort_unstable_by_key(|(endpoint, _)| &endpoint.socket_path);
    let mut taken = HashSet::new();
    for (endpoint, id) in by_path {
        let tool = &endpoint.tool;
        let mut h = DefaultHasher::new();
        endpoint.socket_path.hash(&mut h);
        let hash = h.finish();
        *id = format!("{tool}#{hash}");
        let mut suffix = 2;
        while names.contains_key(id.as_str()) || taken.contains(id.as_str()) {
            *id = format!("{tool}#{hash}.{suffix}");
            suffix += 1;
        }
        taken.insert(id.as_str());
    }
}
