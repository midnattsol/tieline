//! Expiring presence and cooperative exclusive leases.
use super::*;

pub(super) fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Lease {
    pub(super) owner: String,
    fence: u64,
    pub(super) expires_ms: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Presence {
    pub(super) capabilities: Vec<String>,
    status: String,
    pub(super) expires_ms: u64,
}

pub(super) fn expiry(p: &Value) -> Result<u64, Response> {
    let ttl = p["ttl_ms"]
        .as_u64()
        .filter(|n| (1..=3_600_000).contains(n))
        .ok_or_else(|| invalid("ttl_ms must be 1..3600000"))?;
    Ok(now() + ttl)
}

impl Conversation {
    pub(super) fn presence(&mut self, who: &Identity, req: Request, limit: usize) -> ResultData {
        let mut p = req.params;
        let time = now();
        if req.op == "agent.find" {
            let filter: Vec<String> = match p.get_mut("capabilities") {
                Some(v) => parse(v.take())?,
                None => Vec::new(),
            };
            let status = p["status"].as_str();
            let after = p["after"].as_str().unwrap_or("");
            let agents: Vec<_> = self
                .agents
                .iter()
                .filter(|(name, a)| {
                    name.as_str() > after
                        && a.expires_ms > time
                        && status.is_none_or(|s| a.status == s)
                        && filter.iter().all(|c| a.capabilities.contains(c))
                })
                .take(100)
                .map(|(name, _)| name)
                .collect();
            return Ok(json!({"agents":agents}));
        }
        if req.op == "agent.info" {
            let name = p["name"].as_str().ok_or_else(missing)?;
            return self
                .agents
                .get(name)
                .filter(|a| a.expires_ms > time)
                .map(|a| json!(a))
                .ok_or_else(missing);
        }
        if req.op == "agent.unregister" {
            self.agents.remove(&who.agent);
            return Ok(json!({}));
        }
        let capabilities: Vec<String> = parse(p["capabilities"].take())?;
        let status = p["status"].as_str().unwrap_or("available");
        if !valid(status)
            || capabilities.len() > 64
            || !capabilities.iter().all(|s| valid(s))
            || p.get("name").is_some_and(|n| n != &who.agent)
        {
            return Err(invalid("invalid registration"));
        }
        let record = Presence {
            capabilities,
            status: status.into(),
            expires_ms: expiry(&p)?,
        };
        self.agents.retain(|_, a| a.expires_ms > time);
        if self.agents.len() >= limit && !self.agents.contains_key(&who.agent) {
            return Err(full());
        }
        let data = json!(record);
        self.agents.insert(who.agent.clone(), record);
        Ok(data)
    }

    pub(super) fn lease(
        &mut self,
        who: &Identity,
        req: Request,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let p = &req.params;
        let name = p["resource"]
            .as_str()
            .filter(|s| !s.trim().is_empty() && s.len() <= 1024)
            .ok_or_else(|| invalid("invalid resource"))?;
        let time = now();
        if req.op == "lease.acquire" {
            let expires_ms = expiry(p)?;
            if self.leases.get(name).is_some_and(|l| l.expires_ms > time) {
                return Err(Response::err(ErrorCode::Busy, "already leased"));
            }
            if self.leases.len() >= limit && self.leases.values().all(|l| l.expires_ms > time) {
                return Err(full());
            }
            self.fence = self.fence.checked_add(1).ok_or_else(full)?;
            self.leases.retain(|key, l| {
                if l.expires_ms <= time {
                    out.push(change(
                        &who.session_id,
                        "lease.free",
                        json!({"resource":key,"fence":l.fence}),
                    ));
                    false
                } else {
                    true
                }
            });
            let l = Lease {
                owner: who.agent.clone(),
                fence: self.fence,
                expires_ms,
            };
            let data = json!(l);
            out.push(change(
                &who.session_id,
                "lease.changed",
                json!({"resource":name,"fence":l.fence}),
            ));
            self.leases.insert(name.into(), l);
            return Ok(data);
        }
        if req.op == "lease.get" {
            return self
                .leases
                .get(name)
                .filter(|l| l.expires_ms > time)
                .map(|l| json!(l))
                .ok_or_else(missing);
        }
        let l = self
            .leases
            .get_mut(name)
            .filter(|l| l.expires_ms > time)
            .ok_or_else(missing)?;
        if who.agent != l.owner || p["fence"].as_u64() != Some(l.fence) {
            return Err(denied());
        }
        if req.op == "lease.release" {
            out.push(change(
                &who.session_id,
                "lease.free",
                json!({"resource":name,"fence":l.fence}),
            ));
            self.leases.remove(name);
            return Ok(json!({"released":true}));
        }
        l.expires_ms = expiry(p)?;
        out.push(change(
            &who.session_id,
            "lease.changed",
            json!({"resource":name,"fence":l.fence}),
        ));
        Ok(json!(l))
    }
}

impl Runtime {
    pub(super) fn wake_timer(&self) {
        if let Some(timer) = self.timer.get() {
            timer.unpark();
        }
    }

    pub(super) fn start_timer(self: &Arc<Self>) -> std::io::Result<()> {
        let weak = Arc::downgrade(self);
        let thread = std::thread::Builder::new()
            .name("tieline-leases".into())
            .spawn(move || {
                while let Some(runtime) = weak.upgrade() {
                    let next = runtime.expire();
                    drop(runtime);
                    if let Some(delay) = next {
                        std::thread::park_timeout(std::time::Duration::from_millis(delay));
                    } else {
                        std::thread::park();
                    }
                }
            })?;
        let _ = self.timer.set(thread.thread().clone());
        Ok(())
    }

    fn expire(&self) -> Option<u64> {
        let _write = self.writes.lock().unwrap();
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return None;
        }
        let time = now();
        let mut next = None;
        let mut changes = Vec::new();
        for (session, c) in &mut state.sessions {
            if let Some(at) = c.tick(session, time, &mut changes) {
                next = Some(next.unwrap_or(u64::MAX).min(at));
            }
            c.leases.retain(|name, l| {
                if l.expires_ms <= time {
                    changes.push(change(
                        session,
                        "lease.free",
                        json!({"resource":name,"fence":l.fence}),
                    ));
                    false
                } else {
                    next = Some(next.unwrap_or(u64::MAX).min(l.expires_ms));
                    true
                }
            });
        }
        if !changes.is_empty() {
            self.commit(state, changes, None).ok()?;
        }
        next.map(|deadline| deadline.saturating_sub(now()))
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.wake_timer();
    }
}

pub(super) fn release_files(
    leases: &mut Records<String, Lease>,
    task: &Task,
    owner: &str,
    session: &str,
    out: &mut Vec<Event>,
) {
    for file in &task.files {
        if let Some(l) = leases.get(file)
            && l.owner == owner
        {
            out.push(change(
                session,
                "lease.free",
                json!({"resource":file,"fence":l.fence}),
            ));
            leases.remove(file);
        }
    }
}
