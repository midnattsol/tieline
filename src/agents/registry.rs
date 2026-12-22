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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) task: Option<String>,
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
            let matches = self
                .agents
                .iter()
                .filter(|(_, a)| {
                    a.expires_ms > time
                        && status.is_none_or(|s| a.status == s)
                        && filter.iter().all(|c| a.capabilities.contains(c))
                })
                .map(|(name, _)| name.as_str());
            let (agents, more) = id_page(&p, matches, self.frame_budget);
            return Ok(if more {
                json!({"agents":agents,"more":true})
            } else {
                json!({"agents":agents})
            });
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
            let task = if let Some(value) = p.get("task") {
                let id = value.as_str().ok_or_else(|| invalid("invalid task"))?;
                let (owner, t) = self.tasks.get(id).ok_or_else(missing)?;
                if owner != &who.agent
                    || self.jobs.contains_key(id)
                    || t.status.as_deref() == Some("done")
                    || !t.files.iter().any(|f| f == name)
                {
                    return Err(denied());
                }
                Some(id.to_owned())
            } else {
                None
            };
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
                task,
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

// The connection handler owns this guard. Releasing the last handler waits
// for any expiration commit so the next process can take the writer lock.
pub(super) struct Timer {
    stopped: Arc<std::sync::atomic::AtomicBool>,
    worker: Option<std::thread::JoinHandle<()>>,
}

impl Drop for Timer {
    fn drop(&mut self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            let _ = worker.join();
        }
    }
}

impl Runtime {
    pub(super) fn wake_timer(&self) {
        if let Some(timer) = self.timer.get() {
            timer.unpark();
        }
    }

    pub(super) fn activate_timer(&self, timer: &Timer) {
        let worker = timer.worker.as_ref().unwrap().thread();
        let _ = self.timer.set(worker.clone());
        worker.unpark();
    }

    pub(super) fn start_timer(self: &Arc<Self>) -> std::io::Result<Timer> {
        let runtime = self.clone();
        let stopped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = stopped.clone();
        let thread = std::thread::Builder::new()
            .name("tieline-leases".into())
            .spawn(move || {
                while !stop.load(std::sync::atomic::Ordering::Acquire) {
                    // A spurious unpark must not expire a lease during startup.
                    if runtime.timer.get().is_none() {
                        std::thread::park();
                        continue;
                    }
                    let next = runtime.expire();
                    if stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    if let Some(delay) = next {
                        std::thread::park_timeout(std::time::Duration::from_millis(delay));
                    } else {
                        std::thread::park();
                    }
                }
            })?;
        Ok(Timer {
            stopped,
            worker: Some(thread),
        })
    }

    fn expire(&self) -> Option<u64> {
        let _write = self.writes.lock().unwrap();
        let mut state = self.state.lock().unwrap();
        if self.failed(&state) {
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

pub(super) fn release_files(
    leases: &mut Records<String, Lease>,
    task: &Task,
    owner: &str,
    session: &str,
    out: &mut Vec<Event>,
) {
    // The association lives on this acquisition only. A later acquisition
    // of the same path by the same participant has an independent lifetime.
    leases.retain(|file, l| {
        if l.owner != owner || l.task.as_deref() != Some(task.id.as_str()) {
            return true;
        }
        out.push(change(
            session,
            "lease.free",
            json!({"resource":file,"fence":l.fence}),
        ));
        false
    });
}
