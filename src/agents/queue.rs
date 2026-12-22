//! Durable jobs. A claim is an expiring execution right, distinct from a file lease.
use super::*;
use registry::now;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Spec {
    id: String,
    objective: String,
    #[serde(default)]
    priority: i32,
    #[serde(default)]
    depends: Vec<String>,
    #[serde(default)]
    capabilities: Vec<String>,
    #[serde(default = "attempts")]
    max_attempts: u32,
    #[serde(default = "backoff")]
    backoff_ms: u64,
}
fn attempts() -> u32 {
    3
}
fn backoff() -> u64 {
    1000
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Job {
    spec: Spec,
    creator: String,
    state: String,
    worker: Option<String>,
    attempt: u32,
    fence: u64,
    deadline: u64,
    ready_at: u64,
    detail: String,
    finished: u64,
    #[serde(default)]
    order: u64,
}

impl Job {
    // Replayed completions return the existing job without notifying subscribers again.
    fn apply_claim(
        &mut self,
        who: &Identity,
        op: &str,
        p: &Value,
        time: u64,
        detail: &str,
    ) -> Result<bool, Response> {
        if self.worker.as_ref() != Some(&who.agent) || p["fence"].as_u64() != Some(self.fence) {
            return Err(denied());
        }
        if op == "task.complete" && self.state == "done" && self.detail == detail {
            return Ok(false);
        }
        if self.state != "running" || self.deadline <= time {
            return Err(invalid("inactive claim"));
        }
        match op {
            "task.heartbeat" => {
                self.deadline = registry::expiry(p)?;
                if !detail.is_empty() {
                    self.detail = detail.into();
                }
            }
            "task.complete" => {
                self.state = "done".into();
                self.detail = detail.into();
                self.finished = time;
                self.deadline = 0;
            }
            "task.fail" | "task.abandon" => self.fail(time, detail.into()),
            _ => return Err(missing()),
        }
        Ok(true)
    }

    fn fail(&mut self, time: u64, detail: String) {
        self.detail = detail;
        self.deadline = 0;
        if self.attempt >= self.spec.max_attempts {
            self.state = "dead".into();
            self.finished = time;
        } else {
            self.state = "delayed".into();
            self.ready_at =
                time + (self.spec.backoff_ms << (self.attempt - 1).min(10)).min(3600000);
        }
    }

    fn emit(&self, sid: &str, task: &mut (String, Task), out: &mut Vec<Event>) {
        task.0 = self.worker.as_ref().unwrap_or(&self.creator).clone();
        task.1.status = Some(self.state.clone());
        task.1.progress = self.detail.clone();
        task.1.revision += 1;
        out.push(change(sid,"task.changed",json!({"id":self.spec.id,"status":self.state,"attempt":self.attempt,"worker":self.worker})));
    }
}

impl Conversation {
    pub(super) fn tick(&mut self, sid: &str, time: u64, out: &mut Vec<Event>) -> Option<u64> {
        let mut next = None;
        let mut due = Vec::new();
        for (id, j) in self.jobs.iter() {
            let at = match j.state.as_str() {
                "running" => j.deadline,
                "delayed" => j.ready_at,
                _ => continue,
            };
            if at <= time {
                due.push(id.clone());
            } else {
                next = Some(next.unwrap_or(u64::MAX).min(at));
            }
        }
        for id in &due {
            let j = self.jobs.get_mut(id).unwrap();
            if j.state == "running" && j.deadline <= time {
                j.fail(time, "heartbeat expired".into());
                j.emit(sid, self.tasks.get_mut(id).unwrap(), out);
            }
            if j.state == "delayed" && j.ready_at <= time {
                j.state = "queued".into();
                j.worker = None;
                j.emit(sid, self.tasks.get_mut(id).unwrap(), out);
            }
            let at = match j.state.as_str() {
                "running" => j.deadline,
                "delayed" => j.ready_at,
                _ => continue,
            };
            next = Some(next.unwrap_or(u64::MAX).min(at));
        }
        next
    }

    fn enqueue(
        &mut self,
        who: &Identity,
        p: Value,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let spec: Spec = parse(p)?;
        if let Some(old) = self.jobs.get(&spec.id) {
            return if old.creator == who.agent && old.spec == spec {
                Ok(json!(old))
            } else {
                Err(invalid("task id conflict"))
            };
        }
        if !valid(&spec.id)
            || spec.objective.trim().is_empty()
            || spec.objective.len() > 8192
            || self.tasks.contains_key(&spec.id)
            || spec.depends.len() > 64
            || !spec.depends.iter().all(|id| self.jobs.contains_key(id))
            || spec.capabilities.len() > 64
            || !spec.capabilities.iter().all(|s| valid(s))
            || !(1..=100).contains(&spec.max_attempts)
            || spec.backoff_ms > 3600000
        {
            return Err(invalid("invalid job or unknown dependency"));
        }
        if self.tasks.len() >= limit {
            return Err(full());
        }
        let id = spec.id.clone();
        let job = Job {
            spec,
            creator: who.agent.clone(),
            state: "queued".into(),
            attempt: 0,
            worker: None,
            fence: 0,
            deadline: 0,
            ready_at: 0,
            detail: String::new(),
            finished: 0,
            order: self.trace.next + 1,
        };
        let mut task = (
            who.agent.clone(),
            Task {
                id: id.clone(),
                revision: 0,
                files: vec![],
                progress: String::new(),
                pending_tests: vec![],
                status: None,
            },
        );
        job.emit(&who.session_id, &mut task, out);
        self.tasks.insert(id.clone(), task);
        let value = json!(job);
        self.jobs.insert(id, job);
        Ok(value)
    }

    fn claim(&mut self, who: &Identity, p: &Value, out: &mut Vec<Event>) -> ResultData {
        let time = now();
        let deadline = registry::expiry(p)?;
        let key = if let Some(value) = p.get("key") {
            let name = value
                .as_str()
                .filter(|s| valid(s))
                .ok_or_else(|| invalid("invalid claim key"))?;
            let key = format!("{}.{}", who.agent, name);
            if let Some((id, fence)) = self.claims.get(&key) {
                let job = self.jobs.get(id).ok_or_else(missing)?;
                if job.fence != *fence
                    || job.state != "running"
                    || job.deadline <= time
                    || p.get("id").is_some_and(|v| v != id)
                {
                    return Err(invalid("claim key has expired or conflicts"));
                }
                return Ok(json!(job));
            }
            if self.claims.len() >= 65536 {
                return Err(full());
            }
            Some(key)
        } else {
            None
        };
        let running = self.jobs.values().filter(|j| j.state == "running");
        if running.clone().count() >= 8
            || running
                .filter(|j| j.worker.as_ref() == Some(&who.agent))
                .count()
                >= 2
        {
            return Err(Response::err(ErrorCode::Busy, "concurrency limit"));
        }
        let caps = self.agents.get(&who.agent).filter(|a| a.expires_ms > time);
        let id = self
            .jobs
            .iter()
            .filter(|(id, j)| {
                j.state == "queued"
                    && p.get("id").is_none_or(|v| v.as_str() == Some(id.as_str()))
                    && j.spec
                        .depends
                        .iter()
                        .all(|d| self.jobs.get(d).is_some_and(|job| job.state == "done"))
                    && j.spec
                        .capabilities
                        .iter()
                        .all(|c| caps.is_some_and(|a| a.capabilities.contains(c)))
            })
            .max_by_key(|(_, j)| (j.spec.priority, std::cmp::Reverse(j.order)))
            .map(|(id, _)| id.clone())
            .ok_or_else(missing)?;
        self.fence = self.fence.checked_add(1).ok_or_else(full)?;
        let job = self.jobs.get_mut(&id).unwrap();
        if let Some(key) = key {
            self.claims.insert(key, (id.clone(), self.fence));
        }
        job.worker = Some(who.agent.clone());
        job.fence = self.fence;
        job.attempt += 1;
        job.state = "running".into();
        job.deadline = deadline;
        job.emit(&who.session_id, self.tasks.get_mut(&id).unwrap(), out);
        Ok(json!(job))
    }

    pub(super) fn queue(
        &mut self,
        who: &Identity,
        req: Request,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let p = req.params;
        match req.op.as_str() {
            "task.enqueue" => return self.enqueue(who, p, limit, out),
            "task.claim" => return self.claim(who, &p, out),
            "task.queue" => {
                return Ok(page(
                    &p,
                    self.jobs
                        .iter()
                        .filter(|(_, job)| p.get("status").is_none_or(|s| s == &job.state))
                        .map(|(id, _)| id.as_str()),
                    self.frame_budget,
                ));
            }
            _ => {}
        }
        let id = p["id"].as_str().ok_or_else(missing)?;
        if req.op == "task.inspect" {
            return self.jobs.get(id).map(|job| json!(job)).ok_or_else(missing);
        }
        let job = self.jobs.get_mut(id).ok_or_else(missing)?;
        let time = now();
        let detail = p["detail"].as_str().unwrap_or("");
        if detail.len() > 8192
            || (!detail.is_empty()
                && crate::protocol::size::serialized_len(&(&job.spec, detail)).unwrap()
                    > self.frame_budget)
        {
            return Err(invalid("detail too long"));
        }
        if req.op == "task.retry" {
            if job.creator != who.agent || job.state != "dead" {
                return Err(denied());
            }
            job.state = "queued".into();
            job.attempt = 0;
            job.order = self.trace.next + 1;
            job.worker = None;
            job.finished = 0;
        } else {
            if !job.apply_claim(who, &req.op, &p, time, detail)? {
                return Ok(json!(job));
            }
        }
        job.emit(&who.session_id, self.tasks.get_mut(id).unwrap(), out);
        Ok(json!(job))
    }

    pub(super) fn prune_jobs(&mut self, who: &Identity, before: u64) -> usize {
        let dependent: std::collections::BTreeSet<_> = self
            .jobs
            .values()
            .flat_map(|j| j.spec.depends.iter().cloned())
            .collect();
        let count = self.jobs.len();
        self.jobs.retain(|id, j| {
            if j.creator == who.agent
                && j.finished > 0
                && j.finished <= before
                && !dependent.contains(id)
            {
                self.tasks.remove(id);
                false
            } else {
                true
            }
        });
        self.claims.retain(|_, (id, _)| self.jobs.contains_key(id));
        count - self.jobs.len()
    }
}
impl Job {
    pub(super) fn objective(&self) -> &str {
        &self.spec.objective
    }
}
