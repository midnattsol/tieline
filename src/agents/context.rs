//! Portable data has a closed schema. Nothing here is an instruction to execute.
use super::*;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Notes {
    pub(super) objective: String,
    pub(super) decisions: Vec<String>,
    pub(super) completed: Vec<String>,
    pub(super) pending: Vec<String>,
    pub(super) blockers: Vec<String>,
    pub(super) errors: Vec<String>,
    pub(super) tests: Vec<String>,
    pub(super) questions: Vec<String>,
    pub(super) refs: Vec<String>,
    pub(super) history: Vec<String>,
    pub(super) max_tokens: Option<usize>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Capsule {
    format: String,
    task: Task,
    notes: Notes,
}

impl Conversation {
    pub(super) fn context(
        &mut self,
        who: &Identity,
        req: Request,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let mut p = req.params;
        if req.op == "capsule.import" {
            if crate::protocol::size::json_len(&p["capsule"]) > self.frame_budget.min(240_000) {
                return Err(invalid("capsule exceeds portable frame limit"));
            }
            let mut capsule: Capsule = parse(p["capsule"].take())?;
            if capsule.format != "tieline-capsule/1" || !valid(&capsule.task.id) {
                return Err(invalid("invalid capsule"));
            }
            let id = capsule.task.id.clone();
            if self.tasks.contains_key(&id) {
                return Err(invalid("task already exists"));
            }
            if self.tasks.len() >= limit {
                return Err(full());
            }
            capsule.task.revision = 1;
            capsule.task.status = Some("active".into());
            self.tasks
                .insert(id.clone(), (who.agent.clone(), capsule.task));
            self.notes.insert(id.clone(), capsule.notes);
            out.push(change(&who.session_id, "task.changed", json!({"id":id})));
            return Ok(json!({"id":id,"revision":1}));
        }
        let id = p["task"].as_str().ok_or_else(missing)?;
        let (owner, task) = self.tasks.get(id).ok_or_else(missing)?;
        if *owner != who.agent {
            return Err(denied());
        }
        if req.op == "context.set" {
            if self.jobs.contains_key(id) || p["revision"].as_u64() != Some(task.revision) {
                return Err(invalid("stale revision or managed task"));
            }
            let notes =
                Notes::deserialize(&p["notes"]).map_err(|_| invalid("invalid parameters"))?;
            if crate::protocol::size::serialized_len(&notes).unwrap() > 96000 {
                return Err(invalid("notes exceed capsule budget"));
            }
            self.notes.insert(id.into(), notes);
            if task.status.as_deref() == Some("done") {
                self.finished_tasks.insert(id.into(), registry::now());
            }
            let (_, task) = self.tasks.get_mut(id).unwrap();
            task.revision += 1;
            out.push(change(&who.session_id, "task.changed", json!({"id":id})));
            return Ok(json!({"revision":task.revision}));
        }
        let mut notes = self.notes.get(id).cloned().unwrap_or_default();
        if let Some(job) = self.jobs.get(id) {
            notes.objective = job.objective().into();
        }
        let capsule = Capsule {
            format: "tieline-capsule/1".into(),
            task: task.clone(),
            notes,
        };
        if req.op == "capsule.export" {
            let value = json!(capsule);
            if crate::protocol::size::json_len(&value) > self.frame_budget.min(240_000) {
                return Err(invalid("capsule exceeds portable frame limit"));
            }
            return Ok(value);
        }
        budget(capsule, &p, self.frame_budget)
    }
}

fn priorities(p: &Value) -> Result<(u64, Vec<String>), Response> {
    let level = p["level"].as_u64().unwrap_or(4);
    let groups: &[&[&str]] = &[
        &["id", "status", "revision"],
        &["objective", "progress"],
        &["blockers", "errors", "decisions", "questions"],
        &["pending", "pending_tests", "files", "tests", "refs"],
        &["completed", "history"],
    ];
    let mut keys = match p.get("priority") {
        Some(value) => {
            Vec::<String>::deserialize(value).map_err(|_| invalid("invalid parameters"))?
        }
        None => Vec::new(),
    };
    if level > 4 || keys.len() > 32 {
        return Err(invalid("invalid level or priority"));
    }
    for g in groups.iter().take(level as usize + 1) {
        for k in *g {
            keys.push((*k).into());
        }
    }
    Ok((level, keys))
}

fn budget(capsule: Capsule, p: &Value, frame_budget: usize) -> ResultData {
    let max = p["max_tokens"]
        .as_u64()
        .unwrap_or(capsule.notes.max_tokens.unwrap_or(1500) as u64);
    let scale = p["bytes_per_token"].as_u64().unwrap_or(3);
    if !(1..=8).contains(&scale) || !(1..=100000).contains(&max) {
        return Err(invalid("invalid context budget"));
    }
    let (level, keys) = priorities(p)?;
    let mut fields = json!(capsule.notes);
    if let Value::Object(task) = json!(capsule.task) {
        fields.as_object_mut().unwrap().extend(task);
    }
    let mut context = json!({});
    let mut omitted = false;
    let limit = ((max * scale).min(200000) as usize).min(frame_budget);
    let mut remaining = limit;
    if remaining < 2 {
        return Err(invalid("budget too small"));
    }
    remaining -= 2;
    for key in keys {
        let Some(value) = fields.as_object_mut().unwrap().remove(&key) else {
            continue;
        };
        if value.is_null() || value == "" || value.as_array().is_some_and(Vec::is_empty) {
            continue;
        }
        let size = key.len()
            + 3
            + crate::protocol::size::json_len(&value)
            + usize::from(!context.as_object().unwrap().is_empty());
        if size <= remaining {
            context[key] = value;
            remaining -= size;
        } else {
            omitted = true;
        }
    }
    let bytes = limit - remaining;
    Ok(
        json!({"context":context,"estimated_tokens":(bytes as u64).div_ceil(scale),"bytes":bytes,"omitted":omitted||level<4}),
    )
}
