//! Message and task dispatch for one authorized session.
use super::*;
impl Conversation {
    fn ack(&mut self, who: &Identity, id: &str, out: &mut Vec<Event>) -> ResultData {
        let record = self.messages.get(id).ok_or_else(missing)?;
        if record.message.to != who.agent {
            return Err(denied());
        }
        if record.delivered {
            return Ok(record.receipt());
        }
        let record = self.messages.get_mut(id).unwrap();
        record.delivered = true;
        notify(
            out,
            who,
            &record.from,
            "ack",
            json!({"id":id,"from":who.agent,"status":"delivered","generation":record.generation}),
        );
        Ok(record.receipt())
    }

    fn ping(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        params: Value,
        limit: usize,
    ) -> ResultData {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Ping {
            id: String,
            to: String,
        }
        let Ping { id, to } = parse(params)?;
        self.send(
            who,
            out,
            "ping",
            Message {
                id,
                to,
                text: String::new(),
                reply_to: None,
                event: None,
            },
            limit,
        )
    }

    pub(super) fn sender_quota(&self, who: &Identity, limit: usize) -> (usize, usize) {
        let used = self
            .sender_counts
            .get(&who.agent)
            .copied()
            .unwrap_or_default();
        (used, limit.div_ceil(2).max(8))
    }

    fn send(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        kind: &str,
        msg: Message,
        limit: usize,
    ) -> ResultData {
        msg.validate(kind)?;
        if let Some(old) = self.messages.get(&msg.id) {
            return if old.from == who.agent && old.kind == kind && old.message == msg {
                Ok(old.receipt())
            } else {
                Err(invalid("message id conflict"))
            };
        }
        // A question reserves the matching answer even if other senders
        // fill the session or the recipient reaches its normal quota.
        let active = self.active_messages();
        let reserved = active.saturating_add(self.unanswered);
        if active >= limit
            || (kind != "answer"
                && reserved.saturating_add(usize::from(kind == "question")) >= limit)
        {
            return Err(
                Response::err(ErrorCode::Busy, "session message capacity reached")
                    .with_reason("session_capacity"),
            );
        }
        if kind != "answer" {
            let (used, quota) = self.sender_quota(who, limit);
            if used >= quota {
                return Err(
                    Response::err(ErrorCode::Busy, "sender message quota reached")
                        .with_reason("sender_quota"),
                );
            }
        }
        if let Some(id) = &msg.reply_to {
            let question = self.messages.get(id).ok_or_else(missing)?;
            if question.kind != "question"
                || question.message.to != who.agent
                || question.from != msg.to
            {
                return Err(denied());
            }
            if question.answer_id.is_some() {
                return Err(invalid("already answered"));
            }
            let question = self.messages.get_mut(id).unwrap();
            question.answer_id = Some(msg.id.clone());
            question.delivered = true;
            self.unanswered -= 1;
        }
        self.unanswered += usize::from(kind == "question");
        let id = msg.id.clone();
        let record = Record {
            message: msg,
            from: who.agent.clone(),
            kind: kind.into(),
            delivered: false,
            answer_id: None,
            created_ms: registry::now(),
            generation: crate::new_generation(),
        };
        *self.sender_counts.entry(who.agent.clone()).or_default() += 1;
        self.messages.insert(id.clone(), record);
        let saved = &self.messages[&id];
        let topic = saved
            .message
            .event
            .as_ref()
            .map(|name| format!("signal.{name}"));
        notify(
            out,
            who,
            &saved.message.to,
            topic.as_deref().unwrap_or(kind),
            json!(saved),
        );
        Ok(saved.receipt())
    }

    fn update_task(
        &mut self,
        who: &Identity,
        req: Request,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let id = req.params["id"].as_str().unwrap_or_default();

        if self.jobs.contains_key(id) {
            return Err(invalid("managed task requires queue operations"));
        }
        let mut task: Task = parse(req.params)?;
        if !valid(&task.id) || task.status.as_ref().is_some_and(|s| !valid(s)) {
            return Err(invalid("invalid task id"));
        }
        let revision = match self.tasks.get(&task.id) {
            Some((owner, _)) if *owner != who.agent => return Err(denied()),
            Some((_, old)) => old.revision,
            None if self.tasks.len() >= limit => {
                return Err(Response::err(ErrorCode::Busy, "task capacity reached"));
            }
            None => 0,
        };
        if task.revision != revision {
            return Err(invalid("stale revision"));
        }
        task.revision += 1;
        out.push(change(
            &who.session_id,
            "task.changed",
            json!({"id":task.id}),
        ));
        if task.status.as_deref() == Some("done") {
            self.finished_tasks.insert(task.id.clone(), registry::now());
            registry::release_files(&mut self.leases, &task, &who.agent, &who.session_id, out);
        } else {
            self.finished_tasks.remove(&task.id);
        }
        let result = json!({"owner":who.agent,"task":task});
        self.tasks
            .insert(task.id.clone(), (who.agent.clone(), task));
        Ok(result)
    }

    fn agent_op(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        mut req: Request,
        limit: usize,
    ) -> ResultData {
        if req.op == "agent.answer"
            && let Some(generation) = req
                .params
                .as_object_mut()
                .and_then(|p| p.remove("reply_generation"))
        {
            let question = req.params["reply_to"]
                .as_str()
                .and_then(|id| self.messages.get(id));
            if question.is_none_or(|q| {
                q.kind != "question" || q.message.to != who.agent || q.generation != generation
            }) {
                return Err(missing());
            }
        }
        let id = req.params["id"].as_str().unwrap_or_default();
        match req.op.as_str() {
            "agent.ping" => self.ping(who, out, req.params, limit),
            "agent.question" | "agent.answer" | "agent.progress" | "agent.blocked"
            | "agent.done" | "agent.signal" => self.send(
                who,
                out,
                &req.op["agent.".len()..],
                parse(req.params)?,
                limit,
            ),
            "agent.ack" => {
                if let Some(g) = req.params.get("generation")
                    && self
                        .messages
                        .get(id)
                        .is_none_or(|r| r.message.to != who.agent || g != &r.generation)
                {
                    return Err(missing());
                }
                self.ack(who, id, out)
            }
            "agent.get" => {
                let r = self
                    .messages
                    .get(id)
                    .filter(|r| r.from == who.agent || r.message.to == who.agent)
                    .ok_or_else(missing)?;
                Ok(json!({"message":r,"receipt":r.receipt()}))
            }
            _ => Err(Response::err(ErrorCode::NotFound, "unknown operation")),
        }
    }

    pub(super) fn pending<'a>(&'a self, who: &'a Identity) -> impl Iterator<Item = &'a str> {
        self.messages
            .values()
            .filter(move |r| {
                r.message.to == who.agent
                    && (!r.delivered || (r.kind == "question" && r.answer_id.is_none()))
            })
            .map(|r| r.message.id.as_str())
    }

    pub(super) fn handle(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        req: Request,
        limit: usize,
        handler: Handler,
    ) -> ResultData {
        match handler {
            Handler::Message => self.agent_op(who, out, req, limit),
            Handler::Pending => Ok(page(&req.params, self.pending(who), self.frame_budget)),
            Handler::Presence => self.presence(who, req, limit),
            Handler::Grant => self.access(who, req, out, limit),
            Handler::Context => self.context(who, req, limit, out),
            Handler::Trace => self.trace.query(who, &req, self.frame_budget),
            Handler::Metrics => self.metrics(who, &req, limit),
            Handler::Prune => self.prune(who, out, &req.params, limit),
            Handler::Lease => self.lease(who, req, limit, out),
            Handler::Handoff => self.transfer(who, req, out, limit),
            Handler::Offers => Ok(page(&req.params, self.offers(who), self.frame_budget)),
            Handler::Resource | Handler::ReadResource => self.resource(who, req, limit),
            Handler::Queue => self.queue(who, req, limit, out),
            Handler::Update => self.update_task(who, req, limit, out),
            Handler::GetTask => {
                let id = req.params["id"].as_str().unwrap_or_default();
                let (owner, task) = self.tasks.get(id).ok_or_else(missing)?;
                Ok(json!({"owner":owner,"task":task}))
            }
            Handler::ListTasks => Ok(page(
                &req.params,
                self.tasks.keys().map(String::as_str),
                self.frame_budget,
            )),
            Handler::Wait | Handler::Wake | Handler::Identity | Handler::Snapshot => {
                Err(invalid("operation requires runtime context"))
            }
        }
    }
}

impl Message {
    fn validate(&self, kind: &str) -> Result<(), Response> {
        if (kind == "signal") != self.event.is_some()
            || self.event.as_ref().is_some_and(|e| {
                e.len() > 128
                    || ["agent.", "task.", "lease."]
                        .iter()
                        .any(|prefix| e.starts_with(prefix))
                    || !e.split('.').all(valid)
            })
        {
            return Err(invalid("expected a dotted event name only for signals"));
        }
        if !valid(&self.id)
            || !valid(&self.to)
            || (kind != "ping" && self.text.trim().is_empty())
            || (kind == "answer") != self.reply_to.is_some()
        {
            return Err(invalid(
                "expected id, to, text and reply_to only for answers",
            ));
        }
        Ok(())
    }
}
