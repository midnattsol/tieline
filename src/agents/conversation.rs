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
            json!({"id":id,"from":who.agent,"status":"delivered"}),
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
        if self.messages.len() >= limit
            || self
                .sender_counts
                .get(&who.agent)
                .copied()
                .unwrap_or_default()
                >= limit.div_ceil(2).max(8)
        {
            return Err(Response::err(ErrorCode::Busy, "message capacity reached"));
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
        }
        let id = msg.id.clone();
        let record = Record {
            message: msg,
            from: who.agent.clone(),
            kind: kind.into(),
            delivered: false,
            answer_id: None,
            created_ms: registry::now(),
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
            registry::release_files(&mut self.leases, &task, &who.agent, &who.session_id, out);
        }
        let result = json!({"owner":who.agent,"task":task});
        self.tasks
            .insert(task.id.clone(), (who.agent.clone(), task));
        Ok(result)
    }

    fn prune(&mut self, who: &Identity, out: &mut Vec<Event>, params: &Value) -> ResultData {
        let before = params["before_ms"]
            .as_u64()
            .filter(|n| *n <= registry::now())
            .ok_or_else(|| invalid("invalid cutoff"))?;
        let count = self.prune_jobs(who, before);
        if count > 0 {
            out.push(change(
                &who.session_id,
                "task.pruned",
                json!({"count":count}),
            ));
        }
        let old = self.messages.len();
        self.messages.retain(|_, r| {
            r.from != who.agent
                || r.created_ms > before
                || !r.delivered
                || matches!(r.kind.as_str(), "question" | "answer")
        });
        if let Some(count) = self.sender_counts.get_mut(&who.agent) {
            *count -= old - self.messages.len();
        }
        let drafts = self.prune_drafts(who, before);
        Ok(
            json!({"grants":self.prune_access(who,before),"jobs":count,"messages":old-self.messages.len(),"drafts":drafts}),
        )
    }

    fn agent_op(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        req: Request,
        limit: usize,
    ) -> ResultData {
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
            "agent.ack" => self.ack(who, id, out),
            "agent.get" => {
                let r = self
                    .messages
                    .get(id)
                    .filter(|r| r.from == who.agent || r.message.to == who.agent)
                    .ok_or_else(missing)?;
                Ok(json!({"message":r,"receipt":r.receipt()}))
            }
            "agent.pending" => Ok(page(
                &req.params,
                self.messages
                    .values()
                    .filter(|r| {
                        r.message.to == who.agent
                            && (!r.delivered || (r.kind == "question" && r.answer_id.is_none()))
                    })
                    .map(|r| r.message.id.as_str()),
            )),
            "agent.register" | "agent.unregister" | "agent.find" | "agent.info" => {
                self.presence(who, req, limit)
            }
            _ => Err(Response::err(ErrorCode::NotFound, "unknown operation")),
        }
    }

    pub(super) fn handle(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        req: Request,
        limit: usize,
    ) -> ResultData {
        if req.op.starts_with("agent.") {
            return self.agent_op(who, out, req, limit);
        }
        let id = req.params["id"].as_str().unwrap_or_default();
        match req.op.as_str() {
            "capsule.export" | "capsule.import" | "context.read" | "context.set" => {
                self.context(who, req, limit, out)
            }
            "trace" | "metrics" => self.trace.query(who, &req),
            "maintenance.prune" => self.prune(who, out, &req.params),
            "lease.acquire" | "lease.renew" | "lease.release" | "lease.get" => {
                self.lease(who, req, limit, out)
            }
            "handoff" | "handoff.get" | "handoff.accept" | "handoff.decline" | "handoff.cancel" => {
                self.transfer(who, req, out, limit)
            }
            "handoff.pending" => Ok(page(&req.params, self.offers(who))),
            "resource.put" | "resource.info" | "resource.read" => self.resource(who, req, limit),
            "task.enqueue" | "task.claim" | "task.heartbeat" | "task.complete" | "task.fail"
            | "task.retry" | "task.abandon" | "task.inspect" | "task.queue" => {
                self.queue(who, req, limit, out)
            }
            "task.update" => self.update_task(who, req, limit, out),
            "task.get" => {
                let (owner, task) = self.tasks.get(id).ok_or_else(missing)?;
                Ok(json!({"owner":owner,"task":task}))
            }
            "task.list" => Ok(page(&req.params, self.tasks.keys().map(String::as_str))),
            _ => Err(Response::err(ErrorCode::NotFound, "unknown operation")),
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
