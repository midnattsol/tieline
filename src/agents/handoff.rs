//! Two-phase transfer of a revisioned task.
use super::*;

#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Proposal {
    id: String,
    task: String,
    revision: u64,
    to: String,
    objective: String,
    #[serde(default)]
    completed: Vec<String>,
    #[serde(default)]
    decisions: Vec<String>,
    #[serde(default)]
    pending: Vec<String>,
    #[serde(default)]
    refs: Vec<String>,
    #[serde(default)]
    cursor: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Offer {
    from: String,
    proposal: Proposal,
    status: String,
    #[serde(default)]
    inherited: Vec<String>,
    #[serde(default)]
    generation: String,
    #[serde(default)]
    updated_ms: u64,
}

impl Offer {
    pub(super) fn task(&self) -> &str {
        &self.proposal.task
    }

    pub(super) fn refs(&self) -> impl Iterator<Item = &str> {
        self.proposal.refs.iter().map(String::as_str)
    }

    fn status(&self, tasks: &Records<String, (String, Task)>) -> &str {
        if self.status == "pending"
            && !tasks.get(self.task()).is_some_and(|(owner, task)| {
                owner == &self.from && task.revision == self.proposal.revision
            })
        {
            "stale"
        } else {
            &self.status
        }
    }

    fn view(&self, tasks: &Records<String, (String, Task)>) -> Value {
        json!({"from":self.from,"proposal":self.proposal,"status":self.status(tasks),"generation":self.generation})
    }
}

impl Conversation {
    pub(super) fn offers(&self, who: &Identity) -> impl Iterator<Item = &str> {
        self.offers
            .values()
            .filter(move |o| o.proposal.to == who.agent && o.status(&self.tasks) == "pending")
            .map(|o| o.proposal.id.as_str())
    }

    pub(super) fn prune_offers(&mut self, who: &Identity, before: u64) -> usize {
        let old = self.offers.len();
        self.offers.retain(|_, o| {
            o.from != who.agent || o.updated_ms > before || o.status(&self.tasks) == "pending"
        });
        old - self.offers.len()
    }

    pub(super) fn transfer(
        &mut self,
        who: &Identity,
        req: Request,
        out: &mut Vec<Event>,
        limit: usize,
    ) -> ResultData {
        if req.op == "handoff" {
            let mut params = req.params;
            let id = params["id"]
                .as_str()
                .ok_or_else(|| invalid("invalid handoff"))?;
            let old = self.offers.get(id);
            let mut inherited = Vec::new();
            if let Some(old) = old {
                // A retry must reproduce the original offer even after a transfer.
                let saved = json!(old.proposal);
                for key in &old.inherited {
                    if params.get(key).is_none() {
                        params[key] = saved[key].clone();
                    }
                }
            } else if let Some((owner, _)) =
                params["task"].as_str().and_then(|id| self.tasks.get(id))
                && owner == &who.agent
                && let Some(n) = self.notes.get(params["task"].as_str().unwrap())
            {
                for (key, values) in [
                    ("completed", &n.completed),
                    ("decisions", &n.decisions),
                    ("pending", &n.pending),
                ] {
                    if params.get(key).is_none() {
                        params[key] = json!(values);
                        inherited.push(key.to_owned());
                    }
                }
            }
            if crate::protocol::size::json_len(&params) > self.frame_budget.min(96_000) {
                return Err(invalid("handoff exceeds capsule budget"));
            }
            let p: Proposal = parse(params)?;
            if !valid(&p.id) || !valid(&p.to) || p.to == who.agent || p.objective.trim().is_empty()
            {
                return Err(invalid("invalid handoff"));
            }
            if let Some(old) = old {
                return if old.from == who.agent && old.proposal == p {
                    Ok(old.view(&self.tasks))
                } else {
                    Err(invalid("handoff id conflict"))
                };
            }
            if self.offers.len() >= limit {
                return Err(full());
            }
            if self.jobs.contains_key(&p.task) {
                return Err(invalid("claim queued tasks instead"));
            }
            let (owner, task) = self.tasks.get(&p.task).ok_or_else(missing)?;
            if *owner != who.agent {
                return Err(denied());
            }
            if task.revision != p.revision {
                return Err(invalid("stale revision"));
            }
            for key in &p.refs {
                self.check_ref(who, key, &p.to)?;
            }
            let generation = crate::new_generation();
            notify(
                out,
                who,
                &p.to,
                "handoff",
                json!({"id":p.id,"from":who.agent,"task":p.task,"generation":generation}),
            );
            let offer = Offer {
                from: who.agent.clone(),
                proposal: p,
                status: "pending".into(),
                inherited,
                generation,
                updated_ms: registry::now(),
            };
            let result = offer.view(&self.tasks);
            self.offers.insert(offer.proposal.id.clone(), offer);
            return Ok(result);
        }
        self.decide_handoff(who, req, out)
    }

    fn decide_handoff(&mut self, who: &Identity, req: Request, out: &mut Vec<Event>) -> ResultData {
        let id = req.params["id"].as_str().ok_or_else(missing)?;
        let offer = self.offers.get(id).ok_or_else(missing)?;
        let p = &offer.proposal;
        let recipient = p.to == who.agent;
        if !recipient && offer.from != who.agent {
            let mut error = denied();
            if req.op == "handoff.get" {
                // A replayed ID may now belong to a different pair. Keep
                // this distinct from loss of session access in the host.
                error.data = Some(json!({"reason":"not_participant"}));
            }
            return Err(error);
        }
        if req
            .params
            .get("generation")
            .is_some_and(|g| g != &offer.generation)
        {
            return Err(missing());
        }
        let status = match req.op.as_str() {
            "handoff.get" => return Ok(offer.view(&self.tasks)),
            "handoff.accept" if recipient => "accepted",
            "handoff.decline" if recipient => "declined",
            "handoff.cancel" if !recipient => "cancelled",
            _ => return Err(denied()),
        };
        if offer.status == status {
            return Ok(offer.view(&self.tasks));
        }
        if offer.status != "pending" {
            return Err(invalid("handoff closed"));
        }
        if status == "accepted" {
            self.accept_handoff(who, id, out)?;
        }
        let offer = self.offers.get_mut(id).unwrap();
        let p = &offer.proposal;
        offer.status = status.into();
        offer.updated_ms = registry::now();
        let target = if recipient { &offer.from } else { &p.to };
        notify(
            out,
            who,
            target,
            "handoff",
            json!({"id":id,"task":p.task,"from":who.agent,"status":status,"generation":offer.generation}),
        );
        Ok(offer.view(&self.tasks))
    }

    fn accept_handoff(
        &mut self,
        who: &Identity,
        id: &str,
        out: &mut Vec<Event>,
    ) -> Result<(), Response> {
        let offer = &self.offers[id];
        let p = &offer.proposal;
        // Access may have expired or been revoked since the offer was made.
        // Leave the offer pending so the recipient can retry after renewal.

        for key in &p.refs {
            self.check_ref(who, key, &offer.from)?;
        }
        let (owner, task) = self.tasks.get_mut(&p.task).ok_or_else(missing)?;
        if *owner != offer.from || task.revision != p.revision {
            return Err(invalid("stale revision"));
        }
        task.revision += 1;
        *owner = who.agent.clone();
        if task.status.as_deref() == Some("done") {
            self.finished_tasks.insert(p.task.clone(), registry::now());
        }
        // Only transfer data that the recipient could inspect before accepting.
        self.notes.insert(
            p.task.clone(),
            context::Notes {
                objective: p.objective.clone(),
                pending: p.pending.clone(),
                completed: p.completed.clone(),
                decisions: p.decisions.clone(),
                refs: p.refs.clone(),
                ..context::Notes::default()
            },
        );
        out.push(change(
            &who.session_id,
            "task.changed",
            json!({"id":task.id}),
        ));
        registry::release_files(&mut self.leases, task, &offer.from, &who.session_id, out);
        Ok(())
    }
}
