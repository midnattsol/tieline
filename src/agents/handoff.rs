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
}

impl Conversation {
    pub(super) fn offers(&self, who: &Identity) -> impl Iterator<Item = &str> {
        self.offers
            .values()
            .filter(move |o| {
                o.status == "pending"
                    && o.proposal.to == who.agent
                    && self
                        .tasks
                        .get(&o.proposal.task)
                        .is_some_and(|(_, task)| task.revision == o.proposal.revision)
            })
            .map(|o| o.proposal.id.as_str())
    }

    pub(super) fn transfer(
        &mut self,
        who: &Identity,
        req: Request,
        out: &mut Vec<Event>,
        limit: usize,
    ) -> ResultData {
        if req.op == "handoff" {
            let p: Proposal = parse(req.params)?;
            if !valid(&p.id) || !valid(&p.to) || p.to == who.agent || p.objective.trim().is_empty()
            {
                return Err(invalid("invalid handoff"));
            }
            if let Some(old) = self.offers.get(&p.id) {
                return if old.from == who.agent && old.proposal == p {
                    Ok(json!(old))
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
            notify(
                out,
                who,
                &p.to,
                "handoff",
                json!({"id":p.id,"from":who.agent,"task":p.task}),
            );
            let offer = Offer {
                from: who.agent.clone(),
                proposal: p,
                status: "pending".into(),
            };
            let result = json!(offer);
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
            return Err(denied());
        }
        let status = match req.op.as_str() {
            "handoff.get" => return Ok(json!(offer)),
            "handoff.accept" if recipient => "accepted",
            "handoff.decline" if recipient => "declined",
            "handoff.cancel" if !recipient => "cancelled",
            _ => return Err(denied()),
        };
        if offer.status == status {
            return Ok(json!(offer));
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
        let target = if recipient { &offer.from } else { &p.to };
        notify(
            out,
            who,
            target,
            "handoff",
            json!({"id":id,"task":p.task,"from":who.agent,"status":status}),
        );
        Ok(json!(offer))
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
        if !self.notes.contains_key(&p.task) {
            self.notes.insert(p.task.clone(), context::Notes::default());
        }
        let notes = self.notes.get_mut(&p.task).unwrap();
        notes.objective.clone_from(&p.objective);
        notes.pending.clone_from(&p.pending);
        notes.completed.clone_from(&p.completed);
        notes.decisions.clone_from(&p.decisions);
        notes.refs.clone_from(&p.refs);
        out.push(change(
            &who.session_id,
            "task.changed",
            json!({"id":task.id}),
        ));
        registry::release_files(&mut self.leases, task, &offer.from, &who.session_id, out);
        Ok(())
    }
}
