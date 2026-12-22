//! Removal is explicit for paired messages, handoffs, tasks and sealed data.
use super::*;
use std::collections::BTreeSet;

const ARCHIVE_TEXT_LIMIT: usize = 16 * 1024 * 1024;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Prune {
    before_ms: u64,
    #[serde(default)]
    answered: bool,
    #[serde(default)]
    done_tasks: bool,
    #[serde(default)]
    closed_handoffs: bool,
    #[serde(default)]
    sealed_resources: bool,
}

impl Conversation {
    #[cfg(feature = "persistence")]
    pub(super) fn restore_counts(&mut self) -> std::io::Result<()> {
        // Never free active slots on the strength of a dangling archive index.
        for id in self.archived.keys() {
            if !self.archived_pair_is_complete(id) {
                return Err(std::io::Error::other("incomplete archived message pair"));
            }
        }
        self.rebuild_counts();
        // Pre-retention snapshots have no finish time. Start the retention
        // window at upgrade rather than inventing a past completion time.
        for (id, (_, task)) in self.tasks.iter() {
            if task.status.as_deref() == Some("done")
                && !self.jobs.contains_key(id)
                && !self.finished_tasks.contains_key(id)
            {
                self.finished_tasks.insert(id.clone(), registry::now());
            }
        }
        Ok(())
    }

    #[cfg(feature = "persistence")]
    fn archived_pair_is_complete(&self, id: &str) -> bool {
        let Some(record) = self.messages.get(id).filter(|r| r.delivered) else {
            return false;
        };
        let (question, answer) = match record.kind.as_str() {
            "question" => (Some(id), record.answer_id.as_deref()),
            "answer" => (record.message.reply_to.as_deref(), Some(id)),
            _ => return false,
        };
        let (Some(q), Some(a)) = (question, answer) else {
            return false;
        };
        self.archived.contains_key(q)
            && self.archived.contains_key(a)
            && self
                .messages
                .get(q)
                .is_some_and(|r| r.kind == "question" && r.answer_id.as_deref() == Some(a))
            && self
                .messages
                .get(a)
                .is_some_and(|r| r.kind == "answer" && r.message.reply_to.as_deref() == Some(q))
    }

    pub(super) fn active_messages(&self) -> usize {
        self.messages.len() - self.archived.len()
    }

    fn rebuild_counts(&mut self) {
        self.sender_counts.clear();
        self.unanswered = 0;
        self.archived_text_bytes = 0;
        for (id, r) in self.messages.iter() {
            if self.archived.contains_key(id) {
                self.archived_text_bytes += r.message.text.len();
                continue;
            }
            *self.sender_counts.entry(r.from.clone()).or_default() += 1;
            self.unanswered += usize::from(r.kind == "question" && r.answer_id.is_none());
        }
    }

    pub(super) fn metrics(&self, who: &Identity, req: &Request, limit: usize) -> ResultData {
        let mut v = self.trace.query(who, req, self.frame_budget)?;
        let (sender_messages, sender_limit) = self.sender_quota(who, limit);
        v["capacity"] = json!({"per_collection":limit,"messages":self.active_messages(),
            "sender_messages":sender_messages,"sender_limit":sender_limit,
            "archived_messages":self.archived.len(),"archived_text_bytes":self.archived_text_bytes,
            "archive_text_limit":ARCHIVE_TEXT_LIMIT,
            "answers_reserved":self.unanswered,"tasks":self.tasks.len(),"offers":self.offers.len(),
            "resources":self.resources.len(),"resource_bytes":self.resources.values().map(|r|r.text.len()).sum::<usize>(),
            "grants":self.access.len(),"claims":self.claims.len(),"leases":self.leases.len(),"agents":self.agents.len()});
        #[cfg(feature = "persistence")]
        if req.params["timings"] == true {
            v["commits"] = self.timings.summary();
        }
        if req.params["sizes"] == true {
            v["session_json_bytes"] =
                json!(crate::protocol::size::serialized_len(self).map_err(|_| unavailable())?);
        }
        Ok(v)
    }

    fn prune_messages(
        &mut self,
        who: &Identity,
        options: &Prune,
        limit: usize,
    ) -> (usize, usize, bool) {
        let before = options.before_ms;
        let old = self.messages.len();
        let mut moved = 0;
        let mut full = false;
        // Only the asker can retire the pair, after acknowledging the answer.
        // Ordinary maintenance preserves both records and deduplication keys.
        let mut remove = Vec::new();
        for (id, q) in self.messages.iter() {
            let Some(answer) = &q.answer_id else { continue };
            if q.from != who.agent || q.created_ms > before {
                continue;
            }
            let Some(a) = self
                .messages
                .get(answer)
                .filter(|a| a.delivered && a.created_ms <= before)
            else {
                continue;
            };
            if options.answered {
                remove.push((id.clone(), answer.clone()));
            } else if !self.archived.contains_key(id) {
                let bytes = q.message.text.len() + a.message.text.len();
                if self.archived.len() + 2 > limit
                    || self.archived_text_bytes + bytes > ARCHIVE_TEXT_LIMIT
                {
                    full = true;
                    continue;
                }
                self.archived.insert(id.clone(), ());
                self.archived.insert(answer.clone(), ());
                self.archived_text_bytes += bytes;
                moved += 2;
            }
        }
        for (q, a) in remove {
            self.messages.remove(&q);
            self.messages.remove(&a);
            self.archived.remove(&q);
            self.archived.remove(&a);
        }
        self.messages.retain(|_, r| {
            r.from != who.agent
                || r.created_ms > before
                || !r.delivered
                || matches!(r.kind.as_str(), "question" | "answer")
        });
        if self.messages.len() != old || moved > 0 {
            self.rebuild_counts();
        }
        (old - self.messages.len(), moved, full)
    }

    fn prune_done(&mut self, who: &Identity, before: u64) -> usize {
        let referenced: BTreeSet<_> = self
            .offers
            .values()
            .map(|o| o.task())
            .chain(self.leases.values().filter_map(|l| l.task.as_deref()))
            .collect();
        let old = self.tasks.len();
        self.finished_tasks.retain(|id, at| {
            if *at <= before
                && !referenced.contains(id.as_str())
                && self.tasks.get(id).is_some_and(|(owner, t)| {
                    owner == &who.agent && t.status.as_deref() == Some("done")
                })
            {
                self.tasks.remove(id);
                self.notes.remove(id);
                return false;
            }
            true
        });
        old - self.tasks.len()
    }

    fn prune_sealed(&mut self, who: &Identity, before: u64) -> usize {
        let referenced: BTreeSet<_> = self
            .notes
            .values()
            .flat_map(|n| n.refs.iter().map(String::as_str))
            .chain(self.offers.values().flat_map(|o| o.refs()))
            .chain(self.access.values().map(|g| g.resource()))
            .collect();
        let old = self.resources.len();
        self.resources.retain(|k, r| {
            !r.sealed
                || r.owner != who.agent
                || r.updated_ms > before
                || referenced.contains(k.as_str())
        });
        old - self.resources.len()
    }

    pub(super) fn prune(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        p: &Value,
        limit: usize,
    ) -> ResultData {
        let options: Prune = parse(p.clone())?;
        let before = options.before_ms;
        if before > registry::now() {
            return Err(invalid("invalid cutoff"));
        }
        let jobs = self.prune_jobs(who, before);
        let (messages, archived, archive_full) = self.prune_messages(who, &options, limit);
        let grants = self.prune_access(who, before);
        let drafts = self.prune_drafts(who, before);
        let offers = if options.closed_handoffs {
            self.prune_offers(who, before)
        } else {
            0
        };
        let tasks = if options.done_tasks {
            self.prune_done(who, before)
        } else {
            0
        };
        let sealed = if options.sealed_resources {
            self.prune_sealed(who, before)
        } else {
            0
        };
        if jobs + tasks > 0 {
            out.push(change(
                &who.session_id,
                "task.pruned",
                json!({"count":jobs+tasks}),
            ))
        }
        Ok(
            json!({"jobs":jobs,"messages":messages,"archived":archived,"archive_full":archive_full,
                "grants":grants,"drafts":drafts,"handoffs":offers,"tasks":tasks,"sealed_resources":sealed}),
        )
    }
}
