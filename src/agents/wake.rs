//! A private, payload-free edge trigger over the committed event ring.
//! The mailbox remains authoritative. Nothing here consumes a message.
use super::*;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Filter {
    epoch: String,
    from: Option<Vec<String>>,
    kinds: Option<Vec<String>>,
}

impl Runtime {
    pub(super) fn wake(
        &self,
        who: &Identity,
        req: &Request,
        sender: &crate::EventSender,
    ) -> ResultData {
        let mut cursor = req
            .cursor
            .ok_or_else(|| invalid("expected snapshot cursor"))?;
        let filter: Filter = parse(req.params.clone())?;
        let kinds = filter.kinds.unwrap_or_else(|| {
            [
                "grant", "ping", "question", "answer", "blocked", "done", "handoff",
            ]
            .into_iter()
            .map(String::from)
            .collect()
        });
        if kinds.is_empty()
            || kinds.len() > 10
            || kinds.iter().any(|k| {
                !matches!(
                    k.as_str(),
                    "grant"
                        | "ping"
                        | "question"
                        | "answer"
                        | "blocked"
                        | "done"
                        | "handoff"
                        | "signal"
                        | "progress"
                        | "ack"
                )
            })
            || filter.from.as_ref().is_some_and(|names| {
                names.is_empty() || names.len() > 64 || !names.iter().all(|n| valid(n))
            })
        {
            return Err(invalid("invalid wake filter"));
        }
        let prefix = format!("agent.{}.{}.", who.session_id, who.agent);
        let mut wait = wait::context(sender, "agent.wake", req.timeout_ms);
        let mut state = self.state.lock().unwrap();
        if self.history == 0 {
            return Err(invalid("wake requires history"));
        }
        if filter.epoch != state.epoch {
            return Err(Response::resume_error("stream reset", "stream_reset"));
        }
        loop {
            wait.check_cancelled()?;
            if self.failed(&state) {
                return Err(unavailable());
            }
            // One edge covers the entire burst. Check the newest frames first.
            let ready = state
                .events_after(cursor)
                .ok_or_else(|| state.cursor_error(cursor))?
                .rev()
                .any(|frame| {
                    let Some(topic) = frame.event.strip_prefix(&prefix) else {
                        return false;
                    };
                    let kind = topic.split('.').next().unwrap();
                    kinds.iter().any(|k| k == kind)
                        && filter
                            .from
                            .as_ref()
                            .is_none_or(|names| names.iter().any(|n| frame.data["from"] == *n))
                });
            cursor = state.head;
            if ready {
                return Ok(json!({"epoch":state.epoch,"cursor":cursor}));
            }
            state = wait.park(
                &self.state,
                &self.changed,
                state,
                Duration::from_millis(100),
                None,
            )?;
        }
    }
}
