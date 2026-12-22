//! Compound waits share the mutation lock to avoid missed notifications.
use super::*;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Condition {
    Event { event: String },
    Task { task: String, status: String },
    Free { free: String },
}

pub(super) fn context<'a>(
    sender: &'a crate::EventSender,
    phase: &str,
    timeout: Option<u64>,
) -> crate::WaitContext<'a> {
    crate::WaitContext::new(
        sender,
        phase,
        Duration::from_millis(timeout.unwrap_or(30000).min(600000)),
    )
    .with_heartbeat(Duration::ZERO)
}

impl State {
    pub(super) fn cursor_error(&self, cursor: u64) -> Response {
        Response::resume_error(
            "cursor outside retained history",
            if cursor > self.head {
                "cursor_future"
            } else {
                "cursor_expired"
            },
        )
    }

    // Both wait variants must reject gaps before indexing the retained window.
    pub(super) fn events_after(
        &self,
        cursor: u64,
    ) -> Option<impl DoubleEndedIterator<Item = &Event>> {
        let start = self.head - self.events.len() as u64;
        (start..=self.head)
            .contains(&cursor)
            .then(|| self.events.range((cursor - start) as usize..))
    }
}

impl Runtime {
    pub(super) fn wait(
        &self,
        who: &Identity,
        req: Request,
        sender: &crate::EventSender,
    ) -> ResultData {
        let any: Vec<Condition> = parse(req.params["any"].clone())?;
        if any.is_empty() || any.len() > 32 {
            return Err(invalid("expected 1..32 conditions"));
        }
        let mut wait = context(sender, "wait.any", req.timeout_ms);
        let mut state = self.state.lock().unwrap();
        let mut cursor = req.cursor.unwrap_or(state.head);
        if req.params.get("epoch").is_some_and(|e| e != &state.epoch) {
            return Err(Response::resume_error("stream reset", "stream_reset"));
        }
        let topics: Vec<_> = any
            .iter()
            .enumerate()
            .filter_map(|(index, c)| {
                let Condition::Event { event } = c else {
                    return None;
                };
                let topic = if let Some(kind) = event.strip_prefix("agent.") {
                    format!("agent.{}.{}.{kind}", who.session_id, who.agent)
                } else if event.starts_with("task.") || event.starts_with("lease.") {
                    format!("coordination.{}.{event}", who.session_id)
                } else {
                    format!("agent.{}.{}.signal.{event}", who.session_id, who.agent)
                };
                Some((index, topic))
            })
            .collect();
        loop {
            if self.failed(&state) {
                return Err(unavailable());
            }
            wait.check_cancelled()?;
            // Match in sequence order so advancing the returned cursor cannot
            // skip an earlier frame matched by a lower-priority alternative.
            if !topics.is_empty() {
                if self.history == 0 {
                    return Err(invalid("event history unavailable"));
                }
                let events = state
                    .events_after(cursor)
                    .ok_or_else(|| state.cursor_error(cursor))?;
                for frame in events {
                    if let Some((index, _)) = topics.iter().find(|(_, topic)| *topic == frame.event)
                    {
                        return Ok(
                            json!({"index":index,"event":frame,"cursor":frame.seq,"epoch":state.epoch}),
                        );
                    }
                }
            }
            let session = state.sessions.get(&who.session_id);
            let mut sleep = Duration::from_millis(100);
            for (index, condition) in any.iter().enumerate() {
                match condition {
                    Condition::Event { .. } => continue,
                    Condition::Task { task, status } => {
                        if let Some((owner, t)) = session.and_then(|c| c.tasks.get(task))
                            && t.status.as_deref().unwrap_or("active") == status
                        {
                            return Ok(
                                json!({"index":index,"task":t,"owner":owner,"cursor":state.head,"epoch":state.epoch}),
                            );
                        }
                    }
                    Condition::Free { free } => {
                        let remaining = session
                            .and_then(|c| c.leases.get(free))
                            .map_or(0, |l| l.expires_ms.saturating_sub(registry::now()));
                        if remaining == 0 {
                            return Ok(
                                json!({"index":index,"free":free,"cursor":state.head,"epoch":state.epoch}),
                            );
                        }
                        sleep = sleep.min(Duration::from_millis(remaining));
                    }
                }
            }
            cursor = state.head;
            state = wait.park(&self.state, &self.changed, state, sleep, None)?;
        }
    }
}
