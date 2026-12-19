//! Ordered fan-out and session deduplication.
use super::*;

impl EventBus {
    /// Publishes an event for `topic` with JSON `data`, assigning a monotonic `seq` number.
    ///
    /// Returns the number of live subscribers that successfully received the frame.
    pub fn publish(&self, topic: impl Into<String>, data: Value) -> usize {
        self.publish_event(Event::new(topic, data))
    }

    /// Publishes a pre-built [`Event`], filling `seq` if unset, and prunes dead subscribers.
    ///
    /// Returns the number of live subscribers that successfully received the frame.
    pub fn publish_event(&self, event: Event) -> usize {
        self.dispatch(event, None)
    }

    /// Keep only the newest queued state per (topic, key) per session.
    /// Synchronous delivery and retained history still include every event.
    pub fn publish_latest(
        &self,
        topic: impl Into<String>,
        key: impl ToString,
        data: Value,
    ) -> usize {
        self.dispatch(Event::new(topic, data), Some(key.to_string().into()))
    }

    fn dispatch(&self, mut event: Event, latest: Option<Arc<str>>) -> usize {
        // Preserve wire order across concurrent publishers only when replay is enabled.
        let _order = self.inner.history.as_ref().map(|_| {
            self.inner
                .publish_order
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
        });
        let mut history = self
            .inner
            .history
            .as_ref()
            .map(|h| h.lock().unwrap_or_else(PoisonError::into_inner));
        if history.is_some() || event.seq.is_none() {
            let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
            event = event.with_seq(seq);
        }
        let event = Arc::new(event);
        if let Some(h) = history.as_mut() {
            if h.events.len() == h.capacity {
                h.events.pop_front();
            }
            h.events.push_back(event.clone());
        }
        let targets: Vec<Arc<SubscriberEntry>> = {
            let mut entries = self.entries();
            entries.retain(|e| !e.sender.is_closed());
            let mut matching = Vec::new();
            for entry in entries.iter() {
                if entry
                    .topics
                    .iter()
                    .any(|pat| topic_matches(pat, &event.event))
                {
                    matching.push(entry.clone());
                }
            }
            matching
        };

        drop(history);
        let publish_timeout = self.publish_timeout();
        let mut delivered: Vec<&EventSender> = Vec::with_capacity(targets.len());
        let mut had_failure = false;
        // Encode lazily after authorization. Coalesced or filtered events
        // may never reach a writer, and a single target needs no cache.
        let encoded = (targets.len() > 1).then(|| Arc::new(OnceLock::new()));
        for entry in &targets {
            let sender = &entry.sender;
            if delivered.iter().any(|s| s.same_session(sender)) {
                continue;
            }
            let accepted = if !self.allowed(&entry.auth) {
                false
            } else if !self.accepts(&entry.auth, &event) {
                continue;
            } else if let Some(queue) = &entry.queue {
                queue.push(Delivery {
                    event: event.clone(),
                    encoded: encoded.clone(),
                    auth: entry.auth.clone(),
                    latest: latest.clone(),
                })
            } else {
                sender
                    .send_published(&event, publish_timeout, encoded.as_deref())
                    .is_ok()
            };
            if accepted {
                delivered.push(sender);
            } else {
                // A failed live frame must not be skipped by a later checkpoint.
                sender.disconnect();
                had_failure = true;
            }
        }
        if had_failure {
            self.remove_matching(|e| e.sender.is_closed());
        }
        delivered.len()
    }
}
