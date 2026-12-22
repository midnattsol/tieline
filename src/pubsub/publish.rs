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
        let targets = self.targets(&event);
        drop(history);
        self.deliver(event, targets, latest, false)
    }

    fn targets(&self, event: &Event) -> Vec<Arc<SubscriberEntry>> {
        let mut entries = self.entries();
        entries.retain(|e| !e.sender.is_closed());
        entries
            .iter()
            .filter(|e| e.topics.iter().any(|pat| topic_matches(pat, &event.event)))
            .cloned()
            .collect()
    }

    // Only the coordinator writes this bus. Its write guard spans both
    // stages. Commit all replay positions together, snapshot subscribers,
    // then release coordinator state before callbacks or socket writes.
    #[cfg(feature = "agents")]
    pub(crate) fn stage_commit(&self, changes: Vec<Event>) -> impl FnOnce() + '_ {
        let mut history = self.inner.history.as_ref().map(|h| h.lock().unwrap());
        let events: Vec<_> = changes.into_iter().map(Arc::new).collect();
        if let Some(h) = history.as_mut() {
            for event in &events {
                let seq = event.seq.expect("committed sequence");
                debug_assert_eq!(seq, self.inner.next_seq.load(Ordering::Relaxed));
                self.inner.next_seq.store(seq + 1, Ordering::Relaxed);
                if h.events.len() == h.capacity {
                    h.events.pop_front();
                }
                h.events.push_back(event.clone());
            }
        }
        let subscribers = if events.is_empty() {
            vec![]
        } else {
            self.entries().clone()
        };
        drop(history);
        move || {
            for event in events {
                let targets = subscribers
                    .iter()
                    .filter(|e| e.topics.iter().any(|p| topic_matches(p, &event.event)))
                    .cloned()
                    .collect();
                self.deliver(event, targets, None, true);
            }
        }
    }

    fn deliver(
        &self,
        event: Arc<Event>,
        targets: Vec<Arc<SubscriberEntry>>,
        latest: Option<Arc<str>>,
        managed: bool,
    ) -> usize {
        let publish_timeout = self.publish_timeout();
        let mut delivered: Vec<&EventSender> = Vec::with_capacity(targets.len());
        let mut had_failure = false;
        // Encode lazily after authorization. Coalesced or filtered events
        // may never reach a writer, and a single target needs no cache.
        let encoded = (targets.len() > 1).then(|| Arc::new(OnceLock::new()));
        for entry in &targets {
            let sender = &entry.sender;
            if !entry.active.load(Ordering::Acquire)
                || delivered.iter().any(|s| s.same_session(sender))
            {
                continue;
            }
            // The coordinator owns its queue and has no event filter. Keep
            // host authorization on the delivery thread, outside write locks.
            let defer = managed && entry.queue.is_some();
            let accepted = if !defer && !self.allowed(&entry.auth) {
                false
            } else if !defer && !self.accepts(&entry.auth, &event) {
                continue;
            } else if let Some(queue) = &entry.queue {
                queue.push(Delivery {
                    active: entry.active.clone(),
                    event: event.clone(),
                    encoded: encoded.clone(),
                    auth: entry.auth.clone(),
                    latest: latest.clone(),
                })
            } else {
                sender
                    .send_published(&event, publish_timeout, encoded.as_deref(), &entry.active)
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
