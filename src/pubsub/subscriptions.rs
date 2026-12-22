use super::*;

impl EventBus {
    /// Registers `sender` for `topics` (defaults to `["*"]` when empty).
    ///
    /// Returns `None` if the bus is at capacity after pruning disconnected subscribers.
    pub fn subscribe(&self, sender: &EventSender, topics: Vec<String>) -> Option<Subscription> {
        self.add(sender, topics, None)
    }

    fn add(
        &self,
        sender: &EventSender,
        topics: Vec<String>,
        auth: Option<Authorization>,
    ) -> Option<Subscription> {
        let normalized = normalize_topics(topics);
        let mut entries = self.entries();
        entries.retain(|e| !e.sender.is_closed());
        if entries.len() >= self.inner.max_subscribers {
            return None;
        }
        let id = self.inner.next_sub_id.fetch_add(1, Ordering::AcqRel);
        let queue = entries
            .iter()
            .find(|e| e.sender.same_session(sender))
            .map(|e| e.queue.clone())
            .unwrap_or_else(|| self.queue(sender));
        if queue.is_none() && self.inner.queue_capacity.load(Ordering::Acquire) > 0 {
            return None;
        }
        entries.push(Arc::new(SubscriberEntry {
            active: Arc::new(AtomicBool::new(true)),
            queue,
            auth,
            id,
            topics: normalized.clone(),
            sender: sender.clone(),
        }));
        Some(Subscription {
            id,
            topics: normalized,
        })
    }

    // The transport holds this session's writer until the acknowledgement and
    // snapshot are flushed. Publishers only hold history while selecting targets.
    #[cfg(any(unix, windows))]
    pub(crate) fn register(
        &self,
        sender: &EventSender,
        topics: Vec<String>,
        req: &Request,
        peer: PeerCred,
    ) -> Result<(Response, Vec<Arc<Event>>), Response> {
        let history = self
            .inner
            .history
            .as_ref()
            .map(|h| h.lock().unwrap_or_else(PoisonError::into_inner));
        let epoch = req.params.get("epoch");
        let mut replay = Vec::new();
        let topics = normalize_topics(topics);
        let mut data = serde_json::json!({});
        if let Some(h) = history.as_ref() {
            if epoch.is_some_and(|e| e.as_str() != Some(&h.epoch)) {
                return Err(Response::resume_error("stream reset", "stream_reset"));
            }
            let end = self.inner.next_seq.load(Ordering::Relaxed) - 1;
            let start = req.cursor.unwrap_or(end);
            if start > end || start < end - h.events.len() as u64 {
                return Err(Response::resume_error(
                    "cursor outside retained history",
                    if start > end {
                        "cursor_future"
                    } else {
                        "cursor_expired"
                    },
                ));
            }
            if req.cursor.is_some() && self.has_active_for(sender) {
                return Err(Response::err(
                    ErrorCode::InvalidRequest,
                    "resume requires a fresh session",
                ));
            }
            replay.extend(
                h.events
                    .iter()
                    .rev()
                    .take((end - start) as usize)
                    .rev()
                    .filter(|e| topics.iter().any(|t| topic_matches(t, &e.event)))
                    .cloned(),
            );
            data = serde_json::json!({"epoch":h.epoch, "head":end,"replayed":replay.len()});
        } else if req.cursor.is_some() || epoch.is_some() {
            return Err(Response::err(ErrorCode::InvalidRequest, "replay disabled"));
        }
        let sub = self
            .add(sender, topics, Some(Arc::new((req.clone(), peer))))
            .ok_or_else(|| Response::err(ErrorCode::Busy, "too many active subscribers"))?;
        drop(history);
        if !replay.is_empty() {
            replay.retain(|e| self.visible(peer, req, e));
            data["replayed"] = replay.len().into();
        }
        data["subscription_id"] = sub.id.into();
        data["topics"] = sub.topics.into();
        Ok((Response::ok(data), replay))
    }

    pub(super) fn remove_matching(&self, matches: impl Fn(&SubscriberEntry) -> bool) -> usize {
        let mut entries = self.entries();
        let before = entries.len();
        entries.retain(|e| {
            if !matches(e) {
                return true;
            }
            e.active.store(false, Ordering::Release);
            false
        });
        before - entries.len()
    }

    /// Disconnects existing subscriptions whose authorization now fails.
    pub fn revoke_unauthorized(&self) -> usize {
        let entries = self.entries().clone();
        let mut removed = 0;
        for entry in entries {
            if !self.allowed(&entry.auth) {
                // Detach before shutdown wakes session cleanup, which also removes entries.
                removed += self.unsubscribe_sender(&entry.sender);
                entry.sender.disconnect();
            }
        }
        removed
    }

    /// Remove a subscription by ID.
    pub fn unsubscribe(&self, id: u64) -> bool {
        self.remove_matching(|e| e.id == id) > 0
    }

    #[cfg(any(unix, windows))]
    pub(crate) fn unsubscribe_for_sender(&self, sender: &EventSender, id: u64) -> bool {
        self.remove_matching(|e| e.id == id && e.sender.same_session(sender)) > 0
    }

    /// Remove all subscriptions owned by a disconnecting session.
    pub fn unsubscribe_sender(&self, sender: &EventSender) -> usize {
        self.remove_matching(|e| e.sender.same_session(sender))
    }

    /// Returns `true` if `sender` currently holds at least one active subscription.
    #[cfg(any(unix, windows))]
    pub(crate) fn has_active_for(&self, sender: &EventSender) -> bool {
        let entries = self.entries();
        entries
            .iter()
            .any(|e| !e.sender.is_closed() && e.sender.same_session(sender))
    }

    /// Returns the current number of non-closed subscriptions.
    pub fn subscriber_count(&self) -> usize {
        let mut entries = self.entries();
        entries.retain(|e| !e.sender.is_closed());
        entries.len()
    }
}
