//! Topic-filtered in-process pub-sub [`EventBus`] for `tieline` servers.
//!
//! Servers can attach an [`EventBus`] to [`crate::ServerConfig`] so persistent client sessions can
//! subscribe to topic patterns (exact names, `"*"`, or prefix wildcards like `"review.*"`) via the
//! built-in `"subscribe"` / `"unsubscribe"` ops and receive asynchronous push [`Event`] frames.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{Event, Request};
use crate::transport::{EventSender, PeerCred};

/// Default upper bound on concurrent active subscriptions per [`EventBus`].
pub const DEFAULT_MAX_SUBSCRIBERS: usize = 64;
/// Default per-subscriber write timeout when fanning out events in [`EventBus::publish_event`].
pub const DEFAULT_PUBLISH_TIMEOUT: Duration = Duration::from_secs(1);

/// Metadata describing an active subscription registered on an [`EventBus`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Subscription {
    /// Unique subscription identifier assigned by the bus.
    pub id: u64,
    /// Normalized topic patterns matched for this subscription.
    pub topics: Vec<String>,
}

struct SubscriberEntry {
    id: u64,
    topics: Vec<String>,
    sender: EventSender,
}

type SubscribeAuthFn = dyn Fn(&Request, PeerCred) -> Result<(), String> + Send + Sync;

struct BusInner {
    next_sub_id: AtomicU64,
    next_seq: AtomicU64,
    max_subscribers: usize,
    publish_timeout_ms: AtomicU64,
    entries: Mutex<Vec<SubscriberEntry>>,
    subscribe_auth: Mutex<Option<Arc<SubscribeAuthFn>>>,
}

/// Thread-safe, cloneable pub-sub fan-out bus for pushing [`Event`] frames to subscribed sessions.
#[derive(Clone)]
pub struct EventBus {
    inner: Arc<BusInner>,
}

impl std::fmt::Debug for EventBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventBus")
            .field("subscribers", &self.subscriber_count())
            .field("max_subscribers", &self.inner.max_subscribers)
            .finish()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new()
    }
}

impl EventBus {
    /// Creates an empty [`EventBus`] with [`DEFAULT_MAX_SUBSCRIBERS`] capacity.
    pub fn new() -> Self {
        Self::with_max_subscribers(DEFAULT_MAX_SUBSCRIBERS)
    }

    /// Creates an empty [`EventBus`] capped at `max_subscribers` concurrent subscriptions.
    pub fn with_max_subscribers(max_subscribers: usize) -> Self {
        Self {
            inner: Arc::new(BusInner {
                next_sub_id: AtomicU64::new(1),
                next_seq: AtomicU64::new(1),
                max_subscribers: max_subscribers.max(1),
                publish_timeout_ms: AtomicU64::new(DEFAULT_PUBLISH_TIMEOUT.as_millis() as u64),
                entries: Mutex::new(Vec::new()),
                subscribe_auth: Mutex::new(None),
            }),
        }
    }

    /// Attaches an optional authorization hook evaluated on every `"subscribe"` request.
    pub fn with_subscribe_auth<F>(self, auth: F) -> Self
    where
        F: Fn(&Request, PeerCred) -> Result<(), String> + Send + Sync + 'static,
    {
        self.set_subscribe_auth(auth);
        self
    }

    /// Installs or replaces the authorization hook evaluated on every `"subscribe"` request.
    pub fn set_subscribe_auth<F>(&self, auth: F)
    where
        F: Fn(&Request, PeerCred) -> Result<(), String> + Send + Sync + 'static,
    {
        *self
            .inner
            .subscribe_auth
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(auth));
    }

    /// Removes any configured `"subscribe"` authorization hook.
    pub fn clear_subscribe_auth(&self) {
        *self
            .inner
            .subscribe_auth
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
    }

    pub(crate) fn authorize_subscribe(&self, req: &Request, peer: PeerCred) -> Result<(), String> {
        let hook = self
            .inner
            .subscribe_auth
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        match hook {
            Some(auth) => auth(req, peer),
            None => Ok(()),
        }
    }

    /// Overrides the per-subscriber write timeout used during [`Self::publish`] fan-out
    /// so stalled consumers are pruned quickly instead of blocking healthy subscribers.
    pub fn with_publish_timeout(self, timeout: Duration) -> Self {
        let ms = timeout.as_millis().clamp(1, u64::MAX as u128) as u64;
        self.inner.publish_timeout_ms.store(ms, Ordering::Release);
        self
    }

    /// Returns the configured per-subscriber write timeout for [`Self::publish`] fan-out.
    pub fn publish_timeout(&self) -> Duration {
        Duration::from_millis(self.inner.publish_timeout_ms.load(Ordering::Acquire))
    }

    /// Registers `sender` for `topics` (defaults to `["*"]` when empty).
    ///
    /// Returns `None` if the bus is at capacity after pruning disconnected subscribers.
    pub fn subscribe(&self, sender: &EventSender, topics: Vec<String>) -> Option<Subscription> {
        let normalized = normalize_topics(topics);
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        entries.retain(|e| !e.sender.is_closed());
        if entries.len() >= self.inner.max_subscribers {
            return None;
        }
        let id = self.inner.next_sub_id.fetch_add(1, Ordering::AcqRel);
        entries.push(SubscriberEntry {
            id,
            topics: normalized.clone(),
            sender: sender.clone(),
        });
        Some(Subscription {
            id,
            topics: normalized,
        })
    }

    /// Removes a single subscription by `id`. Returns `true` if it existed.
    pub fn unsubscribe(&self, id: u64) -> bool {
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let before = entries.len();
        entries.retain(|e| e.id != id);
        entries.len() != before
    }

    /// Removes a single subscription by `id` only if it belongs to `sender`.
    pub(crate) fn unsubscribe_for_sender(&self, sender: &EventSender, id: u64) -> bool {
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let before = entries.len();
        entries.retain(|e| !(e.id == id && e.sender.same_session(sender)));
        entries.len() != before
    }

    /// Removes all subscriptions owned by `sender` (e.g. on client disconnect).
    pub fn unsubscribe_sender(&self, sender: &EventSender) -> usize {
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let before = entries.len();
        entries.retain(|e| !e.sender.same_session(sender));
        before - entries.len()
    }

    /// Returns `true` if `sender` currently holds at least one active subscription.
    pub(crate) fn has_active_for(&self, sender: &EventSender) -> bool {
        let entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        entries
            .iter()
            .any(|e| !e.sender.is_closed() && e.sender.same_session(sender))
    }

    /// Returns the current number of non-closed subscriptions.
    pub fn subscriber_count(&self) -> usize {
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        entries.retain(|e| !e.sender.is_closed());
        entries.len()
    }

    /// Publishes an event for `topic` with JSON `data`, assigning a monotonic `seq` number.
    ///
    /// Returns the number of live subscribers that successfully received the frame.
    pub fn publish(&self, topic: impl Into<String>, data: Value) -> usize {
        self.publish_event(Event::new(topic, data))
    }

    /// Publishes a pre-built [`Event`], filling `seq` if unset, and prunes dead subscribers.
    ///
    /// Returns the number of live subscribers that successfully received the frame.
    pub fn publish_event(&self, mut event: Event) -> usize {
        if event.seq.is_none() {
            let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
            event = event.with_seq(seq);
        }
        let targets: Vec<EventSender> = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            entries.retain(|e| !e.sender.is_closed());
            let mut unique: Vec<EventSender> = Vec::new();
            for entry in entries.iter() {
                if entry
                    .topics
                    .iter()
                    .any(|pat| topic_matches(pat, &event.event))
                    && !unique.iter().any(|s| s.same_session(&entry.sender))
                {
                    unique.push(entry.sender.clone());
                }
            }
            unique
        };

        let publish_timeout = self.publish_timeout();
        let mut delivered = 0usize;
        let mut had_failure = false;
        for sender in targets {
            if sender.send_timeout(&event, publish_timeout).is_ok() {
                delivered += 1;
            } else {
                had_failure = true;
            }
        }
        if had_failure {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            entries.retain(|e| !e.sender.is_closed());
        }
        delivered
    }
}

/// Returns `true` when `topic` matches `pattern` (`"*"`, `"prefix.*"`, or exact string).
pub fn topic_matches(pattern: &str, topic: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix(".*") {
        return topic == prefix
            || (topic.starts_with(prefix) && topic.as_bytes().get(prefix.len()) == Some(&b'.'));
    }
    pattern == topic
}

fn normalize_topics(topics: Vec<String>) -> Vec<String> {
    let mut cleaned: Vec<String> = topics
        .into_iter()
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
        .collect();
    if cleaned.is_empty() {
        cleaned.push("*".to_owned());
    }
    cleaned.sort();
    cleaned.dedup();
    cleaned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_matching_handles_exact_prefix_wildcard_and_star() {
        assert!(topic_matches("*", "review.completed"));
        assert!(topic_matches("review.*", "review.completed"));
        assert!(topic_matches("review.*", "review.triaged.batch"));
        assert!(topic_matches("review.*", "review"));
        assert!(!topic_matches("review.*", "reviewer.started"));
        assert!(topic_matches("proposal.created", "proposal.created"));
        assert!(!topic_matches("proposal.created", "proposal.resolved"));
    }
}
