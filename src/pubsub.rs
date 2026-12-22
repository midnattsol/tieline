//! Topic-filtered in-process pub-sub [`EventBus`] for `tieline` servers.
//!
//! Servers can attach an [`EventBus`] to [`crate::ServerConfig`] so persistent client sessions can
//! subscribe to topic patterns (exact names, `"*"`, or prefix wildcards like `"review.*"`) via the
//! built-in `"subscribe"` / `"unsubscribe"` ops and receive asynchronous push [`Event`] frames.

mod changes;
mod publish;
pub use changes::ChangePublisher;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[cfg(any(unix, windows))]
use crate::protocol::{ErrorCode, Response};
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

/// Acknowledgement sent before retained events, followed by live events.
#[derive(Debug, Clone, Deserialize)]
pub struct ReplaySubscription {
    /// Identifier for unsubscribe.
    pub subscription_id: u64,
    /// Bus lifetime identifier. Save alongside the last processed sequence.
    pub epoch: String,
    /// Sequence at registration. Safe to checkpoint after consuming all replayed frames.
    pub head: u64,
    /// Number of matching historical events immediately following this response.
    pub replayed: usize,
}

type Authorization = Arc<(Request, PeerCred)>;
type Filter = dyn Fn(PeerCred, &Request, &Event) -> bool + Send + Sync;

mod delivery;
mod subscriptions;
use delivery::{Delivery, Queue};
struct SubscriberEntry {
    active: Arc<AtomicBool>,
    auth: Option<Authorization>,
    queue: Option<Queue>,
    id: u64,
    topics: Vec<String>,
    sender: EventSender,
}

type SubscribeAuthFn = dyn Fn(&Request, PeerCred) -> Result<(), String> + Send + Sync;

struct History {
    #[cfg(any(unix, windows, feature = "agents"))]
    epoch: String,
    capacity: usize,
    events: VecDeque<Arc<Event>>,
}

struct BusInner {
    history: Option<Mutex<History>>,
    publish_order: Mutex<()>,
    queue_capacity: AtomicU64,
    next_sub_id: AtomicU64,
    next_seq: AtomicU64,
    max_subscribers: usize,
    publish_timeout_ms: AtomicU64,
    entries: Mutex<Vec<Arc<SubscriberEntry>>>,
    filter: Mutex<Option<Arc<Filter>>>,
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
        Self::with_limits(max_subscribers, 0)
    }

    /// Whether this bus retains a replay window.
    pub fn supports_replay(&self) -> bool {
        self.inner.history.is_some()
    }

    /// Enables ordered replay of the last `capacity` events. Zero disables replay.
    /// On these buses the bus owns `Event.seq`, including for pre-built events.
    pub fn with_history(capacity: usize) -> Self {
        Self::with_limits(DEFAULT_MAX_SUBSCRIBERS, capacity)
    }

    /// Configures both subscription and replay limits.
    pub fn with_limits(max_subscribers: usize, capacity: usize) -> Self {
        let history = (capacity > 0).then(|| {
            Mutex::new(History {
                #[cfg(any(unix, windows, feature = "agents"))]
                epoch: crate::new_generation(),
                capacity,
                events: VecDeque::new(),
            })
        });
        Self {
            inner: Arc::new(BusInner {
                history,
                publish_order: Mutex::new(()),
                queue_capacity: AtomicU64::new(0),
                next_sub_id: AtomicU64::new(1),
                next_seq: AtomicU64::new(1),
                max_subscribers: max_subscribers.max(1),
                publish_timeout_ms: AtomicU64::new(DEFAULT_PUBLISH_TIMEOUT.as_millis() as u64),
                entries: Mutex::new(Vec::new()),
                filter: Mutex::new(None),
                subscribe_auth: Mutex::new(None),
            }),
        }
    }

    #[cfg(feature = "agents")]
    pub(crate) fn epoch(&self) -> String {
        self.inner
            .history
            .as_ref()
            .map(|h| h.lock().unwrap().epoch.clone())
            .unwrap_or_default()
    }

    #[cfg(feature = "persistence")]
    pub(crate) fn restore(&self, epoch: &str, head: u64, events: &VecDeque<Event>) {
        if let Some(h) = &self.inner.history {
            let mut h = h.lock().unwrap();
            h.epoch = epoch.to_owned();
            h.events = events.iter().cloned().map(Arc::new).collect();
            self.inner.next_seq.store(head + 1, Ordering::Relaxed);
        }
    }

    /// Filters individual events for authenticated and anonymous wire subscriptions.
    /// Return false to skip a frame without disconnecting. Keep this predicate fast
    /// and non-reentrant. Direct subscribe() calls without peer context fail closed.
    pub fn with_event_filter<F>(self, filter: F) -> Self
    where
        F: Fn(PeerCred, &Request, &Event) -> bool + Send + Sync + 'static,
    {
        *self.inner.filter.lock().unwrap() = Some(Arc::new(filter));
        self
    }

    pub(crate) fn visible(&self, peer: PeerCred, req: &Request, event: &Event) -> bool {
        let filter = self.inner.filter.lock().unwrap().clone();
        filter.is_none_or(|f| f(peer, req, event))
    }

    fn accepts(&self, auth: &Option<Authorization>, event: &Event) -> bool {
        match auth {
            Some(a) => self.visible(a.1, &a.0, event),
            None => self.inner.filter.lock().unwrap().is_none(),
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

    /// Enables bounded asynchronous delivery for new sessions. Publishing counts
    /// accepted frames. On overflow the subscriber must resume from its checkpoint.
    pub fn with_delivery_queue(self, capacity: usize) -> Self {
        self.inner
            .queue_capacity
            .store(capacity as u64, Ordering::Release);
        self
    }

    fn allowed(&self, auth: &Option<Authorization>) -> bool {
        auth.as_ref()
            .is_none_or(|a| self.authorize_subscribe(&a.0, a.1).is_ok())
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, Vec<Arc<SubscriberEntry>>> {
        self.inner
            .entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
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
