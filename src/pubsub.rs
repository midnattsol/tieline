//! Topic-filtered in-process pub-sub [`EventBus`] for `tieline` servers.
//!
//! Servers can attach an [`EventBus`] to [`crate::ServerConfig`] so persistent client sessions can
//! subscribe to topic patterns (exact names, `"*"`, or prefix wildcards like `"review.*"`) via the
//! built-in `"subscribe"` / `"unsubscribe"` ops and receive asynchronous push [`Event`] frames.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::protocol::{ErrorCode, Event, Request, Response};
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

struct Delivery {
    event: Arc<Event>,
    auth: Option<Authorization>,
    latest: Option<Arc<str>>,
}

#[derive(Clone)]
struct Queue {
    pending: Arc<Mutex<VecDeque<Delivery>>>,
    wake: std::sync::mpsc::SyncSender<()>,
    capacity: usize,
}

impl Queue {
    // One wake per slot. Replacing a pending slot reuses its wake, but moves
    // the newer sequence to the back so checkpoints never skip other topics.
    fn push(&self, item: Delivery) -> bool {
        let mut pending = self.pending.lock().unwrap();
        if item.latest.is_some()
            && let Some(i) = pending
                .iter()
                .position(|p| p.latest == item.latest && p.event.event == item.event.event)
        {
            pending.remove(i);
        } else if pending.len() >= self.capacity || self.wake.try_send(()).is_err() {
            return false;
        }
        pending.push_back(item);
        true
    }
}

#[derive(Clone)]
struct SubscriberEntry {
    auth: Option<Authorization>,
    queue: Option<Queue>,
    id: u64,
    topics: Vec<String>,
    sender: EventSender,
}

type SubscribeAuthFn = dyn Fn(&Request, PeerCred) -> Result<(), String> + Send + Sync;

struct History {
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
    entries: Mutex<Vec<SubscriberEntry>>,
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

    /// Enables ordered replay of the last `capacity` events. Zero disables replay.
    /// On these buses the bus owns `Event.seq`, including for pre-built events.
    pub fn with_history(capacity: usize) -> Self {
        Self::with_limits(DEFAULT_MAX_SUBSCRIBERS, capacity)
    }

    /// Configures both subscription and replay limits.
    pub fn with_limits(max_subscribers: usize, capacity: usize) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let history = (capacity > 0).then(|| {
            let time = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            Mutex::new(History {
                epoch: format!(
                    "{}-{}-{}",
                    std::process::id(),
                    time.as_nanos(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                ),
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

    /// Disconnects existing subscriptions whose authorization now fails.
    pub fn revoke_unauthorized(&self) -> usize {
        let entries = self.inner.entries.lock().unwrap().clone();
        let mut removed = 0;
        for entry in entries {
            if !self.allowed(&entry.auth) {
                entry.sender.disconnect();
                removed += self.unsubscribe_sender(&entry.sender);
            }
        }
        removed
    }

    fn allowed(&self, auth: &Option<Authorization>) -> bool {
        auth.as_ref()
            .is_none_or(|a| self.authorize_subscribe(&a.0, a.1).is_ok())
    }

    fn queue(&self, sender: &EventSender) -> Option<Queue> {
        let capacity = self.inner.queue_capacity.load(Ordering::Acquire) as usize;
        if capacity == 0 {
            return None;
        }
        let (wake, rx) = std::sync::mpsc::sync_channel(capacity);
        let pending = Arc::new(Mutex::new(VecDeque::<Delivery>::new()));
        let queue = Queue {
            pending: pending.clone(),
            wake,
            capacity,
        };
        let sender = sender.clone();
        let weak = Arc::downgrade(&self.inner);
        std::thread::Builder::new()
            .name("tieline-delivery".into())
            .spawn(move || {
                while rx.recv().is_ok() {
                    let Delivery { event, auth, .. } = pending.lock().unwrap().pop_front().unwrap();
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let bus = EventBus { inner };
                    if !bus.allowed(&auth)
                        || (bus.accepts(&auth, &event)
                            && sender.send_timeout(&event, bus.publish_timeout()).is_err())
                    {
                        sender.disconnect();
                        break;
                    }
                }
            })
            .ok()?;
        Some(queue)
    }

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
        let queue = entries
            .iter()
            .find(|e| e.sender.same_session(sender))
            .map(|e| e.queue.clone())
            .unwrap_or_else(|| self.queue(sender));
        if queue.is_none() && self.inner.queue_capacity.load(Ordering::Acquire) > 0 {
            return None;
        }
        entries.push(SubscriberEntry {
            queue,
            auth,
            id,
            topics: normalized.clone(),
            sender: sender.clone(),
        });
        Some(Subscription {
            id,
            topics: normalized,
        })
    }

    // The transport holds this session's writer until the acknowledgement and
    // snapshot are flushed. Publishers only hold history while selecting targets.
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
                return Err(Response::err(ErrorCode::InvalidRequest, "stream reset"));
            }
            let end = self.inner.next_seq.load(Ordering::Relaxed) - 1;
            let start = req.cursor.unwrap_or(end);
            if start > end || start < end - h.events.len() as u64 {
                return Err(Response::err(
                    ErrorCode::InvalidRequest,
                    "cursor outside retained history",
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
        if let Some(h) = history.as_mut() {
            if h.events.len() == h.capacity {
                h.events.pop_front();
            }
            h.events.push_back(Arc::new(event.clone()));
        }
        let targets: Vec<SubscriberEntry> = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            entries.retain(|e| !e.sender.is_closed());
            let mut matching: Vec<SubscriberEntry> = Vec::new();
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
        let mut delivered: Vec<EventSender> = Vec::new();
        let mut had_failure = false;
        let event = Arc::new(event);
        for entry in targets {
            let sender = entry.sender;
            if delivered.iter().any(|s| s.same_session(&sender)) {
                continue;
            }
            let accepted = if !self.allowed(&entry.auth) {
                false
            } else if !self.accepts(&entry.auth, &event) {
                continue;
            } else if let Some(queue) = entry.queue {
                queue.push(Delivery {
                    event: event.clone(),
                    auth: entry.auth,
                    latest: latest.clone(),
                })
            } else {
                sender.send_timeout(&event, publish_timeout).is_ok()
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
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            entries.retain(|e| !e.sender.is_closed());
        }
        delivered.len()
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
