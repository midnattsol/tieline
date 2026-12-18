//! Suppress identical consecutive observations before building an event.
use super::EventBus;
use crate::Event;
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};

struct State<K, V> {
    values: HashMap<K, V>,
    insertion_order: VecDeque<K>,
    capacity: usize,
}

/// A typed, bounded change detector attached to one bus. Clones share state.
/// Keys identify resources across topic changes. Use separate publishers or
/// compound keys for independent properties and permission scopes.
pub struct ChangePublisher<K, V> {
    bus: EventBus,
    state: Arc<Mutex<State<K, V>>>,
}

impl<K, V> Clone for ChangePublisher<K, V> {
    fn clone(&self) -> Self {
        Self {
            bus: self.bus.clone(),
            state: self.state.clone(),
        }
    }
}

impl EventBus {
    /// Create an independent publisher retaining the latest value for up to
    /// `capacity` resources. Retain the handle across calls. When full, the
    /// oldest inserted key is forgotten. Zero disables suppression.
    ///
    /// ```
    /// use tieline::{Event, EventBus};
    /// use serde_json::json;
    /// let bus = EventBus::with_history(256);
    /// let panes = bus.changes::<u64, &'static str>(64);
    /// let update = |id, status: &'static str| {
    ///     panes.publish_if_changed(id, status, || {
    ///         Event::new(format!("pane.{status}"), json!({"pane_id": id}))
    ///     })
    /// };
    /// assert_eq!(update(7, "working"), Some(0)); // retained without listeners
    /// assert_eq!(update(7, "working"), None);
    /// assert_eq!(update(7, "done"), Some(0));
    /// assert_eq!(update(7, "working"), Some(0));
    /// assert!(panes.forget(&7));
    /// ```
    pub fn changes<K, V>(&self, capacity: usize) -> ChangePublisher<K, V> {
        ChangePublisher {
            bus: self.clone(),
            state: Arc::new(Mutex::new(State {
                values: HashMap::new(),
                insertion_order: VecDeque::new(),
                capacity,
            })),
        }
    }
}

impl<K: Eq + Hash + Clone, V: PartialEq> ChangePublisher<K, V> {
    /// Compare, build and publish in lock acquisition order across all clones.
    /// Returns None for an unchanged value, otherwise Some(delivery count).
    /// Suppressed samples consume neither sequence numbers nor replay slots.
    /// The builder and synchronous bus callbacks must not re-enter this
    /// publisher. Keep them short or enable the bus delivery queue for slow I/O.
    pub fn publish_if_changed(
        &self,
        key: K,
        value: V,
        build: impl FnOnce() -> Event,
    ) -> Option<usize> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = state.values.get_mut(&key);
        if previous.as_deref() == Some(&value) {
            return None;
        }
        let event = build();
        if let Some(previous) = previous {
            *previous = value;
        } else if state.capacity != 0 {
            if state.values.len() == state.capacity {
                let oldest = state.insertion_order.pop_front().unwrap();
                state.values.remove(&oldest);
            }
            state.insertion_order.push_back(key.clone());
            state.values.insert(key, value);
        }
        // Keep the lock through dispatch so A → B → A cannot be reordered.
        Some(self.bus.publish_event(event))
    }

    /// Remove one resource on close or reuse. Its next sample will be published.
    /// Already retained events remain subject to the bus's normal replay policy.
    pub fn forget(&self, key: &K) -> bool {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if state.values.remove(key).is_none() {
            return false;
        }
        state.insertion_order.retain(|k| k != key);
        true
    }
}
