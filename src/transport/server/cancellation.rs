//! Each connection executes one handler at a time. Only cancellation needs
//! to look at other connections belonging to the same peer.
use super::CancelToken;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

#[derive(Default)]
struct Current {
    id: Option<u64>,
    token: CancelToken,
}

#[derive(Default)]
pub(super) struct Active {
    // A negative lookup avoids touching every other session's mutex. The
    // locked ID is authoritative, including for ID zero and anonymous calls.
    hint: AtomicU64,
    current: Mutex<Current>,
}

impl Active {
    pub(super) fn token(&self) -> CancelToken {
        self.current.lock().unwrap().token.clone()
    }

    pub(super) fn is_cancelled(&self) -> bool {
        self.current.lock().unwrap().token.is_cancelled()
    }

    pub(super) fn begin(&self, id: Option<u64>) -> RequestGuard<'_> {
        let mut current = self.current.lock().unwrap();
        // A handler may keep its token beyond the lifetime of this request.
        *current = Current {
            id,
            token: CancelToken::default(),
        };
        self.hint.store(id.unwrap_or_default(), Ordering::Release);
        RequestGuard(id.map(|_| self))
    }

    fn cancel(&self, target: u64) -> bool {
        if self.hint.load(Ordering::Acquire) != target {
            return false;
        }
        let current = self.current.lock().unwrap();
        if current.id != Some(target) {
            return false;
        }
        current.token.cancel();
        true
    }
}

#[must_use = "keep the guard until the handler returns"]
pub(super) struct RequestGuard<'a>(Option<&'a Active>);

impl Drop for RequestGuard<'_> {
    fn drop(&mut self) {
        if let Some(active) = self.0 {
            // Leave the hint untouched. A stale hit is harmless because cancel
            // checks the live ID under the same lock used by begin and drop.
            active.current.lock().unwrap().id = None;
        }
    }
}

#[derive(Default)]
pub(super) struct Registry {
    peers: RwLock<HashMap<Option<u32>, Vec<Arc<Active>>>>,
}

impl Registry {
    pub(super) fn register<'a>(
        &'a self,
        pid: Option<u32>,
        active: &'a Arc<Active>,
    ) -> Registration<'a> {
        self.peers
            .write()
            .unwrap()
            .entry(pid)
            .or_default()
            .push(active.clone());
        Registration {
            registry: self,
            pid,
            active,
        }
    }

    pub(super) fn cancel(&self, pid: Option<u32>, target: u64) -> bool {
        // The only nested lock order is registry then active request.
        // Neither lock spans user code, socket I/O or a handler wait.
        let peers = self.peers.read().unwrap();
        let Some(entries) = peers.get(&pid) else {
            return false;
        };
        let mut matched = false;
        for active in entries {
            // Duplicate IDs on separate sessions must all receive the signal.
            matched |= active.cancel(target);
        }
        matched
    }
}

#[must_use = "keep the registration until the session closes"]
pub(super) struct Registration<'a> {
    registry: &'a Registry,
    pid: Option<u32>,
    active: &'a Arc<Active>,
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        let mut peers = self.registry.peers.write().unwrap();
        let entries = peers.get_mut(&self.pid).unwrap();
        entries.retain(|entry| !Arc::ptr_eq(entry, self.active));
        if entries.is_empty() {
            peers.remove(&self.pid);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_anonymous_and_reused_ids_have_independent_tokens() {
        let registry = Registry::default();
        let slot = Arc::new(Active::default());
        let registration = registry.register(None, &slot);
        assert!(!registry.cancel(None, 0));
        let old = {
            let _guard = slot.begin(Some(0));
            assert!(!registry.cancel(Some(1), 0));
            assert!(registry.cancel(None, 0));
            slot.token()
        };
        assert!(old.is_cancelled());
        assert!(!registry.cancel(None, 0));
        {
            let _guard = slot.begin(None);
            assert!(!registry.cancel(None, 0));
            assert!(!slot.is_cancelled());
        }
        {
            let _guard = slot.begin(Some(0));
            old.cancel();
            assert!(!slot.is_cancelled());
        }
        drop(registration);
        assert!(registry.peers.read().unwrap().is_empty());
        assert_eq!(Arc::strong_count(&slot), 1);
    }

    #[test]
    fn unwinding_retires_the_id_before_the_next_request() {
        let registry = Registry::default();
        let slot = Arc::new(Active::default());
        let _registration = registry.register(Some(42), &slot);
        let result = std::panic::catch_unwind(|| {
            let _guard = slot.begin(Some(7));
            panic!("simulated handler panic");
        });
        assert!(result.is_err());
        assert!(!registry.cancel(Some(42), 7));
        let _guard = slot.begin(Some(8));
        assert!(!registry.cancel(Some(42), 7));
        assert!(registry.cancel(Some(42), 8));
    }
}
