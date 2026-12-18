//! Bounded, process-local deduplication for explicitly authorized operations.
use crate::{ErrorCode, Request, Response};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

struct Entry {
    request: Request,
    completed: Option<(Instant, Response)>,
}

/// Share one cache across connections. Authorize each attempt before calling
/// [Self::execute]. Full caches reject new keys until completed entries expire.
pub struct IdempotencyCache {
    entries: Mutex<HashMap<(String, String), Entry>>,
    capacity: usize,
    ttl: Duration,
}

impl IdempotencyCache {
    /// Retain up to `capacity` keys. TTL starts when the handler returns.
    pub fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            entries: Mutex::default(),
            capacity,
            ttl,
        }
    }

    /// Run once per (trusted principal and resource scope, key). Use a stable,
    /// server-derived scope, including the resolved target when implicit.
    /// Missing keys bypass the cache. Concurrent duplicates return Busy.
    /// Both successes and errors are retained. Only the final response is replayed.
    pub fn execute(&self, scope: &str, req: &Request, run: impl FnOnce() -> Response) -> Response {
        let Some(key) = &req.idempotency_key else {
            return run().with_id(req.id);
        };
        let error = |code, message| Response::err(code, message).with_id(req.id);
        if key.trim().is_empty() || key.len() > 256 || scope.trim().is_empty() {
            return error(ErrorCode::InvalidRequest, "invalid retry key or scope");
        }
        let key = (scope.to_owned(), key.clone());
        let mut request = req.clone();
        request.id = None;
        request.token = None;
        request.timeout_ms = None;
        let mut entries = self.entries.lock().unwrap();
        let active = |entry: &Entry| {
            entry
                .completed
                .as_ref()
                .is_none_or(|(at, _)| at.elapsed() < self.ttl)
        };
        if let Some(entry) = entries.get(&key).filter(|e| active(e)) {
            if entry.request != request {
                return error(
                    ErrorCode::InvalidRequest,
                    "retry key reused for different request",
                );
            }
            return match &entry.completed {
                Some((_, response)) => response.clone().with_id(req.id),
                None => error(ErrorCode::Busy, "operation in progress"),
            };
        }
        if entries.len() >= self.capacity {
            entries.retain(|_, entry| active(entry));
        }
        if entries.len() >= self.capacity {
            return error(ErrorCode::Busy, "retry cache full");
        }
        entries.insert(
            key.clone(),
            Entry {
                request,
                completed: None,
            },
        );
        drop(entries);
        // Keep ambiguous outcomes reserved, including panics after a side effect.
        let response = std::panic::catch_unwind(std::panic::AssertUnwindSafe(run))
            .unwrap_or_else(|_| Response::err(ErrorCode::Internal, "handler panicked"))
            .with_id(req.id);
        self.entries
            .lock()
            .unwrap()
            .get_mut(&key)
            .unwrap()
            .completed = Some((Instant::now(), response.clone()));
        response
    }
}
