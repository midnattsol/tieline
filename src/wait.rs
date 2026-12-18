use crate::{ErrorCode, Event, EventSender, Response};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Deadline, cancellation and progress for one streaming handler.
/// Call [Self::park] with the same guard used to check the condition,
/// then recheck the condition after every return (including spurious wakes).
pub struct WaitContext<'a> {
    sender: &'a EventSender,
    start: Instant,
    timeout: Duration,
    last_send: Instant,
    heartbeat: Duration,
    phase: String,
    progress: Option<Event>,
}

impl<'a> WaitContext<'a> {
    /// Create a wait with a ten-second heartbeat and bounded cancellation latency.
    pub fn new(sender: &'a EventSender, phase: impl Into<String>, timeout: Duration) -> Self {
        let start = Instant::now();
        Self {
            sender,
            start,
            timeout,
            last_send: start,
            heartbeat: Duration::from_secs(10),
            phase: phase.into(),
            progress: None,
        }
    }

    /// Set the heartbeat interval. Zero disables heartbeats.
    pub fn with_heartbeat(mut self, interval: Duration) -> Self {
        self.heartbeat = interval;
        self
    }

    /// Check cancellation or disconnect before testing a ready condition.
    pub fn check_cancelled(&self) -> Result<(), Response> {
        if self.sender.is_cancelled() {
            return Err(Response::err(ErrorCode::Cancelled, "wait cancelled"));
        }
        Ok(())
    }

    /// Sleep until notified, a timer expires, or a status frame is due.
    /// Pass the current progress event on each call to send only changes.
    /// Writes occur outside the state lock and always cause an immediate recheck.
    pub fn park<'s, T>(
        &mut self,
        state: &'s Mutex<T>,
        changed: &Condvar,
        guard: MutexGuard<'s, T>,
        max_sleep: Duration,
        progress: Option<Event>,
    ) -> Result<MutexGuard<'s, T>, Response> {
        self.check_cancelled()?;
        let elapsed = self.start.elapsed();
        let remaining = self.timeout.saturating_sub(elapsed);
        if remaining.is_zero() {
            return Err(Response::err(ErrorCode::Timeout, "wait timed out"));
        }
        let mut sleep = remaining.min(max_sleep).min(Duration::from_millis(100));
        let frame = if progress.is_some() && self.progress != progress {
            self.progress = progress.clone();
            progress
        } else if !self.heartbeat.is_zero() {
            let due = self.heartbeat.saturating_sub(self.last_send.elapsed());
            sleep = sleep.min(due);
            due.is_zero()
                .then(|| Event::heartbeat(&self.phase, elapsed.as_millis() as u64))
        } else {
            None
        };
        if let Some(frame) = frame {
            drop(guard);
            self.sender
                .send_timeout(&frame, remaining)
                .map_err(|_| Response::err(ErrorCode::Cancelled, "wait delivery failed"))?;
            self.last_send = Instant::now();
            return Ok(state.lock().unwrap());
        }
        Ok(changed.wait_timeout(guard, sleep).unwrap().0)
    }
}
