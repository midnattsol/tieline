use super::*;

pub(super) struct Delivery {
    pub(super) active: Arc<AtomicBool>,
    pub(super) event: Arc<Event>,
    // Live subscribers share the wire bytes. History retains only the event.
    pub(super) encoded: Option<Arc<OnceLock<Vec<u8>>>>,
    pub(super) auth: Option<Authorization>,
    pub(super) latest: Option<Arc<str>>,
}

#[derive(Clone)]
pub(super) struct Queue {
    pending: Arc<Mutex<VecDeque<Delivery>>>,
    wake: std::sync::mpsc::SyncSender<()>,
    capacity: usize,
}

impl Queue {
    // One wake per slot. Replacing a pending slot reuses its wake, but moves
    // the newer sequence to the back so checkpoints never skip other topics.
    pub(super) fn push(&self, item: Delivery) -> bool {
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

impl EventBus {
    pub(super) fn queue(&self, sender: &EventSender) -> Option<Queue> {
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
                    let Delivery {
                        event,
                        active,
                        encoded,
                        auth,
                        ..
                    } = pending.lock().unwrap().pop_front().unwrap();
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    let bus = EventBus { inner };
                    if !active.load(Ordering::Acquire) {
                        continue;
                    }
                    if !bus.allowed(&auth)
                        || (bus.accepts(&auth, &event)
                            && sender
                                .send_published(
                                    &event,
                                    bus.publish_timeout(),
                                    encoded.as_deref(),
                                    &active,
                                )
                                .is_err())
                    {
                        sender.disconnect();
                        break;
                    }
                }
            })
            .ok()?;
        Some(queue)
    }
}
