//! Session dispatch for sockets and named pipes.
use super::*;

fn handle_cancel_request(
    req: &Request,
    peer: PeerCred,
    in_flight: &cancellation::Registry,
) -> Response {
    let target = req
        .params
        .get("target_id")
        .and_then(serde_json::Value::as_u64);
    let cancelled = target.is_some_and(|id| in_flight.cancel(peer.pid, id));
    Response::ok(serde_json::json!({
        "cancelled": cancelled,
        "target_id": target,
    }))
    .with_id(req.id)
}

fn subscribe(
    req: &Request,
    peer: PeerCred,
    events: &EventSender,
    bus: &EventBus,
    scratch: &mut Vec<u8>,
) -> Result<(), TransportError> {
    if let Err(reason) = bus.authorize_subscribe(req, peer) {
        return events.send_response(&Response::err(ErrorCode::Denied, reason).with_id(req.id));
    }
    let topics = match req.params.get("topics") {
        None => Vec::new(),
        Some(value) => match <Vec<String> as serde::Deserialize>::deserialize(value) {
            Ok(t) => t,
            Err(_) => {
                return events.send_response(
                    &Response::err(ErrorCode::InvalidRequest, "expected string topics")
                        .with_id(req.id),
                );
            }
        },
    };
    // Lock before registration so even an immediate live publish follows replay.
    let mut writer = events
        .writer
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (response, replay) = bus
        .register(events, topics, req, peer)
        .unwrap_or_else(|err| (err, vec![]));
    let result = (|| {
        framing::write_using(
            &mut *writer,
            &response.with_id(req.id),
            events.max_line_bytes,
            scratch,
        )?;
        // Bound the time a live publisher can spend waiting for a slow replay.
        let started = std::time::Instant::now();
        let budget = bus.publish_timeout();
        for event in replay {
            if events.is_closed()
                || bus.authorize_subscribe(req, peer).is_err()
                || !bus.visible(peer, req, &event)
            {
                return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
            }
            let remaining = budget.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(io::Error::from(io::ErrorKind::TimedOut).into());
            }
            events.peer_stream.set_write_timeout(Some(remaining))?;
            framing::write_using(&mut *writer, &*event, events.max_line_bytes, scratch)?;
        }
        events
            .peer_stream
            .set_write_timeout(Some(events.io_timeout))?;
        Ok(())
    })();
    // Invalidate the sender before releasing the writer to queued live events.
    if result.is_err() {
        events.disconnect();
    }
    result
}

fn unsubscribe(req: &Request, events: &EventSender, bus: &EventBus) -> Response {
    let removed = match req.params.get("subscription_id") {
        Some(id) => match id.as_u64() {
            Some(id) => usize::from(bus.unsubscribe_for_sender(events, id)),
            None => {
                return Response::err(
                    ErrorCode::InvalidRequest,
                    "expected numeric subscription_id",
                )
                .with_id(req.id);
            }
        },
        None => bus.unsubscribe_sender(events),
    };
    Response::ok(serde_json::json!({ "removed": removed })).with_id(req.id)
}

#[cfg(unix)]
type Stream = UnixStream;
#[cfg(windows)]
type Stream = crate::transport::windows::Pipe;

#[derive(Default)]
pub(in crate::transport) struct Sessions {
    live: Mutex<Vec<std::sync::Weak<EventSender>>>,
    count: Mutex<usize>,
    done: std::sync::Condvar,
}
impl Sessions {
    pub(super) fn stop(&self) {
        for session in self.live.lock().unwrap().iter().filter_map(|s| s.upgrade()) {
            session.cancel_token().cancel();
            session.disconnect();
        }
    }
    pub(super) fn wait(&self, timeout: Duration) -> bool {
        *self
            .done
            .wait_timeout_while(self.count.lock().unwrap(), timeout, |n| *n != 0)
            .unwrap()
            .0
            == 0
    }
}
// Both transports share admission, cancellation, fan-out and cleanup.
pub(in crate::transport) struct Connections<F> {
    pub(in crate::transport) shutdown: Arc<AtomicBool>,
    pub(in crate::transport) sessions: Arc<Sessions>,
    active: Arc<AtomicUsize>,
    control: Arc<AtomicUsize>,
    max_clients: usize,
    in_flight: cancellation::Registry,
    bus: Option<EventBus>,
    max_line: usize,
    timeout: Duration,
    handler: F,
}

struct Slot(Arc<AtomicUsize>, Arc<Sessions>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
        *self.1.count.lock().unwrap() -= 1;
        self.1.done.notify_all();
    }
}

impl<F> Connections<F>
where
    F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
{
    pub(super) fn new(server: &Server, config: &ServerConfig, handler: F) -> Arc<Self> {
        Arc::new(Self {
            shutdown: server.shutdown.clone(),
            sessions: server.sessions.clone(),
            control: Arc::default(),
            active: Arc::default(),
            max_clients: config.max_concurrent_clients.max(1),
            in_flight: cancellation::Registry::default(),
            bus: config.event_bus.clone(),
            max_line: config.max_line_bytes.max(1024),
            timeout: config.io_timeout,
            handler,
        })
    }

    pub(in crate::transport) fn accept(self: &Arc<Self>, stream: Stream, peer: PeerCred) {
        let overflow = self.active.load(Ordering::Acquire) >= self.max_clients;
        // The accept loop is the only producer. Reserve one bounded slot
        // exclusively for a single cancel frame during saturation.
        if overflow && self.control.load(Ordering::Acquire) > 0 {
            let mut stream = stream;
            let _ = write_frame(&mut stream, &busy());
            return;
        }
        let count = if overflow {
            &self.control
        } else {
            &self.active
        };
        count.fetch_add(1, Ordering::AcqRel);
        *self.sessions.count.lock().unwrap() += 1;
        let slot = Slot(count.clone(), self.sessions.clone());
        let clients = self.clone();
        let _ = std::thread::Builder::new()
            .name("tieline-client".into())
            .spawn(move || {
                let _slot = slot;
                let _ = clients.serve(stream, peer, overflow);
                drop(clients);
            });
    }

    fn serve(&self, stream: Stream, peer: PeerCred, control: bool) -> io::Result<()> {
        #[cfg(unix)]
        let (stream, events) = {
            stream.set_read_timeout(Some(if control {
                Duration::from_millis(100)
            } else {
                self.timeout
            }))?;
            let _ = stream.set_write_timeout(Some(self.timeout));
            let stream = crate::transport::unix::SharedStream(
                stream.into(),
                control.then(|| std::time::Instant::now() + Duration::from_millis(100)),
            );
            let events = EventSender::new_unix(stream.clone(), self.timeout, self.max_line);
            (stream, events)
        };
        #[cfg(windows)]
        let (stream, events) = {
            let events = EventSender::new(stream.clone(), self.timeout, self.max_line);
            let mut reader = stream;
            if control {
                reader.set_deadline(Some(std::time::Instant::now() + Duration::from_millis(100)));
            }
            (reader, events)
        };
        let events = Arc::new(events);
        {
            let mut sessions = self.sessions.live.lock().unwrap();
            if self.shutdown.load(Ordering::Acquire) {
                return Ok(());
            }
            sessions.retain(|s| s.strong_count() > 0);
            sessions.push(Arc::downgrade(&events));
        }
        let mut reader = BufReader::new(stream);
        if control {
            let line = framing::read_bounded_line(&mut reader, self.max_line.min(4096));
            let req = line
                .ok()
                .flatten()
                .and_then(|s| serde_json::from_str::<Request>(&s).ok());
            let response = match req {
                Some(r) if r.op == "cancel" => handle_cancel_request(&r, peer, &self.in_flight),
                Some(r) => busy().with_id(r.id),
                None => busy(),
            };
            let _ = events.send_response(&response);
        } else {
            self.run(&mut reader, &events, peer);
        }
        Ok(())
    }

    fn run(&self, reader: &mut impl io::BufRead, events: &EventSender, peer: PeerCred) {
        let event_bus = self.bus.as_ref();
        // Register once on the first cancellable request. A connection used
        // only for sending cancel frames never enters the search set.
        let mut registration = None;
        let _cleanup = SessionCleanupGuard { events, event_bus };
        let mut scratch = Vec::new();
        while let Some(incoming) = self.next_request(reader, events, &mut scratch) {
            if self.shutdown.load(Ordering::Acquire) {
                break;
            }
            let resp = match incoming {
                Err(e) => Response::err(ErrorCode::InvalidRequest, format!("invalid json: {e}")),
                Ok(req) => match (req.op.as_str(), event_bus) {
                    ("cancel", _) => handle_cancel_request(&req, peer, &self.in_flight),
                    ("subscribe", Some(bus)) => {
                        if subscribe(&req, peer, events, bus, &mut scratch).is_err() {
                            break;
                        }
                        continue;
                    }
                    ("unsubscribe", Some(bus)) => unsubscribe(&req, events, bus),
                    _ => self.invoke(req, peer, events, &mut registration),
                },
            };
            if events.send_response_using(&resp, &mut scratch).is_err() {
                break;
            }
        }
    }

    fn invoke<'a>(
        &'a self,
        req: Request,
        peer: PeerCred,
        events: &'a EventSender,
        registration: &mut Option<cancellation::Registration<'a>>,
    ) -> Response {
        let req_id = req.id;
        if req_id.is_some() {
            registration
                .get_or_insert_with(|| self.in_flight.register(peer.pid, &events.active_cancel));
        }
        let _guard = events.active_cancel.begin(req_id);
        if self.shutdown.load(Ordering::Acquire) {
            events.cancel_token().cancel();
            return Response::err(ErrorCode::Cancelled, "server shutting down").with_id(req_id);
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (self.handler)(req, peer, events)
        })) {
            Ok(r) => r.with_id(req_id),
            Err(_) => Response::err(ErrorCode::Internal, "handler panicked").with_id(req_id),
        }
    }

    fn next_request(
        &self,
        reader: &mut impl io::BufRead,
        events: &EventSender,
        scratch: &mut Vec<u8>,
    ) -> Option<Result<Request, serde_json::Error>> {
        loop {
            match framing::read_line(reader, self.max_line, scratch) {
                Ok(Some(line)) if line.trim().is_empty() => continue,
                Ok(Some(line)) => return Some(serde_json::from_str(line)),
                Ok(None) => return None,
                Err(TransportError::FrameTooLarge(limit)) => {
                    let _ = events.send_response(&Response::err(
                        ErrorCode::InvalidRequest,
                        format!("request exceeds {limit} byte limit"),
                    ));
                    return None;
                }
                Err(TransportError::Io(e))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) && !self.shutdown.load(Ordering::Acquire)
                        && !events.is_closed()
                        && self
                            .bus
                            .as_ref()
                            .is_some_and(|bus| bus.has_active_for(events)) =>
                {
                    if !scratch.is_empty() {
                        return None;
                    }
                    continue;
                }
                Err(_) => return None,
            }
        }
    }
}

fn busy() -> Response {
    Response::err(ErrorCode::Busy, "too many concurrent clients")
}
