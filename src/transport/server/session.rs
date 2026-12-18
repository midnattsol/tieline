//! Session dispatch for sockets and named pipes.
use super::*;

fn handle_cancel_request(req: &Request, peer: PeerCred, in_flight: &InFlightMap) -> Response {
    let target = req
        .params
        .get("target_id")
        .and_then(serde_json::Value::as_u64);
    let cancelled = target
        .and_then(|tid| in_flight.lock().ok()?.get(&(peer.pid, tid)).cloned())
        .map(|tokens| {
            for tok in &tokens {
                tok.cancel();
            }
            !tokens.is_empty()
        })
        .unwrap_or(false);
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
) -> Result<(), TransportError> {
    if let Err(reason) = bus.authorize_subscribe(req, peer) {
        return events.send_response(&Response::err(ErrorCode::Denied, reason).with_id(req.id));
    }
    let topics = match req.params.get("topics") {
        None => Vec::new(),
        Some(value) => match serde_json::from_value::<Vec<String>>(value.clone()) {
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
        write_bounded_frame(
            &mut *writer,
            &response.with_id(req.id),
            events.max_line_bytes,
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
            #[cfg(unix)]
            if let Some((_, stream)) = &events.peer_stream {
                stream.set_write_timeout(Some(remaining))?;
            }
            write_bounded_frame(&mut *writer, &*event, events.max_line_bytes)?;
        }
        #[cfg(unix)]
        if let Some((timeout, stream)) = &events.peer_stream {
            stream.set_write_timeout(Some(*timeout))?;
        }
        Ok(())
    })();
    // Invalidate the sender before releasing the writer to queued live events.
    if result.is_err() {
        events.disconnect();
    }
    result
}

fn unsubscribe(req: &Request, events: &EventSender, bus: &EventBus) -> Response {
    let removed = match req
        .params
        .get("subscription_id")
        .and_then(serde_json::Value::as_u64)
    {
        Some(id) => usize::from(bus.unsubscribe_for_sender(events, id)),
        None => bus.unsubscribe_sender(events),
    };
    Response::ok(serde_json::json!({ "removed": removed })).with_id(req.id)
}

#[cfg(unix)]
type Stream = UnixStream;
#[cfg(windows)]
type Stream = std::fs::File;

// Both transports share admission, cancellation, fan-out and cleanup.
pub(in crate::transport) struct Connections<F> {
    pub(in crate::transport) shutdown: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    max_clients: usize,
    in_flight: InFlightMap,
    bus: Option<EventBus>,
    max_line: usize,
    #[cfg(unix)]
    timeout: Duration,
    handler: F,
}

struct Slot(Arc<AtomicUsize>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<F> Connections<F>
where
    F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
{
    pub(in crate::transport) fn new(config: &ServerConfig, handler: F) -> Arc<Self> {
        Arc::new(Self {
            shutdown: Arc::default(),
            active: Arc::default(),
            max_clients: config.max_concurrent_clients.max(1),
            in_flight: Mutex::default(),
            bus: config.event_bus.clone(),
            max_line: config.max_line_bytes.max(1024),
            #[cfg(unix)]
            timeout: config.io_timeout,
            handler,
        })
    }

    pub(in crate::transport) fn accept(self: &Arc<Self>, stream: Stream, peer: PeerCred) {
        let prev = self.active.fetch_add(1, Ordering::AcqRel);
        let slot = Slot(self.active.clone());
        if prev >= self.max_clients {
            #[cfg(unix)]
            {
                let mut stream = stream;
                let _ = write_frame(
                    &mut stream,
                    &Response::err(ErrorCode::Busy, "too many concurrent clients"),
                );
            }
            return;
        }
        let clients = self.clone();
        let _ = std::thread::Builder::new()
            .name("tieline-client".into())
            .spawn(move || {
                let _slot = slot;
                let _ = clients.serve(stream, peer);
            });
    }

    fn serve(&self, stream: Stream, peer: PeerCred) -> io::Result<()> {
        #[cfg(unix)]
        let events = {
            let _ = stream.set_read_timeout(Some(self.timeout));
            let _ = stream.set_write_timeout(Some(self.timeout));
            EventSender::new_unix(stream.try_clone()?, self.timeout, self.max_line)?
        };
        #[cfg(windows)]
        let events = EventSender::new(stream.try_clone()?, self.max_line);
        self.run(&mut BufReader::new(stream), &events, peer);
        Ok(())
    }

    fn run(&self, reader: &mut BufReader<Stream>, events: &EventSender, peer: PeerCred) {
        let event_bus = self.bus.as_ref();
        let in_flight = &self.in_flight;
        let _cleanup = SessionCleanupGuard { events, event_bus };
        loop {
            match read_bounded_line(reader, self.max_line) {
                Ok(Some(line)) => {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let resp = match serde_json::from_str::<Request>(&line) {
                        Ok(req) if req.op == "cancel" => {
                            handle_cancel_request(&req, peer, in_flight)
                        }
                        Ok(req) => {
                            if let Some(bus) = event_bus
                                && req.op == "subscribe"
                            {
                                if subscribe(&req, peer, events, bus).is_err() {
                                    break;
                                }
                                continue;
                            } else if let Some(bus) = event_bus
                                && req.op == "unsubscribe"
                            {
                                unsubscribe(&req, events, bus)
                            } else {
                                let req_id = req.id;
                                let token = CancelToken::default();
                                events.set_cancel_token(token.clone());
                                let key = req_id.map(|id| (peer.pid, id));
                                if let Some(k) = key
                                    && let Ok(mut map) = in_flight.lock()
                                {
                                    map.entry(k).or_default().push(token.clone());
                                }
                                let _guard = CancelGuard {
                                    in_flight,
                                    key,
                                    token,
                                };
                                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                                    (self.handler)(req, peer, events)
                                })) {
                                    Ok(r) => r.with_id(req_id),
                                    Err(_) => {
                                        Response::err(ErrorCode::Internal, "handler panicked")
                                            .with_id(req_id)
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            Response::err(ErrorCode::InvalidRequest, format!("invalid json: {e}"))
                        }
                    };
                    if events.send_response(&resp).is_err() {
                        break;
                    }
                }
                Ok(None) => break,
                Err(TransportError::FrameTooLarge(limit)) => {
                    let _ = events.send_response(&Response::err(
                        ErrorCode::InvalidRequest,
                        format!("request exceeds {limit} byte limit"),
                    ));
                    break;
                }
                Err(TransportError::Io(e))
                    if matches!(
                        e.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) && !self.shutdown.load(Ordering::Acquire)
                        && !events.is_closed()
                        && event_bus.is_some_and(|bus| bus.has_active_for(events)) =>
                {
                    continue;
                }
                Err(_) => break,
            }
        }
    }
}
