use super::*;
use tieline::{Event, Session};

#[derive(Clone, Copy)]
pub(super) enum Workload {
    Fixed,
    Same,
    Stride,
    Sequential,
    Scattered,
    Anonymous,
    Cancel,
    Background,
}

impl Workload {
    pub(super) fn selected() -> Self {
        if std::env::var_os("TL_NO_IDS").is_some() {
            return Self::Anonymous;
        }
        match std::env::var("TL_PATTERN").as_deref().unwrap_or("fixed") {
            "fixed" => Self::Fixed,
            "same" => Self::Same,
            "stride" => Self::Stride,
            "sequential" => Self::Sequential,
            "scattered" => Self::Scattered,
            "cancel" => Self::Cancel,
            "background" => Self::Background,
            _ => panic!("unknown TL_PATTERN"),
        }
    }

    pub(super) fn workers(self, n: usize, mixed: bool, rate: usize) -> usize {
        match self {
            Self::Cancel => {
                assert!(n.is_multiple_of(2) && !mixed && rate == 0);
                n / 2
            }
            Self::Background => {
                assert!(n >= 3 && !mixed && rate == 0);
                n - 1
            }
            _ => n,
        }
    }

    pub(super) fn cancels(self, index: usize) -> bool {
        matches!(self, Self::Cancel) || (matches!(self, Self::Background) && index == 0)
    }

    fn id(self, client: usize, seq: usize) -> Option<u64> {
        let i = client as u64;
        let counter = ((seq as u64) << 10) | i;
        Some(match self {
            Self::Fixed => i,
            Self::Same => 7,
            Self::Stride => i * 32,
            Self::Sequential => seq as u64,
            Self::Scattered => counter.wrapping_mul(0x9e3779b97f4a7c15).rotate_left(23),
            Self::Anonymous => return None,
            Self::Cancel | Self::Background => counter,
        })
    }
}

pub(super) fn handler(
    req: Request,
    _: tieline::PeerCred,
    events: &tieline::EventSender,
) -> Response {
    if req.op == "bench.thread" {
        let path = std::fs::read_link("/proc/thread-self").unwrap();
        let tid = path
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .parse::<u32>()
            .unwrap();
        return Response::ok(json!({"pid":std::process::id(),"tid":tid}));
    }
    if req.op != "block" {
        return Response::ok(req.params);
    }
    let token = events.cancel_token();
    events.send(&Event::new("ready", json!(req.id))).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !token.is_cancelled() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_micros(50));
    }
    Response::err(ErrorCode::Cancelled, "cancelled")
}

fn cancel(session: &mut Session, control: &mut Session, id: u64) -> Instant {
    session
        .send_request(&Request::new("block", json!({})).with_id(id))
        .unwrap();
    let ready = session.read_event().unwrap().unwrap();
    assert_eq!(ready.event, "ready");
    assert_eq!(ready.data, id);
    let at = Instant::now();
    let ack = control.call(&Request::cancel(id)).unwrap();
    assert!(ack.ok && ack.data.unwrap()["cancelled"] == true);
    let Some(StreamFrame::Response(reply)) = session.read_frame().unwrap() else {
        panic!("missing reply")
    };
    assert_eq!(reply.id, Some(id));
    assert_eq!(reply.error.unwrap().code, ErrorCode::Cancelled);
    at
}

pub(super) struct Worker {
    session: Session,
    control: Option<Session>,
    index: usize,
    pattern: Workload,
    req: Request,
    large: Option<Request>,
    rate: usize,
    clients: usize,
}

impl Worker {
    pub(super) fn new(
        client: &Client,
        index: usize,
        clients: usize,
        pattern: Workload,
        mixed: bool,
        rate: usize,
    ) -> Self {
        let mut session = client.connect_session().unwrap();
        let req = Request::new("echo", json!({"data":"a".repeat(32)}));
        assert!(session.call(&req).unwrap().ok);
        let control = pattern
            .cancels(index)
            .then(|| client.connect_session().unwrap());

        let large = mixed.then(|| Request::new("echo", json!({"data":"a".repeat(65536)})));
        Self {
            session,
            control,
            index,
            pattern,
            req,
            large,
            rate,
            clients,
        }
    }

    pub(super) fn sample(&mut self, deadline: Instant) -> (Vec<u64>, usize) {
        let mut probe = std::env::var("TL_SCHED_EVERY").ok().and_then(|value| {
            let stride = value.parse::<usize>().unwrap();
            assert!(stride > 0 && self.control.is_none());
            self.index
                .is_multiple_of(stride)
                .then(|| scheduler::Probe::open(&mut self.session))
        });
        let mut late = 0;
        let mut times = Vec::new();
        loop {
            let id = self.pattern.id(self.index, times.len());
            let (at, end) = if let Some(control) = &mut self.control {
                let at = cancel(&mut self.session, control, id.unwrap());
                (at, Instant::now())
            } else {
                let r = self
                    .large
                    .as_mut()
                    .filter(|_| times.len().is_multiple_of(64))
                    .unwrap_or(&mut self.req);
                r.id = id;
                let due = if self.rate == 0 {
                    None
                } else {
                    // Preserve the original arrival time when a client falls behind.
                    let slot = times.len() * self.clients + self.index;
                    if slot >= 3 * self.rate {
                        break;
                    }
                    let due = deadline - Duration::from_secs(3)
                        + Duration::from_nanos(slot as u64 * 1_000_000_000 / self.rate as u64);
                    let delay = due.saturating_duration_since(Instant::now());
                    if !delay.is_zero() {
                        thread::sleep(delay);
                    }
                    late += usize::from(due.elapsed() > Duration::from_millis(5));
                    Some(due)
                };
                if let Some(p) = &mut probe {
                    p.start();
                }
                let at = Instant::now();
                let reply = self.session.call(r).unwrap();
                let end = Instant::now();
                if let Some(p) = &mut probe {
                    p.finish((end - at).as_nanos() as u64);
                }
                assert!(reply.ok && reply.id == id && reply.data.as_ref() == Some(&r.params));
                (due.unwrap_or(at), end)
            };
            times.push((end - at).as_nanos() as u64);
            if self.rate == 0 && end >= deadline {
                break;
            }
        }
        if let Some(p) = &probe {
            p.report(self.index);
        }
        (times, late)
    }
}
