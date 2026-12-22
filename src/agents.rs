//! Optional local coordination server. See `docs/agents.md` for the wire contract.

mod access;
mod auth;
mod context;
mod conversation;
mod handoff;
mod maintenance;
mod manifest;
mod queue;
#[cfg(feature = "persistence")]
mod records;
mod registry;
mod resources;
mod server;
#[cfg(feature = "persistence")]
mod storage;
mod trace;
mod wait;
mod wake;

use auth::valid;
pub use auth::{Authorizer, Identity};
use manifest::{Handler, Mode, Operation};
#[cfg(feature = "persistence")]
use records::Records;
#[cfg(not(feature = "persistence"))]
type Records<K, V> = BTreeMap<K, V>;

use crate::{
    ErrorCode, Event, EventBus, PeerCred, Request, Response, Server, ServerConfig, TransportError,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Condvar, Mutex},
};

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Message {
    id: String,
    to: String,
    text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reply_to: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Record {
    #[serde(flatten)]
    message: Message,
    from: String,
    kind: String,
    delivered: bool,
    answer_id: Option<String>,
    #[serde(default)]
    created_ms: u64,
    #[serde(default)]
    generation: String,
}

impl Record {
    fn receipt(&self) -> Value {
        let status = if self.answer_id.is_some() {
            "answered"
        } else if self.delivered {
            "delivered"
        } else {
            "accepted"
        };
        json!({"id":self.message.id,"status":status,"answer_id":self.answer_id})
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Task {
    id: String,
    files: Vec<String>,
    progress: String,
    pending_tests: Vec<String>,
    revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    status: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Conversation {
    #[cfg(feature = "persistence")]
    #[serde(skip)]
    journal: Option<storage::Watermark>,
    #[cfg(feature = "persistence")]
    #[serde(skip)]
    timings: storage::Timings,
    #[serde(skip)]
    frame_budget: usize,
    #[serde(skip)]
    sender_counts: BTreeMap<String, usize>,
    #[serde(skip)]
    unanswered: usize,
    #[serde(default)]
    finished_tasks: Records<String, u64>,
    #[serde(default)]
    access: Records<String, access::Access>,
    #[serde(default)]
    claims: Records<String, (String, u64)>,
    #[serde(default)]
    notes: Records<String, context::Notes>,
    #[serde(default)]
    trace: trace::Trace,
    #[serde(default)]
    jobs: Records<String, queue::Job>,
    agents: Records<String, registry::Presence>,
    leases: Records<String, registry::Lease>,
    fence: u64,
    resources: Records<String, resources::Resource>,
    offers: Records<String, handoff::Offer>,
    messages: Records<String, Record>,
    // Both halves of a resolved pair stay readable by ID, with no second
    // copy of the message bodies and no change to the original receipts.
    #[serde(default)]
    archived: Records<String, ()>,
    #[serde(skip)]
    archived_text_bytes: usize,
    tasks: Records<String, (String, Task)>,
}

type ResultData = Result<Value, Response>;

fn invalid(reason: &str) -> Response {
    Response::err(ErrorCode::InvalidRequest, reason)
}
fn full() -> Response {
    Response::err(ErrorCode::Busy, "session capacity reached")
}
fn denied() -> Response {
    Response::err(ErrorCode::Denied, "unauthorized agent or session")
}
fn missing() -> Response {
    Response::err(ErrorCode::NotFound, "record not found")
}

fn parse<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, Response> {
    serde_json::from_value(params).map_err(|_| invalid("invalid parameters"))
}

fn notify(out: &mut Vec<Event>, who: &Identity, to: &str, kind: &str, mut data: Value) {
    data["session_id"] = json!(who.session_id);
    out.push(Event::new(
        format!("agent.{}.{to}.{kind}", who.session_id),
        data,
    ));
}

fn id_page<'a>(
    params: &Value,
    ids: impl Iterator<Item = &'a str>,
    mut bytes: usize,
) -> (Vec<&'a str>, bool) {
    let after = params["after"].as_str().unwrap_or_default();
    let mut list = Vec::new();
    for id in ids.filter(|id| *id > after) {
        // All IDs are validated ASCII components. Include quotes and comma.
        let cost = id.len() + 3;
        if list.len() == 100 || cost > bytes {
            return (list, true);
        }
        bytes -= cost;
        list.push(id);
    }
    (list, false)
}

fn page<'a>(params: &Value, ids: impl Iterator<Item = &'a str>, bytes: usize) -> Value {
    let (ids, more) = id_page(params, ids, bytes);
    if more {
        json!({"ids":ids,"more":true})
    } else {
        json!({"ids":ids})
    }
}

/// Bind an in-memory service that revalidates both wait and agent.wake replies.
pub fn bind_authorized(
    config: ServerConfig,
    history: usize,
    limit: usize,
    auth: impl Authorizer,
) -> Result<Server, TransportError> {
    Runtime::new(history, limit).serve(config, auth, true)
}

/// Binds a dedicated coordination service with its own authenticated replay bus.
///
/// Resolve each token and peer to a trusted identity. Never trust names from request
/// parameters. `limit` caps active messages, archived messages and tasks separately
/// per authorized session. The archive also caps message text at 16 MiB.
/// Retire the service at the end of the project. Its state lives in memory.
pub fn bind<F>(
    config: ServerConfig,
    history: usize,
    limit: usize,
    resolve: F,
) -> Result<Server, TransportError>
where
    F: Fn(Option<&str>, PeerCred) -> Option<Identity> + Send + Sync + 'static,
{
    let runtime = Runtime::new(history, limit);
    runtime.serve(config, resolve, false)
}

/// Opens or creates a private checkpoint directory and restores agent state,
/// deduplication records and the bounded notification tail before accepting clients.
/// Use one directory per service and keep the history capacity positive.
#[cfg(feature = "persistence")]
pub fn bind_persistent<F>(
    config: ServerConfig,
    history: usize,
    limit: usize,
    directory: impl AsRef<std::path::Path>,
    resolve: F,
) -> Result<Server, TransportError>
where
    F: Fn(Option<&str>, PeerCred) -> Option<Identity> + Send + Sync + 'static,
{
    durable_runtime(history, limit, directory)?.serve(config, resolve, false)
}

/// Bind a durable service that revalidates both wait and agent.wake replies.
#[cfg(feature = "persistence")]
pub fn bind_persistent_authorized(
    config: ServerConfig,
    history: usize,
    limit: usize,
    directory: impl AsRef<std::path::Path>,
    resolve: impl Authorizer,
) -> Result<Server, TransportError> {
    durable_runtime(history, limit, directory)?.serve(config, resolve, true)
}

#[cfg(feature = "persistence")]
fn durable_runtime(
    history: usize,
    limit: usize,
    directory: impl AsRef<std::path::Path>,
) -> Result<Runtime, TransportError> {
    if history == 0 {
        return Err(std::io::Error::other("persistent service needs history").into());
    }
    let store = storage::Store::open(directory.as_ref())?;
    let mut runtime = Runtime::new(history, limit);
    let state = runtime.state.get_mut().unwrap();
    if let Some(mut loaded) = store.load()? {
        while loaded.events.len() > history {
            loaded.events.pop_front();
        }
        runtime
            .bus
            .restore(&loaded.epoch, loaded.head, &loaded.events);
        for session in loaded.sessions.values_mut() {
            session.restore_counts()?;
        }
        *state = loaded;
    }
    store.save(state)?;
    runtime.store = Some(store);
    Ok(runtime)
}

#[derive(Serialize, Deserialize)]
struct State<S = BTreeMap<String, Conversation>> {
    version: u32,
    #[serde(default)]
    transaction: u64,
    epoch: String,
    head: u64,
    events: VecDeque<Event>,
    sessions: S,
    #[serde(default)]
    journal_required: bool,
    #[serde(skip)]
    failed: bool,
}

struct Runtime {
    state: Mutex<State>,
    changed: Condvar,
    writes: Mutex<()>,
    timer: std::sync::OnceLock<std::thread::Thread>,
    history: usize,
    limit: usize,
    frame_bytes: usize,
    bus: EventBus,
    #[cfg(feature = "persistence")]
    store: Option<storage::Store>,
}

impl Runtime {
    fn new(history: usize, limit: usize) -> Self {
        let bus = EventBus::with_history(history).with_delivery_queue(64);
        let state = State {
            version: 1,
            transaction: 0,
            head: 0,
            epoch: bus.epoch(),
            sessions: BTreeMap::new(),
            events: VecDeque::new(),
            failed: false,
            journal_required: false,
        };
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
            writes: Mutex::new(()),
            timer: std::sync::OnceLock::new(),
            bus,
            history,
            limit,
            frame_bytes: crate::DEFAULT_MAX_LINE_BYTES,
            #[cfg(feature = "persistence")]
            store: None,
        }
    }

    fn failed(&self, state: &State) -> bool {
        #[cfg(feature = "persistence")]
        if self.store.as_ref().is_some_and(storage::Store::failed) {
            return true;
        }
        state.failed
    }

    #[cfg(all(test, feature = "persistence"))]
    fn run(&self, who: &Identity, req: Request) -> ResultData {
        let op = manifest::lookup(&req.op).ok_or_else(missing)?;
        self.dispatch(who, req, op)
    }

    fn dispatch(&self, who: &Identity, mut req: Request, op: &Operation) -> ResultData {
        let write = op.mode == Mode::Write;
        #[cfg(feature = "persistence")]
        let start = std::time::Instant::now();
        let _write = write.then(|| self.writes.lock().unwrap());
        let mut state = self.state.lock().unwrap();
        if self.failed(&state) {
            return Err(unavailable());
        }
        let mut out = Vec::new();
        let State {
            sessions,
            epoch,
            head,
            ..
        } = &mut *state;
        let session = sessions.entry(who.session_id.clone()).or_default();
        #[cfg(feature = "persistence")]
        if write {
            session.timings.lock_wait = start.elapsed();
        }
        session.frame_budget = self.frame_bytes - server::ENVELOPE;
        if op.handler == Handler::Snapshot {
            let budget = session.frame_budget / 3;
            let (tasks, t) = id_page(
                &req.params,
                session.tasks.keys().map(String::as_str),
                budget,
            );
            let (offers, h) = id_page(&req.params, session.offers(who), budget);
            let (messages, m) = id_page(&req.params, session.pending(who), budget);
            let mut snapshot = json!({"agent":who.agent,"epoch":epoch,"cursor":head,
                "tasks":tasks,"handoffs":offers,"messages":messages});
            if t || h || m {
                snapshot["more"] = json!({"tasks":t,"handoffs":h,"messages":m});
            }
            return Ok(snapshot);
        }
        let lease = matches!(
            op.handler,
            Handler::Lease | Handler::Queue | Handler::Update
        );
        let span = trace::Span::begin(&mut req)?;
        let result = session.handle(who, &mut out, req, self.limit, op.handler);
        if write {
            session.trace.record(who, span, &result);

            self.commit(state, out, Some(&who.session_id))?;
            if lease {
                self.wake_timer();
            }
        }
        result
    }

    fn commit(
        &self,
        mut state: std::sync::MutexGuard<'_, State>,
        mut changes: Vec<Event>,
        _session_id: Option<&str>,
    ) -> Result<(), Response> {
        state.transaction += 1;
        for event in &mut changes {
            state.head += 1;
            event.seq = Some(state.head);
            if self.history > 0 {
                if state.events.len() == self.history {
                    state.events.pop_front();
                }
                state.events.push_back(event.clone());
            }
        }
        #[cfg(feature = "persistence")]
        if let Some(store) = &self.store
            && store.append(&mut state, &changes, _session_id).is_err()
        {
            state.failed = true;
            self.changed.notify_all();
            return Err(unavailable());
        }
        if !changes.is_empty() {
            let deliver = self.bus.stage_commit(changes);
            self.changed.notify_all();
            drop(state);
            deliver();
        }
        Ok(())
    }
}

fn unavailable() -> Response {
    Response::err(ErrorCode::Internal, "checkpoint failed, restart required")
}

fn change(session: &str, kind: &str, data: Value) -> Event {
    Event::new(format!("coordination.{session}.{kind}"), data)
}
