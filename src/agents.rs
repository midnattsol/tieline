//! Optional local coordination server. See `docs/agents.md` for the wire contract.

mod context;
mod conversation;
mod handoff;
mod manifest;
mod queue;
#[cfg(feature = "persistence")]
mod records;
mod registry;
mod resources;
#[cfg(feature = "persistence")]
mod storage;
mod trace;
mod wait;

use manifest::OPS;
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

/// Session and agent names are single topic components.
#[derive(Clone, Debug)]
pub struct Identity {
    /// Logical conversation, independent of the transport connection.
    pub session_id: String,
    /// Authenticated participant within this conversation.
    pub agent: String,
}

fn valid(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

impl Identity {
    /// Checks both names for safe use as individual topic components.
    pub fn is_valid(&self) -> bool {
        valid(&self.session_id) && valid(&self.agent)
    }

    /// Shared task and lease notifications for this session.
    pub fn changes(&self) -> String {
        format!("coordination.{}.*", self.session_id)
    }

    /// Private inbox for this identity.
    pub fn inbox(&self) -> String {
        format!("agent.{}.{}.*", self.session_id, self.agent)
    }
}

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
    #[serde(skip)]
    sender_counts: BTreeMap<String, usize>,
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

fn page<'a>(params: &Value, ids: impl Iterator<Item = &'a str>) -> Value {
    let after = params["after"].as_str().unwrap_or_default();
    let ids: Vec<_> = ids.filter(|id| *id > after).take(100).collect();
    json!({"ids":ids})
}

/// Binds a dedicated coordination service with its own authenticated replay bus.
///
/// Resolve each token and peer to a trusted identity. Never trust names from request
/// parameters. `limit` caps messages and tasks separately per authorized session.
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
    runtime.serve(config, resolve)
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
            for record in session.messages.values() {
                *session
                    .sender_counts
                    .entry(record.from.clone())
                    .or_default() += 1;
            }
        }
        *state = loaded;
    }
    store.save(state)?;
    runtime.store = Some(store);
    runtime.serve(config, resolve)
}

#[derive(Serialize, Deserialize)]
struct State {
    version: u32,
    #[serde(default)]
    transaction: u64,
    epoch: String,
    head: u64,
    events: VecDeque<Event>,
    sessions: BTreeMap<String, Conversation>,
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
        };
        Self {
            state: Mutex::new(state),
            changed: Condvar::new(),
            writes: Mutex::new(()),
            timer: std::sync::OnceLock::new(),
            bus,
            history,
            limit,
            #[cfg(feature = "persistence")]
            store: None,
        }
    }

    fn serve<F>(self, config: ServerConfig, resolve: F) -> Result<Server, TransportError>
    where
        F: Fn(Option<&str>, PeerCred) -> Option<Identity> + Send + Sync + 'static,
    {
        let resolve = Arc::new(resolve);
        let auth = resolve.clone();
        self.bus.set_subscribe_auth(move |req, peer| {
            let who = auth(req.token.as_deref(), peer)
                .filter(Identity::is_valid)
                .ok_or("invalid identity")?;
            if req.params["topics"] != json!([who.inbox()])
                && req.params["topics"] != json!([who.inbox(), who.changes()])
            {
                return Err("expected own inbox and optional session changes".into());
            }
            Ok(())
        });
        let max_line = config.max_line_bytes.max(1024);
        let runtime = Arc::new(self);
        runtime.start_timer()?;
        let config = config.with_event_bus(runtime.bus.clone());
        let description = json!({"manifest":manifest::build(config.capabilities())});
        let mut server = Server::bind_streaming(config, move |mut req, peer, sender| {
            if req.op == "hello" {
                let mut supported = vec![
                    "replay", "queue", "capsule", "context", "trace", "leases", "handoff", "wait",
                ];
                if runtime.history == 0 {
                    supported.retain(|name| *name != "replay");
                }
                #[cfg(feature = "persistence")]
                if runtime.store.is_some() {
                    supported.push("persistence");
                }
                if !req.params["versions"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|v| v == "tieline/1"))
                    || req.params.get("require").is_some_and(|v| {
                        !v.as_array().is_some_and(|a| {
                            a.iter()
                                .all(|v| v.as_str().is_some_and(|s| supported.contains(&s)))
                        })
                    })
                {
                    return invalid("no compatible protocol or capability");
                }
                return Response::ok(
                    json!({"protocol":"tieline/1","capabilities":supported,"max_line_bytes":max_line,"history":runtime.history}),
                );
            }
            if req.op == "describe" {
                return Response::ok(description.clone());
            }
            let Some(who) = resolve(req.token.as_deref(), peer).filter(Identity::is_valid) else {
                return denied();
            };
            if req
                .params
                .as_object_mut()
                .and_then(|p| p.remove("session_id"))
                != Some(json!(who.session_id))
            {
                return denied();
            }
            if req.params.to_string().len() + 1024 > max_line {
                return invalid("payload too large for coordination frames");
            }
            let read = req.op == "resource.read";
            let projection = if manifest::PROJECTED.contains(&req.op.as_str()) {
                req.params.as_object_mut().and_then(|p| p.remove("fields"))
            } else {
                None
            };
            let result = if req.op == "wait" {
                runtime.wait(&who, req, sender)
            } else {
                runtime.run(&who, req)
            };
            let result = match projection {
                Some(fields) => {
                    result.and_then(|data| crate::project_fields(data, &json!({"fields": fields})))
                }
                None => result,
            };
            match result {
                Ok(data) if read => {
                    let next = data["next"].as_u64().unwrap();
                    let more = data["more"] == true;
                    Response::ok_delta(data, next, more)
                }
                Ok(data) => Response::ok(data),
                Err(err) => err,
            }
        })?;
        // Only committed notifications may advance this service's replay sequence.
        server.managed_bus = true;
        Ok(server)
    }

    fn run(&self, who: &Identity, mut req: Request) -> ResultData {
        let write = OPS
            .iter()
            .find(|(name, _, _)| *name == req.op)
            .ok_or_else(missing)?
            .2;
        let _write = (write || req.op == "agent.snapshot").then(|| self.writes.lock().unwrap());
        let mut state = self.state.lock().unwrap();
        if state.failed {
            return Err(unavailable());
        }
        let mut out = Vec::new();
        let session = state.sessions.entry(who.session_id.clone()).or_default();
        if req.op == "agent.snapshot" {
            let tasks = page(&req.params, session.tasks.keys().map(String::as_str));
            let offers = page(&req.params, session.offers(who));
            let mut pending = req;
            pending.op = "agent.pending".into();
            let messages = session.handle(who, &mut out, pending, self.limit)?;
            return Ok(
                json!({"agent":who.agent,"epoch":state.epoch,"cursor":state.head,"tasks":tasks["ids"],"handoffs":offers["ids"],"messages":messages["ids"]}),
            );
        }
        let lease = req.op.starts_with("lease.") || req.op.starts_with("task.");
        let span = trace::Span::begin(&mut req)?;
        let result = session.handle(who, &mut out, req, self.limit);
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
        self.changed.notify_all();
        drop(state);
        for event in changes {
            self.bus.publish_event(event);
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
