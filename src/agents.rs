//! Optional local coordination server. See `docs/agents.md` for the wire contract.

mod context;
mod handoff;
mod queue;
#[cfg(feature = "persistence")]
mod records;
mod registry;
#[cfg(feature = "persistence")]
use records::Records;
#[cfg(not(feature = "persistence"))]
type Records<K, V> = BTreeMap<K, V>;
mod resources;
#[cfg(feature = "persistence")]
mod storage;
mod trace;
mod wait;

use crate::{
    ErrorCode, Event, EventBus, Manifest, OpEffect, OpSpec, PeerCred, Request, Response, Server,
    ServerConfig, TransportError,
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

impl Conversation {
    fn send(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        kind: &str,
        msg: Message,
        limit: usize,
    ) -> ResultData {
        if (kind == "signal") != msg.event.is_some()
            || msg.event.as_ref().is_some_and(|e| {
                e.len() > 128
                    || ["agent.", "task.", "lease."]
                        .iter()
                        .any(|prefix| e.starts_with(prefix))
                    || !e.split('.').all(valid)
            })
        {
            return Err(invalid("expected a dotted event name only for signals"));
        }
        if !valid(&msg.id)
            || !valid(&msg.to)
            || msg.text.trim().is_empty()
            || (kind == "answer") != msg.reply_to.is_some()
        {
            return Err(invalid(
                "expected id, to, text and reply_to only for answers",
            ));
        }
        if let Some(old) = self.messages.get(&msg.id) {
            return if old.from == who.agent && old.kind == kind && old.message == msg {
                Ok(old.receipt())
            } else {
                Err(invalid("message id conflict"))
            };
        }
        if self.messages.len() >= limit
            || self
                .sender_counts
                .get(&who.agent)
                .copied()
                .unwrap_or_default()
                >= limit.div_ceil(2).max(8)
        {
            return Err(Response::err(ErrorCode::Busy, "message capacity reached"));
        }
        if let Some(id) = &msg.reply_to {
            let question = self.messages.get(id).ok_or_else(missing)?;
            if question.kind != "question"
                || question.message.to != who.agent
                || question.from != msg.to
            {
                return Err(denied());
            }
            if question.answer_id.is_some() {
                return Err(invalid("already answered"));
            }
            let question = self.messages.get_mut(id).unwrap();
            question.answer_id = Some(msg.id.clone());
            question.delivered = true;
        }
        let id = msg.id.clone();
        let record = Record {
            message: msg,
            from: who.agent.clone(),
            kind: kind.into(),
            delivered: false,
            answer_id: None,
            created_ms: registry::now(),
        };
        *self.sender_counts.entry(who.agent.clone()).or_default() += 1;
        self.messages.insert(id.clone(), record);
        let saved = &self.messages[&id];
        let topic = saved
            .message
            .event
            .as_ref()
            .map(|name| format!("signal.{name}"));
        notify(
            out,
            who,
            &saved.message.to,
            topic.as_deref().unwrap_or(kind),
            json!(saved),
        );
        Ok(saved.receipt())
    }

    fn update_task(
        &mut self,
        who: &Identity,
        req: Request,
        limit: usize,
        out: &mut Vec<Event>,
    ) -> ResultData {
        let id = req.params["id"].as_str().unwrap_or_default();

        if self.jobs.contains_key(id) {
            return Err(invalid("managed task requires queue operations"));
        }
        let mut task: Task = parse(req.params)?;
        if !valid(&task.id) || task.status.as_ref().is_some_and(|s| !valid(s)) {
            return Err(invalid("invalid task id"));
        }
        let revision = match self.tasks.get(&task.id) {
            Some((owner, _)) if *owner != who.agent => return Err(denied()),
            Some((_, old)) => old.revision,
            None if self.tasks.len() >= limit => {
                return Err(Response::err(ErrorCode::Busy, "task capacity reached"));
            }
            None => 0,
        };
        if task.revision != revision {
            return Err(invalid("stale revision"));
        }
        task.revision += 1;
        out.push(change(
            &who.session_id,
            "task.changed",
            json!({"id":task.id}),
        ));
        if task.status.as_deref() == Some("done") {
            registry::release_files(&mut self.leases, &task, &who.agent, &who.session_id, out);
        }
        let result = json!({"owner":who.agent,"task":task});
        self.tasks
            .insert(task.id.clone(), (who.agent.clone(), task));
        Ok(result)
    }
    fn handle(
        &mut self,
        who: &Identity,
        out: &mut Vec<Event>,
        req: Request,
        limit: usize,
    ) -> ResultData {
        let id = req.params["id"].as_str().unwrap_or_default();
        match req.op.as_str() {
            "capsule.export" | "capsule.import" | "context.read" | "context.set" => {
                self.context(who, req, limit, out)
            }
            "trace" | "metrics" => self.trace.query(who, &req),
            "maintenance.prune" => {
                let before = req.params["before_ms"]
                    .as_u64()
                    .filter(|n| *n <= registry::now())
                    .ok_or_else(|| invalid("invalid cutoff"))?;
                let count = self.prune_jobs(who, before);
                if count > 0 {
                    out.push(change(
                        &who.session_id,
                        "task.pruned",
                        json!({"count":count}),
                    ));
                }
                let old = self.messages.len();
                self.messages.retain(|_, r| {
                    r.from != who.agent
                        || r.created_ms > before
                        || !r.delivered
                        || matches!(r.kind.as_str(), "question" | "answer")
                });
                if let Some(count) = self.sender_counts.get_mut(&who.agent) {
                    *count -= old - self.messages.len();
                }
                let drafts = self.prune_drafts(who, before);
                Ok(json!({"jobs":count,"messages":old-self.messages.len(),"drafts":drafts}))
            }
            "agent.question" | "agent.answer" | "agent.progress" | "agent.blocked"
            | "agent.done" | "agent.signal" => self.send(
                who,
                out,
                &req.op["agent.".len()..],
                parse(req.params)?,
                limit,
            ),
            "agent.ack" => {
                let record = self.messages.get(id).ok_or_else(missing)?;
                if record.message.to != who.agent {
                    return Err(denied());
                }
                if record.delivered {
                    return Ok(record.receipt());
                }
                let record = self.messages.get_mut(id).unwrap();
                record.delivered = true;
                notify(
                    out,
                    who,
                    &record.from,
                    "ack",
                    json!({"id":id,"from":who.agent,"status":"delivered"}),
                );
                Ok(record.receipt())
            }
            "agent.get" => {
                let r = self
                    .messages
                    .get(id)
                    .filter(|r| r.from == who.agent || r.message.to == who.agent)
                    .ok_or_else(missing)?;
                Ok(json!({"message":r,"receipt":r.receipt()}))
            }
            "agent.pending" => Ok(page(
                &req.params,
                self.messages
                    .values()
                    .filter(|r| {
                        r.message.to == who.agent
                            && (!r.delivered || (r.kind == "question" && r.answer_id.is_none()))
                    })
                    .map(|r| r.message.id.as_str()),
            )),
            "agent.register" | "agent.unregister" | "agent.find" | "agent.info" => {
                self.presence(who, req, limit)
            }
            "lease.acquire" | "lease.renew" | "lease.release" | "lease.get" => {
                self.lease(who, req, limit, out)
            }
            "handoff" | "handoff.get" | "handoff.accept" | "handoff.decline" | "handoff.cancel" => {
                self.transfer(who, req, out, limit)
            }
            "handoff.pending" => Ok(page(&req.params, self.offers(who))),
            "resource.put" | "resource.info" | "resource.read" => self.resource(who, req, limit),
            "task.enqueue" | "task.claim" | "task.heartbeat" | "task.complete" | "task.fail"
            | "task.retry" | "task.abandon" | "task.inspect" | "task.queue" => {
                self.queue(who, req, limit, out)
            }
            "task.update" => self.update_task(who, req, limit, out),
            "task.get" => {
                let (owner, task) = self.tasks.get(id).ok_or_else(missing)?;
                Ok(json!({"owner":owner,"task":task}))
            }
            "task.list" => Ok(page(&req.params, self.tasks.keys().map(String::as_str))),
            _ => Err(Response::err(ErrorCode::NotFound, "unknown operation")),
        }
    }
}

fn page<'a>(params: &Value, ids: impl Iterator<Item = &'a str>) -> Value {
    let after = params["after"].as_str().unwrap_or_default();
    let ids: Vec<_> = ids.filter(|id| *id > after).take(100).collect();
    json!({"ids":ids})
}

const OPS: &[(&str, &str, bool)] = &[
    ("maintenance.prune", "before_ms", true),
    ("capsule.export", "task", false),
    ("capsule.import", "capsule", true),
    (
        "context.read",
        "task [max_tokens priority level bytes_per_token]",
        false,
    ),
    ("context.set", "task revision notes", true),
    ("trace", "[correlation]", false),
    ("metrics", "", false),
    (
        "task.enqueue",
        "id objective [priority depends capabilities max_attempts backoff_ms]",
        true,
    ),
    ("task.claim", "ttl_ms [id key]", true),
    ("task.heartbeat", "id fence ttl_ms [detail]", true),
    ("task.complete", "id fence [detail]", true),
    ("task.fail", "id fence [detail]", true),
    ("task.abandon", "id fence [detail]", true),
    ("task.retry", "id", true),
    ("task.inspect", "id", false),
    ("task.queue", "[status after]", false),
    ("agent.snapshot", "[after]", false),
    ("agent.signal", "id to event text", true),
    ("wait", "any [epoch]", false),
    ("agent.register", "capabilities status ttl_ms", true),
    ("agent.unregister", "", true),
    ("agent.find", "[capabilities] [status] [after]", false),
    ("agent.info", "name", false),
    ("lease.acquire", "resource ttl_ms", true),
    ("lease.renew", "resource fence ttl_ms", true),
    ("lease.release", "resource fence", true),
    ("lease.get", "resource", false),
    (
        "handoff",
        "id task revision to objective [completed decisions pending refs cursor]",
        true,
    ),
    ("handoff.get", "id", false),
    ("handoff.pending", "[after]", false),
    ("handoff.accept", "id", true),
    ("handoff.decline", "id", true),
    ("handoff.cancel", "id", true),
    ("resource.put", "id text [summary readers more]", true),
    ("resource.info", "ref", false),
    ("resource.read", "ref", false),
    ("agent.question", "id to text", true),
    ("agent.answer", "id to text reply_to", true),
    ("agent.blocked", "id to text", true),
    ("agent.progress", "id to text", true),
    ("agent.done", "id to text", true),
    ("agent.ack", "id", true),
    ("agent.get", "id", false),
    ("agent.pending", "[after]", false),
    (
        "task.update",
        "id revision files progress pending_tests [status]",
        true,
    ),
    ("task.get", "id", false),
    ("task.list", "[after]", false),
];

fn manifest() -> Manifest {
    let ops = OPS
        .iter()
        .map(|&(name, args, write)| OpSpec {
            op: name.into(),
            usage: format!("{name} session_id {args}"),
            summary: String::new(),
            requires_write: write,
            effect: if write {
                OpEffect::Write
            } else {
                OpEffect::ReadOnly
            },
            idempotent: !write,
            params_schema: None,
        })
        .collect();
    Manifest::new("agents", env!("CARGO_PKG_VERSION"), ops)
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
        let mut server = Server::bind_streaming(
            config.with_event_bus(runtime.bus.clone()),
            move |mut req, peer, sender| {
                if req.op == "hello" {
                    let mut supported = vec![
                        "replay", "queue", "capsule", "context", "trace", "leases", "handoff",
                        "wait",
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
                    return Response::ok(json!({"manifest":manifest()}));
                }
                let Some(who) = resolve(req.token.as_deref(), peer).filter(Identity::is_valid)
                else {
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
                let result = if req.op == "wait" {
                    runtime.wait(&who, req, sender)
                } else {
                    runtime.run(&who, req)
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
            },
        )?;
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
