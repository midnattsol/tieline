//! Single-writer journal with periodic checkpoints. Transport credentials stay out of storage.
use super::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufWriter, Write},
    path::{Path, PathBuf},
};

pub(super) struct Store {
    directory: PathBuf,
    _lock: File,
}

fn create(path: &Path, exclusive: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options
        .write(true)
        .create(true)
        .create_new(exclusive)
        .truncate(false)
        .open(path)
}

impl Store {
    pub(super) fn open(dir: &Path) -> io::Result<Self> {
        let builder = fs::DirBuilder::new();
        #[cfg(unix)]
        let builder = {
            let mut builder = builder;
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
            builder
        };
        if let Err(e) = builder.create(dir)
            && e.kind() != io::ErrorKind::AlreadyExists
        {
            return Err(e);
        }
        let meta = dir.symlink_metadata()?;
        if !meta.is_dir() {
            return Err(io::Error::other("expected checkpoint directory"));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if meta.mode() & 0o077 != 0 || meta.uid() != unsafe { libc::geteuid() } {
                return Err(io::Error::other(
                    "use a private checkpoint directory (0700)",
                ));
            }
        }
        let lock = create(&dir.join("writer.lock"), false)?;
        lock.try_lock().map_err(io::Error::other)?;
        Ok(Self {
            directory: dir.to_owned(),
            _lock: lock,
        })
    }

    pub(super) fn load(&self) -> io::Result<Option<State>> {
        let file = match File::open(self.directory.join("state.json")) {
            Err(e)
                if e.kind() == io::ErrorKind::NotFound
                    && !self.directory.join("updates.wal").exists() =>
            {
                return Ok(None);
            }
            other => other?,
        };
        let state: State =
            serde_json::from_reader(io::BufReader::new(file)).map_err(io::Error::other)?;
        let state = self.recover(state)?;
        if state.version != 1
            || state.epoch.is_empty()
            || state.head == u64::MAX
            || state.events.len() as u64 > state.head
            || state
                .events
                .iter()
                .rev()
                .enumerate()
                .any(|(i, e)| e.seq != Some(state.head - i as u64))
        {
            return Err(io::Error::other("invalid checkpoint"));
        }
        Ok(Some(state))
    }

    pub(super) fn save(&self, state: &mut State) -> io::Result<()> {
        let temp = self.directory.join("state.tmp");
        // An interrupted write may have left an incomplete temporary file.
        if let Err(e) = fs::remove_file(&temp)
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(e);
        }
        let file = create(&temp, true)?;
        let mut writer = BufWriter::new(file);
        serde_json::to_writer(&mut writer, &*state).map_err(io::Error::other)?;
        writer.flush()?;
        writer.get_ref().sync_all()?;
        drop(writer);
        fs::rename(temp, self.directory.join("state.json"))?;
        #[cfg(unix)]
        File::open(&self.directory)?.sync_all()?;
        let file = create(&self.directory.join("updates.wal"), false)?;
        file.set_len(0)?;
        file.sync_all()?;
        #[cfg(unix)]
        File::open(&self.directory)?.sync_all()?;
        for session in state.sessions.values_mut() {
            session.mark_saved();
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Entry<E = Vec<Event>> {
    epoch: String,
    transaction: u64,
    changes: Vec<Patch>,
    events: E,
    retained: usize,
}

#[derive(Serialize, Deserialize)]
enum Patch {
    Set(Vec<String>, Value),
    Remove(Vec<String>),
    Append(Vec<String>, String),
}

// Scalars are outside the tracked maps. Keep only the last committed counters.
#[derive(Default)]
pub(super) struct Watermark {
    fence: u64,
    trace: [u64; 3],
}

impl Conversation {
    fn mark_saved(&mut self) {
        self.access.take_changes();
        self.claims.take_changes();
        self.notes.take_changes();
        self.jobs.take_changes();
        self.agents.take_changes();
        self.leases.take_changes();
        self.resources.take_changes();
        self.offers.take_changes();
        self.messages.take_changes();
        self.tasks.take_changes();
        self.trace.rows.take_changes();
        self.journal = Some(Watermark {
            fence: self.fence,
            trace: self.trace.counters(),
        });
    }

    fn patches(&mut self, id: &str, out: &mut Vec<Patch>) {
        let Some(last) = &mut self.journal else {
            out.push(Patch::Set(vec![id.into()], json!(self)));
            self.mark_saved();
            return;
        };
        if last.fence != self.fence {
            out.push(Patch::Set(
                vec![id.into(), "fence".into()],
                json!(self.fence),
            ));
            last.fence = self.fence;
        }
        let counters = self.trace.counters();
        for (i, key) in ["next", "failures", "tokens"].iter().enumerate() {
            if last.trace[i] != counters[i] {
                out.push(Patch::Set(
                    vec![id.into(), "trace".into(), (*key).into()],
                    json!(counters[i]),
                ));
            }
        }
        last.trace = counters;
        self.trace.rows.patches(&[id, "trace", "rows"], out);
        self.access.patches(&[id, "access"], out);
        self.claims.patches(&[id, "claims"], out);
        self.notes.patches(&[id, "notes"], out);
        self.jobs.patches(&[id, "jobs"], out);
        self.agents.patches(&[id, "agents"], out);
        self.leases.patches(&[id, "leases"], out);
        self.offers.patches(&[id, "offers"], out);
        // Acknowledgements and replies never change the original message body.
        for (key, existed) in self.messages.take_changes() {
            let path = vec![id.into(), "messages".into(), key.clone()];
            match self.messages.get(&key) {
                Some(r) if existed => {
                    let field =
                        |name: &str| vec![id.into(), "messages".into(), key.clone(), name.into()];
                    out.push(Patch::Set(field("delivered"), json!(r.delivered)));
                    out.push(Patch::Set(field("answer_id"), json!(r.answer_id)));
                }
                Some(r) => out.push(Patch::Set(path, json!(r))),
                None if existed => out.push(Patch::Remove(path)),
                None => {}
            }
        }
        self.tasks.patches(&[id, "tasks"], out);
        // Resource bodies are append-only and may be several MiB long.
        for (key, existed) in self.resources.take_changes() {
            let path = vec![id.into(), "resources".into(), key.clone()];
            match self.resources.get(&key) {
                Some(r) if existed => {
                    let field =
                        |name: &str| vec![id.into(), "resources".into(), key.clone(), name.into()];
                    out.push(Patch::Append(field("text"), r.text[r.append_from..].into()));
                    out.push(Patch::Set(field("updated_ms"), json!(r.updated_ms)));
                    out.push(Patch::Set(field("sealed"), json!(r.sealed)));
                }
                Some(r) => out.push(Patch::Set(path, json!(r))),
                None if existed => out.push(Patch::Remove(path)),
                None => {}
            }
        }
    }
}

impl<K: Ord + Clone + ToString, V: Serialize> Records<K, V> {
    fn patches(&mut self, prefix: &[&str], out: &mut Vec<Patch>) {
        for (key, existed) in self.take_changes() {
            let mut path: Vec<String> = prefix.iter().map(|s| s.to_string()).collect();
            path.push(key.to_string());
            match self.get(&key) {
                Some(v) => out.push(Patch::Set(path, json!(v))),
                None if existed => out.push(Patch::Remove(path)),
                None => {}
            }
        }
    }
}

fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Tieline journal")
}

impl Patch {
    fn apply(self, mut root: &mut Value) -> io::Result<()> {
        let path = match &self {
            Self::Set(p, _) | Self::Remove(p) | Self::Append(p, _) => p,
        };
        let (key, parents) = path.split_last().ok_or_else(corrupt)?;
        for p in parents {
            root = root.get_mut(p).ok_or_else(corrupt)?;
        }
        let key = key.clone();
        let map = root.as_object_mut().ok_or_else(corrupt)?;
        match self {
            Self::Set(_, value) => {
                map.insert(key, value);
            }
            Self::Remove(_) => {
                map.remove(&key).ok_or_else(corrupt)?;
            }
            Self::Append(_, more) => {
                let Some(Value::String(s)) = map.get_mut(&key) else {
                    return Err(corrupt());
                };
                s.push_str(&more);
            }
        }
        Ok(())
    }
}

impl Store {
    fn recover(&self, mut state: State) -> io::Result<State> {
        let file = match File::open(self.directory.join("updates.wal")) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(state),
            other => other?,
        };
        let mut reader = io::BufReader::new(file);
        let mut sessions = json!(state.sessions);
        let mut line = Vec::new();
        loop {
            line.clear();
            reader.read_until(b'\n', &mut line)?;
            // A crash before the newline leaves only the last transaction incomplete.
            if !line.ends_with(b"\n") {
                break;
            }
            let entry: Entry = serde_json::from_slice(&line).map_err(io::Error::other)?;
            if entry.epoch != state.epoch {
                return Err(corrupt());
            }
            if entry.transaction <= state.transaction {
                continue;
            }
            if state.transaction.checked_add(1) != Some(entry.transaction) {
                return Err(corrupt());
            }
            for patch in entry.changes {
                patch.apply(&mut sessions)?;
            }
            for event in entry.events {
                state.head = state.head.checked_add(1).ok_or_else(corrupt)?;
                if event.seq != Some(state.head) {
                    return Err(corrupt());
                }
                state.events.push_back(event);
            }
            if entry.retained > state.events.len() {
                return Err(corrupt());
            }
            state.events.drain(..state.events.len() - entry.retained);
            state.transaction = entry.transaction;
        }
        state.sessions = serde_json::from_value(sessions).map_err(io::Error::other)?;
        Ok(state)
    }

    pub(super) fn append(
        &self,
        state: &mut State,
        events: &[Event],
        session_id: Option<&str>,
    ) -> io::Result<()> {
        let path = self.directory.join("updates.wal");
        if state.transaction.is_multiple_of(64) || path.metadata()?.len() > 4 * 1024 * 1024 {
            return self.save(state);
        }
        let mut changes = Vec::new();
        // On any I/O failure the runtime fails closed until recovery, so we
        // can drain the dirty keys here without retaining a rollback copy.
        if let Some(id) = session_id {
            state
                .sessions
                .get_mut(id)
                .ok_or_else(corrupt)?
                .patches(id, &mut changes);
        } else {
            // The expiry timer can advance multiple sessions in one transaction.
            for (id, session) in &mut state.sessions {
                session.patches(id, &mut changes);
            }
        }
        let entry = Entry {
            epoch: state.epoch.clone(),
            transaction: state.transaction,
            changes,
            events,
            retained: state.events.len(),
        };
        let mut line = serde_json::to_vec(&entry).map_err(io::Error::other)?;
        line.push(b'\n');
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        let mut file = options.append(true).open(path)?;
        file.write_all(&line)?;
        file.sync_data()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply_and_check(runtime: &Runtime, agent: &str, op: &str, mut params: Value) -> Value {
        let cursor = params
            .as_object_mut()
            .unwrap()
            .remove("offset")
            .and_then(|v| v.as_u64());
        let mut req = Request::new(op, params);
        req.cursor = cursor;
        let response = runtime
            .run(
                &Identity {
                    agent: agent.into(),
                    session_id: "s".into(),
                },
                req,
            )
            .unwrap();
        let recovered = runtime.store.as_ref().unwrap().load().unwrap().unwrap();
        assert_eq!(
            json!(recovered),
            json!(*runtime.state.lock().unwrap()),
            "{op}"
        );
        response
    }

    #[test]
    fn replay_matches_live_state_after_each_mutation() {
        let dir = std::env::temp_dir().join(format!(
            "tieline-deltas-{}-{}",
            std::process::id(),
            registry::now()
        ));
        let mut runtime = Runtime::new(4, 100);
        let store = Store::open(&dir).unwrap();
        store.save(runtime.state.get_mut().unwrap()).unwrap();
        runtime.store = Some(store);
        let request = |agent, op, params| apply_and_check(&runtime, agent, op, params);
        let large = "🐈".repeat(8192);
        let wal_size = || dir.join("updates.wal").metadata().unwrap().len();
        request(
            "a",
            "agent.register",
            json!({"capabilities":["rust"],"ttl_ms":60000}),
        );
        request(
            "a",
            "agent.question",
            json!({"id":"q","to":"b","text":large}),
        );
        let before = wal_size();
        request("b", "agent.ack", json!({"id":"q"}));
        assert!(wal_size() - before < 4096);
        request(
            "b",
            "agent.answer",
            json!({"id":"a","to":"a","reply_to":"q","text":"ok"}),
        );
        request("a", "agent.unregister", json!({}));
        request(
            "a",
            "resource.put",
            json!({"id":"log","more":true,"text":large}),
        );
        let before = wal_size();
        request(
            "a",
            "resource.put",
            json!({"id":"log","text":"tail","offset":large.len()}),
        );
        assert!(wal_size() - before < 4096);
        request(
            "a",
            "task.update",
            json!({"id":"t","revision":0,"files":["lib.rs"],"progress":"ready","pending_tests":[]}),
        );
        request(
            "a",
            "context.set",
            json!({"task":"t","revision":1,"notes":{"objective":"build"}}),
        );
        request(
            "a",
            "lease.acquire",
            json!({"resource":"lib.rs","ttl_ms":60000}),
        );
        request(
            "a",
            "handoff",
            json!({"id":"h","task":"t","to":"b","revision":2,"objective":"ship"}),
        );
        request("b", "handoff.accept", json!({"id":"h"}));
        request("a", "task.enqueue", json!({"id":"job","objective":"build"}));
        let job = request("b", "task.claim", json!({"key":"first","ttl_ms":60000}));
        request(
            "b",
            "task.complete",
            json!({"id":"job","fence":job["fence"]}),
        );
        request(
            "a",
            "maintenance.prune",
            json!({"before_ms":registry::now()}),
        );
        drop(runtime);
        fs::remove_dir_all(dir).unwrap();
    }
}
