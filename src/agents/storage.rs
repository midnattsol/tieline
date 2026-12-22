//! Single-writer journal with periodic checkpoints. Transport credentials stay out of storage.
use super::*;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, BufRead, BufWriter, Read, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

mod checkpoint;

pub(super) struct Store {
    writer: checkpoint::Writer,
    directory: PathBuf,
    _lock: File,
}

impl Runtime {
    // Keep recovery and the proposed retention window in memory until the
    // transport is bound. In particular, do not reset the journal here.
    pub(super) fn restore_store(&mut self, directory: &Path) -> io::Result<()> {
        let store = Store::open(directory)?;
        if let Some(mut state) = store.load()? {
            let excess = state.events.len().saturating_sub(self.history);
            state.events.drain(..excess);
            for session in state.sessions.values_mut() {
                session.restore_counts()?;
            }
            self.bus.restore(&state.epoch, state.head, &state.events);
            *self.state.get_mut().unwrap() = state;
        }
        self.store = Some(store);
        Ok(())
    }
}

fn write_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.write(true);
    options
}

fn create(path: &Path, exclusive: bool) -> io::Result<File> {
    write_options()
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
            directory: std::path::absolute(dir)?,
            writer: checkpoint::Writer::default(),
            _lock: lock,
        })
    }

    #[cfg(unix)]
    pub(super) fn recover_socket(&self, path: &Path) -> io::Result<()> {
        if path.symlink_metadata().is_err() {
            return Ok(());
        }
        use std::os::unix::ffi::OsStrExt;
        let mut lock = File::open(self.directory.join("writer.lock"))?;
        if let Ok((old, dev, ino)) = serde_json::from_reader::<_, (Vec<u8>, u64, u64)>(&mut lock)
            && old == std::path::absolute(path)?.as_os_str().as_bytes()
        {
            crate::transport::recover_endpoint(path, (dev, ino))?;
        }
        Ok(())
    }

    #[cfg(unix)]
    pub(super) fn remember_socket(&self, path: &Path, (dev, ino): (u64, u64)) -> io::Result<()> {
        use std::os::unix::ffi::OsStrExt;
        let mut lock = &self._lock;
        lock.set_len(0)?;
        serde_json::to_writer(
            &mut lock,
            &(std::path::absolute(path)?.as_os_str().as_bytes(), dev, ino),
        )?;
        lock.sync_data()
    }

    pub(super) fn load(&self) -> io::Result<Option<State>> {
        self.writer.finish()?;
        let Some(state) = restore(&self.directory, None)? else {
            return Ok(None);
        };
        Ok(Some(State {
            version: state.version,
            transaction: state.transaction,
            journal_required: state.journal_required,
            epoch: state.epoch,
            head: state.head,
            events: state.events,
            failed: false,
            sessions: serde_json::from_value(state.sessions).map_err(io::Error::other)?,
        }))
    }

    pub(super) fn save(
        &self,
        state: &mut State,
        before_publish: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.writer.finish()?;
        // Bootstrap legacy stores before requiring the journal on every open.
        if !state.journal_required && !self.directory.join("state.json").try_exists()? {
            checkpoint::snapshot(&self.directory, state)?;
        }
        // Check the journal can be opened for writing before publishing a
        // shorter window. Never recreate a required journal on recovery.
        let journal = write_options()
            .create(!state.journal_required)
            .open(self.directory.join("updates.wal"))?;
        if !state.journal_required {
            journal.sync_all()?;
            checkpoint::sync_directory(&self.directory)?;
            state.journal_required = true;
        }
        // A failed snapshot preparation must leave the previous writer's
        // recovery record intact. Keep the listener paused through the reset.
        checkpoint::snapshot_with(&self.directory, state, before_publish)?;
        self.writer.reset(journal, state.transaction)?;
        for session in state.sessions.values_mut() {
            session.mark_saved();
        }
        Ok(())
    }

    pub(super) fn failed(&self) -> bool {
        self.writer.failed()
    }
}

// Read the synced prefix of the journal while the live writer may append.
// Session patches operate directly on JSON, so compaction never clones the
// runtime's state or holds its lock while reading, serializing or syncing it.
fn restore(dir: &Path, prefix: Option<u64>) -> io::Result<Option<State<Value>>> {
    let bytes = match fs::read(dir.join("state.json")) {
        Err(e)
            if e.kind() == io::ErrorKind::NotFound && !dir.join("updates.wal").try_exists()? =>
        {
            return Ok(None);
        }
        other => other?,
    };
    let mut state: State<Value> = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
    drop(bytes);
    if state.version != 1
        || state.epoch.is_empty()
        || state.head == u64::MAX
        || !state.sessions.is_object()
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
    match File::open(dir.join("updates.wal")) {
        Err(e) if e.kind() == io::ErrorKind::NotFound && !state.journal_required => {}
        other => recover(
            &mut state,
            io::BufReader::new(other?.take(prefix.unwrap_or(u64::MAX))),
        )?,
    }
    if state.transaction == u64::MAX || state.head == u64::MAX {
        return Err(corrupt());
    }
    Ok(Some(state))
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
        self.archived.take_changes();
        self.tasks.take_changes();
        self.finished_tasks.take_changes();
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
        self.message_patches(id, out);
        self.archived.patches(&[id, "archived"], out);
        self.tasks.patches(&[id, "tasks"], out);
        self.finished_tasks.patches(&[id, "finished_tasks"], out);
        self.resource_patches(id, out);
    }

    fn message_patches(&mut self, id: &str, out: &mut Vec<Patch>) {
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
    }

    fn resource_patches(&mut self, id: &str, out: &mut Vec<Patch>) {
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

fn recover(state: &mut State<Value>, mut reader: impl BufRead) -> io::Result<()> {
    let checkpoint = state.transaction;
    let mut previous: Option<u64> = None;
    let mut line = Vec::new();
    loop {
        line.clear();
        reader.read_until(b'\n', &mut line)?;
        // A crash before the newline leaves only the last transaction incomplete.
        if !line.ends_with(b"\n") {
            break;
        }
        let entry: Entry = serde_json::from_slice(&line).map_err(io::Error::other)?;
        if entry.epoch != state.epoch
            || entry.transaction == 0
            || previous.is_some_and(|last| last.checked_add(1) != Some(entry.transaction))
        {
            return Err(corrupt());
        }
        previous = Some(entry.transaction);
        if entry.transaction <= checkpoint {
            continue;
        }
        if state.transaction.checked_add(1) != Some(entry.transaction) {
            return Err(corrupt());
        }
        for patch in entry.changes {
            patch.apply(&mut state.sessions)?;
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
    Ok(())
}

impl Store {
    pub(super) fn append(
        &self,
        state: &mut State,
        events: &[Event],
        session_id: Option<&str>,
    ) -> io::Result<()> {
        let start = Instant::now();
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
        let (sync, checkpoint) = self
            .writer
            .append(&self.directory, state.transaction, &line)?;
        if let Some(id) = session_id {
            let timings = &mut state.sessions.get_mut(id).unwrap().timings;
            if timings.samples.len() >= 256 {
                timings.samples.pop_front();
            }
            timings.samples.push_back(Sample {
                lock_wait: timings.lock_wait,
                total: start.elapsed(),
                sync,
                bytes: line.len(),
                checkpoint,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

// Local observations only. Never persist timing samples or expose another
// session's WAL volume, transaction numbers, or checkpoint contents.
#[derive(Default)]
pub(super) struct Timings {
    pub(super) lock_wait: Duration,
    samples: VecDeque<Sample>,
}

struct Sample {
    lock_wait: Duration,
    total: Duration,
    sync: Duration,
    bytes: usize,
    checkpoint: bool,
}

impl Timings {
    pub(super) fn summary(&self) -> Value {
        fn stats(mut values: Vec<u64>) -> Value {
            if values.is_empty() {
                return Value::Null;
            }
            values.sort_unstable();
            let n = values.len();
            json!({"samples":n,"p50":values[n/2],"p99":values[(n*99).div_ceil(100)-1],"max":values[n-1]})
        }
        let samples = &self.samples;
        let commit = |checkpoint| {
            stats(
                samples
                    .iter()
                    .filter(|s| s.checkpoint == checkpoint)
                    .map(|s| s.total.as_micros() as u64)
                    .collect(),
            )
        };
        json!({
            "lock_wait_us": stats(samples.iter().map(|s|s.lock_wait.as_micros() as u64).collect()),
            "wal_bytes":stats(samples.iter().map(|s|s.bytes as u64).collect()),
            "sync_us":stats(samples.iter().map(|s|s.sync.as_micros() as u64).collect()),
            "append_us":commit(false),
            "checkpoint_requested_us":commit(true)
        })
    }
}
