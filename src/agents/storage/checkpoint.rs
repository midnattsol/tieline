//! Build a checkpoint from an immutable, synced journal prefix. The writer
//! can continue appending until a short exclusive swap of the remaining tail.
use super::*;
use std::io::{Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const ENTRIES: u64 = 64;
const BYTES: u64 = 4 << 20;
const AGE: Duration = Duration::from_secs(60);

pub(super) fn sync_directory(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn replace(
    dir: &Path,
    name: &str,
    before_publish: impl FnOnce() -> io::Result<()>,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let temp = dir.join(format!("{name}.tmp"));
    if let Err(e) = fs::remove_file(&temp)
        && e.kind() != io::ErrorKind::NotFound
    {
        return Err(e);
    }
    {
        let mut file = create(&temp, true)?;
        write(&mut file)?;
        file.sync_all()?;
    }
    if let Err(e) = before_publish().and_then(|()| fs::rename(&temp, dir.join(name))) {
        let _ = fs::remove_file(temp);
        return Err(e);
    }
    sync_directory(dir)
}

pub(super) fn snapshot(dir: &Path, state: &impl Serialize) -> io::Result<()> {
    snapshot_with(dir, state, || Ok(()))
}

pub(super) fn snapshot_with(
    dir: &Path,
    state: &impl Serialize,
    before_publish: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    replace(dir, "state.json", before_publish, |file| {
        let mut writer = BufWriter::new(file);
        serde_json::to_writer(&mut writer, state).map_err(io::Error::other)?;
        writer.flush()
    })
}

#[derive(Clone, Copy, Default)]
struct Prefix {
    transaction: u64,
    bytes: u64,
}

#[derive(Default)]
struct Journal {
    bytes: u64,
    compacted: u64,
    requested: u64,
    since: Option<Instant>,
    pending: Option<Prefix>,
    running: bool,
}

#[derive(Default)]
struct Shared {
    journal: Mutex<Journal>,
    ready: Condvar,
    failed: AtomicBool,
}

#[derive(Default)]
pub(super) struct Writer {
    shared: Arc<Shared>,
    worker: Mutex<Option<JoinHandle<io::Result<()>>>>,
}

impl Writer {
    pub(super) fn failed(&self) -> bool {
        self.shared.failed.load(Ordering::Acquire)
    }

    pub(super) fn finish(&self) -> io::Result<()> {
        if let Some(worker) = self.worker.lock().unwrap().take() {
            worker.join().map_err(|_| corrupt())??;
        }
        if self.failed() {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(super) fn reset(&self, file: File, transaction: u64) -> io::Result<()> {
        file.set_len(0)?;
        file.sync_all()?;
        *self.shared.journal.lock().unwrap() = Journal {
            compacted: transaction,
            since: Some(Instant::now()),
            ..Journal::default()
        };
        Ok(())
    }

    pub(super) fn append(
        &self,
        dir: &Path,
        transaction: u64,
        line: &[u8],
    ) -> io::Result<(Duration, bool)> {
        let mut journal = self.shared.journal.lock().unwrap();
        // One active checkpoint and at most one coalesced request. Bound the
        // recovery work even if storage is slower than incoming mutations.
        while journal.running
            && !self.failed()
            && (journal.bytes >= BYTES * 3 || transaction - journal.compacted > ENTRIES * 4)
        {
            journal = self.shared.ready.wait(journal).unwrap();
        }
        if self.failed() {
            return Err(corrupt());
        }
        let mut options = OpenOptions::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW);
        }
        let sync = {
            let mut file = options.append(true).open(dir.join("updates.wal"))?;
            if file.metadata()?.len() != journal.bytes {
                return Err(corrupt());
            }
            file.write_all(line)?;
            let sync = Instant::now();
            file.sync_data()?;
            sync.elapsed()
        };
        journal.bytes += line.len() as u64;
        let requested = transaction.is_multiple_of(ENTRIES)
            || journal.bytes - journal.requested >= BYTES
            || journal.since.is_some_and(|at| at.elapsed() >= AGE);
        if requested {
            journal.pending = Some(Prefix {
                transaction,
                bytes: journal.bytes,
            });
            journal.since = Some(Instant::now());
            journal.requested = journal.bytes;
            if !journal.running {
                let shared = self.shared.clone();
                let dir = dir.to_owned();
                let worker = thread::Builder::new()
                    .name("tieline-checkpoint".into())
                    .spawn(move || shared.run(&dir))?;
                journal.running = true;
                *self.worker.lock().unwrap() = Some(worker);
            }
        }
        Ok((sync, requested))
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // The enclosing Store still owns writer.lock while this joins.
        let _ = self.finish();
    }
}

impl Shared {
    fn run(&self, dir: &Path) -> io::Result<()> {
        let result =
            std::panic::catch_unwind(|| self.compact(dir)).unwrap_or_else(|_| Err(corrupt()));
        if result.is_err() {
            let _guard = self.journal.lock().unwrap_or_else(|e| e.into_inner());
            self.failed.store(true, Ordering::Release);
            self.ready.notify_all();
        }
        result
    }

    fn compact(&self, dir: &Path) -> io::Result<()> {
        let mut journal = self.journal.lock().unwrap();
        while let Some(prefix) = journal.pending.take() {
            drop(journal);
            let state = restore(dir, Some(prefix.bytes))?.ok_or_else(corrupt)?;
            if state.transaction != prefix.transaction {
                return Err(corrupt());
            }
            snapshot(dir, &state)?;
            drop(state);
            journal = self.journal.lock().unwrap();
            let remaining = journal.bytes - prefix.bytes;
            // After a crash either journal works with the new snapshot. Never
            // discard transactions accepted while the snapshot was being built.
            replace(
                dir,
                "updates.wal",
                || Ok(()),
                |target| {
                    let mut source = File::open(dir.join("updates.wal"))?;
                    source.seek(SeekFrom::Start(prefix.bytes))?;
                    if io::copy(&mut source, target)? != remaining {
                        return Err(corrupt());
                    }
                    Ok(())
                },
            )?;
            journal.bytes = remaining;
            journal.compacted = prefix.transaction;
            journal.requested -= prefix.bytes;
            if let Some(next) = &mut journal.pending {
                next.bytes -= prefix.bytes;
            }
            self.ready.notify_all();
        }
        journal.running = false;
        Ok(())
    }
}
