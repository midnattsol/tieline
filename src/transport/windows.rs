//! Local byte-mode named pipes. All calls use overlapped I/O so shutdown
//! can interrupt a pending accept, read, replay or event write.
use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_IO_PENDING, ERROR_NO_DATA, ERROR_OPERATION_ABORTED,
        ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED, ERROR_PIPE_NOT_CONNECTED, HANDLE,
        INVALID_HANDLE_VALUE, WAIT_FAILED, WAIT_OBJECT_0, WAIT_TIMEOUT,
    },
    Storage::FileSystem::{
        FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX, ReadFile,
        WriteFile,
    },
    System::{
        IO::{CancelIoEx, GetOverlappedResult, OVERLAPPED},
        Pipes::{
            ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
            PIPE_REJECT_REMOTE_CLIENTS, PIPE_UNLIMITED_INSTANCES, PeekNamedPipe,
        },
        Threading::{
            CreateEventW, INFINITE, SetEvent, WaitForMultipleObjects, WaitForSingleObject,
        },
    },
};

use super::server::{Connections, EventSender, Server, ServerConfig};
use super::{PeerCred, TransportError};
use crate::protocol::{Request, Response};

#[derive(Clone)]
pub(super) struct Signal(Arc<OwnedHandle>);

impl Signal {
    fn new() -> io::Result<Self> {
        // SAFETY: unnamed, non-inheritable manual-reset event. All optional pointers are null.
        let handle = unsafe { CreateEventW(null(), 1, 0, null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the successful call returned a new owned handle.
        Ok(Self(Arc::new(unsafe {
            OwnedHandle::from_raw_handle(handle)
        })))
    }

    pub(super) fn set(&self) {
        // SAFETY: the reference holds the event open.
        unsafe { SetEvent(self.0.as_raw_handle()) };
    }

    fn signalled(&self) -> bool {
        // SAFETY: the reference holds the event open.
        unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) == WAIT_OBJECT_0 }
    }
}

fn pipe_name(path: &Path) -> io::Result<Vec<u16>> {
    let name: Vec<_> = path.as_os_str().encode_wide().collect();
    let prefix = r"\\.\pipe\";
    if name.contains(&0)
        || name.len() <= prefix.len()
        || !path
            .to_string_lossy()
            .get(..prefix.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(prefix))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a local named pipe",
        ));
    }
    Ok(name.into_iter().chain([0]).collect())
}

#[derive(Clone)]
pub(super) struct Pipe {
    file: Arc<OwnedHandle>,
    closed: Signal,
    deadline: Option<Instant>,
    read_timeout: Option<Duration>,
    write_timeout: Arc<Mutex<Option<Duration>>>,
}

fn timeout_ms(deadline: Option<Instant>) -> u32 {
    deadline.map_or(INFINITE, |end| {
        let nanos = end.saturating_duration_since(Instant::now()).as_nanos();
        nanos.div_ceil(1_000_000).min((INFINITE - 1) as u128) as u32
    })
}

impl Pipe {
    fn new(handle: OwnedHandle, timeout: Option<Duration>) -> io::Result<Self> {
        Ok(Self {
            file: Arc::new(handle),
            closed: Signal::new()?,
            deadline: None,
            read_timeout: timeout,
            write_timeout: Arc::new(Mutex::new(timeout)),
        })
    }

    pub(super) fn open(path: &Path, timeout: Duration) -> io::Result<Self> {
        pipe_name(path)?;
        let deadline = Instant::now() + timeout.min(Duration::from_secs(600));
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            match OpenOptions::new()
                .read(true)
                .write(true)
                .custom_flags(FILE_FLAG_OVERLAPPED)
                .open(path)
            {
                Ok(file) => return Self::new(file.into(), None),
                Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                    thread::sleep(left.min(Duration::from_millis(2)));
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn listen(name: &[u16], first: bool, timeout: Duration) -> io::Result<Self> {
        let mut flags = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED;
        if first {
            flags |= FILE_FLAG_FIRST_PIPE_INSTANCE;
        }
        // SAFETY: name is NUL-terminated by pipe_name. Default ACL, byte type and wait mode.
        let handle = unsafe {
            CreateNamedPipeW(
                name.as_ptr(),
                flags,
                PIPE_REJECT_REMOTE_CLIENTS,
                PIPE_UNLIMITED_INSTANCES,
                65536,
                65536,
                0,
                null(),
            )
        };
        if handle == INVALID_HANDLE_VALUE {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: ownership of this newly created pipe passes to OwnedHandle once.
        Self::new(
            unsafe { OwnedHandle::from_raw_handle(handle) },
            Some(timeout),
        )
    }

    pub(super) fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    pub(super) fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        *self.write_timeout.lock().unwrap() = timeout;
        Ok(())
    }

    pub(super) fn disconnect(&self) {
        self.closed.set();
        // SAFETY: only the server calls this on its owned instance. Outstanding
        // operations still drain their completions before releasing buffers.
        // Wake the peer even if a handler retained a clone of EventSender.
        unsafe { DisconnectNamedPipe(self.file.as_raw_handle()) };
    }

    pub(super) fn is_closed(&self) -> bool {
        if self.closed.signalled() {
            return true;
        }
        // SAFETY: an overlapped handle supports a non-consuming peek without a data buffer.
        let ok = unsafe {
            PeekNamedPipe(
                self.file.as_raw_handle(),
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                null_mut(),
            )
        };
        ok == 0
            && io::Error::last_os_error().raw_os_error().is_some_and(|n| {
                matches!(
                    n as u32,
                    ERROR_BROKEN_PIPE | ERROR_NO_DATA | ERROR_PIPE_NOT_CONNECTED
                )
            })
    }

    // The operation, event, handle and borrowed buffer all outlive completion.
    // Even on timeout CancelIoEx only initiates cancellation, so drain the
    // result before letting the kernel lose access to the OVERLAPPED storage.
    fn transfer(
        &self,
        deadline: Option<Instant>,
        stop: &Signal,
        submit: impl FnOnce(HANDLE, *mut OVERLAPPED) -> i32,
    ) -> io::Result<usize> {
        if stop.signalled() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        if timeout_ms(deadline) == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let ready = Signal::new()?;
        let file = self.file.as_raw_handle();
        let mut operation = OVERLAPPED {
            hEvent: ready.0.as_raw_handle(),
            ..Default::default()
        };
        let ptr = &raw mut operation;
        let mut bytes = 0;
        if submit(file, ptr) == 0 {
            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
                return Err(err);
            }
            let handles = [ready.0.as_raw_handle(), stop.0.as_raw_handle()];
            // SAFETY: the handles and their array remain valid for the wait.
            let wait =
                unsafe { WaitForMultipleObjects(2, handles.as_ptr(), 0, timeout_ms(deadline)) };
            if wait != WAIT_OBJECT_0 {
                let err = match wait {
                    WAIT_FAILED => io::Error::last_os_error(),
                    WAIT_TIMEOUT => io::ErrorKind::TimedOut.into(),
                    _ => io::ErrorKind::BrokenPipe.into(),
                };
                // SAFETY: cancel only this operation and wait for its terminal state.
                let completed = unsafe {
                    CancelIoEx(file, ptr);
                    GetOverlappedResult(file, ptr, &mut bytes, 1)
                };
                // A read can win the race with cancellation. Preserve its bytes
                // so a polling subscription never resumes in the middle of a frame.
                if wait == WAIT_TIMEOUT {
                    if completed != 0 {
                        return Ok(bytes as usize);
                    }
                    let result = io::Error::last_os_error();
                    if result.raw_os_error() != Some(ERROR_OPERATION_ABORTED as i32) {
                        return Err(result);
                    }
                }
                return Err(err);
            }
        }
        // SAFETY: the operation either completed inline or signalled its private event.
        if unsafe { GetOverlappedResult(file, ptr, &mut bytes, 1) } == 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(bytes as usize)
        }
    }

    fn connect(&self, stop: &Signal) -> io::Result<PeerCred> {
        // SAFETY: transfer owns the operation until completion.
        if let Err(e) = self.transfer(None, stop, |file, op| unsafe { ConnectNamedPipe(file, op) })
            && e.raw_os_error() != Some(ERROR_PIPE_CONNECTED as i32)
        {
            return Err(e);
        }
        let mut pid = 0;
        // SAFETY: connected server pipe, writable process identifier.
        if unsafe { GetNamedPipeClientProcessId(self.file.as_raw_handle(), &mut pid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(PeerCred {
            uid: 0,
            pid: Some(pid),
        })
    }

    fn deadline(&self, timeout: Option<Duration>) -> Option<Instant> {
        self.deadline
            .or_else(|| timeout.and_then(|t| Instant::now().checked_add(t)))
    }
}

impl Read for Pipe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let count = buf.len().min(u32::MAX as usize) as u32;
        // SAFETY: transfer finishes the operation before releasing the exclusive buffer.
        let result = self.transfer(
            self.deadline(self.read_timeout),
            &self.closed,
            |file, op| unsafe { ReadFile(file, buf.as_mut_ptr(), count, null_mut(), op) },
        );
        match result {
            Err(e) if e.raw_os_error() == Some(ERROR_BROKEN_PIPE as i32) => Ok(0),
            other => other,
        }
    }
}

impl Write for Pipe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let count = buf.len().min(u32::MAX as usize) as u32;
        let deadline = self.deadline(*self.write_timeout.lock().unwrap());
        // SAFETY: transfer finishes the operation while buf remains borrowed and readable.
        self.transfer(deadline, &self.closed, |file, op| unsafe {
            WriteFile(file, buf.as_ptr(), count, null_mut(), op)
        })
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn bind_named_pipe<F>(config: ServerConfig, handler: F) -> Result<Server, TransportError>
where
    F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
{
    let name = pipe_name(&config.socket_path)?;
    let timeout = config.io_timeout;
    let first = Pipe::listen(&name, true, timeout)?;
    let stop = Signal::new()?;
    let wake = stop.clone();
    let clients = Connections::new(&config, handler);
    let shutdown = clients.shutdown.clone();
    let sessions = clients.sessions.clone();
    let listener = thread::Builder::new()
        .name("tieline-win-accept".into())
        .spawn(move || {
            let mut pipe = first;
            while !clients.shutdown.load(Ordering::Acquire) {
                let peer = pipe.connect(&wake);
                // Keep at least one instance open until the next is created.
                let next = loop {
                    if clients.shutdown.load(Ordering::Acquire) {
                        return;
                    }
                    if let Ok(next) = Pipe::listen(&name, false, timeout) {
                        break next;
                    }
                    thread::sleep(Duration::from_millis(10));
                };
                if let Ok(peer) = peer {
                    clients.accept(pipe, peer);
                }
                pipe = next;
            }
        })?;
    Ok(Server {
        socket_path: config.socket_path,
        stop,
        listener: Some(listener),
        sessions,
        shutdown,
        managed_bus: false,
        event_bus: config.event_bus,
    })
}

pub(super) fn discover() -> Vec<super::ServiceEndpoint> {
    use windows_sys::Win32::Storage::FileSystem::{
        FindClose, FindFirstFileW, FindNextFileW, WIN32_FIND_DATAW,
    };
    let pattern: Vec<_> = r"\\.\pipe\*".encode_utf16().chain([0]).collect();
    let mut entry = WIN32_FIND_DATAW::default();
    // SAFETY: the pattern is NUL terminated. The search API initializes entry.
    let search = unsafe { FindFirstFileW(pattern.as_ptr(), &mut entry) };
    if search == INVALID_HANDLE_VALUE {
        return Vec::new();
    }
    let mut out = Vec::new();
    loop {
        let n = entry
            .cFileName
            .iter()
            .position(|c| *c == 0)
            .unwrap_or(entry.cFileName.len());
        if let Ok(name) = String::from_utf16(&entry.cFileName[..n])
            && let Some((tool, pid)) = name
                .strip_prefix("tieline-")
                .and_then(|s| s.rsplit_once('-'))
            && !tool.is_empty()
            && pid.bytes().all(|c| c.is_ascii_digit())
            && let Ok(pid) = pid.parse::<u32>()
            && pid > 0
        {
            out.push(super::ServiceEndpoint {
                tool: tool.into(),
                pid: Some(pid),
                socket_path: super::tieline_runtime_dir().join(name),
            });
        }
        // SAFETY: search is live until FindClose below.
        if unsafe { FindNextFileW(search, &mut entry) } == 0 {
            break;
        }
    }
    // SAFETY: release exactly the valid enumeration handle obtained above.
    unsafe { FindClose(search) };
    out.sort_by(|a, b| a.tool.cmp(&b.tool).then(a.pid.cmp(&b.pid)));
    out
}
