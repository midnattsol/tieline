//! Windows Named Pipe server implementation (`PIPE_REJECT_REMOTE_CLIENTS`).

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, BufReader};
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::FromRawHandle;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::protocol::{Request, Response};

use super::server::{
    ClientSlotGuard, EventSender, InFlightMap, Server, ServerConfig, handle_stream_loop,
};
use super::{PeerCred, TransportError};

const PIPE_ACCESS_DUPLEX: u32 = 0x0000_0003;
const PIPE_TYPE_BYTE: u32 = 0x0000_0000;
const PIPE_READMODE_BYTE: u32 = 0x0000_0000;
const PIPE_WAIT: u32 = 0x0000_0000;
const PIPE_REJECT_REMOTE_CLIENTS: u32 = 0x0000_0008;
const PIPE_UNLIMITED_INSTANCES: u32 = 255;
const ERROR_PIPE_CONNECTED: i32 = 535;
const INVALID_HANDLE_VALUE: *mut std::ffi::c_void = -1isize as *mut std::ffi::c_void;

#[link(name = "kernel32")]
unsafe extern "system" {
    fn CreateNamedPipeW(
        name: *const u16,
        open_mode: u32,
        pipe_mode: u32,
        max_instances: u32,
        out_buf: u32,
        in_buf: u32,
        default_timeout: u32,
        security: *mut std::ffi::c_void,
    ) -> *mut std::ffi::c_void;
    fn ConnectNamedPipe(pipe: *mut std::ffi::c_void, overlapped: *mut std::ffi::c_void) -> i32;
    fn CloseHandle(handle: *mut std::ffi::c_void) -> i32;
}

pub(super) fn bind_named_pipe<F>(config: ServerConfig, handler: F) -> Result<Server, TransportError>
where
    F: Fn(Request, PeerCred, &EventSender) -> Response + Send + Sync + 'static,
{
    let wide_name: Vec<u16> = OsStr::new(&config.socket_path)
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_bg = Arc::clone(&shutdown);
    let active_clients = Arc::new(AtomicUsize::new(0));
    let in_flight: Arc<InFlightMap> = Arc::new(Mutex::new(HashMap::new()));
    let event_bus = config.event_bus.clone();
    let bus_bg = event_bus.clone();
    let handler = Arc::new(handler);
    let max_clients = config.max_concurrent_clients.max(1);
    let max_line = config.max_line_bytes.max(1024);

    thread::Builder::new()
        .name("tieline-win-accept".to_owned())
        .spawn(move || {
            while !shutdown_bg.load(Ordering::Acquire) {
                let handle = unsafe {
                    CreateNamedPipeW(
                        wide_name.as_ptr(),
                        PIPE_ACCESS_DUPLEX,
                        PIPE_TYPE_BYTE
                            | PIPE_READMODE_BYTE
                            | PIPE_WAIT
                            | PIPE_REJECT_REMOTE_CLIENTS,
                        PIPE_UNLIMITED_INSTANCES,
                        64 * 1024,
                        64 * 1024,
                        0,
                        std::ptr::null_mut(),
                    )
                };
                if handle == INVALID_HANDLE_VALUE || handle.is_null() {
                    break;
                }
                let ok = unsafe { ConnectNamedPipe(handle, std::ptr::null_mut()) } != 0
                    || io::Error::last_os_error().raw_os_error() == Some(ERROR_PIPE_CONNECTED);
                if !ok || shutdown_bg.load(Ordering::Acquire) {
                    unsafe {
                        CloseHandle(handle);
                    }
                    continue;
                }
                let file = unsafe { File::from_raw_handle(handle) };
                let prev = active_clients.fetch_add(1, Ordering::AcqRel);
                if prev >= max_clients {
                    active_clients.fetch_sub(1, Ordering::AcqRel);
                    continue;
                }
                let h = Arc::clone(&handler);
                let slot = ClientSlotGuard::new(Arc::clone(&active_clients));
                let reg = Arc::clone(&in_flight);
                let bus_conn = bus_bg.clone();
                let stop_conn = Arc::clone(&shutdown_bg);
                let _ = thread::Builder::new()
                    .name("tieline-win-client".to_owned())
                    .spawn(move || {
                        let _slot = slot;
                        if let Ok(writer) = file.try_clone() {
                            let events = EventSender::new(writer, max_line);
                            let mut reader = BufReader::new(file);
                            let peer = PeerCred { uid: 0, pid: None };
                            handle_stream_loop(
                                &mut reader,
                                &events,
                                peer,
                                h.as_ref(),
                                &reg,
                                bus_conn.as_ref(),
                                &stop_conn,
                                max_line,
                            );
                        }
                    });
            }
        })?;

    Ok(Server {
        socket_path: config.socket_path,
        latest_symlink: None,
        shutdown,
        managed_bus: false,
        event_bus,
    })
}
