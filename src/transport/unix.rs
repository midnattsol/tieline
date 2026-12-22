//! Share one Unix socket descriptor across buffered reads, writes and timeout
//! changes. UnixStream implements I/O on shared references, so a blocking read
//! does not hold a lock that prevents an event from being sent.
use std::io::{self, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct SharedStream(pub Arc<UnixStream>, pub Option<Instant>);

impl Read for SharedStream {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if let Some(deadline) = self.1 {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(io::ErrorKind::TimedOut.into());
            }
            self.0.set_read_timeout(Some(left))?;
        }
        (&*self.0).read(buf)
    }
}

impl Write for SharedStream {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::time::{Duration, Instant};

pub(super) fn poll(fd: i32, events: libc::c_short, deadline: Option<Instant>) -> io::Result<()> {
    let mut entry = libc::pollfd {
        fd,
        events,
        revents: 0,
    };
    loop {
        let timeout = match deadline {
            None => -1,
            Some(end) => {
                let left = end.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                left.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128) as i32
            }
        };
        // SAFETY: the caller keeps the descriptor open throughout this wait.
        match unsafe { libc::poll(&mut entry, 1, timeout) } {
            n if n > 0 => return Ok(()),
            0 => continue,
            _ => {
                let err = io::Error::last_os_error();
                if err.kind() != io::ErrorKind::Interrupted {
                    return Err(err);
                }
            }
        }
    }
}

fn socket() -> io::Result<UnixStream> {
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd"
    ))]
    let flags = libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK;
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd"
    )))]
    let flags = 0;
    // SAFETY: create one local stream socket, then transfer ownership to UnixStream.
    let fd = unsafe { libc::socket(libc::AF_UNIX, libc::SOCK_STREAM | flags, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the new descriptor is exclusively owned by this stream.
    let stream = unsafe { UnixStream::from_raw_fd(fd) };
    if flags == 0 {
        // SAFETY: the socket remains open for the duration of fcntl.
        if unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
            return Err(io::Error::last_os_error());
        }
        stream.set_nonblocking(true)?;
    }
    Ok(stream)
}

// A blocking connect can stall indefinitely behind a full listen backlog.
pub(super) fn connect(path: &Path, timeout: Duration) -> io::Result<UnixStream> {
    let deadline = Instant::now() + timeout.min(Duration::from_secs(600));
    let bytes = path.as_os_str().as_bytes();
    // SAFETY: the address is plain integer fields and a fixed char array.
    let mut address: libc::sockaddr_un = unsafe { std::mem::zeroed() };
    let abstract_addr =
        cfg!(any(target_os = "linux", target_os = "android")) && bytes.first() == Some(&0);
    let len = bytes.len() + usize::from(!abstract_addr);
    if bytes.is_empty() || len > address.sun_path.len() || !abstract_addr && bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid Unix socket path",
        ));
    }
    address.sun_family = libc::AF_UNIX as _;
    for (out, &b) in address.sun_path.iter_mut().zip(bytes) {
        *out = b as libc::c_char;
    }
    let len = (std::mem::offset_of!(libc::sockaddr_un, sun_path) + len) as libc::socklen_t;
    #[cfg(any(
        target_vendor = "apple",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "openbsd",
        target_os = "dragonfly"
    ))]
    {
        address.sun_len = len as u8;
    }
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let stream = socket()?;
        let fd = stream.as_raw_fd();
        // SAFETY: the address has been initialized and its length was bounded above.
        if unsafe { libc::connect(fd, (&raw const address).cast(), len) } == 0 {
            return Ok(stream);
        }
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EINPROGRESS) {
            poll(fd, libc::POLLOUT, Some(deadline))?;
            if let Some(err) = stream.take_error()? {
                return Err(err);
            }
            return Ok(stream);
        }
        match err.kind() {
            io::ErrorKind::Interrupted => continue,
            io::ErrorKind::WouldBlock => std::thread::sleep(left.min(Duration::from_millis(2))),
            _ => return Err(err),
        }
    }
}
