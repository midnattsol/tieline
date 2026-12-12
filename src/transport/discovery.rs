//! Service discovery, runtime socket paths, and kernel peer credential verification.

use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::unix::net::UnixStream;

#[cfg(unix)]
use super::{PeerCred, TransportError};

/// Discovered live `skald` service endpoint in the standard runtime directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServiceEndpoint {
    /// Tool name parsed from `<tool>-<pid>.sock`.
    pub tool: String,
    /// Process ID parsed from the socket filename when present.
    pub pid: Option<u32>,
    /// Filesystem path to the local IPC socket or pipe.
    pub socket_path: PathBuf,
}

/// Verifies that the connected Unix socket peer belongs to the current effective user
/// and returns its kernel-verified UID and PID (when available on the OS).
#[cfg(unix)]
pub fn verify_peer_credentials(stream: &UnixStream) -> Result<PeerCred, TransportError> {
    use std::os::unix::io::AsRawFd;

    let expected_uid = unsafe { libc::geteuid() };

    #[cfg(target_os = "linux")]
    let cred = {
        let mut ucred = libc::ucred {
            pid: 0,
            uid: 0,
            gid: 0,
        };
        let mut len = std::mem::size_of::<libc::ucred>() as libc::socklen_t;
        let rc = unsafe {
            libc::getsockopt(
                stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_PEERCRED,
                (&raw mut ucred).cast::<libc::c_void>(),
                &raw mut len,
            )
        };
        if rc != 0 {
            return Err(TransportError::Io(io::Error::last_os_error()));
        }
        PeerCred {
            uid: ucred.uid,
            pid: (ucred.pid > 0).then_some(ucred.pid as u32),
        }
    };

    #[cfg(any(
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    ))]
    let cred = {
        let mut euid: libc::uid_t = 0;
        let mut egid: libc::gid_t = 0;
        let rc = unsafe { libc::getpeereid(stream.as_raw_fd(), &raw mut euid, &raw mut egid) };
        if rc != 0 {
            return Err(TransportError::Io(io::Error::last_os_error()));
        }
        PeerCred {
            uid: euid,
            pid: None,
        }
    };

    #[cfg(not(any(
        target_os = "linux",
        target_os = "macos",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd"
    )))]
    let cred = PeerCred {
        uid: expected_uid,
        pid: None,
    };

    if cred.uid != expected_uid {
        return Err(TransportError::PeerUnauthorized {
            peer_uid: cred.uid,
            expected_uid,
        });
    }
    Ok(cred)
}

/// Standard shared runtime directory for `skald` service discovery (`$XDG_RUNTIME_DIR/skald`).
pub fn skald_runtime_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(xdg).join("skald");
    }
    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0u32;
    std::env::temp_dir().join(format!("skald-{uid}"))
}

/// Returns the canonical Windows Named Pipe path for a `skald` tool instance.
pub fn skald_pipe_path(tool: &str, pid: u32) -> PathBuf {
    PathBuf::from(format!(r"\\.\pipe\skald-{tool}-{pid}"))
}

/// Resolves a socket path from an environment variable or fallback path.
pub fn resolve_socket_path(env_var: &str, fallback: Option<PathBuf>) -> Option<PathBuf> {
    if let Some(p) = std::env::var_os(env_var).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(p));
    }
    fallback
}

/// Discovers live `skald` services registered in the standard runtime directory.
pub fn discover_services() -> Vec<ServiceEndpoint> {
    discover_services_in(&skald_runtime_dir())
}

/// Discovers live `skald` services registered inside `dir` (filtering out stale dead sockets).
pub fn discover_services_in(dir: &Path) -> Vec<ServiceEndpoint> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(stem) = name.strip_suffix(".sock") else {
            continue;
        };
        if stem == "latest" {
            continue;
        }
        let (tool, pid) = match stem.rsplit_once('-') {
            Some((t, p)) if !t.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
                (t.to_owned(), p.parse::<u32>().ok())
            }
            _ => (stem.to_owned(), None),
        };
        #[cfg(unix)]
        {
            if let Some(p) = pid {
                // Zero-connect kernel PID liveness check avoids waking server worker threads.
                let alive = unsafe { libc::kill(p as libc::pid_t, 0) } == 0
                    || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
                if !alive {
                    continue;
                }
            } else if UnixStream::connect(&path).is_err() {
                continue;
            }
        }
        out.push(ServiceEndpoint {
            tool,
            pid,
            socket_path: path,
        });
    }
    out.sort_by(|a, b| a.tool.cmp(&b.tool).then(a.pid.cmp(&b.pid)));
    out
}
