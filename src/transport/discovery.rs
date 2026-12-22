//! Service discovery, runtime socket paths, and kernel peer credential verification.

use std::path::{Path, PathBuf};

#[cfg(unix)]
use std::io;
#[cfg(unix)]
use std::os::unix::net::UnixStream;

#[cfg(unix)]
use super::{PeerCred, TransportError};

#[cfg(not(windows))]
fn socket_identity(path: &Path) -> Option<(&str, Option<u32>)> {
    let stem = path.file_name()?.to_str()?.strip_suffix(".sock")?;
    if stem == "latest" || stem.is_empty() {
        return None;
    }
    if let Some((tool, pid)) = stem.rsplit_once('-')
        && !tool.is_empty()
        && !pid.is_empty()
        && pid.bytes().all(|c| c.is_ascii_digit())
    {
        return Some((
            tool,
            Some(
                pid.parse::<u32>()
                    .ok()
                    .filter(|n| (1..=i32::MAX as u32).contains(n))?,
            ),
        ));
    }
    Some((stem, None))
}

/// Discovered live `tieline` service endpoint in the standard runtime directory.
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
        #[cfg(target_os = "macos")]
        let pid = {
            let mut peer_pid: libc::pid_t = 0;
            let mut len = std::mem::size_of::<libc::pid_t>() as libc::socklen_t;
            let pid_rc = unsafe {
                libc::getsockopt(
                    stream.as_raw_fd(),
                    libc::SOL_LOCAL,
                    libc::LOCAL_PEERPID,
                    (&raw mut peer_pid).cast::<libc::c_void>(),
                    &raw mut len,
                )
            };
            (pid_rc == 0 && peer_pid > 0).then_some(peer_pid as u32)
        };
        #[cfg(not(target_os = "macos"))]
        let pid = None;
        PeerCred { uid: euid, pid }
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

/// Standard shared runtime directory for `tieline` service discovery (`$XDG_RUNTIME_DIR/tieline`).
#[cfg(not(windows))]
pub fn tieline_runtime_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_RUNTIME_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(xdg).join("tieline");
    }
    #[cfg(unix)]
    let uid = unsafe { libc::geteuid() };
    #[cfg(not(unix))]
    let uid = 0u32;
    std::env::temp_dir().join(format!("tieline-{uid}"))
}

/// Local Windows named pipe namespace.
#[cfg(windows)]
pub fn tieline_runtime_dir() -> PathBuf {
    PathBuf::from(r"\\.\pipe\")
}

/// Returns the canonical Windows Named Pipe path for a `tieline` tool instance.
pub fn tieline_pipe_path(tool: &str, pid: u32) -> PathBuf {
    PathBuf::from(format!(r"\\.\pipe\tieline-{tool}-{pid}"))
}

/// Resolves a socket path from an environment variable or fallback path.
pub fn resolve_socket_path(env_var: &str, fallback: Option<PathBuf>) -> Option<PathBuf> {
    if let Some(p) = std::env::var_os(env_var).filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(p));
    }
    fallback
}

/// Discovers live `tieline` services registered in the standard runtime directory.
pub fn discover_services() -> Vec<ServiceEndpoint> {
    discover_services_in(&tieline_runtime_dir())
}

/// Discovers live `tieline` services registered inside `dir` (filtering out stale dead sockets).
#[cfg(windows)]
pub fn discover_services_in(dir: &Path) -> Vec<ServiceEndpoint> {
    if dir == tieline_runtime_dir() {
        super::windows::discover()
    } else {
        Vec::new()
    }
}

/// Discovers service sockets registered inside `dir`.
#[cfg(not(windows))]
pub fn discover_services_in(dir: &Path) -> Vec<ServiceEndpoint> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        let Some((tool, pid)) = socket_identity(&path) else {
            continue;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::{FileTypeExt, MetadataExt};
            if !path
                .symlink_metadata()
                .is_ok_and(|m| m.file_type().is_socket() && m.uid() == unsafe { libc::geteuid() })
            {
                continue;
            }
            if let Some(p) = pid {
                // Zero-connect kernel PID liveness check avoids waking server worker threads.
                let alive = unsafe { libc::kill(p as libc::pid_t, 0) } == 0
                    || io::Error::last_os_error().raw_os_error() == Some(libc::EPERM);
                if !alive {
                    continue;
                }
            } else if super::unix::connect(&path, std::time::Duration::from_millis(25)).is_err() {
                continue;
            }
        }
        out.push(ServiceEndpoint {
            tool: tool.to_owned(),
            pid,
            socket_path: path,
        });
    }
    out.sort_by(|a, b| a.tool.cmp(&b.tool).then(a.pid.cmp(&b.pid)));
    out
}

/// Removes stale `<tool>-<pid>.sock` files from the standard runtime directory when their
/// owning PID no longer exists (`ESRCH`). Returns the number of removed sockets.
pub fn prune_stale_sockets() -> usize {
    prune_stale_sockets_in(&tieline_runtime_dir())
}

/// Removes stale `<tool>-<pid>.sock` files inside `dir` when the kernel confirms the PID no
/// longer exists (`ESRCH`), the entry is a Unix socket, and it belongs to the current user.
///
/// Returns the number of removed socket files.
pub fn prune_stale_sockets_in(dir: &Path) -> usize {
    #[cfg(not(unix))]
    {
        let _ = dir;
        0
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{FileTypeExt, MetadataExt};

        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        let euid = unsafe { libc::geteuid() };
        let mut pruned = 0usize;
        for entry in entries.flatten() {
            let path = entry.path();
            let Some((_, Some(pid))) = socket_identity(&path) else {
                continue;
            };
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if !meta.file_type().is_socket() || meta.uid() != euid {
                continue;
            }
            let dead = unsafe { libc::kill(pid as libc::pid_t, 0) } != 0
                && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
            if dead
                && super::server::recover_endpoint(&path, (meta.dev(), meta.ino())).unwrap_or(false)
            {
                pruned += 1;
            }
        }
        pruned
    }
}
