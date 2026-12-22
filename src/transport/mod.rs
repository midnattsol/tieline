//! Secure local IPC transport for `tieline` servers and clients.
//!
//! Creates private Unix socket directories and `0600` sockets, verifies local Unix credentials,
//! and supports local named pipes on Windows. Both transports use bounded NDJSON framing,
//! bounded worker concurrency, persistent client sessions, and multi-tool service discovery.

mod client;
mod discovery;
mod framing;
mod server;
#[cfg(all(unix, feature = "persistence"))]
pub(crate) use server::recover_endpoint;
#[cfg(unix)]
mod unix;
#[cfg(windows)]
mod windows;

use std::fmt;
use std::io;

pub use client::{Client, Session};
#[cfg(unix)]
pub use discovery::verify_peer_credentials;
pub use discovery::{
    ServiceEndpoint, discover_services, discover_services_in, prune_stale_sockets,
    prune_stale_sockets_in, resolve_socket_path, tieline_pipe_path, tieline_runtime_dir,
};
pub use framing::{read_bounded_line, write_bounded_frame, write_frame};
pub use server::{CancelToken, EventSender, Server, ServerConfig};

pub(crate) const DEFAULT_CLIENT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Default maximum NDJSON line size (256 KiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 256 * 1024;
/// Default maximum concurrent client connections.
pub const DEFAULT_MAX_CONCURRENT_CLIENTS: usize = 16;

/// Local peer metadata. Windows supplies a process ID only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerCred {
    /// Effective Unix user ID. On Windows this is a placeholder zero.
    pub uid: u32,
    /// Process ID of the peer when provided by the OS kernel (e.g. Linux `SO_PEERCRED`).
    pub pid: Option<u32>,
}

/// Errors produced by `tieline` local transport operations.
#[derive(Debug)]
pub enum TransportError {
    /// Underlying OS I/O error.
    Io(io::Error),
    /// JSON serialization or deserialization error.
    Serde(serde_json::Error),
    /// An outgoing or incoming line exceeded the configured byte limit.
    FrameTooLarge(usize),
    /// Peer UID did not match the server's effective UID.
    PeerUnauthorized {
        /// Effective UID reported by the kernel for the peer.
        peer_uid: u32,
        /// Effective UID of the current server process.
        expected_uid: u32,
    },
    /// Local IPC transport is unavailable on the current target OS.
    UnsupportedPlatform,
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io error: {e}"),
            Self::Serde(e) => write!(f, "json error: {e}"),
            Self::FrameTooLarge(limit) => write!(f, "frame exceeds {limit} byte limit"),
            Self::PeerUnauthorized {
                peer_uid,
                expected_uid,
            } => write!(
                f,
                "peer uid {peer_uid} does not match expected uid {expected_uid}"
            ),
            Self::UnsupportedPlatform => write!(f, "local ipc is unsupported on this platform"),
        }
    }
}

impl std::error::Error for TransportError {}

impl From<io::Error> for TransportError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<serde_json::Error> for TransportError {
    fn from(e: serde_json::Error) -> Self {
        Self::Serde(e)
    }
}
