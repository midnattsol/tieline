//! # tieline (`tieline/1`)
//!
//! A fast, zero-bloat, capability-scoped local NDJSON IPC protocol for tools and AI agent harnesses.
//!
//! - **Compact manifests** with optional `params_schema`
//!   and `workspace` metadata.
//! - **Delta cursors & byte budgets** (`cursor` + `max_bytes`) so agents never re-read stale output.
//! - **Cooperative cancellation & push streaming** (`CancelToken`, `EventSender`, `Session`).
//! - **Per-resource capability grants** (`ReadOnly` / `ReadWrite`, TTL, constant-time tokens, PID binding).
//! - **Local transport** (private new directories and `0600` sockets on Unix,
//!   local named pipes with client PIDs on Windows).
//! - **Multi-service [`Hub`]** router + optional **`mcp-bridge`** feature (`tieline_read` / `tieline_write`).
//! - **Topic-filtered pub-sub [`EventBus`]** (`subscribe` / `unsubscribe` + push [`Event`] fan-out).

#[cfg(feature = "agents")]
pub mod agents;
pub mod hub;
mod idempotency;
#[cfg(feature = "mcp-bridge")]
pub mod mcp_bridge;
pub mod protocol;
pub mod pubsub;
pub mod transport;
mod wait;

pub use hub::{Hub, HubService};
pub use idempotency::IdempotencyCache;
pub use protocol::{
    Capabilities, CapabilityScope, DeltaSlice, ErrorCode, ErrorInfo, Event, ForwardPage, Grant,
    GrantTable, Manifest, OpEffect, OpSpec, Request, Response, StreamFrame, WaitCondition,
    project_fields, read_batch, slice_delta_forward, slice_delta_lines, slice_json_items,
    unix_now_secs,
};
pub use pubsub::{
    ChangePublisher, DEFAULT_MAX_SUBSCRIBERS, DEFAULT_PUBLISH_TIMEOUT, EventBus,
    ReplaySubscription, Subscription, topic_matches,
};
#[cfg(unix)]
pub use transport::verify_peer_credentials;
pub use transport::{
    CancelToken, Client, DEFAULT_MAX_CONCURRENT_CLIENTS, DEFAULT_MAX_LINE_BYTES, EventSender,
    PeerCred, Server, ServerConfig, ServiceEndpoint, Session, TransportError, discover_services,
    discover_services_in, prune_stale_sockets, prune_stale_sockets_in, read_bounded_line,
    resolve_socket_path, tieline_pipe_path, tieline_runtime_dir, write_bounded_frame, write_frame,
};
pub use wait::WaitContext;

// Opaque generation for replay epochs and access decisions. Never a credential.
#[cfg(any(unix, windows, feature = "agents"))]
fn new_generation() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!(
        "{}-{}-{}",
        std::process::id(),
        time.as_nanos(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}
