//! Core `tieline/1` wire protocol: frames, manifests, capability grants, and delta slicing.

mod delta;
mod frames;
mod grants;

pub use delta::{DeltaSlice, slice_delta_lines};
pub use frames::{
    ErrorCode, ErrorInfo, Event, Manifest, OpEffect, OpSpec, Request, Response, StreamFrame,
    WaitCondition,
};
pub use grants::{CapabilityScope, Grant, GrantTable, unix_now_secs};
