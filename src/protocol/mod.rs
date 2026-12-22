//! Core `tieline/1` wire protocol: frames, manifests, capability grants, and delta slicing.

mod batch;
mod capabilities;
mod delta;
mod frames;
mod grants;
mod manifest;
mod projection;
pub(crate) mod size;

pub use batch::read_batch;
pub use capabilities::Capabilities;
pub use delta::{
    DeltaSlice, ForwardPage, slice_delta_forward, slice_delta_lines, slice_json_items,
};
pub use frames::{ErrorCode, ErrorInfo, Event, Request, Response, StreamFrame, WaitCondition};
pub(crate) use grants::constant_time_eq;
pub use grants::{CapabilityScope, Grant, GrantTable, unix_now_secs};
pub use manifest::{Manifest, OpEffect, OpSpec};
pub use projection::project_fields;
