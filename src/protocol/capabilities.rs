//! Optional transport and operation support advertised through describe.
use super::Manifest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

/// Optional manifest metadata. Missing flags confer no guarantees.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Capabilities {
    /// Supports subscribe and unsubscribe.
    pub subscriptions: bool,
    /// Supports cursor and epoch on subscribe.
    pub replay: bool,
    /// Recognizes cancel frames. Individual handlers must cooperate.
    pub cancellation: bool,
    /// Maximum NDJSON frame size excluding the newline.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_frame_bytes: Option<usize>,
    /// Operations accepting the optional retry key.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub idempotency: Vec<String>,
    /// Operations accepting params.fields.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub projection: Vec<String>,
}

impl Manifest {
    /// Decode both direct and wrapped describe results.
    pub fn from_description(mut data: Value) -> serde_json::Result<Self> {
        if let Some(inner) = data.get_mut("manifest") {
            return serde_json::from_value(inner.take());
        }
        serde_json::from_value(data)
    }

    /// Set metadata.capabilities without discarding other tool metadata.
    pub fn set_capabilities(&mut self, capabilities: &Capabilities) -> Result<(), &'static str> {
        if self.metadata.is_null() {
            self.metadata = serde_json::json!({});
        }
        let map = self
            .metadata
            .as_object_mut()
            .ok_or("expected object metadata")?;
        map.insert(
            "capabilities".into(),
            serde_json::to_value(capabilities).map_err(|_| "invalid capabilities")?,
        );
        Ok(())
    }

    /// Distinguish legacy services without capability information from malformed declarations.
    pub fn capabilities(&self) -> serde_json::Result<Option<Capabilities>> {
        self.metadata
            .get("capabilities")
            .cloned()
            .map(serde_json::from_value)
            .transpose()
    }

    /// Validate the core catalog and any advertised capabilities.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.protocol != "tieline/1" {
            return Err("unsupported protocol");
        }
        if self.tool.trim().is_empty() || self.version.trim().is_empty() {
            return Err("missing tool or version");
        }
        let mut names = HashSet::new();
        for spec in &self.ops {
            if spec.op.trim().is_empty() || !names.insert(spec.op.as_str()) {
                return Err("empty or duplicate operation");
            }
        }
        if let Some(c) = self
            .capabilities()
            .map_err(|_| "invalid capability metadata")?
        {
            if c.replay && !c.subscriptions {
                return Err("replay requires subscriptions");
            }
            if c.max_frame_bytes == Some(0) {
                return Err("invalid frame limit");
            }
            if c.idempotency
                .iter()
                .chain(&c.projection)
                .any(|s| !names.contains(s.as_str()))
            {
                return Err("capability refers to unknown operation");
            }
        }
        Ok(())
    }
}
