use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Side-effect classification for a `tieline/1` operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpEffect {
    /// Pure read / query / wait with no persistent state mutation.
    #[default]
    ReadOnly,
    /// Creates a non-mutating proposal for explicit user approval (safe in Plan mode).
    Propose,
    /// Mutates state (edits, triggers, status transitions).
    Write,
    /// Irreversible or high-impact mutation (deletes, force actions).
    Destructive,
}

/// Compact 1-line operation descriptor (avoids multi-KB JSON Schema bloat in LLM context).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OpSpec {
    /// Operation verb name (e.g. `"read"`, `"send"`).
    pub op: String,
    /// Short CLI-like usage signature shown in compact manifests.
    pub usage: String,
    /// Brief one-line description of the operation.
    pub summary: String,
    /// Whether the operation mutates state or sends input.
    pub requires_write: bool,
    /// Side-effect classification for policy routing and MCP tool split.
    #[serde(default)]
    pub effect: OpEffect,
    /// Whether retrying this operation after an ambiguous failure is safe.
    #[serde(default)]
    pub idempotent: bool,
    /// Optional JSON Schema for MCP/ACP bridges (omitted by [`Manifest::to_compact_text`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params_schema: Option<Value>,
}

impl OpSpec {
    /// Returns the effective side-effect classification, honoring `requires_write` for `0.1.x` manifests.
    pub const fn effective_effect(&self) -> OpEffect {
        if self.requires_write && matches!(self.effect, OpEffect::ReadOnly) {
            OpEffect::Write
        } else {
            self.effect
        }
    }

    /// Returns `true` if the operation requires write/propose/destructive privileges.
    pub const fn is_write(&self) -> bool {
        self.requires_write || !matches!(self.effect, OpEffect::ReadOnly)
    }

    /// Returns `true` if retrying after a post-send failure is safe (`ReadOnly` or `idempotent`).
    pub const fn is_retryable(&self) -> bool {
        matches!(self.effective_effect(), OpEffect::ReadOnly) || self.idempotent
    }

    /// Sets [`Self::effect`] and synchronizes [`Self::requires_write`].
    pub fn with_effect(mut self, effect: OpEffect) -> Self {
        self.effect = effect;
        self.requires_write = !matches!(effect, OpEffect::ReadOnly);
        self
    }

    /// Marks whether this operation is safe to retry on transient post-send failures.
    pub fn with_idempotent(mut self, idempotent: bool) -> Self {
        self.idempotent = idempotent;
        self
    }
}

/// Self-describing tool manifest returned by the built-in `"describe"` op.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Manifest {
    /// Protocol identifier (currently `"tieline/1"`).
    pub protocol: String,
    /// Tool name (e.g. `"edda"`, `"cynamon"`).
    pub tool: String,
    /// Tool semantic version string.
    pub version: String,
    /// Optional active workspace or project root path for multi-window disambiguation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    /// Optional arbitrary tool-specific metadata.
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub metadata: Value,
    /// Operations exposed by this service.
    pub ops: Vec<OpSpec>,
}

impl Manifest {
    /// Creates a new `tieline/1` manifest for `tool` and `version`.
    pub fn new(tool: impl Into<String>, version: impl Into<String>, ops: Vec<OpSpec>) -> Self {
        Self {
            protocol: "tieline/1".to_owned(),
            tool: tool.into(),
            version: version.into(),
            workspace: None,
            metadata: Value::Null,
            ops,
        }
    }

    /// Attaches a workspace path to help harnesses match the right tool instance.
    pub fn with_workspace(mut self, workspace: impl Into<String>) -> Self {
        self.workspace = Some(workspace.into());
        self
    }

    /// Attaches arbitrary JSON metadata to the manifest.
    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Formats the manifest as a header and one line per operation, omitting schemas.
    pub fn to_compact_text(&self) -> String {
        let mut out = match &self.workspace {
            Some(ws) => format!(
                "{} {} ({}) [{}]\n",
                self.tool, self.version, self.protocol, ws
            ),
            None => format!("{} {} ({})\n", self.tool, self.version, self.protocol),
        };
        for spec in &self.ops {
            let mode = if !spec.is_write() {
                "ro"
            } else if spec.effective_effect() == OpEffect::Propose {
                "propose"
            } else {
                "rw"
            };
            out.push_str(&format!("- [{}] {}: {}\n", mode, spec.usage, spec.summary));
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn op_spec_effect_helpers_preserve_backwards_compat() {
        let legacy_rw: OpSpec = serde_json::from_value(serde_json::json!({
            "op": "send",
            "usage": "send",
            "summary": "Legacy write",
            "requires_write": true
        }))
        .expect("deserialize legacy op");
        assert_eq!(legacy_rw.effective_effect(), OpEffect::Write);
        assert!(legacy_rw.is_write());
        assert!(!legacy_rw.is_retryable());

        let propose = OpSpec {
            op: "proposal.create".to_owned(),
            usage: "proposal.create".to_owned(),
            summary: "Create proposal".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: false,
            params_schema: None,
        }
        .with_effect(OpEffect::Propose);
        assert!(propose.requires_write);
        assert_eq!(propose.effective_effect(), OpEffect::Propose);
        assert!(propose.is_write());
        assert!(!propose.is_retryable());

        let idempotent_rw = OpSpec {
            op: "set".to_owned(),
            usage: "set".to_owned(),
            summary: "Idempotent write".to_owned(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: false,
            params_schema: None,
        }
        .with_effect(OpEffect::Write)
        .with_idempotent(true);
        assert!(idempotent_rw.is_retryable());

        let m = Manifest::new("cynamon", "0.1.0", vec![legacy_rw, propose]);
        let txt = m.to_compact_text();
        assert!(txt.contains("- [rw] send: Legacy write"));
        assert!(txt.contains("- [propose] proposal.create: Create proposal"));
    }
}
