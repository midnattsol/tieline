//! Shared fixtures for the transport and MCP suites.
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use tieline::{OpEffect, OpSpec};

static DIR_SEQ: AtomicUsize = AtomicUsize::new(1);

pub struct TestDir {
    path: PathBuf,
}

impl TestDir {
    pub fn new(prefix: &str) -> Self {
        let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!("{prefix}-{}-{seq}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test dir");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

pub fn make_op(op: &str, effect: OpEffect, idempotent: bool) -> OpSpec {
    OpSpec {
        op: op.to_owned(),
        usage: op.to_owned(),
        summary: format!("{op} op"),
        requires_write: !matches!(effect, OpEffect::ReadOnly),
        effect,
        idempotent,
        params_schema: None,
    }
}
