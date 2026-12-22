//! Per-resource capability grants (`ReadOnly` / `ReadWrite`) with TTL, constant-time bearer
//! tokens, and optional kernel peer PID binding.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

/// Per-resource capability permission level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityScope {
    /// No access granted.
    #[default]
    None,
    /// Read-only access (e.g. `read`, `wait`, `status`).
    ReadOnly,
    /// Full read and write access (e.g. `send`, `spawn`).
    ReadWrite,
}

impl CapabilityScope {
    /// Returns `true` if this scope permits read operations.
    pub fn allows_read(self) -> bool {
        matches!(self, Self::ReadOnly | Self::ReadWrite)
    }

    /// Returns `true` if this scope permits write operations.
    pub fn allows_write(self) -> bool {
        matches!(self, Self::ReadWrite)
    }
}

/// Active capability grant for a resource with optional expiration, bearer token, and PID binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Grant {
    /// Granted capability scope.
    pub scope: CapabilityScope,
    /// Optional Unix-epoch expiration timestamp (seconds).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_unix: Option<u64>,
    /// Optional ephemeral bearer token required on matching requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// Optional kernel-verified peer PID allowed to use this grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allowed_pid: Option<u32>,
}

impl Grant {
    /// Creates a non-expiring grant with `scope`.
    pub fn permanent(scope: CapabilityScope) -> Self {
        Self {
            scope,
            expires_at_unix: None,
            token: None,
            allowed_pid: None,
        }
    }

    /// Creates a grant that expires after `ttl_secs` seconds.
    pub fn with_ttl_secs(scope: CapabilityScope, ttl_secs: u64) -> Self {
        Self {
            scope,
            expires_at_unix: Some(unix_now_secs().saturating_add(ttl_secs)),
            token: None,
            allowed_pid: None,
        }
    }

    /// Binds this grant to an ephemeral session token (validated in constant time).
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Binds this grant strictly to a kernel-verified peer PID (`SO_PEERCRED`).
    pub fn with_pid(mut self, pid: u32) -> Self {
        self.allowed_pid = Some(pid);
        self
    }

    /// Returns `true` if the grant is non-empty and has not expired at `now_unix`.
    pub fn is_active_at(&self, now_unix: u64) -> bool {
        self.scope != CapabilityScope::None && self.expires_at_unix.is_none_or(|exp| now_unix < exp)
    }

    /// Validates `provided` against this grant's optional token in constant time.
    pub fn matches_token(&self, provided: Option<&str>) -> bool {
        match (&self.token, provided) {
            (None, _) => true,
            (Some(expected), Some(actual)) => {
                constant_time_eq(expected.as_bytes(), actual.as_bytes())
            }
            (Some(_), None) => false,
        }
    }

    /// Validates `peer_pid` against this grant's optional PID binding.
    pub fn matches_pid(&self, peer_pid: Option<u32>) -> bool {
        match (self.allowed_pid, peer_pid) {
            (None, _) => true,
            (Some(expected), Some(actual)) => expected == actual,
            (Some(_), None) => false,
        }
    }
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Manages per-resource capability grants with automatic expiration and token/PID validation.
#[derive(Debug, Default, Clone)]
pub struct GrantTable {
    grants: HashMap<String, Grant>,
    named_grants: HashMap<String, (String, Grant)>,
}

impl GrantTable {
    /// Sets or replaces the grant for `resource` (removes it if `scope == None`).
    pub fn set(&mut self, resource: impl Into<String>, grant: Grant) {
        let key = resource.into();
        if grant.scope == CapabilityScope::None {
            self.grants.remove(&key);
        } else {
            self.grants.insert(key, grant);
        }
    }

    /// Inserts or replaces an isolated named grant (e.g. per-session) scoped to `resource`.
    ///
    /// Removes the grant if `grant.scope == CapabilityScope::None`.
    pub fn insert_grant(
        &mut self,
        grant_id: impl Into<String>,
        resource: impl Into<String>,
        grant: Grant,
    ) {
        let id = grant_id.into();
        if grant.scope == CapabilityScope::None {
            self.named_grants.remove(&id);
        } else {
            self.named_grants.insert(id, (resource.into(), grant));
        }
    }

    /// Revokes the direct single-resource grant on `resource` (leaving any named grants inserted
    /// via [`Self::insert_grant`] untouched). Returns `true` if one existed.
    pub fn revoke(&mut self, resource: &str) -> bool {
        self.grants.remove(resource).is_some()
    }

    /// Revokes a single named grant by `grant_id` without affecting other grants on the same
    /// resource. Returns `true` if the grant existed.
    pub fn revoke_grant(&mut self, grant_id: &str) -> bool {
        self.named_grants.remove(grant_id).is_some()
    }

    /// Returns the total number of grants currently registered (single-resource + named).
    pub fn len(&self) -> usize {
        self.grants.len() + self.named_grants.len()
    }

    /// Returns `true` if no grants are currently registered.
    pub fn is_empty(&self) -> bool {
        self.grants.is_empty() && self.named_grants.is_empty()
    }

    /// Returns the active scope for `resource` right now (without token/PID).
    pub fn scope_for(&self, resource: &str) -> CapabilityScope {
        self.scope_for_at_with_token(resource, unix_now_secs(), None)
    }

    /// Returns the active scope for `resource` at timestamp `now_unix`.
    pub fn scope_for_at(&self, resource: &str, now_unix: u64) -> CapabilityScope {
        self.scope_for_at_with_token(resource, now_unix, None)
    }

    /// Returns the active scope for `resource` validating `token`.
    pub fn scope_for_with_token(&self, resource: &str, token: Option<&str>) -> CapabilityScope {
        self.scope_for_at_with_token(resource, unix_now_secs(), token)
    }

    /// Returns the active scope for `resource` at `now_unix` validating `token`.
    pub fn scope_for_at_with_token(
        &self,
        resource: &str,
        now_unix: u64,
        token: Option<&str>,
    ) -> CapabilityScope {
        self.scope_for_full(resource, now_unix, token, None)
    }

    /// Evaluates grants for `resource` checking TTL, constant-time bearer token, and optional peer PID,
    /// returning the highest matching [`CapabilityScope`].
    pub fn scope_for_full(
        &self,
        resource: &str,
        now_unix: u64,
        token: Option<&str>,
        peer_pid: Option<u32>,
    ) -> CapabilityScope {
        let direct = self
            .grants
            .get(resource)
            .filter(|g| {
                g.is_active_at(now_unix) && g.matches_token(token) && g.matches_pid(peer_pid)
            })
            .map_or(CapabilityScope::None, |g| g.scope);
        self.named_grants
            .values()
            .filter(|(res, g)| {
                res == resource
                    && g.is_active_at(now_unix)
                    && g.matches_token(token)
                    && g.matches_pid(peer_pid)
            })
            .fold(direct, |best, (_, g)| best.max(g.scope))
    }

    /// Evaluates every active grant matching `token` and optional `peer_pid` across all resources,
    /// returning the highest permitted [`CapabilityScope`].
    pub fn max_scope_for_caller(
        &self,
        now_unix: u64,
        token: Option<&str>,
        peer_pid: Option<u32>,
    ) -> CapabilityScope {
        self.grants
            .values()
            .chain(self.named_grants.values().map(|(_, g)| g))
            .filter(|g| {
                g.is_active_at(now_unix) && g.matches_token(token) && g.matches_pid(peer_pid)
            })
            .fold(CapabilityScope::None, |best, g| best.max(g.scope))
    }

    /// Returns `true` if `resource` currently allows reads.
    pub fn allows_read(&self, resource: &str) -> bool {
        self.scope_for(resource).allows_read()
    }

    /// Returns `true` if `resource` currently allows writes.
    pub fn allows_write(&self, resource: &str) -> bool {
        self.scope_for(resource).allows_write()
    }

    /// Returns `true` if `resource` currently allows reads with `token`.
    pub fn allows_read_with_token(&self, resource: &str, token: Option<&str>) -> bool {
        self.scope_for_with_token(resource, token).allows_read()
    }

    /// Returns `true` if `resource` currently allows writes with `token`.
    pub fn allows_write_with_token(&self, resource: &str, token: Option<&str>) -> bool {
        self.scope_for_with_token(resource, token).allows_write()
    }

    /// Removes all expired grants from the table.
    pub fn prune_expired(&mut self) {
        let now = unix_now_secs();
        self.grants.retain(|_, g| g.is_active_at(now));
        self.named_grants.retain(|_, (_, g)| g.is_active_at(now));
    }
}

/// Returns the current Unix epoch timestamp in seconds.
pub fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
