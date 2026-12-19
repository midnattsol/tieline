//! Authenticated participants and host authorization callbacks.
use super::PeerCred;

/// Session and agent names are single topic components.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Identity {
    /// Logical conversation, independent of the transport connection.
    pub session_id: String,
    /// Authenticated participant within this conversation.
    pub agent: String,
}

pub(super) fn valid(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

impl Identity {
    /// Checks both names for safe use as individual topic components.
    pub fn is_valid(&self) -> bool {
        valid(&self.session_id) && valid(&self.agent)
    }

    /// Shared task and lease notifications for this session.
    pub fn changes(&self) -> String {
        format!("coordination.{}.*", self.session_id)
    }

    /// Private inbox for this identity.
    pub fn inbox(&self) -> String {
        format!("agent.{}.{}.*", self.session_id, self.agent)
    }
}

/// Host authentication for embedded coordinators. Single-use tickets can be
/// consumed by resolve while revalidate checks a separate live session table.
/// Streaming subscriptions require repeatable credentials on every delivery.
pub trait Authorizer: Send + Sync + 'static {
    /// Resolve a credential using the transport peer supplied by the server.
    fn resolve(&self, token: Option<&str>, peer: PeerCred) -> Option<Identity>;
    /// Check the same authenticated session after a blocking operation.
    fn revalidate(&self, token: Option<&str>, peer: PeerCred, who: &Identity) -> bool;
}

impl<F> Authorizer for F
where
    F: Fn(Option<&str>, PeerCred) -> Option<Identity> + Send + Sync + 'static,
{
    fn resolve(&self, token: Option<&str>, peer: PeerCred) -> Option<Identity> {
        self(token, peer)
    }
    fn revalidate(&self, token: Option<&str>, peer: PeerCred, who: &Identity) -> bool {
        self(token, peer).as_ref() == Some(who)
    }
}
