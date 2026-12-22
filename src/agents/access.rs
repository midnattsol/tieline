//! Directional, expiring permissions. The resolver supplies both principals.
//! A policy is an owner-issued ceiling for future matching requests.
use super::*;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Spec {
    id: String,
    resource: String,
    action: String,
    ttl_ms: u64,
    #[serde(default)]
    reason: String,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Access {
    #[serde(default = "crate::new_generation")]
    revision: String,
    spec: Spec,
    owner: String,
    subject: String,
    status: String,
    expires_ms: u64,
    policy_id: Option<String>,
    origin: String,
}

impl Access {
    pub(super) fn resource(&self) -> &str {
        &self.spec.resource
    }
    fn status(&self, now: u64) -> &str {
        if self.expires_ms <= now && matches!(self.status.as_str(), "active" | "pending" | "policy")
        {
            "expired"
        } else {
            &self.status
        }
    }

    fn view(&self, now: u64) -> Value {
        let mut v = json!(self);
        v["status"] = json!(self.status(now));
        v
    }

    fn matches(&self, owner: &str, subject: &str, resource: &str, action: &str) -> bool {
        self.owner == owner
            && self.subject == subject
            && self.spec.resource == resource
            && self.spec.action == action
    }

    fn event(&self, who: &Identity, out: &mut Vec<Event>) {
        let to = if who.agent == self.owner {
            &self.subject
        } else {
            &self.owner
        };
        notify(
            out,
            who,
            to,
            "grant",
            json!({"id":self.spec.id,"revision":self.revision,"from":who.agent,"status":self.status}),
        );
    }
}

impl Conversation {
    pub(super) fn permits(&self, owner: &str, subject: &str, resource: &str, action: &str) -> bool {
        let now = registry::now();
        self.access
            .values()
            .any(|g| g.matches(owner, subject, resource, action) && g.status(now) == "active")
    }

    pub(super) fn access_ids<'a>(&'a self, who: &'a Identity) -> impl Iterator<Item = &'a str> {
        self.access
            .values()
            .filter(move |g| g.owner == who.agent || g.subject == who.agent)
            .map(|g| g.spec.id.as_str())
    }

    pub(super) fn prune_access(&mut self, who: &Identity, before: u64) -> usize {
        let old = self.access.len();
        self.access
            .retain(|_, g| g.owner != who.agent && g.subject != who.agent || g.expires_ms > before);
        old - self.access.len()
    }

    pub(super) fn access(
        &mut self,
        who: &Identity,
        req: Request,
        out: &mut Vec<Event>,
        limit: usize,
    ) -> ResultData {
        let p = req.params;
        let now = registry::now();
        match req.op.as_str() {
            "grant.list" => return Ok(page(&p, self.access_ids(who), self.frame_budget)),
            "grant.check" => {
                // A resource host supplies its authenticated caller, never a caller's assertion.
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Check {
                    subject: String,
                    resource: String,
                    action: String,
                }
                let Check {
                    subject,
                    resource,
                    action,
                } = parse(p)?;
                return Ok(json!({"allowed":self.permits(&who.agent,&subject,&resource,&action)}));
            }
            "grant.request" | "grant.create" | "grant.policy" => {
                return self.open_access(who, req.op, p, out, limit);
            }
            _ => {}
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Decision {
            id: String,
            revision: Option<String>,
        }
        let Decision { id, revision } = parse(p)?;
        let grant = self
            .access
            .get(&id)
            .filter(|g| g.owner == who.agent || g.subject == who.agent)
            .ok_or_else(missing)?;
        if req.op == "grant.get" {
            return Ok(grant.view(now));
        }
        if grant.owner != who.agent {
            return Err(denied());
        }
        // The logical ID can be reused after pruning. Bind every decision to
        // the incarnation reviewed by the owner, even on an idempotent retry.
        if revision.as_deref() != Some(grant.revision.as_str()) {
            return Err(invalid("missing or stale grant revision"));
        }
        let next = match req.op.as_str() {
            "grant.approve" => "active",
            "grant.deny" => "denied",
            "grant.revoke" => "revoked",
            _ => return Err(missing()),
        };
        let status = grant.status(now);
        if status == next {
            return Ok(grant.view(now));
        }
        if !matches!(
            (status, next),
            ("pending", "active" | "denied") | ("active" | "policy", "revoked")
        ) {
            return Err(invalid("invalid grant transition"));
        }
        if status == "policy" {
            let children: Vec<_> = self
                .access
                .iter()
                .filter(|(_, g)| g.policy_id.as_ref() == Some(&id) && g.status(now) == "active")
                .map(|(key, _)| key.clone())
                .collect();
            for key in children {
                self.access.get_mut(&key).unwrap().status = "revoked".into();
            }
        }
        let grant = self.access.get_mut(&id).unwrap();
        grant.status = next.into();
        grant.event(who, out);
        Ok(grant.view(now))
    }

    fn validate_grant(&self, spec: &Spec, owner: &str) -> Result<(), Response> {
        if !valid(&spec.id)
            || !valid(&spec.action)
            || spec.reason.len() > 512
            || !(1..=3_600_000).contains(&spec.ttl_ms)
        {
            return Err(invalid("invalid grant parameters"));
        }
        if spec.resource.starts_with("tieline://") {
            if spec.action != "read"
                || !self
                    .resources
                    .get(&spec.resource)
                    .is_some_and(|r| r.sealed && r.owner == owner)
            {
                return Err(missing());
            }
        } else if !valid(&spec.resource) {
            return Err(invalid("expected a local resource ID or sealed reference"));
        }
        Ok(())
    }

    fn open_access(
        &mut self,
        who: &Identity,
        op: String,
        mut p: Value,
        out: &mut Vec<Event>,
        limit: usize,
    ) -> ResultData {
        let request = op == "grant.request";
        let peer = p
            .as_object_mut()
            .and_then(|v| v.remove(if request { "owner" } else { "subject" }))
            .and_then(|v| v.as_str().map(str::to_owned))
            .filter(|s| valid(s) && *s != who.agent)
            .ok_or_else(|| invalid("expected another participant"))?;
        let (owner, subject) = if request {
            (peer, who.agent.clone())
        } else {
            (who.agent.clone(), peer)
        };
        let spec: Spec = parse(p)?;
        self.validate_grant(&spec, &owner)?;
        let now = registry::now();
        if let Some(old) = self.access.get(&spec.id) {
            if old.origin == op && old.owner == owner && old.subject == subject && old.spec == spec
            {
                return Ok(old.view(now));
            }
            return Err(invalid("grant id conflict"));
        }
        if self.access.len() >= limit {
            return Err(full());
        }
        let mut expires_ms = now + spec.ttl_ms;
        let mut policy_id = None;
        let status = if request {
            if let Some(rule) = self.access.values().find(|r| {
                r.status(now) == "policy"
                    && r.matches(&owner, &subject, &spec.resource, &spec.action)
                    && spec.ttl_ms <= r.spec.ttl_ms
            }) {
                expires_ms = expires_ms.min(rule.expires_ms);
                policy_id = Some(rule.spec.id.clone());
                "active"
            } else {
                "pending"
            }
        } else if op == "grant.policy" {
            "policy"
        } else {
            "active"
        };
        let grant = Access {
            revision: crate::new_generation(),
            spec,
            owner,
            subject,
            status: status.into(),
            expires_ms,
            policy_id,
            origin: op,
        };
        grant.event(who, out);
        let result = grant.view(now);
        self.access.insert(grant.spec.id.clone(), grant);
        Ok(result)
    }
}
