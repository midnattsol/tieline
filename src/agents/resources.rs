//! Session-scoped, immutable UTF-8 resources with explicit readers.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Resource {
    pub(super) owner: String,
    summary: String,
    readers: Vec<String>,
    pub(super) text: String,
    #[cfg(feature = "persistence")]
    #[serde(skip)]
    pub(super) append_from: usize,
    pub(super) sealed: bool,
    #[serde(default)]
    pub(super) updated_ms: u64,
}

impl Resource {
    fn readable(&self, agent: &str) -> bool {
        self.owner == agent || (self.sealed && self.readers.iter().any(|a| a == agent))
    }
    fn info(&self, key: &str) -> Value {
        json!({"ref":key,"summary":self.summary,"bytes":self.text.len(),"sealed":self.sealed,"owner":self.owner})
    }
}

impl Conversation {
    pub(super) fn prune_drafts(&mut self, who: &Identity, before: u64) -> usize {
        let old = self.resources.len();
        self.resources
            .retain(|_, r| r.sealed || r.owner != who.agent || r.updated_ms > before);
        old - self.resources.len()
    }

    fn can_read(&self, key: &str, r: &Resource, agent: &str) -> bool {
        r.readable(agent) || (r.sealed && self.permits(&r.owner, agent, key, "read"))
    }

    pub(super) fn check_ref(&self, who: &Identity, key: &str, to: &str) -> Result<(), Response> {
        let r = self.resources.get(key).ok_or_else(missing)?;
        if r.sealed && self.can_read(key, r, &who.agent) && self.can_read(key, r, to) {
            Ok(())
        } else {
            Err(denied())
        }
    }

    fn put_resource(&mut self, who: &Identity, req: &Request, limit: usize) -> ResultData {
        let p = &req.params;
        let id = p["id"]
            .as_str()
            .filter(|s| valid(s))
            .ok_or_else(|| invalid("invalid resource id"))?;
        let key = format!("tieline://{}/{id}", who.session_id);
        let text = p["text"].as_str().ok_or_else(|| invalid("expected text"))?;
        let start = req.cursor.unwrap_or(0);
        let current = self.resources.get(&key).map_or(0, |r| r.text.len());
        let owned = self
            .resources
            .values()
            .filter(|r| r.owner == who.agent)
            .map(|r| r.text.len())
            .sum::<usize>();
        if owned + text.len() > 8 * 1024 * 1024
            || current + text.len() > 8 * 1024 * 1024
            || self.resources.values().map(|r| r.text.len()).sum::<usize>() + text.len()
                > 16 * 1024 * 1024
        {
            return Err(full());
        }
        let sealed = match p.get("more") {
            Some(v) => !v.as_bool().ok_or_else(|| invalid("invalid more"))?,
            None => true,
        };
        if !self.resources.contains_key(&key) {
            if start != 0 {
                return Err(invalid("invalid offset"));
            }
            if self.resources.len() >= limit {
                return Err(full());
            }
            let readers: Vec<String> = parse(p.get("readers").cloned().unwrap_or(json!([])))?;
            let summary = p["summary"].as_str().unwrap_or_default();
            if readers.iter().any(|a| !valid(a)) || summary.len() > 1024 {
                return Err(invalid("invalid readers or summary"));
            }
            self.resources.insert(
                key.clone(),
                Resource {
                    owner: who.agent.clone(),
                    summary: summary.into(),
                    readers,
                    text: String::new(),
                    #[cfg(feature = "persistence")]
                    append_from: 0,
                    sealed: false,
                    updated_ms: 0,
                },
            );
        }
        let r = &self.resources[&key];
        if r.owner != who.agent {
            return Err(denied());
        }
        if r.sealed || start != r.text.len() as u64 {
            return Err(invalid("sealed or stale offset"));
        }

        let r = self.resources.get_mut(&key).unwrap();
        #[cfg(feature = "persistence")]
        {
            r.append_from = r.text.len();
        }
        r.updated_ms = registry::now();
        r.text.push_str(text);
        r.sealed = sealed;
        Ok(r.info(&key))
    }

    pub(super) fn resource(&mut self, who: &Identity, req: Request, limit: usize) -> ResultData {
        let p = &req.params;
        if req.op == "resource.put" {
            return self.put_resource(who, &req, limit);
        }
        let key = p["ref"].as_str().ok_or_else(missing)?;
        let r = self
            .resources
            .get(key)
            .filter(|r| self.can_read(key, r, &who.agent))
            .ok_or_else(missing)?;
        let mut data = r.info(key);
        if req.op == "resource.read" {
            // An ASCII control byte can expand to six bytes in a JSON string.
            // Only the delta wrapper and its two cursors remain after the
            // actual metadata. Charging the full event reserve a second time
            // could make an accepted, heavily escaped summary unreadable.
            let escaped = (self.frame_budget + server::ENVELOPE)
                .saturating_sub(256 + crate::protocol::size::json_len(&data));
            let budget = req.max_bytes.unwrap_or(4096).min(32768).min(escaped / 6);
            if budget == 0 && req.cursor.unwrap_or(0) < r.text.len() as u64 {
                return Err(invalid("budget too small for next character"));
            }
            let page =
                crate::slice_delta_forward(&r.text, 0, req.cursor, budget).map_err(invalid)?;
            data["text"] = json!(page.data);
            data["next"] = json!(page.next_cursor);
            data["more"] = json!(page.truncated);
        }
        Ok(data)
    }
}
