//! Session-scoped, immutable UTF-8 resources with explicit readers.
use super::*;

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Resource {
    owner: String,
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

    pub(super) fn check_ref(&self, who: &Identity, key: &str, to: &str) -> Result<(), Response> {
        let r = self.resources.get(key).ok_or_else(missing)?;
        if r.sealed && r.readable(&who.agent) && r.readable(to) {
            Ok(())
        } else {
            Err(denied())
        }
    }

    pub(super) fn resource(&mut self, who: &Identity, req: Request, limit: usize) -> ResultData {
        let p = &req.params;
        if req.op == "resource.put" {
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
            return Ok(r.info(&key));
        }
        let key = p["ref"].as_str().ok_or_else(missing)?;
        let r = self
            .resources
            .get(key)
            .filter(|r| r.readable(&who.agent))
            .ok_or_else(missing)?;
        let mut data = r.info(key);
        if req.op == "resource.read" {
            let start =
                usize::try_from(req.cursor.unwrap_or(0)).map_err(|_| invalid("bad cursor"))?;
            if !r.text.is_char_boundary(start) {
                return Err(invalid("invalid UTF-8 offset"));
            }
            let n = req.max_bytes.unwrap_or(4096).min(32768);
            let mut end = (start + n).min(r.text.len());
            while !r.text.is_char_boundary(end) {
                end -= 1;
            }
            if end == start && start < r.text.len() {
                return Err(invalid("budget too small for next character"));
            }
            data["text"] = json!(&r.text[start..end]);
            data["next"] = json!(end);
            data["more"] = json!(end < r.text.len());
        }
        Ok(data)
    }
}
