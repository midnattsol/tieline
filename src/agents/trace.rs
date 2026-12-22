//! Bounded operation metadata. Do not retain request or response bodies.
use super::*;

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Trace {
    pub(super) next: u64,
    pub(super) rows: Records<u64, Value>,
    failures: u64,
    tokens: u64,
}

pub(super) struct Span {
    start: std::time::Instant,
    meta: Value,
    target: Option<String>,
    op: String,
}

impl Span {
    pub(super) fn begin(req: &mut Request) -> Result<Self, Response> {
        let meta = req
            .params
            .as_object_mut()
            .and_then(|o| o.remove("_meta"))
            .unwrap_or_default();
        for field in ["correlation", "parent"] {
            if let Some(v) = meta.get(field)
                && !v.as_str().is_some_and(valid)
            {
                return Err(invalid("invalid trace metadata"));
            }
        }
        let target = req.params["id"]
            .as_str()
            .or(req.params["task"].as_str())
            .filter(|s| valid(s))
            .map(str::to_owned);
        Ok(Self {
            start: std::time::Instant::now(),
            meta,
            target,
            op: req.op.clone(),
        })
    }
}

impl Trace {
    #[cfg(feature = "persistence")]
    pub(super) fn counters(&self) -> [u64; 3] {
        [self.next, self.failures, self.tokens]
    }

    pub(super) fn record(&mut self, who: &Identity, span: Span, result: &ResultData) {
        self.next += 1;
        let tokens = span.meta["tokens"]
            .as_u64()
            .unwrap_or_default()
            .min(100_000_000);
        self.tokens = self.tokens.saturating_add(tokens);
        self.failures += u64::from(result.is_err());
        let target = span.target.or_else(|| {
            result
                .as_ref()
                .ok()?
                .get("spec")?
                .get("id")?
                .as_str()
                .map(str::to_owned)
        });
        let shared = span.op.starts_with("task.")
            || span.op.starts_with("lease.")
            || span.op == "agent.register";
        let code = result
            .as_ref()
            .err()
            .and_then(|r| r.error.as_ref())
            .map(|e| e.code);
        self.rows.insert(self.next,json!({"seq":self.next,"at_ms":registry::now(),"agent":who.agent,"op":span.op,
            "target":target,"shared":shared,"error":code,"duration_us":span.start.elapsed().as_micros() as u64,
            "correlation":span.meta["correlation"],"parent":span.meta["parent"],"tokens":tokens}));
        if self.rows.len() > 1024 {
            let oldest = *self.rows.first_key_value().unwrap().0;
            self.rows.remove(&oldest);
        }
    }

    pub(super) fn query(&self, who: &Identity, req: &Request, mut budget: usize) -> ResultData {
        if req.op == "metrics" {
            return Ok(
                json!({"writes":self.next,"errors":self.failures,"reported_tokens":self.tokens,"retained":self.rows.len()}),
            );
        }
        let cursor = req.cursor.unwrap_or(0);
        let base = self.rows.keys().next().copied().unwrap_or(1) - 1;
        let mut rows = Vec::new();
        let mut next = self.next;
        for (seq, row) in self.rows.range(cursor.saturating_add(1)..) {
            if (row["shared"] == true || row["agent"] == who.agent)
                && req
                    .params
                    .get("correlation")
                    .is_none_or(|v| *v == row["correlation"])
            {
                let size = crate::protocol::size::json_len(row) + 1;
                if size > budget {
                    next = *seq - 1;
                    break;
                }
                budget -= size;
                rows.push(row);
                if rows.len() == 100 {
                    next = *seq;
                    break;
                }
            }
        }
        Ok(json!({"rows":rows,"cursor":next,"head":self.next,"truncated":cursor<base}))
    }
}
