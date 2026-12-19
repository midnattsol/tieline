//! Exact compact JSON byte budgets. Values already in memory need no encoded copy.
use serde_json::Value;
use std::io::{self, Write};

#[derive(Default)]
struct Count(usize);
impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Generic serializers (including arbitrary slice_json_items inputs) must
// determine their own wire representation. Discard bytes as they are emitted.
pub(crate) fn serialized_len<T: serde::Serialize + ?Sized>(value: &T) -> serde_json::Result<usize> {
    let mut counter = Count::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

fn quoted_len(s: &str) -> usize {
    let extra: usize = s
        .bytes()
        .map(|b| match b {
            b'"' | b'\\' | 8 | 9 | 10 | 12 | 13 => 1,
            0..=31 => 5, // six bytes for a Unicode escape
            _ => 0,
        })
        .sum();
    s.len() + 2 + extra
}

pub(crate) fn json_len(v: &Value) -> usize {
    match v {
        Value::Null | Value::Bool(true) => 4,
        Value::Bool(false) => 5,
        Value::Number(n) => serialized_len(n).expect("serializable number"),
        Value::String(s) => quoted_len(s),
        Value::Array(a) => 2 + a.len().saturating_sub(1) + a.iter().map(json_len).sum::<usize>(),
        Value::Object(o) => {
            2 + o.len().saturating_sub(1)
                + o.iter()
                    .map(|(k, v)| quoted_len(k) + 1 + json_len(v))
                    .sum::<usize>()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn budgets_match_serde_json() {
        let controls: String = (0..=127u8).map(char::from).collect();
        for v in [
            json!({}),
            json!([]),
            json!([
                null,
                true,
                false,
                {},
                [],
                0,
                -0.0,
                1.3e-30,
                i64::MIN,
                u64::MAX
            ]),
            json!({(controls.clone()): [controls, "Á雪🦀\u{2028}", {"a\nb":"\"\\"}]}),
        ] {
            let actual = serde_json::to_vec(&v).unwrap().len();
            assert_eq!(json_len(&v), actual);
            assert_eq!(serialized_len(&v).unwrap(), actual);
        }
    }
}
