//! Read batching and persistent socket comparison.
use serde_json::json;
use tieline::{ErrorCode, OpEffect, OpSpec, Request, Response, read_batch};

fn spec(op: &str) -> OpSpec {
    OpSpec {
        op: op.into(),
        usage: op.into(),
        summary: op.into(),
        effect: OpEffect::ReadOnly,
        idempotent: true,
        requires_write: false,
        params_schema: None,
    }
}

#[test]
fn rejects_whole_batch_before_running_any_invalid_member() {
    let catalog = [
        spec("read"),
        spec("delete").with_effect(OpEffect::Destructive),
        spec("batch"),
    ];
    for item in [
        json!({"op":"delete"}),
        json!({"op":"unknown"}),
        json!({"op":"batch"}),
        json!({"op":"read","token":"other"}),
    ] {
        let req = Request::new("batch", json!({"requests":[{"op":"read"},item]}));
        assert!(
            !read_batch(&req, &catalog, 4096, |_| panic!(
                "dispatched before validation"
            ))
            .ok
        );
    }
    let req = Request::new("batch", json!({"requests":vec![json!({"op":"read"});17]}));
    assert!(!read_batch(&req, &catalog, 4096, |_| panic!()).ok);
}

#[test]
fn inherited_identity_ordered_errors_and_budget() {
    let req = Request::new(
        "batch",
        json!({"requests":[{"op":"read","cursor":2},{"op":"read"}]}),
    )
    .with_token("alice");
    let handle = |r: Request| {
        assert_eq!(r.token.as_deref(), Some("alice"));
        match r.cursor {
            Some(n) => Response::ok(json!(n)),
            None => Response::err(ErrorCode::Denied, "private"),
        }
    };
    let data = read_batch(&req, &[spec("read")], 4096, handle)
        .data
        .unwrap();
    assert_eq!(data[0]["data"], 2);
    assert_eq!(data[1]["error"]["code"], "denied");
    let len = serde_json::to_vec(&data).unwrap().len();
    assert!(read_batch(&req, &[spec("read")], len, handle).ok);
    assert!(!read_batch(&req, &[spec("read")], len - 1, handle).ok);
}

#[cfg(unix)]
#[test]
#[ignore = "manual comparison of persistent socket reads"]
fn measure_reads() {
    use std::time::Instant;
    use tieline::{Client, Server, ServerConfig};
    let dir = std::env::temp_dir().join(format!("tieline-bench-{}", std::process::id()));
    let socket = dir.join("bench.sock");
    let allowed = [spec("status")];
    let read = |r: Request| Response::ok(json!({"id":r.params["id"],"state":"ready"}));
    let server = Server::bind(ServerConfig::new(&socket), move |r| match r.op.as_str() {
        "batch" => read_batch(&r, &allowed, 4096, read),
        _ => read(r),
    })
    .unwrap();
    let mut session = Client::new(socket).connect_session().unwrap();
    for size in [2, 4, 8, 16] {
        let reads: Vec<_> = (0..size)
            .map(|id| Request::new("status", json!({"id":id})))
            .collect();
        let batch = Request::new("batch", json!({"requests":reads}));
        let mut samples = [Vec::new(), Vec::new()];
        for round in 0..7 {
            for step in 0..2 {
                let mode = (round + step) % 2;
                let start = Instant::now();
                for _ in 0..200 {
                    if mode == 0 {
                        for req in &reads {
                            assert!(session.call(req).unwrap().ok);
                        }
                    } else {
                        let reply = session.call(&batch).unwrap();
                        assert_eq!(reply.data.unwrap()[size - 1]["data"]["id"], size - 1);
                    }
                }
                samples[mode].push(start.elapsed().as_micros() as f64 / 200.);
            }
        }
        for series in &mut samples {
            series.sort_by(f64::total_cmp);
        }
        println!(
            "{size} reads, median us per group: separate {:.1}, batch {:.1}",
            samples[0][3], samples[1][3]
        );
    }
    drop((session, server));
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn batch_preserves_delta_fields_null_and_escaped_payloads_at_exact_limit() {
    let req = Request::new(
        "batch",
        json!({"requests":[{"op":"read"},{"op":"read","cursor":1}]}),
    );
    let handle = |r: Request| {
        if r.cursor.is_some() {
            Response::ok(json!(null))
        } else {
            Response::ok_delta(json!({"雪\n":["\u{0001}\"\\", -1.25]}), 7, true).with_id(Some(42))
        }
    };
    let expected = json!([
        handle(Request::new("read", json!({}))).with_id(None),
        Response::ok(json!(null))
    ]);
    let len = serde_json::to_vec(&expected).unwrap().len();
    assert_eq!(
        read_batch(&req, &[spec("read")], len, handle).data,
        Some(expected)
    );
    assert!(!read_batch(&req, &[spec("read")], len - 1, handle).ok);
}
