use super::*;

#[test]
fn handoff_checks_revision_and_recipient() {
    let f = Fixture::new("transfer");
    f.task(0, "active");
    let mut offer = json!({"id":"h","task":"t","to":"b","revision":1,"objective":"ship","decisions":["no dependencies"]});
    f.call("a", "handoff", offer.clone());
    let id = json!({"id":"h"});
    let unrelated = f.send(f.request("c", "handoff.get", id.clone()));
    assert_eq!(unrelated.error_reason(), Some("not_participant"));
    assert_eq!(unrelated.error.unwrap().code, ErrorCode::Denied);
    let other_session = f.send(f.request("stranger", "handoff.get", id.clone()));
    assert_eq!(other_session.error_reason(), None);
    assert_eq!(other_session.error.unwrap().code, ErrorCode::Denied);
    assert_eq!(f.fail("a", "handoff.accept", id.clone()), ErrorCode::Denied);
    assert_eq!(
        f.call("b", "agent.snapshot", json!({}))["handoffs"],
        json!(["h"])
    );
    f.task(1, "active");
    assert_eq!(
        f.fail("b", "handoff.accept", id.clone()),
        ErrorCode::InvalidRequest
    );
    f.call("a", "handoff.cancel", id);
    offer["revision"] = json!(2);
    offer["id"] = json!("next");
    f.call("a", "handoff", offer);
    f.call(
        "a",
        "lease.acquire",
        json!({"resource":"parser.rs","ttl_ms":10000,"task":"t"}),
    );
    for _ in 0..2 {
        f.call("b", "handoff.accept", json!({"id":"next"}));
    }
    let task = f.call("b", "task.get", json!({"id":"t"}));
    assert_eq!(task["owner"], "b");
    assert_eq!(task["task"]["revision"], 3);
    assert_eq!(
        f.fail("a", "task.update", task["task"].clone()),
        ErrorCode::Denied
    );
    f.call(
        "b",
        "lease.acquire",
        json!({"resource":"parser.rs","ttl_ms":10000}),
    );
}

#[test]
fn resource_read_is_scoped_chunked_and_utf8_safe() {
    let f = Fixture::new("ref");
    let meta = f.call(
        "a",
        "resource.put",
        json!({"id":"log","readers":["b"],"text":"a🐈","more":true}),
    );
    let key = json!({"ref":meta["ref"]});
    assert_eq!(
        f.fail("b", "resource.read", key.clone()),
        ErrorCode::NotFound
    );
    let next = f.request("a", "resource.put", json!({"id":"log","text":"z"}));
    assert!(!f.send(next.clone()).ok);
    assert!(f.send(next.with_cursor(5)).ok);
    assert_eq!(
        f.fail("c", "resource.info", key.clone()),
        ErrorCode::NotFound
    );
    let read = f.request("b", "resource.read", key);
    let page = f.send(read.clone().with_max_bytes(4));
    assert_eq!(page.data.unwrap()["text"], "a");
    assert_eq!(page.cursor, Some(1));
    assert!(!f.send(read.clone().with_cursor(2)).ok);
    assert!(!f.send(read.clone().with_cursor(1).with_max_bytes(2)).ok);
    assert_eq!(f.send(read.with_cursor(1)).data.unwrap()["text"], "🐈z");
    f.task(0, "active");
    assert_eq!(f.fail("a","handoff",json!({"id":"h","to":"c","revision":1,"task":"t","objective":"ship","refs":[meta["ref"]]})),ErrorCode::Denied);
}
