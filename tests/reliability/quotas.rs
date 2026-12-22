use super::*;

fn capacity(d: &Temp, agent: &str) -> Value {
    value(d, agent, "metrics", json!({}))["capacity"].take()
}

fn busy(response: Response, reason: &str) {
    assert_eq!(response.error_reason(), Some(reason));
    assert_eq!(response.error.unwrap().code, ErrorCode::Busy);
}

#[test]
fn sender_quota_counts_acknowledged_messages_until_pruned() {
    let d = Temp::new();
    let _server = agent_server(&d, 16);
    for i in 0..8 {
        let id = format!("p{i}");
        value(&d, "a", "agent.ping", json!({"id":id,"to":"b"}));
        value(&d, "b", "agent.ack", json!({"id":id}));
    }
    assert_eq!(value(&d, "b", "agent.pending", json!({}))["ids"], json!([]));
    let cap = capacity(&d, "a");
    assert_eq!(cap["sender_messages"], 8);
    assert_eq!(cap["sender_limit"], 8);
    assert_eq!(cap["messages"], 8);
    assert_eq!(cap["per_collection"], 16);
    assert_eq!(capacity(&d, "b")["sender_messages"], 0);
    let next = json!({"id":"next","to":"b"});
    busy(action(&d, "a", "agent.ping", next.clone()), "sender_quota");
    let duplicate = value(&d, "a", "agent.ping", json!({"id":"p0","to":"b"}));
    assert_eq!(duplicate["status"], "delivered");
    assert_eq!(capacity(&d, "a"), cap);
    for i in 0..8 {
        value(
            &d,
            "c",
            "agent.ping",
            json!({"id":format!("c{i}"),"to":"b"}),
        );
    }
    // At global capacity even a new sender cannot send. Report that first.
    for sender in ["a", "d"] {
        busy(
            action(&d, sender, "agent.ping", next.clone()),
            "session_capacity",
        );
    }
    value(&d, "a", "maintenance.prune", json!({"before_ms":now_ms()}));
    assert_eq!(capacity(&d, "a")["sender_messages"], 0);
    assert_eq!(capacity(&d, "c")["sender_messages"], 8);
    assert_eq!(value(&d, "a", "agent.ping", next)["status"], "accepted");
}

#[test]
fn reserved_answer_still_fits_at_sender_quota() {
    let d = Temp::new();
    let _server = agent_server(&d, 17);
    assert_eq!(capacity(&d, "b")["sender_limit"], 9);
    for i in 0..9 {
        value(
            &d,
            "b",
            "agent.ping",
            json!({"id":format!("p{i}"),"to":"a"}),
        );
    }
    value(
        &d,
        "a",
        "agent.question",
        json!({"id":"q","to":"b","text":"ok?"}),
    );
    busy(
        action(&d, "b", "agent.ping", json!({"id":"p","to":"a"})),
        "sender_quota",
    );
    value(
        &d,
        "b",
        "agent.answer",
        json!({"id":"r","to":"a","text":"yes","reply_to":"q"}),
    );
    let cap = capacity(&d, "b");
    assert_eq!(cap["sender_messages"], 10);
    assert_eq!(cap["sender_limit"], 9);
    assert_eq!(cap["answers_reserved"], 0);
}
