//! Coordination over real sockets, including handoff to a new coordinator process.
#![cfg(all(unix, feature = "agents"))]
use serde_json::{Value, json};
use tieline::{
    Client, Request, Response, ServerConfig,
    agents::{self, Identity},
};

fn call(c: &Client, token: &str, op: &str, mut params: Value) -> Response {
    params["session_id"] = json!("project");
    c.call(&Request::new(op, params).with_token(token)).unwrap()
}

#[test]
fn coordination() {
    if let Some(path) = std::env::var_os("TIELINE_TEST_CHILD_SOCKET") {
        coordinator(path);
        return;
    }
    let dir = std::env::temp_dir().join(format!("tieline-agents-{}", std::process::id()));
    let path = dir.join("agents.sock");
    let server = bind(&path);
    let c = Client::new(&path);
    let send = |token, op, params| call(&c, token, op, params);
    let q = json!({"id":"q","to":"lead","text":"edit parser?"});
    for _ in 0..2 {
        assert_eq!(
            send("worker", "agent.question", q.clone()).data.unwrap()["status"],
            "accepted"
        );
    }
    assert!(
        !send(
            "worker",
            "agent.question",
            json!({"id":"q","to":"lead","text":"changed"})
        )
        .ok
    );
    assert!(
        !send(
            "worker",
            "agent.done",
            json!({"id":"z","from":"lead","to":"other","text":"fake"})
        )
        .ok
    );
    verify_projection(&c);
    let id = json!({"id":"q"});
    for token in ["foreign", "other", "bad"] {
        assert!(!send(token, "agent.ack", id.clone()).ok);
        assert!(!send(token, "agent.get", id.clone()).ok);
        assert!(
            !send(
                token,
                "agent.answer",
                json!({"id":"a","to":"worker","reply_to":"q","text":"yes"})
            )
            .ok
        );
        for topic in ["agent.project.lead.*", "*"] {
            assert!(
                c.connect_session()
                    .unwrap()
                    .subscribe_from(&[topic], 0, None, Some(token))
                    .is_err()
            );
        }
    }
    for _ in 0..2 {
        assert_eq!(
            send("lead", "agent.ack", id.clone()).data.unwrap()["status"],
            "delivered"
        );
    }
    assert_eq!(
        send("lead", "agent.pending", json!({})).data.unwrap()["ids"],
        json!(["q"])
    );
    assert!(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "coordination"])
            .env("TIELINE_TEST_CHILD_SOCKET", &path)
            .status()
            .unwrap()
            .success()
    );
    assert_eq!(
        send("lead", "agent.pending", json!({})).data.unwrap()["ids"],
        json!([])
    );
    let receipt = &send("worker", "agent.get", id).data.unwrap()["receipt"];
    assert_eq!(
        *receipt,
        json!({"status":"answered","id":"q","answer_id":"a"})
    );
    let mut inbox = c.connect_session().unwrap();
    assert_eq!(
        inbox
            .subscribe_from(&["agent.project.worker.*"], 0, None, Some("worker"))
            .unwrap()
            .replayed,
        2
    );
    assert_eq!(
        inbox.read_event().unwrap().unwrap().event,
        "agent.project.worker.ack"
    );
    assert_eq!(inbox.read_event().unwrap().unwrap().data["reply_to"], "q");
    check_tasks(&c);
    drop(inbox);
    drop(server);
    let _ = std::fs::remove_dir_all(dir);
}

fn coordinator(path: std::ffi::OsString) {
    let c = Client::new(path);
    let mut inbox = c.connect_session().unwrap();
    let sub = inbox
        .subscribe_from(&["agent.project.lead.*"], 0, None, Some("lead"))
        .unwrap();
    assert_eq!(sub.replayed, 1);
    let question = inbox.read_event().unwrap().unwrap();
    assert_eq!(question.data["from"], "worker");
    assert_eq!(question.data["id"], "q");
    let answer = json!({"id":"a","to":"worker","reply_to":"q","text":"yes"});
    for _ in 0..2 {
        assert!(call(&c, "lead", "agent.answer", answer.clone()).ok);
    }
    assert!(
        !call(
            &c,
            "lead",
            "agent.answer",
            json!({"id":"b","to":"worker","reply_to":"q","text":"no"})
        )
        .ok
    );
}

fn check_tasks(c: &Client) {
    let send = |token, op, params| call(c, token, op, params);
    let mut update = json!({"id":"parser","files":["src/parser.rs"],"progress":"ready","pending_tests":["unit"],"revision":0});
    assert!(send("worker", "task.update", update.clone()).ok);
    assert!(!send("worker", "task.update", update.clone()).ok);
    update["revision"] = json!(1);
    assert!(!send("lead", "task.update", update.clone()).ok);
    assert_eq!(
        send("lead", "task.get", json!({"id":"parser"}))
            .data
            .unwrap(),
        json!({"task":update,"owner":"worker"})
    );
}

fn bind(path: &std::path::Path) -> tieline::Server {
    agents::bind(ServerConfig::new(path), 16, 10, |token, _| {
        let (session, agent) = match token? {
            "worker" => ("project", "worker"),
            "lead" => ("project", "lead"),
            "other" => ("project", "other"),
            "foreign" => ("foreign", "lead"),
            _ => return None,
        };
        Some(Identity {
            session_id: session.into(),
            agent: agent.into(),
        })
    })
    .unwrap()
}

fn verify_projection(c: &Client) {
    let catalog = tieline::Manifest::from_description(
        c.call(&Request::new("describe", json!({})))
            .unwrap()
            .data
            .unwrap(),
    )
    .unwrap();
    catalog.validate().unwrap();
    let caps = catalog.capabilities().unwrap().unwrap();
    assert!(caps.replay && caps.projection.contains(&"agent.get".to_string()));
    let projection = json!({"id":"q","fields":["receipt"]});
    let result = call(c, "lead", "agent.get", projection.clone())
        .data
        .unwrap();
    assert!(result.get("message").is_none());
    assert_eq!(result["receipt"]["id"], "q");
    assert!(!call(c, "other", "agent.get", projection).ok);
}
