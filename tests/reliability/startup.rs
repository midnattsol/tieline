//! A failed startup must not commit a different replay window.
use super::*;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

fn auth(token: Option<&str>, _: PeerCred) -> Option<agents::Identity> {
    Some(agents::Identity {
        agent: token?.into(),
        session_id: "s".into(),
    })
}

fn bind(d: &Temp, history: usize) -> Server {
    agents::bind_persistent(
        ServerConfig::new(d.socket()),
        history,
        16,
        d.0.join("db"),
        auth,
    )
    .unwrap()
}

fn snapshot(d: &Temp) -> serde_json::Value {
    d.client()
        .call(&Request::new("agent.snapshot", json!({"session_id":"s"})).with_token("b"))
        .unwrap()
        .data
        .unwrap()
}

fn seed(d: &Temp) -> serde_json::Value {
    let server = bind(d, 16);
    for id in ["one", "two", "three"] {
        let req =
            Request::new("agent.ping", json!({"id":id,"to":"b","session_id":"s"})).with_token("a");
        assert!(d.client().call(&req).unwrap().ok);
    }
    let point = snapshot(d);
    assert_eq!(point["cursor"], 3);
    assert_eq!(point["messages"].as_array().unwrap().len(), 3);
    assert!(server.shutdown(ms(2000)));
    point
}

fn files(dir: &Path) -> [(u64, Vec<u8>); 3] {
    ["state.json", "updates.wal", "writer.lock"].map(|name| {
        let path = dir.join(name);
        (path.metadata().unwrap().ino(), fs::read(path).unwrap())
    })
}

fn check_replay(d: &Temp, point: &serde_json::Value) {
    let server = bind(d, 16);
    assert_eq!(snapshot(d), *point);
    let mut client = d.client().connect_session().unwrap();
    let sub = client
        .subscribe_from(&["agent.s.b.*"], 1, point["epoch"].as_str(), Some("b"))
        .unwrap();
    assert_eq!(sub.replayed, 2);
    for n in [2, 3] {
        assert_eq!(
            client.read_event_timeout(ms(1000)).unwrap().unwrap().seq,
            Some(n)
        );
    }
    assert!(server.shutdown(ms(2000)));
}

#[test]
fn rejected_configuration_and_bind_leave_files_and_cursor_untouched() {
    let d = Temp::new();
    let store = d.0.join("db");
    let busy = d.0.join("busy.sock");
    let _other = UnixListener::bind(&busy).unwrap();
    let directory = d.0.join("directory.sock");
    fs::create_dir(&directory).unwrap();
    let alias = d.0.join("latest.sock");
    fs::write(&alias, "preserve").unwrap();
    let mut invalid = ServerConfig::new(d.socket());
    invalid.max_line_bytes = 4095;
    let attempts = [
        (invalid, 1, ErrorKind::InvalidInput),
        (ServerConfig::new(&busy), 1, ErrorKind::AddrInUse),
        (ServerConfig::new(&directory), 1, ErrorKind::AddrInUse),
        (ServerConfig::new(&directory), 16, ErrorKind::AddrInUse),
        (
            ServerConfig::new(d.socket()).with_latest_symlink(&alias),
            1,
            ErrorKind::AlreadyExists,
        ),
    ];
    for (cfg, history, _) in &attempts {
        assert!(agents::bind_persistent(cfg.clone(), *history, 16, &store, auth).is_err());
        assert!(!store.exists());
    }
    let point = seed(&d);
    let before = files(&store);
    assert!(!before[1].1.is_empty());
    for (cfg, history, expected) in attempts {
        let result = agents::bind_persistent_authorized(cfg, history, 16, &store, auth);
        assert!(matches!(result, Err(TransportError::Io(e)) if e.kind() == expected));
        assert_eq!(files(&store), before);
        assert!(!d.socket().exists());
    }
    assert_eq!(fs::read_to_string(alias).unwrap(), "preserve");
    check_replay(&d, &point);
}

#[test]
fn successful_start_commits_the_smaller_window() {
    let d = Temp::new();
    let point = seed(&d);
    for history in [1, 16] {
        let server = bind(&d, history);
        assert_eq!(snapshot(&d), point);
        let mut client = d.client().connect_session().unwrap();
        let err = client
            .subscribe_from(&["agent.s.b.*"], 1, point["epoch"].as_str(), Some("b"))
            .unwrap_err();
        assert_eq!(err.error_reason(), Some("cursor_expired"));
        let mut current = d.client().connect_session().unwrap();
        let sub = current
            .subscribe_from(&["agent.s.b.*"], 2, point["epoch"].as_str(), Some("b"))
            .unwrap();
        assert_eq!(sub.replayed, 1);
        assert!(server.shutdown(ms(2000)));
    }
}

#[test]
fn failed_checkpoint_does_not_replace_the_previous_socket_record() {
    let d = Temp::new();
    let point = seed(&d);
    let store = d.0.join("db");
    let before = files(&store);
    let temp = store.join("state.json.tmp");
    fs::create_dir(&temp).unwrap();
    let other = d.0.join("other.sock");
    let previous = d.0.join("live.sock");
    let _live = UnixListener::bind(&previous).unwrap();
    let alias = d.0.join("latest.sock");
    std::os::unix::fs::symlink("live.sock", &alias).unwrap();
    let config = ServerConfig::new(&other).with_latest_symlink(&alias);
    assert!(agents::bind_persistent(config, 1, 16, &store, auth).is_err());
    assert!(!other.exists());
    assert_eq!(fs::read_link(&alias).unwrap(), Path::new("live.sock"));
    assert!(UnixStream::connect(&alias).is_ok());
    assert_eq!(files(&store), before);
    fs::remove_dir(temp).unwrap();
    check_replay(&d, &point);
}

#[test]
fn only_the_recorded_store_can_reclaim_an_orphan() {
    let d = Temp::new();
    let other = Temp::new();
    let point = seed(&d);
    let other_point = seed(&other);
    let server = bind(&d, 16);
    // Keep the bound inode past shutdown to simulate a process exiting without cleanup.
    let parked = d.0.join("parked");
    fs::rename(d.socket(), &parked).unwrap();
    assert!(server.shutdown(ms(2000)));
    fs::rename(parked, d.socket()).unwrap();

    let inode = d.socket().metadata().unwrap().ino();
    let recorded = files(&d.0.join("db"));
    let foreign = files(&other.0.join("db"));
    let fresh = other.0.join("new");
    for dir in [fresh.clone(), other.0.join("db")] {
        let result = agents::bind_persistent(ServerConfig::new(d.socket()), 1, 16, dir, auth);
        assert!(matches!(result, Err(TransportError::Io(e)) if e.kind()==ErrorKind::AddrInUse));
        assert_eq!(d.socket().metadata().unwrap().ino(), inode);
        assert_eq!(files(&d.0.join("db")), recorded);
        assert_eq!(files(&other.0.join("db")), foreign);
        assert!(!fresh.exists());
    }
    check_replay(&d, &point);
    check_replay(&other, &other_point);
}
