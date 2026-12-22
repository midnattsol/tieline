//! Optional capability metadata, projections, and CLI interoperability.
use serde_json::json;
use tieline::{Capabilities, Manifest, project_fields};

#[test]
fn legacy_and_extended_descriptions_roundtrip() {
    let mut m = Manifest::new("example", "1", vec![]).with_metadata(json!({"pid":17}));
    assert_eq!(m.capabilities().unwrap(), None);
    let mut caps = Capabilities {
        replay: true,
        ..Default::default()
    };
    m.set_capabilities(&caps).unwrap();
    assert!(m.validate().is_err());
    caps.subscriptions = true;
    m.set_capabilities(&caps).unwrap();
    m.validate().unwrap();
    assert_eq!(m.metadata["pid"], 17);
    for value in [json!(&m), json!({"manifest":&m})] {
        assert_eq!(Manifest::from_description(value).unwrap(), m);
    }
    caps.projection.push("nonexistent".into());
    m.set_capabilities(&caps).unwrap();
    assert!(m.validate().is_err());
    let mut legacy = Manifest::new("example", "1", vec![]).with_metadata(json!("custom"));
    assert!(legacy.set_capabilities(&caps).is_err());
    assert_eq!(legacy.metadata, "custom");
}

#[test]
fn projections_select_only_existing_top_level_fields() {
    let data = json!([{"id":1,"details":{"key":"value"}},{"id":2,"other":true}]);
    assert_eq!(project_fields(data.clone(), &json!({})).unwrap(), data);
    assert_eq!(
        project_fields(
            data.clone(),
            &json!({"fields":["id","details.key","missing"]})
        )
        .unwrap(),
        json!([{"id":1},{"id":2}])
    );
    for fields in [
        json!(false),
        json!([]),
        json!([""]),
        json!(["id", 1]),
        json!(vec!["x"; 65]),
    ] {
        assert!(project_fields(data.clone(), &json!({"fields":fields})).is_err());
    }
    assert!(project_fields(json!([{"id":1},2]), &json!({"fields":["id"]})).is_err());
}

#[cfg(unix)]
mod cli {
    use super::*;
    use serde_json::Value;
    use std::{path::Path, process::Command};
    use tieline::{EventBus, Response, Server, ServerConfig};

    fn run(root: &Path, args: &[&str], ok: bool) -> Value {
        let out = Command::new(env!("CARGO_BIN_EXE_tieline"))
            .env("XDG_RUNTIME_DIR", root)
            .env("TIELINE_TOKEN", "only-for-direct-calls")
            .args(args)
            .output()
            .unwrap();
        assert_eq!(out.status.success(), ok, "{:?}", out);
        if !ok {
            return Value::Null;
        }
        assert!(!String::from_utf8_lossy(&out.stdout).contains("only-for-direct-calls"));
        serde_json::from_slice(&out.stdout).unwrap()
    }

    #[test]
    fn checks_an_independent_server_and_keeps_discovery_anonymous() {
        let root = std::env::temp_dir().join(format!("tieline-inspect-{}", std::process::id()));
        let path = root.join("tieline/fixture.sock");
        let mut cfg = ServerConfig::new(&path).with_event_bus(EventBus::with_history(10));
        cfg.max_line_bytes = 1024 * 1024;
        let mut m = Manifest::new("fixture", "1", vec![]);
        m.set_capabilities(&cfg.capabilities()).unwrap();
        let server = Server::bind(cfg, move |r| {
            if r.op == "describe" {
                let mut m = m.clone();
                if r.token.is_some() {
                    m.tool = "authorized".into();
                }
                Response::ok(json!(m))
            } else {
                Response::ok(r.params)
            }
        })
        .unwrap();
        assert_eq!(run(&root, &["discover"], true)["tool"], "fixture");
        assert_eq!(run(&root, &["doctor"], true)["report"]["tool"], "fixture");
        assert_eq!(
            run(&root, &["doctor", "fixture"], true)["tool"],
            "authorized"
        );
        assert_eq!(
            run(&root, &["describe", "fixture"], true)["data"]["tool"],
            "authorized"
        );
        assert_eq!(
            run(&root, &["call", "fixture", "echo", r#"{"id":7}"#], true)["data"]["id"],
            7
        );
        let report = run(
            &root,
            &[
                "check",
                "--socket",
                path.to_str().unwrap(),
                "--topic",
                "fixture.*",
                "--probe-limit",
            ],
            true,
        );
        for check in [
            "persistent_session",
            "request_ids",
            "cancel_unknown_target",
            "oversized_request_rejected",
            "subscription_lifecycle",
            "resume_from_head",
        ] {
            assert!(report["passed"].as_array().unwrap().contains(&json!(check)));
        }
        drop(server);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn watch_delivers_matching_frames_until_disconnect() {
        use std::{
            process::Stdio,
            time::{Duration, Instant},
        };
        let root = std::env::temp_dir().join(format!("tieline-watch-{}", std::process::id()));
        let path = root.join("watch.sock");
        let bus = EventBus::new();
        let server = Server::bind(ServerConfig::new(&path).with_event_bus(bus.clone()), |_| {
            Response::ok(json!({}))
        })
        .unwrap();
        let mut watcher = Command::new(env!("CARGO_BIN_EXE_tieline"))
            .arg("watch")
            .arg(&path)
            .arg("item.*")
            .env_remove("TIELINE_TOKEN")
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let start = Instant::now();
        while bus.subscriber_count() == 0 && start.elapsed() < Duration::from_secs(3) {
            std::thread::sleep(Duration::from_millis(5));
        }
        let ignored = bus.publish("other", json!(0));
        let sent = bus.publish("item.changed", json!(1));
        bus.set_subscribe_auth(|_, _| Err("closed".to_owned()));
        server.revoke_unauthorized();
        while watcher.try_wait().unwrap().is_none() {
            if start.elapsed() > Duration::from_secs(5) {
                let _ = watcher.kill();
                let _ = watcher.wait();
                panic!("watch failed to exit");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let out = watcher.wait_with_output().unwrap();
        assert_eq!((ignored, sent), (0, 1));
        assert_eq!(
            serde_json::from_slice::<Value>(&out.stdout).unwrap()["event"],
            "item.changed"
        );
        drop(server);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn malformed_catalog_fails_and_legacy_services_skip_optional_checks() {
        let root = std::env::temp_dir().join(format!("tieline-legacy-{}", std::process::id()));
        let start = |name: &str, protocol: &'static str| {
            let path = root.join(format!("tieline/{name}.sock"));
            Server::bind(ServerConfig::new(path), move |_| {
                let mut m = Manifest::new("legacy", "1", vec![]);
                m.protocol = protocol.into();
                Response::ok(json!({"manifest":m}))
            })
            .unwrap()
        };
        let servers = (start("legacy", "tieline/1"), start("invalid", "tieline/2"));
        let report = run(&root, &["check", "legacy"], true);
        assert!(report["capabilities"].is_null());
        assert_eq!(report["passed"].as_array().unwrap().len(), 3);
        run(&root, &["check", "invalid"], false);
        drop(servers);
        let _ = std::fs::remove_dir_all(root);
    }
}
