//! A registered alias is a route to the listener, not a second listener.
use super::*;
use std::io::ErrorKind;
use std::os::unix::fs::symlink;
use std::path::Path;

fn service(path: &Path, label: &'static str, calls: Arc<AtomicUsize>) -> Server {
    Server::bind(ServerConfig::new(path), move |r| {
        if r.op == "describe" {
            calls.fetch_add(1, Ordering::Relaxed);
            return Response::ok(json!(
                Manifest::new("editor", "1", vec![]).with_workspace(label)
            ));
        }
        Response::ok(json!([label, r.token]))
    })
    .unwrap()
}

#[test]
fn pin_and_discovery_merge_in_both_orders_and_keep_the_selected_path() {
    let d = Temp::new();
    let real = d.0.join(format!("editor-{}.sock", std::process::id()));
    let link = d.0.join("alias.sock");
    let calls = Arc::new(AtomicUsize::new(0));
    let _server = service(&real, "/a", calls.clone());
    symlink(real.file_name().unwrap(), &link).unwrap();
    for scan_first in [false, true] {
        let hub = Hub::new();
        if scan_first {
            assert_eq!(hub.refresh_in(&d.0), 1);
            assert!(hub.call("editor", &req("ping")).ok);
        }
        assert!(hub.register_socket_with_token("editor", link.clone(), "alias-only"));
        assert_eq!(hub.socket_for("editor").as_ref(), Some(&link));
        calls.store(0, Ordering::Relaxed);
        assert_eq!(hub.refresh_in(&d.0), 1);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        let svc = hub.resolve("editor").unwrap();
        assert_eq!(svc.endpoint.pid, Some(std::process::id()));
        assert_eq!(svc.endpoint.socket_path, link);
        assert_eq!(
            hub.call("editor", &req("ping")).data,
            Some(json!(["/a", "alias-only"]))
        );
        assert!(!hub.clear_socket_token(&real));
        assert!(hub.clear_socket_token(&link));
        assert_eq!(
            hub.call("editor", &req("ping")).data,
            Some(json!(["/a", null]))
        );
        assert_eq!(hub.with_pinned_only().refresh(), 1);
    }
}

#[test]
fn rotating_alias_rechecks_identity_without_hiding_another_live_server() {
    let d = Temp::new();
    let first = d.0.join("editor.sock");
    let second = d.0.join(format!("editor-{}.sock", std::process::id()));
    let link = d.0.join("current.sock");
    let a = service(&first, "/a", Arc::default());
    symlink(&first, &link).unwrap();
    let hub = Hub::new();
    assert!(hub.register_socket("editor", link.clone()));
    assert_eq!(hub.refresh_in(&d.0), 1);
    assert_eq!(
        hub.call("editor", &req("ping")).data,
        Some(json!(["/a", null]))
    );

    let _b = service(&second, "/b", Arc::default());
    let tmp = d.0.join("next");
    symlink(&second, &tmp).unwrap();
    fs::rename(tmp, &link).unwrap();
    assert_eq!(hub.refresh(), 2);
    assert_eq!(
        hub.resolve("editor").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        hub.call("editor", &req("save")).error.unwrap().code,
        ErrorCode::InvalidRequest
    );
    assert_eq!(
        hub.select_for_workspace("editor", "/b")
            .unwrap()
            .endpoint
            .socket_path,
        link
    );
    drop(a);
    assert_eq!(hub.refresh(), 1);
    assert_eq!(
        hub.call("editor", &req("ping")).data,
        Some(json!(["/b", null]))
    );
}

#[test]
fn explicit_pins_keep_separate_credentials_and_names() {
    let d = Temp::new();
    let link = d.0.join("current.sock");
    let _service = service(&d.socket(), "/a", Arc::default());
    symlink(d.socket(), &link).unwrap();
    let hub = Hub::new().with_pinned_only();
    assert!(hub.register_socket("editor", d.socket()));
    assert!(hub.register_socket("editor", link.clone()));
    assert_eq!(hub.socket_for("editor"), Some(link.clone()));
    assert_eq!(hub.refresh(), 1);
    assert!(hub.register_socket_with_token("editor", d.socket(), "one"));
    assert!(hub.register_socket_with_token("editor", link.clone(), "one"));
    assert_eq!(hub.socket_for("editor"), Some(link.clone()));
    assert_eq!(hub.refresh(), 1);
    assert!(hub.register_socket_with_token("editor", link.clone(), "two"));
    assert_eq!(hub.refresh(), 2);
    assert_eq!(
        hub.resolve("editor").unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    for svc in hub.services() {
        let token = if svc.endpoint.socket_path == link {
            "two"
        } else {
            "one"
        };
        assert_eq!(
            hub.call(&svc.id, &req("ping")).data,
            Some(json!(["/a", token]))
        );
    }
    assert!(hub.clear_socket_token(&link));
    assert!(hub.clear_socket_token(&d.socket()));
    assert!(hub.register_socket("preview", link));
    assert_eq!(hub.refresh(), 2);
    assert!(hub.resolve("editor").is_ok());
    assert!(hub.resolve("preview").is_ok());
}

#[test]
fn a_token_bound_to_the_discovered_path_stays_on_that_route() {
    let d = Temp::new();
    let real = d.0.join(format!("editor-{}.sock", std::process::id()));
    let link = d.0.join("alias.sock");
    let _service = service(&real, "/a", Arc::default());
    symlink(&real, &link).unwrap();
    let hub = Hub::new();
    hub.set_socket_token(real.clone(), "real");
    assert_eq!(hub.refresh_in(&d.0), 1);
    assert!(hub.register_socket_with_token("editor", link.clone(), "alias"));
    assert!(hub.resolve("editor").is_err());
    assert_eq!(hub.refresh(), 2);
    for service in hub.services() {
        let expected = if service.endpoint.socket_path == real {
            "real"
        } else {
            "alias"
        };
        assert_eq!(
            hub.call(&service.id, &req("ping")).data,
            Some(json!(["/a", expected]))
        );
    }
    hub.set_socket_token(real, "alias");
    assert_eq!(hub.refresh(), 1);
    assert_eq!(hub.socket_for("editor"), Some(link));
}

#[cfg(target_os = "linux")]
#[test]
fn discovery_does_not_hide_a_credentialed_hard_link() {
    let d = Temp::new();
    let real = d.0.join("editor.sock");
    let link = d.0.join(format!("editor-{}.sock", std::process::id()));
    let _service = service(&real, "/a", Arc::default());
    fs::hard_link(&real, &link).unwrap();
    let hub = Hub::new();
    assert_eq!(hub.refresh_in(&d.0), 1);
    hub.set_socket_token(link.clone(), "other");
    assert_eq!(hub.refresh(), 2);
    assert!(hub.resolve("editor").is_err());
    assert!(hub.register_socket("editor", link.clone()));
    assert_eq!(hub.socket_for("editor"), Some(link.clone()));
    assert_eq!(hub.refresh(), 1);
    assert_eq!(hub.socket_for("editor"), Some(link));
    hub.set_socket_token(real, "other");
    assert_eq!(hub.refresh(), 1);
    assert_eq!(
        hub.call("editor", &req("ping")).data,
        Some(json!(["/a", "other"]))
    );
}

#[test]
fn two_aliases_for_different_listeners_in_one_process_stay_addressable() {
    let d = Temp::new();
    let pid = std::process::id();
    let hub = Hub::new();
    let endpoints = ["left", "right"].map(|name| {
        let path = d.0.join(format!("{name}-{pid}.sock"));
        let alias = d.0.join(format!("{name}.sock"));
        let server = service(&path, name, Arc::default());
        symlink(&path, &alias).unwrap();
        assert!(hub.register_socket_with_token("editor", alias.clone(), name));
        (name, alias, server)
    });
    let before = hub
        .services()
        .into_iter()
        .map(|s| (s.endpoint.socket_path, s.id))
        .collect::<std::collections::HashMap<_, _>>();
    assert_eq!(before.len(), 2);
    assert_ne!(before[&endpoints[0].1], before[&endpoints[1].1]);
    for _ in 0..2 {
        assert_eq!(hub.refresh_in(&d.0), 2);
        let candidates = hub.resolve("editor").unwrap_err();
        assert_eq!(candidates.kind(), ErrorKind::InvalidInput);
        assert!(hub.resolve(&format!("editor@{pid}")).is_err());
        for (name, alias, _) in &endpoints {
            let id = &before[alias];
            assert!(candidates.to_string().contains(id));
            let route = hub.resolve(id).unwrap();
            assert_eq!(route.endpoint.pid, Some(pid));
            assert_eq!(&route.endpoint.socket_path, alias);
            assert_eq!(
                hub.call(&route.id, &req("ping")).data,
                Some(json!([name, name]))
            );
            assert_eq!(
                hub.select_for_workspace("editor", name).unwrap().id,
                route.id
            );
        }
    }
    let hub = hub.with_pinned_only();
    assert_eq!(hub.refresh(), 2);
    for (path, id) in before {
        assert_eq!(hub.socket_for(&id), Some(path));
    }
}

#[test]
fn generated_ids_cannot_shadow_literal_or_ambiguous_names() {
    let d = Temp::new();
    let pid = std::process::id();
    let real = d.0.join(format!("editor-{pid}.sock"));
    let other = d.0.join("other");
    let _a = service(&real, "real", Arc::default());
    let _b = service(&other, "other", Arc::default());
    let hub = Hub::new();
    assert!(hub.register_socket("editor", other.clone()));
    assert_eq!(hub.refresh_in(&d.0), 2);
    let pid_id = format!("editor@{pid}");
    assert_eq!(hub.socket_for(&pid_id), Some(real.clone()));
    let path_id = hub.select_for_workspace("editor", "other").unwrap().id;
    let mut listeners = Vec::new();
    for (name, label) in [(&pid_id, "literal"), (&path_id, "one"), (&path_id, "two")] {
        let path = d.0.join(label);
        listeners.push(service(&path, label, Arc::default()));
        assert!(hub.register_socket(name, path));
    }
    for _ in 0..2 {
        assert_eq!(
            hub.call(&pid_id, &req("ping")).data,
            Some(json!(["literal", null]))
        );
        for name in ["editor", &path_id] {
            assert_eq!(
                hub.resolve(name).unwrap_err().kind(),
                ErrorKind::InvalidInput
            );
        }
        for route in hub.services() {
            assert_eq!(hub.socket_for(&route.id), Some(route.endpoint.socket_path));
            assert_eq!(
                hub.call(&route.id, &req("ping")).data,
                Some(json!([route.manifest.workspace, null]))
            );
        }
        assert_eq!(hub.refresh(), 5);
    }
}

#[cfg(feature = "mcp-bridge")]
#[test]
fn mcp_can_call_every_id_listed_for_one_pid() {
    use serde_json::Value;
    let d = Temp::new();
    let pid = std::process::id();
    // Both names encode the same PID, even without registering aliases.
    let _a = service(&d.0.join(format!("editor-{pid}.sock")), "a", Arc::default());
    let _b = service(
        &d.0.join(format!("editor-0{pid}.sock")),
        "b",
        Arc::default(),
    );
    let mut hub = Hub::new();
    assert_eq!(hub.refresh_in(&d.0), 2);
    let mut call = |service: &str, op: &str| -> Value {
        let line = json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"tieline_read","arguments":{"service":service,"op":op}}});
        let reply =
            mcp_bridge::handle_mcp_line(&mut hub, &line.to_string(), |_, _, _| Ok(())).unwrap();
        let reply: Value = serde_json::from_str(&reply).unwrap();
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let list = call("hub", "list");
    let rows = list["services"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0]["id"], rows[1]["id"]);
    assert_eq!(call("editor", "ping")["error"]["code"], "invalid_request");
    for row in rows {
        assert_eq!(row["pid"], pid);
        let reply = call(row["id"].as_str().unwrap(), "ping");
        assert_eq!(reply["data"], json!([row["workspace"], null]));
    }
}
