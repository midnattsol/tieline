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
