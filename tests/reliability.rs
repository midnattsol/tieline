//! IPC invariants across reconnects, endpoint replacement and fragmented frames.
#![cfg(unix)]
use serde_json::json;
use std::{
    fs,
    io::{BufReader, Write},
    os::unix::{
        fs::PermissionsExt,
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
use tieline::*;
fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static N: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "tl-check-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
        Self(dir)
    }
    fn socket(&self) -> PathBuf {
        self.0.join("s.sock")
    }
    fn client(&self) -> Client {
        Client::new(self.socket()).with_timeout(ms(1000))
    }
    fn echo(&self) -> Server {
        Server::bind(ServerConfig::new(self.socket()), |r| {
            Response::ok(json!(r.op))
        })
        .unwrap()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn req(op: &str) -> Request {
    Request::new(op, json!({}))
}
#[test]
fn preserve_regular_file() {
    let d = Temp::new();
    fs::write(d.socket(), "keep").unwrap();
    let result = Server::bind(ServerConfig::new(d.socket()), |_| Response::ok(json!(0)));
    drop(result);
    assert_eq!(fs::read_to_string(d.socket()).ok().as_deref(), Some("keep"));
}
#[test]
fn preserve_parent_permissions() {
    let d = Temp::new();
    fs::set_permissions(&d.0, fs::Permissions::from_mode(0o750)).unwrap();
    let _s = d.echo();
    assert_eq!(
        fs::metadata(&d.0).unwrap().permissions().mode() & 0o777,
        0o750
    );
}
#[test]
fn reject_double_bind() {
    let d = Temp::new();
    let _s = d.echo();
    assert!(Server::bind(ServerConfig::new(d.socket()), |_| Response::ok(json!(0))).is_err());
}
#[test]
fn drop_only_unlinks_own_endpoint() {
    let d = Temp::new();
    let s = d.echo();
    fs::rename(d.socket(), d.0.join("old.sock")).unwrap();
    let _new = d.echo();
    drop(s);
    assert!(d.socket().exists());
}
#[test]
fn shutdown_stops_new_calls_on_existing_stream() {
    let d = Temp::new();
    let s = d.echo();
    let mut c = d.client().connect_session().unwrap();
    c.call(&req("first")).unwrap();
    drop(s);
    thread::sleep(ms(50));
    assert!(c.call(&req("second")).is_err());
}
fn fake(d: &Temp, parts: Vec<(&'static str, u64)>) -> thread::JoinHandle<()> {
    let l = UnixListener::bind(d.socket()).unwrap();
    thread::spawn(move || {
        let (mut c, _) = l.accept().unwrap();
        let _ = read_bounded_line(&mut BufReader::new(&c), 4096);
        for (s, n) in parts {
            thread::sleep(ms(n));
            if c.write_all(s.as_bytes()).is_err() {
                break;
            }
        }
    })
}
#[test]
fn deadline_spans_fragments() {
    let d = Temp::new();
    let h = fake(
        &d,
        vec![("{", 10), ("\"ok\"", 50), (":", 50), ("true}\n", 50)],
    );
    let start = Instant::now();
    let r = d
        .client()
        .connect_session()
        .unwrap()
        .call_with_events(&req("get"), ms(90), |_| {});
    println!("90 ms budget returned {:?} after {:?}", r, start.elapsed());
    h.join().unwrap();
    assert!(r.is_err());
}
#[test]
fn fragment_survives_idle_timeout() {
    let d = Temp::new();
    let h = fake(&d, vec![("{\"ok\":", 1), ("true}\n", 120)]);
    let r = Client::new(d.socket())
        .with_timeout(ms(50))
        .connect_session()
        .unwrap()
        .call_with_events(&req("get"), ms(500), |_| {});
    h.join().unwrap();
    assert!(r.unwrap().ok);
}
#[test]
fn skip_blank_lines() {
    let d = Temp::new();
    let h = fake(&d, vec![(" \n{\"ok\":true}\n", 0)]);
    let r = d.client().call(&req("get"));
    h.join().unwrap();
    assert!(r.unwrap().ok);
}
#[test]
fn timed_out_call_cannot_supply_next_response() {
    let d = Temp::new();
    let _s = Server::bind(ServerConfig::new(d.socket()), |r| {
        if r.op == "first" {
            thread::sleep(ms(150))
        }
        Response::ok(json!(r.op))
    })
    .unwrap();
    let mut c = d.client().connect_session().unwrap();
    assert!(c.call_with_events(&req("first"), ms(40), |_| {}).is_err());
    assert!(c.call(&req("second")).is_err());
}
#[cfg(not(target_os = "macos"))]
#[test]
fn half_close_allows_response() {
    let d = Temp::new();
    let _s = Server::bind_streaming(ServerConfig::new(d.socket()), |_, _, e| {
        Response::ok(json!({"cancelled":e.is_cancelled()}))
    })
    .unwrap();
    let mut c = UnixStream::connect(d.socket()).unwrap();
    write_frame(&mut c, &req("wait")).unwrap();
    c.shutdown(std::net::Shutdown::Write).unwrap();
    let r = read_bounded_line(&mut BufReader::new(c), 4096)
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&r).unwrap()["data"]["cancelled"],
        false
    );
}
#[test]
fn no_unterminated_write() {
    let d = Temp::new();
    let _s = d.echo();
    let mut c = UnixStream::connect(d.socket()).unwrap();
    c.write_all(b"{\"op\":\"first\"}").unwrap();
    c.shutdown(std::net::Shutdown::Write).unwrap();
    assert!(
        read_bounded_line(&mut BufReader::new(c), 4096)
            .unwrap()
            .is_none()
    );
}
fn svc(d: &Temp, ws: &'static str, protocol: &'static str) -> Server {
    Server::bind(ServerConfig::new(d.socket()), move |r| {
        if r.op == "describe" {
            let mut m = Manifest::new("editor", "1", vec![]).with_workspace(ws);
            m.protocol = protocol.into();
            Response::ok(json!(m))
        } else {
            Response::ok(json!(ws))
        }
    })
    .unwrap()
}
#[test]
fn ambiguous_target_is_not_routed() {
    let a = Temp::new();
    let b = Temp::new();
    let _a = svc(&a, "/repo", "tieline/1");
    let _b = svc(&b, "/repo/pkg", "tieline/1");
    let h = Hub::new();
    for d in [&a, &b] {
        assert!(h.register_socket("editor", d.socket()))
    }
    let r = h.call("editor", &req("save"));
    assert!(!r.ok, "{r:?}");
}
#[test]
fn exact_workspace_beats_parent() {
    let a = Temp::new();
    let b = Temp::new();
    let _a = svc(&a, "/repo", "tieline/1");
    let _b = svc(&b, "/repo/pkg", "tieline/1");
    let h = Hub::new();
    for d in [&a, &b] {
        assert!(h.register_socket("editor", d.socket()))
    }
    assert_eq!(
        h.select_for_workspace("editor", "/repo/pkg")
            .unwrap()
            .manifest
            .workspace
            .as_deref(),
        Some("/repo/pkg")
    );
}
#[test]
fn incompatible_protocol_not_registered() {
    let d = Temp::new();
    let _s = svc(&d, "/repo", "other/2");
    assert!(!Hub::new().register_socket("editor", d.socket()));
}
#[test]
fn retry_respects_total_deadline() {
    let d = Temp::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let n = calls.clone();
    let _s = Server::bind(ServerConfig::new(d.socket()), move |r| {
        match r.op.as_str() {
            "describe" => Response::ok(json!(Manifest::new("editor", "1", vec![]))),
            "ping" => {
                n.fetch_add(1, Ordering::Relaxed);
                thread::sleep(ms(300));
                Response::ok(json!(1))
            }
            _ => Response::ok(json!(0)),
        }
    })
    .unwrap();
    let h = Hub::new();
    assert!(h.register_socket("editor", d.socket()));
    assert!(h.call("editor", &req("warm")).ok);
    let start = Instant::now();
    let r = h.call_with_events("editor", &req("ping"), ms(90), |_, _, _| Ok(()), |_| {});
    println!(
        "90 ms budget, elapsed {:?}, calls {}",
        start.elapsed(),
        calls.load(Ordering::Relaxed)
    );
    assert!(!r.ok);
    assert_eq!(calls.load(Ordering::Relaxed), 1)
}
#[test]
fn cancel_at_capacity() {
    let d = Temp::new();
    let mut cfg = ServerConfig::new(d.socket());
    cfg.max_concurrent_clients = 1;
    let _s = Server::bind_streaming(cfg, |_, _, events| {
        events.send(&Event::new("ready", json!({}))).unwrap();
        let start = Instant::now();
        while !events.is_cancelled() && start.elapsed() < ms(900) {
            thread::sleep(ms(5))
        }
        Response::ok(json!(true))
    })
    .unwrap();
    let mut c = d.client().connect_session().unwrap();
    c.send_request(&req("wait").with_id(1)).unwrap();
    c.read_event().unwrap().unwrap();
    let r = d.client().cancel(1).unwrap();
    assert!(
        r.ok && r.data.as_ref().unwrap()["cancelled"] == true,
        "{r:?}"
    );
}
#[test]
fn unsubscribed_queue_does_not_mix_with_replay() {
    let d = Temp::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let (resume, go) = std::sync::mpsc::channel();
    let go = std::sync::Mutex::new(go);
    let n = AtomicUsize::new(0);
    let bus = EventBus::with_history(10)
        .with_delivery_queue(4)
        .with_event_filter(move |_, _, _| {
            if n.fetch_add(1, Ordering::SeqCst) == 1 {
                tx.send(()).unwrap();
                let _ = go.lock().unwrap().recv_timeout(ms(1000));
            }
            true
        });
    let _s = Server::bind(
        ServerConfig::new(d.socket()).with_event_bus(bus.clone()),
        |_| Response::ok(json!({})),
    )
    .unwrap();
    let mut c = d.client().connect_session().unwrap();
    let id = c.subscribe(&["old"]).unwrap();
    bus.publish("old", json!(1));
    rx.recv_timeout(ms(1000)).unwrap();
    assert_eq!(c.unsubscribe(Some(id)).unwrap(), 1);
    let sub = c.subscribe_from(&["new"], 1, None, None).unwrap();
    assert_eq!(sub.replayed, 0);
    resume.send(()).unwrap();
    thread::sleep(ms(50));
    bus.publish("new", json!(2));
    assert_eq!(c.read_event().unwrap().unwrap().event, "new");
}
#[test]
fn zero_budget_does_not_invoke_handler() {
    let d = Temp::new();
    let (tx, rx) = std::sync::mpsc::channel();
    let _s = Server::bind(ServerConfig::new(d.socket()), move |_| {
        tx.send(()).unwrap();
        Response::ok(json!(0))
    })
    .unwrap();
    let mut c = d.client().connect_session().unwrap();
    assert!(c.call_with_events(&req("save"), ms(0), |_| {}).is_err());
    assert!(rx.recv_timeout(ms(100)).is_err());
}

#[cfg(feature = "agents")]
#[path = "reliability/coordination.rs"]
mod coordination;

#[cfg(feature = "agents")]
#[path = "reliability/small_frames.rs"]
mod small_frames;

#[test]
fn endpoint_refuses_public_non_sticky_parent_and_preserves_alias_files() {
    let dir = Temp::new();
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o777)).unwrap();
    assert!(
        Server::bind(ServerConfig::new(dir.socket()), |_| Response::ok(json!(
            true
        )))
        .is_err()
    );
    fs::set_permissions(&dir.0, fs::Permissions::from_mode(0o700)).unwrap();
    let alias = dir.0.join("latest.sock");
    fs::write(&alias, "do not replace").unwrap();
    let cfg = ServerConfig::new(dir.socket()).with_latest_symlink(&alias);
    assert!(Server::bind(cfg, |_| Response::ok(json!(true))).is_err());
    assert_eq!(fs::read_to_string(alias).unwrap(), "do not replace");
    assert!(!dir.socket().exists());
}

#[test]
fn prune_preserves_live_socket_even_when_its_name_refers_to_a_dead_pid() {
    let dir = Temp::new();
    let sock = dir.0.join("other-2147483647.sock");
    let _active = UnixListener::bind(&sock).unwrap();
    assert_eq!(prune_stale_sockets_in(&dir.0), 0);
    assert!(sock.exists());
}

#[test]
fn oversized_local_request_leaves_the_session_aligned() {
    let dir = Temp::new();
    let _server = dir.echo();
    let mut client = dir
        .client()
        .with_max_line_bytes(1024)
        .connect_session()
        .unwrap();
    let big = req(&"x".repeat(1024));
    assert!(matches!(
        client.call(&big),
        Err(TransportError::FrameTooLarge(1024))
    ));
    assert_eq!(client.call(&req("next")).unwrap().data, Some(json!("next")));
}

#[cfg(target_os = "linux")]
#[test]
fn connect_deadline_includes_full_listen_backlog() {
    use std::os::fd::AsRawFd;
    let d = Temp::new();
    let listener = UnixListener::bind(d.socket()).unwrap();
    // SAFETY: the live listener owns its file descriptor. Reduce its backlog
    // to the single connection retained here, without an accepting thread.
    assert_eq!(unsafe { libc::listen(listener.as_raw_fd(), 0) }, 0);
    let _waiting = UnixStream::connect(d.socket()).unwrap();
    let start = Instant::now();
    let result = Client::new(d.socket())
        .with_timeout(ms(60))
        .connect_session();
    assert!(matches!(result,Err(TransportError::Io(e)) if e.kind()==std::io::ErrorKind::TimedOut));
    assert!(start.elapsed() < ms(900));
}

#[path = "reliability/lifecycle.rs"]
mod lifecycle;

#[path = "reliability/aliases.rs"]
mod aliases;

#[cfg(feature = "persistence")]
#[path = "reliability/startup.rs"]
mod startup;
