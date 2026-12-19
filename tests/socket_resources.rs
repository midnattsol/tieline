//! Run in a separate test process so concurrent tests cannot change the count.
#![cfg(target_os = "linux")]

use serde_json::json;
use tieline::{Client, Request, Response, Server, ServerConfig};

fn sockets() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| {
            target
                .as_os_str()
                .as_encoded_bytes()
                .starts_with(b"socket:[")
        })
        .count()
}

#[test]
fn one_descriptor_per_endpoint() {
    let dir = std::env::temp_dir().join(format!("tl-fd-{}", std::process::id()));
    let path = dir.join("socket");
    let server = Server::bind(ServerConfig::new(&path), |req| Response::ok(req.params)).unwrap();
    let base = sockets();
    let mut session = Client::new(&path).connect_session().unwrap();
    for i in 0..3 {
        let reply = session.call(&Request::new("echo", json!({"i":i}))).unwrap();
        assert_eq!(reply.data.unwrap()["i"], i);
        assert_eq!(sockets(), base + 2);
    }
    drop(session);
    drop(server);
    std::fs::remove_dir(dir).unwrap();
}
