//! Run with cargo bench --features agents --bench ipc. No external services.
#[cfg(not(unix))]
fn main() {}

#[cfg(unix)]
fn main() {
    // cargo test --all-targets also launches harness-free benches.
    if std::env::args().any(|arg| arg == "--bench") {
        unix::run();
    }
}

#[cfg(unix)]
mod unix {
    use serde_json::{Value, json};
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        hint::black_box,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed},
        time::Instant,
    };
    use tieline::{
        Client, EventBus, OpEffect, OpSpec, Request, Response, Server, ServerConfig, agents,
        read_batch,
    };

    struct Meter;
    #[global_allocator]
    static ALLOCATOR: Meter = Meter;
    static COUNTING: AtomicBool = AtomicBool::new(false);
    static ALLOCS: AtomicUsize = AtomicUsize::new(0);
    static BYTES: AtomicUsize = AtomicUsize::new(0);

    fn record(size: usize) {
        if COUNTING.load(Relaxed) {
            ALLOCS.fetch_add(1, Relaxed);
            BYTES.fetch_add(size, Relaxed);
        }
    }

    // Forward allocations unchanged to System. Count requested sizes in a
    // separate pass so atomic updates stay out of latency samples.
    unsafe impl GlobalAlloc for Meter {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            record(l.size());
            unsafe { System.alloc(l) }
        }
        unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
            record(l.size());
            unsafe { System.alloc_zeroed(l) }
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            record(n);
            unsafe { System.realloc(p, l, n) }
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) }
        }
    }
    fn cpu_us() -> f64 {
        // getrusage initializes both timeval fields on success.
        let mut usage = std::mem::MaybeUninit::uninit();
        assert_eq!(
            unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) },
            0
        );
        let usage = unsafe { usage.assume_init() };
        [usage.ru_utime, usage.ru_stime]
            .iter()
            .map(|t| t.tv_sec as f64 * 1_000_000. + t.tv_usec as f64)
            .sum()
    }
    fn measure(name: &str, n: usize, mut op: impl FnMut()) {
        for _ in 0..100 {
            op()
        }
        let mut samples = Vec::with_capacity(n);
        let cpu = cpu_us();
        let start = Instant::now();
        for _ in 0..n {
            let at = Instant::now();
            op();
            samples.push(at.elapsed().as_nanos());
        }
        let rate = n as f64 / start.elapsed().as_secs_f64();
        let cost = (cpu_us() - cpu) / n as f64;
        samples.sort_unstable();
        ALLOCS.store(0, Relaxed);
        BYTES.store(0, Relaxed);
        COUNTING.store(true, Relaxed);
        for _ in 0..100 {
            op()
        }
        COUNTING.store(false, Relaxed);
        let pct = |p| samples[(n * p / 100usize) - 1] as f64 / 1000.;
        println!(
            "{}",
            json!({"case":name,"samples":n,"ops_s":rate.round(),"cpu_us":cost,
            "allocs":ALLOCS.load(Relaxed) as f64/100.,"bytes":BYTES.load(Relaxed)/100,
            "p50_us":pct(50),"p95_us":pct(95),"p99_us":pct(99)})
        );
    }

    pub(super) fn run() {
        let dir = std::env::temp_dir().join(format!("tl-ipc-{}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("bench.sock");
        let text = "aé\n\t\"".repeat(256);
        let req = Request::new(
            "batch",
            json!({"requests":vec![json!({"op":"read","params":{"id":1}});16]}),
        );
        let allowed = [OpSpec {
            op: "read".into(),
            usage: String::new(),
            summary: String::new(),
            requires_write: false,
            effect: OpEffect::ReadOnly,
            idempotent: true,
            params_schema: None,
        }];
        let value = json!({"text":text,"status":"ok"});
        measure("batch16", 3000, || {
            let reply = read_batch(&req, &allowed, 131072, |_| Response::ok(value.clone()));
            assert!(reply.ok);
            black_box(serde_json::to_vec(&reply).unwrap());
        });
        {
            let bus = EventBus::with_history(32);
            let _server = Server::bind(ServerConfig::new(&path).with_event_bus(bus.clone()), |r| {
                Response::ok(r.params)
            })
            .unwrap();
            let client = Client::new(&path);
            let mut session = client.connect_session().unwrap();
            for size in [32, 16384] {
                let req = Request::new("echo", json!({"data":"a".repeat(size)}));
                measure(&format!("echo_{size}"), 3000, || {
                    assert!(session.call(&req).unwrap().ok)
                });
            }
            drop(session);
            let mut readers = vec![];
            let payload = Value::String("x".repeat(8192));
            for count in [1, 8] {
                while readers.len() < count {
                    let mut reader = client.connect_session().unwrap();
                    reader.subscribe(&["build"]).unwrap();
                    readers.push(reader);
                }
                measure(&format!("fanout_{count}"), 1500, || {
                    assert_eq!(bus.publish("build", payload.clone()), count);
                    for r in &mut readers {
                        assert_eq!(r.read_event().unwrap().unwrap().data, payload);
                    }
                });
            }
        }
        {
            let _server = agents::bind(ServerConfig::new(&path), 32, 64, |_, _| {
                Some(agents::Identity {
                    session_id: "s".into(),
                    agent: "a".into(),
                })
            })
            .unwrap();
            let mut session = Client::new(&path).connect_session().unwrap();
            let req = Request::new(
                "agent.find",
                json!({"session_id":"s","capabilities":["x".repeat(16384)]}),
            );
            measure("coord_16k", 3000, || {
                assert!(session.call(&req).unwrap().ok)
            });
        }
        std::fs::remove_dir(&dir).unwrap();
    }
}
