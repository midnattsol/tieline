mod scheduler;
mod workload;
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Command, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};
use tieline::{Client, ErrorCode, EventBus, Request, Response, Server, ServerConfig, StreamFrame};
use workload::{Worker, Workload};

fn snapshot() {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let field = |key: &str| -> u64 {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    };
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage fills the entire struct on success.
    let usage = unsafe {
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()), 0);
        usage.assume_init()
    };
    let mut stats = json!({
        "rss_kib":field("VmRSS:"),"peak_kib":field("VmHWM:"),"threads":field("Threads:"),
        "fds":std::fs::read_dir("/proc/self/fd").unwrap().count()-1,
        "voluntary":usage.ru_nvcsw,"involuntary":usage.ru_nivcsw,
        "cpu_us":([usage.ru_utime,usage.ru_stime]).iter()
          .map(|t|t.tv_sec as f64*1e6+t.tv_usec as f64).sum::<f64>(),
    });
    #[cfg(target_env = "gnu")]
    {
        // SAFETY: mallinfo2 has no arguments and returns a snapshot by value.
        let heap = unsafe { libc::mallinfo2() };
        stats["arena_kib"] = json!(heap.arena / 1024);
        stats["free_kib"] = json!(heap.fordblks / 1024);
    }
    println!("{stats}");
}

fn serve(path: &Path, n: usize) {
    let mut cfg = ServerConfig::new(path);
    cfg.max_concurrent_clients = n;
    let _server = Server::bind_streaming(cfg, workload::handler).unwrap();
    snapshot();
    for line in std::io::stdin().lock().lines() {
        line.unwrap();
        snapshot();
    }
}

#[derive(Default)]
struct Window {
    calls: Vec<u64>,
    cancels: Vec<u64>,
    late: usize,
    min_calls: Option<usize>,
}

impl Window {
    fn record(&mut self, background: bool, (mut chunk, delays): (Vec<u64>, usize)) {
        if background {
            self.cancels.append(&mut chunk);
        } else {
            self.min_calls = Some(self.min_calls.map_or(chunk.len(), |n| n.min(chunk.len())));
            self.calls.append(&mut chunk);
            self.late += delays;
        }
    }

    fn report(mut self, elapsed: Duration, before: &Value, after: &Value, n: usize) {
        let delta = |k: &str| after[k].as_f64().unwrap() - before[k].as_f64().unwrap();
        let count = self.calls.len() as f64;
        let mut row = latencies(&mut self.calls);
        row.as_object_mut().unwrap().extend([
            ("clients".into(), json!(n)),
            ("late_5ms".into(), json!(self.late)),
            ("min_calls".into(), json!(self.min_calls)),
            (
                "ops_s".into(),
                json!((count / elapsed.as_secs_f64()).round()),
            ),
            (
                "server_cpu_us_per_call".into(),
                json!(delta("cpu_us") / count),
            ),
            (
                "switches_per_call".into(),
                json!((delta("voluntary") + delta("involuntary")) / count),
            ),
            ("server".into(), after.clone()),
        ]);
        if !self.cancels.is_empty() {
            row["cancel"] = latencies(&mut self.cancels);
        }
        println!("{row}");
    }
}

fn latencies(samples: &mut [u64]) -> Value {
    samples.sort_unstable();
    let count = samples.len();
    let pct = |p: usize| samples[(count * p).div_ceil(10000) - 1] as f64 / 1000.;
    let over = |ms| count - samples.partition_point(|&t| t <= ms * 1_000_000u64);
    json!({
        "calls": count, "p50_us":pct(5000), "p95_us":pct(9500), "p99_us":pct(9900),
        "p999_us":pct(9990), "p9999_us":pct(9999), "max_us":pct(10000),
        "over_5ms":over(5),"over_10ms":over(10),"over_20ms":over(20),"over_40ms":over(40)
    })
}

fn load(path: &Path, n: usize, rounds: usize, mixed: bool, rate: usize) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .arg("--serve")
        .arg(path)
        .arg(n.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut next = || serde_json::from_str::<Value>(&lines.next().unwrap().unwrap()).unwrap();
    let base = next();
    let pattern = Workload::selected();
    let ids = !matches!(pattern, Workload::Anonymous);
    assert!(rate == 0 || (n..=1_000_000).contains(&rate));
    println!(
        "{}",
        json!({"clients":n,"rate":rate,"initial":base,"mixed":mixed,"ids":ids,"pattern":std::env::var("TL_PATTERN").unwrap_or("fixed".into())})
    );
    let mut stats = || {
        writeln!(child.stdin.as_mut().unwrap()).unwrap();
        next()
    };
    let client = Client::new(path).with_timeout(Duration::from_secs(10));
    let (results, rx) = mpsc::channel();
    let mut workers = Vec::new();
    let mut starts = Vec::new();
    let jobs = pattern.workers(n, mixed, rate);
    for index in 0..jobs {
        let mut worker = Worker::new(&client, index, n, pattern, mixed, rate);
        let (start, go) = mpsc::channel::<Instant>();
        starts.push(start);
        let out = results.clone();
        workers.push(
            thread::Builder::new()
                .stack_size(512 * 1024)
                .spawn(move || {
                    for deadline in go {
                        out.send((index, worker.sample(deadline))).unwrap();
                    }
                })
                .unwrap(),
        );
    }
    drop(results);
    // Read the rejection directly. A normal call may race the server closing the socket.
    let mut extra = client.connect_session().unwrap();
    assert!(
        matches!(extra.read_frame().unwrap(),Some(StreamFrame::Response(r))
        if r.error.as_ref().is_some_and(|e|e.code==ErrorCode::Busy))
    );
    drop(extra);
    for _ in 0..rounds {
        let before = stats();
        let at = Instant::now() + Duration::from_millis(if rate > 0 { 20 } else { 0 });
        for start in &starts {
            start.send(at + Duration::from_secs(3)).unwrap();
        }
        let mut window = Window::default();
        for _ in 0..jobs {
            let (index, chunk) = rx.recv_timeout(Duration::from_secs(15)).unwrap();
            window.record(matches!(pattern, Workload::Background) && index == 0, chunk);
        }
        let elapsed = at.elapsed();
        if rate > 0 {
            assert_eq!(window.calls.len(), 3 * rate);
        }
        window.report(elapsed, &before, &stats(), n);
    }
    drop(starts);
    for worker in workers {
        worker.join().unwrap();
    }
    let at = Instant::now();
    loop {
        let end = stats();
        if end["threads"] == base["threads"] && end["fds"] == base["fds"] {
            println!("{}", json!({"clients":n,"released":end}));
            break;
        }
        assert!(
            at.elapsed() < Duration::from_secs(5),
            "workers still active {end}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert!(client.call(&Request::new("echo", json!({}))).unwrap().ok);
    child.stdin.take();
    assert!(child.wait().unwrap().success());
}

fn pressure(path: &Path, queue: usize) {
    let bus = EventBus::with_history(16)
        .with_delivery_queue(queue)
        .with_publish_timeout(Duration::from_millis(50));
    let _server = Server::bind(ServerConfig::new(path).with_event_bus(bus.clone()), |_| {
        Response::ok(json!({}))
    })
    .unwrap();
    let client = Client::new(path).with_timeout(Duration::from_secs(2));
    let mut stalled = client.connect_session().unwrap();
    let mut healthy = client.connect_session().unwrap();
    stalled.subscribe(&["event"]).unwrap();
    healthy.subscribe(&["event"]).unwrap();
    let data = json!("z".repeat(65536));
    let mut worst = Duration::ZERO;
    let mut pruned = None;
    for seq in 1..=1000 {
        let at = Instant::now();
        bus.publish("event", data.clone());
        let event = healthy.read_event().unwrap().unwrap();
        worst = worst.max(at.elapsed());
        assert_eq!(event.seq, Some(seq));
        assert_eq!(event.data, data);
        if bus.subscriber_count() == 1 && pruned.is_none() {
            pruned = Some(seq);
        }
    }
    println!(
        "{}",
        json!({"queue":queue,"pruned_at":pruned.unwrap(),"healthy":1000,"worst_us":worst.as_micros()})
    );
}

pub(super) fn run() {
    let args: Vec<_> = std::env::args().collect();
    if args.get(1).is_some_and(|s| s == "--serve") {
        return serve(Path::new(&args[2]), args[3].parse().unwrap());
    }
    if !args.iter().any(|a| a == "--bench") {
        return;
    }
    let dir = std::env::temp_dir().join(format!("tl-load-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("load.sock");
    if let Ok(n) = std::env::var("TL_CLIENTS") {
        let rounds = std::env::var("TL_ROUNDS")
            .unwrap_or("3".into())
            .parse()
            .unwrap();
        let n = n.parse().unwrap();
        assert!((1..=1000).contains(&n) && rounds > 0);
        let rate = std::env::var("TL_RATE").map_or(0, |v| v.parse().unwrap());
        load(
            &path,
            n,
            rounds,
            std::env::var_os("TL_MIXED").is_some(),
            rate,
        );
    } else if std::env::var("TL_SWEEP").as_deref() == Ok("1") {
        for queue in [0, 4] {
            pressure(&path, queue);
        }
        for n in [tieline::DEFAULT_MAX_CONCURRENT_CLIENTS, 100, 1000] {
            load(&path, n, 3, false, 0);
        }
    } else {
        // Keep accidental local runs small. Full saturation requires explicit opt-in.
        load(&path, 4, 1, false, 100);
    }
    std::fs::remove_dir(dir).unwrap();
}
