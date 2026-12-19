//! Optional Linux diagnostics for sampled echo calls. Only the benchmark
//! exposes its server worker's thread ID. No production protocol changes.
use std::{fs::File, os::unix::fs::FileExt, time::Instant};

use super::*;

fn waiting_ns(file: &File) -> u64 {
    let mut buffer = [0; 128];
    let len = file.read_at(&mut buffer, 0).expect("read Linux schedstat");
    std::str::from_utf8(&buffer[..len])
        .unwrap()
        .split_ascii_whitespace()
        .nth(1)
        .expect("missing run queue counter")
        .parse()
        .unwrap()
}

#[derive(Default)]
struct Sample {
    rpc: u64,
    client: u64,
    server: u64,
    overhead: u64,
}

pub(super) struct Probe {
    client: File,
    server: File,
    start: Instant,
    before: [u64; 2],
    worst: Sample,
    count: usize,
    slow: usize,
    delayed: usize,
    uncertain: usize,
}

impl Probe {
    pub(super) fn open(session: &mut tieline::Session) -> Self {
        let reply = session
            .call(&Request::new("bench.thread", json!({})))
            .unwrap();
        let data = reply.data.unwrap();
        let pid = data["pid"].as_u64().unwrap();
        let tid = data["tid"].as_u64().unwrap();
        Self {
            client: File::open("/proc/thread-self/schedstat").unwrap(),
            server: File::open(format!("/proc/{pid}/task/{tid}/schedstat")).unwrap(),
            start: Instant::now(),
            before: [0; 2],
            worst: Sample::default(),
            count: 0,
            slow: 0,
            delayed: 0,
            uncertain: 0,
        }
    }

    pub(super) fn start(&mut self) {
        self.start = Instant::now();
        self.before = [waiting_ns(&self.client), waiting_ns(&self.server)];
    }

    pub(super) fn finish(&mut self, rpc: u64) {
        self.count += 1;
        if rpc < 5_000_000 && rpc <= self.worst.rpc {
            return;
        }
        let client = waiting_ns(&self.client).saturating_sub(self.before[0]);
        let server = waiting_ns(&self.server).saturating_sub(self.before[1]);
        let overhead = (self.start.elapsed().as_nanos() as u64).saturating_sub(rpc);
        if rpc >= 5_000_000 {
            self.slow += 1;
            // Do not attribute a delay in the measurement itself to the call.
            // Client and server waits may overlap, so never add them.
            if overhead > 100_000 {
                self.uncertain += 1;
            } else if client.max(server).saturating_sub(overhead) >= rpc / 2 {
                self.delayed += 1;
            }
        }
        if rpc > self.worst.rpc {
            self.worst = Sample {
                rpc,
                client,
                server,
                overhead,
            };
        }
    }

    pub(super) fn report(&self, index: usize) {
        let s = &self.worst;
        eprintln!(
            "{}",
            json!({"worker":index,"samples":self.count,"at_least_5ms":self.slow,
            "scheduler_majority":self.delayed,"uncertain":self.uncertain,
            "worst_ns":s.rpc,"client_queue_ns":s.client,"server_queue_ns":s.server,"probe_ns":s.overhead})
        );
    }
}
