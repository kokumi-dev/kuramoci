use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use crate::support::{Kuramoci, TIMEOUT};

const SERVED: u64 = 256;
/// Fewer than the listen backlog of 128, so that every one is queued.
const WAITING: u64 = 64;
/// hyper doubles its read buffer as headers arrive, so a connection can hold
/// twice the 64 KiB header limit, plus its task and socket state.
const PER_CONNECTION_KIB: u64 = 2 * 64 + 16;
/// The runtime and the allocator.
const FIXED_KIB: u64 = 4 * 1024;

/// Clients that send headers just under the limit and never finish them make
/// `kuramoci` hold the most memory it can for a request. That memory grows
/// with the connections it serves, and not with those over
/// `--max-connections`, which wait unread in the listen backlog.
#[test]
fn memory_is_bounded_by_the_connection_and_header_limits() {
    let kuramoci = Kuramoci::start(&["--max-connections", &SERVED.to_string()]);
    let idle = rss_kib(&kuramoci);
    let headers = format!(
        "GET /v2/ HTTP/1.1\r\nHost: kuramoci\r\nX-Large: {}\r\n",
        "a".repeat(63 * 1024)
    );
    let _streams: Vec<TcpStream> = (0..SERVED + WAITING)
        .map(|_| {
            let mut stream = kuramoci.connect();
            stream
                .write_all(headers.as_bytes())
                .expect("send partial headers");
            stream
        })
        .collect();

    wait_until_read(&kuramoci, SERVED, WAITING);
    let used = rss_kib(&kuramoci).saturating_sub(idle);
    let budget = SERVED * PER_CONNECTION_KIB + FIXED_KIB;
    assert!(used <= budget, "uses {used} KiB, budget {budget} KiB");
}

/// The resident set size of `kuramoci`.
fn rss_kib(kuramoci: &Kuramoci) -> u64 {
    let status = fs::read_to_string(format!("/proc/{}/status", kuramoci.pid()))
        .expect("read the status of kuramoci");
    status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.trim().strip_suffix(" kB")?.parse().ok())
        .expect("VmRSS in kB")
}

/// Waits until `kuramoci` has read everything from `read` connections, and
/// `unread` connections still have data that it has not read.
fn wait_until_read(kuramoci: &Kuramoci, read: u64, unread: u64) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let counts = receive_queues(kuramoci.addr().port());
        if counts == (read, unread) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "(read, unread) connections: {counts:?}, expected {:?}",
            (read, unread)
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Counts the established IPv4 connections to `port` whose receive queue is
/// empty and those whose receive queue is not, from /proc/net/tcp.
fn receive_queues(port: u16) -> (u64, u64) {
    const ESTABLISHED: &str = "01";
    let table = fs::read_to_string("/proc/net/tcp").expect("read /proc/net/tcp");
    let mut counts = (0, 0);
    for line in table.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let [_, local, _, state, queues, ..] = fields[..] else {
            continue;
        };
        let local_port = local.rsplit(':').next().map(|p| u16::from_str_radix(p, 16));
        if state != ESTABLISHED || local_port != Some(Ok(port)) {
            continue;
        }
        match queues.rsplit(':').next() {
            Some("00000000") => counts.0 += 1,
            _ => counts.1 += 1,
        }
    }
    counts
}
