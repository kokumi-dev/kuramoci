use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use crate::support::{Kuramoci, TIMEOUT, sha256};

const SERVED: u64 = 256;
/// Fewer than the listen backlog of 128, so that every one is queued.
const WAITING: u64 = 64;
/// hyper doubles its read buffer as headers arrive, so a connection can hold
/// twice the 64 KiB header limit, plus its task and socket state.
const PER_CONNECTION_KIB: u64 = 2 * 64 + 16;
/// The runtime and the allocator.
const FIXED_KIB: u64 = 4 * 1024;

/// Kuramoci gathers small frames of a body into batches of this size, `BATCH`
/// in `src/storage/uploads.rs`.
const BATCH: usize = 128 * 1024;
/// hyper's default `max_buf_size`: the most it reserves in its read buffer for
/// one read. A read fills whatever room the buffer has, which can be more.
const MAX_BUF_SIZE: usize = 8 * 1024 + 100 * 4 * 1024;
/// A body of small frames holds at most a batch. Its connection holds hyper's
/// read buffer, which can grow to twice `MAX_BUF_SIZE` as it doubles, and its
/// task and socket state.
const PER_BODY_KIB: u64 = ((BATCH + 2 * MAX_BUF_SIZE) / 1024) as u64 + 16;
/// Enough that what the bodies hold outweighs `FIXED_KIB`.
const BODIES: u64 = 16;

/// Clients that send headers just under the limit and never finish them make
/// `kuramoci` hold the most memory it can for headers. That memory grows with
/// the connections it serves, and not with those over `--max-connections`,
/// which wait unread in the listen backlog.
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

/// Each chunk arrives as a frame of its own. The body stays just under a
/// batch, so that none of it is written.
#[test]
fn memory_is_bounded_by_the_batch_for_one_byte_chunks() {
    assert_bodies_are_bounded(b"1\r\na\r\n", BATCH - 1);
}

/// hyper accepts any number of leading zeros in a chunk size. Most chunks
/// whose size takes more than `MAX_BUF_SIZE` bytes arrive in a read buffer of
/// their own, which their frame keeps alive.
#[test]
fn memory_is_bounded_by_the_batch_for_zero_padded_chunk_sizes() {
    let chunk = ["0".repeat(MAX_BUF_SIZE), "1\r\na\r\n".to_owned()].concat();
    assert_bodies_are_bounded(chunk.as_bytes(), 32);
}

/// `BODIES` clients push a blob, each with a body of `count` times `chunk`
/// that never ends.
fn assert_bodies_are_bounded(chunk: &[u8], count: usize) {
    // The bodies are sent one after another: the first stay idle while the rest are sent.
    let kuramoci = Kuramoci::start(&["--body-timeout", "300"]);
    let idle = rss_kib(&kuramoci);
    let head = format!(
        "POST /v2/a/blobs/uploads/?digest={} HTTP/1.1\r\nHost: kuramoci\r\n\
         Transfer-Encoding: chunked\r\n\r\n",
        sha256(b"")
    );
    let mut streams: Vec<TcpStream> = (0..BODIES)
        .map(|_| {
            let mut stream = kuramoci.connect();
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("set the write timeout");
            stream.write_all(head.as_bytes()).expect("send the head");
            stream
                .write_all(&chunk.repeat(count - 1))
                .expect("send all chunks but the last");
            stream
        })
        .collect();
    // hyper reads from a connection only once it has parsed all it read
    // before and the request has taken the last frame from hyper's body
    // channel, which holds one. So once the last chunk is read, the request
    // has taken every chunk before it.
    wait_until_read(&kuramoci, BODIES, 0);
    for stream in &mut streams {
        stream.write_all(chunk).expect("send the last chunk");
    }
    wait_until_read(&kuramoci, BODIES, 0);
    let used = rss_kib(&kuramoci).saturating_sub(idle);
    let budget = BODIES * PER_BODY_KIB + FIXED_KIB;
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

/// Waits until `kuramoci` has read everything sent on `read` connections, and
/// `unread` connections still hold bytes that it has not read. Fails once the
/// bytes sent but not yet read have not fallen for `TIMEOUT`: a large load
/// takes longer on a slow machine. Only a new low counts, so bytes counted
/// twice for a moment do not delay the failure.
fn wait_until_read(kuramoci: &Kuramoci, read: u64, unread: u64) {
    let mut least_pending = u64::MAX;
    let mut deadline = Instant::now() + TIMEOUT;
    loop {
        let (counts, pending) = unread_bytes(kuramoci.addr().port());
        if counts == (read, unread) {
            return;
        }
        if pending < least_pending {
            least_pending = pending;
            deadline = Instant::now() + TIMEOUT;
        }
        assert!(
            Instant::now() < deadline,
            "(read, unread) connections: {counts:?}, expected {:?}",
            (read, unread)
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// Counts the established IPv4 connections to `port` that hold no bytes
/// `kuramoci` has not read and those that do, from /proc/net/tcp, and adds up
/// those bytes. They wait in the send queue of the client's end and in the
/// receive queue of its end, which holds them also while the connection waits
/// in the listen backlog. A send queue also counts bytes sent but not
/// acknowledged yet, which a receive queue may hold too.
fn unread_bytes(port: u16) -> ((u64, u64), u64) {
    const ESTABLISHED: &str = "01";
    let port = u64::from(port);
    let table = fs::read_to_string("/proc/net/tcp").expect("read /proc/net/tcp");
    // By the port of the client's end.
    let (mut received, mut unsent) = (HashMap::new(), HashMap::new());
    for line in table.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let [_, local, remote, state, queues, ..] = fields[..] else {
            continue;
        };
        if state != ESTABLISHED {
            continue;
        }
        let (send_queue, receive_queue) = queues.split_once(':').expect("tx_queue:rx_queue");
        if hex(local) == port {
            received.insert(hex(remote), hex(receive_queue));
        } else if hex(remote) == port {
            unsent.insert(hex(local), hex(send_queue));
        }
    }
    let mut counts = (0, 0);
    for (client, receive_queue) in &received {
        match receive_queue + unsent.get(client).unwrap_or(&0) {
            0 => counts.0 += 1,
            _ => counts.1 += 1,
        }
    }
    let total = received.values().chain(unsent.values()).sum();
    (counts, total)
}

/// A number in /proc/net/tcp, written in hex. Of an address, the port after
/// its `:`.
fn hex(field: &str) -> u64 {
    let digits = field.rsplit(':').next().unwrap_or(field);
    u64::from_str_radix(digits, 16).expect("a number in hex")
}
