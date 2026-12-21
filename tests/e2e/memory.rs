use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use crate::support::{
    CONFIG, Kuramoci, LARGEST_MANIFEST, LAYER, OCI_MANIFEST, TIMEOUT, command, descriptor, header,
    hold_free_space, push_blob, put, sha256,
};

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
/// A body holds at most a batch and the frame being written, a part of
/// hyper's read buffer. Its connection holds that buffer, which can grow to
/// twice `MAX_BUF_SIZE` as it doubles, and its task and socket state.
const PER_BODY_KIB: u64 = ((BATCH + 2 * MAX_BUF_SIZE) / 1024) as u64 + 16;
/// Enough that what the bodies hold outweighs `FIXED_KIB`.
const BODIES: u64 = 16;

/// Manifest pushes that hold a manifest in memory at once, `IN_MEMORY` in
/// `src/storage/manifests.rs`.
const MANIFESTS_IN_MEMORY: u64 = 2;
const MANIFEST_KIB: u64 = (LARGEST_MANIFEST / 1024) as u64;
/// Parsing a referrer whose annotations fill it holds its content and up to
/// four copies of the annotations at once. `serde_json` copies a string with
/// an escape into a buffer, which it keeps until it has parsed the manifest,
/// and makes a string of that. Kuramoci writes the string as JSON and adds
/// that to the JSON of all annotations.
const PARSING_KIB: u64 = 5 * MANIFEST_KIB;
/// Storing it holds its content, the descriptor that lists it, which copies
/// the annotations, SQLite's copies of both, and the record built of them.
const STORING_KIB: u64 = 6 * MANIFEST_KIB;
/// The database stores one manifest at a time, so one push in memory stores
/// while the others parse at most.
const MANIFESTS_KIB: u64 = STORING_KIB + (MANIFESTS_IN_MEMORY - 1) * PARSING_KIB;
/// With one arena, glibc takes blocks of a manifest's size from its heap once
/// it has freed one, and the gaps that freed blocks leave do not always fit
/// the next ones. Allowed as much again as the pushes in memory hold.
const ALLOCATOR_KIB: u64 = MANIFESTS_KIB;
/// The page cache of the connection that writes, `cache_size` in
/// `src/storage/database.rs`.
const SQLITE_CACHE_KIB: u64 = 2000;
/// Concurrent manifest pushes. Enough that without the bound, the pushes that
/// wait for the database, each holding its content and its descriptor, would
/// hold more than the budget.
const PUSHES: u64 = 8 * MANIFESTS_IN_MEMORY;
/// So that memory the allocator keeps instead of reusing adds up.
const ROUNDS: usize = 4;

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

/// Rounds of `PUSHES` concurrent pushes of referrers that an annotation fills,
/// the part of a manifest that a push copies most. The peak of `kuramoci`
/// grows with the pushes that hold a manifest in memory, not with those that
/// wait for them. The peak after the last round also bounds the memory
/// resident then, and memory that is not reused from round to round adds up
/// in it.
///
/// Tests run glibc builds. Without `MALLOC_ARENA_MAX=1`, glibc's arenas keep
/// blocks of every round, as `IN_MEMORY` in `src/storage/manifests.rs`
/// explains.
#[test]
fn memory_is_bounded_by_the_manifest_pushes_in_memory() {
    let _free_space = hold_free_space();
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let mut command = command();
    command
        .arg("--data-dir")
        .arg(data_dir.path())
        .env("MALLOC_ARENA_MAX", "1");
    let kuramoci = Kuramoci::spawn(command);
    push_blob(&kuramoci, "a", REFERRER_CONFIG);
    push_blob(&kuramoci, "a", REFERRER_LAYER);
    let idle = rss_kib(&kuramoci);
    for round in 0..ROUNDS {
        push_large_referrers(&kuramoci, round);
    }

    let peak = status_kib(&kuramoci, "VmHWM").saturating_sub(idle);
    let budget =
        MANIFESTS_KIB + ALLOCATOR_KIB + SQLITE_CACHE_KIB + PUSHES * PER_BODY_KIB + FIXED_KIB;
    assert!(peak <= budget, "peaks at {peak} KiB, budget {budget} KiB");
}

const REFERRER_CONFIG: &[u8] = b"{}";
const REFERRER_LAYER: &[u8] = b"layer";
const SUBJECT: &[u8] = b"subject";

/// Pushes `PUSHES` referrers at once, each new to `kuramoci`, so that it
/// stores each. By digest, so that it accepts one only if all of it arrived.
fn push_large_referrers(kuramoci: &Kuramoci, round: usize) {
    thread::scope(|scope| {
        for push in 0..PUSHES {
            scope.spawn(move || {
                let manifest = large_referrer(&format!("{round}.{push}"));
                let digest = sha256(&manifest);
                let put = put(kuramoci, "a", &digest, Some(OCI_MANIFEST), &manifest);
                assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
                assert_eq!(header(&put, "oci-subject"), sha256(SUBJECT));
            });
        }
    });
}

/// A referrer of `LARGEST_MANIFEST` bytes, nearly all of them in an
/// annotation that starts with `seed`. It ends with an escape, so that
/// `serde_json` copies it.
fn large_referrer(seed: &str) -> Vec<u8> {
    let start = format!(
        r#"{{"schemaVersion":2,"mediaType":"{OCI_MANIFEST}","config":{},"layers":[{}],"subject":{},"annotations":{{"pad":"{seed}"#,
        descriptor(CONFIG, REFERRER_CONFIG),
        descriptor(LAYER, REFERRER_LAYER),
        descriptor(OCI_MANIFEST, SUBJECT),
    );
    let end = r#"\""}}"#;
    let pad = "a".repeat(LARGEST_MANIFEST - start.len() - end.len());
    [start.as_bytes(), pad.as_bytes(), end.as_bytes()].concat()
}

/// The resident set size of `kuramoci`.
fn rss_kib(kuramoci: &Kuramoci) -> u64 {
    status_kib(kuramoci, "VmRSS")
}

/// A field of the status of `kuramoci` that /proc gives in kB.
fn status_kib(kuramoci: &Kuramoci, field: &str) -> u64 {
    let status = fs::read_to_string(format!("/proc/{}/status", kuramoci.pid()))
        .expect("read the status of kuramoci");
    status
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .and_then(|value| value.trim().strip_suffix(" kB")?.parse().ok())
        .unwrap_or_else(|| panic!("{field} in kB"))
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
