use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use crate::support::{
    Kuramoci, OCI_MANIFEST, OK, TIMEOUT, get_v2, push_blob, push_image, put, read_head,
    read_status_line, read_until_closed, send_get_v2,
};

const PARTIAL_REQUEST: &[u8] = b"GET /v2/ HTTP/1.1\r\nHost: kuramoci\r\n";

/// A connection is closed without a response if it does not send complete
/// request headers in time: right after connecting, part way through, or
/// after a previous request.
#[test]
fn closes_connections_without_headers_in_time() {
    let kuramoci = Kuramoci::start(&["--header-timeout", "1"]);
    let mut silent = kuramoci.connect();
    let mut partial = kuramoci.connect();
    partial
        .write_all(PARTIAL_REQUEST)
        .expect("send a partial request");
    let mut idle = kuramoci.connect();
    assert_eq!(get_v2(&mut idle), OK);

    for stream in [&mut silent, &mut partial, &mut idle] {
        assert_eq!(read_until_closed(stream), b"");
    }
}

#[test]
fn rejects_headers_over_64_kib() {
    let kuramoci = Kuramoci::start(&[]);
    let mut stream = kuramoci.connect();
    let value = "a".repeat(64 * 1024);
    write!(
        stream,
        "GET /v2/ HTTP/1.1\r\nHost: kuramoci\r\nX-Large: {value}\r\n\r\n"
    )
    .expect("send the request");
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 431 Request Header Fields Too Large");
}

/// A connection over `--max-connections` is served once another one closes.
#[test]
fn serves_connections_over_the_limit_after_another_closes() {
    let kuramoci = Kuramoci::start(&["--max-connections", "1"]);
    let mut first = kuramoci.connect();
    assert_eq!(get_v2(&mut first), OK);

    let mut second = kuramoci.connect();
    send_get_v2(&mut second);
    second
        .set_read_timeout(Some(Duration::from_millis(500)))
        .expect("set the read timeout");
    let err = read_status_line(&mut second).expect_err("served over the limit");
    assert!(
        matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut),
        "{err}"
    );

    drop(first);
    second
        .set_read_timeout(Some(TIMEOUT))
        .expect("set the read timeout");
    assert_eq!(
        read_status_line(&mut second).expect("read the response"),
        OK
    );
}

/// Idle connections do not delay the exit.
#[test]
fn exits_on_sigterm() {
    let mut kuramoci = Kuramoci::start(&[]);
    let mut idle = kuramoci.connect();
    assert_eq!(get_v2(&mut idle), OK);
    kuramoci.terminate();
    let status = kuramoci.wait();
    assert!(status.success(), "{status}");
}

#[test]
fn finishes_a_started_request_after_sigterm() {
    let mut kuramoci = Kuramoci::start(&[]);
    let mut stream = kuramoci.connect();
    stream
        .write_all(PARTIAL_REQUEST)
        .expect("send a partial request");
    kuramoci.wait_until_accepted();
    kuramoci.terminate();
    kuramoci.wait_until_refusing();

    stream.write_all(b"\r\n").expect("finish the request");
    assert_eq!(
        read_status_line(&mut stream).expect("read the response"),
        OK
    );
    assert_eq!(read_until_closed(&mut stream), b"");
    let status = kuramoci.wait();
    assert!(status.success(), "{status}");
}

#[test]
fn a_second_sigterm_exits_without_waiting() {
    let mut kuramoci = Kuramoci::start(&[]);
    let mut stream = kuramoci.connect();
    stream
        .write_all(PARTIAL_REQUEST)
        .expect("send a partial request");
    kuramoci.wait_until_accepted();
    kuramoci.terminate();
    kuramoci.wait_until_refusing();

    kuramoci.terminate();
    assert_eq!(kuramoci.wait().code(), Some(1));
}

/// Pulls on one connection. A new connection on Linux starts in quick-ACK
/// mode, so its first pull can be fast even with Nagle's algorithm on.
const PULLS: usize = 20;

/// Half of 40 ms, the default minimum delay of an acknowledgement on Linux.
const MEDIAN_BOUND: Duration = Duration::from_millis(20);

/// A blob or manifest pull writes its headers and then its body. On a
/// kept-alive connection the client may delay its acknowledgement of the
/// headers, and with Nagle's algorithm the body would wait for it. The client
/// here is a plain `TcpStream`, which sets neither `TCP_NODELAY` nor
/// `TCP_QUICKACK`. The median pull must take less than half the shortest
/// delay: a pull that waits takes longer, and a busy machine that slows a few
/// pulls does not move the median.
#[test]
fn answers_pulls_on_a_kept_alive_connection_without_delay() {
    let kuramoci = Kuramoci::start(&[]);
    let blob: &[u8] = b"layer";
    let digest = push_blob(&kuramoci, "a", blob);
    let manifest = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &manifest);
    assert_eq!(put.status(), 201);

    for (path, body) in [
        (format!("/v2/a/blobs/{digest}"), blob),
        ("/v2/a/manifests/latest".to_owned(), manifest.as_slice()),
    ] {
        let mut stream = kuramoci.connect();
        let mut times: Vec<Duration> = (0..PULLS)
            .map(|_| timed_get(&mut stream, &path, body))
            .collect();
        times.sort_unstable();
        let median = times[PULLS / 2];
        assert!(median < MEDIAN_BOUND, "GET {path} took {times:?}");
    }
}

/// Sends `GET path` in a single write, so that Nagle's algorithm on the
/// client cannot hold back part of it, and returns how long the response,
/// whose body must be `body`, took to arrive.
fn timed_get(stream: &mut TcpStream, path: &str, body: &[u8]) -> Duration {
    let request = format!("GET {path} HTTP/1.1\r\nHost: kuramoci\r\n\r\n");
    let start = Instant::now();
    stream
        .write_all(request.as_bytes())
        .expect("send the request");
    let head = read_head(stream).expect("read the head");
    assert!(head.starts_with(OK), "GET {path}: {head}");
    let mut received = vec![0; body.len()];
    stream.read_exact(&mut received).expect("read the body");
    let time = start.elapsed();
    assert!(received == body, "GET {path}");
    time
}
