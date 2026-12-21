use std::io::{self, ErrorKind, Read, Write};
use std::net::TcpStream;
use std::thread;
use std::time::{Duration, Instant};

use crate::support::{
    Kuramoci, OCI_MANIFEST, OK, TIMEOUT, error, get_v2, push_blob, push_image, put, read_head,
    read_status_line, read_until_closed, send_get_v2, send_part, sha256, start_upload,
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

/// Far more than the socket buffers of a connection hold.
const LARGE_BODY: usize = 64 * 1024 * 1024;

/// Losing an answer is a race, so each request is sent several times.
const REPEATS: usize = 5;

/// Kuramoci answers these requests before it reads their bodies. A client
/// that writes all of its body before it reads can write all of it, and then
/// reads the whole answer. If the write fails, Go's HTTP client reports that
/// instead of the answer.
#[test]
fn answers_a_client_that_sends_its_body_before_it_reads() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let requests = [
        (
            format!("PATCH {session}"),
            format!("Content-Range: 1-{LARGE_BODY}\r\n"),
            "416 Range Not Satisfiable",
            error("BLOB_UPLOAD_INVALID", "chunk out of order"),
        ),
        (
            "PATCH /v2/a/blobs/uploads/unknown".to_owned(),
            String::new(),
            "404 Not Found",
            error("BLOB_UPLOAD_UNKNOWN", "blob upload unknown to registry"),
        ),
        (
            format!("PUT {session}?digest=sha256:invalid"),
            String::new(),
            "400 Bad Request",
            error("DIGEST_INVALID", "invalid digest"),
        ),
        (
            "PUT /v2/a/manifests/latest".to_owned(),
            String::new(),
            "413 Payload Too Large",
            error("MANIFEST_INVALID", "manifest too large"),
        ),
    ];
    let zeros = vec![0; 1024 * 1024];
    for (request, headers, status, body) in &requests {
        for _ in 0..REPEATS {
            let mut stream = kuramoci.connect();
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("set the write timeout");
            write!(
                stream,
                "{request} HTTP/1.1\r\nHost: kuramoci\r\n{headers}\
                 Content-Length: {LARGE_BODY}\r\n\r\n"
            )
            .expect("send the head");
            for _ in 0..LARGE_BODY / zeros.len() {
                stream.write_all(&zeros).expect("send the body");
            }
            let response = read_until_closed(&mut stream);
            let response = String::from_utf8_lossy(&response);
            assert!(
                response.starts_with(&format!("HTTP/1.1 {status}\r\n")),
                "{request}: {response}"
            );
            assert!(response.ends_with(body.as_str()), "{request}: {response}");
        }
    }
}

/// More than the client sends before it is cut off.
const ENDLESS: u64 = 1 << 40;

/// A client that never stops sending its body can read the answer for
/// `--body-timeout` after it, and is then cut off. A stop that begins
/// meanwhile waits for that.
#[test]
fn cuts_off_a_client_that_never_stops_sending() {
    let body_timeout = Duration::from_secs(1);
    let mut kuramoci = Kuramoci::start(&["--body-timeout", "1"]);
    let session = start_upload(&kuramoci, "a");
    let mut stream = kuramoci.connect();
    stream
        .set_write_timeout(Some(TIMEOUT))
        .expect("set the write timeout");
    let mut sending = stream.try_clone().expect("clone the stream");
    let start = Instant::now();
    let sender = thread::spawn(move || -> io::Result<()> {
        write!(
            sending,
            "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nContent-Range: 1-{ENDLESS}\r\n\
             Content-Length: {ENDLESS}\r\n\r\n"
        )?;
        let zeros = vec![0; 64 * 1024];
        while start.elapsed() < TIMEOUT {
            sending.write_all(&zeros)?;
        }
        Ok(())
    });

    let response = read_until_closed(&mut stream);
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("HTTP/1.1 416 Range Not Satisfiable\r\n"),
        "{response}"
    );
    kuramoci.terminate();
    let sent = sender.join().expect("the sender");
    let cut_off = start.elapsed();
    assert!(sent.is_err(), "not cut off after {cut_off:?}");
    assert!(
        body_timeout <= cut_off && cut_off < 2 * body_timeout,
        "cut off after {cut_off:?}"
    );
    let status = kuramoci.wait();
    assert!(status.success(), "{status}");
}

/// A client that sends `Expect: 100-continue` gets the answer without
/// sending its body, and then the end of the connection: Kuramoci shuts down
/// its side before it lingers.
#[test]
fn answers_a_client_that_expects_100_continue_without_its_body() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nExpect: 100-continue\r\n\
         Content-Range: 1-7\r\nContent-Length: 7\r\n\r\n"
    )
    .expect("send the head");
    let response = read_until_closed(&mut stream);
    let response = String::from_utf8_lossy(&response);
    assert!(
        response.starts_with("HTTP/1.1 416 Range Not Satisfiable\r\n"),
        "{response}"
    );
    assert!(response.contains("\r\nconnection: close\r\n"), "{response}");
    let out_of_order = error("BLOB_UPLOAD_INVALID", "chunk out of order");
    assert!(response.ends_with(&out_of_order), "{response}");
}

/// A short body that arrives with its head is in hyper's buffer when the
/// answer leaves it unread, and hyper would read it and keep the connection
/// alive. Kuramoci closes the connection instead, as after any answer that
/// leaves the body unread.
#[test]
fn closes_the_connection_after_a_short_body_left_unread() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nContent-Range: 1-7\r\n\
         Content-Length: 7\r\n\r\ncontent"
    )
    .expect("send the request");
    let head = read_head(&mut stream).expect("read the head");
    assert!(
        head.starts_with("HTTP/1.1 416 Range Not Satisfiable\r\n"),
        "{head}"
    );
    assert!(head.contains("\r\nconnection: close\r\n"), "{head}");
    let out_of_order = error("BLOB_UPLOAD_INVALID", "chunk out of order");
    assert_eq!(read_until_closed(&mut stream), out_of_order.as_bytes());
}

/// A body that stops arriving is answered after `--body-timeout`, and its
/// connection then closes at once, without lingering: its client is not
/// sending. With one connection allowed, the next one is served right after
/// the answer.
#[test]
fn closes_the_connection_of_a_timed_out_body_at_once() {
    let body_timeout = Duration::from_secs(1);
    let kuramoci = Kuramoci::start(&["--body-timeout", "1", "--max-connections", "1"]);
    let session = start_upload(&kuramoci, "a");
    let mut stalled = send_part(&kuramoci, "PATCH", &session);
    let status = read_status_line(&mut stalled).expect("read the response");
    assert_eq!(status, "HTTP/1.1 408 Request Timeout");
    let answered = Instant::now();

    let mut next = kuramoci.connect();
    assert_eq!(get_v2(&mut next), OK);
    let served = answered.elapsed();
    assert!(served < body_timeout / 2, "served after {served:?}");
}

/// Bodies read to their end, also one that is chunked or answered with an
/// error, keep the connection alive. The idle connection then does not delay
/// a stop: lingering would hold it for `--body-timeout`, longer than the test
/// waits.
#[test]
fn keeps_a_connection_alive_after_bodies_read_to_their_end() {
    let mut kuramoci = Kuramoci::start(&["--body-timeout", "60"]);
    let session = start_upload(&kuramoci, "a");
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nTransfer-Encoding: chunked\r\n\r\n\
         7\r\ncontent\r\n0\r\n\r\n"
    )
    .expect("send a chunked PATCH");
    let head = read_head(&mut stream).expect("read the head");
    assert!(head.starts_with("HTTP/1.1 202 Accepted\r\n"), "{head}");
    assert!(!head.contains("connection: close"), "{head}");

    write!(
        stream,
        "PUT {session}?digest={} HTTP/1.1\r\nHost: kuramoci\r\nContent-Length: 7\r\n\r\n\
         content",
        sha256(b"other")
    )
    .expect("send a PUT");
    let head = read_head(&mut stream).expect("read the head");
    assert!(head.starts_with("HTTP/1.1 400 Bad Request\r\n"), "{head}");
    assert!(!head.contains("connection: close"), "{head}");
    let digest_invalid = error(
        "DIGEST_INVALID",
        "provided digest did not match uploaded content",
    );
    let mut body = vec![0; digest_invalid.len()];
    stream.read_exact(&mut body).expect("read the body");
    assert_eq!(body, digest_invalid.as_bytes());

    assert_eq!(get_v2(&mut stream), OK);
    kuramoci.terminate();
    let status = kuramoci.wait();
    assert!(status.success(), "{status}");
    assert_eq!(read_until_closed(&mut stream), b"");
}
