use std::io::{ErrorKind, Write};
use std::time::Duration;

use crate::support::{
    Kuramoci, OK, TIMEOUT, get_v2, read_status_line, read_until_closed, send_get_v2,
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
