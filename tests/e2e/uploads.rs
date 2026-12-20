//! "Pushing a blob in chunks", and how upload sessions resume and expire.

use std::fs;
use std::io::Write as _;
use std::net::TcpStream;
use std::path::Path;
use std::thread;
use std::time::{Duration, Instant};

use ureq::http::{Request, Response};

use crate::support::{
    Kuramoci, NAME, TIMEOUT, agent, content, error, header, read, read_status_line, send, sha256,
    start_upload,
};

#[test]
fn pushes_a_blob_in_chunks() {
    let kuramoci = Kuramoci::start(&[]);
    // Spans several of the batches that kuramoci writes at a time.
    let content = content(300 * 1024);
    let digest = sha256(&content);
    let session = start_upload(&kuramoci, NAME);
    // The position of the last byte, before the first.
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0--1",
    );

    for (first, last) in [(0, 99_999), (100_000, 249_999)] {
        let range = format!("{first}-{last}");
        let patch = send_chunk(
            &kuramoci,
            "PATCH",
            &session,
            Some(&range),
            &content[first..=last],
        );
        assert_progress(&patch, 202, &session, &format!("0-{last}"));
    }
    let head = send(&kuramoci, "HEAD", &session, &[]);
    assert_progress(&head, 204, &session, "0-249999");
    let last_chunk = format!("250000-{}", content.len() - 1);
    let put = send_chunk(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        Some(&last_chunk),
        &content[250_000..],
    );
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));

    let get = send(&kuramoci, "GET", &format!("/v2/{NAME}/blobs/{digest}"), &[]);
    assert_eq!(get.body(), &content);
}

/// The conformance suite's "Blob streaming" test sends a PATCH without
/// `Content-Range` and without `Content-Length`.
#[test]
fn appends_chunks_without_content_range() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(300 * 1024);
    let session = start_upload(&kuramoci, "a");
    for part in [&content[..200 * 1024], &content[200 * 1024..]] {
        let mut stream = kuramoci.connect();
        write!(
            stream,
            "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nTransfer-Encoding: chunked\r\n\r\n"
        )
        .expect("send the head");
        for piece in part.chunks(50_000) {
            write!(stream, "{:x}\r\n", piece.len()).expect("send a chunk size");
            stream.write_all(piece).expect("send a chunk");
            stream.write_all(b"\r\n").expect("end a chunk");
        }
        stream.write_all(b"0\r\n\r\n").expect("end the body");
        let status = read_status_line(&mut stream).expect("read the response");
        assert_eq!(status, "HTTP/1.1 202 Accepted");
    }
    let get = send(&kuramoci, "GET", &session, &[]);
    assert_progress(&get, 204, &session, &format!("0-{}", content.len() - 1));
    finish(&kuramoci, &session, &content);
}

/// "Pushing a blob in chunks": a chunk that does not start where the last one
/// ended is refused with 416, also in the closing PUT, and changes nothing.
#[test]
fn refuses_chunks_out_of_order() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(30);
    let session = start_upload(&kuramoci, "a");
    let put = format!("{session}?digest={}", sha256(&content));
    let out_of_order = error("BLOB_UPLOAD_INVALID", "chunk out of order");
    let ahead = send_chunk(
        &kuramoci,
        "PATCH",
        &session,
        Some("10-19"),
        &content[10..20],
    );
    assert_eq!(ahead.status(), 416);
    assert_eq!(ahead.body(), out_of_order.as_bytes());
    let first = send_chunk(&kuramoci, "PATCH", &session, Some("0-9"), &content[..10]);
    assert_eq!(first.status(), 202);

    for (method, path, range, body) in [
        ("PATCH", &session, "0-9", &content[..10]),
        ("PATCH", &session, "20-29", &content[20..]),
        ("PUT", &put, "20-29", &content[20..]),
    ] {
        let response = send_chunk(&kuramoci, method, path, Some(range), body);
        assert_eq!(response.status(), 416, "{method} {range}");
        assert_eq!(response.body(), out_of_order.as_bytes(), "{method} {range}");
    }

    assert_progress(&send(&kuramoci, "GET", &session, &[]), 204, &session, "0-9");
    let second = send_chunk(
        &kuramoci,
        "PATCH",
        &session,
        Some("10-19"),
        &content[10..20],
    );
    assert_eq!(second.status(), 202);
    let last = send_chunk(&kuramoci, "PUT", &put, Some("20-29"), &content[20..]);
    assert_eq!(last.status(), 201);
}

/// The spec gives `Content-Range` a form, and the length of the chunk, also
/// for the chunk in a closing PUT. A request that breaks either rule changes
/// nothing.
#[test]
fn refuses_chunks_that_do_not_match_their_range() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let chunk = b"0123456789";
    let put = format!("{session}?digest={}", sha256(chunk));
    let upload_invalid = error("BLOB_UPLOAD_INVALID", "blob upload invalid");
    let size_invalid = error(
        "SIZE_INVALID",
        "provided length did not match content length",
    );
    for (method, path) in [("PATCH", &session), ("PUT", &put)] {
        for (range, expected) in [
            ("bytes 0-9/10", &upload_invalid),
            ("0-", &upload_invalid),
            ("9-0", &upload_invalid),
            ("0-8", &size_invalid),
            ("0-10", &size_invalid),
        ] {
            let response = send_chunk(&kuramoci, method, path, Some(range), chunk);
            assert_eq!(response.status(), 400, "{method} {range}");
            assert_eq!(response.body(), expected.as_bytes(), "{method} {range}");
        }
    }
    // Its length is not known before the body has arrived.
    let mut chunked = kuramoci.connect();
    write!(
        chunked,
        "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nContent-Range: 0-9\r\n\
         Transfer-Encoding: chunked\r\n\r\na\r\n0123456789\r\n0\r\n\r\n"
    )
    .expect("send the request");
    let status = read_status_line(&mut chunked).expect("read the response");
    assert_eq!(status, "HTTP/1.1 400 Bad Request");

    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0--1",
    );
}

/// A session belongs to its repository and ends with the PUT that finishes it.
#[test]
fn answers_only_for_open_sessions_of_the_repository() {
    let kuramoci = Kuramoci::start(&[]);
    let open = start_upload(&kuramoci, "a");
    let id = open.rsplit('/').next().expect("an id");
    let finished = start_upload(&kuramoci, "a");
    finish(&kuramoci, &finished, b"");
    let upload_unknown = error("BLOB_UPLOAD_UNKNOWN", "blob upload unknown to registry");
    for path in [
        "/v2/a/blobs/uploads/unknown".to_owned(),
        format!("/v2/b/blobs/uploads/{id}"),
        finished,
    ] {
        for method in ["GET", "PATCH"] {
            let response = send_chunk(&kuramoci, method, &path, None, b"content");
            assert_eq!(response.status(), 404, "{method} {path}");
            assert_eq!(
                response.body(),
                upload_unknown.as_bytes(),
                "{method} {path}"
            );
        }
        assert_eq!(send(&kuramoci, "HEAD", &path, &[]).status(), 404, "{path}");
    }
    assert_progress(&send(&kuramoci, "GET", &open, &[]), 204, &open, "0--1");
}

/// A PATCH that breaks off keeps what arrived. After a restart, the client
/// asks for the offset and sends the rest from there.
#[test]
fn resumes_a_broken_off_patch_after_a_restart() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(300 * 1024);
    let session = start_upload(&kuramoci, "a");
    let arrived = 200 * 1024;
    drop(send_part_of_chunk(
        &kuramoci, "PATCH", &session, &content, 0, arrived,
    ));
    let committed = format!("0-{}", arrived - 1);
    wait_until("the part that arrived is committed", || {
        header(&send(&kuramoci, "GET", &session, &[]), "range") == committed
    });
    // Killed, without the chance to clean up that SIGTERM gives.
    drop(kuramoci);

    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        &committed,
    );
    let rest = format!("{arrived}-{}", content.len() - 1);
    let patch = send_chunk(
        &kuramoci,
        "PATCH",
        &session,
        Some(&rest),
        &content[arrived..],
    );
    assert_progress(&patch, 202, &session, &format!("0-{}", content.len() - 1));
    finish(&kuramoci, &session, &content);
}

/// What a PATCH wrote but did not acknowledge before kuramoci was killed is
/// cut back on start, and the client resumes after the last acknowledged
/// chunk.
#[test]
fn resumes_after_a_crash_during_a_patch() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(400 * 1024);
    let session = start_upload(&kuramoci, "a");
    let id = session.rsplit('/').next().expect("an id");
    let file = data_dir.path().join("uploads").join(id);
    let acknowledged = 100 * 1024;
    let range = format!("0-{}", acknowledged - 1);
    let first = send_chunk(
        &kuramoci,
        "PATCH",
        &session,
        Some(&range),
        &content[..acknowledged],
    );
    assert_eq!(first.status(), 202);
    let stream = send_part_of_chunk(
        &kuramoci,
        "PATCH",
        &session,
        &content,
        acknowledged,
        300 * 1024,
    );
    wait_until("more than the acknowledged chunk is written", || {
        len(&file) > acknowledged as u64
    });
    drop(kuramoci);
    drop(stream);

    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    assert_eq!(len(&file), acknowledged as u64);
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        &range,
    );
    let rest = format!("{acknowledged}-{}", content.len() - 1);
    let patch = send_chunk(
        &kuramoci,
        "PATCH",
        &session,
        Some(&rest),
        &content[acknowledged..],
    );
    assert_eq!(patch.status(), 202);
    finish(&kuramoci, &session, &content);
}

/// The chunk in a closing PUT is kept like the chunk of a PATCH when the
/// request breaks off, and the client resumes from the offset GET reports.
#[test]
fn resumes_a_broken_off_put_with_a_chunk() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(300 * 1024);
    let session = start_upload(&kuramoci, "a");
    let put = format!("{session}?digest={}", sha256(&content));
    let arrived = 200 * 1024;
    drop(send_part_of_chunk(
        &kuramoci, "PUT", &put, &content, 0, arrived,
    ));
    let committed = format!("0-{}", arrived - 1);
    wait_until("the part that arrived is committed", || {
        header(&send(&kuramoci, "GET", &session, &[]), "range") == committed
    });

    let rest = format!("{arrived}-{}", content.len() - 1);
    let last = send_chunk(&kuramoci, "PUT", &put, Some(&rest), &content[arrived..]);
    assert_eq!(
        last.status(),
        201,
        "{}",
        String::from_utf8_lossy(last.body())
    );
    let blob = header(&last, "location");
    assert_eq!(send(&kuramoci, "GET", blob, &[]).body(), &content);
}

/// The chunk in a closing PUT is committed before the digest of the whole blob
/// is checked, so it stays when the digest does not match, as earlier chunks
/// do. A PUT with the right digest then closes the upload. A digest that
/// kuramoci cannot check is refused before the chunk, which then changes
/// nothing.
#[test]
fn keeps_the_chunk_of_a_put_whose_digest_does_not_match() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let sha384 = format!("{session}?digest=sha384:{}", "0".repeat(96));
    let put = send_chunk(&kuramoci, "PUT", &sha384, Some("0-6"), b"content");
    assert_eq!(put.status(), 400);
    let unsupported = error("UNSUPPORTED", "unsupported digest algorithm");
    assert_eq!(put.body(), unsupported.as_bytes());
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0--1",
    );

    let wrong = format!("{session}?digest={}", sha256(b"other"));
    let put = send_chunk(&kuramoci, "PUT", &wrong, Some("0-6"), b"content");
    assert_eq!(put.status(), 400);
    let digest_invalid = error(
        "DIGEST_INVALID",
        "provided digest did not match uploaded content",
    );
    assert_eq!(put.body(), digest_invalid.as_bytes());
    assert_progress(&send(&kuramoci, "GET", &session, &[]), 204, &session, "0-6");
    finish(&kuramoci, &session, b"content");
}

/// The closing PUT holds the session from its chunk until the blob is
/// published, so a chunk sent meanwhile finds the session closed instead of
/// getting into the blob.
#[test]
fn closes_a_session_before_another_request_uses_it() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(300 * 1024 + 10);
    let blob = &content[..300 * 1024];
    let digest = sha256(blob);
    let session = start_upload(&kuramoci, "a");
    let id = session.rsplit('/').next().expect("an id");
    let file = data_dir.path().join("uploads").join(id);
    let arrived = 200 * 1024;
    let mut put = send_part_of_chunk(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        blob,
        0,
        arrived,
    );
    wait_until("the PUT writes its chunk", || len(&file) > 0);
    let mut patch = send_part_of_chunk(
        &kuramoci,
        "PATCH",
        &session,
        &content,
        blob.len(),
        content.len(),
    );
    // Time for the PATCH to queue for the session, which nothing shows from
    // outside.
    thread::sleep(Duration::from_millis(500));
    put.write_all(&blob[arrived..]).expect("send the rest");

    let status = read_status_line(&mut put).expect("read the response");
    assert_eq!(status, "HTTP/1.1 201 Created");
    let status = read_status_line(&mut patch).expect("read the response");
    assert_eq!(status, "HTTP/1.1 404 Not Found");
    let pulled = send(&kuramoci, "GET", &format!("/v2/a/blobs/{digest}"), &[]);
    assert_eq!(pulled.body(), blob);
}

/// A PATCH whose body stops arriving keeps what arrived, like one that breaks
/// off.
#[test]
fn keeps_what_arrived_before_a_patch_timed_out() {
    let kuramoci = Kuramoci::start(&["--body-timeout", "1"]);
    let content = content(1000);
    let session = start_upload(&kuramoci, "a");
    let mut stream = send_part_of_chunk(&kuramoci, "PATCH", &session, &content, 0, 600);
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 408 Request Timeout");
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0-599",
    );
}

/// A session that no PATCH or PUT has used for `--upload-timeout` is deleted,
/// and one in use is kept. The row goes before the file (ADR 1, point 3), so
/// the file is the last sign of an expired session.
#[test]
fn deletes_sessions_that_go_unused() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &["--upload-timeout", "1"]);
    let unused = start_upload(&kuramoci, "a");
    assert_eq!(
        send_chunk(&kuramoci, "PATCH", &unused, None, b"content").status(),
        202
    );
    let id = unused.rsplit('/').next().expect("an id");
    let file = data_dir.path().join("uploads").join(id);
    let used = start_upload(&kuramoci, "a");

    wait_until("the unused session is deleted", || {
        // An empty PATCH uses a session too.
        assert_eq!(
            send_chunk(&kuramoci, "PATCH", &used, None, b"").status(),
            202
        );
        !file.exists()
    });

    assert_eq!(send(&kuramoci, "GET", &unused, &[]).status(), 404);
    assert_progress(&send(&kuramoci, "GET", &used, &[]), 204, &used, "0--1");
}

/// A session found on start counts as used then, even one created longer
/// than `--upload-timeout` ago. Expiry checks every half timeout, so the
/// session must survive the first check after the restart and go at the
/// second.
#[test]
fn a_restart_counts_as_a_use_of_every_session() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let session = start_upload(&kuramoci, "a");
    drop(kuramoci);
    thread::sleep(Duration::from_millis(3500));

    let kuramoci = Kuramoci::start_in(data_dir.path(), &["--upload-timeout", "6"]);
    // Between the checks after 3 and 6 seconds, with about 1.5 seconds on
    // either side.
    thread::sleep(Duration::from_millis(4500));
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0--1",
    );
    wait_until("the session is deleted", || {
        send(&kuramoci, "GET", &session, &[]).status() == 404
    });
}

/// A request that holds a session uses it, even if it pauses for longer than
/// `--upload-timeout`. The session expires once it then goes unused.
#[test]
fn keeps_a_session_that_a_request_holds() {
    let kuramoci = Kuramoci::start(&["--upload-timeout", "2", "--body-timeout", "10"]);
    let content = content(1000);
    let session = start_upload(&kuramoci, "a");
    let mut stream = send_part_of_chunk(&kuramoci, "PATCH", &session, &content, 0, 500);
    // The session is unused after 2 seconds, and checked every second.
    thread::sleep(Duration::from_millis(3500));
    stream.write_all(&content[500..]).expect("send the rest");
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 202 Accepted");
    assert_progress(
        &send(&kuramoci, "GET", &session, &[]),
        204,
        &session,
        "0-999",
    );

    wait_until("the session is deleted", || {
        send(&kuramoci, "GET", &session, &[]).status() == 404
    });
}

fn assert_progress(response: &Response<Vec<u8>>, status: u16, session: &str, range: &str) {
    let body = String::from_utf8_lossy(response.body());
    assert_eq!(response.status(), status, "{body}");
    assert_eq!(header(response, "location"), session);
    assert_eq!(header(response, "range"), range);
}

/// With `Content-Range` if `range` is given.
fn send_chunk(
    kuramoci: &Kuramoci,
    method: &str,
    path: &str,
    range: Option<&str>,
    body: &[u8],
) -> Response<Vec<u8>> {
    let mut request = Request::builder()
        .method(method)
        .uri(kuramoci.url(path))
        .header("content-type", "application/octet-stream");
    if let Some(range) = range {
        request = request.header("content-range", range);
    }
    let request = request.body(body).expect("build the request");
    read(agent().run(request).expect(path))
}

/// Sends a request with the chunk from `first` to the end of `content`, but
/// only its body up to `end`.
fn send_part_of_chunk(
    kuramoci: &Kuramoci,
    method: &str,
    path: &str,
    content: &[u8],
    first: usize,
    end: usize,
) -> TcpStream {
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: kuramoci\r\nContent-Range: {first}-{}\r\n\
         Content-Length: {}\r\n\r\n",
        content.len() - 1,
        content.len() - first,
    )
    .expect("send the head");
    stream
        .write_all(&content[first..end])
        .expect("send part of the body");
    stream
}

/// Closes the session with a PUT without a body, and pulls the blob.
fn finish(kuramoci: &Kuramoci, session: &str, content: &[u8]) {
    let digest = sha256(content);
    let path = format!("{session}?digest={digest}");
    let put = send_chunk(kuramoci, "PUT", &path, None, b"");
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    let blob = header(&put, "location").to_owned();
    assert_eq!(send(kuramoci, "GET", &blob, &[]).body(), content);
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

fn len(file: &Path) -> u64 {
    fs::metadata(file).expect("read the upload").len()
}
