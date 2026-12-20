//! "Pushing a blob monolithically", "Pulling blobs" and "Checking if content
//! exists in the registry".

use std::fmt::Write as _;
use std::fs;
use std::io::Write as _;
use std::net::TcpStream;
use std::path::Path;
use std::thread;

use rusqlite::Connection;
use sha2::{Digest as _, Sha256, Sha512};
use ureq::http::{Request, Response};

use crate::support::{Kuramoci, agent, error, read_status_line, read_until_closed};

/// A name that contains every word that follows a name in a path, so that
/// only a path read from its end finds the endpoint.
const NAME: &str = "a/blobs/uploads/manifests/tags/list/referrers";
const EMPTY: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

#[test]
fn pushes_a_blob_with_post_then_put_and_pulls_it() {
    let kuramoci = Kuramoci::start(&[]);
    // Spans several of the chunks that kuramoci writes and reads at a time.
    let content = content(300 * 1024);
    let digest = sha256(&content);

    let post = send(
        &kuramoci,
        "POST",
        &format!("/v2/{NAME}/blobs/uploads/"),
        &[],
    );
    assert_eq!(post.status(), 202);
    let session = header(&post, "location");
    assert!(
        session.starts_with(&format!("/v2/{NAME}/blobs/uploads/")),
        "{session}"
    );
    let put = send_body(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        &content,
    );
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    let location = format!("/v2/{NAME}/blobs/{digest}");
    assert_eq!(header(&put, "location"), location);
    assert_eq!(header(&put, "docker-content-digest"), digest);

    let get = send(&kuramoci, "GET", &location, &[]);
    assert_eq!(get.status(), 200);
    assert_eq!(get.body(), &content);
    assert_eq!(header(&get, "content-length"), content.len().to_string());
    assert_eq!(header(&get, "docker-content-digest"), digest);
    let head = send(&kuramoci, "HEAD", &location, &[]);
    assert_eq!(head.status(), 200);
    assert_eq!(head.body(), b"");
    assert_eq!(header(&head, "content-length"), content.len().to_string());
    assert_eq!(header(&head, "docker-content-digest"), digest);
    let range = send(
        &kuramoci,
        "GET",
        &location,
        &[("range", "bytes=65000-140000")],
    );
    assert_eq!(range.status(), 206);
    assert_eq!(range.body(), &content[65000..=140_000]);
}

/// The conformance suite encodes the `:` of the digest.
#[test]
fn pushes_a_blob_with_a_single_post() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(1000);
    for digest in [sha256(&content), sha512(&content)] {
        let path = format!("/v2/a/blobs/uploads/?digest={}", digest.replace(':', "%3A"));
        let post = send_body(&kuramoci, "POST", &path, &content);
        assert_eq!(post.status(), 201, "{digest}");
        assert_eq!(header(&post, "location"), format!("/v2/a/blobs/{digest}"));
        assert_eq!(header(&post, "docker-content-digest"), digest);
        let get = send(&kuramoci, "GET", &format!("/v2/a/blobs/{digest}"), &[]);
        assert_eq!(get.body(), &content, "{digest}");
    }
}

#[test]
fn pushes_the_empty_blob() {
    let kuramoci = Kuramoci::start(&[]);
    let post = send(
        &kuramoci,
        "POST",
        &format!("/v2/a/blobs/uploads/?digest={EMPTY}"),
        &[],
    );
    assert_eq!(post.status(), 201);
    for method in ["GET", "HEAD"] {
        let response = send(&kuramoci, method, &format!("/v2/a/blobs/{EMPTY}"), &[]);
        assert_eq!(response.status(), 200, "{method}");
        assert_eq!(header(&response, "content-length"), "0", "{method}");
    }
}

#[test]
fn finds_a_blob_only_in_the_repository_it_was_pushed_to() {
    let kuramoci = Kuramoci::start(&[]);
    let digest = push(&kuramoci, "a", b"content");
    let blob_unknown = error("BLOB_UNKNOWN", "blob unknown to registry");
    for path in [
        format!("/v2/b/blobs/{digest}"),
        format!("/v2/a/blobs/{}", sha256(b"other")),
    ] {
        let get = send(&kuramoci, "GET", &path, &[]);
        assert_eq!(get.status(), 404, "{path}");
        assert_eq!(get.body(), blob_unknown.as_bytes(), "{path}");
        assert_eq!(send(&kuramoci, "HEAD", &path, &[]).status(), 404, "{path}");
    }
}

#[test]
fn answers_range_requests() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(2048);
    let digest = push(&kuramoci, "a", &content);
    let path = format!("/v2/a/blobs/{digest}");
    for (range, first, last) in [
        ("bytes=500-1499", 500, 1499),
        ("bytes=500-", 500, 2047),
        ("bytes=-500", 1548, 2047),
        ("bytes=2000-5000", 2000, 2047),
    ] {
        let response = send(&kuramoci, "GET", &path, &[("range", range)]);
        assert_eq!(response.status(), 206, "{range}");
        assert_eq!(response.body(), &content[first..=last], "{range}");
        let content_range = format!("bytes {first}-{last}/2048");
        assert_eq!(header(&response, "content-range"), content_range, "{range}");
        // It would have to match the body.
        assert_eq!(header(&response, "docker-content-digest"), "", "{range}");
    }
    for range in ["bytes=500-0", "bytes=5000-10000"] {
        let response = send(&kuramoci, "GET", &path, &[("range", range)]);
        assert_eq!(response.status(), 416, "{range}");
        assert_eq!(
            header(&response, "content-range"),
            "bytes */2048",
            "{range}"
        );
    }
    // A server may ignore `Range`, RFC 9110 defines it for GET only, and
    // kuramoci sends no validator that an `If-Range` could match.
    let etag = format!("\"{digest}\"");
    let ignored: [(&str, &[(&str, &str)]); 3] = [
        ("GET", &[("range", "bytes=0-0,2-3")]),
        ("HEAD", &[("range", "bytes=0-0")]),
        ("GET", &[("range", "bytes=0-0"), ("if-range", &etag)]),
    ];
    for (method, headers) in ignored {
        let response = send(&kuramoci, method, &path, headers);
        assert_eq!(response.status(), 200, "{method} {headers:?}");
        assert_eq!(
            header(&response, "content-length"),
            "2048",
            "{method} {headers:?}"
        );
    }
}

/// A failed PUT keeps the session, and a failed single POST leaves no file.
#[test]
fn refuses_content_that_does_not_match_the_digest() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = sha256(b"content");
    let digest_invalid = error(
        "DIGEST_INVALID",
        "provided digest did not match uploaded content",
    );

    let path = format!("/v2/a/blobs/uploads/?digest={digest}");
    let post = send_body(&kuramoci, "POST", &path, b"other");
    assert_eq!(post.status(), 400);
    assert_eq!(post.body(), digest_invalid.as_bytes());
    assert_eq!(uploads(data_dir.path()), 0);

    let session = start_upload(&kuramoci, "a");
    let path = format!("{session}?digest={digest}");
    let put = send_body(&kuramoci, "PUT", &path, b"other");
    assert_eq!(put.status(), 400);
    assert_eq!(put.body(), digest_invalid.as_bytes());
    let blob = format!("/v2/a/blobs/{digest}");
    assert_eq!(send(&kuramoci, "GET", &blob, &[]).status(), 404);
    assert_eq!(send_body(&kuramoci, "PUT", &path, b"content").status(), 201);
    assert_eq!(send(&kuramoci, "GET", &blob, &[]).body(), b"content");
}

#[test]
fn refuses_digests_it_cannot_check() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let unsupported = error("UNSUPPORTED", "unsupported digest algorithm");
    let digest_invalid = error("DIGEST_INVALID", "invalid digest");
    let other_algorithm = "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564";
    for (method, path, body) in [
        (
            "POST",
            format!("/v2/a/blobs/uploads/?digest={other_algorithm}"),
            &unsupported,
        ),
        (
            "PUT",
            format!("{session}?digest={other_algorithm}"),
            &unsupported,
        ),
        (
            "POST",
            "/v2/a/blobs/uploads/?digest=sha256:a".to_owned(),
            &digest_invalid,
        ),
        ("PUT", session.clone(), &digest_invalid),
    ] {
        let response = send_body(&kuramoci, method, &path, b"content");
        assert_eq!(response.status(), 400, "{method} {path}");
        assert_eq!(response.body(), body.as_bytes(), "{method} {path}");
    }
}

/// A session belongs to its repository and ends with the PUT that finishes it.
#[test]
fn finishes_only_open_sessions_of_the_repository() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let id = session.rsplit('/').next().expect("an id");
    let digest = sha256(b"content");
    let upload_unknown = error("BLOB_UPLOAD_UNKNOWN", "blob upload unknown to registry");
    for path in [
        "/v2/a/blobs/uploads/unknown".to_owned(),
        format!("/v2/b/blobs/uploads/{id}"),
    ] {
        let put = send_body(
            &kuramoci,
            "PUT",
            &format!("{path}?digest={digest}"),
            b"content",
        );
        assert_eq!(put.status(), 404, "{path}");
        assert_eq!(put.body(), upload_unknown.as_bytes(), "{path}");
    }
    let path = format!("{session}?digest={digest}");
    assert_eq!(send_body(&kuramoci, "PUT", &path, b"content").status(), 201);
    assert_eq!(send_body(&kuramoci, "PUT", &path, b"content").status(), 404);
}

/// The clean-up at start deletes files that no row names, so the rows of a
/// blob and of a session must be committed when kuramoci answers.
#[test]
fn keeps_pushed_blobs_and_sessions_across_a_restart() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(1000);
    let digest = push(&kuramoci, "a", &content);
    let session = start_upload(&kuramoci, "a");
    // Killed, without the chance to clean up that SIGTERM gives.
    drop(kuramoci);

    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let get = send(&kuramoci, "GET", &format!("/v2/a/blobs/{digest}"), &[]);
    assert_eq!(get.status(), 200);
    assert_eq!(get.body(), &content);
    let put = send_body(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        &content,
    );
    assert_eq!(put.status(), 201);
}

/// A PUT appends to what earlier requests committed, and hashes it too.
#[test]
fn finishes_a_session_after_its_committed_offset() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let session = start_upload(&kuramoci, "a");
    let id = session.rsplit('/').next().expect("an id");
    // As if a chunk had been committed, and a later request had broken off.
    fs::write(
        data_dir.path().join("uploads").join(id),
        b"committed, broken off",
    )
    .expect("write the upload");
    database(data_dir.path())
        .execute("UPDATE uploads SET committed = 9 WHERE id = ?1", [id])
        .expect("commit an offset");

    let digest = sha256(b"committed, then finished");
    let put = send_body(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        b", then finished",
    );
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    let get = send(&kuramoci, "GET", &format!("/v2/a/blobs/{digest}"), &[]);
    assert_eq!(get.body(), b"committed, then finished");
}

/// A broken off PUT keeps its session, and the client can finish it.
#[test]
fn keeps_the_session_of_a_broken_off_put() {
    let kuramoci = Kuramoci::start(&[]);
    let session = start_upload(&kuramoci, "a");
    let path = format!("{session}?digest={}", sha256(b"content"));
    drop(send_part(&kuramoci, "PUT", &path));

    // Waits for the broken off request if that still holds the session.
    assert_eq!(send_body(&kuramoci, "PUT", &path, b"content").status(), 201);
}

#[test]
fn times_out_a_body_that_stops_arriving() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &["--body-timeout", "1"]);
    let path = format!("/v2/a/blobs/uploads/?digest={}", sha256(b"content"));
    let mut stream = send_part(&kuramoci, "POST", &path);
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 408 Request Timeout");
    assert_eq!(read_until_closed(&mut stream), b"");
    assert_eq!(uploads(data_dir.path()), 0);
}

/// The session is cut back to its committed offset: the part that arrived
/// would not match the digest otherwise.
#[test]
fn keeps_the_session_of_a_timed_out_put() {
    let kuramoci = Kuramoci::start(&["--body-timeout", "1"]);
    let session = start_upload(&kuramoci, "a");
    let path = format!("{session}?digest={}", sha256(b"content"));
    let mut stream = send_part(&kuramoci, "PUT", &path);
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 408 Request Timeout");
    assert_eq!(send_body(&kuramoci, "PUT", &path, b"content").status(), 201);
}

/// The first push to a repository creates it, a session does not.
#[test]
fn the_first_push_creates_the_repository() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    start_upload(&kuramoci, "a");
    assert_eq!(
        repositories(data_dir.path()),
        Vec::<(String, String)>::new()
    );

    push(&kuramoci, "a", b"content");
    push(&kuramoci, "a", b"other");
    let pushed = [("a".to_owned(), "pushed".to_owned())];
    assert_eq!(repositories(data_dir.path()), pushed);
}

/// A damaged blob counts as absent. A new push replaces its file, which every
/// repository that holds it shares (ADR 1, points 2 and 3).
#[test]
fn a_new_push_repairs_a_damaged_blob() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = push(&kuramoci, "a", b"content");
    push(&kuramoci, "b", b"content");
    // As an integrity check would find and mark it.
    let encoded = digest.strip_prefix("sha256:").expect("a sha256 digest");
    fs::write(
        data_dir.path().join("blobs/sha256").join(encoded),
        b"damaged",
    )
    .expect("damage the blob");
    database(data_dir.path())
        .execute("UPDATE blobs SET damaged = 1", [])
        .expect("mark the blob as damaged");
    for repository in ["a", "b"] {
        let path = format!("/v2/{repository}/blobs/{digest}");
        for method in ["GET", "HEAD"] {
            let status = send(&kuramoci, method, &path, &[]).status();
            assert_eq!(status, 404, "{method} {path}");
        }
    }

    push(&kuramoci, "a", b"content");

    for repository in ["a", "b"] {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/{repository}/blobs/{digest}"),
            &[],
        );
        assert_eq!(get.status(), 200, "{repository}");
        assert_eq!(get.body(), b"content", "{repository}");
    }
}

/// Pushes of one blob to several repositories share its file.
#[test]
fn pushes_one_blob_to_several_repositories_at_once() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(200 * 1024);
    let digest = sha256(&content);
    thread::scope(|scope| {
        for repository in 0..8 {
            let (kuramoci, content) = (&kuramoci, &content);
            scope.spawn(move || push(kuramoci, &format!("r{repository}"), content));
        }
    });
    for repository in 0..8 {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/r{repository}/blobs/{digest}"),
            &[],
        );
        assert_eq!(get.body(), &content, "r{repository}");
    }
    let blobs = fs::read_dir(data_dir.path().join("blobs/sha256")).expect("read blobs");
    assert_eq!(blobs.count(), 1);
}

/// Pushes `content` with POST then PUT and returns its digest.
fn push(kuramoci: &Kuramoci, repository: &str, content: &[u8]) -> String {
    let digest = sha256(content);
    let session = start_upload(kuramoci, repository);
    let put = send_body(
        kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        content,
    );
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    digest
}

/// Returns the location of the session.
fn start_upload(kuramoci: &Kuramoci, repository: &str) -> String {
    let post = send(
        kuramoci,
        "POST",
        &format!("/v2/{repository}/blobs/uploads/"),
        &[],
    );
    assert_eq!(post.status(), 202);
    header(&post, "location").to_owned()
}

fn send(
    kuramoci: &Kuramoci,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
) -> Response<Vec<u8>> {
    let mut request = Request::builder().method(method).uri(kuramoci.url(path));
    for &(name, value) in headers {
        request = request.header(name, value);
    }
    let request = request.body(()).expect("build the request");
    read(agent().run(request).expect(path))
}

fn send_body(kuramoci: &Kuramoci, method: &str, path: &str, body: &[u8]) -> Response<Vec<u8>> {
    let request = Request::builder()
        .method(method)
        .uri(kuramoci.url(path))
        .header("content-type", "application/octet-stream")
        .body(body)
        .expect("build the request");
    read(agent().run(request).expect(path))
}

/// Sends a request with a body of 7 bytes, but only its first 3.
fn send_part(kuramoci: &Kuramoci, method: &str, path: &str) -> TcpStream {
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: kuramoci\r\nContent-Length: 7\r\n\r\ncon"
    )
    .expect("send part of a request");
    stream
}

fn read(response: Response<ureq::Body>) -> Response<Vec<u8>> {
    let (parts, mut body) = response.into_parts();
    let body = body.read_to_vec().expect("read the body");
    Response::from_parts(parts, body)
}

/// Empty if the header is missing.
fn header<'a>(response: &'a Response<Vec<u8>>, name: &str) -> &'a str {
    response
        .headers()
        .get(name)
        .map_or("", |value| value.to_str().expect("a visible ASCII value"))
}

fn uploads(data_dir: &Path) -> usize {
    fs::read_dir(data_dir.join("uploads"))
        .expect("read uploads")
        .count()
}

fn database(data_dir: &Path) -> Connection {
    Connection::open(data_dir.join("kuramoci.db")).expect("open the database")
}

/// The name and kind of each repository.
fn repositories(data_dir: &Path) -> Vec<(String, String)> {
    let database = database(data_dir);
    let mut select = database
        .prepare("SELECT name, kind FROM repositories")
        .expect("prepare a query");
    select
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query the repositories")
        .collect::<Result<_, _>>()
        .expect("read the repositories")
}

/// Bytes that do not repeat every few bytes.
fn content(len: usize) -> Vec<u8> {
    let mut byte: u8 = 1;
    (0..len)
        .map(|_| {
            byte = byte.wrapping_mul(31).wrapping_add(7);
            byte
        })
        .collect()
}

fn sha256(content: &[u8]) -> String {
    format!("sha256:{}", hex(&Sha256::digest(content)))
}

fn sha512(content: &[u8]) -> String {
    format!("sha512:{}", hex(&Sha512::digest(content)))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}
