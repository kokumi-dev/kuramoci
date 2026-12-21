//! The reserve of free disk space below which pushes are refused (ADR 2,
//! point 6).

use std::fmt::Debug;
use std::fs::{self, File};
use std::io::{self, Write};
use std::net::TcpStream;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::json;
use ureq::http::Response;

use crate::support::{
    CONFIG, Kuramoci, LAYER, MANIFEST_UNKNOWN, OCI_MANIFEST, TIMEOUT, assert_accepted,
    assert_unknown, delete, descriptor, error, header, hold_free_space, image_blobs, mount,
    push_blob, push_image, put, read_until_closed, repositories, send, send_body, sha256,
    start_upload, uploads,
};

/// More bytes than any filesystem holds.
const ABOVE_ANY_DISK: &str = "18446744073709551615";

const BLOB: &[u8] = b"pushed by a single POST";
const CHUNK: &[u8] = b"pushed in a session";

/// Below the reserve, each kind of push is refused before it changes
/// anything, while pulls and deletes go on.
#[test]
fn refuses_pushes_below_the_reserve() {
    let dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(dir.path(), &[]);
    let manifest = push_image(&kuramoci, "a", OCI_MANIFEST, "pulled");
    let tagged = put(&kuramoci, "a", "v1", Some(OCI_MANIFEST), &manifest);
    assert_eq!(tagged.status(), 201);
    push_blob(&kuramoci, "a", BLOB);
    let session = start_upload(&kuramoci, "a");
    drop(kuramoci);

    let kuramoci = Kuramoci::start_in(dir.path(), &["--disk-reserve", ABOVE_ANY_DISK]);
    for push in Push::ALL {
        assert_denied(&push.send(&kuramoci, &session), push);
    }
    // With no body to write, only the checks at the start of these requests
    // refuse them, before they look for the session or read the manifest.
    let empty_patch = send_body(&kuramoci, "PATCH", &session, b"");
    assert_denied(&empty_patch, "empty PATCH");
    let unknown = send_body(&kuramoci, "PATCH", "/v2/a/blobs/uploads/unknown", b"");
    assert_denied(&unknown, "PATCH of an unknown session");
    let empty_manifest = put(&kuramoci, "a", "empty", Some(OCI_MANIFEST), b"");
    assert_denied(&empty_manifest, "empty manifest PUT");
    assert_eq!(repositories(dir.path()), ["a"]);
    assert_eq!(uploads(dir.path()), 1);
    assert_eq!(committed_offset(&kuramoci, &session), 0);
    assert_unknown(&kuramoci, "/v2/a/manifests/pushed", MANIFEST_UNKNOWN);

    let [_, layer] = image_blobs("pulled");
    let layer_path = format!("/v2/a/blobs/{}", sha256(&layer));
    assert_eq!(send(&kuramoci, "GET", &layer_path, &[]).body(), &layer);
    let pulled = send(&kuramoci, "GET", "/v2/a/manifests/v1", &[]);
    assert_eq!(pulled.body(), &manifest);
    assert_accepted(&delete(&kuramoci, "/v2/a/manifests/v1"));
    let by_digest = format!("/v2/a/manifests/{}", sha256(&manifest));
    assert_accepted(&delete(&kuramoci, &by_digest));
    assert_accepted(&delete(&kuramoci, &layer_path));
}

/// The default reserve is 15 % of the filesystem: each push is taken or
/// refused as free space, measured just before it, asks.
#[test]
fn the_default_reserve_is_15_percent_of_the_filesystem() {
    let dir = tempfile::tempdir().expect("create a data directory");
    let mut command = Command::new(env!("CARGO_BIN_EXE_kuramoci"));
    command
        .args(["--listen", "127.0.0.1:0", "--data-dir"])
        .arg(dir.path());
    let kuramoci = Kuramoci::spawn(command);
    // Where a refused POST leaves no session.
    let mut session = String::from("/v2/a/blobs/uploads/unknown");
    for push in Push::ALL {
        let (free, total) = free_space(dir.path());
        let response = push.send(&kuramoci, &session);
        let body = String::from_utf8_lossy(response.body());
        let context = format!(
            "{push:?} with {free} of {total} bytes free, which other writers can move across \
             15 % meanwhile: {body}"
        );
        if u128::from(free) * 100 < u128::from(total) * 15 {
            assert_eq!(response.status(), 403, "{context}");
            assert_eq!(body, denied(), "{context}");
        } else {
            assert_eq!(response.status(), push.taken(), "{context}");
        }
        if matches!(push, Push::Start) && response.status() == 202 {
            session = header(&response, "location").to_owned();
        }
    }
}

/// Free space above the reserve when Kuramoci starts, which other tests'
/// writes must not take before the filler.
const MARGIN: u64 = 64 * 1024 * 1024;

/// What the filler takes beyond `MARGIN`. Deletions by other tests that give
/// it back spoil an attempt if free space measured after the filler, or again
/// after the answer, shows them.
const SLACK: u64 = 16 * 1024 * 1024;

const NOISE: usize = 1024 * 1024;

/// The body of the PATCH, and the part of it sent before the filler.
const BODY: u64 = 8 * NOISE as u64;
const FIRST: u64 = NOISE as u64;

/// `BATCH` in `src/storage/uploads.rs`.
const BATCH: u64 = 128 * 1024;

const ATTEMPTS: usize = 3;

/// Free space falls below the reserve while a PATCH arrives, through a file
/// that the test writes and syncs, so that the test does not depend on when a
/// filesystem counts unsynced writes. The PATCH is refused before its next
/// batch, with an answer that a client which sends all of its body before it
/// reads still reads. What reached the file before is committed, and nothing
/// after it is written.
///
/// Other tests use the same filesystem. Only free space measured here spoils
/// an attempt: below the reserve before the PATCH starts or when Kuramoci
/// answers before the filler, or above it after the filler or the answer.
#[test]
fn a_patch_stops_at_the_reserve_and_keeps_what_it_wrote() {
    let _free_space = hold_free_space();
    let mut spoiled = Vec::new();
    for _ in 0..ATTEMPTS {
        match patch_into_the_reserve() {
            Ok(()) => return,
            Err(attempt) => spoiled.push(attempt),
        }
    }
    panic!(
        "other writers spoiled each attempt:\n{}",
        spoiled.join("\n")
    );
}

/// Panics on any outcome but the refusal, unless free space measured here
/// shows that other writers spoiled the attempt, which the error then
/// describes.
fn patch_into_the_reserve() -> Result<(), String> {
    let dir = tempfile::tempdir().expect("create a directory");
    let data_dir = dir.path().join("data");
    let (free, _) = free_space(dir.path());
    let reserve = free
        .checked_sub(MARGIN)
        .unwrap_or_else(|| panic!("this test needs {MARGIN} bytes free in {dir:?}"));
    let kuramoci = Kuramoci::start_in(&data_dir, &["--disk-reserve", &reserve.to_string()]);
    let post = send(&kuramoci, "POST", "/v2/a/blobs/uploads/", &[]);
    let (before, _) = free_space(dir.path());
    let status = post.status();
    if before < reserve {
        let attempt = format!(
            "POST {status}, free space {before} below the reserve {reserve} before the PATCH"
        );
        if status != 202 {
            assert_denied(&post, &attempt);
        }
        return Err(attempt);
    }
    assert_eq!(
        status, 202,
        "POST with {before} bytes free, reserve {reserve}"
    );
    let session = header(&post, "location").to_owned();
    let id = session.rsplit('/').next().expect("an upload id");
    let upload = data_dir.join("uploads").join(id);

    let noise = noise();
    let mut stream = kuramoci.connect();
    stream
        .set_write_timeout(Some(TIMEOUT))
        .expect("set the write timeout");
    write!(
        stream,
        "PATCH {session} HTTP/1.1\r\nHost: kuramoci\r\nConnection: close\r\n\
         Content-Length: {BODY}\r\n\r\n"
    )
    .expect("send the head");
    send_noise(&mut stream, &noise, FIRST);
    // Less than a batch waits in memory.
    if answered_before(&mut stream, || len(&upload) > FIRST - BATCH) {
        let (early, _) = free_space(dir.path());
        let response = read_until_closed(&mut stream);
        let response = String::from_utf8_lossy(&response);
        let attempt = format!(
            "{} before the filler, free space {before} before the PATCH and {early} then, \
             reserve {reserve}",
            response.lines().next().unwrap_or_default()
        );
        assert!(early < reserve, "answered above the reserve: {attempt}");
        assert!(
            is_denied(&response),
            "answered before the filler with other than the refusal: {attempt}: {response}"
        );
        return Err(attempt);
    }
    let reached = len(&upload);
    let filler = dir.path().join("filler");
    fill(&filler, &noise, MARGIN + SLACK);
    let (after, _) = free_space(dir.path());
    send_noise(&mut stream, &noise, BODY - FIRST);
    let response = read_until_closed(&mut stream);
    let (late, _) = free_space(dir.path());
    let response = String::from_utf8_lossy(&response);
    fs::remove_file(&filler).expect("remove the filler");
    let offset = committed_offset(&kuramoci, &session);
    let attempt = format!(
        "{}, offset {offset}, free space {before} before the PATCH, {after} after the filler \
         and {late} after the answer, reserve {reserve}",
        response.lines().next().unwrap_or_default()
    );
    if after >= reserve || late >= reserve {
        return Err(attempt);
    }
    assert!(
        is_denied(&response),
        "not refused below the reserve: {attempt}: {response}"
    );
    assert!(
        reached <= offset && offset <= FIRST,
        "the committed offset is not between the {reached} bytes that reached the file before \
         the filler and the {FIRST} bytes sent before it: {attempt}"
    );
    let file = fs::read(&upload).expect("read the upload");
    assert_eq!(file.len() as u64, offset, "{attempt}");
    for part in file.chunks(NOISE) {
        assert!(
            part == &noise[..part.len()],
            "the upload differs from the body"
        );
    }
    Ok(())
}

/// Waits until `done` and returns `false`, or returns `true` as soon as
/// Kuramoci answers. Panics if neither happens within `TIMEOUT`.
fn answered_before(stream: &mut TcpStream, mut done: impl FnMut() -> bool) -> bool {
    stream
        .set_read_timeout(Some(Duration::from_millis(10)))
        .expect("set the read timeout");
    let deadline = Instant::now() + TIMEOUT;
    let answered = loop {
        if done() {
            break false;
        }
        match stream.peek(&mut [0]) {
            Ok(_) => break true,
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(err) => panic!("wait for an answer: {err}"),
        }
        assert!(
            Instant::now() < deadline,
            "neither an answer nor the first part arrived"
        );
    };
    stream
        .set_read_timeout(Some(TIMEOUT))
        .expect("set the read timeout");
    answered
}

/// Each kind of push, in an order in which each is taken.
#[derive(Debug, Clone, Copy)]
enum Push {
    Start,
    Single,
    Mount,
    Patch,
    Put,
    Manifest,
}

impl Push {
    const ALL: [Self; 6] = [
        Self::Start,
        Self::Single,
        Self::Mount,
        Self::Patch,
        Self::Put,
        Self::Manifest,
    ];

    /// Pushes to `a`. `session` is a session of `a`, which `Start` does not
    /// use.
    fn send(self, kuramoci: &Kuramoci, session: &str) -> Response<Vec<u8>> {
        match self {
            Self::Start => send(kuramoci, "POST", "/v2/a/blobs/uploads/", &[]),
            Self::Single => {
                let path = format!("/v2/a/blobs/uploads/?digest={}", sha256(BLOB));
                send_body(kuramoci, "POST", &path, BLOB)
            }
            Self::Mount => mount(kuramoci, "b", &sha256(BLOB), Some("a")),
            Self::Patch => send_body(kuramoci, "PATCH", session, CHUNK),
            Self::Put => {
                let path = format!("{session}?digest={}", sha256(CHUNK));
                send_body(kuramoci, "PUT", &path, b"")
            }
            Self::Manifest => {
                let manifest = serde_json::to_vec(&json!({
                    "schemaVersion": 2,
                    "mediaType": OCI_MANIFEST,
                    "config": descriptor(CONFIG, BLOB),
                    "layers": [descriptor(LAYER, CHUNK)],
                }))
                .expect("serialize the manifest");
                put(kuramoci, "a", "pushed", Some(OCI_MANIFEST), &manifest)
            }
        }
    }

    /// The status of the push if it is taken.
    fn taken(self) -> u16 {
        match self {
            Self::Start | Self::Patch => 202,
            Self::Single | Self::Mount | Self::Put | Self::Manifest => 201,
        }
    }
}

fn denied() -> String {
    error(
        "DENIED",
        "pushes are refused while free disk space is below the reserve",
    )
}

/// Whether a raw response is the refusal.
fn is_denied(response: &str) -> bool {
    response.starts_with("HTTP/1.1 403 Forbidden\r\n") && response.ends_with(&denied())
}

fn assert_denied(response: &Response<Vec<u8>>, what: impl Debug) {
    assert_eq!(response.status(), 403, "{what:?}");
    assert_eq!(response.body(), denied().as_bytes(), "{what:?}");
}

/// The offset that a GET of the session reports.
fn committed_offset(kuramoci: &Kuramoci, session: &str) -> u64 {
    let range = header(&send(kuramoci, "GET", session, &[]), "range").to_owned();
    range
        .strip_prefix("0-")
        .and_then(|last| last.parse::<i64>().ok())
        .and_then(|last| u64::try_from(last + 1).ok())
        .unwrap_or_else(|| panic!("unexpected range {range:?}"))
}

/// Free and total space, as Kuramoci counts them.
fn free_space(path: &Path) -> (u64, u64) {
    let stat = rustix::fs::statvfs(path).expect("read the free space");
    (stat.f_bavail * stat.f_frsize, stat.f_blocks * stat.f_frsize)
}

fn len(file: &Path) -> u64 {
    fs::metadata(file).expect("read the upload").len()
}

/// `len` bytes of `noise` over and over, written and synced, so that the
/// filesystem has allocated them when free space is measured next.
fn fill(path: &Path, noise: &[u8], len: u64) {
    let mut file = File::create(path).expect("create the filler");
    for _ in 0..len / noise.len() as u64 {
        file.write_all(noise).expect("write the filler");
    }
    file.sync_all().expect("sync the filler");
}

/// `len` bytes of `noise` over and over.
fn send_noise(stream: &mut TcpStream, noise: &[u8], len: u64) {
    for _ in 0..len / noise.len() as u64 {
        stream.write_all(noise).expect("send the body");
    }
}

/// Bytes that a filesystem cannot compress, from xorshift64.
/// `support::content` repeats every 256 bytes or less.
fn noise() -> Vec<u8> {
    let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
    (0..NOISE / 8)
        .flat_map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .collect()
}
