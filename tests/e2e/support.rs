use std::fmt::Write as _;
use std::fs;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::Connection;
use serde_json::{Map, Value, json};
use sha2::{Digest as _, Sha256, Sha512};
use tempfile::TempDir;
use ureq::http::{Request, Response};

/// How long a test waits for a response or an exit before it fails.
pub const TIMEOUT: Duration = Duration::from_secs(10);

pub const OK: &str = "HTTP/1.1 200 OK";

/// "Pushing Manifests" asks to accept manifests of 4 megabytes.
pub const LARGEST_MANIFEST: usize = 4 * 1024 * 1024;

/// On a port of its own choosing, so that tests can run in parallel. The
/// reserve of a byte keeps pushes from depending on how full the machine's
/// disk is, and still has each push check it. A later `--disk-reserve`
/// replaces it.
pub fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_kuramoci"));
    command.args(["--listen", "127.0.0.1:0", "--disk-reserve", "1"]);
    command
}

/// Held by `memory_is_bounded_by_the_manifest_pushes_in_memory`, which writes
/// large manifests to a temporary directory and then removes it, and by
/// `a_patch_stops_at_the_reserve_and_keeps_what_it_wrote`, whose attempts
/// other writers to that filesystem can spoil. A test that failed while it
/// held the lock leaves nothing to repair.
pub fn hold_free_space() -> MutexGuard<'static, ()> {
    static FREE_SPACE: Mutex<()> = Mutex::new(());
    FREE_SPACE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Killed on drop.
pub struct Kuramoci {
    child: Child,
    addr: SocketAddr,
    data_dir: Option<TempDir>,
}

impl Kuramoci {
    /// In a new data directory.
    pub fn start(args: &[&str]) -> Self {
        let data_dir = tempfile::tempdir().expect("create a data directory");
        let mut kuramoci = Self::start_in(data_dir.path(), args);
        kuramoci.data_dir = Some(data_dir);
        kuramoci
    }

    pub fn start_in(data_dir: &Path, args: &[&str]) -> Self {
        let mut command = command();
        command.arg("--data-dir").arg(data_dir).args(args);
        Self::spawn(command)
    }

    /// Waits until it listens.
    pub fn spawn(mut command: Command) -> Self {
        let mut child = command
            .stdout(Stdio::piped())
            .spawn()
            .expect("start kuramoci");
        let stdout = child.stdout.take().expect("stdout of kuramoci");
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("read the address");
        let addr = line
            .trim_end()
            .strip_prefix("listening on ")
            .and_then(|addr| addr.parse().ok())
            .unwrap_or_else(|| panic!("unexpected first line {line:?}"));
        Self {
            child,
            addr,
            data_dir: None,
        }
    }

    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.addr)
    }

    /// Opens a TCP connection that waits up to `TIMEOUT` for reads.
    pub fn connect(&self) -> TcpStream {
        let stream = TcpStream::connect(self.addr).expect("connect to kuramoci");
        stream
            .set_read_timeout(Some(TIMEOUT))
            .expect("set the read timeout");
        stream
    }

    /// Waits until `kuramoci` has accepted the connections opened so far, so
    /// that a signal cannot drop them from the listen backlog. It accepts in
    /// order, so it has once it answers a new connection.
    pub fn wait_until_accepted(&self) {
        let mut stream = self.connect();
        assert_eq!(get_v2(&mut stream), OK);
    }

    /// Sends SIGTERM.
    pub fn terminate(&self) {
        let pid = self.child.id().to_string();
        let kill = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(kill.expect("run kill").success(), "kill failed");
    }

    /// Waits until `kuramoci` refuses new connections, which shows that it has
    /// begun to shut down.
    pub fn wait_until_refusing(&self) {
        let deadline = Instant::now() + TIMEOUT;
        while TcpStream::connect(self.addr).is_ok() {
            assert!(Instant::now() < deadline, "kuramoci still accepts");
            thread::sleep(Duration::from_millis(10));
        }
    }

    /// Waits until `kuramoci` exits.
    pub fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("wait for kuramoci") {
                return status;
            }
            assert!(Instant::now() < deadline, "kuramoci did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Kuramoci {
    fn drop(&mut self) {
        // Fails only if the process has exited already.
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Only once the process has exited.
        drop(self.data_dir.take());
    }
}

/// A client that returns every response as it is: it neither turns 4xx and
/// 5xx into errors nor follows redirects.
pub fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .http_status_as_error(false)
        .max_redirects(0)
        .timeout_global(Some(TIMEOUT))
        .build()
        .into()
}

pub fn send_get_v2(stream: &mut TcpStream) {
    stream
        .write_all(b"GET /v2/ HTTP/1.1\r\nHost: kuramoci\r\n\r\n")
        .expect("send GET /v2/");
}

/// Reads the head of a response, and nothing of its body.
pub fn read_head(stream: &mut TcpStream) -> io::Result<String> {
    let mut head = Vec::new();
    let mut byte = [0];
    while !head.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte)?;
        head.push(byte[0]);
    }
    Ok(String::from_utf8_lossy(&head).into_owned())
}

/// Reads the head of a response and returns its status line.
pub fn read_status_line(stream: &mut TcpStream) -> io::Result<String> {
    let head = read_head(stream)?;
    Ok(head.lines().next().unwrap_or_default().to_owned())
}

/// Sends `GET /v2/` and returns the status line of the response.
pub fn get_v2(stream: &mut TcpStream) -> String {
    send_get_v2(stream);
    read_status_line(stream).expect("read the response to GET /v2/")
}

/// Reads until the server closes `stream` and returns what it sent.
pub fn read_until_closed(stream: &mut TcpStream) -> Vec<u8> {
    let mut received = Vec::new();
    stream
        .read_to_end(&mut received)
        .expect("connection closed by kuramoci");
    received
}

/// The body of an error response, "Error Codes".
pub fn error(code: &str, message: &str) -> String {
    format!(r#"{{"errors":[{{"code":"{code}","message":"{message}"}}]}}"#)
}

/// A name that contains every word that follows a name in a path, so that
/// only a path read from its end finds the endpoint.
pub const NAME: &str = "a/blobs/uploads/manifests/tags/list/referrers";

/// Returns the location of the session.
pub fn start_upload(kuramoci: &Kuramoci, repository: &str) -> String {
    let post = send(
        kuramoci,
        "POST",
        &format!("/v2/{repository}/blobs/uploads/"),
        &[],
    );
    assert_eq!(post.status(), 202);
    header(&post, "location").to_owned()
}

/// Pushes `content` as a blob with POST then PUT and returns its digest.
pub fn push_blob(kuramoci: &Kuramoci, repository: &str, content: &[u8]) -> String {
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

pub const OCI_MANIFEST: &str = "application/vnd.oci.image.manifest.v1+json";
pub const OCI_INDEX: &str = "application/vnd.oci.image.index.v1+json";
pub const DOCKER_MANIFEST: &str = "application/vnd.docker.distribution.manifest.v2+json";
pub const CONFIG: &str = "application/vnd.oci.image.config.v1+json";
pub const LAYER: &str = "application/vnd.oci.image.layer.v1.tar";
/// The config of an artifact without one, "Guidance for an Empty Descriptor"
/// of the Image Spec.
pub const EMPTY: &str = "application/vnd.oci.empty.v1+json";

/// Pushes the config and the layer of `image` and returns the manifest.
pub fn push_image(kuramoci: &Kuramoci, repository: &str, media_type: &str, seed: &str) -> Vec<u8> {
    for blob in image_blobs(seed) {
        push_blob(kuramoci, repository, &blob);
    }
    image(media_type, seed)
}

/// An image manifest of `media_type` that references the config and the
/// layer of `image_blobs`.
pub fn image(media_type: &str, seed: &str) -> Vec<u8> {
    let [config, layer] = image_blobs(seed);
    serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": media_type,
        "config": descriptor(CONFIG, &config),
        "layers": [descriptor(LAYER, &layer)],
    }))
    .expect("serialize the manifest")
}

/// A config and a layer that `seed` tells apart.
pub fn image_blobs(seed: &str) -> [Vec<u8>; 2] {
    [
        format!(r#"{{"seed":"{seed}"}}"#).into_bytes(),
        format!("layer {seed}").into_bytes(),
    ]
}

/// An image index of `media_type` that lists `manifests`, each with its
/// media type.
pub fn index(media_type: &str, manifests: &[(&str, &[u8])]) -> Vec<u8> {
    let manifests: Vec<Value> = manifests
        .iter()
        .map(|(media_type, manifest)| descriptor(media_type, manifest))
        .collect();
    serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": media_type,
        "manifests": manifests,
    }))
    .expect("serialize the index")
}

/// A manifest of `media_type` with `subject`, the empty config or no
/// manifests, and `fields`.
pub fn referrer(media_type: &str, subject: &str, fields: Value) -> Vec<u8> {
    let base = json!({
        "schemaVersion": 2,
        "mediaType": media_type,
        "subject": { "mediaType": OCI_MANIFEST, "digest": subject, "size": 1 },
    });
    let parts = if media_type == OCI_INDEX {
        json!({ "manifests": [] })
    } else {
        json!({ "config": { "mediaType": EMPTY, "digest": sha256(b"{}"), "size": 2 }, "layers": [] })
    };
    with(
        &with(&serde_json::to_vec(&base).expect("serialize"), parts),
        fields,
    )
}

/// `manifest` with the properties of `fields` added or replaced.
pub fn with(manifest: &[u8], fields: Value) -> Vec<u8> {
    let mut manifest: Map<String, Value> = serde_json::from_slice(manifest).expect("an object");
    let Value::Object(fields) = fields else {
        panic!("not an object: {fields}");
    };
    manifest.extend(fields);
    serde_json::to_vec(&manifest).expect("serialize the manifest")
}

pub fn descriptor(media_type: &str, content: &[u8]) -> Value {
    json!({
        "mediaType": media_type,
        "digest": sha256(content),
        "size": content.len(),
    })
}

pub fn put(
    kuramoci: &Kuramoci,
    repository: &str,
    reference: &str,
    content_type: Option<&str>,
    manifest: &[u8],
) -> Response<Vec<u8>> {
    let path = format!("/v2/{repository}/manifests/{reference}");
    let mut request = Request::builder().method("PUT").uri(kuramoci.url(&path));
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let request = request.body(manifest).expect("build the request");
    read(agent().run(request).expect(&path))
}

/// "Mounting a blob from another repository", as the conformance suite sends
/// it: `from` first, and `/` and `:` percent-encoded.
pub fn mount(
    kuramoci: &Kuramoci,
    name: &str,
    digest: &str,
    from: Option<&str>,
) -> Response<Vec<u8>> {
    let from = from.map_or_else(String::new, |from| {
        format!("from={}&", from.replace('/', "%2F"))
    });
    let digest = digest.replace(':', "%3A");
    let path = format!("/v2/{name}/blobs/uploads/?{from}mount={digest}");
    send(kuramoci, "POST", &path, &[])
}

pub fn assert_blob_unknown(put: &Response<Vec<u8>>) {
    assert_eq!(put.status(), 400);
    let blob_unknown = error(
        "MANIFEST_BLOB_UNKNOWN",
        "manifest references a manifest or blob unknown to registry",
    );
    assert_eq!(put.body(), blob_unknown.as_bytes());
}

pub fn delete(kuramoci: &Kuramoci, path: &str) -> Response<Vec<u8>> {
    send(kuramoci, "DELETE", path, &[])
}

/// "Upon success, the registry MUST respond with a `202 Accepted` code."
pub fn assert_accepted(response: &Response<Vec<u8>>) {
    let body = String::from_utf8_lossy(response.body());
    assert_eq!(response.status(), 202, "{body}");
    assert_eq!(body, "");
}

pub fn send_body(kuramoci: &Kuramoci, method: &str, path: &str, body: &[u8]) -> Response<Vec<u8>> {
    let request = Request::builder()
        .method(method)
        .uri(kuramoci.url(path))
        .header("content-type", "application/octet-stream")
        .body(body)
        .expect("build the request");
    read(agent().run(request).expect(path))
}

pub fn send(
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

pub fn read(response: Response<ureq::Body>) -> Response<Vec<u8>> {
    let (parts, mut body) = response.into_parts();
    let body = body.read_to_vec().expect("read the body");
    Response::from_parts(parts, body)
}

/// The URI reference of a `Link` header with `rel="next"`.
pub fn link_target(link: &str) -> &str {
    link.strip_prefix('<')
        .and_then(|link| link.strip_suffix(r#">; rel="next""#))
        .unwrap_or_else(|| panic!("unexpected Link header {link:?}"))
}

/// Empty if the header is missing.
pub fn header<'a>(response: &'a Response<Vec<u8>>, name: &str) -> &'a str {
    response
        .headers()
        .get(name)
        .map_or("", |value| value.to_str().expect("a visible ASCII value"))
}

pub const MANIFEST_UNKNOWN: (&str, &str) = ("MANIFEST_UNKNOWN", "manifest unknown to registry");
pub const BLOB_UNKNOWN: (&str, &str) = ("BLOB_UNKNOWN", "blob unknown to registry");

/// With GET and HEAD: both answer 404, the GET with the error `code`.
pub fn assert_unknown(kuramoci: &Kuramoci, path: &str, (code, message): (&str, &str)) {
    let get = send(kuramoci, "GET", path, &[]);
    assert_eq!(get.status(), 404, "{path}");
    assert_eq!(get.body(), error(code, message).as_bytes(), "{path}");
    let head = send(kuramoci, "HEAD", path, &[]);
    assert_eq!(head.status(), 404, "{path}");
    assert_eq!(head.body(), b"", "{path}");
}

pub fn blob_file(data_dir: &Path, digest: &str) -> PathBuf {
    data_dir.join("blobs").join(digest.replace(':', "/"))
}

pub fn database(data_dir: &Path) -> Connection {
    Connection::open(data_dir.join("kuramoci.db")).expect("open the database")
}

/// The names of the repositories, in order.
pub fn repositories(data_dir: &Path) -> Vec<String> {
    let database = database(data_dir);
    let mut select = database
        .prepare("SELECT name FROM repositories ORDER BY name")
        .expect("prepare a query");
    select
        .query_map([], |row| row.get(0))
        .expect("query the repositories")
        .collect::<Result<_, _>>()
        .expect("read the repositories")
}

/// The kind and digest of each reference of a manifest of `repository`.
pub fn references_of(data_dir: &Path, repository: &str, manifest: &str) -> Vec<(String, String)> {
    let database = database(data_dir);
    let mut select = database
        .prepare(
            "SELECT refs.kind, refs.digest FROM manifest_references AS refs
             JOIN repositories ON repositories.id = refs.repository_id
             WHERE repositories.name = ?1 AND refs.manifest = ?2
             ORDER BY refs.kind, refs.digest",
        )
        .expect("prepare a query");
    select
        .query_map([repository, manifest], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query the references")
        .collect::<Result<_, _>>()
        .expect("read the references")
}

pub fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + TIMEOUT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Bytes that do not repeat every few bytes.
pub fn content(len: usize) -> Vec<u8> {
    let mut byte: u8 = 1;
    (0..len)
        .map(|_| {
            byte = byte.wrapping_mul(31).wrapping_add(7);
            byte
        })
        .collect()
}

pub fn sha256(content: &[u8]) -> String {
    format!("sha256:{}", hex(&Sha256::digest(content)))
}

pub fn sha512(content: &[u8]) -> String {
    format!("sha512:{}", hex(&Sha512::digest(content)))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

/// Sends a request with a body of 7 bytes, but only its first 3.
pub fn send_part(kuramoci: &Kuramoci, method: &str, path: &str) -> TcpStream {
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: kuramoci\r\nContent-Length: 7\r\n\r\ncon"
    )
    .expect("send part of a request");
    stream
}

/// The number of files in `uploads/`.
pub fn uploads(data_dir: &Path) -> usize {
    fs::read_dir(data_dir.join("uploads"))
        .expect("read uploads")
        .count()
}
