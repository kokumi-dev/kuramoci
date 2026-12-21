//! Blob files found missing or damaged, ADR 1, point 3. Such a blob counts as
//! absent in every repository that holds it, until a push replaces its file.

use std::fs::{self, File};
use std::io::Write;
use std::net::TcpStream;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use serde_json::json;
use tempfile::TempDir;

use crate::support::{
    CONFIG, Kuramoci, LAYER, OCI_MANIFEST, assert_blob_unknown, command, content, descriptor,
    error, header, mount, push_blob, put, read_head, read_until_closed, send, sha256,
};

/// By default, hyper polls the next part of a body only while it holds less
/// than 417,792 bytes, and writes to the connection otherwise. The parts before
/// the last 64 KiB one hold more, so that a pull sends the head and part of
/// the layer before it reads the last part.
const LAYER_SIZE: usize = 1024 * 1024;

/// A layer that `a` and `b` hold, with the config of an image of it, and that
/// `c` holds by a mount.
struct Image {
    kuramoci: Kuramoci,
    /// Holds the data directory, `data`, and what kuramoci writes to stderr,
    /// `stderr`.
    dir: TempDir,
    layer: Vec<u8>,
    digest: String,
    manifest: Vec<u8>,
}

impl Image {
    fn push(layer_size: usize) -> Self {
        let dir = tempfile::tempdir().expect("create a directory");
        let stderr = File::create(dir.path().join("stderr")).expect("create a file");
        let mut command = command();
        command
            .arg("--data-dir")
            .arg(dir.path().join("data"))
            .stderr(stderr);
        let kuramoci = Kuramoci::spawn(command);
        let (config, layer) = (b"{}", content(layer_size));
        for repository in ["a", "b"] {
            push_blob(&kuramoci, repository, config);
            push_blob(&kuramoci, repository, &layer);
        }
        let digest = sha256(&layer);
        assert_eq!(mount(&kuramoci, "c", &digest, Some("a")).status(), 201);
        let manifest = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "mediaType": OCI_MANIFEST,
            "config": descriptor(CONFIG, config),
            "layers": [descriptor(LAYER, &layer)],
        }))
        .expect("serialize the manifest");
        Self {
            kuramoci,
            dir,
            layer,
            digest,
            manifest,
        }
    }

    fn file(&self) -> PathBuf {
        let encoded = self
            .digest
            .strip_prefix("sha256:")
            .expect("a sha256 digest");
        self.dir.path().join("data/blobs/sha256").join(encoded)
    }

    /// The lines that kuramoci wrote to stderr about damage.
    fn damage_reports(&self) -> Vec<String> {
        let stderr = fs::read_to_string(self.dir.path().join("stderr")).expect("read stderr");
        stderr
            .lines()
            .filter(|line| line.contains("damaged"))
            .map(str::to_owned)
            .collect()
    }

    /// Kuramoci marks the rows once, when it finds the damage.
    fn assert_reported(&self, damage: &str) {
        let report = format!(
            "kuramoci: blob {} is damaged, {damage}; it counts as absent until it is pushed again",
            self.digest
        );
        assert_eq!(self.damage_reports(), [report]);
    }

    fn change_last_byte(&self) {
        let file = File::options()
            .write(true)
            .open(self.file())
            .expect("open the layer");
        let last = self.layer.len() - 1;
        file.write_all_at(&[!self.layer[last]], last as u64)
            .expect("change a byte");
    }

    fn path(&self, repository: &str) -> String {
        format!("/v2/{repository}/blobs/{}", self.digest)
    }

    /// Sends a GET of the layer in `a`, with `range` if there is one, on a
    /// connection of its own. Returns the connection once the head of the
    /// response has arrived, with the head. kuramoci closes the connection
    /// after the response, so that a response sent in full ends the read too.
    fn start_pull(&self, range: Option<&str>) -> (TcpStream, String) {
        let mut stream = self.kuramoci.connect();
        let path = self.path("a");
        let range = range.map_or_else(String::new, |range| format!("Range: {range}\r\n"));
        write!(
            stream,
            "GET {path} HTTP/1.1\r\nHost: kuramoci\r\nConnection: close\r\n{range}\r\n"
        )
        .expect("send a GET");
        let head = read_head(&mut stream).expect("read the head");
        (stream, head)
    }

    /// A pull of the whole layer whose last part changed. Kuramoci holds the
    /// last part back until the digest is checked, and closes the connection
    /// when the content does not match: the client gets a broken transfer,
    /// and not the changed byte.
    fn assert_broken_pull(&self, range: Option<&str>, status: &str) {
        let (mut stream, head) = self.start_pull(range);
        let body = read_until_closed(&mut stream);
        assert!(head.starts_with(&format!("{status}\r\n")), "{head}");
        let content_length = format!("\r\ncontent-length: {}\r\n", self.layer.len());
        assert!(head.contains(&content_length), "{head}");
        assert!(
            !body.is_empty() && body.len() < self.layer.len(),
            "{}",
            body.len()
        );
        assert!(self.layer.starts_with(&body), "sent changed content");
    }

    /// Once the damage is found through `a`. A manifest push looks at the
    /// marks only, not at the file, so its refusal in `b` shows that `b`'s
    /// row is marked too.
    fn assert_absent(&self) {
        for repository in ["a", "b"] {
            let push = put(&self.kuramoci, repository, "latest", None, &self.manifest);
            assert_blob_unknown(&push);
        }
        for (name, from) in [("d", "a"), ("d", "b"), ("d", "c"), ("a", "b")] {
            let post = mount(&self.kuramoci, name, &self.digest, Some(from));
            assert_eq!(post.status(), 202, "{name} from {from}");
        }
        let blob_unknown = error("BLOB_UNKNOWN", "blob unknown to registry");
        for repository in ["a", "b", "c", "d"] {
            let path = self.path(repository);
            let head = send(&self.kuramoci, "HEAD", &path, &[]);
            assert_eq!(head.status(), 404, "HEAD {path}");
            for range in [&[][..], &[("range", "bytes=0-99")]] {
                let get = send(&self.kuramoci, "GET", &path, range);
                assert_eq!(get.status(), 404, "GET {path} {range:?}");
                assert_eq!(get.body(), blob_unknown.as_bytes(), "GET {path} {range:?}");
            }
        }
    }

    /// A push to `a` replaces the file that every repository shares, and
    /// clears every mark.
    fn assert_repaired_by_a_push(&self) {
        push_blob(&self.kuramoci, "a", &self.layer);
        self.assert_unmarked();
        for repository in ["a", "b", "c"] {
            let get = send(&self.kuramoci, "GET", &self.path(repository), &[]);
            assert_eq!(get.status(), 200, "{repository}");
            assert!(get.body() == &self.layer, "{repository}");
        }
        for repository in ["a", "b"] {
            let push = put(&self.kuramoci, repository, "latest", None, &self.manifest);
            assert_eq!(push.status(), 201, "{repository}");
        }
        assert_eq!(
            mount(&self.kuramoci, "d", &self.digest, Some("c")).status(),
            201
        );
    }

    /// A HEAD answers 404 for a marked row.
    fn assert_unmarked(&self) {
        let size = self.layer.len().to_string();
        for repository in ["a", "b", "c"] {
            let head = send(&self.kuramoci, "HEAD", &self.path(repository), &[]);
            assert_eq!(head.status(), 200, "{repository}");
            assert_eq!(header(&head, "content-length"), size, "{repository}");
        }
    }
}

/// Found by the first HEAD or GET that opens the file.
#[test]
fn a_missing_file_counts_as_absent() {
    let image = Image::push(LAYER_SIZE);
    fs::remove_file(image.file()).expect("delete the layer");

    let head = send(&image.kuramoci, "HEAD", &image.path("a"), &[]);
    assert_eq!(head.status(), 404);
    image.assert_absent();
    image.assert_reported("its file is missing");
    image.assert_repaired_by_a_push();
}

/// Found by the first HEAD or GET that opens the file, also by a `Range`
/// request.
#[test]
fn a_file_of_another_length_counts_as_absent() {
    let image = Image::push(LAYER_SIZE);
    File::options()
        .write(true)
        .open(image.file())
        .and_then(|file| file.set_len(1000))
        .expect("truncate the layer");

    let range = send(
        &image.kuramoci,
        "GET",
        &image.path("a"),
        &[("range", "bytes=0-99")],
    );
    assert_eq!(range.status(), 404);
    image.assert_absent();
    image.assert_reported(&format!("its file holds 1000 bytes, not {LAYER_SIZE}"));
    image.assert_repaired_by_a_push();
}

/// Only a pull of the whole blob checks its content. Until one does, a HEAD
/// and a pull of a smaller part see nothing wrong.
#[test]
fn a_full_pull_finds_a_changed_byte() {
    let image = Image::push(LAYER_SIZE);
    image.change_last_byte();
    let path = image.path("a");
    assert_eq!(send(&image.kuramoci, "HEAD", &path, &[]).status(), 200);
    let range = send(&image.kuramoci, "GET", &path, &[("range", "bytes=-1")]);
    assert_eq!(range.status(), 206);
    assert_eq!(range.body(), &[!image.layer[LAYER_SIZE - 1]], "unchecked");

    image.assert_broken_pull(None, "HTTP/1.1 200 OK");
    image.assert_absent();
    image.assert_reported("its content does not match the digest");
    image.assert_repaired_by_a_push();
}

/// A `Range` that covers the whole blob reads all of its content, which is
/// checked as in a pull without `Range`.
#[test]
fn a_range_of_the_whole_blob_finds_a_changed_byte() {
    let image = Image::push(LAYER_SIZE);
    image.change_last_byte();

    image.assert_broken_pull(Some("bytes=0-"), "HTTP/1.1 206 Partial Content");
    image.assert_absent();
    image.assert_reported("its content does not match the digest");
    image.assert_repaired_by_a_push();
}

/// A push can replace the file while a pull still reads the damaged one. The
/// pull fails at the end, and finds that the file it read is no longer the
/// blob's: nothing is marked.
#[test]
fn does_not_mark_the_file_that_replaced_a_damaged_one() {
    // Far more than kuramoci and the sockets of a connection buffer while the
    // client reads nothing, so that the pull stops before the end until the
    // client reads on. A pull that reached the end before the push would mark
    // the damaged file, which the reports below show.
    let image = Image::push(16 * 1024 * 1024);
    image.change_last_byte();

    let (mut stream, head) = image.start_pull(None);
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "{head}");
    push_blob(&image.kuramoci, "a", &image.layer);
    let body = read_until_closed(&mut stream);
    assert!(body.len() < image.layer.len(), "{}", body.len());
    image.assert_unmarked();
    assert_eq!(image.damage_reports(), Vec::<String>::new());
}
