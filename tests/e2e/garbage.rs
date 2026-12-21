//! Garbage collection while Kuramoci serves, as ADR 2 decides, with the
//! retention policy of ADR 5.

use std::io;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::support::{
    BLOB_UNKNOWN, Kuramoci, LAYER, MANIFEST_UNKNOWN, OCI_INDEX, OCI_MANIFEST, TIMEOUT, agent,
    assert_accepted, assert_unknown, blob_file, content, database, delete, descriptor, image,
    image_blobs, index, mount, push_blob, push_image, put, referrer, send, sha256, wait_until,
    with,
};

const GRACE_PERIOD: Duration = Duration::from_secs(3);

/// `GRACE_PERIOD`, and a run every second.
const OPTIONS: [&str; 4] = ["--grace-period", "3", "--gc-interval", "1"];

/// A blob that no manifest references goes from `blobs/` once its grace
/// period has passed since its push, and not before. A damaged blob counts
/// like any other (ADR 1, point 3).
#[test]
fn removes_an_unreferenced_blob_after_its_grace_period() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &OPTIONS);
    // Once the grace period after the start has passed, only that of the
    // blobs keeps them.
    thread::sleep(GRACE_PERIOD);
    let since = Instant::now();
    let intact = push_blob(&kuramoci, "a", b"intact");
    let damaged = push_blob(&kuramoci, "a", b"damaged");
    let marked = database(data_dir.path())
        .execute("UPDATE blobs SET damaged = 1 WHERE digest = ?1", [&damaged])
        .expect("mark the blob damaged");
    assert_eq!(marked, 1);
    let files = [&intact, &damaged].map(|digest| blob_file(data_dir.path(), digest));
    assert_removed_after_grace_period("the blob files", since, &files, |file| {
        if file.exists() {
            Lookup::Found
        } else {
            Lookup::NotFound
        }
    });
    assert_unknown(&kuramoci, &format!("/v2/a/blobs/{intact}"), BLOB_UNKNOWN);
    let rows: i64 = database(data_dir.path())
        .query_row("SELECT count(*) FROM blobs", [], |row| row.get(0))
        .expect("count the blobs");
    assert_eq!(rows, 0);
}

/// A mount counts as a push of the blob to the repository that mounts it
/// (ADR 2, point 1), so its row there stays for a grace period after the
/// mount, and the file goes with the last row.
#[test]
fn removes_a_mounted_blob_after_its_grace_period() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &OPTIONS);
    thread::sleep(GRACE_PERIOD);
    let since = Instant::now();
    let digest = push_blob(&kuramoci, "a", b"mounted");
    assert_eq!(mount(&kuramoci, "b", &digest, Some("a")).status(), 201);
    let rows = ["a", "b"].map(|repository| format!("/v2/{repository}/blobs/{digest}"));
    assert_removed_after_grace_period("the rows", since, &rows, |path| look(&kuramoci, path));
    wait_until("the blob file is deleted", || {
        !blob_file(data_dir.path(), &digest).exists()
    });
}

/// A restart forgets the recent roots, so nothing is removed for a grace
/// period after a start (ADR 2, point 2). Then what no root reaches goes: a
/// blob that no manifest references, and a manifest pushed by digest only,
/// with its blobs (ADR 5, point 1).
#[test]
fn removes_nothing_for_a_grace_period_after_a_start() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let blob = push_blob(&kuramoci, "a", b"unreferenced");
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "untagged");
    let digest = sha256(&image);
    assert_eq!(put(&kuramoci, "a", &digest, None, &image).status(), 201);
    drop(kuramoci);

    let since = Instant::now();
    let kuramoci = Kuramoci::start_in(data_dir.path(), &OPTIONS);
    let mut paths = vec![
        format!("/v2/a/manifests/{digest}"),
        format!("/v2/a/blobs/{blob}"),
    ];
    paths.extend(blob_paths("a", "untagged"));
    assert_removed_after_grace_period("the untagged content", since, &paths, |path| {
        look(&kuramoci, path)
    });
    assert_unknown(&kuramoci, &paths[0], MANIFEST_UNKNOWN);
    wait_until("the blob file is deleted", || {
        !blob_file(data_dir.path(), &blob).exists()
    });
}

/// A referrer stays while its subject is kept, here by a tag, beyond its
/// own grace period. Once the subject is deleted, a referrer whose grace
/// period has passed goes, and one pushed since goes once its grace period
/// has passed (ADR 5, point 3), and with the last of them, their config.
#[test]
fn keeps_a_referrer_while_its_subject_is_kept() {
    let kuramoci = Kuramoci::start(&OPTIONS);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "subject");
    assert_eq!(put(&kuramoci, "a", "latest", None, &image).status(), 201);
    let subject = sha256(&image);
    let config = push_blob(&kuramoci, "a", b"{}");
    let old = push_referrer(&kuramoci, &subject, "old");
    let sentinel = push_sentinel(&kuramoci, "a");
    assert_kept(&kuramoci, &sentinel, std::slice::from_ref(&old));
    assert_eq!(referrers(&kuramoci, &subject).len(), 1);

    let since = Instant::now();
    let new = push_referrer(&kuramoci, &subject, "new");
    assert_accepted(&delete(&kuramoci, &format!("/v2/a/manifests/{subject}")));
    wait_until("the old referrer is removed", || gone(&kuramoci, &old));
    assert_removed_after_grace_period("the new referrer", since, &[new], |path| {
        look(&kuramoci, path)
    });
    assert_eq!(referrers(&kuramoci, &subject), Vec::<Value>::new());
    let config = format!("/v2/a/blobs/{config}");
    wait_until("the config is removed", || gone(&kuramoci, &config));
}

/// A manifest that loses its last tag, because the tag moved or was deleted,
/// can be pulled by digest for a grace period, then answers 404 (ADR 5,
/// point 2). Its blobs go with it, except a layer that the manifest the tag
/// moved to references too.
#[test]
fn keeps_a_manifest_that_lost_its_tag_for_a_grace_period() {
    let kuramoci = Kuramoci::start(&OPTIONS);
    let moved = push_image(&kuramoci, "a", OCI_MANIFEST, "moved");
    assert_eq!(put(&kuramoci, "a", "latest", None, &moved).status(), 201);
    let deleted = push_image(&kuramoci, "a", OCI_MANIFEST, "deleted");
    assert_eq!(put(&kuramoci, "a", "old", None, &deleted).status(), 201);
    // Past the grace period of the pushes, so that only the loss of the tags
    // keeps the manifests then.
    thread::sleep(GRACE_PERIOD + Duration::from_millis(500));

    let since = Instant::now();
    let [config, _] = image_blobs("current");
    push_blob(&kuramoci, "a", &config);
    let current = with(
        &image(OCI_MANIFEST, "current"),
        json!({ "layers": [descriptor(LAYER, b"layer moved")] }),
    );
    assert_eq!(put(&kuramoci, "a", "latest", None, &current).status(), 201);
    assert_accepted(&delete(&kuramoci, "/v2/a/manifests/old"));
    let untagged =
        [&moved, &deleted].map(|manifest| format!("/v2/a/manifests/{}", sha256(manifest)));
    for path in &untagged {
        assert_eq!(send(&kuramoci, "GET", path, &[]).status(), 200, "{path}");
    }
    let sentinel = push_sentinel(&kuramoci, "a");
    assert_removed_after_grace_period("the untagged manifests", since, &untagged, |path| {
        look(&kuramoci, path)
    });
    for path in &untagged {
        assert_unknown(&kuramoci, path, MANIFEST_UNKNOWN);
    }
    let mut blobs = blob_paths("a", "deleted").to_vec();
    blobs.push(format!("/v2/a/blobs/{}", sha256(br#"{"seed":"moved"}"#)));
    wait_until("their blobs are removed", || {
        blobs.iter().all(|path| gone(&kuramoci, path))
    });
    let kept = [
        "/v2/a/manifests/latest".to_owned(),
        format!("/v2/a/blobs/{}", sha256(&config)),
        format!("/v2/a/blobs/{}", sha256(b"layer moved")),
    ];
    assert_kept(&kuramoci, &sentinel, &kept);
}

/// A tagged index keeps the manifests it lists that the repository holds,
/// also those pushed after it (ADR 3, point 2), with their blobs, beyond
/// their grace period. A manifest that it does not list goes, and so does a
/// blob whose digest it lists as a manifest: only image manifests keep blobs
/// (ADR 5, point 3, and ADR 3).
#[test]
fn keeps_the_manifests_that_a_tagged_index_lists() {
    let kuramoci = Kuramoci::start(&OPTIONS);
    let [amd64, arm64] = ["amd64", "arm64"].map(|seed| image(OCI_MANIFEST, seed));
    let index = index(
        OCI_INDEX,
        &[
            (OCI_MANIFEST, &amd64),
            (OCI_MANIFEST, &arm64),
            (OCI_MANIFEST, b"not pushed"),
            (LAYER, b"listed as a manifest"),
        ],
    );
    assert_eq!(put(&kuramoci, "a", "latest", None, &index).status(), 201);
    let mut kept = vec!["/v2/a/manifests/latest".to_owned()];
    for seed in ["amd64", "arm64"] {
        let image = push_image(&kuramoci, "a", OCI_MANIFEST, seed);
        let digest = sha256(&image);
        assert_eq!(put(&kuramoci, "a", &digest, None, &image).status(), 201);
        kept.push(format!("/v2/a/manifests/{digest}"));
        kept.extend(blob_paths("a", seed));
    }
    let unlisted = push_image(&kuramoci, "a", OCI_MANIFEST, "unlisted");
    let digest = sha256(&unlisted);
    assert_eq!(put(&kuramoci, "a", &digest, None, &unlisted).status(), 201);
    let listed_blob = push_blob(&kuramoci, "a", b"listed as a manifest");
    let sentinel = push_sentinel(&kuramoci, "a");

    let mut removed = vec![
        format!("/v2/a/manifests/{digest}"),
        format!("/v2/a/blobs/{listed_blob}"),
    ];
    removed.extend(blob_paths("a", "unlisted"));
    wait_until("the unlisted content is removed", || {
        removed.iter().all(|path| gone(&kuramoci, path))
    });
    assert_kept(&kuramoci, &sentinel, &kept);
}

/// The repositories that hold a blob share its file (ADR 1, point 2). One
/// whose manifests do not keep the blob loses its row, and the file stays
/// while another repository keeps the blob (ADR 5, point 4).
#[test]
fn keeps_the_file_of_a_blob_that_another_repository_keeps() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &OPTIONS);
    let layer = content(1000);
    let since = Instant::now();
    let digest = push_blob(&kuramoci, "a", &layer);
    assert_eq!(mount(&kuramoci, "b", &digest, Some("a")).status(), 201);
    let [config, _] = image_blobs("b");
    push_blob(&kuramoci, "b", &config);
    let image = with(
        &image(OCI_MANIFEST, "b"),
        json!({ "layers": [descriptor(LAYER, &layer)] }),
    );
    assert_eq!(put(&kuramoci, "b", "latest", None, &image).status(), 201);
    let sentinel = push_sentinel(&kuramoci, "b");

    let (a, b) = (
        format!("/v2/a/blobs/{digest}"),
        format!("/v2/b/blobs/{digest}"),
    );
    assert_removed_after_grace_period("the row in a", since, &[a], |path| look(&kuramoci, path));
    assert_kept(&kuramoci, &sentinel, std::slice::from_ref(&b));
    assert!(blob_file(data_dir.path(), &digest).exists());
    assert_eq!(send(&kuramoci, "GET", &b, &[]).body(), &layer);

    let manifest = format!("/v2/b/manifests/{}", sha256(&image));
    assert_accepted(&delete(&kuramoci, &manifest));
    wait_until("the file is deleted", || {
        !blob_file(data_dir.path(), &digest).exists()
    });
    assert_unknown(&kuramoci, &b, BLOB_UNKNOWN);
}

/// A `HEAD` that finds a blob or a manifest confirms it in its repository,
/// so that it stays there for another grace period (ADR 2, point 1). The
/// row of the blob in another repository goes once its own grace period has
/// passed (ADR 5, point 4).
#[test]
fn a_head_renews_the_grace_period_in_its_repository() {
    let kuramoci = Kuramoci::start(&OPTIONS);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "confirmed");
    let digest = sha256(&image);
    assert_eq!(put(&kuramoci, "a", &digest, None, &image).status(), 201);
    let blob = push_blob(&kuramoci, "a", b"confirmed");
    let confirmed = [
        format!("/v2/a/blobs/{blob}"),
        format!("/v2/a/manifests/{digest}"),
    ];
    let mut last = Instant::now();
    let mut confirm = || {
        last = Instant::now();
        for path in &confirmed {
            assert_eq!(send(&kuramoci, "HEAD", path, &[]).status(), 200, "{path}");
        }
    };
    confirm();
    let sentinel = push_sentinel(&kuramoci, "a");
    confirm();
    let since = Instant::now();
    assert_eq!(mount(&kuramoci, "b", &blob, Some("a")).status(), 201);
    let other = [format!("/v2/b/blobs/{blob}")];
    assert_removed_after_grace_period("the row in b", since, &other, |path| {
        confirm();
        look(&kuramoci, path)
    });
    wait_until("the sentinel is removed", || {
        confirm();
        sentinel.iter().all(|path| gone(&kuramoci, path))
    });
    confirm();

    assert_removed_after_grace_period("the confirmed content", last, &confirmed, |path| {
        look(&kuramoci, path)
    });
}

/// Checks that `look` finds all of `items` until the grace period has
/// passed since `since`, where one that broke off counts as removed, and
/// waits until it finds none of them, each `NotFound`.
fn assert_removed_after_grace_period<T>(
    what: &str,
    since: Instant,
    items: &[T],
    mut look: impl FnMut(&T) -> Lookup,
) {
    let deadline = Instant::now() + GRACE_PERIOD + TIMEOUT;
    loop {
        let found: Vec<Lookup> = items.iter().map(&mut look).collect();
        let elapsed = since.elapsed();
        let removed = found
            .iter()
            .filter(|found| **found != Lookup::Found)
            .count();
        assert!(
            removed == 0 || elapsed >= GRACE_PERIOD,
            "{removed} of {what} removed after {elapsed:?}"
        );
        if found.iter().all(|found| *found == Lookup::NotFound) {
            return;
        }
        assert!(Instant::now() < deadline, "timed out: {what}");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Pushes an empty index by digest, and then a blob, to `repository` after
/// the content that a test checks, and returns their paths. A run finds the
/// manifests of a repository that no root reaches in one read, and later the
/// blobs that no manifest references in another. So once the index is gone,
/// a run has looked for manifests to remove after the grace period of the
/// content ended, and once the blob is gone too, for blobs.
fn push_sentinel(kuramoci: &Kuramoci, repository: &str) -> [String; 2] {
    let index = index(OCI_INDEX, &[]);
    let digest = sha256(&index);
    assert_eq!(
        put(kuramoci, repository, &digest, None, &index).status(),
        201
    );
    let blob = push_blob(kuramoci, repository, b"sentinel");
    [
        format!("/v2/{repository}/manifests/{digest}"),
        format!("/v2/{repository}/blobs/{blob}"),
    ]
}

/// Waits until `sentinel` is gone, and checks that `paths` are kept.
fn assert_kept(kuramoci: &Kuramoci, sentinel: &[String], paths: &[String]) {
    wait_until("the sentinel is removed", || {
        sentinel.iter().all(|path| gone(kuramoci, path))
    });
    for path in paths {
        assert_eq!(send(kuramoci, "GET", path, &[]).status(), 200, "{path}");
    }
}

/// The paths of the blobs of the image that `seed` tells apart.
fn blob_paths(repository: &str, seed: &str) -> [String; 2] {
    image_blobs(seed).map(|blob| format!("/v2/{repository}/blobs/{}", sha256(&blob)))
}

/// What a `GET` of a blob or a manifest finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lookup {
    Found,
    NotFound,
    /// The response broke off, as that to a manifest removed while it is
    /// served does, also before its head. The next `GET` answers 404.
    BrokenOff,
}

/// A `GET`, which confirms nothing. The body is not read.
fn look(kuramoci: &Kuramoci, path: &str) -> Lookup {
    match agent().get(kuramoci.url(path)).call() {
        Ok(get) => match get.status().as_u16() {
            200 => Lookup::Found,
            404 => Lookup::NotFound,
            status => panic!("{path}: {status}"),
        },
        Err(ureq::Error::Io(err)) if err.kind() == io::ErrorKind::UnexpectedEof => {
            Lookup::BrokenOff
        }
        Err(err) => panic!("{path}: {err}"),
    }
}

/// Whether a `GET` answers 404.
fn gone(kuramoci: &Kuramoci, path: &str) -> bool {
    look(kuramoci, path) == Lookup::NotFound
}

/// Pushes a referrer of `subject` to `a` by digest and returns its path.
fn push_referrer(kuramoci: &Kuramoci, subject: &str, name: &str) -> String {
    let artifact_type = format!("application/vnd.example.{name}");
    let manifest = referrer(
        OCI_MANIFEST,
        subject,
        json!({ "artifactType": artifact_type }),
    );
    let digest = sha256(&manifest);
    assert_eq!(put(kuramoci, "a", &digest, None, &manifest).status(), 201);
    format!("/v2/a/manifests/{digest}")
}

/// The descriptors that list the referrers of `subject` in `a`.
fn referrers(kuramoci: &Kuramoci, subject: &str) -> Vec<Value> {
    let list = send(kuramoci, "GET", &format!("/v2/a/referrers/{subject}"), &[]);
    assert_eq!(list.status(), 200);
    let list: Value = serde_json::from_slice(list.body()).expect("a JSON body");
    serde_json::from_value(list["manifests"].clone()).expect("a list of descriptors")
}
