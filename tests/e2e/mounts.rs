//! "Mounting a blob from another repository", ADR 1, points 2 and 3.

use std::fs;

use serde_json::Value;
use ureq::http::Response;

use crate::support::{
    Kuramoci, NAME, OCI_MANIFEST, assert_blob_unknown, content, database, error, header, push_blob,
    push_image, put, repositories, send, send_body, sha256, uploads,
};

/// The repositories share the file of the blob (ADR 1, point 2).
#[test]
fn mounts_a_blob_from_another_repository() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(1000);
    let digest = push_blob(&kuramoci, "a/b", &content);

    let post = mount(&kuramoci, NAME, &digest, Some("a/b"));
    assert_eq!(
        post.status(),
        201,
        "{}",
        String::from_utf8_lossy(post.body())
    );
    let location = format!("/v2/{NAME}/blobs/{digest}");
    assert_eq!(header(&post, "location"), location);
    assert_eq!(header(&post, "docker-content-digest"), digest);
    let get = send(&kuramoci, "GET", &location, &[]);
    assert_eq!(get.status(), 200);
    assert_eq!(get.body(), &content);
    assert_eq!(repositories(data_dir.path()), ["a/b", NAME]);
    let blobs = fs::read_dir(data_dir.path().join("blobs/sha256")).expect("read blobs");
    assert_eq!(blobs.count(), 1);
    assert_eq!(uploads(data_dir.path()), 0);
}

/// The row of a mount is committed when kuramoci answers.
#[test]
fn keeps_a_mounted_blob_across_a_restart() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = push_blob(&kuramoci, "a", b"content");
    assert_eq!(mount(&kuramoci, "b", &digest, Some("a")).status(), 201);
    // Killed, without the chance to clean up that SIGTERM gives.
    drop(kuramoci);

    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let get = send(&kuramoci, "GET", &format!("/v2/b/blobs/{digest}"), &[]);
    assert_eq!(get.status(), 200);
    assert_eq!(get.body(), b"content");
}

/// A mount that fails starts a session, as a POST without `mount` does, and
/// changes nothing else. A mount uses neither a `digest` nor the body.
#[test]
fn starts_a_session_for_a_blob_it_cannot_mount() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = push_blob(&kuramoci, "a", b"content");
    let missing = sha256(b"missing");
    let other_algorithm = "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564";
    for (mounted, from) in [
        (digest.as_str(), None),
        (&digest, Some("unknown")),
        (&digest, Some("b")),
        (&missing, Some("a")),
        (other_algorithm, Some("a")),
    ] {
        let post = mount(&kuramoci, "b", mounted, from);
        assert_eq!(post.status(), 202, "{mounted} from {from:?}");
        let session = header(&post, "location");
        assert!(session.starts_with("/v2/b/blobs/uploads/"), "{session}");
        let get = send(&kuramoci, "GET", &format!("/v2/b/blobs/{mounted}"), &[]);
        assert_eq!(get.status(), 404, "{mounted} from {from:?}");
    }
    assert_eq!(repositories(data_dir.path()), ["a"]);

    let path = format!("/v2/b/blobs/uploads/?mount={digest}&from=unknown&digest={digest}");
    let post = send_body(&kuramoci, "POST", &path, b"content");
    assert_eq!(post.status(), 202);
    let blob = format!("/v2/b/blobs/{digest}");
    assert_eq!(send(&kuramoci, "GET", &blob, &[]).status(), 404);
    let session = header(&post, "location");
    let put = send_body(
        &kuramoci,
        "PUT",
        &format!("{session}?digest={digest}"),
        b"content",
    );
    assert_eq!(put.status(), 201);
    assert_eq!(send(&kuramoci, "GET", &blob, &[]).body(), b"content");
}

/// A repository may hold the blob already, also the one it comes from. The
/// blob still has to be in `from`.
#[test]
fn mounts_a_blob_that_the_repository_holds_already() {
    let kuramoci = Kuramoci::start(&[]);
    let digest = push_blob(&kuramoci, "a", b"content");
    push_blob(&kuramoci, "b", b"content");
    for (name, from) in [("a", "a"), ("b", "a")] {
        let post = mount(&kuramoci, name, &digest, Some(from));
        assert_eq!(post.status(), 201, "{name} from {from}");
        let location = format!("/v2/{name}/blobs/{digest}");
        assert_eq!(header(&post, "location"), location, "{name} from {from}");
    }
    assert_eq!(mount(&kuramoci, "b", &digest, Some("c")).status(), 202);
}

/// What a mount is for: a client finds the blobs of an image missing in `b`
/// and mounts them, so that `b` holds what the manifest references (ADR 1,
/// point 4).
#[test]
fn pushes_an_image_with_mounted_blobs() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    assert_blob_unknown(&put(&kuramoci, "b", "latest", Some(OCI_MANIFEST), &image));
    let manifest: Value = serde_json::from_slice(&image).expect("parse the manifest");
    for descriptor in [&manifest["config"], &manifest["layers"][0]] {
        let digest = descriptor["digest"].as_str().expect("a digest");
        let post = mount(&kuramoci, "b", digest, Some("a"));
        assert_eq!(post.status(), 201, "{digest}");
    }
    let pushed = put(&kuramoci, "b", "latest", Some(OCI_MANIFEST), &image);
    assert_eq!(
        pushed.status(),
        201,
        "{}",
        String::from_utf8_lossy(pushed.body())
    );
}

/// Damage is a property of the file that the repositories share (ADR 1,
/// points 2 and 3). A damaged row of the digest, in `from`, in the repository
/// it would be mounted to or in a third one, keeps the blob from being
/// mounted until a new push clears the marks.
#[test]
fn does_not_mount_a_damaged_blob() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = push_blob(&kuramoci, "a", b"content");
    push_blob(&kuramoci, "b", b"content");
    database(data_dir.path())
        .execute(
            "UPDATE blobs SET damaged = 1
             WHERE repository_id = (SELECT id FROM repositories WHERE name = 'a')",
            [],
        )
        .expect("mark the blob of a as damaged");

    let mounts = [("c", "a"), ("a", "b"), ("c", "b")];
    for (name, from) in mounts {
        let post = mount(&kuramoci, name, &digest, Some(from));
        assert_eq!(post.status(), 202, "{name} from {from}");
        let get = send(&kuramoci, "GET", &format!("/v2/{name}/blobs/{digest}"), &[]);
        assert_eq!(get.status(), 404, "{name} from {from}");
    }
    assert_eq!(repositories(data_dir.path()), ["a", "b"]);

    push_blob(&kuramoci, "a", b"content");
    for (name, from) in mounts {
        let post = mount(&kuramoci, name, &digest, Some(from));
        assert_eq!(post.status(), 201, "{name} from {from}");
        let get = send(&kuramoci, "GET", &format!("/v2/{name}/blobs/{digest}"), &[]);
        assert_eq!(get.status(), 200, "{name} from {from}");
    }
}

/// Checked also without `from`, before a session starts.
#[test]
fn refuses_invalid_mount_parameters() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let digest = sha256(b"content");
    let digest_invalid = error("DIGEST_INVALID", "invalid digest");
    let name_invalid = error("NAME_INVALID", "invalid repository name");
    for (query, body) in [
        ("mount=sha256:a&from=a".to_owned(), &digest_invalid),
        ("mount=sha256:a".to_owned(), &digest_invalid),
        ("mount=&from=a".to_owned(), &digest_invalid),
        (format!("mount={digest}&from=A"), &name_invalid),
        (format!("mount={digest}&from=a//b"), &name_invalid),
        (format!("mount={digest}&from="), &name_invalid),
    ] {
        let path = format!("/v2/b/blobs/uploads/?{query}");
        let post = send(&kuramoci, "POST", &path, &[]);
        assert_eq!(post.status(), 400, "{query}");
        assert_eq!(post.body(), body.as_bytes(), "{query}");
    }
    assert_eq!(uploads(data_dir.path()), 0);
}

/// As the conformance suite sends it: `from` first, and `/` and `:`
/// percent-encoded.
fn mount(kuramoci: &Kuramoci, name: &str, digest: &str, from: Option<&str>) -> Response<Vec<u8>> {
    let from = from.map_or_else(String::new, |from| {
        format!("from={}&", from.replace('/', "%2F"))
    });
    let digest = digest.replace(':', "%3A");
    let path = format!("/v2/{name}/blobs/uploads/?{from}mount={digest}");
    send(kuramoci, "POST", &path, &[])
}
