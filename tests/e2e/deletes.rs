//! "Deleting tags", "Deleting Manifests" and "Deleting Blobs", as ADR 4
//! decides.

use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use ureq::http::Response;

use crate::support::{
    BLOB_UNKNOWN, Kuramoci, LAYER, MANIFEST_UNKNOWN, NAME, OCI_INDEX, OCI_MANIFEST,
    assert_blob_unknown, assert_unknown, content, database, descriptor, error, header, index,
    mount, push_blob, push_image, put, references_of, send, send_body, sha256, start_upload,
};

/// The manifest stays, with its other tags, and so does a tag of the same
/// name in another repository (ADR 4, point 2).
#[test]
fn deletes_a_tag_only() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, NAME, OCI_MANIFEST, "a");
    push_image(&kuramoci, "other", OCI_MANIFEST, "a");
    for (repository, tag) in [(NAME, "latest"), (NAME, "stable"), ("other", "latest")] {
        let put = put(&kuramoci, repository, tag, None, &image);
        assert_eq!(put.status(), 201, "{repository} {tag}");
    }
    let path = format!("/v2/{NAME}/manifests/latest");
    assert_accepted(&delete(&kuramoci, &path));
    assert_unknown(&kuramoci, &path, MANIFEST_UNKNOWN);
    for kept in [
        format!("/v2/{NAME}/manifests/stable"),
        format!("/v2/{NAME}/manifests/{}", sha256(&image)),
        "/v2/other/manifests/latest".to_owned(),
    ] {
        let get = send(&kuramoci, "GET", &kept, &[]);
        assert_eq!(get.status(), 200, "{kept}");
        assert_eq!(get.body(), &image, "{kept}");
    }
    assert_eq!(tags(&kuramoci, NAME), ["stable"]);
    assert_eq!(delete(&kuramoci, &path).status(), 404);
}

/// Every tag of the repository that points to the manifest goes with it, and
/// so do its references (ADR 4, point 3). Another manifest keeps its tag, and
/// another repository keeps the same manifest, its tag and its references.
#[test]
fn deletes_a_manifest_with_its_tags() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let deleted = push_image(&kuramoci, NAME, OCI_MANIFEST, "deleted");
    let kept = push_image(&kuramoci, NAME, OCI_MANIFEST, "kept");
    push_image(&kuramoci, "other", OCI_MANIFEST, "deleted");
    for (repository, tag, manifest) in [
        (NAME, "a", &deleted),
        (NAME, "b", &deleted),
        (NAME, "c", &kept),
        ("other", "a", &deleted),
    ] {
        let put = put(&kuramoci, repository, tag, None, manifest);
        assert_eq!(put.status(), 201, "{repository} {tag}");
    }
    let digest = sha256(&deleted);
    let references = references_of(data_dir.path(), NAME, &digest);
    assert_eq!(references.len(), 2);
    let path = format!("/v2/{NAME}/manifests/{digest}");
    assert_accepted(&delete(&kuramoci, &path));
    for reference in [digest.as_str(), "a", "b"] {
        let path = format!("/v2/{NAME}/manifests/{reference}");
        assert_unknown(&kuramoci, &path, MANIFEST_UNKNOWN);
    }
    assert_eq!(tags(&kuramoci, NAME), ["c"]);
    let none = Vec::<(String, String)>::new();
    assert_eq!(references_of(data_dir.path(), NAME, &digest), none);
    assert_eq!(references_of(data_dir.path(), "other", &digest), references);
    for (kept_path, manifest) in [
        (format!("/v2/{NAME}/manifests/c"), &kept),
        ("/v2/other/manifests/a".to_owned(), &deleted),
        (format!("/v2/other/manifests/{digest}"), &deleted),
    ] {
        let get = send(&kuramoci, "GET", &kept_path, &[]);
        assert_eq!(get.status(), 200, "{kept_path}");
        assert_eq!(get.body(), manifest, "{kept_path}");
    }
    assert_eq!(delete(&kuramoci, &path).status(), 404);
}

/// "Deleting Manifests": "If the repository does not exist, the response MUST
/// return `404 Not Found`." "Deleting Blobs": "If the blob is not found, a
/// `404 Not Found` code MUST be returned." A delete answers as a `GET` of the
/// path does, also for a damaged blob, which counts as absent (ADR 1,
/// point 3).
#[test]
fn answers_404_where_get_does() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    assert_eq!(put(&kuramoci, "a", "latest", None, &image).status(), 201);
    let damaged = push_blob(&kuramoci, "a", b"damaged");
    database(data_dir.path())
        .execute("UPDATE blobs SET damaged = 1 WHERE digest = ?1", [&damaged])
        .expect("mark the blob damaged");
    for path in [
        "/v2/a/manifests/other".to_owned(),
        format!("/v2/a/manifests/{}", sha256(b"other")),
        "/v2/b/manifests/latest".to_owned(),
        format!("/v2/b/manifests/{}", sha256(&image)),
        format!("/v2/a/blobs/{}", sha256(b"other")),
        format!("/v2/b/blobs/{}", sha256(b"layer a")),
        format!("/v2/a/blobs/{damaged}"),
    ] {
        let get = send(&kuramoci, "GET", &path, &[]);
        assert_eq!(get.status(), 404, "{path}");
        let delete = delete(&kuramoci, &path);
        assert_eq!(delete.status(), 404, "{path}");
        assert_eq!(delete.body(), get.body(), "{path}");
    }
}

/// The repository no longer holds the blob, so a manifest that references it
/// is refused (ADR 1, point 4) until the blob is pushed again.
#[test]
fn refuses_a_manifest_whose_blob_was_deleted() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let layer = format!("/v2/a/blobs/{}", sha256(b"layer a"));
    assert_accepted(&delete(&kuramoci, &layer));
    assert_blob_unknown(&put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image));
    push_blob(&kuramoci, "a", b"layer a");
    assert_eq!(put(&kuramoci, "a", "latest", None, &image).status(), 201);
}

/// A blob stays while a manifest of the repository references it, as its
/// config, a layer, or a layer that clients do not push but the repository
/// holds. A tag delete leaves the manifest, which still does. Another
/// repository that holds the blob, but no manifest that references it, can
/// delete it. Once the manifest is deleted, so can the blob be (ADR 4,
/// point 4).
#[test]
fn refuses_to_delete_a_referenced_blob_until_its_manifest_is_deleted() {
    let kuramoci = Kuramoci::start(&[]);
    let not_pushed = b"a layer that clients do not push";
    let image = push_image(&kuramoci, NAME, OCI_MANIFEST, "a");
    let mut image: Value = serde_json::from_slice(&image).expect("parse the manifest");
    image["layers"]
        .as_array_mut()
        .expect("layers")
        .push(descriptor(
            "application/vnd.oci.image.layer.nondistributable.v1.tar",
            not_pushed,
        ));
    let image = serde_json::to_vec(&image).expect("serialize the manifest");
    let digests = [
        sha256(br#"{"seed":"a"}"#),
        sha256(b"layer a"),
        push_blob(&kuramoci, NAME, not_pushed),
    ];
    assert_eq!(put(&kuramoci, NAME, "latest", None, &image).status(), 201);
    assert_accepted(&delete(&kuramoci, &format!("/v2/{NAME}/manifests/latest")));
    push_image(&kuramoci, "other", OCI_MANIFEST, "a");
    push_blob(&kuramoci, "other", not_pushed);
    let denied = error("DENIED", "blob referenced by a manifest of the repository");
    for digest in &digests {
        let path = format!("/v2/{NAME}/blobs/{digest}");
        let refused = delete(&kuramoci, &path);
        assert_eq!(refused.status(), 405, "{path}");
        assert_eq!(header(&refused, "allow"), "GET, HEAD", "{path}");
        assert_eq!(refused.body(), denied.as_bytes(), "{path}");
        assert_eq!(send(&kuramoci, "GET", &path, &[]).status(), 200, "{path}");
        assert_accepted(&delete(&kuramoci, &format!("/v2/other/blobs/{digest}")));
    }
    let manifest = format!("/v2/{NAME}/manifests/{}", sha256(&image));
    assert_accepted(&delete(&kuramoci, &manifest));
    for digest in &digests {
        let path = format!("/v2/{NAME}/blobs/{digest}");
        assert_accepted(&delete(&kuramoci, &path));
        assert_unknown(&kuramoci, &path, BLOB_UNKNOWN);
    }
}

/// An index lists manifests, which its repository need not hold (ADR 3,
/// point 1), so an entry does not keep a blob of its digest, even if the entry
/// has the media type of a layer.
#[test]
fn an_index_entry_does_not_keep_a_blob() {
    let kuramoci = Kuramoci::start(&[]);
    let digest = push_blob(&kuramoci, "a", b"blob");
    let index = index(OCI_INDEX, &[(LAYER, b"blob")]);
    assert_eq!(put(&kuramoci, "a", "latest", None, &index).status(), 201);
    assert_accepted(&delete(&kuramoci, &format!("/v2/a/blobs/{digest}")));
}

/// The index stays, now without the platform, as if it had been pushed
/// without it: the platform is unknown, and a push of it makes it reachable
/// through the index again (ADR 3, and ADR 4, point 3).
#[test]
fn keeps_an_index_whose_platform_is_deleted() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let amd64 = push_image(&kuramoci, "a", OCI_MANIFEST, "amd64");
    let arm64 = push_image(&kuramoci, "a", OCI_MANIFEST, "arm64");
    for manifest in [&amd64, &arm64] {
        let put = put(&kuramoci, "a", &sha256(manifest), None, manifest);
        assert_eq!(put.status(), 201);
    }
    let index = index(OCI_INDEX, &[(OCI_MANIFEST, &amd64), (OCI_MANIFEST, &arm64)]);
    assert_eq!(put(&kuramoci, "a", "latest", None, &index).status(), 201);
    let references = references_of(data_dir.path(), "a", &sha256(&index));

    let arm64_path = format!("/v2/a/manifests/{}", sha256(&arm64));
    assert_accepted(&delete(&kuramoci, &arm64_path));
    assert_unknown(&kuramoci, &arm64_path, MANIFEST_UNKNOWN);
    for (reference, manifest) in [("latest".to_owned(), &index), (sha256(&amd64), &amd64)] {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/a/manifests/{reference}"),
            &[],
        );
        assert_eq!(get.status(), 200, "{reference}");
        assert_eq!(get.body(), manifest, "{reference}");
    }
    assert_eq!(
        references_of(data_dir.path(), "a", &sha256(&index)),
        references
    );

    let put_again = put(&kuramoci, "a", &sha256(&arm64), None, &arm64);
    assert_eq!(put_again.status(), 201);
    assert_eq!(send(&kuramoci, "GET", &arm64_path, &[]).status(), 200);
}

/// The repositories that hold a blob share its file (ADR 1, point 2), so a
/// delete from one keeps the file for the other. The delete of the last row
/// deletes the file (ADR 2, point 4).
#[test]
fn keeps_the_file_of_a_blob_that_another_repository_holds() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let content = content(1000);
    let digest = push_blob(&kuramoci, "a", &content);
    assert_eq!(mount(&kuramoci, NAME, &digest, Some("a")).status(), 201);
    let (a, b) = (
        format!("/v2/a/blobs/{digest}"),
        format!("/v2/{NAME}/blobs/{digest}"),
    );
    assert_accepted(&delete(&kuramoci, &a));
    assert_unknown(&kuramoci, &a, BLOB_UNKNOWN);
    assert!(blob_file(data_dir.path(), &digest).exists());
    let get = send(&kuramoci, "GET", &b, &[]);
    assert_eq!(get.status(), 200);
    assert_eq!(get.body(), &content);
    assert_accepted(&delete(&kuramoci, &b));
    assert_unknown(&kuramoci, &b, BLOB_UNKNOWN);
    assert!(!blob_file(data_dir.path(), &digest).exists());
    assert_eq!(delete(&kuramoci, &b).status(), 404);
}

/// The referrers of a deleted manifest stay, and are listed, until garbage
/// collection removes them (ADR 4, point 3).
#[test]
fn lists_the_referrers_of_a_deleted_manifest() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "subject");
    let subject = sha256(&image);
    assert_eq!(put(&kuramoci, "a", &subject, None, &image).status(), 201);
    push_blob(&kuramoci, "a", b"{}");
    let referrer = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST,
        "config": descriptor("application/vnd.oci.empty.v1+json", b"{}"),
        "layers": [],
        "subject": descriptor(OCI_MANIFEST, &image),
    }))
    .expect("serialize the referrer");
    let put_referrer = put(&kuramoci, "a", &sha256(&referrer), None, &referrer);
    assert_eq!(put_referrer.status(), 201);

    assert_accepted(&delete(&kuramoci, &format!("/v2/a/manifests/{subject}")));
    let list = send(&kuramoci, "GET", &format!("/v2/a/referrers/{subject}"), &[]);
    assert_eq!(list.status(), 200);
    let list: Value = serde_json::from_slice(list.body()).expect("a JSON body");
    assert_eq!(list["manifests"][0]["digest"], json!(sha256(&referrer)));
    assert_eq!(list["manifests"].as_array().map(Vec::len), Some(1));
    let path = format!("/v2/a/manifests/{}", sha256(&referrer));
    assert_eq!(send(&kuramoci, "GET", &path, &[]).status(), 200);
}

/// A manifest push and a delete of its layer take turns: the push commits
/// first and the delete is refused, or the delete commits first and the push
/// fails (ADR 4, point 4). Never do both succeed. The delete follows the push
/// by 10 µs more each round, from 0 to 390 µs and three times over, so that
/// the rounds pass the point where both reach the database at about the same
/// time.
#[test]
fn a_manifest_push_and_a_delete_of_its_blob_exclude_each_other() {
    let kuramoci = Kuramoci::start(&[]);
    for round in 0..120 {
        let seed = round.to_string();
        let image = push_image(&kuramoci, "a", OCI_MANIFEST, &seed);
        let layer = format!("/v2/a/blobs/{}", sha256(format!("layer {seed}").as_bytes()));
        let (put, delete) = thread::scope(|scope| {
            let put = scope.spawn(|| put(&kuramoci, "a", &seed, None, &image));
            thread::sleep(Duration::from_micros(10 * (round % 40)));
            let delete = delete(&kuramoci, &layer);
            (put.join().expect("push the manifest"), delete)
        });
        let manifest = send(&kuramoci, "GET", &format!("/v2/a/manifests/{seed}"), &[]);
        let blob = send(&kuramoci, "GET", &layer, &[]);
        match (put.status().as_u16(), delete.status().as_u16()) {
            (201, 405) => assert_eq!(blob.status(), 200, "round {round}"),
            (400, 202) => {
                assert_blob_unknown(&put);
                assert_eq!(manifest.status(), 404, "round {round}");
            }
            statuses => panic!("round {round}: push and delete answered {statuses:?}"),
        }
    }
}

/// A delete of a blob's last row while another repository publishes or mounts
/// the same digest: whichever commits first, a repository that holds the
/// blob afterwards can pull all of it, so the file was not deleted under its
/// row (ADR 2, point 4). A push opens its session first, so that only the PUT
/// that publishes the blob races with the delete.
#[test]
fn a_blob_delete_keeps_the_file_of_a_concurrent_push_or_mount() {
    let kuramoci = Kuramoci::start(&[]);
    let content = content(1000);
    for round in 0..20 {
        let digest = push_blob(&kuramoci, "a", &content);
        let (a, b) = (
            format!("/v2/a/blobs/{digest}"),
            format!("/v2/b/blobs/{digest}"),
        );
        let session = (round % 2 == 0).then(|| start_upload(&kuramoci, "b"));
        let held = thread::scope(|scope| {
            let other = scope.spawn(|| {
                if let Some(session) = &session {
                    let path = format!("{session}?digest={digest}");
                    let put = send_body(&kuramoci, "PUT", &path, &content);
                    assert_eq!(put.status(), 201, "round {round}");
                    true
                } else {
                    let post = mount(&kuramoci, "b", &digest, Some("a"));
                    let status = post.status().as_u16();
                    assert!(matches!(status, 201 | 202), "round {round}: {status}");
                    status == 201
                }
            });
            assert_accepted(&delete(&kuramoci, &a));
            other.join().expect("push or mount the blob")
        });
        let get = send(&kuramoci, "GET", &b, &[]);
        if !held {
            assert_eq!(get.status(), 404, "round {round}");
            continue;
        }
        assert_eq!(get.status(), 200, "round {round}");
        assert_eq!(get.body(), &content, "round {round}");
        assert_accepted(&delete(&kuramoci, &b));
    }
}

fn delete(kuramoci: &Kuramoci, path: &str) -> Response<Vec<u8>> {
    send(kuramoci, "DELETE", path, &[])
}

/// "Upon success, the registry MUST respond with a `202 Accepted` code."
fn assert_accepted(response: &Response<Vec<u8>>) {
    let body = String::from_utf8_lossy(response.body());
    assert_eq!(response.status(), 202, "{body}");
    assert_eq!(body, "");
}

fn tags(kuramoci: &Kuramoci, repository: &str) -> Vec<String> {
    let list = send(kuramoci, "GET", &format!("/v2/{repository}/tags/list"), &[]);
    assert_eq!(list.status(), 200);
    let list: Value = serde_json::from_slice(list.body()).expect("a JSON body");
    serde_json::from_value(list["tags"].clone()).expect("a list of tags")
}

fn blob_file(data_dir: &Path, digest: &str) -> PathBuf {
    data_dir.join("blobs").join(digest.replace(':', "/"))
}
