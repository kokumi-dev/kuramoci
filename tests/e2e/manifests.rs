//! "Pushing Manifests", "Pulling manifests" and "Checking if content exists in
//! the registry", with the references a push needs (ADR 1, point 4, and
//! ADR 3).

use std::io::Write as _;
use std::net::TcpStream;
use std::path::Path;
use std::thread;

use serde_json::{Map, Value, json};
use ureq::http::Response;

use crate::support::{
    CONFIG, DOCKER_MANIFEST, Kuramoci, LARGEST_MANIFEST, LAYER, NAME, OCI_INDEX, OCI_MANIFEST,
    TIMEOUT, assert_blob_unknown, database, descriptor, error, header, push_blob, push_image, put,
    read_status_line, repositories, send, send_part, sha256, sha512, uploads, wait_until,
};

const DOCKER_LIST: &str = "application/vnd.docker.distribution.manifest.list.v2+json";

#[test]
fn pushes_an_image_by_tag_and_pulls_it_by_tag_and_digest() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, NAME, OCI_MANIFEST, "a");
    let digest = sha256(&image);
    let put = put(&kuramoci, NAME, "latest", Some(OCI_MANIFEST), &image);
    assert_created(&put, NAME, &digest);
    for reference in ["latest", &digest] {
        assert_pulls(&kuramoci, NAME, reference, OCI_MANIFEST, &image);
    }
}

/// A push by digest moves no tag.
#[test]
fn pushes_by_digest() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    for digest in [sha256(&image), sha512(&image)] {
        let put = put(&kuramoci, "a", &digest, Some(OCI_MANIFEST), &image);
        assert_created(&put, "a", &digest);
        assert_pulls(&kuramoci, "a", &digest, OCI_MANIFEST, &image);
    }
    let get = send(&kuramoci, "GET", "/v2/a/manifests/latest", &[]);
    assert_eq!(get.status(), 404);
}

/// "Nested Index" and "Empty Index" of the conformance suite among them.
#[test]
fn pushes_indexes_and_docker_formats() {
    let kuramoci = Kuramoci::start(&[]);
    let oci = push_image(&kuramoci, "a", OCI_MANIFEST, "oci");
    let docker = push_image(&kuramoci, "a", DOCKER_MANIFEST, "docker");
    let oci_index = index(
        OCI_INDEX,
        &[(OCI_MANIFEST, &oci), (DOCKER_MANIFEST, &docker)],
    );
    let list = index(DOCKER_LIST, &[(DOCKER_MANIFEST, &docker)]);
    let nested = index(OCI_INDEX, &[(OCI_INDEX, &oci_index), (DOCKER_LIST, &list)]);
    let empty = index(OCI_INDEX, &[]);
    for (tag, media_type, manifest) in [
        ("oci", OCI_MANIFEST, &oci),
        ("docker", DOCKER_MANIFEST, &docker),
        ("index", OCI_INDEX, &oci_index),
        ("list", DOCKER_LIST, &list),
        ("nested", OCI_INDEX, &nested),
        ("empty", OCI_INDEX, &empty),
    ] {
        let put = put(&kuramoci, "a", tag, Some(media_type), manifest);
        assert_created(&put, "a", &sha256(manifest));
        assert_pulls(&kuramoci, "a", tag, media_type, manifest);
    }
}

/// "Pushing Manifests" asks to ignore parameters of `Content-Type`, and a
/// manifest need not have a `mediaType` field.
#[test]
fn takes_the_media_type_from_the_field_or_the_content_type() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let without_field = changed(&image, |manifest| {
        manifest.remove("mediaType");
    });
    for (content_type, manifest, media_type) in [
        (None, &image, OCI_MANIFEST),
        (
            Some("application/vnd.oci.image.manifest.v1+json; a=b"),
            &image,
            OCI_MANIFEST,
        ),
        (Some(DOCKER_MANIFEST), &without_field, DOCKER_MANIFEST),
    ] {
        let put = put(&kuramoci, "a", "latest", content_type, manifest);
        assert_created(&put, "a", &sha256(manifest));
        assert_pulls(&kuramoci, "a", "latest", media_type, manifest);
    }
}

/// Without a `mediaType` field, the same content can be a manifest of another
/// type, whose references differ. A push may not change the type of a
/// manifest that the repository holds, so the first push sets it.
#[test]
fn keeps_the_type_of_a_manifest_without_the_field() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let config = b"{}";
    let config_digest = push_blob(&kuramoci, "a", config);
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "config": descriptor(CONFIG, config),
        "layers": [],
        "manifests": [],
    }))
    .expect("serialize the manifest");
    let digest = sha256(&manifest);
    let put_image = put(&kuramoci, "a", &digest, Some(OCI_MANIFEST), &manifest);
    assert_created(&put_image, "a", &digest);

    let manifest_invalid = error("MANIFEST_INVALID", "manifest invalid");
    for reference in [digest.as_str(), "latest"] {
        let put_index = put(&kuramoci, "a", reference, Some(OCI_INDEX), &manifest);
        assert_eq!(put_index.status(), 400, "{reference}");
        assert_eq!(put_index.body(), manifest_invalid.as_bytes(), "{reference}");
    }
    assert_pulls(&kuramoci, "a", &digest, OCI_MANIFEST, &manifest);
    let references = [("blob".to_owned(), config_digest)];
    assert_eq!(references_of(data_dir.path(), &digest), references);
    let get = send(&kuramoci, "GET", "/v2/a/manifests/latest", &[]);
    assert_eq!(get.status(), 404);

    let put_again = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &manifest);
    assert_created(&put_again, "a", &digest);
    assert_pulls(&kuramoci, "a", "latest", OCI_MANIFEST, &manifest);
}

/// Docker, containerd and crane read manifests with Go's `encoding/json`,
/// which matches keys regardless of case and takes the last of keys that
/// repeat. Content they could read with other references is refused.
#[test]
fn refuses_what_it_cannot_check() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let without_field = changed(&image, |manifest| {
        manifest.remove("mediaType");
    });
    let duplicate_field = String::from_utf8(image.clone()).expect("UTF-8").replacen(
        '{',
        &format!(r#"{{"mediaType":"{OCI_INDEX}","#),
        1,
    );
    let missing = descriptor(LAYER, b"missing");
    let invalid: [(Option<&str>, Vec<u8>); 17] = [
        (
            Some("application/vnd.docker.distribution.manifest.v1+prettyjws"),
            without_field.clone(),
        ),
        (
            Some("application/vnd.oci.artifact.manifest.v1+json"),
            without_field.clone(),
        ),
        (None, without_field),
        (Some("application/json"), image.clone()),
        (Some(OCI_INDEX), image.clone()),
        (Some(OCI_MANIFEST), duplicate_field.into_bytes()),
        (Some(OCI_MANIFEST), b"not json".to_vec()),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| m["schemaVersion"] = json!(1)),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m.remove("config");
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| m["layers"][0]["digest"] = json!("sha256:a")),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m["layers"][0]
                    .as_object_mut()
                    .expect("a descriptor")
                    .remove("size");
            }),
        ),
        (
            Some(OCI_INDEX),
            changed(&index(OCI_INDEX, &[]), |m| {
                m.remove("manifests");
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m.insert("Layers".to_owned(), json!([missing]));
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m.insert("layer\u{17F}".to_owned(), json!([missing]));
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m["layers"][0]["Digest"] = missing["digest"].clone();
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m["config"] = json!([CONFIG, sha256(b"{}"), 2]);
            }),
        ),
        (
            Some(OCI_MANIFEST),
            changed(&image, |m| {
                m["layers"][0]["size"] = json!(u64::try_from(i64::MAX).expect("a u64") + 1);
            }),
        ),
    ];
    let manifest_invalid = error("MANIFEST_INVALID", "manifest invalid");
    for (content_type, manifest) in invalid {
        let put = put(&kuramoci, "a", "latest", content_type, &manifest);
        let body = String::from_utf8_lossy(&manifest);
        assert_eq!(put.status(), 400, "{content_type:?} {body}");
        assert_eq!(
            put.body(),
            manifest_invalid.as_bytes(),
            "{content_type:?} {body}"
        );
    }
    let get = send(&kuramoci, "GET", "/v2/a/manifests/latest", &[]);
    assert_eq!(get.status(), 404);
}

/// A `Content-Type` that names another type is refused before the body,
/// which is not sent here.
#[test]
fn refuses_another_content_type_before_the_body() {
    let kuramoci = Kuramoci::start(&[]);
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "PUT /v2/a/manifests/latest HTTP/1.1\r\nHost: kuramoci\r\n\
         Content-Type: application/json\r\nContent-Length: {LARGEST_MANIFEST}\r\n\r\n"
    )
    .expect("send the head");
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 400 Bad Request");
}

/// The repository must hold the config and layers an image manifest
/// references, even if another repository holds them (ADR 1, point 4). A
/// failed push creates no repository.
#[test]
fn refuses_references_that_the_repository_does_not_hold() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let missing_layer = changed(&image, |m| {
        m["layers"][0] = descriptor(LAYER, b"missing");
    });
    // A client that compares media types with case pulls this layer.
    let nondistributable = "application/vnd.oci.image.layer.nondistributable.v1.tar";
    let missing_upper_case = changed(&image, |m| {
        m["layers"][0] = descriptor(&nondistributable.to_uppercase(), b"missing");
    });
    for (repository, manifest) in [
        ("b", &image),
        ("a", &missing_layer),
        ("a", &missing_upper_case),
    ] {
        assert_blob_unknown(&put(
            &kuramoci,
            repository,
            "latest",
            Some(OCI_MANIFEST),
            manifest,
        ));
    }
    assert_eq!(repositories(data_dir.path()), ["a"]);

    let put_image = put(&kuramoci, "a", &sha256(&image), Some(OCI_MANIFEST), &image);
    assert_created(&put_image, "a", &sha256(&image));
}

/// Kuramoci accepts an index even if its repository lacks some of the
/// manifests it lists, and records them all, so that a platform pushed after
/// the index is reachable through it. A platform the repository lacks is
/// unknown (ADR 3). The platform still needs its blobs in the repository, even
/// if another repository holds them (ADR 1, point 4).
#[test]
fn pushes_an_index_before_some_of_its_platforms() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    for (name, index_type, image_type) in [
        ("a", OCI_INDEX, OCI_MANIFEST),
        ("b", DOCKER_LIST, DOCKER_MANIFEST),
    ] {
        let amd64 = push_image(&kuramoci, name, image_type, "amd64");
        let arm64 = push_image(&kuramoci, "elsewhere", image_type, "arm64");
        let index = index(index_type, &[(image_type, &amd64), (image_type, &arm64)]);
        let (amd64_digest, arm64_digest) = (sha256(&amd64), sha256(&arm64));
        let put_amd64 = put(&kuramoci, name, &amd64_digest, Some(image_type), &amd64);
        assert_created(&put_amd64, name, &amd64_digest);
        let put_index = put(&kuramoci, name, "latest", Some(index_type), &index);
        assert_created(&put_index, name, &sha256(&index));
        let mut references = vec![
            ("manifest".to_owned(), amd64_digest.clone()),
            ("manifest".to_owned(), arm64_digest.clone()),
        ];
        references.sort();
        assert_eq!(references_of(data_dir.path(), &sha256(&index)), references);

        assert_pulls(&kuramoci, name, "latest", index_type, &index);
        assert_pulls(&kuramoci, name, &amd64_digest, image_type, &amd64);
        let arm64_path = format!("/v2/{name}/manifests/{arm64_digest}");
        assert_manifest_unknown(&kuramoci, &arm64_path);

        let put_arm64 = put(&kuramoci, name, &arm64_digest, Some(image_type), &arm64);
        assert_blob_unknown(&put_arm64);
        push_image(&kuramoci, name, image_type, "arm64");
        let put_arm64 = put(&kuramoci, name, &arm64_digest, Some(image_type), &arm64);
        assert_created(&put_arm64, name, &arm64_digest);
        assert_pulls(&kuramoci, name, &arm64_digest, image_type, &arm64);
        assert_eq!(references_of(data_dir.path(), &sha256(&index)), references);
    }
}

/// At every level of nesting: an index is accepted without the index, the
/// manifest list and the manifest of an unknown type that it lists, and the
/// inner index and the list without the image manifests they list. The outer
/// index records all three as references (ADR 3, points 1 and 2).
#[test]
fn pushes_nested_indexes_without_what_they_list() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let oci = push_image(&kuramoci, "a", OCI_MANIFEST, "oci");
    let docker = push_image(&kuramoci, "a", DOCKER_MANIFEST, "docker");
    let inner = index(OCI_INDEX, &[(OCI_MANIFEST, &oci)]);
    let list = index(DOCKER_LIST, &[(DOCKER_MANIFEST, &docker)]);
    let unknown = ("application/vnd.example.unknown+json", &b"unknown"[..]);
    let outer = index(
        OCI_INDEX,
        &[(OCI_INDEX, &inner), (DOCKER_LIST, &list), unknown],
    );
    for (reference, media_type, manifest) in [
        ("latest".to_owned(), OCI_INDEX, &outer),
        (sha256(&inner), OCI_INDEX, &inner),
        (sha256(&list), DOCKER_LIST, &list),
    ] {
        let put = put(&kuramoci, "a", &reference, Some(media_type), manifest);
        assert_created(&put, "a", &sha256(manifest));
        assert_pulls(&kuramoci, "a", &reference, media_type, manifest);
    }
    let mut references = vec![
        ("manifest".to_owned(), sha256(&inner)),
        ("manifest".to_owned(), sha256(&list)),
        ("manifest".to_owned(), sha256(unknown.1)),
    ];
    references.sort();
    assert_eq!(references_of(data_dir.path(), &sha256(&outer)), references);
    for manifest in [&oci, &docker] {
        assert_manifest_unknown(&kuramoci, &format!("/v2/a/manifests/{}", sha256(manifest)));
    }
}

/// A damaged blob counts as absent (ADR 1, point 3).
#[test]
fn refuses_references_to_damaged_blobs() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    database(data_dir.path())
        .execute("UPDATE blobs SET damaged = 1", [])
        .expect("mark the blobs as damaged");
    assert_blob_unknown(&put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image));
}

/// Neither the layers that clients do not push nor the `subject` need be in
/// the repository ("Non-distributable Layers" of the conformance suite). The
/// references of the config and of every layer are recorded anyway.
#[test]
fn needs_neither_layers_that_clients_do_not_push_nor_the_subject() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let config = b"{}";
    push_blob(&kuramoci, "a", config);
    let layers: Vec<Value> = [
        "application/vnd.oci.image.layer.nondistributable.v1.tar",
        "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip",
        "application/vnd.oci.image.layer.nondistributable.v1.tar+zstd",
        "application/vnd.docker.image.rootfs.foreign.diff.tar.gzip",
    ]
    .into_iter()
    .map(|media_type| descriptor(media_type, media_type.as_bytes()))
    .collect();
    let manifest = serde_json::to_vec(&json!({
        "schemaVersion": 2,
        "mediaType": OCI_MANIFEST,
        "config": descriptor(CONFIG, config),
        "layers": layers,
        "subject": descriptor(OCI_MANIFEST, b"missing"),
    }))
    .expect("serialize the manifest");
    let digest = sha256(&manifest);
    let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &manifest);
    assert_created(&put, "a", &digest);
    assert_eq!(references_of(data_dir.path(), &digest).len(), 5);
}

/// "Bad Digest Image" of the conformance suite adds whitespace.
#[test]
fn refuses_content_that_does_not_match_the_digest() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let digest = sha256(&image);
    let changed = [&image[..], b"  "].concat();
    let put_changed = put(&kuramoci, "a", &digest, Some(OCI_MANIFEST), &changed);
    assert_eq!(put_changed.status(), 400);
    let digest_invalid = error(
        "DIGEST_INVALID",
        "provided digest did not match uploaded content",
    );
    assert_eq!(put_changed.body(), digest_invalid.as_bytes());
    let get = send(&kuramoci, "GET", &format!("/v2/a/manifests/{digest}"), &[]);
    assert_eq!(get.status(), 404);

    let other = "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564";
    let put_other = put(&kuramoci, "a", other, Some(OCI_MANIFEST), &image);
    assert_eq!(put_other.status(), 400);
    let unsupported = error("UNSUPPORTED", "unsupported digest algorithm");
    assert_eq!(put_other.body(), unsupported.as_bytes());
}

/// "Pushing Manifests" asks for 413 above the limit. A body that says it is
/// too large is refused before it is sent.
#[test]
fn limits_a_manifest_to_4_mib() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let largest = padded(&image, LARGEST_MANIFEST);
    let put = put(&kuramoci, "a", "largest", Some(OCI_MANIFEST), &largest);
    assert_created(&put, "a", &sha256(&largest));
    assert_pulls(&kuramoci, "a", "largest", OCI_MANIFEST, &largest);

    let too_large = "HTTP/1.1 413 Payload Too Large";
    let mut stream = kuramoci.connect();
    write!(
        stream,
        "PUT /v2/a/manifests/large HTTP/1.1\r\nHost: kuramoci\r\n\
         Content-Type: {OCI_MANIFEST}\r\nContent-Length: {}\r\n\r\n",
        LARGEST_MANIFEST + 1
    )
    .expect("send the head");
    assert_eq!(read_status_line(&mut stream).expect("read"), too_large);

    let larger = padded(&image, LARGEST_MANIFEST + 1);
    let mut stream = kuramoci.connect();
    let mut sending = stream.try_clone().expect("clone the stream");
    let sender = thread::spawn(move || {
        write!(
            sending,
            "PUT /v2/a/manifests/large HTTP/1.1\r\nHost: kuramoci\r\n\
             Content-Type: {OCI_MANIFEST}\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            larger.len()
        )?;
        sending.write_all(&larger)?;
        sending.write_all(b"\r\n0\r\n\r\n")
    });
    assert_eq!(read_status_line(&mut stream).expect("read"), too_large);
    // kuramoci may close the connection before it has read everything.
    let _ = sender.join().expect("the sender");
    let get = send(&kuramoci, "GET", "/v2/a/manifests/large", &[]);
    assert_eq!(get.status(), 404);
}

/// A push holds memory for its content only once all of it has arrived, so
/// pushes that stall, however large they say they are, hold up no other.
#[test]
fn stalled_pushes_hold_up_no_other() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let _stalled: Vec<TcpStream> = (0..8)
        .map(|_| {
            let mut stream = kuramoci.connect();
            stream
                .set_write_timeout(Some(TIMEOUT))
                .expect("set the write timeout");
            write!(
                stream,
                "PUT /v2/a/manifests/stalled HTTP/1.1\r\nHost: kuramoci\r\n\
                 Content-Type: {OCI_MANIFEST}\r\nContent-Length: {LARGEST_MANIFEST}\r\n\r\n"
            )
            .expect("send the head");
            stream
                .write_all(&vec![b' '; LARGEST_MANIFEST - 1])
                .expect("send all of the body but its last byte");
            stream
        })
        .collect();
    let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image);
    assert_created(&put, "a", &sha256(&image));
}

/// The content of a push waits in `uploads/` until the push ends, however it
/// ends.
#[test]
fn leaves_no_file_in_uploads() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &["--body-timeout", "1"]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let digest = sha256(&image);
    let put_image = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image);
    assert_created(&put_image, "a", &digest);
    let put_invalid = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), b"not json");
    assert_eq!(put_invalid.status(), 400);
    let changed = [&image[..], b" "].concat();
    let put_changed = put(&kuramoci, "a", &digest, Some(OCI_MANIFEST), &changed);
    assert_eq!(put_changed.status(), 400);
    drop(send_part(&kuramoci, "PUT", "/v2/a/manifests/latest"));
    let mut stream = send_part(&kuramoci, "PUT", "/v2/a/manifests/latest");
    let status = read_status_line(&mut stream).expect("read the response");
    assert_eq!(status, "HTTP/1.1 408 Request Timeout");
    wait_until("the pushes have deleted their files", || {
        uploads(data_dir.path()) == 0
    });
}

#[test]
fn answers_404_for_manifests_the_repository_does_not_hold() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image);
    assert_created(&put, "a", &sha256(&image));
    for path in [
        "/v2/a/manifests/other".to_owned(),
        format!("/v2/a/manifests/{}", sha256(b"other")),
        "/v2/b/manifests/latest".to_owned(),
        format!("/v2/b/manifests/{}", sha256(&image)),
    ] {
        assert_manifest_unknown(&kuramoci, &path);
    }
}

#[test]
fn a_push_by_tag_moves_the_tag() {
    let kuramoci = Kuramoci::start(&[]);
    let first = push_image(&kuramoci, "a", OCI_MANIFEST, "first");
    let second = push_image(&kuramoci, "a", OCI_MANIFEST, "second");
    for manifest in [&first, &second] {
        let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), manifest);
        assert_created(&put, "a", &sha256(manifest));
    }
    assert_pulls(&kuramoci, "a", "latest", OCI_MANIFEST, &second);
    assert_pulls(&kuramoci, "a", &sha256(&first), OCI_MANIFEST, &first);
}

/// A push is committed when kuramoci answers, so a crash right after it loses
/// neither the manifest nor its tag (ADR 1, point 1).
#[test]
fn keeps_manifests_and_tags_across_a_restart() {
    let data_dir = tempfile::tempdir().expect("create a data directory");
    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "a");
    let put = put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image);
    assert_created(&put, "a", &sha256(&image));
    // Killed, without the chance to clean up that SIGTERM gives.
    drop(kuramoci);

    let kuramoci = Kuramoci::start_in(data_dir.path(), &[]);
    for reference in ["latest", &sha256(&image)] {
        assert_pulls(&kuramoci, "a", reference, OCI_MANIFEST, &image);
    }
}

fn index(media_type: &str, manifests: &[(&str, &[u8])]) -> Vec<u8> {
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

fn changed(manifest: &[u8], change: impl FnOnce(&mut Map<String, Value>)) -> Vec<u8> {
    let mut manifest: Map<String, Value> =
        serde_json::from_slice(manifest).expect("parse the manifest");
    change(&mut manifest);
    serde_json::to_vec(&manifest).expect("serialize the manifest")
}

/// `manifest` with an annotation that makes it `len` bytes long.
fn padded(manifest: &[u8], len: usize) -> Vec<u8> {
    let with_annotation = |pad: usize| {
        changed(manifest, |m| {
            m.insert("annotations".to_owned(), json!({ "pad": "a".repeat(pad) }));
        })
    };
    let padded = with_annotation(len - with_annotation(0).len());
    assert_eq!(padded.len(), len);
    padded
}

fn assert_created(put: &Response<Vec<u8>>, repository: &str, digest: &str) {
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    let location = format!("/v2/{repository}/manifests/{digest}");
    assert_eq!(header(put, "location"), location);
    assert_eq!(header(put, "docker-content-digest"), digest);
}

/// With GET and HEAD.
fn assert_pulls(
    kuramoci: &Kuramoci,
    repository: &str,
    reference: &str,
    media_type: &str,
    manifest: &[u8],
) {
    let path = format!("/v2/{repository}/manifests/{reference}");
    for method in ["GET", "HEAD"] {
        let response = send(kuramoci, method, &path, &[]);
        assert_eq!(response.status(), 200, "{method} {path}");
        let body: &[u8] = if method == "GET" { manifest } else { b"" };
        assert!(response.body() == body, "{method} {path}");
        assert_eq!(header(&response, "content-type"), media_type, "{method}");
        let len = manifest.len().to_string();
        assert_eq!(header(&response, "content-length"), len, "{method}");
        let digest = header(&response, "docker-content-digest");
        let expected = if reference.contains(':') {
            reference.to_owned()
        } else {
            sha256(manifest)
        };
        assert_eq!(digest, expected, "{method} {path}");
    }
}

/// With GET and HEAD.
fn assert_manifest_unknown(kuramoci: &Kuramoci, path: &str) {
    let get = send(kuramoci, "GET", path, &[]);
    assert_eq!(get.status(), 404, "{path}");
    let manifest_unknown = error("MANIFEST_UNKNOWN", "manifest unknown to registry");
    assert_eq!(get.body(), manifest_unknown.as_bytes(), "{path}");
    let head = send(kuramoci, "HEAD", path, &[]);
    assert_eq!(head.status(), 404, "{path}");
    assert_eq!(head.body(), b"", "{path}");
}

/// The kind and digest of each reference of a manifest.
fn references_of(data_dir: &Path, manifest: &str) -> Vec<(String, String)> {
    let database = database(data_dir);
    let mut select = database
        .prepare(
            "SELECT kind, digest FROM manifest_references WHERE manifest = ?1
             ORDER BY kind, digest",
        )
        .expect("prepare a query");
    select
        .query_map([manifest], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query the references")
        .collect::<Result<_, _>>()
        .expect("read the references")
}
