//! "Listing Referrers" and "Pushing Manifests with Subject".

use serde_json::{Map, Value, json};
use ureq::http::Response;

use crate::support::{
    DOCKER_MANIFEST, Kuramoci, LARGEST_MANIFEST, NAME, OCI_INDEX, OCI_MANIFEST, descriptor, error,
    header, link_target, push_blob, push_image, put, send, sha256, sha512,
};

/// The config of an artifact without one, "Guidance for an Empty Descriptor"
/// of the Image Spec.
const EMPTY: &str = "application/vnd.oci.empty.v1+json";
const SBOM: &str = "application/vnd.example.sbom.v1+json";
const SBOM_ENCODED: &str = "application%2Fvnd.example.sbom.v1%2Bjson";
const SIGNATURE: &str = "application/vnd.example.signature.v1";

/// The most referrers a page holds.
const PAGE: usize = 250;

/// More pages than any test here lists.
const MOST_PAGES: usize = 10;

/// The longest `artifactType` that Kuramoci records, which RFC 6838 allows.
const LONGEST_TYPE: usize = 255;

/// Each descriptor shows the `artifactType` of its manifest, else the config
/// type of an image but not of an index, and the annotations. The Docker
/// formats have no `subject`, and a listing holds the referrers of its own
/// repository only.
#[test]
fn lists_the_referrers_of_a_subject() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, NAME, OCI_MANIFEST, "subject");
    let put_subject = put(&kuramoci, NAME, "latest", Some(OCI_MANIFEST), &image);
    assert_eq!(put_subject.status(), 201);
    assert_eq!(header(&put_subject, "oci-subject"), "");
    let subject = sha256(&image);
    push_blob(&kuramoci, NAME, b"{}");
    let annotations = json!({ "org.example.a": "1", "org.example.b": "" });
    let config = json!({ "mediaType": SIGNATURE, "digest": sha256(b"{}"), "size": 2 });
    let mut expected: Vec<Value> = [
        (
            OCI_MANIFEST,
            json!({ "artifactType": SBOM, "annotations": annotations }),
            Some(SBOM),
        ),
        (
            OCI_MANIFEST,
            json!({ "config": config, "annotations": annotations }),
            Some(SIGNATURE),
        ),
        (OCI_MANIFEST, json!({ "artifactType": "" }), Some(EMPTY)),
        (
            OCI_INDEX,
            json!({ "artifactType": SBOM, "annotations": annotations }),
            Some(SBOM),
        ),
        (OCI_INDEX, json!({}), None),
        (OCI_INDEX, json!({ "config": config }), None),
    ]
    .into_iter()
    .map(|(media_type, fields, listed)| {
        let manifest = referrer(media_type, &subject, fields);
        push_referrer(&kuramoci, NAME, &manifest, &subject, listed)
    })
    .collect();
    expected.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
    let docker = push_image(&kuramoci, NAME, DOCKER_MANIFEST, "docker");
    let docker = with(
        &docker,
        json!({ "subject": descriptor(OCI_MANIFEST, &image) }),
    );
    let put_docker = put(&kuramoci, NAME, "docker", Some(DOCKER_MANIFEST), &docker);
    assert_eq!(put_docker.status(), 201);
    assert_eq!(header(&put_docker, "oci-subject"), "");
    push_blob(&kuramoci, "b", b"{}");
    let elsewhere = referrer(OCI_MANIFEST, &subject, json!({ "artifactType": SIGNATURE }));
    let elsewhere = push_referrer(&kuramoci, "b", &elsewhere, &subject, Some(SIGNATURE));

    let path = format!("/v2/{NAME}/referrers/{subject}");
    let get = send(&kuramoci, "GET", &path, &[]);
    assert_eq!(page(&get), (expected, None));
    assert_head(&kuramoci, &path, &get);
    let other = send(&kuramoci, "GET", &format!("/v2/b/referrers/{subject}"), &[]);
    assert_eq!(page(&other), (vec![elsewhere], None));
}

/// "If the registry supports the referrers API, the registry MUST NOT return a
/// `404 Not Found` to a referrers API requests."
#[test]
fn answers_an_empty_index_without_referrers() {
    let kuramoci = Kuramoci::start(&[]);
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "subject");
    assert_eq!(
        put(&kuramoci, "a", "latest", Some(OCI_MANIFEST), &image).status(),
        201
    );
    let unknown = sha256(b"unknown");
    // "Digests" allows algorithms that Kuramoci cannot compute.
    let other_algorithm = "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564";
    for path in [
        format!("/v2/{NAME}/referrers/{unknown}"),
        format!("/v2/{NAME}/referrers/{unknown}?artifactType=a%2Fb"),
        format!("/v2/a/referrers/{unknown}"),
        format!("/v2/a/referrers/{}", sha256(&image)),
        format!("/v2/a/referrers/{other_algorithm}"),
    ] {
        let get = send(&kuramoci, "GET", &path, &[]);
        assert_eq!(page(&get), (Vec::new(), None), "{path}");
        assert_head(&kuramoci, &path, &get);
    }
}

/// The filter compares with the `artifactType` of each descriptor. Its value
/// is percent-decoded, and a `+` stays a `+`. A filter longer than any
/// recorded `artifactType` matches nothing.
#[test]
fn filters_by_artifact_type() {
    let kuramoci = Kuramoci::start(&[]);
    let subject = sha256(b"subject");
    push_blob(&kuramoci, "a", b"{}");
    let push = |media_type, fields, listed| {
        let manifest = referrer(media_type, &subject, fields);
        push_referrer(&kuramoci, "a", &manifest, &subject, listed)
    };
    let sbom = push(OCI_MANIFEST, json!({ "artifactType": SBOM }), Some(SBOM));
    let signature = push(
        OCI_INDEX,
        json!({ "artifactType": SIGNATURE }),
        Some(SIGNATURE),
    );
    let empty = push(OCI_MANIFEST, json!({}), Some(EMPTY));
    let longest_type = format!("application/{}", "a".repeat(LONGEST_TYPE - 12));
    let longest = push(
        OCI_MANIFEST,
        json!({ "artifactType": longest_type }),
        Some(&longest_type),
    );
    let mut all = vec![
        sbom.clone(),
        signature.clone(),
        empty.clone(),
        longest.clone(),
    ];
    all.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
    for (query, expected, applied) in [
        (String::new(), all.clone(), ""),
        ("?artifactType=".to_owned(), all, ""),
        (
            format!("?artifactType={SBOM}"),
            vec![sbom.clone()],
            "artifactType",
        ),
        (
            format!("?artifactType={SBOM_ENCODED}"),
            vec![sbom],
            "artifactType",
        ),
        (
            "?artifactType=application%2fvnd.oci.empty.v1%2bjson".to_owned(),
            vec![empty],
            "artifactType",
        ),
        (
            format!("?last=&artifactType={SIGNATURE}"),
            vec![signature],
            "artifactType",
        ),
        (
            "?artifactType=application/vnd.example.sbom.v1%20json".to_owned(),
            Vec::new(),
            "artifactType",
        ),
        (
            format!("?artifactType={longest_type}"),
            vec![longest],
            "artifactType",
        ),
        (
            format!("?artifactType={longest_type}a"),
            Vec::new(),
            "artifactType",
        ),
    ] {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/a/referrers/{subject}{query}"),
            &[],
        );
        assert_eq!(page(&get), (expected, None), "{query}");
        assert_eq!(header(&get, "oci-filters-applied"), applied, "{query}");
    }
}

/// Each page starts after the last digest of the one before, whether a client
/// follows the `Link` header, which carries the filter, or sets `last` itself.
#[test]
fn pages_continue_where_the_last_ended() {
    let kuramoci = Kuramoci::start(&[]);
    let subject = sha256(b"subject");
    push_blob(&kuramoci, NAME, b"{}");
    let push = |i: usize, artifact_type| {
        let fields =
            json!({ "artifactType": artifact_type, "annotations": { "i": i.to_string() } });
        let manifest = referrer(OCI_MANIFEST, &subject, fields);
        push_referrer(&kuramoci, NAME, &manifest, &subject, Some(artifact_type))
    };
    let mut sboms = digests(&(0..=PAGE).map(|i| push(i, SBOM)).collect::<Vec<_>>());
    let signatures = digests(&(0..2).map(|i| push(i, SIGNATURE)).collect::<Vec<_>>());
    let mut all = [sboms.clone(), signatures].concat();
    sboms.sort();
    all.sort();

    let path = format!("/v2/{NAME}/referrers/{subject}");
    let pages = follow_links(&kuramoci, &path, "");
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [PAGE, 3]);
    assert_eq!(digests(&pages.concat()), all);
    let filtered = format!("{path}?artifactType={SBOM_ENCODED}");
    let pages = follow_links(&kuramoci, &filtered, "artifactType");
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [PAGE, 1]);
    assert_eq!(digests(&pages.concat()), sboms);
    let link = page(&send(&kuramoci, "GET", &filtered, &[])).1;
    let next = format!("{filtered}&last={}", sboms[PAGE - 1]);
    assert_eq!(link, Some(format!(r#"<{next}>; rel="next""#)));

    let (first, last) = (format!("sha256:{}", "0".repeat(64)), sha512(b"last"));
    for (after, expected, more) in [
        (first.as_str(), &all[..PAGE], true),
        (all[2].as_str(), &all[3..], false),
        (all[PAGE].as_str(), &all[PAGE + 1..], false),
        (last.as_str(), &all[..0], false),
    ] {
        let get = send(&kuramoci, "GET", &format!("{path}?last={after}"), &[]);
        let (descriptors, link) = page(&get);
        assert_eq!(digests(&descriptors), expected, "{after}");
        assert_eq!(link.is_some(), more, "{after}");
    }
}

/// Descriptors with large annotations fill pages that each stay within the
/// size limit of a manifest.
#[test]
fn splits_large_descriptors_into_pages() {
    let kuramoci = Kuramoci::start(&[]);
    let subject = sha256(b"subject");
    push_blob(&kuramoci, "a", b"{}");
    let pad = "a".repeat(1_000_000);
    let mut pushed: Vec<Value> = (0..5)
        .map(|i| {
            let fields = json!({ "annotations": { "i": i.to_string(), "pad": pad } });
            let manifest = referrer(OCI_INDEX, &subject, fields);
            push_referrer(&kuramoci, "a", &manifest, &subject, None)
        })
        .collect();
    pushed.sort_by(|a, b| a["digest"].as_str().cmp(&b["digest"].as_str()));
    let pages = follow_links(&kuramoci, &format!("/v2/a/referrers/{subject}"), "");
    assert_eq!(pages.iter().map(Vec::len).collect::<Vec<_>>(), [4, 1]);
    assert_eq!(pages.concat(), pushed);
}

/// Two descriptors and a third that, with the commas between them, fill a
/// page to the size limit of a manifest share one page. One byte more and one
/// of them goes to a page of its own.
#[test]
fn fills_a_page_up_to_the_size_limit() {
    let kuramoci = Kuramoci::start(&[]);
    let pad = LARGEST_MANIFEST / 3 - 1000;
    for (beyond, pages) in [(0, [3].as_slice()), (1, [2, 1].as_slice())] {
        let subject = sha256(format!("subject {beyond}").as_bytes());
        let path = format!("/v2/a/referrers/{subject}");
        let length = || send(&kuramoci, "GET", &path, &[]).body().len();
        let push = |i: usize, pad: usize| {
            let fields = json!({ "annotations": { "i": i.to_string(), "p": "a".repeat(pad) } });
            let manifest = referrer(OCI_INDEX, &subject, fields);
            push_referrer(&kuramoci, "a", &manifest, &subject, None);
        };
        let empty = length();
        push(0, pad);
        push(1, pad);
        let two = length();
        let each = (two - empty - 1) / 2;
        let third = LARGEST_MANIFEST + beyond - two - 1;
        push(2, pad + third - each);
        if beyond == 0 {
            assert_eq!(length(), LARGEST_MANIFEST);
        }
        let filled = follow_links(&kuramoci, &path, "");
        assert_eq!(
            filled.iter().map(Vec::len).collect::<Vec<_>>(),
            pages,
            "{beyond}"
        );
    }
}

/// A manifest whose descriptor would not fit in a page on its own is refused,
/// although the manifest itself is within the size limit: a descriptor can be
/// longer than its manifest.
#[test]
fn refuses_a_referrer_too_large_for_a_page() {
    let kuramoci = Kuramoci::start(&[]);
    // An index without `mediaType`, with a short subject digest and pushed by
    // its sha512 digest, is shorter than its descriptor.
    let push = |subject: &str, pad: usize| {
        let index = serde_json::to_vec(&json!({
            "schemaVersion": 2,
            "manifests": [],
            "subject": { "mediaType": "", "digest": subject, "size": 0 },
            "annotations": { "p": "a".repeat(pad) },
        }))
        .expect("serialize the index");
        let put = put(&kuramoci, "a", &sha512(&index), Some(OCI_INDEX), &index);
        let body = String::from_utf8_lossy(put.body()).into_owned();
        (index.len(), put.status().as_u16(), body)
    };
    let listed = |subject: &str| {
        let get = send(&kuramoci, "GET", &format!("/v2/a/referrers/{subject}"), &[]);
        (page(&get).0.len(), get.body().len())
    };
    let probe = LARGEST_MANIFEST - 1000;
    assert_eq!(push("a:b", probe).1, 201);
    let fitting = probe + LARGEST_MANIFEST - listed("a:b").1;
    assert_eq!(push("a:c", fitting).1, 201);
    assert_eq!(listed("a:c"), (1, LARGEST_MANIFEST));
    let (len, status, body) = push("a:d", fitting + 1);
    assert!(len < LARGEST_MANIFEST, "{len}");
    assert_eq!(
        (status, body),
        (413, error("MANIFEST_INVALID", "manifest too large"))
    );
    assert_eq!(listed("a:d").0, 0);
}

/// A push of a manifest that the repository holds records nothing again.
#[test]
fn lists_a_referrer_pushed_again_once() {
    let kuramoci = Kuramoci::start(&[]);
    let subject = sha256(b"subject");
    push_blob(&kuramoci, "a", b"{}");
    let manifest = referrer(OCI_MANIFEST, &subject, json!({ "artifactType": SBOM }));
    let listed = push_referrer(&kuramoci, "a", &manifest, &subject, Some(SBOM));
    for reference in [sha256(&manifest), "latest".to_owned()] {
        let put = put(&kuramoci, "a", &reference, Some(OCI_MANIFEST), &manifest);
        assert_eq!(put.status(), 201, "{reference}");
        assert_eq!(header(&put, "oci-subject"), subject, "{reference}");
    }
    let get = send(&kuramoci, "GET", &format!("/v2/a/referrers/{subject}"), &[]);
    assert_eq!(page(&get), (vec![listed], None));
}

/// Values of the wrong type, `null` included, are refused in any manifest,
/// with a `subject` or without, and so are keys that differ from a property
/// only in case, which Go's `encoding/json` would read as the property, an
/// annotation with a lone surrogate, a subject digest or a recorded
/// `artifactType` longer than Kuramoci accepts, and a `last` that is not a
/// digest.
#[test]
fn refuses_invalid_subjects_artifact_types_annotations_and_last() {
    let kuramoci = Kuramoci::start(&[]);
    let subject = sha256(b"subject");
    push_blob(&kuramoci, "a", b"{}");
    let invalid_digest = json!({ "mediaType": OCI_MANIFEST, "digest": "sha256:a", "size": 1 });
    let long_digest = format!("a:{}", "b".repeat(254));
    let long_digest = json!({ "mediaType": OCI_MANIFEST, "digest": long_digest, "size": 1 });
    let long_type = format!("application/{}", "a".repeat(LONGEST_TYPE - 11));
    let long_config = json!({ "mediaType": long_type, "digest": sha256(b"{}"), "size": 2 });
    let mut refused: Vec<(&str, Vec<u8>)> = [
        json!({ "subject": subject }),
        json!({ "subject": invalid_digest }),
        json!({ "subject": long_digest }),
        json!({ "subject": null }),
        json!({ "Subject": descriptor(OCI_MANIFEST, b"other") }),
        json!({ "artifactType": 1 }),
        json!({ "artifactType": null }),
        json!({ "artifactType": long_type }),
        json!({ "config": long_config }),
        json!({ "ArtifactType": SBOM }),
        json!({ "annotations": { "a": 1 } }),
        json!({ "annotations": null }),
        json!({ "Annotations": {} }),
    ]
    .into_iter()
    .map(|fields| (OCI_MANIFEST, referrer(OCI_MANIFEST, &subject, fields)))
    .collect();
    let surrogate = referrer(
        OCI_MANIFEST,
        &subject,
        json!({ "annotations": { "a": "?" } }),
    );
    let surrogate = String::from_utf8_lossy(&surrogate).replace(r#""?""#, r#""\ud800""#);
    refused.push((OCI_MANIFEST, surrogate.into_bytes()));
    let image = push_image(&kuramoci, "a", OCI_MANIFEST, "image");
    let image = with(&image, json!({ "annotations": { "a": 1 } }));
    refused.push((OCI_MANIFEST, image));
    let docker = push_image(&kuramoci, "a", DOCKER_MANIFEST, "docker");
    let docker = with(&docker, json!({ "subject": subject }));
    refused.push((DOCKER_MANIFEST, docker));
    let manifest_invalid = error("MANIFEST_INVALID", "manifest invalid");
    for (media_type, manifest) in refused {
        let put = put(&kuramoci, "a", "latest", Some(media_type), &manifest);
        let body = String::from_utf8_lossy(&manifest);
        assert_eq!(put.status(), 400, "{body}");
        assert_eq!(put.body(), manifest_invalid.as_bytes(), "{body}");
    }
    let digest_invalid = error("DIGEST_INVALID", "invalid digest");
    let too_long = format!("a:{}", "b".repeat(254));
    for last in ["latest", "sha256:a", "sha256%3Aa", &too_long] {
        let path = format!("/v2/a/referrers/{subject}?last={last}");
        let get = send(&kuramoci, "GET", &path, &[]);
        assert_eq!(get.status(), 400, "{last}");
        assert_eq!(get.body(), digest_invalid.as_bytes(), "{last}");
    }
}

/// A manifest of `media_type` with `subject`, the empty config or no
/// manifests, and `fields`.
fn referrer(media_type: &str, subject: &str, fields: Value) -> Vec<u8> {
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
fn with(manifest: &[u8], fields: Value) -> Vec<u8> {
    let mut manifest: Map<String, Value> = serde_json::from_slice(manifest).expect("an object");
    let Value::Object(fields) = fields else {
        panic!("not an object: {fields}");
    };
    manifest.extend(fields);
    serde_json::to_vec(&manifest).expect("serialize the manifest")
}

/// Pushes `manifest` by digest and returns the descriptor that lists it, with
/// the `artifactType` `listed`.
fn push_referrer(
    kuramoci: &Kuramoci,
    repository: &str,
    manifest: &[u8],
    subject: &str,
    listed: Option<&str>,
) -> Value {
    let fields: Value = serde_json::from_slice(manifest).expect("a manifest");
    let media_type = fields["mediaType"].as_str().expect("a media type");
    let digest = sha256(manifest);
    let put = put(kuramoci, repository, &digest, Some(media_type), manifest);
    assert_eq!(put.status(), 201, "{}", String::from_utf8_lossy(put.body()));
    // "Pushing Manifests with Subject".
    assert_eq!(header(&put, "oci-subject"), subject);
    let mut descriptor =
        json!({ "mediaType": media_type, "digest": digest, "size": manifest.len() });
    if let Some(artifact_type) = listed {
        descriptor["artifactType"] = json!(artifact_type);
    }
    if let Some(annotations) = fields.get("annotations") {
        descriptor["annotations"] = annotations.clone();
    }
    descriptor
}

/// The descriptors and the `Link` header of a page.
fn page(response: &Response<Vec<u8>>) -> (Vec<Value>, Option<String>) {
    let body = String::from_utf8_lossy(response.body());
    assert_eq!(response.status(), 200, "{body}");
    assert_eq!(header(response, "content-type"), OCI_INDEX);
    assert!(response.body().len() <= LARGEST_MANIFEST, "{}", body.len());
    let index: Value = serde_json::from_slice(response.body()).expect("a JSON body");
    let manifests = index["manifests"].as_array().expect("descriptors").clone();
    let expected = json!({ "schemaVersion": 2, "mediaType": OCI_INDEX, "manifests": manifests });
    assert_eq!(index, expected);
    let link = response
        .headers()
        .get("link")
        .map(|link| link.to_str().expect("a visible ASCII value").to_owned());
    (manifests, link)
}

/// HEAD answers with the headers of GET, without the body.
fn assert_head(kuramoci: &Kuramoci, path: &str, get: &Response<Vec<u8>>) {
    let head = send(kuramoci, "HEAD", path, &[]);
    assert_eq!(head.status(), 200, "{path}");
    assert_eq!(head.body(), b"", "{path}");
    let length = get.body().len().to_string();
    assert_eq!(header(&head, "content-length"), length, "{path}");
    assert_eq!(header(&head, "content-type"), OCI_INDEX, "{path}");
}

/// The descriptors of each page from `path` on, through the `Link` headers,
/// each with the `OCI-Filters-Applied` header `filters`.
fn follow_links(kuramoci: &Kuramoci, path: &str, filters: &str) -> Vec<Vec<Value>> {
    let mut pages = Vec::new();
    let mut next = Some(path.to_owned());
    while let Some(path) = next {
        let get = send(kuramoci, "GET", &path, &[]);
        assert_eq!(header(&get, "oci-filters-applied"), filters, "{path}");
        let (descriptors, link) = page(&get);
        pages.push(descriptors);
        assert!(pages.len() <= MOST_PAGES, "pages do not end");
        next = link.map(|link| link_target(&link).to_owned());
    }
    pages
}

fn digests(descriptors: &[Value]) -> Vec<String> {
    let digest = |descriptor: &Value| descriptor["digest"].as_str().expect("a digest").to_owned();
    descriptors.iter().map(digest).collect()
}
