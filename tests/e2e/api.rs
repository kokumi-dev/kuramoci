use ureq::http::{Request, Response};

use crate::support::{Kuramoci, agent};

/// A name that contains every word that follows a name in a path, so that
/// only a path read from its end finds the endpoint.
const NAME: &str = "a/blobs/uploads/manifests/tags/list/referrers";
const DIGEST: &str = "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

/// "Determining Support".
#[test]
fn v2_answers_200() {
    let kuramoci = Kuramoci::start(&[]);
    let agent = agent();
    let get = agent.get(kuramoci.url("/v2/")).call().expect("GET /v2/");
    assert_eq!(get.status(), 200);
    let head = agent.head(kuramoci.url("/v2/")).call().expect("HEAD /v2/");
    assert_eq!(head.status(), 200);
}

#[test]
fn paths_outside_the_api_answer_404() {
    let kuramoci = Kuramoci::start(&[]);
    let paths = [
        "/",
        "/v2",
        "/v3/",
        "/v2/a",
        "/v2/a/tags/list/",
        "/v2/a/blobs/uploads/1/2",
        "/v2/blobs/uploads/1",
    ];
    for path in paths {
        let response = send(&kuramoci, "GET", path);
        assert_eq!(response.status(), 404, "{path}");
        assert_eq!(response.body(), "", "{path}");
    }
}

/// Until the endpoints are implemented.
#[test]
fn valid_requests_answer_name_unknown() {
    let kuramoci = Kuramoci::start(&[]);
    let requests = [
        ("GET", format!("/v2/{NAME}/blobs/{DIGEST}")),
        ("HEAD", format!("/v2/{NAME}/blobs/{DIGEST}")),
        ("GET", format!("/v2/{NAME}/manifests/latest")),
        ("HEAD", format!("/v2/{NAME}/manifests/{DIGEST}")),
        ("POST", format!("/v2/{NAME}/blobs/uploads/")),
        ("POST", format!("/v2/{NAME}/blobs/uploads/?digest={DIGEST}")),
        ("PATCH", format!("/v2/{NAME}/blobs/uploads/1")),
        ("PUT", format!("/v2/{NAME}/blobs/uploads/1?digest={DIGEST}")),
        ("PUT", format!("/v2/{NAME}/manifests/latest")),
        ("GET", format!("/v2/{NAME}/tags/list")),
        ("GET", format!("/v2/{NAME}/tags/list?n=1&last=a")),
        ("DELETE", format!("/v2/{NAME}/manifests/{DIGEST}")),
        ("DELETE", format!("/v2/{NAME}/blobs/{DIGEST}")),
        (
            "POST",
            format!("/v2/{NAME}/blobs/uploads/?mount={DIGEST}&from=b"),
        ),
        ("GET", format!("/v2/{NAME}/referrers/{DIGEST}")),
        (
            "GET",
            format!("/v2/{NAME}/referrers/{DIGEST}?artifactType=a%2Fb"),
        ),
        ("GET", format!("/v2/{NAME}/blobs/uploads/1")),
    ];
    let name_unknown = error("NAME_UNKNOWN", "repository name not known to registry");
    for (method, path) in requests {
        let response = send(&kuramoci, method, &path);
        assert_eq!(response.status(), 404, "{method} {path}");
        let content_type = &response.headers()["content-type"];
        assert_eq!(content_type, "application/json", "{method} {path}");
        let body = if method == "HEAD" { "" } else { &name_unknown };
        assert_eq!(response.body(), body, "{method} {path}");
    }
}

/// The `Allow` header also shows which endpoint a path was read as.
#[test]
fn other_methods_answer_405_with_allow() {
    let kuramoci = Kuramoci::start(&[]);
    let routes = [
        ("/v2/".to_owned(), "GET, HEAD"),
        (format!("/v2/{NAME}/blobs/{DIGEST}"), "GET, HEAD, DELETE"),
        (format!("/v2/{NAME}/blobs/uploads/"), "POST"),
        (
            format!("/v2/{NAME}/blobs/uploads/1"),
            "GET, HEAD, PATCH, PUT",
        ),
        (
            format!("/v2/{NAME}/manifests/latest"),
            "GET, HEAD, PUT, DELETE",
        ),
        (format!("/v2/{NAME}/tags/list"), "GET, HEAD"),
        (format!("/v2/{NAME}/referrers/{DIGEST}"), "GET, HEAD"),
    ];
    let unsupported = error("UNSUPPORTED", "the operation is unsupported");
    for (path, allow) in routes {
        let response = send(&kuramoci, "OPTIONS", &path);
        assert_eq!(response.status(), 405, "{path}");
        assert_eq!(response.headers()["allow"], allow, "{path}");
        assert_eq!(response.body(), &unsupported, "{path}");
    }
    // The spec has no endpoint to cancel an upload.
    let response = send(&kuramoci, "DELETE", "/v2/a/blobs/uploads/1");
    assert_eq!(response.status(), 405);
}

#[test]
fn rejects_invalid_names_tags_and_digests() {
    let kuramoci = Kuramoci::start(&[]);
    let short_sha512 = format!("/v2/a/blobs/{}", DIGEST.replace("sha256", "sha512"));
    let name_invalid = error("NAME_INVALID", "invalid repository name");
    let tag_invalid = error("MANIFEST_INVALID", "invalid tag");
    let digest_invalid = error("DIGEST_INVALID", "invalid digest");
    let requests = [
        ("GET", "/v2/A/manifests/latest", &name_invalid),
        ("POST", "/v2/a//b/blobs/uploads/", &name_invalid),
        ("GET", "/v2/a/manifests/.latest", &tag_invalid),
        // The conformance suite sends this digest and expects 400 or 404.
        (
            "PUT",
            "/v2/a/manifests/sha256:baddigeststring",
            &digest_invalid,
        ),
        (
            "GET",
            "/v2/a/manifests/sha256:baddigeststring",
            &digest_invalid,
        ),
        ("GET", &short_sha512, &digest_invalid),
        ("GET", "/v2/a/referrers/latest", &digest_invalid),
    ];
    for (method, path, body) in requests {
        let response = send(&kuramoci, method, path);
        assert_eq!(response.status(), 400, "{method} {path}");
        assert_eq!(response.body(), body, "{method} {path}");
    }
    // The id names a file, so it is checked too.
    let upload_unknown = error("BLOB_UPLOAD_UNKNOWN", "blob upload unknown to registry");
    for id in ["..", ".", "a.b"] {
        let response = send(&kuramoci, "PATCH", &format!("/v2/a/blobs/uploads/{id}"));
        assert_eq!(response.status(), 404, "{id}");
        assert_eq!(response.body(), &upload_unknown, "{id}");
    }
    // "Digests" asks to accept other algorithms that match the grammar.
    let other_algorithm = "/v2/a/blobs/sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564";
    assert_eq!(send(&kuramoci, "GET", other_algorithm).status(), 404);
}

fn send(kuramoci: &Kuramoci, method: &str, path: &str) -> Response<String> {
    let request = Request::builder()
        .method(method)
        .uri(kuramoci.url(path))
        .body(())
        .expect("build the request");
    let response = agent().run(request).expect(path);
    let (parts, mut body) = response.into_parts();
    let body = body.read_to_string().expect("read the body");
    Response::from_parts(parts, body)
}

fn error(code: &str, message: &str) -> String {
    format!(r#"{{"errors":[{{"code":"{code}","message":"{message}"}}]}}"#)
}
