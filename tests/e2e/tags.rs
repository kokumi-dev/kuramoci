//! "Listing Tags".

use serde_json::{Value, json};
use ureq::http::Response;

use crate::support::{
    Kuramoci, NAME, OCI_MANIFEST, error, header, push_blob, push_image, put, send,
};

/// In Kuramoci's order: case-insensitive, as "Listing Tags" asks, with letters
/// compared as lower case, and by bytes where tags differ only in case.
const TAGS: [&str; 15] = [
    "0", "1-0", "1.0", "1_0", "_x", "a", "A1", "a1", "B", "b", "LATEST", "Latest", "latest", "Z",
    "z",
];

/// The most tags a page holds.
const PAGE: usize = 500;

/// A listing holds the tags of its own repository only.
#[test]
fn lists_tags_in_order() {
    let kuramoci = Kuramoci::start(&[]);
    push_tags(&kuramoci, NAME, TAGS.iter().rev().copied());
    push_tags(&kuramoci, "b", ["other"]);
    let path = format!("/v2/{NAME}/tags/list");
    let get = send(&kuramoci, "GET", &path, &[]);
    assert_eq!(page(&get, NAME), (strings(&TAGS), None));
    let other = send(&kuramoci, "GET", "/v2/b/tags/list", &[]);
    assert_eq!(page(&other, "b"), (strings(&["other"]), None));

    let head = send(&kuramoci, "HEAD", &path, &[]);
    assert_eq!(head.status(), 200);
    assert_eq!(head.body(), b"");
    let length = get.body().len().to_string();
    assert_eq!(header(&head, "content-length"), length);
}

/// Each page starts after the last tag of the one before, whether a client
/// follows the `Link` header or sets `last` itself.
#[test]
fn pages_continue_where_the_last_ended() {
    let kuramoci = Kuramoci::start(&[]);
    push_tags(&kuramoci, NAME, TAGS.iter().rev().copied());
    for n in 1..=TAGS.len() + 1 {
        let expected: Vec<Vec<String>> = TAGS.chunks(n).map(strings).collect();
        assert_eq!(follow_links(&kuramoci, NAME, n), expected, "n={n}");
        assert_eq!(set_last(&kuramoci, NAME, n), expected, "n={n}");
    }
    let first = send(&kuramoci, "GET", &format!("/v2/{NAME}/tags/list?n=2"), &[]);
    let next = format!(r#"</v2/{NAME}/tags/list?n=2&last=1-0>; rel="next""#);
    assert_eq!(page(&first, NAME), (strings(&TAGS[..2]), Some(next)));
}

/// `last` need not be a tag of the repository.
#[test]
fn starts_after_last() {
    let kuramoci = Kuramoci::start(&[]);
    push_tags(&kuramoci, "a", TAGS);
    for (last, first) in [
        ("0", 1),
        ("_", 4),
        ("A", 5),
        ("a", 6),
        ("a0", 6),
        ("A1", 7),
        ("LATESt", 11),
        ("latest", 13),
        ("z", TAGS.len()),
        ("zz", TAGS.len()),
        // Every tag sorts after the empty string.
        ("", 0),
    ] {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/a/tags/list?last={last}"),
            &[],
        );
        assert_eq!(page(&get, "a"), (strings(&TAGS[first..]), None), "{last}");
    }
    let get = send(&kuramoci, "GET", "/v2/a/tags/list?last=B&n=1", &[]);
    let next = r#"</v2/a/tags/list?n=1&last=b>; rel="next""#.to_owned();
    assert_eq!(page(&get, "a"), (strings(&["b"]), Some(next)));
}

/// "When `n` is zero, this endpoint MUST return an empty list, and MUST NOT
/// include a `Link` header."
#[test]
fn n_zero_answers_an_empty_list() {
    let kuramoci = Kuramoci::start(&[]);
    push_tags(&kuramoci, "a", TAGS);
    for query in ["n=0", "n=00", "n=0&last=a"] {
        let get = send(&kuramoci, "GET", &format!("/v2/a/tags/list?{query}"), &[]);
        assert_eq!(page(&get, "a"), (Vec::new(), None), "{query}");
    }
}

/// "The response to such a request MAY return fewer than `<int>` results, but
/// only when the total number of tags attached to the repository is less
/// than `<int>` or a `Link` header is provided."
#[test]
fn caps_a_page() {
    let kuramoci = Kuramoci::start(&[]);
    let tags: Vec<String> = (0..=PAGE).map(|i| format!("t{i:03}")).collect();
    push_tags(&kuramoci, "a", tags.iter().map(String::as_str));
    let next = format!(r#"</v2/a/tags/list?n={PAGE}&last=t499>; rel="next""#);
    let beyond_usize = "1".repeat(30);
    for query in ["", "?n=501", "?n=1000000", &format!("?n={beyond_usize}")] {
        let get = send(&kuramoci, "GET", &format!("/v2/a/tags/list{query}"), &[]);
        let expected = (tags[..PAGE].to_vec(), Some(next.clone()));
        assert_eq!(page(&get, "a"), expected, "{query}");
    }
    let rest = send(&kuramoci, "GET", link_target(&next), &[]);
    assert_eq!(page(&rest, "a"), (tags[PAGE..].to_vec(), None));
}

#[test]
fn rejects_invalid_parameters() {
    let kuramoci = Kuramoci::start(&[]);
    push_tags(&kuramoci, "a", ["latest"]);
    for n in ["", "-1", "1.5", "0x10", "a", "%201", "1%20", "%2B"] {
        let get = send(&kuramoci, "GET", &format!("/v2/a/tags/list?n={n}"), &[]);
        assert_eq!(get.status(), 400, "{n}");
        assert_eq!(get.body(), b"", "{n}");
    }
    let tag_invalid = error("MANIFEST_INVALID", "invalid tag");
    let too_long = "a".repeat(129);
    for last in [".a", "-a", "a%2Fb", "a:b", "%C3%A9", &too_long] {
        let get = send(
            &kuramoci,
            "GET",
            &format!("/v2/a/tags/list?last={last}"),
            &[],
        );
        assert_eq!(get.status(), 400, "{last}");
        assert_eq!(get.body(), tag_invalid.as_bytes(), "{last}");
    }
}

/// "Assuming a repository is found, this request MUST return a `200 OK`
/// response code. The list of tags MAY be empty if there are no tags on the
/// repository."
#[test]
fn lists_no_tags_of_a_repository_without_them() {
    let kuramoci = Kuramoci::start(&[]);
    push_blob(&kuramoci, "a", b"blob");
    let get = send(&kuramoci, "GET", "/v2/a/tags/list", &[]);
    assert_eq!(page(&get, "a"), (Vec::new(), None));
}

#[test]
fn answers_name_unknown_for_a_repository_that_does_not_exist() {
    let kuramoci = Kuramoci::start(&[]);
    let name_unknown = error("NAME_UNKNOWN", "repository name not known to registry");
    for (method, query) in [
        ("GET", ""),
        ("GET", "?n=0"),
        ("GET", "?n=1&last=a"),
        ("HEAD", ""),
    ] {
        let path = format!("/v2/{NAME}/tags/list{query}");
        let response = send(&kuramoci, method, &path, &[]);
        assert_eq!(response.status(), 404, "{method} {path}");
        let content_type = header(&response, "content-type");
        assert_eq!(content_type, "application/json", "{method} {path}");
        let body = if method == "HEAD" { "" } else { &name_unknown };
        assert_eq!(response.body(), body.as_bytes(), "{method} {path}");
    }
}

/// Pushes one image and tags it with each of `tags`.
fn push_tags<'a>(kuramoci: &Kuramoci, repository: &str, tags: impl IntoIterator<Item = &'a str>) {
    let image = push_image(kuramoci, repository, OCI_MANIFEST, "a");
    for tag in tags {
        let put = put(kuramoci, repository, tag, Some(OCI_MANIFEST), &image);
        assert_eq!(put.status(), 201, "{tag}");
    }
}

/// The tags and the `Link` header of a page of `repository`.
fn page(response: &Response<Vec<u8>>, repository: &str) -> (Vec<String>, Option<String>) {
    assert_eq!(response.status(), 200);
    assert_eq!(header(response, "content-type"), "application/json");
    let body: Value = serde_json::from_slice(response.body()).expect("a JSON body");
    let tags = body["tags"].as_array().expect("a list of tags").clone();
    assert_eq!(body, json!({ "name": repository, "tags": tags }));
    let tags = tags
        .iter()
        .map(|tag| tag.as_str().expect("a tag").to_owned())
        .collect();
    let link = response
        .headers()
        .get("link")
        .map(|link| link.to_str().expect("a visible ASCII value").to_owned());
    (tags, link)
}

/// The pages of `TAGS` from the first with `n`, through the `Link` headers.
fn follow_links(kuramoci: &Kuramoci, repository: &str, n: usize) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    let mut path = Some(format!("/v2/{repository}/tags/list?n={n}"));
    while let Some(next) = path {
        let (tags, link) = page(&send(kuramoci, "GET", &next, &[]), repository);
        pages.push(tags);
        assert_ends(&pages);
        path = link.as_deref().map(|link| link_target(link).to_owned());
    }
    pages
}

/// The pages of `TAGS` from the first with `n`, each after the last tag of
/// the one before, until a page has fewer than `n` tags.
fn set_last(kuramoci: &Kuramoci, repository: &str, n: usize) -> Vec<Vec<String>> {
    let mut pages: Vec<Vec<String>> = Vec::new();
    loop {
        let last = pages.last().and_then(|tags| tags.last());
        let query = last.map_or(String::new(), |last| format!("&last={last}"));
        let path = format!("/v2/{repository}/tags/list?n={n}{query}");
        let (tags, _) = page(&send(kuramoci, "GET", &path, &[]), repository);
        let full = tags.len() == n;
        if !tags.is_empty() {
            pages.push(tags);
            assert_ends(&pages);
        }
        if !full {
            return pages;
        }
    }
}

/// Pages that cycle would never end. Each page of `TAGS` holds at least one
/// tag, so there are no more pages than tags.
fn assert_ends(pages: &[Vec<String>]) {
    assert!(pages.len() <= TAGS.len(), "pages do not end: {pages:?}");
}

/// The URI reference of a `Link` header with `rel="next"`.
fn link_target(link: &str) -> &str {
    link.strip_prefix('<')
        .and_then(|link| link.strip_suffix(r#">; rel="next""#))
        .unwrap_or_else(|| panic!("unexpected Link header {link:?}"))
}

fn strings(tags: &[&str]) -> Vec<String> {
    tags.iter().map(|&tag| tag.to_owned()).collect()
}
