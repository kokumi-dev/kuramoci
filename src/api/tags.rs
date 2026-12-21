use std::num::IntErrorKind;

use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderValue, LINK};
use hyper::{Request, Response};
use serde_json::json;

use super::{Api, Body, Error, full, header_value, internal, query};
use crate::reference::{Name, Tag};

/// The most tags a page holds, whatever `n` asks for. "Listing Tags" allows
/// fewer than `n` with a `Link` header. A response holds its body until it is
/// sent, and the tags of a full page take at most 65,500 bytes of it: 500 of
/// the longest, 128 bytes, with their quotes and commas. That is no more than
/// a chunk of a streamed blob or manifest.
const PAGE: usize = 500;

/// "Listing Tags", with `n` and `last`. A `Link` header points to the next
/// page while more tags follow.
pub async fn list(
    api: &Api,
    name: &Name,
    request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let query = request.uri().query();
    let page_size = page_size(query)?;
    let start_after = start_after(query)?;
    let page = api
        .store
        .list_tags(name, start_after.as_ref(), page_size)
        .await
        .map_err(internal)?
        .ok_or(Error::NameUnknown)?;
    let tags: Vec<&str> = page.tags.iter().map(Tag::as_str).collect();
    let body = json!({ "name": name.as_str(), "tags": tags }).to_string();
    let mut response = Response::new(full(body));
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    // A page of `n=0` has no tag to continue after, and "When `n` is zero,
    // this endpoint ... MUST NOT include a `Link` header."
    if page.more
        && let Some(final_tag) = page.tags.last()
    {
        headers.insert(LINK, header_value(next(name, page_size, final_tag))?);
    }
    Ok(response)
}

/// `n`, at most `PAGE`, and `PAGE` without `n`. A number too large for
/// `usize` asks for more than a page too.
fn page_size(query: Option<&str>) -> Result<usize, Error> {
    let Some(n) = query::get(query, "n") else {
        return Ok(PAGE);
    };
    match n.parse::<usize>() {
        Ok(n) => Ok(n.min(PAGE)),
        Err(err) if *err.kind() == IntErrorKind::PosOverflow => Ok(PAGE),
        Err(_) => Err(Error::PageSizeInvalid),
    }
}

/// The tag that `last` names, after which the page starts. "`<tagname>` MUST
/// NOT be a numerical index, but rather it MUST be a proper tag." An empty
/// `last` starts at the first tag, as every tag sorts after the empty string.
fn start_after(query: Option<&str>) -> Result<Option<Tag>, Error> {
    match query::get(query, "last") {
        None => Ok(None),
        Some(value) if value.is_empty() => Ok(None),
        Some(value) => Tag::parse(&value).map(Some).ok_or(Error::TagInvalid),
    }
}

/// The `Link` header to the page after `final_tag`, the last tag of this page,
/// with this page's size, RFC 5988, section 5. Names and tags need no
/// escaping in a path or a query: their grammars allow only letters, digits
/// and `._-/`.
fn next(name: &Name, page_size: usize, final_tag: &Tag) -> String {
    format!(
        r#"</v2/{name}/tags/list?n={page_size}&last={}>; rel="next""#,
        final_tag.as_str()
    )
}
