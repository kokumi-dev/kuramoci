use std::io;
use std::sync::Arc;

use hyper::body::Incoming;
use hyper::header::{CONTENT_TYPE, HeaderName, HeaderValue, LINK};
use hyper::{Request, Response};

use super::body::SizedBody;
use super::{Api, Body, Error, header_value, internal, query};
use crate::manifest::MediaType;
use crate::reference::{Digest, Name};
use crate::storage::ReferrerPage;

const OCI_FILTERS_APPLIED: HeaderName = HeaderName::from_static("oci-filters-applied");

/// "Listing Referrers", with the filter on `artifactType` that it recommends.
/// A repository or subject without referrers gets an empty index, since a
/// registry that supports the API "MUST NOT return a `404 Not Found`".
///
/// The spec defines no query for the next page. Kuramoci's `Link` header names
/// the last digest of the page in `last`, and carries the filter.
pub async fn list(
    api: &Api,
    name: &Name,
    subject: &Digest,
    request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let query = request.uri().query();
    let artifact_type = non_empty(query, "artifactType");
    let after = non_empty(query, "last")
        .map(|last| Digest::parse(&last).ok_or(Error::DigestInvalid))
        .transpose()?;
    let page = api
        .store
        .list_referrers(name, subject, artifact_type.as_deref(), after.as_ref())
        .await
        .map_err(internal)?;
    let link = page
        .next()
        .map(|last| next(name, subject, artifact_type.as_deref(), last));
    let mut response = page_body(api, name, page).into_response(request.method());
    let headers = response.headers_mut();
    let index = MediaType::OciIndex.as_str();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static(index));
    // "If filtering is requested and applied, the response MUST include a
    // header `OCI-Filters-Applied: artifactType`".
    if artifact_type.is_some() {
        headers.insert(
            OCI_FILTERS_APPLIED,
            HeaderValue::from_static("artifactType"),
        );
    }
    if let Some(link) = link {
        headers.insert(LINK, header_value(link)?);
    }
    Ok(response)
}

/// An empty value counts as missing: no media type and no digest is empty.
fn non_empty(query: Option<&str>, key: &str) -> Option<String> {
    query::get(query, key).filter(|value| !value.is_empty())
}

/// Reads the descriptors a chunk at a time while the response is sent.
fn page_body(api: &Api, name: &Name, page: ReferrerPage) -> SizedBody {
    let (store, name, size, page) = (api.store.clone(), name.clone(), page.size(), Arc::new(page));
    SizedBody::new(0, size, move |offset, len| {
        let (store, name, page) = (store.clone(), name.clone(), Arc::clone(&page));
        async move {
            store
                .read_referrers(&name, &page, offset, len)
                .await
                .map_err(io::Error::other)?
                .ok_or_else(|| io::ErrorKind::NotFound.into())
        }
    })
}

/// The `Link` header to the page after `last`, RFC 5988, section 5. Names and
/// digests need no escaping in a path or a query: their grammars allow only
/// letters, digits and `._-/+=:`.
fn next(name: &Name, subject: &Digest, artifact_type: Option<&str>, last: &Digest) -> String {
    let filter = artifact_type.map_or_else(String::new, |artifact_type| {
        format!("artifactType={}&", query::encode(artifact_type))
    });
    format!(r#"</v2/{name}/referrers/{subject}?{filter}last={last}>; rel="next""#)
}
