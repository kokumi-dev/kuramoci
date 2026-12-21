use hyper::body::Bytes;
use hyper::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderName, HeaderValue,
};
use hyper::{Method, Request, Response, StatusCode};

use super::body::SizedBody;
use super::range::Range;
use super::{Api, Body, Error, RequestBody, empty, full, header_value, internal};
use crate::reference::{Digest, Name};
use crate::storage::{BlobDelete, BlobReader};

pub const DOCKER_CONTENT_DIGEST: HeaderName = HeaderName::from_static("docker-content-digest");

/// "Pulling blobs" and "Checking if content exists in the registry". A blob
/// whose file is missing, or not as long as its row records, counts as absent
/// (ADR 1, point 3). Only a GET of the whole blob checks the content against
/// the digest, also one whose `Range` covers the whole blob. So a HEAD answers
/// 200 for a blob whose content does not match until such a GET finds it, and
/// a smaller part that a `Range` request asks for is served unchecked. A
/// `HEAD` that finds the blob confirms it, so that garbage collection keeps it
/// for a grace period (ADR 2, point 1).
pub async fn get(
    api: &Api,
    name: &Name,
    digest: &Digest,
    request: &Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    let stored = api
        .store
        .open_blob(name, digest)
        .await
        .map_err(internal)?
        .ok_or(Error::BlobUnknown)?;
    let size = stored.size();
    // RFC 9110 defines `Range` for GET only.
    if request.method() == Method::HEAD {
        api.store.confirm_blob(name, digest);
        let mut response = blob(StatusCode::OK, full(Bytes::new()));
        let headers = response.headers_mut();
        // hyper keeps it on a response to HEAD, whose body is empty.
        headers.insert(CONTENT_LENGTH, HeaderValue::from(size));
        headers.insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
        return Ok(response);
    }
    Ok(match Range::requested(request.headers(), size) {
        Range::Full => {
            let mut response = blob(StatusCode::OK, file_body(stored.checked(), 0, size));
            // Not on a 206: "Pulling blobs" asks that it match the body.
            response
                .headers_mut()
                .insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
            response
        }
        Range::Part { first, last } => {
            let len = last - first + 1;
            let reader = if first == 0 && len == size {
                stored.checked()
            } else {
                stored.unchecked()
            };
            let mut response = blob(StatusCode::PARTIAL_CONTENT, file_body(reader, first, len));
            let content_range = format!("bytes {first}-{last}/{size}");
            response
                .headers_mut()
                .insert(CONTENT_RANGE, header_value(content_range)?);
            response
        }
        Range::Unsatisfiable => {
            let mut response = empty(StatusCode::RANGE_NOT_SATISFIABLE);
            let content_range = format!("bytes */{size}");
            response
                .headers_mut()
                .insert(CONTENT_RANGE, header_value(content_range)?);
            response
        }
    })
}

/// "Deleting Blobs", as ADR 4, points 4 and 5, decide: 202 once the removal is
/// committed, 404 where a `GET` answers 404, and 405 while a manifest of the
/// repository references the blob.
pub async fn delete(api: &Api, name: &Name, digest: &Digest) -> Result<Response<Body>, Error> {
    match api
        .store
        .delete_blob(name, digest)
        .await
        .map_err(internal)?
    {
        BlobDelete::Deleted => Ok(empty(StatusCode::ACCEPTED)),
        BlobDelete::Unknown => Err(Error::BlobUnknown),
        BlobDelete::Referenced => Err(Error::BlobReferenced),
    }
}

fn blob(status: StatusCode, body: impl Into<Body>) -> Response<Body> {
    let mut response = Response::new(body.into());
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    response
}

/// A read that fails ends the body before its `Content-Length`, and hyper
/// closes the connection, so that the client sees a broken transfer: the head
/// and the parts before the failed read, then the close. What hyper still
/// holds then is lost. It writes what it holds whenever a read is not ready
/// when it polls the body, and at the latest once it holds 417,792 bytes, by
/// default.
fn file_body(reader: BlobReader, offset: u64, len: u64) -> SizedBody {
    SizedBody::new(offset, len, move |offset, len| {
        let reader = reader.clone();
        async move { reader.read(offset, len).await }
    })
}
