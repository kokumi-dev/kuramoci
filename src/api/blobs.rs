use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use hyper::body::{Bytes, Incoming};
use hyper::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderName, HeaderValue,
};
use hyper::{Method, Request, Response, StatusCode};

use super::body::SizedBody;
use super::range::Range;
use super::{Api, Body, Error, empty, full, header_value, internal};
use crate::reference::{Digest, Name};

pub const DOCKER_CONTENT_DIGEST: HeaderName = HeaderName::from_static("docker-content-digest");

/// "Pulling blobs" and "Checking if content exists in the registry".
pub async fn get(
    api: &Api,
    name: &Name,
    digest: &Digest,
    request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let store = &api.store;
    // RFC 9110 defines `Range` for GET only.
    if request.method() == Method::HEAD {
        let size = store
            .blob_size(name, digest)
            .await
            .map_err(internal)?
            .ok_or(Error::BlobUnknown)?;
        let mut response = blob(StatusCode::OK, full(Bytes::new()));
        let headers = response.headers_mut();
        // hyper keeps it on a response to HEAD, whose body is empty.
        headers.insert(CONTENT_LENGTH, HeaderValue::from(size));
        headers.insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
        return Ok(response);
    }
    let (file, size) = store
        .open_blob(name, digest)
        .await
        .map_err(internal)?
        .ok_or(Error::BlobUnknown)?;
    Ok(match Range::requested(request.headers(), size) {
        Range::Full => {
            let mut response = blob(StatusCode::OK, file_body(file, 0, size));
            // Not on a 206: "Pulling blobs" asks that it match the body.
            response
                .headers_mut()
                .insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
            response
        }
        Range::Part { first, last } => {
            let mut response = blob(
                StatusCode::PARTIAL_CONTENT,
                file_body(file, first, last - first + 1),
            );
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

/// Reads the file on blocking threads.
fn file_body(file: File, offset: u64, len: u64) -> SizedBody {
    let file = Arc::new(file);
    SizedBody::new(offset, len, move |offset, len| {
        let file = Arc::clone(&file);
        async move {
            tokio::task::spawn_blocking(move || {
                let mut data = vec![0; len];
                // Fails on a file shorter than its row says.
                file.read_exact_at(&mut data, offset)?;
                Ok(Bytes::from(data))
            })
            .await
            .unwrap_or_else(|err| Err(io::Error::other(err)))
        }
    })
}
