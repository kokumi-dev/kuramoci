use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use http_body_util::BodyExt;
use hyper::body::{Bytes, Frame, Incoming, SizeHint};
use hyper::header::{
    ACCEPT_RANGES, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE, HeaderName, HeaderValue,
};
use hyper::{Method, Request, Response, StatusCode};
use tokio::task::JoinHandle;

use super::range::Range;
use super::{Api, Body, Error, empty, full, header_value, internal};
use crate::reference::{Digest, Name};

pub const DOCKER_CONTENT_DIGEST: HeaderName = HeaderName::from_static("docker-content-digest");

const CHUNK: usize = 64 * 1024;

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
            let mut response = blob(StatusCode::OK, FileBody::new(file, 0, size));
            // Not on a 206: "Pulling blobs" asks that it match the body.
            response
                .headers_mut()
                .insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
            response
        }
        Range::Part { first, last } => {
            let mut response = blob(
                StatusCode::PARTIAL_CONTENT,
                FileBody::new(file, first, last - first + 1),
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

/// Its exact size hint makes hyper send `Content-Length`.
struct FileBody {
    file: Arc<File>,
    offset: u64,
    len: u64,
    reading: Option<JoinHandle<io::Result<Bytes>>>,
}

impl FileBody {
    fn new(file: File, offset: u64, len: u64) -> Self {
        Self {
            file: Arc::new(file),
            offset,
            len,
            reading: None,
        }
    }
}

impl From<FileBody> for Body {
    fn from(body: FileBody) -> Self {
        body.boxed_unsync()
    }
}

impl hyper::body::Body for FileBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        if this.len == 0 {
            return Poll::Ready(None);
        }
        let chunk = usize::try_from(this.len).map_or(CHUNK, |len| len.min(CHUNK));
        let reading = this.reading.get_or_insert_with(|| {
            let (file, offset) = (Arc::clone(&this.file), this.offset);
            tokio::task::spawn_blocking(move || {
                let mut data = vec![0; chunk];
                // Fails on a file shorter than its row says, which hyper
                // answers by closing the connection.
                file.read_exact_at(&mut data, offset)?;
                Ok(Bytes::from(data))
            })
        });
        let read =
            ready!(Pin::new(reading).poll(cx)).unwrap_or_else(|err| Err(io::Error::other(err)));
        this.reading = None;
        Poll::Ready(Some(match read {
            Ok(data) => {
                this.offset += data.len() as u64;
                this.len -= data.len() as u64;
                Ok(Frame::data(data))
            }
            Err(err) => {
                this.len = 0;
                Err(err)
            }
        }))
    }

    fn is_end_stream(&self) -> bool {
        self.len == 0
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len)
    }
}
