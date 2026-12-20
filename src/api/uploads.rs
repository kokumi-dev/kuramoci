use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONTENT_RANGE, HeaderMap, HeaderValue, LOCATION, RANGE};
use hyper::{Request, Response, StatusCode};

use super::blobs::DOCKER_CONTENT_DIGEST;
use super::range::position;
use super::{Api, Body, Error, empty, header_value, internal, query};
use crate::reference::{Digest, Name, UploadId};
use crate::storage::{BlobWriter, Chunk, PushError};

/// "Pushing a blob monolithically", "Pushing a blob in chunks" and
/// "Mounting a blob from another repository". Without a digest, and so with
/// `mount`, it starts a session.
pub async fn start(
    api: &Api,
    name: &Name,
    request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let Some(digest) = query::get(request.uri().query(), "digest") else {
        let id = api.store.start_upload(name).await.map_err(internal)?;
        let mut response = empty(StatusCode::ACCEPTED);
        response
            .headers_mut()
            .insert(LOCATION, session_location(name, &id)?);
        return Ok(response);
    };
    let digest = Digest::parse(&digest).ok_or(Error::DigestInvalid)?;
    let writer = api.store.upload(name, &digest).await.map_err(push_error)?;
    push(writer, request.into_body(), api.body_timeout).await?;
    created(name, &digest)
}

/// "Pushing a blob in chunks": the offset to resume from.
pub async fn status(api: &Api, name: &Name, id: &UploadId) -> Result<Response<Body>, Error> {
    let offset = api
        .store
        .upload_offset(name, id)
        .await
        .map_err(internal)?
        .ok_or(Error::UploadUnknown)?;
    progress(StatusCode::NO_CONTENT, name, id, offset)
}

/// "Pushing a blob in chunks". A chunk without `Content-Range` goes at the
/// session's offset: the conformance suite's "Blob streaming" test sends one.
pub async fn append(
    api: &Api,
    name: &Name,
    id: &UploadId,
    request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let (range, body) = range_and_body(request)?;
    let mut chunk = api
        .store
        .append_upload(name, id, range.map(|range| range.first))
        .await
        .map_err(push_error)?;
    let offset = receive_chunk(&mut chunk, body, api.body_timeout).await?;
    progress(StatusCode::ACCEPTED, name, id, offset)
}

/// "Pushing a blob monolithically" and "Pushing a blob in chunks". A final
/// chunk, which comes with `Content-Range`, is kept like the chunk of a PATCH
/// when the request fails, and the upload is closed after it.
pub async fn finish(
    api: &Api,
    name: &Name,
    id: &UploadId,
    request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let digest = query::get(request.uri().query(), "digest")
        .and_then(|digest| Digest::parse(&digest))
        .ok_or(Error::DigestInvalid)?;
    let (range, body) = range_and_body(request)?;
    let Some(range) = range else {
        let writer = api
            .store
            .resume_upload(name, id, &digest)
            .await
            .map_err(push_error)?;
        push(writer, body, api.body_timeout).await?;
        return created(name, &digest);
    };
    let mut chunk = api
        .store
        .append_final_chunk(name, id, range.first, &digest)
        .await
        .map_err(push_error)?;
    receive_chunk(&mut chunk, body, api.body_timeout).await?;
    let writer = api
        .store
        .close_upload(name, chunk, &digest)
        .await
        .map_err(push_error)?;
    writer.publish().await.map_err(push_error)?;
    created(name, &digest)
}

/// Commits what reached the file also after a failed request, so that the
/// client can resume from what arrived (ADR 1, point 3). Returns the
/// session's new offset.
async fn receive_chunk(
    chunk: &mut Chunk,
    mut body: Incoming,
    timeout: Duration,
) -> Result<u64, Error> {
    let received: Result<(), Error> = async {
        while let Some(data) = next_data(&mut body, timeout).await? {
            chunk.write(data).await.map_err(internal)?;
        }
        Ok(())
    }
    .await;
    let offset = chunk.commit().await.map_err(internal);
    received?;
    offset
}

async fn push(mut writer: BlobWriter, body: Incoming, timeout: Duration) -> Result<(), Error> {
    if let Err(err) = receive(&mut writer, body, timeout).await {
        writer.abandon().await;
        return Err(err);
    }
    writer.publish().await.map_err(push_error)
}

async fn receive(
    writer: &mut BlobWriter,
    mut body: Incoming,
    timeout: Duration,
) -> Result<(), Error> {
    while let Some(data) = next_data(&mut body, timeout).await? {
        writer.write(data).await.map_err(internal)?;
    }
    Ok(())
}

/// `None` at the end of the body. hyper's header timeout ends once the
/// headers are in, so a body that stops arriving needs a timeout of its own.
async fn next_data(body: &mut Incoming, timeout: Duration) -> Result<Option<Bytes>, Error> {
    loop {
        let frame = tokio::time::timeout(timeout, body.frame())
            .await
            .map_err(|_| Error::RequestTimeout)?;
        match frame {
            None => return Ok(None),
            Some(Err(_)) => return Err(Error::UploadInvalid),
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    return Ok(Some(data));
                }
            }
        }
    }
}

/// The `Content-Range` of a chunk, inclusive on both ends ("Pushing a blob in
/// chunks").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChunkRange {
    first: u64,
    last: u64,
}

impl ChunkRange {
    /// `None` without the header. The spec asks for `^[0-9]+-[0-9]+$`, and a
    /// range cannot end before it starts. A position beyond 64 bits saturates,
    /// as in `Range`.
    fn requested(headers: &HeaderMap) -> Result<Option<Self>, Error> {
        let Some(header) = headers.get(CONTENT_RANGE) else {
            return Ok(None);
        };
        header
            .to_str()
            .ok()
            .and_then(Self::parse)
            .map(Some)
            .ok_or(Error::UploadInvalid)
    }

    fn parse(text: &str) -> Option<Self> {
        let (first, last) = text.split_once('-')?;
        let (first, last) = (position(first)?, position(last)?);
        (first <= last).then_some(Self { first, last })
    }

    fn len(self) -> u64 {
        (self.last - self.first).saturating_add(1)
    }
}

/// "Pushing a blob in chunks" gives a chunk both `Content-Range` and
/// `Content-Length`. hyper reads exactly `Content-Length` bytes, so a chunk of
/// another length is refused before its body is read.
fn range_and_body(request: Request<Incoming>) -> Result<(Option<ChunkRange>, Incoming), Error> {
    let range = ChunkRange::requested(request.headers())?;
    let body = request.into_body();
    match range {
        Some(range) if body.size_hint().exact() != Some(range.len()) => Err(Error::SizeInvalid),
        _ => Ok((range, body)),
    }
}

/// The headers that "Pushing a blob in chunks" asks for after a chunk and in
/// answer to a GET.
fn progress(
    status: StatusCode,
    name: &Name,
    id: &UploadId,
    offset: u64,
) -> Result<Response<Body>, Error> {
    let mut response = empty(status);
    let headers = response.headers_mut();
    headers.insert(LOCATION, session_location(name, id)?);
    // The position of the last byte, so -1 before the first: the next chunk
    // starts one after it.
    let last = i128::from(offset) - 1;
    headers.insert(RANGE, header_value(format!("0-{last}"))?);
    Ok(response)
}

fn session_location(name: &Name, id: &UploadId) -> Result<HeaderValue, Error> {
    header_value(format!("/v2/{name}/blobs/uploads/{id}"))
}

fn created(name: &Name, digest: &Digest) -> Result<Response<Body>, Error> {
    let mut response = empty(StatusCode::CREATED);
    let headers = response.headers_mut();
    let location = format!("/v2/{name}/blobs/{digest}");
    headers.insert(LOCATION, header_value(location)?);
    headers.insert(DOCKER_CONTENT_DIGEST, header_value(digest)?);
    Ok(response)
}

fn push_error(err: PushError) -> Error {
    match err {
        PushError::DigestUnsupported => Error::DigestUnsupported,
        PushError::UploadUnknown => Error::UploadUnknown,
        PushError::OutOfOrder => Error::OutOfOrder,
        PushError::DigestMismatch => Error::DigestMismatch,
        PushError::Storage(err) => internal(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_ranges() {
        let range = |first, last| Some(ChunkRange { first, last });
        assert_eq!(ChunkRange::parse("0-0"), range(0, 0));
        assert_eq!(ChunkRange::parse("1024-2047"), range(1024, 2047));
        assert_eq!(range(1024, 2047).map(ChunkRange::len), Some(1024));
        for invalid in [
            "",
            "-",
            "0-",
            "-0",
            "1-0",
            "+0-1",
            "0-+1",
            "0-1-2",
            "bytes 0-1/2",
        ] {
            assert_eq!(ChunkRange::parse(invalid), None, "{invalid}");
        }
    }
}
