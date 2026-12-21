use std::time::Duration;

use hyper::body::Body as _;
use hyper::header::{CONTENT_RANGE, HeaderMap, HeaderValue, LOCATION, RANGE};
use hyper::{Request, Response, StatusCode};

use super::blobs::DOCKER_CONTENT_DIGEST;
use super::range::position;
use super::{
    Api, Body, Error, RequestBody, empty, header_value, internal, next_data, push_error, query,
};
use crate::reference::{Digest, Name, UploadId};
use crate::storage::{BlobWriter, Chunk};

/// "Pushing a blob monolithically", "Pushing a blob in chunks" and
/// "Mounting a blob from another repository". With `mount`, the request is a
/// mount, and neither a `digest` nor the body is used. Without either, it
/// starts a session. Below the reserve, a mount is refused too: it writes a
/// row, and one that fails starts a session.
pub async fn start(
    api: &Api,
    name: &Name,
    request: Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    api.store.check_reserve().await.map_err(push_error)?;
    let query = request.uri().query();
    if let Some(digest) = query::get(query, "mount") {
        return mount(api, name, &digest, query::get(query, "from").as_deref()).await;
    }
    let Some(digest) = query::get(query, "digest") else {
        return start_session(api, name).await;
    };
    let digest = Digest::parse(&digest).ok_or(Error::DigestInvalid)?;
    let writer = api.store.upload(name, &digest).await.map_err(push_error)?;
    push(writer, request.into_body(), api.body_timeout).await?;
    created(name, &digest)
}

/// A blob that cannot be mounted gets a session and 202, as "Mounting a blob
/// from another repository" recommends. That answer suits a `digest` sent
/// along too: "Pushing a blob monolithically" lets a registry answer a single
/// POST with a session.
///
/// The spec lets a registry look for the blob in any repository when `from`
/// is missing. Kuramoci does not: once there is authentication, that would
/// give a client blobs of repositories it may not read.
async fn mount(
    api: &Api,
    name: &Name,
    digest: &str,
    from: Option<&str>,
) -> Result<Response<Body>, Error> {
    let digest = Digest::parse(digest).ok_or(Error::DigestInvalid)?;
    let from = from
        .map(|from| Name::parse(from).ok_or(Error::NameInvalid))
        .transpose()?;
    if let Some(from) = from
        && api
            .store
            .mount_blob(name, &digest, &from)
            .await
            .map_err(internal)?
    {
        return created(name, &digest);
    }
    start_session(api, name).await
}

/// "POST then PUT", and what a mount that fails answers.
async fn start_session(api: &Api, name: &Name) -> Result<Response<Body>, Error> {
    let id = api.store.start_upload(name).await.map_err(internal)?;
    let mut response = empty(StatusCode::ACCEPTED);
    response
        .headers_mut()
        .insert(LOCATION, session_location(name, &id)?);
    Ok(response)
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
    request: Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    api.store.check_reserve().await.map_err(push_error)?;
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
    request: Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    api.store.check_reserve().await.map_err(push_error)?;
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
    mut body: RequestBody,
    timeout: Duration,
) -> Result<u64, Error> {
    let received: Result<(), Error> = async {
        while let Some(data) = next_data(&mut body, timeout, Error::UploadInvalid).await? {
            chunk.write(data).await.map_err(push_error)?;
        }
        Ok(())
    }
    .await;
    let offset = chunk.commit().await.map_err(push_error);
    received?;
    offset
}

async fn push(mut writer: BlobWriter, body: RequestBody, timeout: Duration) -> Result<(), Error> {
    if let Err(err) = receive(&mut writer, body, timeout).await {
        writer.abandon().await;
        return Err(err);
    }
    writer.publish().await.map_err(push_error)
}

async fn receive(
    writer: &mut BlobWriter,
    mut body: RequestBody,
    timeout: Duration,
) -> Result<(), Error> {
    while let Some(data) = next_data(&mut body, timeout, Error::UploadInvalid).await? {
        writer.write(data).await.map_err(push_error)?;
    }
    Ok(())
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
fn range_and_body(
    request: Request<RequestBody>,
) -> Result<(Option<ChunkRange>, RequestBody), Error> {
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
