#![expect(
    clippy::unused_async,
    reason = "not implemented yet, answers NAME_UNKNOWN"
)]

use std::time::Duration;

use http_body_util::BodyExt;
use hyper::body::Incoming;
use hyper::header::LOCATION;
use hyper::{Request, Response, StatusCode};

use super::blobs::DOCKER_CONTENT_DIGEST;
use super::{Api, Body, Error, empty, header_value, internal, query};
use crate::reference::{Digest, Name, UploadId};
use crate::storage::{BlobWriter, PushError};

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
        let location = format!("/v2/{name}/blobs/uploads/{id}");
        response
            .headers_mut()
            .insert(LOCATION, header_value(location)?);
        return Ok(response);
    };
    let digest = Digest::parse(&digest).ok_or(Error::DigestInvalid)?;
    let writer = api.store.upload(name, &digest).await.map_err(push_error)?;
    push(writer, request.into_body(), api.body_timeout).await?;
    created(name, &digest)
}

/// "Pushing a blob in chunks".
pub async fn status(_name: &Name, _id: &UploadId) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}

/// "Pushing a blob in chunks".
pub async fn append(
    _name: &Name,
    _id: &UploadId,
    _request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}

/// "Pushing a blob monolithically" and "Pushing a blob in chunks".
pub async fn finish(
    api: &Api,
    name: &Name,
    id: &UploadId,
    request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let digest = query::get(request.uri().query(), "digest")
        .and_then(|digest| Digest::parse(&digest))
        .ok_or(Error::DigestInvalid)?;
    let writer = api
        .store
        .resume_upload(name, id, &digest)
        .await
        .map_err(push_error)?;
    push(writer, request.into_body(), api.body_timeout).await?;
    created(name, &digest)
}

async fn push(mut writer: BlobWriter, body: Incoming, timeout: Duration) -> Result<(), Error> {
    if let Err(err) = receive(&mut writer, body, timeout).await {
        writer.abandon().await;
        return Err(err);
    }
    writer.publish().await.map_err(push_error)
}

/// hyper's header timeout ends once the headers are in, so a body that stops
/// arriving needs a timeout of its own.
async fn receive(
    writer: &mut BlobWriter,
    mut body: Incoming,
    timeout: Duration,
) -> Result<(), Error> {
    loop {
        let frame = tokio::time::timeout(timeout, body.frame())
            .await
            .map_err(|_| Error::RequestTimeout)?;
        match frame {
            None => return Ok(()),
            Some(Err(_)) => return Err(Error::UploadInvalid),
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    writer.write(data).await.map_err(internal)?;
                }
            }
        }
    }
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
        PushError::DigestMismatch => Error::DigestMismatch,
        PushError::Storage(err) => internal(err),
    }
}
