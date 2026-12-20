use std::io;
use std::time::Duration;

use hyper::body::{Body as _, Bytes, Incoming};
use hyper::header::{CONTENT_LENGTH, CONTENT_TYPE, HeaderMap, HeaderValue, LOCATION};
use hyper::{Method, Request, Response, StatusCode};

use super::blobs::DOCKER_CONTENT_DIGEST;
use super::body::SizedBody;
use super::{Api, Body, Error, empty, full, header_value, internal, next_data, push_error};
use crate::manifest::MediaType;
use crate::reference::{Name, Reference};
use crate::storage::{ManifestWriter, StoredManifest};

/// "Pulling manifests" and "Checking if content exists in the registry".
/// Kuramoci serves a manifest as it was pushed, whatever the `Accept` header
/// asks for: the spec's "Content Negotiation" is still a TODO.
pub async fn get(
    api: &Api,
    name: &Name,
    reference: &Reference,
    request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let manifest = api
        .store
        .find_manifest(name, reference)
        .await
        .map_err(internal)?
        .ok_or(Error::ManifestUnknown)?;
    let mut response = if request.method() == Method::HEAD {
        let mut response = Response::new(full(Bytes::new()));
        // hyper keeps it on a response to HEAD, whose body is empty.
        response
            .headers_mut()
            .insert(CONTENT_LENGTH, HeaderValue::from(manifest.size));
        response
    } else {
        Response::new(content_body(api, name, &manifest).into())
    };
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, header_value(&manifest.media_type)?);
    headers.insert(DOCKER_CONTENT_DIGEST, header_value(&manifest.digest)?);
    Ok(response)
}

/// "Pushing Manifests". A push by tag also moves the tag. A body larger than
/// the limit is refused with 413, before it is read if its `Content-Length`
/// says so.
pub async fn put(
    api: &Api,
    name: &Name,
    reference: &Reference,
    request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    let content_type = content_type(request.headers())?;
    let body = request.into_body();
    let mut writer = api
        .store
        .start_manifest_push(reference, body.size_hint().lower())
        .await
        .map_err(push_error)?;
    if let Err(err) = receive(&mut writer, body, api.body_timeout).await {
        writer.abandon().await;
        return Err(err);
    }
    let digest = writer
        .publish(name, reference, content_type)
        .await
        .map_err(push_error)?;
    let mut response = empty(StatusCode::CREATED);
    let headers = response.headers_mut();
    let location = format!("/v2/{name}/manifests/{digest}");
    headers.insert(LOCATION, header_value(location)?);
    headers.insert(DOCKER_CONTENT_DIGEST, header_value(&digest)?);
    Ok(response)
}

/// Reads the content a chunk at a time while the response is sent.
fn content_body(api: &Api, name: &Name, manifest: &StoredManifest) -> SizedBody {
    let (store, name, digest) = (api.store.clone(), name.clone(), manifest.digest.clone());
    SizedBody::new(0, manifest.size, move |offset, len| {
        let (store, name, digest) = (store.clone(), name.clone(), digest.clone());
        async move {
            store
                .read_manifest(&name, &digest, offset, len)
                .await
                .map_err(io::Error::other)?
                .ok_or_else(|| io::ErrorKind::NotFound.into())
        }
    })
}

/// A `Content-Type` that names no type Kuramoci accepts is refused before the
/// body is read.
fn content_type(headers: &HeaderMap) -> Result<Option<MediaType>, Error> {
    headers
        .get(CONTENT_TYPE)
        .map(|value| {
            let value = value.to_str().map_err(|_| Error::ManifestInvalid)?;
            MediaType::from_content_type(value).ok_or(Error::ManifestInvalid)
        })
        .transpose()
}

async fn receive(
    writer: &mut ManifestWriter,
    mut body: Incoming,
    timeout: Duration,
) -> Result<(), Error> {
    while let Some(data) = next_data(&mut body, timeout, Error::ManifestInvalid).await? {
        writer.write(data).await.map_err(push_error)?;
    }
    Ok(())
}
