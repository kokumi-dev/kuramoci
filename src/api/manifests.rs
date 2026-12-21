use std::io;
use std::time::Duration;

use hyper::body::Body as _;
use hyper::header::{CONTENT_TYPE, HeaderMap, HeaderName, LOCATION};
use hyper::{Method, Request, Response, StatusCode};

use super::blobs::DOCKER_CONTENT_DIGEST;
use super::body::SizedBody;
use super::{Api, Body, Error, RequestBody, empty, header_value, internal, next_data, push_error};
use crate::manifest::MediaType;
use crate::reference::{Name, Reference};
use crate::storage::{ManifestWriter, StoredManifest};

/// "Pulling manifests" and "Checking if content exists in the registry".
/// Kuramoci serves a manifest as it was pushed, whatever the `Accept` header
/// asks for: the spec's "Content Negotiation" is still a TODO. A `HEAD` that
/// finds the manifest confirms it, so that garbage collection keeps it for a
/// grace period (ADR 2, point 1).
pub async fn get(
    api: &Api,
    name: &Name,
    reference: &Reference,
    request: &Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    let manifest = api
        .store
        .find_manifest(name, reference)
        .await
        .map_err(internal)?
        .ok_or(Error::ManifestUnknown)?;
    if request.method() == Method::HEAD {
        api.store.confirm_manifest(name, &manifest.digest);
    }
    let mut response = content_body(api, name, &manifest).into_response(request.method());
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, header_value(&manifest.media_type)?);
    headers.insert(DOCKER_CONTENT_DIGEST, header_value(&manifest.digest)?);
    Ok(response)
}

const OCI_SUBJECT: HeaderName = HeaderName::from_static("oci-subject");

/// "Pushing Manifests". A push by tag also moves the tag. A body larger than
/// the limit is refused with 413, before it is read if its `Content-Length`
/// says so. "Pushing Manifests with Subject": a registry that supports the
/// referrers API "MUST respond with the response header `OCI-Subject: <subject
/// digest>`". Kuramoci sends it also for a manifest that it holds already,
/// whose subject it recorded at the first push.
pub async fn put(
    api: &Api,
    name: &Name,
    reference: &Reference,
    request: Request<RequestBody>,
) -> Result<Response<Body>, Error> {
    api.store.check_reserve().await.map_err(push_error)?;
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
    let (digest, subject) = writer
        .publish(name, reference, content_type)
        .await
        .map_err(push_error)?;
    let mut response = empty(StatusCode::CREATED);
    let headers = response.headers_mut();
    let location = format!("/v2/{name}/manifests/{digest}");
    headers.insert(LOCATION, header_value(location)?);
    headers.insert(DOCKER_CONTENT_DIGEST, header_value(&digest)?);
    if let Some(subject) = subject {
        headers.insert(OCI_SUBJECT, header_value(subject)?);
    }
    Ok(response)
}

/// "Deleting tags" and "Deleting Manifests", as ADR 4, points 2, 3 and 5,
/// decide: 202 once the removal is committed, and 404 with the code of a `GET`
/// where a `GET` answers 404, also for a repository that does not exist.
pub async fn delete(
    api: &Api,
    name: &Name,
    reference: &Reference,
) -> Result<Response<Body>, Error> {
    let deleted = match reference {
        Reference::Tag(tag) => api.store.delete_tag(name, tag).await,
        Reference::Digest(digest) => api.store.delete_manifest(name, digest).await,
    };
    if deleted.map_err(internal)? {
        Ok(empty(StatusCode::ACCEPTED))
    } else {
        Err(Error::ManifestUnknown)
    }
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
    mut body: RequestBody,
    timeout: Duration,
) -> Result<(), Error> {
    while let Some(data) = next_data(&mut body, timeout, Error::ManifestInvalid).await? {
        writer.write(data).await.map_err(push_error)?;
    }
    Ok(())
}
