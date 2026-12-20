#![expect(
    clippy::unused_async,
    reason = "not implemented yet, answers NAME_UNKNOWN"
)]

use hyper::body::Incoming;
use hyper::{Request, Response};

use super::{Body, Error};
use crate::reference::{Name, Reference};

/// "Pulling manifests" and "Checking if content exists in the registry".
pub async fn get(
    _name: &Name,
    _reference: &Reference,
    _request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}

/// "Pushing Manifests".
pub async fn put(
    _name: &Name,
    _reference: &Reference,
    _request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}

/// "Deleting tags" and "Deleting Manifests".
pub async fn delete(_name: &Name, _reference: &Reference) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}
