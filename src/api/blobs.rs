#![expect(
    clippy::unused_async,
    reason = "not implemented yet, answers NAME_UNKNOWN"
)]

use hyper::body::Incoming;
use hyper::{Request, Response};

use super::{Body, Error};
use crate::reference::{Digest, Name};

/// "Pulling blobs" and "Checking if content exists in the registry".
pub async fn get(
    _name: &Name,
    _digest: &Digest,
    _request: &Request<Incoming>,
) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}

/// "Deleting Blobs".
pub async fn delete(_name: &Name, _digest: &Digest) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}
