#![expect(
    clippy::unused_async,
    reason = "not implemented yet, answers NAME_UNKNOWN"
)]

use hyper::body::Incoming;
use hyper::{Request, Response};

use super::{Body, Error};
use crate::reference::{Name, UploadId};

/// "Pushing a blob monolithically", "Pushing a blob in chunks" and
/// "Mounting a blob from another repository".
pub async fn start(_name: &Name, _request: Request<Incoming>) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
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
    _name: &Name,
    _id: &UploadId,
    _request: Request<Incoming>,
) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}
