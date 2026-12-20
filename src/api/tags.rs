#![expect(
    clippy::unused_async,
    reason = "not implemented yet, answers NAME_UNKNOWN"
)]

use hyper::body::Incoming;
use hyper::{Request, Response};

use super::{Body, Error};
use crate::reference::Name;

/// "Listing Tags".
pub async fn list(_name: &Name, _request: &Request<Incoming>) -> Result<Response<Body>, Error> {
    Err(Error::NameUnknown)
}
