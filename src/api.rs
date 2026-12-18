//! The HTTP API of the OCI Distribution Specification v1.1.1, section "API".
//!
//! Requests are matched here rather than with a router crate. A `<name>` may
//! contain `/` and words such as `blobs` or `manifests` ("Pulling
//! manifests"), so a path has to be read from its end. Routers such as
//! axum's, matchit, allow a catch-all parameter only at the end of a route.

use http_body_util::Full;
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};

/// Answers one request. Every failure is a response with an error status.
pub fn handle(request: &Request<Incoming>) -> Response<Full<Bytes>> {
    route(request.method(), request.uri().path())
}

/// Answers a request by its method and path.
fn route(method: &Method, path: &str) -> Response<Full<Bytes>> {
    match (method, path) {
        // end-1, "Determining Support". HEAD as GET, RFC 9110, section 9.3.2.
        (&Method::GET | &Method::HEAD, "/v2/") => empty(StatusCode::OK),
        _ => empty(StatusCode::NOT_FOUND),
    }
}

/// A response with `status` and an empty body.
fn empty(status: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::new()));
    *response.status_mut() = status;
    response
}
