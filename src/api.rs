//! The HTTP API of the OCI Distribution Specification v1.1.1, section "API".

mod blobs;
mod error;
mod manifests;
mod referrers;
mod route;
mod tags;
mod uploads;

use std::io;

use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::{Method, Request, Response, StatusCode};

use error::Error;
use route::Route;

/// Boxed, so that a handler can stream a blob from its file.
pub type Body = UnsyncBoxBody<Bytes, io::Error>;

/// Answers one request. Every failure is a response with an error status.
pub async fn handle(request: Request<Incoming>) -> Response<Body> {
    match Route::parse(request.uri().path()) {
        Ok(Some(route)) => dispatch(route, request)
            .await
            .unwrap_or_else(Error::into_response),
        Ok(None) => empty(StatusCode::NOT_FOUND),
        Err(err) => err.into_response(),
    }
}

/// HEAD is answered as GET, RFC 9110, section 9.3.2. hyper leaves out the body.
async fn dispatch(route: Route, request: Request<Incoming>) -> Result<Response<Body>, Error> {
    match route {
        Route::Base => match *request.method() {
            Method::GET | Method::HEAD => Ok(empty(StatusCode::OK)),
            _ => Err(Error::MethodNotAllowed("GET, HEAD")),
        },
        Route::Blob { name, digest } => match *request.method() {
            Method::GET | Method::HEAD => blobs::get(&name, &digest, &request).await,
            Method::DELETE => blobs::delete(&name, &digest).await,
            _ => Err(Error::MethodNotAllowed("GET, HEAD, DELETE")),
        },
        Route::Uploads { name } => match *request.method() {
            Method::POST => uploads::start(&name, request).await,
            _ => Err(Error::MethodNotAllowed("POST")),
        },
        Route::Upload { name, id } => match *request.method() {
            Method::GET | Method::HEAD => uploads::status(&name, &id).await,
            Method::PATCH => uploads::append(&name, &id, request).await,
            Method::PUT => uploads::finish(&name, &id, request).await,
            _ => Err(Error::MethodNotAllowed("GET, HEAD, PATCH, PUT")),
        },
        Route::Manifest { name, reference } => match *request.method() {
            Method::GET | Method::HEAD => manifests::get(&name, &reference, &request).await,
            Method::PUT => manifests::put(&name, &reference, request).await,
            Method::DELETE => manifests::delete(&name, &reference).await,
            _ => Err(Error::MethodNotAllowed("GET, HEAD, PUT, DELETE")),
        },
        Route::Tags { name } => match *request.method() {
            Method::GET | Method::HEAD => tags::list(&name, &request).await,
            _ => Err(Error::MethodNotAllowed("GET, HEAD")),
        },
        Route::Referrers { name, digest } => match *request.method() {
            Method::GET | Method::HEAD => referrers::list(&name, &digest, &request).await,
            _ => Err(Error::MethodNotAllowed("GET, HEAD")),
        },
    }
}

fn full(bytes: impl Into<Bytes>) -> Body {
    Full::new(bytes.into())
        .map_err(|never| match never {})
        .boxed_unsync()
}

fn empty(status: StatusCode) -> Response<Body> {
    let mut response = Response::new(full(Bytes::new()));
    *response.status_mut() = status;
    response
}
