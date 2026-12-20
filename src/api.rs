//! The HTTP API of the OCI Distribution Specification v1.1.1, section "API".

mod blobs;
mod error;
mod manifests;
mod query;
mod range;
mod referrers;
mod route;
mod tags;
mod uploads;

use std::fmt;
use std::io;
use std::time::Duration;

use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::header::HeaderValue;
use hyper::{Method, Request, Response, StatusCode};

use crate::storage::Store;
use error::Error;
use route::Route;

/// Boxed, so that a handler can stream a blob from its file.
pub type Body = UnsyncBoxBody<Bytes, io::Error>;

#[derive(Debug, Clone)]
pub struct Api {
    store: Store,
    body_timeout: Duration,
}

impl Api {
    pub fn new(store: Store, body_timeout: Duration) -> Self {
        Self {
            store,
            body_timeout,
        }
    }

    /// Answers one request. Every failure is a response with an error status.
    ///
    /// hyper drops the future of a request whose client disconnects, so the
    /// request is answered on a task of its own: a push must not stop
    /// between two of its steps (ADR 1, point 3).
    pub async fn handle(self, request: Request<Incoming>) -> Response<Body> {
        tokio::spawn(async move { self.answer(request).await })
            .await
            // The panic hook has reported the panic.
            .unwrap_or_else(|_| Error::Internal.into_response())
    }

    async fn answer(&self, request: Request<Incoming>) -> Response<Body> {
        match Route::parse(request.uri().path()) {
            Ok(Some(route)) => self
                .dispatch(route, request)
                .await
                .unwrap_or_else(Error::into_response),
            Ok(None) => empty(StatusCode::NOT_FOUND),
            Err(err) => err.into_response(),
        }
    }

    /// HEAD is answered as GET, RFC 9110, section 9.3.2. hyper leaves out the
    /// body.
    async fn dispatch(
        &self,
        route: Route,
        request: Request<Incoming>,
    ) -> Result<Response<Body>, Error> {
        match route {
            Route::Base => match *request.method() {
                Method::GET | Method::HEAD => Ok(empty(StatusCode::OK)),
                _ => Err(Error::MethodNotAllowed("GET, HEAD")),
            },
            Route::Blob { name, digest } => match *request.method() {
                Method::GET | Method::HEAD => blobs::get(self, &name, &digest, &request).await,
                // Which deletes Kuramoci supports is not decided yet (ADR 2),
                // and "Deleting Blobs" allows 405 for disabled deletes.
                _ => Err(Error::MethodNotAllowed("GET, HEAD")),
            },
            Route::Uploads { name } => match *request.method() {
                Method::POST => uploads::start(self, &name, request).await,
                _ => Err(Error::MethodNotAllowed("POST")),
            },
            Route::Upload { name, id } => match *request.method() {
                Method::GET | Method::HEAD => uploads::status(self, &name, &id).await,
                Method::PATCH => uploads::append(self, &name, &id, request).await,
                Method::PUT => uploads::finish(self, &name, &id, request).await,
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
}

/// Reports `err`, which the client cannot act on.
fn internal(err: impl fmt::Display) -> Error {
    crate::report(&err.to_string());
    Error::Internal
}

/// Names, digests and upload ids are visible ASCII, so only a bug fails here.
fn header_value(value: impl fmt::Display) -> Result<HeaderValue, Error> {
    HeaderValue::try_from(value.to_string()).map_err(internal)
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
