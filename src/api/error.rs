use hyper::header::{ALLOW, CONNECTION, CONTENT_TYPE, HeaderValue};
use hyper::{Response, StatusCode};

use super::{Body, empty, full};

/// Answered with the JSON body of "Error Codes", or without a body where no
/// code fits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    NameInvalid,
    TagInvalid,
    DigestInvalid,
    DigestMismatch,
    DigestUnsupported,
    NameUnknown,
    BlobUnknown,
    ManifestUnknown,
    ManifestInvalid,
    ManifestBlobUnknown,
    ManifestTooLarge,
    UploadUnknown,
    UploadInvalid,
    SizeInvalid,
    OutOfOrder,
    /// An `n` of "Listing Tags" that is not a non-negative integer.
    PageSizeInvalid,
    MethodNotAllowed(&'static str),
    /// A blob delete refused because a manifest of the repository references
    /// the blob (ADR 4, point 4).
    BlobReferenced,
    /// A push refused because free disk space is below the reserve (ADR 2,
    /// point 6).
    BelowReserve,
    RequestTimeout,
    Internal,
}

impl Error {
    fn parts(self) -> (StatusCode, Option<(&'static str, &'static str)>) {
        let (status, code, message) = match self {
            Self::NameInvalid => (
                StatusCode::BAD_REQUEST,
                "NAME_INVALID",
                "invalid repository name",
            ),
            // The spec has no code for an invalid tag. This is the closest.
            Self::TagInvalid => (StatusCode::BAD_REQUEST, "MANIFEST_INVALID", "invalid tag"),
            // "Listing Referrers" asks for 400 for a digest with an invalid syntax.
            Self::DigestInvalid => (StatusCode::BAD_REQUEST, "DIGEST_INVALID", "invalid digest"),
            Self::DigestMismatch => (
                StatusCode::BAD_REQUEST,
                "DIGEST_INVALID",
                "provided digest did not match uploaded content",
            ),
            Self::DigestUnsupported => (
                StatusCode::BAD_REQUEST,
                "UNSUPPORTED",
                "unsupported digest algorithm",
            ),
            Self::NameUnknown => (
                StatusCode::NOT_FOUND,
                "NAME_UNKNOWN",
                "repository name not known to registry",
            ),
            Self::BlobUnknown => (
                StatusCode::NOT_FOUND,
                "BLOB_UNKNOWN",
                "blob unknown to registry",
            ),
            Self::ManifestUnknown => (
                StatusCode::NOT_FOUND,
                "MANIFEST_UNKNOWN",
                "manifest unknown to registry",
            ),
            // The spec names no status for these two. The Docker Registry
            // HTTP API V2, which it was based on, answers 400.
            Self::ManifestInvalid => (
                StatusCode::BAD_REQUEST,
                "MANIFEST_INVALID",
                "manifest invalid",
            ),
            Self::ManifestBlobUnknown => (
                StatusCode::BAD_REQUEST,
                "MANIFEST_BLOB_UNKNOWN",
                "manifest references a manifest or blob unknown to registry",
            ),
            // "Pushing Manifests" asks for 413 but names no code.
            Self::ManifestTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "MANIFEST_INVALID",
                "manifest too large",
            ),
            // No upload can have an id that is not valid.
            Self::UploadUnknown => (
                StatusCode::NOT_FOUND,
                "BLOB_UPLOAD_UNKNOWN",
                "blob upload unknown to registry",
            ),
            Self::UploadInvalid => (
                StatusCode::BAD_REQUEST,
                "BLOB_UPLOAD_INVALID",
                "blob upload invalid",
            ),
            Self::SizeInvalid => (
                StatusCode::BAD_REQUEST,
                "SIZE_INVALID",
                "provided length did not match content length",
            ),
            // "Pushing a blob in chunks" asks for 416.
            Self::OutOfOrder => (
                StatusCode::RANGE_NOT_SATISFIABLE,
                "BLOB_UPLOAD_INVALID",
                "chunk out of order",
            ),
            Self::MethodNotAllowed(_) => (
                StatusCode::METHOD_NOT_ALLOWED,
                "UNSUPPORTED",
                "the operation is unsupported",
            ),
            // ADR 4, point 4. "Deleting Blobs" allows 405 where deletion is
            // disabled.
            Self::BlobReferenced => (
                StatusCode::METHOD_NOT_ALLOWED,
                "DENIED",
                "blob referenced by a manifest of the repository",
            ),
            Self::BelowReserve => (
                StatusCode::FORBIDDEN,
                "DENIED",
                "pushes are refused while free disk space is below the reserve",
            ),
            // No code fits.
            Self::PageSizeInvalid => return (StatusCode::BAD_REQUEST, None),
            Self::RequestTimeout => return (StatusCode::REQUEST_TIMEOUT, None),
            Self::Internal => return (StatusCode::INTERNAL_SERVER_ERROR, None),
        };
        (status, Some((code, message)))
    }

    pub fn into_response(self) -> Response<Body> {
        let (status, code_and_message) = self.parts();
        let Some((code, message)) = code_and_message else {
            let mut response = empty(status);
            // The client stopped sending its request, so the connection cannot
            // carry another one (RFC 9110, section 15.5.9).
            if self == Self::RequestTimeout {
                response
                    .headers_mut()
                    .insert(CONNECTION, HeaderValue::from_static("close"));
            }
            return response;
        };
        // Neither the code nor the message needs escaping.
        let body = format!(r#"{{"errors":[{{"code":"{code}","message":"{message}"}}]}}"#);
        let mut response = Response::new(full(body));
        *response.status_mut() = status;
        let headers = response.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        let allow = match self {
            Self::MethodNotAllowed(allow) => Some(allow),
            // The blob can be pulled, but not deleted while it is referenced.
            Self::BlobReferenced => Some("GET, HEAD"),
            _ => None,
        };
        if let Some(allow) = allow {
            headers.insert(ALLOW, HeaderValue::from_static(allow));
        }
        response
    }
}
