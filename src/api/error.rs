use hyper::header::{ALLOW, CONTENT_TYPE, HeaderValue};
use hyper::{Response, StatusCode};

use super::{Body, full};

/// Answered with the JSON body of "Error Codes".
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    NameInvalid,
    TagInvalid,
    DigestInvalid,
    NameUnknown,
    UploadUnknown,
    MethodNotAllowed(&'static str),
}

impl Error {
    fn parts(self) -> (StatusCode, &'static str, &'static str) {
        match self {
            Self::NameInvalid => (
                StatusCode::BAD_REQUEST,
                "NAME_INVALID",
                "invalid repository name",
            ),
            // The spec has no code for an invalid tag. This is the closest.
            Self::TagInvalid => (StatusCode::BAD_REQUEST, "MANIFEST_INVALID", "invalid tag"),
            // "Listing Referrers" asks for 400 for a digest with an invalid syntax.
            Self::DigestInvalid => (StatusCode::BAD_REQUEST, "DIGEST_INVALID", "invalid digest"),
            Self::NameUnknown => (
                StatusCode::NOT_FOUND,
                "NAME_UNKNOWN",
                "repository name not known to registry",
            ),
            // No upload can have an id that is not valid.
            Self::UploadUnknown => (
                StatusCode::NOT_FOUND,
                "BLOB_UPLOAD_UNKNOWN",
                "blob upload unknown to registry",
            ),
            Self::MethodNotAllowed(_) => (
                StatusCode::METHOD_NOT_ALLOWED,
                "UNSUPPORTED",
                "the operation is unsupported",
            ),
        }
    }

    pub fn into_response(self) -> Response<Body> {
        let (status, code, message) = self.parts();
        // Neither the code nor the message needs escaping.
        let body = format!(r#"{{"errors":[{{"code":"{code}","message":"{message}"}}]}}"#);
        let mut response = Response::new(full(body));
        *response.status_mut() = status;
        let headers = response.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if let Self::MethodNotAllowed(allow) = self {
            headers.insert(ALLOW, HeaderValue::from_static(allow));
        }
        response
    }
}
