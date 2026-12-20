//! Requests are matched here rather than with a router crate. A `<name>` may
//! contain `/` and words such as `blobs` or `manifests` ("Pulling
//! manifests"), so a path has to be read from its end. Routers such as
//! axum's, matchit, allow a catch-all parameter only at the end of a route.

use super::Error;
use crate::reference::{Digest, Name, Reference, Tag, UploadId};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Route {
    Base,
    Blob { name: Name, digest: Digest },
    Uploads { name: Name },
    Upload { name: Name, id: UploadId },
    Manifest { name: Name, reference: Reference },
    Tags { name: Name },
    Referrers { name: Name, digest: Digest },
}

impl Route {
    /// `None` for a path outside the API.
    pub fn parse(path: &str) -> Result<Option<Self>, Error> {
        let Some(rest) = path.strip_prefix("/v2/") else {
            return Ok(None);
        };
        if rest.is_empty() {
            return Ok(Some(Self::Base));
        }
        if let Some(name) = rest.strip_suffix("/blobs/uploads/") {
            return Ok(Some(Self::Uploads {
                name: parse_name(name)?,
            }));
        }
        let Some((rest, last)) = rest.rsplit_once('/') else {
            return Ok(None);
        };
        let Some((name, kind)) = rest.rsplit_once('/') else {
            return Ok(None);
        };
        let route = match (kind, last) {
            ("blobs", digest) => Self::Blob {
                name: parse_name(name)?,
                digest: parse_digest(digest)?,
            },
            ("uploads", id) => {
                let Some(name) = name.strip_suffix("/blobs") else {
                    return Ok(None);
                };
                Self::Upload {
                    name: parse_name(name)?,
                    id: parse_upload_id(id)?,
                }
            }
            ("manifests", reference) => Self::Manifest {
                name: parse_name(name)?,
                reference: parse_reference(reference)?,
            },
            ("tags", "list") => Self::Tags {
                name: parse_name(name)?,
            },
            ("referrers", digest) => Self::Referrers {
                name: parse_name(name)?,
                digest: parse_digest(digest)?,
            },
            _ => return Ok(None),
        };
        Ok(Some(route))
    }
}

fn parse_name(text: &str) -> Result<Name, Error> {
    Name::parse(text).ok_or(Error::NameInvalid)
}

fn parse_digest(text: &str) -> Result<Digest, Error> {
    Digest::parse(text).ok_or(Error::DigestInvalid)
}

fn parse_upload_id(text: &str) -> Result<UploadId, Error> {
    UploadId::parse(text).ok_or(Error::UploadUnknown)
}

/// A digest contains `:`, which a tag cannot.
fn parse_reference(text: &str) -> Result<Reference, Error> {
    if text.contains(':') {
        parse_digest(text).map(Reference::Digest)
    } else {
        Tag::parse(text)
            .map(Reference::Tag)
            .ok_or(Error::TagInvalid)
    }
}
