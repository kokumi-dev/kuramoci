//! The `Range` header of a GET, RFC 9110, section 14, and the `If-Range`
//! header that conditions it, section 13.1.5.

use hyper::HeaderMap;
use hyper::header::{IF_RANGE, RANGE};

/// The part of a blob of `size` bytes to send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Range {
    /// RFC 9110 allows a server to ignore the header, which Kuramoci does
    /// when it is not a single byte range, or asks for the end of an empty
    /// blob.
    Full,
    Part {
        first: u64,
        last: u64,
    },
    /// Also for a range whose last position is before its first. RFC 9110,
    /// section 14.2, allows rejecting it, and the conformance suite expects
    /// 416.
    Unsatisfiable,
}

impl Range {
    pub fn requested(headers: &HeaderMap, size: u64) -> Self {
        // Kuramoci sends no validator, so an `If-Range` condition is false,
        // and section 13.1.5 asks to ignore `Range` then.
        if headers.contains_key(IF_RANGE) {
            return Self::Full;
        }
        headers
            .get(RANGE)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| single(header, size))
            .unwrap_or(Self::Full)
    }
}

/// `None` for a header to ignore.
fn single(header: &str, size: u64) -> Option<Range> {
    let (unit, set) = header.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    // A list may contain empty elements, RFC 9110, section 5.6.1.
    let mut specs = set
        .split(',')
        .map(|spec| spec.trim_matches([' ', '\t']))
        .filter(|spec| !spec.is_empty());
    let (Some(spec), None) = (specs.next(), specs.next()) else {
        return None;
    };
    let range = match spec.split_once('-')? {
        ("", suffix) => match position(suffix)? {
            0 => Range::Unsatisfiable,
            // A 206 cannot describe a part of nothing.
            _ if size == 0 => Range::Full,
            length => Range::Part {
                first: size.saturating_sub(length),
                last: size - 1,
            },
        },
        (first, last) => {
            let first = position(first)?;
            let last = if last.is_empty() {
                u64::MAX
            } else {
                position(last)?
            };
            if last < first || first >= size {
                Range::Unsatisfiable
            } else {
                Range::Part {
                    first,
                    last: last.min(size - 1),
                }
            }
        }
    };
    Some(range)
}

/// Saturates, since a position past the end means the end, and a first
/// position past the end is unsatisfiable either way.
pub fn position(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(digits.bytes().fold(0, |position: u64, digit| {
        position
            .saturating_mul(10)
            .saturating_add(u64::from(digit - b'0'))
    }))
}

#[cfg(test)]
mod tests {
    use hyper::header::HeaderValue;

    use super::*;

    fn requested(range: &[u8], size: u64) -> Range {
        let mut headers = HeaderMap::new();
        let range = HeaderValue::from_bytes(range).expect("a header value");
        headers.insert(RANGE, range);
        Range::requested(&headers, size)
    }

    #[test]
    fn single_byte_ranges() {
        let part = |first, last| Range::Part { first, last };
        for (header, expected) in [
            ("bytes=500-1499", part(500, 1499)),
            ("bytes=500-", part(500, 2047)),
            ("bytes=-500", part(1548, 2047)),
            ("bytes=-5000", part(0, 2047)),
            ("bytes=2000-5000", part(2000, 2047)),
            ("bytes=0-99999999999999999999999", part(0, 2047)),
            ("Bytes=0-0, ", part(0, 0)),
            ("bytes=500-0", Range::Unsatisfiable),
            ("bytes=2048-", Range::Unsatisfiable),
            ("bytes=99999999999999999999999-", Range::Unsatisfiable),
            ("bytes=-0", Range::Unsatisfiable),
        ] {
            assert_eq!(requested(header.as_bytes(), 2048), expected, "{header}");
        }
    }

    #[test]
    fn ignores_other_headers() {
        for header in [
            "bytes=0-1,3-4",
            "bytes=",
            "bytes=a-b",
            "bytes=1",
            "bytes=+1-2",
            "bytes = 0-1",
            "items=0-1",
            "0-1",
        ] {
            assert_eq!(requested(header.as_bytes(), 2048), Range::Full, "{header}");
        }
        assert_eq!(requested(b"bytes=\xff", 2048), Range::Full);
        assert_eq!(Range::requested(&HeaderMap::new(), 2048), Range::Full);
    }

    #[test]
    fn if_range_is_never_met() {
        let mut headers = HeaderMap::new();
        headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));
        headers.insert(IF_RANGE, HeaderValue::from_static("\"etag\""));
        assert_eq!(Range::requested(&headers, 2048), Range::Full);
    }

    #[test]
    fn an_empty_blob_has_no_part() {
        assert_eq!(requested(b"bytes=0-", 0), Range::Unsatisfiable);
        assert_eq!(requested(b"bytes=-1", 0), Range::Full);
    }
}
