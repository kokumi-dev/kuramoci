//! The query of a request URI. Some clients percent-encode the `:` of a
//! digest, the conformance suite as `%3A`. A `+` stays a `+`, not a space as
//! in HTML forms: digests and media types contain `+`, and no value contains a
//! space.

use std::fmt::Write;

/// The first value of `key`. Escapes that are not valid stay as they are, and
/// bytes that are not UTF-8 after decoding become U+FFFD, so that a value
/// that should have a grammar fails it.
pub fn get(query: Option<&str>, key: &str) -> Option<String> {
    query?.split('&').find_map(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        (decode(name) == key).then(|| decode(value))
    })
}

/// Percent-encodes every byte but the unreserved characters of RFC 3986,
/// section 2.3, so that `get` reads `text` back, whichever client follows a
/// URI that holds it.
pub fn encode(text: &str) -> String {
    text.bytes().fold(String::new(), |mut encoded, byte| {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(char::from(byte));
        } else {
            // Writing to a `String` cannot fail.
            let _ = write!(encoded, "%{byte:02X}");
        }
        encoded
    })
}

fn decode(text: &str) -> String {
    let mut decoded = Vec::with_capacity(text.len());
    let mut bytes = text.as_bytes().iter();
    while let Some(&byte) = bytes.next() {
        decoded.push(match byte {
            b'%' => match hex_pair(bytes.as_slice()) {
                Some(escaped) => {
                    bytes.nth(1);
                    escaped
                }
                None => b'%',
            },
            _ => byte,
        });
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn hex_pair(bytes: &[u8]) -> Option<u8> {
    let [high, low, ..] = *bytes else {
        return None;
    };
    Some(hex_digit(high)? << 4 | hex_digit(low)?)
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_the_first_value_of_a_key() {
        let query = Some("mount=a&digest=sha256%3Aab&digest=other&from=b%2Fc+d%2B");
        assert_eq!(get(query, "digest").as_deref(), Some("sha256:ab"));
        assert_eq!(get(query, "from").as_deref(), Some("b/c+d+"));
        assert_eq!(get(query, "missing"), None);
        assert_eq!(get(None, "digest"), None);
        assert_eq!(get(Some("digest"), "digest").as_deref(), Some(""));
        assert_eq!(get(Some("dig%65st=a"), "digest").as_deref(), Some("a"));
    }

    #[test]
    fn encodes_what_it_decodes() {
        let text = "application/vnd.a+json; b=c&d~é%";
        let encoded = encode(text);
        assert_eq!(
            encoded,
            "application%2Fvnd.a%2Bjson%3B%20b%3Dc%26d~%C3%A9%25"
        );
        let query = format!("a={encoded}");
        assert_eq!(get(Some(&query), "a").as_deref(), Some(text));
    }

    #[test]
    fn keeps_invalid_escapes() {
        for (value, decoded) in [
            ("%", "%"),
            ("%4", "%4"),
            ("%zz", "%zz"),
            ("%+f", "%+f"),
            ("%ff", "\u{fffd}"),
        ] {
            let query = format!("a={value}");
            assert_eq!(get(Some(&query), "a").as_deref(), Some(decoded), "{value}");
        }
    }
}
