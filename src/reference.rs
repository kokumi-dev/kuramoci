//! Names and tags from "Pulling manifests" of the Distribution Spec, digests
//! from "Digests" of the Image Spec. A value always matches its grammar.

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Name(String);

impl Name {
    /// Checks `text` against
    /// `[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*(\/[a-z0-9]+((\.|_|__|-+)[a-z0-9]+)*)*`.
    pub fn parse(text: &str) -> Option<Self> {
        let valid = text.split('/').all(|component| {
            is_joined(component, |separator| {
                matches!(separator, "." | "_" | "__") || separator.bytes().all(|b| b == b'-')
            })
        });
        valid.then(|| Self(text.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Tag(String);

impl Tag {
    /// Checks `text` against `[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}`.
    pub fn parse(text: &str) -> Option<Self> {
        let mut bytes = text.bytes();
        let valid = text.len() <= 128
            && bytes
                .next()
                .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        valid.then(|| Self(text.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Digest(String);

impl Digest {
    /// Checks `text` against the grammar of "Digests", and the encoded part
    /// of `sha256` and `sha512` digests against "Registered algorithms".
    pub fn parse(text: &str) -> Option<Self> {
        let (algorithm, encoded) = text.split_once(':')?;
        let valid = match algorithm {
            "sha256" => is_lower_hex(encoded, 64),
            "sha512" => is_lower_hex(encoded, 128),
            // "Digests" asks to accept other algorithms that match the grammar.
            _ => {
                is_joined(algorithm, |separator| {
                    matches!(separator, "+" | "." | "_" | "-")
                }) && !encoded.is_empty()
                    && encoded
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'=' | b'_' | b'-'))
            }
        };
        valid.then(|| Self(text.to_owned()))
    }
}

/// The id of an upload session. It comes from the client's URL and names a
/// file in `uploads/` (ADR 1), so it is limited to characters that cannot
/// change a path.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UploadId(String);

impl UploadId {
    /// Checks `text` against `[a-zA-Z0-9_-]{1,64}`.
    pub fn parse(text: &str) -> Option<Self> {
        let valid = (1..=64).contains(&text.len())
            && text
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        valid.then(|| Self(text.to_owned()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Reference {
    Tag(Tag),
    Digest(Digest),
}

fn is_joined(text: &str, is_separator: impl Fn(&str) -> bool) -> bool {
    let is_alphanumeric = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit();
    // Splitting at every alphanumeric leaves the separators, and empty
    // strings between adjacent alphanumerics.
    text.starts_with(is_alphanumeric)
        && text.ends_with(is_alphanumeric)
        && text
            .split(is_alphanumeric)
            .all(|separator| separator.is_empty() || is_separator(separator))
}

fn is_lower_hex(text: &str, len: usize) -> bool {
    text.len() == len && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        for valid in ["a", "library/ubuntu", "a0.b_c__d-e---f/g", "0/1/2"] {
            assert!(Name::parse(valid).is_some(), "{valid}");
        }
        for invalid in [
            "", "A", "a/", "/a", "a//b", ".a", "a.", "a..b", "a___b", "a-_b", "a:b", "a b",
        ] {
            assert!(Name::parse(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn tags() {
        for valid in ["latest", "_", "V1.0-rc_1", &"a".repeat(128)] {
            assert!(Tag::parse(valid).is_some(), "{valid}");
        }
        for invalid in ["", ".a", "-a", "a:b", "a/b", "é", &"a".repeat(129)] {
            assert!(Tag::parse(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn upload_ids() {
        for valid in ["1", "a-B_9", &"a".repeat(64)] {
            assert!(UploadId::parse(valid).is_some(), "{valid}");
        }
        for invalid in ["", ".", "..", "a.b", "a/b", "a b", "é", &"a".repeat(65)] {
            assert!(UploadId::parse(invalid).is_none(), "{invalid}");
        }
    }

    #[test]
    fn digests() {
        let sha256 = format!("sha256:{}", "0123456789abcdef".repeat(4));
        let sha512 = format!("sha512:{}", "0123456789abcdef".repeat(8));
        for valid in [
            &sha256,
            &sha512,
            "multihash+base58:QmRZxt2b1FVZPNqd8hsiykDL3TdBDeTSPX9Kv46HmX4Gx8",
            "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564",
        ] {
            assert!(Digest::parse(valid).is_some(), "{valid}");
        }
        for invalid in [
            "sha256:baddigeststring",
            &sha256.to_uppercase().replace("SHA", "sha"),
            &sha256[..sha256.len() - 1],
            &format!("{sha256}0"),
            &sha512[..sha512.len() - 1],
            "sha256",
            "sha256:",
            ":abc",
            "SHA1:abc",
            "a++b:abc",
            "a+:abc",
            "a:b:c",
            "a:b/c",
        ] {
            assert!(Digest::parse(invalid).is_none(), "{invalid}");
        }
    }
}
