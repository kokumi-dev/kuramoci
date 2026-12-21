//! Names and tags from "Pulling manifests" of the Distribution Spec, digests
//! from "Digests" of the Image Spec. A value always matches its grammar.

use std::fmt::{self, Write};

use sha2::{Digest as _, Sha256};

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

    pub fn as_str(&self) -> &str {
        &self.0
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

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Digest(String);

impl Digest {
    /// The longest digest that Kuramoci accepts. "Digests" sets no limit, but
    /// a digest goes into paths, headers and database keys. The longest
    /// registered digest, `sha512`, has 135 characters, and "Digests" asks to
    /// accept other algorithms, which stay accepted up to this length.
    const MAX_LEN: usize = 255;

    /// Checks `text` against the grammar of "Digests" and `MAX_LEN`, and the
    /// encoded part of `sha256` and `sha512` digests against "Registered
    /// algorithms".
    pub fn parse(text: &str) -> Option<Self> {
        if text.len() > Self::MAX_LEN {
            return None;
        }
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

    /// The SHA-256 digest of `content`. "Registered algorithms" asks
    /// implementations to use SHA-256.
    pub fn sha256(content: &[u8]) -> Self {
        Self(format!("sha256:{}", to_hex(&Sha256::digest(content))))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn algorithm(&self) -> &str {
        self.split().0
    }

    pub fn encoded(&self) -> &str {
        self.split().1
    }

    fn split(&self) -> (&str, &str) {
        // Every digest contains `:`.
        self.0.split_once(':').unwrap_or((&self.0, ""))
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

    /// As a version 4 UUID. "POST then PUT" accepts any version; random bits
    /// only neither show when the upload started nor depend on the wall clock.
    pub fn from_random(mut bytes: [u8; 16]) -> Self {
        bytes[6] = (bytes[6] & 0x0f) | 0x40;
        bytes[8] = (bytes[8] & 0x3f) | 0x80;
        let hex = to_hex(&bytes);
        Self(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        ))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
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

/// In lower case, as "Registered algorithms" asks for.
pub fn to_hex(bytes: &[u8]) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(2 * bytes.len()), |mut hex, byte| {
            // Writing to a `String` cannot fail.
            let _ = write!(hex, "{byte:02x}");
            hex
        })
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
    fn random_upload_ids_are_version_4_uuids() {
        for (bytes, uuid) in [
            ([0; 16], "00000000-0000-4000-8000-000000000000"),
            ([0xff; 16], "ffffffff-ffff-4fff-bfff-ffffffffffff"),
        ] {
            let id = UploadId::from_random(bytes);
            assert_eq!(id.as_str(), uuid);
            assert_eq!(UploadId::parse(uuid), Some(id));
        }
    }

    #[test]
    fn digests() {
        let sha256 = format!("sha256:{}", "0123456789abcdef".repeat(4));
        let sha512 = format!("sha512:{}", "0123456789abcdef".repeat(8));
        let longest = format!("a:{}", "b".repeat(253));
        for valid in [
            &sha256,
            &sha512,
            "multihash+base58:QmRZxt2b1FVZPNqd8hsiykDL3TdBDeTSPX9Kv46HmX4Gx8",
            "sha256+b64u:LCa0a2j_xo_5m0U8HTBBNBNCLXBkg7-g-YpeiGJm564",
            &longest,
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
            &format!("{longest}b"),
        ] {
            assert!(Digest::parse(invalid).is_none(), "{invalid}");
        }
    }
}
