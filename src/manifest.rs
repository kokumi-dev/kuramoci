//! The manifests Kuramoci accepts, and what they reference: "Image Manifest",
//! "Image Index" and "Content Descriptors" of the Image Spec, and the Docker
//! formats that its "Compatibility Matrix" names. Kuramoci stores manifests as
//! they were pushed, so it reads only the references that it checks and
//! records (ADR 1, point 4, and ADR 3), and what "Listing Referrers" shows.

use std::collections::HashSet;
use std::fmt;
use std::marker::PhantomData;

use serde::de::{self, Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::Value;

use crate::reference::Digest;

/// The manifest formats whose references Kuramoci reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaType {
    OciManifest,
    OciIndex,
    /// Docker Image Manifest V2, Schema 2, which the "Compatibility Matrix"
    /// links for `application/vnd.oci.image.manifest.v1+json`.
    DockerManifest,
    /// Its manifest list, linked for `application/vnd.oci.image.index.v1+json`.
    DockerManifestList,
}

impl MediaType {
    const ALL: [Self; 4] = [
        Self::OciManifest,
        Self::OciIndex,
        Self::DockerManifest,
        Self::DockerManifestList,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::OciManifest => "application/vnd.oci.image.manifest.v1+json",
            Self::OciIndex => "application/vnd.oci.image.index.v1+json",
            Self::DockerManifest => "application/vnd.docker.distribution.manifest.v2+json",
            Self::DockerManifestList => "application/vnd.docker.distribution.manifest.list.v2+json",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|media_type| media_type.as_str() == text)
    }

    /// From a `Content-Type`, whose parameters "Pushing Manifests" asks to
    /// ignore, and whose type and subtype are case-insensitive (RFC 6838,
    /// section 4.2).
    pub fn from_content_type(value: &str) -> Option<Self> {
        let essence = value.split(';').next().unwrap_or_default();
        Self::parse(&essence.trim().to_ascii_lowercase())
    }

    fn is_index(self) -> bool {
        matches!(self, Self::OciIndex | Self::DockerManifestList)
    }

    /// The Docker formats have no `subject`.
    fn has_subject(self) -> bool {
        matches!(self, Self::OciManifest | Self::OciIndex)
    }
}

/// What a descriptor in a manifest points to.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Target {
    Blob(Digest),
    /// A layer that clients do not push, which the repository need not hold
    /// (ADR 1, point 4).
    NotPushed(Digest),
    /// A manifest that an index lists, whatever its media type. The
    /// repository need not hold it (ADR 3, point 1).
    Manifest(Digest),
}

/// The layer media types of "Non-Distributable Layers" in the Image Spec, and
/// Docker's foreign layers, which its image manifest says "should never be
/// pushed". "Non-Distributable Layers" asks to recognise them by their media
/// type, not by `urls`.
const NOT_PUSHED: [&str; 4] = [
    "application/vnd.oci.image.layer.nondistributable.v1.tar",
    "application/vnd.oci.image.layer.nondistributable.v1.tar+gzip",
    "application/vnd.oci.image.layer.nondistributable.v1.tar+zstd",
    "application/vnd.docker.image.rootfs.foreign.diff.tar.gzip",
];

/// The longest `artifactType` that Kuramoci records for a referrer, in bytes:
/// its own, or the config type that stands in for it. RFC 6838, section 4.2,
/// which `artifactType` and the `mediaType` of a descriptor must follow,
/// limits a type name and a subtype name to 127 characters each, all ASCII,
/// so with the `/` between them a type has at most 255. Only referrers are
/// checked, since Kuramoci records the type of no other manifest.
const MAX_ARTIFACT_TYPE: usize = 255;

/// A manifest that Kuramoci accepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    media_type: MediaType,
    targets: HashSet<Target>,
    referrer: Option<Referrer>,
}

/// What "Listing Referrers" shows of a manifest with a `subject`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Referrer {
    subject: Digest,
    artifact_type: Option<String>,
    /// As compact JSON.
    descriptor: String,
}

impl Manifest {
    /// `content_type` is the type that the `Content-Type` of the push names,
    /// and `digest` the digest of the content, which a referrer's descriptor
    /// names. `None` if the content is not a manifest of a type in
    /// `MediaType`, breaks a rule of its schema that Kuramoci reads, could be
    /// read otherwise (`FromObject`), or is a referrer whose `artifactType` is
    /// longer than `MAX_ARTIFACT_TYPE`.
    pub fn parse(content: &[u8], content_type: Option<MediaType>, digest: &Digest) -> Option<Self> {
        let document: Document = serde_json::from_slice(content).ok()?;
        if document.schema_version != Some(2) {
            return None;
        }
        let media_type = media_type(document.media_type.as_deref(), content_type)?;
        let targets: Option<HashSet<Target>> = if media_type.is_index() {
            let manifests = document.manifests?;
            let digests = manifests.iter().map(Descriptor::digest);
            digests.map(|digest| digest.map(Target::Manifest)).collect()
        } else {
            let config = document.config.as_ref()?.digest().map(Target::Blob);
            let layers = document.layers?;
            layers.iter().map(layer).chain([config]).collect()
        };
        let referrer = match document.subject {
            Some(subject) if media_type.has_subject() => {
                let subject = subject.digest()?;
                let artifact_type =
                    artifact_type(document.artifact_type, document.config, media_type);
                if artifact_type
                    .as_ref()
                    .is_some_and(|artifact_type| artifact_type.len() > MAX_ARTIFACT_TYPE)
                {
                    return None;
                }
                let descriptor = descriptor(
                    media_type,
                    digest,
                    content.len(),
                    artifact_type.as_deref(),
                    document.annotations,
                );
                Some(Referrer {
                    subject,
                    artifact_type,
                    descriptor,
                })
            }
            _ => None,
        };
        Some(Self {
            media_type,
            targets: targets?,
            referrer,
        })
    }

    pub fn media_type(&self) -> MediaType {
        self.media_type
    }

    /// Each target once, also if several descriptors point to it.
    pub fn targets(&self) -> &HashSet<Target> {
        &self.targets
    }

    /// `None` without a `subject`, which only the OCI formats have.
    pub fn referrer(&self) -> Option<&Referrer> {
        self.referrer.as_ref()
    }
}

impl Referrer {
    pub fn subject(&self) -> &Digest {
        &self.subject
    }

    pub fn artifact_type(&self) -> Option<&str> {
        self.artifact_type.as_deref()
    }

    /// The descriptor that lists the manifest among the referrers of its
    /// subject, as compact JSON.
    pub fn descriptor(&self) -> &str {
        &self.descriptor
    }
}

/// The descriptor of a referrer. "Listing Referrers": it "MUST include
/// annotations from the image manifest or index". The annotations are dropped
/// once copied, so that a push does not hold them twice.
fn descriptor(
    media_type: MediaType,
    digest: &Digest,
    size: usize,
    artifact_type: Option<&str>,
    annotations: Option<Annotations>,
) -> String {
    let media_type = media_type.as_str();
    let mut json = format!(r#"{{"mediaType":"{media_type}","digest":"{digest}","size":{size}"#);
    if let Some(artifact_type) = artifact_type {
        json.push_str(r#","artifactType":"#);
        json.push_str(&Value::from(artifact_type).to_string());
    }
    if let Some(Annotations(annotations)) = annotations {
        json.push_str(r#","annotations":"#);
        json.push_str(&annotations);
    }
    json.push('}');
    json
}

/// "Listing Referrers": the `artifactType` of the manifest, else for an image
/// manifest the `mediaType` of its config, and none for an index. An empty
/// value counts as missing.
fn artifact_type(
    own: Option<String>,
    config: Option<Descriptor>,
    media_type: MediaType,
) -> Option<String> {
    let config = config.filter(|_| media_type == MediaType::OciManifest);
    own.into_iter()
        .chain(config.map(|config| config.media_type))
        .find(|artifact_type| !artifact_type.is_empty())
}

/// "Pushing Manifests": if a manifest has a `mediaType` field, "clients MUST
/// set the `Content-Type` header to the value specified by the `mediaType`
/// field".
fn media_type(field: Option<&str>, content_type: Option<MediaType>) -> Option<MediaType> {
    match (field, content_type) {
        (Some(field), None) => MediaType::parse(field),
        (Some(field), Some(content_type)) => {
            MediaType::parse(field).filter(|&media_type| media_type == content_type)
        }
        (None, content_type) => content_type,
    }
}

/// Compared with case: a client that compares them with case pulls a layer
/// whose type differs in case only, so the repository must hold it.
fn layer(descriptor: &Descriptor) -> Option<Target> {
    let digest = descriptor.digest()?;
    Some(if NOT_PUSHED.contains(&descriptor.media_type.as_str()) {
        Target::NotPushed(digest)
    } else {
        Target::Blob(digest)
    })
}

/// The top-level properties of the accepted formats, read in one pass. A push
/// without `Content-Type` names its type only in `mediaType`, which may come
/// after the others, so `config`, `layers` and `manifests` are all read as
/// their formats define them, whatever the type, and so are `subject`,
/// `artifactType` and `annotations`, which the Docker formats lack. An image
/// manifest whose `manifests` is not a list of descriptors is therefore
/// refused, and so is an index with such a `config` or `layers`, although
/// "Considerations" in the Image Spec says implementations "SHOULD NOT generate
/// an error if they encounter an unknown property in a known media type". Such
/// content has a property of the other kind of manifest in another shape, and
/// a second pass that skipped it would add more than it gains.
#[derive(Default)]
struct Document {
    schema_version: Option<u64>,
    media_type: Option<String>,
    artifact_type: Option<String>,
    config: Option<Descriptor>,
    layers: Option<Vec<Descriptor>>,
    manifests: Option<Vec<Descriptor>>,
    subject: Option<Descriptor>,
    annotations: Option<Annotations>,
}

impl FromObject for Document {
    fn from_object<'de, A: MapAccess<'de>>(mut map: A) -> Result<Self, A::Error> {
        const NAMES: &[&str] = &[
            "schemaVersion",
            "mediaType",
            "artifactType",
            "config",
            "layers",
            "manifests",
            "subject",
            "annotations",
        ];
        let mut document = Self::default();
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "schemaVersion" => set(&mut document.schema_version, &key, &mut map)?,
                "mediaType" => set(&mut document.media_type, &key, &mut map)?,
                "artifactType" => set(&mut document.artifact_type, &key, &mut map)?,
                "config" => set(&mut document.config, &key, &mut map)?,
                "layers" => set(&mut document.layers, &key, &mut map)?,
                "manifests" => set(&mut document.manifests, &key, &mut map)?,
                "subject" => set(&mut document.subject, &key, &mut map)?,
                "annotations" => set(&mut document.annotations, &key, &mut map)?,
                other => skip(other, NAMES, &mut map)?,
            }
        }
        Ok(document)
    }
}

impl<'de> Deserialize<'de> for Document {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

/// The required properties of "Content Descriptors". The size is checked but
/// not kept.
struct Descriptor {
    media_type: String,
    digest: String,
}

impl Descriptor {
    fn digest(&self) -> Option<Digest> {
        Digest::parse(&self.digest)
    }
}

impl FromObject for Descriptor {
    fn from_object<'de, A: MapAccess<'de>>(mut map: A) -> Result<Self, A::Error> {
        const NAMES: &[&str] = &["mediaType", "digest", "size"];
        let (mut media_type, mut digest, mut size) = (None, None, None::<u64>);
        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "mediaType" => set(&mut media_type, &key, &mut map)?,
                "digest" => set(&mut digest, &key, &mut map)?,
                "size" => set(&mut size, &key, &mut map)?,
                other => skip(other, NAMES, &mut map)?,
            }
        }
        // "Content Descriptors": an int64.
        let size = size.ok_or_else(|| de::Error::missing_field("size"))?;
        if i64::try_from(size).is_err() {
            return Err(de::Error::custom("`size` is beyond int64"));
        }
        Ok(Self {
            media_type: media_type.ok_or_else(|| de::Error::missing_field("mediaType"))?,
            digest: digest.ok_or_else(|| de::Error::missing_field("digest"))?,
        })
    }
}

impl<'de> Deserialize<'de> for Descriptor {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

/// "Annotations" of the Image Spec: "a key-value map where both the key and
/// value MUST be strings", kept as compact JSON. A key that repeats stays, so
/// that a client reads the same value from the referrers list as from the
/// manifest.
struct Annotations(String);

impl FromObject for Annotations {
    fn from_object<'de, A: MapAccess<'de>>(mut map: A) -> Result<Self, A::Error> {
        let mut json = String::from("{");
        while let Some((key, value)) = map.next_entry::<String, String>()? {
            if json.len() > 1 {
                json.push(',');
            }
            json.push_str(&Value::String(key).to_string());
            json.push(':');
            json.push_str(&Value::String(value).to_string());
        }
        json.push('}');
        Ok(Self(json))
    }
}

impl<'de> Deserialize<'de> for Annotations {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

/// A JSON object of which Kuramoci reads some properties and skips the
/// others. A struct that serde derives would also take a JSON array.
///
/// Docker, containerd and crane read manifests with Go's `encoding/json`. It
/// takes a key for a property if both match under Unicode simple case
/// folding, and takes the last of keys that repeat. Kuramoci refuses a key
/// that matches a property only under folding, and a property that repeats,
/// so that it checks and records the references that clients read (ADR 1,
/// point 4, and ADR 3).
trait FromObject: Sized {
    fn from_object<'de, A: MapAccess<'de>>(map: A) -> Result<Self, A::Error>;
}

struct ObjectVisitor<T>(PhantomData<T>);

impl<'de, T: FromObject> Visitor<'de> for ObjectVisitor<T> {
    type Value = T;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<T, A::Error> {
        T::from_object(map)
    }
}

fn set<'de, T: Deserialize<'de>, A: MapAccess<'de>>(
    slot: &mut Option<T>,
    key: &str,
    map: &mut A,
) -> Result<(), A::Error> {
    if slot.is_some() {
        return Err(de::Error::custom(format_args!("`{key}` appears twice")));
    }
    *slot = Some(map.next_value()?);
    Ok(())
}

/// Skips the value of a property that Kuramoci does not read, unless its key
/// matches one of `names` under case folding.
fn skip<'de, A: MapAccess<'de>>(key: &str, names: &[&str], map: &mut A) -> Result<(), A::Error> {
    if names.iter().any(|name| folds_to(key, name)) {
        return Err(de::Error::custom(format_args!(
            "`{key}` differs from a property in case only"
        )));
    }
    map.next_value::<IgnoredAny>()?;
    Ok(())
}

/// Whether `key` matches the ASCII `name` under Unicode simple case folding,
/// where `ſ` (U+017F) folds with `s` and the Kelvin sign (U+212A) with `k`.
/// No other character folds with an ASCII letter.
fn folds_to(key: &str, name: &str) -> bool {
    let folded = key.chars().map(|c| match c {
        '\u{17F}' => 's',
        '\u{212A}' => 'k',
        c => c.to_ascii_lowercase(),
    });
    folded.eq(name.chars().map(|c| c.to_ascii_lowercase()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: &str = r#"{"mediaType":"application/vnd.oci.image.config.v1+json","digest":"sha256:1111111111111111111111111111111111111111111111111111111111111111","size":1}"#;

    fn digest(byte: char) -> Digest {
        Digest::parse(&format!("sha256:{}", byte.to_string().repeat(64))).expect("a digest")
    }

    fn image(layer_type: &str) -> String {
        format!(
            r#"{{"schemaVersion":2,"config":{CONFIG},"layers":[{{"mediaType":"{layer_type}","digest":"{}","size":2}}]}}"#,
            digest('2')
        )
    }

    #[test]
    fn reads_the_targets_of_images_and_indexes() {
        let oci = MediaType::OciManifest;
        let manifest =
            Manifest::parse(image("a/b").as_bytes(), Some(oci), &digest('3')).expect("an image");
        let targets = HashSet::from([Target::Blob(digest('1')), Target::Blob(digest('2'))]);
        assert_eq!(manifest.targets(), &targets);

        let docker = "application/vnd.docker.image.rootfs.foreign.diff.tar.gzip";
        let manifest =
            Manifest::parse(image(docker).as_bytes(), Some(oci), &digest('3')).expect("an image");
        assert!(manifest.targets().contains(&Target::NotPushed(digest('2'))));

        let index = format!(r#"{{"schemaVersion":2,"manifests":[{CONFIG},{CONFIG}]}}"#);
        let list = MediaType::DockerManifestList;
        let manifest = Manifest::parse(index.as_bytes(), Some(list), &digest('3')).expect("a list");
        assert_eq!(manifest.media_type(), list);
        let targets = HashSet::from([Target::Manifest(digest('1'))]);
        assert_eq!(manifest.targets(), &targets);
    }

    /// The annotations as compact JSON, in their order and with a key that
    /// repeats, and the `artifactType` escaped.
    #[test]
    fn writes_the_descriptor_of_a_referrer() {
        let manifest = format!(
            r#"{{"schemaVersion":2,"artifactType":"a\"","config":{CONFIG},"layers":[],
            "subject":{CONFIG},"annotations":{{ "b" : "\u00e9\/" , "a":"\"", "b":"" }}}}"#
        );
        let parsed = Manifest::parse(
            manifest.as_bytes(),
            Some(MediaType::OciManifest),
            &digest('2'),
        );
        let descriptor = parsed
            .as_ref()
            .and_then(Manifest::referrer)
            .map(Referrer::descriptor);
        let expected = format!(
            r#"{{"mediaType":"{}","digest":"{}","size":{},"artifactType":"a\"","annotations":{{"b":"é/","a":"\"","b":""}}}}"#,
            MediaType::OciManifest.as_str(),
            digest('2'),
            manifest.len()
        );
        assert_eq!(descriptor, Some(expected.as_str()));
    }

    /// As Go's `encoding/json` folds them.
    #[test]
    fn folds_keys_for_simple_case_folding() {
        for (key, name, folds) in [
            ("Layers", "layers", true),
            ("LAYER\u{17F}", "layers", true),
            ("\u{212A}ind", "kind", true),
            ("layer", "layers", false),
            ("d\u{131}gest", "digest", false),
            ("D\u{130}GEST", "digest", false),
        ] {
            assert_eq!(folds_to(key, name), folds, "{key}");
        }
    }

    #[test]
    fn takes_the_media_type_from_the_content_type() {
        let oci = Some(MediaType::OciManifest);
        for (content_type, media_type) in [
            ("application/vnd.oci.image.manifest.v1+json", oci),
            (" Application/VND.oci.image.manifest.v1+json ; a=b", oci),
            ("application/json", None),
            ("application/vnd.oci.image.layer.v1.tar", None),
        ] {
            assert_eq!(
                MediaType::from_content_type(content_type),
                media_type,
                "{content_type}"
            );
        }
    }

    #[test]
    fn takes_the_media_type_from_the_field_and_the_content_type() {
        let (oci, index) = (MediaType::OciManifest, MediaType::OciIndex);
        let field = oci.as_str();
        for (field, content_type, media_type) in [
            (Some(field), None, Some(oci)),
            (Some(field), Some(oci), Some(oci)),
            (None, Some(oci), Some(oci)),
            (Some(field), Some(index), None),
            (Some(&field.to_uppercase()), Some(oci), None),
            (Some("application/json"), None, None),
            (None, None, None),
        ] {
            assert_eq!(
                super::media_type(field, content_type),
                media_type,
                "{field:?} {content_type:?}"
            );
        }
    }
}
