//! "Listing Referrers", ADR 1, point 1.

use std::iter;
use std::sync::Arc;

use hyper::body::Bytes;
use rusqlite::blob::Blob;
use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, ToSql};

use super::manifests::{MAX_SIZE, ROW_ID};
use super::{Error, Store};
use crate::reference::{Digest, Name};

/// A page is an image index of descriptors that the push of each referrer
/// stored: `PREFIX`, the descriptors separated by commas, and `SUFFIX`.
const PREFIX: &[u8] =
    br#"{"schemaVersion":2,"mediaType":"application/vnd.oci.image.index.v1+json","manifests":["#;
const SUFFIX: &[u8] = b"]}";

/// The longest descriptor that fits in a page on its own. Every page stays
/// within `MAX_SIZE`, which Kuramoci takes as the size of "a single manifest"
/// in "Listing Referrers": "A `Link` header MUST be included in the response
/// when the descriptor list cannot be returned in a single manifest."
pub(super) const MAX_DESCRIPTOR: u64 = MAX_SIZE - (PREFIX.len() + SUFFIX.len()) as u64;

/// The most referrers a page holds, which bounds the rows a listing reads.
/// The page keeps their digests until its response is sent: 250 of the
/// longest, sha512, take 33,750 bytes, plus a `String` and a length each.
const PAGE: usize = 250;

/// The referrers of `?2` in the repository `?1` whose digests follow `?3`, in
/// the order of the index `manifests_by_subject`. A repository that does not
/// exist has none.
const ALL: &str = "SELECT digest, length(descriptor) FROM manifests
     WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
         AND subject = ?2 AND digest > ?3
     ORDER BY digest LIMIT ?4";

/// Those of `ALL` whose `artifactType` is `?5`, from the index
/// `manifests_by_subject_and_type`.
const OF_TYPE: &str = "SELECT digest, length(descriptor) FROM manifests
     WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
         AND subject = ?2 AND artifact_type = ?5 AND digest > ?3
     ORDER BY digest LIMIT ?4";

/// One page of the referrers of a subject. Only their digests and the
/// lengths of their descriptors are in memory: the response reads the
/// descriptors a chunk at a time while it is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferrerPage {
    referrers: Vec<(Digest, usize)>,
    more: bool,
}

/// A part of a page's JSON.
enum Piece<'a> {
    Json(&'static [u8]),
    Descriptor(&'a Digest, usize),
}

impl Piece<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Json(json) => json.len(),
            Self::Descriptor(_, len) => *len,
        }
    }
}

impl ReferrerPage {
    /// The digest after which the next page starts, if more referrers follow.
    pub fn next(&self) -> Option<&Digest> {
        self.referrers
            .last()
            .filter(|_| self.more)
            .map(|(digest, _)| digest)
    }

    /// The length of the page's JSON.
    pub fn size(&self) -> u64 {
        self.pieces().map(|piece| piece.len() as u64).sum()
    }

    fn pieces(&self) -> impl Iterator<Item = Piece<'_>> {
        let descriptors = self
            .referrers
            .iter()
            .enumerate()
            .flat_map(|(i, (digest, len))| {
                let separator: &'static [u8] = if i == 0 { b"" } else { b"," };
                [Piece::Json(separator), Piece::Descriptor(digest, *len)]
            });
        iter::once(Piece::Json(PREFIX))
            .chain(descriptors)
            .chain(iter::once(Piece::Json(SUFFIX)))
    }
}

impl Store {
    /// The referrers of `subject` in `name` that follow `after`, of the
    /// `artifact_type` if one is given.
    pub async fn list_referrers(
        &self,
        name: &Name,
        subject: &Digest,
        artifact_type: Option<&str>,
        after: Option<&Digest>,
    ) -> Result<ReferrerPage, Error> {
        let (name, subject) = (name.clone(), subject.clone());
        let (artifact_type, after) = (artifact_type.map(str::to_owned), after.cloned());
        self.0
            .database
            .read(move |connection| {
                page(
                    connection,
                    &name,
                    &subject,
                    artifact_type.as_deref(),
                    after.as_ref(),
                )
            })
            .await
    }

    /// `len` bytes of the JSON of `page` from `offset`. `None` if a referrer
    /// is gone, or its descriptor has another length than when the page was
    /// listed.
    pub async fn read_referrers(
        &self,
        name: &Name,
        page: &Arc<ReferrerPage>,
        offset: u64,
        len: usize,
    ) -> Result<Option<Bytes>, Error> {
        let (name, page) = (name.clone(), Arc::clone(page));
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        self.0
            .database
            .read(move |connection| {
                // Each row id and descriptor come from one snapshot.
                let transaction = connection.transaction()?;
                let data = read(&transaction, &name, &page, offset, len)?;
                transaction.commit()?;
                Ok(data.map(Bytes::from))
            })
            .await
    }
}

/// Reads one referrer more than the page holds, to tell whether more follow.
/// A page takes its first referrer whatever its size, so that paging always
/// advances. Kuramoci stores no descriptor longer than `MAX_DESCRIPTOR`.
fn page(
    connection: &Connection,
    name: &Name,
    subject: &Digest,
    artifact_type: Option<&str>,
    after: Option<&Digest>,
) -> rusqlite::Result<ReferrerPage> {
    let (name, subject) = (name.as_str(), subject.as_str());
    let after = after.map_or("", Digest::as_str);
    let limit = PAGE + 1;
    let mut params: Vec<&dyn ToSql> = vec![&name, &subject, &after, &limit];
    let mut select = match &artifact_type {
        None => connection.prepare(ALL)?,
        Some(artifact_type) => {
            params.push(artifact_type);
            connection.prepare(OF_TYPE)?
        }
    };
    let mut rows = select.query(params.as_slice())?;
    let mut referrers = Vec::new();
    let mut size = (PREFIX.len() + SUFFIX.len()) as u64;
    let mut more = false;
    while let Some(row) = rows.next()? {
        let len: usize = row.get(1)?;
        let added = (len + usize::from(!referrers.is_empty())) as u64;
        if referrers.len() == PAGE || (!referrers.is_empty() && size + added > MAX_SIZE) {
            more = true;
            break;
        }
        size += added;
        referrers.push((digest(row)?, len));
    }
    Ok(ReferrerPage { referrers, more })
}

/// Reads the pieces of `page` that overlap `len` bytes from `offset`.
fn read(
    connection: &Connection,
    name: &Name,
    page: &ReferrerPage,
    offset: usize,
    len: usize,
) -> rusqlite::Result<Option<Vec<u8>>> {
    let mut find = connection.prepare(ROW_ID)?;
    let mut blob: Option<Blob<'_>> = None;
    let mut data = Vec::with_capacity(len);
    let wanted = offset.saturating_add(len);
    let mut start = 0;
    for piece in page.pieces() {
        let (position, end) = (offset + data.len(), start + piece.len());
        if position == wanted {
            break;
        }
        if position < end {
            let range = position - start..end.min(wanted) - start;
            match piece {
                Piece::Json(json) => data.extend_from_slice(&json[range]),
                Piece::Descriptor(digest, expected) => {
                    let row = find
                        .query_row((name.as_str(), digest.as_str()), |row| row.get(0))
                        .optional()?;
                    let Some(row) = row else {
                        return Ok(None);
                    };
                    // SQLite: reopening a handle is faster than opening a new one.
                    let descriptor = match blob.take() {
                        Some(mut opened) => {
                            opened.reopen(row)?;
                            blob.insert(opened)
                        }
                        None => blob.insert(connection.blob_open(
                            rusqlite::MAIN_DB,
                            c"manifests",
                            c"descriptor",
                            row,
                            true,
                        )?),
                    };
                    if descriptor.len() != expected {
                        return Ok(None);
                    }
                    let at = data.len();
                    data.resize(at + range.len(), 0);
                    descriptor.read_at_exact(&mut data[at..], range.start)?;
                }
            }
        }
        start = end;
    }
    Ok(Some(data))
}

/// Kuramoci stores valid digests only, so another value means that the
/// database was changed by other means.
fn digest(row: &Row<'_>) -> rusqlite::Result<Digest> {
    let text: String = row.get(0)?;
    Digest::parse(&text).ok_or_else(|| {
        rusqlite::Error::FromSqlConversionFailure(0, Type::Text, "not a digest".into())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page is read in order from one range of an index that starts after
    /// `last`, not sorted after all referrers of the subject have been read:
    /// the rule of ADR 1, point 1, that queries never load all digests at
    /// once. SQLite does not promise the text of a plan between releases, so
    /// only these facts are checked.
    #[test]
    fn reads_a_page_from_an_index() -> rusqlite::Result<()> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch(include_str!("schema.sql"))?;
        for (query, index, range) in [
            (ALL, "manifests_by_subject", "subject=? AND digest>?"),
            (
                OF_TYPE,
                "manifests_by_subject_and_type",
                "subject=? AND artifact_type=? AND digest>?",
            ),
        ] {
            let mut explain = connection.prepare(&format!("EXPLAIN QUERY PLAN {query}"))?;
            let mut params: Vec<&dyn ToSql> = vec![&"a", &"b", &"", &2];
            if query == OF_TYPE {
                params.push(&"c");
            }
            let plan = explain
                .query_map(params.as_slice(), |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let searches = plan.iter().any(|step| {
                step.starts_with("SEARCH") && step.contains(index) && step.contains(range)
            });
            assert!(searches, "{plan:?}");
            let sorts = plan.iter().any(|step| step.contains("TEMP B-TREE"));
            assert!(!sorts, "{plan:?}");
        }
        Ok(())
    }

    /// A listing reads descriptors without reading through the contents
    /// before them, as `schema.sql` explains.
    #[test]
    fn stores_the_content_of_a_manifest_last() -> rusqlite::Result<()> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch(include_str!("schema.sql"))?;
        let last: String = connection.query_row(
            "SELECT name FROM pragma_table_info('manifests') ORDER BY cid DESC LIMIT 1",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(last, "content");
        Ok(())
    }
}
