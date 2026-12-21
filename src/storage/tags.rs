//! "Listing Tags", ADR 1, point 1, and "Deleting tags", ADR 4, point 2.

use std::sync::Arc;

use rusqlite::types::Type;
use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior};

use super::garbage::Kind;
use super::{Error, Store};
use crate::reference::{Name, Tag};

/// The tags of a repository that follow `?2`, in Kuramoci's order:
/// case-insensitive, as "Listing Tags" asks, with ASCII letters compared as
/// lower case (SQLite's `NOCASE`), and by their bytes where tags differ only
/// in case, so that the order is total and a page can start after any tag.
/// Every tag sorts after the empty string, which stands for no `last`.
///
/// The index `tags_in_order` has this order. The first part reads the tags
/// that differ from `?2` only in case and sort after it, the second the tags
/// that sort after `?2` ignoring case. Each is a range of the index that
/// starts after `?2`, and SQLite merges the two in order without a sort. A
/// single range from the first tag equal to `?2` ignoring case would read
/// every case variant of `?2` that sorts before it, and a row value
/// `(name COLLATE NOCASE, name) > (?2, ?2)` would read from the repository's
/// first tag.
const PAGE_AFTER: &str = "SELECT name FROM tags
         WHERE repository_id = ?1 AND name COLLATE NOCASE = ?2 AND name > ?2
     UNION ALL
     SELECT name FROM tags
         WHERE repository_id = ?1 AND name COLLATE NOCASE > ?2
     ORDER BY name COLLATE NOCASE, name
     LIMIT ?3";

/// One page of a repository's tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagPage {
    pub tags: Vec<Tag>,
    /// Whether more tags follow the page.
    pub more: bool,
}

impl Store {
    /// Up to `limit` tags of `name` that follow `last`. `None` if the
    /// repository does not exist.
    pub async fn list_tags(
        &self,
        name: &Name,
        last: Option<&Tag>,
        limit: usize,
    ) -> Result<Option<TagPage>, Error> {
        let (name, last) = (name.clone(), last.cloned());
        self.0
            .database
            .read(move |connection| {
                // The repository and its tags come from one snapshot.
                let transaction = connection.transaction()?;
                let page = page(&transaction, &name, last.as_ref(), limit)?;
                transaction.commit()?;
                Ok(page)
            })
            .await
    }

    /// Removes the tag only: its manifest stays (ADR 4, point 2), recorded as
    /// a recent root, since it may have lost its last tag (ADR 5, point 2).
    /// Returns whether the repository had the tag.
    pub async fn delete_tag(&self, name: &Name, tag: &Tag) -> Result<bool, Error> {
        let (name, tag) = (name.clone(), tag.clone());
        let recent = Arc::clone(&self.0.recent);
        self.0
            .database
            .write(move |connection| {
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let untagged: Option<String> = transaction
                    .query_row(
                        "DELETE FROM tags
                         WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
                             AND name = ?2
                         RETURNING manifest",
                        (name.as_str(), tag.as_str()),
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(untagged) = &untagged {
                    recent.record(&name, Kind::Manifest, untagged);
                }
                transaction.commit()?;
                Ok(untagged.is_some())
            })
            .await
    }
}

/// Reads one tag more than the page holds, to tell whether more follow.
fn page(
    connection: &Connection,
    name: &Name,
    last: Option<&Tag>,
    limit: usize,
) -> rusqlite::Result<Option<TagPage>> {
    let repository: Option<i64> = connection
        .query_row(
            "SELECT id FROM repositories WHERE name = ?1",
            [name.as_str()],
            |row| row.get(0),
        )
        .optional()?;
    let Some(repository) = repository else {
        return Ok(None);
    };
    let last = last.map_or("", Tag::as_str);
    let mut select = connection.prepare(PAGE_AFTER)?;
    let mut tags = select
        .query_map((repository, last, limit.saturating_add(1)), tag)?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let more = tags.len() > limit;
    tags.truncate(limit);
    Ok(Some(TagPage { tags, more }))
}

/// Kuramoci stores valid tags only, so another value means that the database
/// was changed by other means.
fn tag(row: &Row<'_>) -> rusqlite::Result<Tag> {
    let text: String = row.get(0)?;
    Tag::parse(&text)
        .ok_or_else(|| rusqlite::Error::FromSqlConversionFailure(0, Type::Text, "not a tag".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A page is read in order from two ranges of the index, from `last` on,
    /// and not sorted after all of the repository's tags have been read: the
    /// rule of ADR 1, point 1, that queries never load all digests at once,
    /// applied to tags. SQLite does not promise the text of a plan between
    /// releases, so only these facts are checked.
    #[test]
    fn reads_a_page_from_the_index() -> rusqlite::Result<()> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch(include_str!("schema.sql"))?;
        let mut explain = connection.prepare(&format!("EXPLAIN QUERY PLAN {PAGE_AFTER}"))?;
        let plan = explain
            .query_map((1, "a", 2), |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let searches = |range: &str| {
            plan.iter().any(|step| {
                step.starts_with("SEARCH") && step.contains("tags_in_order") && step.contains(range)
            })
        };
        assert!(
            searches("repository_id=? AND name=? AND name>?"),
            "{plan:?}"
        );
        assert!(searches("repository_id=? AND name>?"), "{plan:?}");
        assert!(
            !plan.iter().any(|step| step.contains("TEMP B-TREE")),
            "{plan:?}"
        );
        Ok(())
    }
}
