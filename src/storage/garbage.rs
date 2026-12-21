//! Garbage collection while Kuramoci serves, as ADR 2 decides, with the
//! retention policy of ADR 5.
//!
//! A run takes one repository at a time, since reachability is per repository
//! (ADR 5, point 4), first its manifests, then its blobs. It finds candidates
//! on a reader, which neither waits for writes nor holds them up: the
//! manifests that no root reaches, or the blobs that no manifest references,
//! as the rows and the recent roots are then. Then it removes them in short
//! `BEGIN IMMEDIATE` transactions, each of which checks every candidate again
//! against the rows and the recent roots as they are then, so that nothing is
//! removed on a decision from an earlier snapshot (ADR 2, point 3). The blobs
//! of the manifests removed before are unreferenced by then, and a blob goes
//! only once no manifest of its repository references it, as for a blob
//! delete (ADR 4, point 4).

use std::collections::{HashMap, HashSet};
use std::mem;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rusqlite::{Connection, OptionalExtension, Statement, TransactionBehavior};
use serde_json::Value;

use super::{Error, Store, blocking, unpoisoned};
use crate::reference::{Digest, Name};

/// The most candidates a run holds at a time: 1000 digests, each a `String`
/// of at most 135 bytes, as Kuramoci stores blobs and manifests of sha256 and
/// sha512 only.
const PAGE: usize = 1000;

/// How long a transaction goes on checking and removing candidates before it
/// commits, so that a push waits for the writer no longer than that and one
/// commit. A single candidate can take longer: the check of a manifest can
/// look at up to `MOST_KEEPERS` manifests, and its removal deletes its
/// references, as many rows as its push inserted.
const SLICE: Duration = Duration::from_millis(10);

/// The most manifests the check of one manifest looks at. Beyond that, it is
/// kept for now. The manifests that keep it are garbage too if it is. Unless
/// they keep each other, each has fewer manifests above it, so they go before
/// it, and it goes in a later run. A group of more than `MOST_KEEPERS`
/// manifests that keep each other stays, such as images whose referrers are
/// indexes that each list the next image, and the last one the first, and
/// each run looks at up to `MOST_KEEPERS` manifests for every one of them.
const MOST_KEEPERS: usize = 1000;

/// The manifests of the repository `?1` that no root reaches and whose digests
/// follow `?3`, in the order of their digests. The roots are its tagged
/// manifests and the recent ones, `?2`, a JSON array of digests. A kept
/// manifest keeps the manifests it lists that the repository holds, and its
/// referrers (ADR 5, point 3), so only manifests that the repository holds
/// are kept: the referrers of one it lacks are not.
///
/// SQLite runs a recursive step for one kept manifest at a time. `CROSS JOIN`
/// keeps that manifest the outer loop, so that each step searches the indexes
/// by its digest, where SQLite would otherwise read all references or
/// referrers of the repository for each.
const UNREACHED_MANIFESTS: &str = "WITH RECURSIVE kept(digest) AS (
        SELECT manifest FROM tags WHERE repository_id = ?1
        UNION
        SELECT manifests.digest FROM json_each(?2) AS recent
            CROSS JOIN manifests
                ON manifests.repository_id = ?1 AND manifests.digest = recent.value
        UNION
        SELECT listed.digest FROM kept
            CROSS JOIN manifest_references AS refs
                ON refs.repository_id = ?1 AND refs.manifest = kept.digest
                    AND refs.kind = 'manifest'
            JOIN manifests AS listed
                ON listed.repository_id = ?1 AND listed.digest = refs.digest
        UNION
        SELECT referrers.digest FROM kept
            CROSS JOIN manifests AS referrers
                ON referrers.repository_id = ?1 AND referrers.subject = kept.digest
    )
    SELECT digest FROM manifests
    WHERE repository_id = ?1 AND digest > ?3 AND digest NOT IN (SELECT digest FROM kept)
    ORDER BY digest LIMIT ?4";

/// The manifests of the repository `?1` that keep the manifest `?2` if they
/// are kept: those that list it, and its subject if the repository holds it.
const KEEPERS: &str = "SELECT manifest FROM manifest_references
        WHERE repository_id = ?1 AND digest = ?2 AND kind = 'manifest'
    UNION
    SELECT subject FROM manifests AS referrer
        WHERE repository_id = ?1 AND digest = ?2
            AND EXISTS (SELECT 1 FROM manifests
                WHERE repository_id = ?1 AND digest = referrer.subject)";

/// The blobs of the repository `?1` that no manifest of it references, and
/// whose digests follow `?2`, in their order. Only references of kind `blob`
/// count: an index records the manifests it lists as references of kind
/// `manifest`, also an entry that carries a blob's digest.
const UNREFERENCED_BLOBS: &str = "SELECT digest FROM blobs
    WHERE repository_id = ?1 AND digest > ?2
        AND NOT EXISTS (SELECT 1 FROM manifest_references
            WHERE repository_id = ?1 AND digest = blobs.digest AND kind = 'blob')
    ORDER BY digest LIMIT ?3";

const REMOVE_BLOB: &str = "DELETE FROM blobs
    WHERE repository_id = ?1 AND digest = ?2
        AND NOT EXISTS (SELECT 1 FROM manifest_references
            WHERE repository_id = ?1 AND digest = ?2 AND kind = 'blob')";

/// What a recent root is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Blob,
    Manifest,
}

/// The blobs and manifests that each repository received, mounted or
/// confirmed with a `HEAD`, and the manifests that lost a tag, each with the
/// time it last did (ADR 2, point 1, and ADR 5, point 2). Kept in memory and
/// timed with the monotonic clock, so that a `HEAD` writes nothing and the
/// wall clock does not matter (ADR 2, point 2).
///
/// A push, a mount or a change of a tag records its root in its transaction,
/// before it commits, and garbage collection removes rows only in
/// transactions of the same writer. So a removal that sees the change sees
/// the root too. A `HEAD` writes nothing, so it records its root after it
/// found the row, and a removal that checked the row just before can still
/// commit after the `HEAD` answered. An image manifest pushed then that
/// references a blob so confirmed is refused, as after any removal (ADR 2,
/// point 3), and an index that lists a manifest so confirmed is accepted
/// without it (ADR 3, point 1).
///
/// Each run forgets the roots older than the grace period, and a delete
/// forgets the root of what it removes. So it holds an entry for each
/// repository and digest recorded within the grace period, the interval
/// between runs and the time a run takes, whose row the repository still
/// holds, or held until garbage collection removed it. A deleted row keeps
/// its entry only if the delete meets a run as `forget` describes, or a
/// `HEAD` that found the row just before records it after the delete.
#[derive(Debug, Default)]
pub(super) struct RecentRoots(Mutex<HashMap<Name, Roots>>);

#[derive(Debug, Default)]
struct Roots {
    blobs: HashMap<String, Instant>,
    manifests: HashMap<String, Instant>,
}

impl Roots {
    fn of(&self, kind: Kind) -> &HashMap<String, Instant> {
        match kind {
            Kind::Blob => &self.blobs,
            Kind::Manifest => &self.manifests,
        }
    }

    fn of_mut(&mut self, kind: Kind) -> &mut HashMap<String, Instant> {
        match kind {
            Kind::Blob => &mut self.blobs,
            Kind::Manifest => &mut self.manifests,
        }
    }
}

impl RecentRoots {
    pub(super) fn record(&self, name: &Name, kind: Kind, digest: &str) {
        unpoisoned(&self.0)
            .entry(name.clone())
            .or_default()
            .of_mut(kind)
            .insert(digest.to_owned(), Instant::now());
    }

    /// Forgets the root of a row that a delete removed. It runs once the
    /// delete has committed, while the delete still holds the writer, so that
    /// a delete whose commit fails forgets nothing, and so that it cannot
    /// forget the root that a push committed after the delete records. A run
    /// that has the roots out at that moment puts the root back, and it stays
    /// until it expires.
    pub(super) fn forget(&self, name: &Name, kind: Kind, digest: &str) {
        let mut roots = unpoisoned(&self.0);
        if let Some(of_name) = roots.get_mut(name) {
            of_name.of_mut(kind).remove(digest);
            if of_name.blobs.is_empty() && of_name.manifests.is_empty() {
                roots.remove(name);
            }
        }
    }

    /// Only the garbage collection task reads the roots, one step after
    /// another, so none of its reads finds them taken out by `expire` or
    /// `recent`.
    fn is_recent(&self, name: &Name, kind: Kind, digest: &str, grace_period: Duration) -> bool {
        unpoisoned(&self.0)
            .get(name)
            .and_then(|roots| roots.of(kind).get(digest))
            .is_some_and(|recorded| recorded.elapsed() < grace_period)
    }

    /// The digests of a repository's recent roots of a kind. They are listed
    /// outside the mutex, as `expire` describes, which is safe since only the
    /// garbage collection task reads the roots, one step after another.
    fn recent(&self, name: &Name, kind: Kind, grace_period: Duration) -> Vec<String> {
        let taken = self.take(name, kind);
        if taken.is_empty() {
            return Vec::new();
        }
        let now = Instant::now();
        let recent = taken
            .iter()
            .filter(|(_, recorded)| now.duration_since(**recorded) < grace_period)
            .map(|(digest, _)| digest.clone())
            .collect();
        self.put_back(name, kind, taken);
        recent
    }

    /// Forgets the roots older than the grace period. It takes the roots out
    /// of the mutex to do so, so that a `HEAD` or a write that records a root
    /// meanwhile waits only for the steps that take them out and put them
    /// back.
    fn expire(&self, grace_period: Duration) {
        let mut kept = self.take_all();
        let now = Instant::now();
        let keep = |recorded: &mut Instant| now.duration_since(*recorded) < grace_period;
        kept.retain(|_, roots| {
            roots.blobs.retain(|_, recorded| keep(recorded));
            roots.manifests.retain(|_, recorded| keep(recorded));
            !roots.blobs.is_empty() || !roots.manifests.is_empty()
        });
        self.put_all_back(kept);
    }

    fn take(&self, name: &Name, kind: Kind) -> HashMap<String, Instant> {
        unpoisoned(&self.0)
            .get_mut(name)
            .map_or_else(HashMap::new, |roots| mem::take(roots.of_mut(kind)))
    }

    /// Puts back what `take` took out, with the roots recorded meanwhile,
    /// which are newer.
    fn put_back(&self, name: &Name, kind: Kind, taken: HashMap<String, Instant>) {
        let mut roots = unpoisoned(&self.0);
        let put_back = roots.entry(name.clone()).or_default().of_mut(kind);
        let recorded = mem::replace(put_back, taken);
        put_back.extend(recorded);
    }

    fn take_all(&self) -> HashMap<Name, Roots> {
        mem::take(&mut *unpoisoned(&self.0))
    }

    /// Puts back what `take_all` took out, as `put_back` does.
    fn put_all_back(&self, taken: HashMap<Name, Roots>) {
        let mut roots = unpoisoned(&self.0);
        let recorded = mem::replace(&mut *roots, taken);
        for (name, recorded) in recorded {
            let put_back = roots.entry(name).or_default();
            put_back.blobs.extend(recorded.blobs);
            put_back.manifests.extend(recorded.manifests);
        }
    }
}

impl Store {
    /// A `HEAD` that found the blob confirms it (ADR 2, point 1).
    pub fn confirm_blob(&self, name: &Name, digest: &Digest) {
        self.0.recent.record(name, Kind::Blob, digest.as_str());
    }

    /// A `HEAD` that found the manifest confirms it (ADR 2, point 1).
    pub fn confirm_manifest(&self, name: &Name, digest: &Digest) {
        self.0.recent.record(name, Kind::Manifest, digest.as_str());
    }

    /// Collects garbage every `interval`, from one grace period after start on
    /// (ADR 2, point 2), until the runtime stops. A failure is reported, and
    /// ends the run in a repository, or the run if it cannot read the next
    /// repository: the next run starts over. A runtime that stops ends a run
    /// at an await: between two transactions, or between the removal of a
    /// blob's last row and the deletion of its file, which the next start
    /// deletes then (ADR 1, point 3).
    pub async fn collect_garbage(self, grace_period: Duration, interval: Duration) {
        tokio::time::sleep(grace_period).await;
        loop {
            if let Err(err) = self.collect(grace_period).await {
                crate::report(&format!("cannot collect garbage until the next run: {err}"));
            }
            tokio::time::sleep(interval).await;
        }
    }

    async fn collect(&self, grace_period: Duration) -> Result<(), Error> {
        let recent = Arc::clone(&self.0.recent);
        blocking(move || recent.expire(grace_period)).await?;
        let mut after = 0;
        while let Some((id, name)) = self
            .0
            .database
            .read(move |connection| next_repository(connection, after))
            .await?
        {
            after = id;
            // Kuramoci stores valid names only. Another one has no recent
            // roots that could be told apart, so all of its rows stay.
            let Some(name) = Name::parse(&name) else {
                continue;
            };
            let collected = async {
                self.collect_in(id, &name, Kind::Manifest, grace_period)
                    .await?;
                self.collect_in(id, &name, Kind::Blob, grace_period).await
            };
            if let Err(err) = collected.await {
                crate::report(&format!(
                    "cannot collect garbage in {name} until the next run: {err}"
                ));
            }
        }
        Ok(())
    }

    /// Finds the candidates of a kind in a repository a page at a time, and
    /// removes each page before it reads the next.
    async fn collect_in(
        &self,
        id: i64,
        name: &Name,
        kind: Kind,
        grace_period: Duration,
    ) -> Result<(), Error> {
        let mut after = String::new();
        loop {
            let page = self.find(id, name, kind, grace_period, after).await?;
            let full = page.len() == PAGE;
            let Some(last) = page.last().cloned() else {
                return Ok(());
            };
            let unrecorded = page
                .into_iter()
                .filter(|digest| !self.0.recent.is_recent(name, kind, digest, grace_period))
                .collect();
            self.remove(id, name, kind, grace_period, unrecorded)
                .await?;
            if !full {
                return Ok(());
            }
            after = last;
        }
    }

    /// Up to `PAGE` candidates of a kind in a repository, whose digests follow
    /// `after`: the manifests that no root reaches, or the blobs that no
    /// manifest references.
    async fn find(
        &self,
        id: i64,
        name: &Name,
        kind: Kind,
        grace_period: Duration,
        after: String,
    ) -> Result<Vec<String>, Error> {
        match kind {
            Kind::Manifest => {
                let (recent, name) = (Arc::clone(&self.0.recent), name.clone());
                self.0
                    .database
                    .read(move |connection| {
                        let recent = recent.recent(&name, kind, grace_period);
                        let recent = Value::from(recent).to_string();
                        candidates(connection, UNREACHED_MANIFESTS, (id, recent, after, PAGE))
                    })
                    .await
            }
            Kind::Blob => {
                self.0
                    .database
                    .read(move |connection| {
                        candidates(connection, UNREFERENCED_BLOBS, (id, after, PAGE))
                    })
                    .await
            }
        }
    }

    /// Removes the candidates that no root reaches, in transactions that each
    /// check one candidate after another until none is left or `SLICE` has
    /// passed, and then the files of the removed blobs, as `delete_blob_file`
    /// describes.
    async fn remove(
        &self,
        id: i64,
        name: &Name,
        kind: Kind,
        grace_period: Duration,
        mut candidates: Vec<String>,
    ) -> Result<(), Error> {
        while !candidates.is_empty() {
            let (recent, name) = (Arc::clone(&self.0.recent), name.clone());
            let (rest, removed) = self
                .0
                .database
                .write(move |connection| {
                    let transaction =
                        connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let mut sweep = Sweep::prepare(&transaction, kind)?;
                    let repository = Repository {
                        id,
                        name: &name,
                        recent: &recent,
                        grace_period,
                    };
                    let started = Instant::now();
                    let mut removed = Vec::new();
                    while let Some(digest) = candidates.pop() {
                        if sweep.remove(&repository, &digest)? {
                            removed.push(digest);
                        }
                        if started.elapsed() >= SLICE {
                            break;
                        }
                    }
                    drop(sweep);
                    transaction.commit()?;
                    Ok((candidates, removed))
                })
                .await?;
            candidates = rest;
            if kind == Kind::Blob {
                for digest in removed.iter().filter_map(|digest| Digest::parse(digest)) {
                    self.delete_blob_file(&digest).await;
                }
            }
        }
        Ok(())
    }
}

/// The repository whose rows a sweep removes, and its recent roots.
struct Repository<'a> {
    id: i64,
    name: &'a Name,
    recent: &'a RecentRoots,
    grace_period: Duration,
}

impl Repository<'_> {
    fn is_recent(&self, kind: Kind, digest: &str) -> bool {
        self.recent
            .is_recent(self.name, kind, digest, self.grace_period)
    }
}

/// The statements that check and remove candidates of a kind, prepared once
/// for each transaction.
enum Sweep<'a> {
    Blobs {
        remove: Statement<'a>,
    },
    Manifests {
        remove: Statement<'a>,
        tagged: Statement<'a>,
        keepers: Statement<'a>,
    },
}

impl<'a> Sweep<'a> {
    fn prepare(connection: &'a Connection, kind: Kind) -> rusqlite::Result<Self> {
        Ok(match kind {
            Kind::Blob => Self::Blobs {
                remove: connection.prepare(REMOVE_BLOB)?,
            },
            Kind::Manifest => Self::Manifests {
                // Its references go with it, by `ON DELETE CASCADE`.
                remove: connection
                    .prepare("DELETE FROM manifests WHERE repository_id = ?1 AND digest = ?2")?,
                tagged: connection.prepare(
                    "SELECT EXISTS (SELECT 1 FROM tags WHERE repository_id = ?1 AND manifest = ?2)",
                )?,
                keepers: connection.prepare(KEEPERS)?,
            },
        })
    }

    /// Removes the row if no root reaches it, as the rows and the recent roots
    /// are now. Returns whether it did.
    fn remove(&mut self, repository: &Repository<'_>, digest: &str) -> rusqlite::Result<bool> {
        let (kept, remove) = match self {
            Self::Blobs { remove } => (repository.is_recent(Kind::Blob, digest), remove),
            Self::Manifests {
                remove,
                tagged,
                keepers,
            } => (may_be_reached(tagged, keepers, repository, digest)?, remove),
        };
        Ok(!kept && remove.execute((repository.id, digest))? > 0)
    }
}

/// Whether a root may reach the manifest: whether it, or a manifest that keeps
/// it, or one that keeps that one, and so on, is tagged or a recent root.
/// `true` also once it has looked at `MOST_KEEPERS` manifests.
fn may_be_reached(
    tagged: &mut Statement<'_>,
    keepers: &mut Statement<'_>,
    repository: &Repository<'_>,
    digest: &str,
) -> rusqlite::Result<bool> {
    let mut seen = HashSet::from([digest.to_owned()]);
    let mut unchecked = vec![digest.to_owned()];
    while let Some(manifest) = unchecked.pop() {
        if repository.is_recent(Kind::Manifest, &manifest)
            || tagged.query_row((repository.id, &manifest), |row| row.get(0))?
        {
            return Ok(true);
        }
        let mut rows = keepers.query((repository.id, &manifest))?;
        while let Some(row) = rows.next()? {
            let keeper: String = row.get(0)?;
            if seen.insert(keeper.clone()) {
                if seen.len() > MOST_KEEPERS {
                    return Ok(true);
                }
                unchecked.push(keeper);
            }
        }
    }
    Ok(false)
}

/// The repository with the lowest id above `after`.
fn next_repository(connection: &Connection, after: i64) -> rusqlite::Result<Option<(i64, String)>> {
    connection
        .query_row(
            "SELECT id, name FROM repositories WHERE id > ?1 ORDER BY id LIMIT 1",
            [after],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
}

fn candidates(
    connection: &Connection,
    query: &str,
    params: impl rusqlite::Params,
) -> rusqlite::Result<Vec<String>> {
    let mut select = connection.prepare(query)?;
    select.query_map(params, |row| row.get(0))?.collect()
}

#[cfg(test)]
mod tests {
    use std::fs;

    use hyper::body::Bytes;
    use serde_json::json;
    use tempfile::TempDir;

    use super::*;
    use crate::reference::{Reference, Tag};
    use crate::storage::{BlobDelete, DataDir, Reserve};

    const IMAGE: &str = "application/vnd.oci.image.manifest.v1+json";
    const INDEX: &str = "application/vnd.oci.image.index.v1+json";

    /// Each recursive step of the mark searches the indexes by the digest of
    /// the manifest it follows, rather than reading all references or
    /// referrers of the repository. SQLite does not promise the text of a plan
    /// between releases, so only these facts are checked.
    #[test]
    fn marks_from_one_manifest_at_a_time() -> rusqlite::Result<()> {
        let connection = Connection::open_in_memory()?;
        connection.execute_batch(include_str!("schema.sql"))?;
        let mut explain =
            connection.prepare(&format!("EXPLAIN QUERY PLAN {UNREACHED_MANIFESTS}"))?;
        let plan = explain
            .query_map((1, "[]", "", 1), |row| row.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let searches = |table: &str, range: &str| {
            plan.iter()
                .any(|step| step.starts_with(&format!("SEARCH {table} ")) && step.contains(range))
        };
        assert!(searches("refs", "manifest=?"), "{plan:?}");
        assert!(searches("referrers", "subject=?"), "{plan:?}");
        assert!(searches("manifests", "digest=?"), "{plan:?}");
        Ok(())
    }

    /// The roots that `recent` lists stay recorded, and `expire` forgets only
    /// those older than the grace period.
    #[test]
    fn keeps_the_roots_it_lists() {
        let roots = RecentRoots::default();
        let name = Name::parse("a").expect("a name");
        let hour = Duration::from_secs(3600);
        roots.record(&name, Kind::Manifest, "m");
        assert_eq!(roots.recent(&name, Kind::Manifest, hour), ["m"]);
        assert_eq!(roots.recent(&name, Kind::Blob, hour), Vec::<String>::new());
        roots.expire(hour);
        assert!(roots.is_recent(&name, Kind::Manifest, "m", hour));
        roots.expire(Duration::ZERO);
        assert!(!roots.is_recent(&name, Kind::Manifest, "m", hour));
    }

    /// A root recorded while `expire` or `recent` has the roots out of the
    /// mutex stays once they are put back, as do those taken out.
    #[test]
    fn keeps_a_root_recorded_while_the_roots_are_out() {
        let roots = RecentRoots::default();
        let name = Name::parse("a").expect("a name");
        roots.record(&name, Kind::Manifest, "taken");
        let taken = roots.take_all();
        roots.record(&name, Kind::Manifest, "recorded by expire");
        roots.put_all_back(taken);
        let taken = roots.take(&name, Kind::Manifest);
        roots.record(&name, Kind::Manifest, "recorded by recent");
        roots.put_back(&name, Kind::Manifest, taken);
        let hour = Duration::from_secs(3600);
        for digest in ["taken", "recorded by expire", "recorded by recent"] {
            assert!(
                roots.is_recent(&name, Kind::Manifest, digest, hour),
                "{digest}"
            );
        }
    }

    /// A delete forgets the root of what it removes, and a push after it
    /// records one again.
    #[tokio::test]
    async fn forgets_the_root_of_what_a_delete_removes() {
        let (_dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let manifest = image(&config, json!({}));
        let digest = Digest::sha256(manifest.as_bytes());
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        assert_eq!(are_recent(&store, &name, &digest, &config), [true, true]);

        let deleted = store.delete_manifest(&name, &digest).await;
        assert!(deleted.expect("delete the manifest"));
        let deleted = store.delete_blob(&name, &config).await;
        assert_eq!(deleted.expect("delete the blob"), BlobDelete::Deleted);
        assert_eq!(are_recent(&store, &name, &digest, &config), [false, false]);
        assert!(unpoisoned(&store.0.recent.0).is_empty());

        push_config(&store, &name).await;
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        assert_eq!(are_recent(&store, &name, &digest, &config), [true, true]);
    }

    /// A push of a blob or a manifest that the repository holds already
    /// records it again (ADR 2, point 1).
    #[tokio::test]
    async fn records_a_push_of_what_the_repository_holds() {
        let (_dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let manifest = image(&config, json!({}));
        let digest = Digest::sha256(manifest.as_bytes());
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        store.0.recent.expire(Duration::ZERO);
        assert_eq!(are_recent(&store, &name, &digest, &config), [false, false]);

        push_config(&store, &name).await;
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        assert_eq!(are_recent(&store, &name, &digest, &config), [true, true]);
    }

    /// A removal checks each candidate again in its transaction, so it keeps
    /// one that a push made reachable after the candidates were found: a blob
    /// that a manifest pushed since references, and a manifest tagged since
    /// (ADR 2, point 3). Recent roots, which would keep them as well, are left
    /// out with a grace period of zero. Once the tag is deleted, both go.
    #[tokio::test]
    async fn keeps_a_candidate_that_became_reachable() {
        let (dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let id = repository_id(&store).await;
        let blobs = find(&store, id, &name, Kind::Blob).await;
        assert_eq!(blobs, [config.as_str()]);

        let manifest = image(&config, json!({}));
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        remove(&store, id, &name, Kind::Blob, blobs.clone()).await;
        let manifests = find(&store, id, &name, Kind::Manifest).await;
        assert_eq!(manifests, [Digest::sha256(manifest.as_bytes()).as_str()]);

        let tag = Tag::parse("latest").expect("a tag");
        push(&store, &name, &Reference::Tag(tag.clone()), &manifest).await;
        remove(&store, id, &name, Kind::Manifest, manifests.clone()).await;
        assert_eq!(count(&store, "manifests").await, 1);
        assert_eq!(count(&store, "blobs").await, 1);

        store.delete_tag(&name, &tag).await.expect("delete the tag");
        remove(&store, id, &name, Kind::Manifest, manifests).await;
        remove(&store, id, &name, Kind::Blob, blobs).await;
        assert_eq!(count(&store, "manifests").await, 0);
        assert_eq!(count(&store, "blobs").await, 0);
        let file = dir.path().join("blobs/sha256").join(config.encoded());
        assert!(!file.exists());
    }

    /// A removal checks the recent roots again in its transaction: a blob and
    /// a manifest found as candidates with a grace period of zero stay when
    /// removed with one of an hour, as their pushes are recent, and go when
    /// removed with one of zero.
    #[tokio::test]
    async fn keeps_a_candidate_that_a_recent_root_keeps() {
        let (_dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let id = repository_id(&store).await;
        let hour = Duration::from_secs(3600);
        let blobs = find(&store, id, &name, Kind::Blob).await;
        assert_eq!(blobs, [config.as_str()]);
        let kept = store.remove(id, &name, Kind::Blob, hour, blobs.clone());
        kept.await.expect("remove candidates");
        assert_eq!(count(&store, "blobs").await, 1);

        let manifest = image(&config, json!({}));
        push(&store, &name, &digest_of(&manifest), &manifest).await;
        let manifests = find(&store, id, &name, Kind::Manifest).await;
        assert_eq!(manifests.len(), 1);
        let kept = store.remove(id, &name, Kind::Manifest, hour, manifests.clone());
        kept.await.expect("remove candidates");
        assert_eq!(count(&store, "manifests").await, 1);

        remove(&store, id, &name, Kind::Manifest, manifests).await;
        remove(&store, id, &name, Kind::Blob, blobs).await;
        assert_eq!(count(&store, "manifests").await, 0);
        assert_eq!(count(&store, "blobs").await, 0);
    }

    /// The check of a manifest in a removal follows what keeps it upwards, as
    /// far as it goes: a referrer is kept by its subject, and a manifest by an
    /// index that lists it (ADR 5, point 3). Here a referrer of a referrer,
    /// and an image listed by an index that an index lists, are kept by the
    /// manifest at the top, tagged after the candidates were found. The next
    /// search for candidates, which follows the same downwards, finds none.
    #[tokio::test]
    async fn keeps_what_a_manifest_tagged_since_keeps() {
        let (_dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let subject = image(&config, json!({ "annotations": { "seed": "subject" } }));
        let referrer = image(&config, json!({ "subject": descriptor(IMAGE, &subject) }));
        let referrer_of_referrer =
            image(&config, json!({ "subject": descriptor(IMAGE, &referrer) }));
        let listed = image(&config, json!({ "annotations": { "seed": "listed" } }));
        let middle = index(&[descriptor(IMAGE, &listed)]);
        let top = index(&[descriptor(INDEX, &middle)]);
        let all = [
            &subject,
            &referrer,
            &referrer_of_referrer,
            &listed,
            &middle,
            &top,
        ];
        for manifest in all {
            push(&store, &name, &digest_of(manifest), manifest).await;
        }
        let id = repository_id(&store).await;
        let manifests = find(&store, id, &name, Kind::Manifest).await;
        assert_eq!(manifests.len(), all.len());

        for (tag, manifest) in [("subject", &subject), ("top", &top)] {
            let tag = Reference::Tag(Tag::parse(tag).expect("a tag"));
            push(&store, &name, &tag, manifest).await;
        }
        remove(&store, id, &name, Kind::Manifest, manifests).await;
        let all = i64::try_from(all.len()).expect("a count");
        assert_eq!(count(&store, "manifests").await, all);
        let candidates = find(&store, id, &name, Kind::Manifest).await;
        assert_eq!(candidates, Vec::<String>::new());
    }

    /// The check of a manifest keeps it once it has looked at `MOST_KEEPERS`
    /// manifests: here more indexes list it, and one of them is tagged after
    /// the candidates were found.
    #[tokio::test]
    async fn keeps_a_manifest_with_more_keepers_than_it_checks() {
        let (_dir, data_dir) = open();
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let digest = |n: usize| format!("sha256:{n:064x}");
        let (listed, last) = (digest(0), digest(MOST_KEEPERS + 1));
        let id = store
            .0
            .database
            .write(move |connection| {
                let transaction = connection.transaction()?;
                transaction.execute(
                    "INSERT INTO repositories (name, kind) VALUES ('a', 'pushed')",
                    [],
                )?;
                let id = transaction.last_insert_rowid();
                let mut manifest = transaction.prepare(
                    "INSERT INTO manifests (repository_id, digest, media_type, content)
                     VALUES (?1, ?2, 'application/vnd.oci.image.index.v1+json', x'')",
                )?;
                let mut reference = transaction.prepare(
                    "INSERT INTO manifest_references (repository_id, manifest, kind, digest)
                     VALUES (?1, ?2, 'manifest', ?3)",
                )?;
                manifest.execute((id, digest(0)))?;
                for n in 1..=MOST_KEEPERS + 1 {
                    manifest.execute((id, digest(n)))?;
                    reference.execute((id, digest(n), digest(0)))?;
                }
                drop((manifest, reference));
                transaction.commit()?;
                Ok(id)
            })
            .await
            .expect("insert the manifests");
        let candidates = find(&store, id, &name, Kind::Manifest).await;
        assert_eq!(candidates.first(), Some(&listed));

        store
            .0
            .database
            .write(move |connection| {
                connection.execute(
                    "INSERT INTO tags (repository_id, name, manifest) VALUES (?1, 'latest', ?2)",
                    (id, last),
                )
            })
            .await
            .expect("tag the last index");
        remove(&store, id, &name, Kind::Manifest, vec![listed]).await;
        let all = i64::try_from(MOST_KEEPERS + 2).expect("a count");
        assert_eq!(count(&store, "manifests").await, all);
    }

    /// With a database that does not belong to the data directory, here since
    /// the directory lost its ID, a removal removes the rows of blobs but not
    /// their files, which a row of the directory's own database may name
    /// (ADR 1, point 3).
    #[tokio::test]
    async fn keeps_the_files_with_a_foreign_database() {
        let (dir, data_dir) = open();
        drop(data_dir);
        fs::remove_file(dir.path().join("id")).expect("remove the ID");
        let data_dir =
            DataDir::open(dir.path(), Reserve::Bytes(0)).expect("open the data directory");
        assert!(data_dir.foreign_database().is_some());
        let (store, name) = (data_dir.store(), Name::parse("a").expect("a name"));
        let config = push_config(&store, &name).await;
        let id = repository_id(&store).await;
        let blobs = find(&store, id, &name, Kind::Blob).await;
        remove(&store, id, &name, Kind::Blob, blobs).await;
        assert_eq!(count(&store, "blobs").await, 0);
        let file = dir.path().join("blobs/sha256").join(config.encoded());
        assert!(file.exists());
    }

    fn open() -> (TempDir, DataDir) {
        let dir = tempfile::tempdir().expect("create a data directory");
        let data_dir =
            DataDir::open(dir.path(), Reserve::Bytes(0)).expect("open the data directory");
        (dir, data_dir)
    }

    /// Pushes the blob `{}` to `name`, which creates it.
    async fn push_config(store: &Store, name: &Name) -> Digest {
        let config = Digest::sha256(b"{}");
        let mut upload = store.upload(name, &config).await.expect("start an upload");
        upload
            .write(Bytes::from_static(b"{}"))
            .await
            .expect("write");
        upload.publish().await.expect("publish the config");
        config
    }

    /// An image manifest whose config is `config`, with `fields` added.
    fn image(config: &Digest, fields: Value) -> String {
        let mut image = json!({
            "schemaVersion": 2,
            "mediaType": IMAGE,
            "config": {
                "mediaType": "application/vnd.oci.empty.v1+json",
                "digest": config.as_str(),
                "size": 2,
            },
            "layers": [],
        });
        if let (Some(image), Value::Object(fields)) = (image.as_object_mut(), fields) {
            image.extend(fields);
        }
        image.to_string()
    }

    fn index(manifests: &[Value]) -> String {
        json!({ "schemaVersion": 2, "mediaType": INDEX, "manifests": manifests }).to_string()
    }

    fn descriptor(media_type: &str, manifest: &str) -> Value {
        json!({
            "mediaType": media_type,
            "digest": Digest::sha256(manifest.as_bytes()).as_str(),
            "size": manifest.len(),
        })
    }

    /// Whether the manifest `manifest` and the blob `blob` are recent roots
    /// of `name`, recorded within the last hour.
    fn are_recent(store: &Store, name: &Name, manifest: &Digest, blob: &Digest) -> [bool; 2] {
        let hour = Duration::from_secs(3600);
        [(Kind::Manifest, manifest), (Kind::Blob, blob)]
            .map(|(kind, digest)| store.0.recent.is_recent(name, kind, digest.as_str(), hour))
    }

    fn digest_of(manifest: &str) -> Reference {
        Reference::Digest(Digest::sha256(manifest.as_bytes()))
    }

    async fn repository_id(store: &Store) -> i64 {
        let id = store.0.database.read(|connection| {
            connection.query_row("SELECT id FROM repositories WHERE name = 'a'", [], |row| {
                row.get(0)
            })
        });
        id.await.expect("read the repository")
    }

    async fn find(store: &Store, id: i64, name: &Name, kind: Kind) -> Vec<String> {
        let found = store.find(id, name, kind, Duration::ZERO, String::new());
        found.await.expect("find candidates")
    }

    async fn remove(store: &Store, id: i64, name: &Name, kind: Kind, candidates: Vec<String>) {
        let removed = store.remove(id, name, kind, Duration::ZERO, candidates);
        removed.await.expect("remove candidates");
    }

    async fn push(store: &Store, name: &Name, reference: &Reference, manifest: &str) {
        let content = Bytes::copy_from_slice(manifest.as_bytes());
        let mut writer = store
            .start_manifest_push(reference, content.len() as u64)
            .await
            .expect("start a manifest push");
        writer.write(content).await.expect("write the manifest");
        let pushed = writer.publish(name, reference, None).await;
        pushed.expect("push the manifest");
    }

    async fn count(store: &Store, table: &'static str) -> i64 {
        let query = format!("SELECT count(*) FROM {table}");
        let counted = store
            .0
            .database
            .read(move |connection| connection.query_row(&query, [], |row| row.get(0)));
        counted.await.expect("count the rows")
    }
}
