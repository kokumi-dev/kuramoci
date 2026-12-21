//! Manifests, their references, subjects and tags. "Pushing Manifests",
//! "Pushing Manifests with Subject", "Pulling manifests" and "Deleting
//! Manifests", ADR 1, points 1 and 4, ADR 3 and ADR 4, point 3.

use std::collections::HashSet;
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::blobs::Hasher;
use super::garbage::{Kind, RecentRoots};
use super::referrers::MAX_DESCRIPTOR;
use super::uploads::Batched;
use super::{Error, PushError, Store, blocking, create_repository, discard};
use crate::manifest::{Manifest, MediaType, Referrer, Target};
use crate::reference::{Digest, Name, Reference, Tag, UploadId};

/// "Pushing Manifests": "Client and registry implementations SHOULD expect to
/// be able to support manifest pushes of at least 4 megabytes."
pub(super) const MAX_SIZE: u64 = 4 * 1024 * 1024;

/// How many manifest pushes may hold a manifest in memory at once. A push holds
/// its content, up to `MAX_SIZE`, and what it reads from it: the references,
/// and for a referrer its subject, `artifactType` and the descriptor that
/// lists it, which repeat parts of the content. A push waits for a permit
/// only once its content has arrived, and then does only local work: it reads,
/// checks and stores the content. The database stores one manifest at a time,
/// and two let one push be read and parsed while another is stored.
///
/// A build that uses glibc should run with `MALLOC_ARENA_MAX=1`, or its memory
/// grows beyond what this bound allows. glibc lets threads allocate from
/// arenas of their own, up to eight per CPU on 64-bit systems. Once it has
/// freed a block of a manifest's size, it takes the next such blocks from
/// these arenas rather than mapping them, and keeps them there once freed.
/// Pushes run on whichever blocking threads are free, so the blocks that the
/// arenas keep add up. The image is a static musl build, and musl maps each
/// block of a manifest's size on its own and unmaps it once freed.
pub(super) const IN_MEMORY: usize = 2;

/// A manifest as a pull finds it, without its content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredManifest {
    pub digest: Digest,
    pub media_type: String,
    pub size: u64,
}

/// A manifest push while its content arrives. The content waits in a file in
/// `uploads/` that no row names, so that a client that sends it slowly holds
/// no more memory than a blob push does. The file goes when the push ends, or
/// at the next start (ADR 1, point 3). It is not synced, since the database
/// keeps the manifest.
#[derive(Debug)]
pub struct ManifestWriter {
    store: Store,
    id: UploadId,
    file: Batched<File>,
    received: u64,
}

impl Store {
    /// "Pushing Manifests", for a body that says it holds at least `declared`
    /// bytes. A digest that cannot be checked is refused before the body
    /// arrives, as for blobs.
    pub async fn start_manifest_push(
        &self,
        reference: &Reference,
        declared: u64,
    ) -> Result<ManifestWriter, PushError> {
        if declared > MAX_SIZE {
            return Err(PushError::ManifestTooLarge);
        }
        if let Reference::Digest(digest) = reference
            && Hasher::new(digest).is_none()
        {
            return Err(PushError::DigestUnsupported);
        }
        let (id, file) = self.create_upload_file().await?;
        let path = self.upload_path(&id);
        Ok(ManifestWriter {
            store: self.clone(),
            id,
            file: Batched::new(file, path, &self.0.space),
            received: 0,
        })
    }

    pub async fn find_manifest(
        &self,
        name: &Name,
        reference: &Reference,
    ) -> Result<Option<StoredManifest>, Error> {
        let (name, reference) = (name.clone(), reference.clone());
        let found = self
            .0
            .database
            .read(move |connection| find(connection, &name, &reference))
            .await?;
        // Kuramoci stores valid digests only. Another one counts as absent.
        Ok(found.and_then(|(digest, media_type, size)| {
            Some(StoredManifest {
                digest: Digest::parse(&digest)?,
                media_type,
                size,
            })
        }))
    }

    /// `len` bytes of a manifest's content from `offset`, so that a pull reads
    /// it in chunks, as it reads blobs. `None` if the manifest is gone.
    /// Incremental BLOB I/O copies one chunk out of the row, where selecting
    /// the column would copy all of it.
    pub async fn read_manifest(
        &self,
        name: &Name,
        digest: &Digest,
        offset: u64,
        len: usize,
    ) -> Result<Option<Bytes>, Error> {
        let (name, digest) = (name.clone(), digest.clone());
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        self.0
            .database
            .read(move |connection| {
                // The row id and the content come from one snapshot.
                let transaction = connection.transaction()?;
                let Some(row) = row_id(&transaction, &name, &digest)? else {
                    return Ok(None);
                };
                let blob = transaction.blob_open(
                    rusqlite::MAIN_DB,
                    c"manifests",
                    c"content",
                    row,
                    true,
                )?;
                let mut data = vec![0; len];
                blob.read_at_exact(&mut data, offset)?;
                drop(blob);
                transaction.commit()?;
                Ok(Some(Bytes::from(data)))
            })
            .await
    }

    /// Removes the manifest, its references and every tag that points to it,
    /// in one transaction (ADR 4, point 3), and then forgets the manifest's
    /// recent root. Returns whether the repository held the manifest.
    ///
    /// The references of an index that lists the manifest name its digest,
    /// not its row, so they stay: the index stays and lacks the manifest, as
    /// if it had been pushed without it (ADR 3), and a push of the manifest
    /// makes it reachable through the index again. The referrers of the
    /// manifest name it as their subject by digest too, and stay as well.
    pub async fn delete_manifest(&self, name: &Name, digest: &Digest) -> Result<bool, Error> {
        let (name, digest) = (name.clone(), digest.clone());
        let recent = Arc::clone(&self.0.recent);
        self.0
            .database
            .write(move |connection| {
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let key = (name.as_str(), digest.as_str());
                // The foreign key of `tags` has no cascade, and refuses to
                // remove a manifest that a tag points to.
                transaction.execute(
                    "DELETE FROM tags
                     WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
                         AND manifest = ?2",
                    key,
                )?;
                // Its references go with it, by `ON DELETE CASCADE`.
                let deleted = transaction.execute(
                    "DELETE FROM manifests
                     WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
                         AND digest = ?2",
                    key,
                )?;
                transaction.commit()?;
                if deleted > 0 {
                    recent.forget(&name, Kind::Manifest, digest.as_str());
                }
                Ok(deleted > 0)
            })
            .await
    }
}

impl ManifestWriter {
    pub async fn write(&mut self, data: Bytes) -> Result<(), PushError> {
        self.received += data.len() as u64;
        if self.received > MAX_SIZE {
            return Err(PushError::ManifestTooLarge);
        }
        self.file.write(data).await
    }

    /// Checks the content and stores it in one transaction (ADR 1, point 1).
    /// `content_type` is the type that the `Content-Type` of the push names.
    /// Returns the manifest's digest and its subject.
    pub async fn publish(
        mut self,
        name: &Name,
        reference: &Reference,
        content_type: Option<MediaType>,
    ) -> Result<(Digest, Option<Digest>), PushError> {
        let published = self.check_and_store(name, reference, content_type).await;
        discard(self.path()).await;
        published
    }

    pub async fn abandon(self) {
        discard(self.path()).await;
    }

    async fn check_and_store(
        &mut self,
        name: &Name,
        reference: &Reference,
        content_type: Option<MediaType>,
    ) -> Result<(Digest, Option<Digest>), PushError> {
        drop(self.file.finish().await?);
        let _in_memory = self
            .store
            .0
            .manifests_in_memory
            .acquire()
            .await
            // Only a closed semaphore fails, and this one is never closed.
            .map_err(|_| Error::Interrupted)?;
        let (path, checked) = (self.path(), reference.clone());
        let (digest, manifest, content) = blocking(move || {
            let content = fs::read(&path).map_err(Error::io("read", &path))?;
            let digest = digest_of(&checked, &content)?;
            let manifest = Manifest::parse(&content, content_type, &digest)
                .ok_or(PushError::ManifestInvalid)?;
            if manifest
                .referrer()
                .is_some_and(|referrer| referrer.descriptor().len() as u64 > MAX_DESCRIPTOR)
            {
                return Err(PushError::ManifestTooLarge);
            }
            Ok::<_, PushError>((digest, manifest, content))
        })
        .await??;
        let subject = manifest
            .referrer()
            .map(|referrer| referrer.subject().clone());
        let tag = match reference {
            Reference::Tag(tag) => Some(tag.clone()),
            Reference::Digest(_) => None,
        };
        let (name, stored) = (name.clone(), digest.clone());
        let recent = Arc::clone(&self.store.0.recent);
        self.store
            .0
            .database
            .write(move |connection| {
                store(
                    connection,
                    &recent,
                    &name,
                    &stored,
                    tag.as_ref(),
                    &manifest,
                    &content,
                )
            })
            .await??;
        Ok((digest, subject))
    }

    fn path(&self) -> PathBuf {
        self.store.upload_path(&self.id)
    }
}

/// A push by digest is refused if the content has another digest. A push by
/// tag gets the SHA-256 digest.
fn digest_of(reference: &Reference, content: &[u8]) -> Result<Digest, PushError> {
    let Reference::Digest(digest) = reference else {
        return Ok(Digest::sha256(content));
    };
    let mut hasher = Hasher::new(digest).ok_or(PushError::DigestUnsupported)?;
    hasher.update(content);
    if hasher.finish() == digest.encoded() {
        Ok(digest.clone())
    } else {
        Err(PushError::DigestMismatch)
    }
}

/// Stores the manifest and moves the tag, unless `refusal` names a reason not
/// to. The first push to a repository creates it, and the first push of a
/// manifest records its subject, `artifactType` and descriptor, which depend
/// only on the content and the type that a later push cannot change.
///
/// Every push records the manifest as received (ADR 2, point 1), and a tag
/// that moves records the manifest it pointed to, which may have lost its
/// last tag (ADR 5, point 2). One that has another tag is kept anyway.
fn store(
    connection: &mut Connection,
    recent: &RecentRoots,
    name: &Name,
    digest: &Digest,
    tag: Option<&Tag>,
    manifest: &Manifest,
    content: &[u8],
) -> rusqlite::Result<Result<(), PushError>> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    create_repository(&transaction, name)?;
    let repository: i64 = transaction.query_row(
        "SELECT id FROM repositories WHERE name = ?1",
        [name.as_str()],
        |row| row.get(0),
    )?;
    let stored: Option<String> = transaction
        .query_row(
            "SELECT media_type FROM manifests WHERE repository_id = ?1 AND digest = ?2",
            (repository, digest.as_str()),
            |row| row.get(0),
        )
        .optional()?;
    if let Some(refusal) = refusal(&transaction, repository, stored.as_deref(), manifest)? {
        transaction.rollback()?;
        return Ok(Err(refusal));
    }
    if stored.is_none() {
        let referrer = manifest.referrer();
        transaction.execute(
            "INSERT INTO manifests
                 (repository_id, digest, media_type, subject, artifact_type, descriptor, content)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            (
                repository,
                digest.as_str(),
                manifest.media_type().as_str(),
                referrer.map(|referrer| referrer.subject().as_str()),
                referrer.and_then(Referrer::artifact_type),
                referrer.map(|referrer| referrer.descriptor().as_bytes()),
                content,
            ),
        )?;
        record_references(&transaction, repository, digest, manifest.targets())?;
    }
    if let Some(tag) = tag {
        let untagged: Option<String> = transaction
            .query_row(
                "SELECT manifest FROM tags WHERE repository_id = ?1 AND name = ?2",
                (repository, tag.as_str()),
                |row| row.get(0),
            )
            .optional()?;
        if let Some(untagged) = untagged.filter(|untagged| untagged != digest.as_str()) {
            recent.record(name, Kind::Manifest, &untagged);
        }
        transaction.execute(
            "INSERT INTO tags (repository_id, name, manifest) VALUES (?1, ?2, ?3)
             ON CONFLICT (repository_id, name) DO UPDATE SET manifest = excluded.manifest",
            (repository, tag.as_str(), digest.as_str()),
        )?;
    }
    recent.record(name, Kind::Manifest, digest.as_str());
    transaction.commit()?;
    Ok(Ok(()))
}

/// Without a `mediaType` field, the same content can be a manifest of another
/// type, with other references. A push may not change the type of a manifest
/// that the repository holds (`stored`), so that its tags keep serving what
/// they served. The check of the references runs in the transaction that
/// stores the manifest, so that neither garbage collection nor a blob delete
/// can remove one in between (ADR 2, point 3, and ADR 4, point 4).
fn refusal(
    transaction: &Transaction<'_>,
    repository: i64,
    stored: Option<&str>,
    manifest: &Manifest,
) -> rusqlite::Result<Option<PushError>> {
    if stored.is_some_and(|stored| stored != manifest.media_type().as_str()) {
        return Ok(Some(PushError::ManifestInvalid));
    }
    let held = holds_blobs(transaction, repository, manifest.targets())?;
    Ok((!held).then_some(PushError::ManifestBlobUnknown))
}

/// ADR 1, point 4, as ADR 3, point 1 amends it: the repository must hold the
/// config and layers of an image manifest, but neither a layer that clients
/// do not push nor any manifest that an index lists. Each manifest is checked
/// against its own targets when it is pushed, so an index at any level of
/// nesting needs none of the manifests it lists. A damaged blob counts as
/// absent (ADR 1, point 3). Stops at the first blob missing.
fn holds_blobs(
    transaction: &Transaction<'_>,
    repository: i64,
    targets: &HashSet<Target>,
) -> rusqlite::Result<bool> {
    let mut blob = transaction.prepare(
        "SELECT EXISTS (SELECT 1 FROM blobs
         WHERE repository_id = ?1 AND digest = ?2 AND NOT damaged)",
    )?;
    for target in targets {
        let digest = match target {
            Target::Blob(digest) => digest,
            Target::NotPushed(_) | Target::Manifest(_) => continue,
        };
        let held: bool = blob.query_row((repository, digest.as_str()), |row| row.get(0))?;
        if !held {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Records every target, also the layers that clients do not push: a client
/// may still pull such a layer from the registry if the registry holds it
/// ("Non-Distributable Layers"). It also records the manifests an index lists
/// that the repository lacks, so that one pushed later is reachable through
/// the index without a change to the index's rows (ADR 3, point 2).
fn record_references(
    transaction: &Transaction<'_>,
    repository: i64,
    manifest: &Digest,
    targets: &HashSet<Target>,
) -> rusqlite::Result<()> {
    let mut insert = transaction.prepare(
        "INSERT INTO manifest_references (repository_id, manifest, kind, digest)
         VALUES (?1, ?2, ?3, ?4) ON CONFLICT DO NOTHING",
    )?;
    for target in targets {
        let (kind, digest) = match target {
            Target::Blob(digest) | Target::NotPushed(digest) => ("blob", digest),
            Target::Manifest(digest) => ("manifest", digest),
        };
        insert.execute((repository, manifest.as_str(), kind, digest.as_str()))?;
    }
    Ok(())
}

fn find(
    connection: &Connection,
    name: &Name,
    reference: &Reference,
) -> rusqlite::Result<Option<(String, String, u64)>> {
    let (query, key) = match reference {
        Reference::Tag(tag) => (
            "SELECT manifests.digest, manifests.media_type, length(manifests.content)
             FROM tags
             JOIN repositories ON repositories.id = tags.repository_id
             JOIN manifests ON manifests.repository_id = tags.repository_id
                 AND manifests.digest = tags.manifest
             WHERE repositories.name = ?1 AND tags.name = ?2",
            tag.as_str(),
        ),
        Reference::Digest(digest) => (
            "SELECT manifests.digest, manifests.media_type, length(manifests.content)
             FROM manifests
             JOIN repositories ON repositories.id = manifests.repository_id
             WHERE repositories.name = ?1 AND manifests.digest = ?2",
            digest.as_str(),
        ),
    };
    connection
        .query_row(query, (name.as_str(), key), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .optional()
}

/// The row id of the manifest `?2` of the repository `?1`. Incremental BLOB
/// I/O needs it, and a table without `WITHOUT ROWID` has it.
pub(super) const ROW_ID: &str = "SELECT manifests.rowid FROM manifests
     JOIN repositories ON repositories.id = manifests.repository_id
     WHERE repositories.name = ?1 AND manifests.digest = ?2";

fn row_id(connection: &Connection, name: &Name, digest: &Digest) -> rusqlite::Result<Option<i64>> {
    connection
        .query_row(ROW_ID, (name.as_str(), digest.as_str()), |row| row.get(0))
        .optional()
}
