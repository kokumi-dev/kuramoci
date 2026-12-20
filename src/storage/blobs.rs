//! Blob files: how they are read, how an upload is published as one, and how
//! a repository mounts one. ADR 1, points 2 and 3.

use std::convert::identity;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest as _, Sha256, Sha512};

use super::uploads::{Batched, Chunk, SessionLock, cut_back};
use super::{
    BLOBS, Error, PushError, Store, blocking, create_dir, create_repository, discard, sync_dir,
};
use crate::reference::{Digest, Name, UploadId, to_hex};

impl Store {
    pub async fn blob_size(&self, name: &Name, digest: &Digest) -> Result<Option<u64>, Error> {
        let (name, digest) = (name.clone(), digest.clone());
        self.0
            .database
            .read(move |connection| size(connection, &name, &digest))
            .await
    }

    /// Opens the file while the row is read, ADR 1, point 1.
    pub async fn open_blob(
        &self,
        name: &Name,
        digest: &Digest,
    ) -> Result<Option<(File, u64)>, Error> {
        let path = self.blob_path(digest);
        let (name, digest, file_path) = (name.clone(), digest.clone(), path.clone());
        let found = self
            .0
            .database
            .read(move |connection| {
                let transaction = connection.transaction()?;
                let found =
                    size(&transaction, &name, &digest)?.map(|size| (File::open(&file_path), size));
                transaction.commit()?;
                Ok(found)
            })
            .await?;
        found
            .map(|(file, size)| Ok((file.map_err(Error::io("open", &path))?, size)))
            .transpose()
    }

    /// "Mounting a blob from another repository". Returns whether the blob is
    /// mounted. If it is not, nothing changes, and `name` is not created.
    ///
    /// The row is inserted only if `from` still holds the blob, in the same
    /// statement (ADR 1, point 2). A file outlives the rows that name it
    /// (point 3), so the new row names a file that exists.
    ///
    /// Damage is a property of the file, which every repository that holds
    /// the blob shares (point 2). A damaged mark on any row of the digest
    /// makes the file suspect, so the blob is not mounted, and the client
    /// uploads it again, which clears every mark (point 3).
    pub async fn mount_blob(
        &self,
        name: &Name,
        digest: &Digest,
        from: &Name,
    ) -> Result<bool, Error> {
        let (name, digest, from) = (name.clone(), digest.clone(), from.clone());
        self.0
            .database
            .write(move |connection| {
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                create_repository(&transaction, &name)?;
                transaction.execute(
                    "INSERT INTO blobs (repository_id, digest, size)
                     SELECT target.id, blobs.digest, blobs.size FROM blobs
                     JOIN repositories AS source ON source.id = blobs.repository_id
                     JOIN repositories AS target ON target.name = ?1
                     WHERE source.name = ?3 AND blobs.digest = ?2
                     ON CONFLICT DO NOTHING",
                    (name.as_str(), digest.as_str(), from.as_str()),
                )?;
                // The statement also inserts nothing when `name` holds the
                // blob already, so its row count cannot tell.
                let mounted = size(&transaction, &from, &digest)?.is_some()
                    && !is_damaged(&transaction, &digest)?;
                if mounted {
                    transaction.commit()?;
                } else {
                    transaction.rollback()?;
                }
                Ok(mounted)
            })
            .await
    }

    /// "Single POST": no row names the upload file.
    pub async fn upload(&self, name: &Name, digest: &Digest) -> Result<BlobWriter, PushError> {
        let hasher = Hasher::new(digest).ok_or(PushError::DigestUnsupported)?;
        let (id, file) = self.create_upload_file().await?;
        Ok(BlobWriter::new(
            self,
            name,
            digest,
            Upload::Temporary(id),
            Content { file, hasher },
        ))
    }

    /// The PUT that finishes a session. Continues after the committed offset.
    /// Hashes what the session holds from its start: only the PUT names the
    /// digest's algorithm, and no hash state would survive a restart.
    pub async fn resume_upload(
        &self,
        name: &Name,
        id: &UploadId,
        digest: &Digest,
    ) -> Result<BlobWriter, PushError> {
        let hasher = Hasher::new(digest).ok_or(PushError::DigestUnsupported)?;
        let (lock, committed) = self.open_session(name, id, None).await?;
        self.session_writer(name, id, digest, hasher, lock, committed)
            .await
    }

    /// The final chunk, in the PUT that closes the session. A digest that
    /// cannot be checked is refused before the chunk arrives, as it is before
    /// the body in `resume_upload`.
    pub async fn append_final_chunk(
        &self,
        name: &Name,
        id: &UploadId,
        first: u64,
        digest: &Digest,
    ) -> Result<Chunk, PushError> {
        if Hasher::new(digest).is_none() {
            return Err(PushError::DigestUnsupported);
        }
        self.append_upload(name, id, Some(first)).await
    }

    /// Like `resume_upload`, after the final chunk. The session stays locked
    /// from the chunk on, so that no other request changes it before it is
    /// published.
    pub async fn close_upload(
        &self,
        name: &Name,
        chunk: Chunk,
        digest: &Digest,
    ) -> Result<BlobWriter, PushError> {
        let hasher = Hasher::new(digest).ok_or(PushError::DigestUnsupported)?;
        let (id, lock, committed) = chunk.into_session();
        self.session_writer(name, &id, digest, hasher, lock, committed)
            .await
    }

    async fn session_writer(
        &self,
        name: &Name,
        id: &UploadId,
        digest: &Digest,
        mut hasher: Hasher,
        lock: SessionLock,
        committed: u64,
    ) -> Result<BlobWriter, PushError> {
        let content = self
            .open_upload(id, committed, move |file| {
                // No seek follows: the read stops at the end, where writes go on.
                io::copy(&mut (&file).take(committed), &mut hasher)?;
                Ok(Content { file, hasher })
            })
            .await?;
        let upload = Upload::Session {
            id: id.clone(),
            committed,
            _lock: lock,
        };
        Ok(BlobWriter::new(self, name, digest, upload, content))
    }

    /// Only under the digest lock, ADR 1, point 3.
    async fn remove_unnamed_blob(&self, digest: &Digest) {
        let row = digest.clone();
        let named = self
            .0
            .database
            .read(move |connection| {
                connection.query_row(
                    "SELECT EXISTS (SELECT 1 FROM blobs WHERE digest = ?1)",
                    [row.as_str()],
                    |row| row.get(0),
                )
            })
            .await;
        match named {
            Ok(true) => {}
            Ok(false) => discard(self.blob_path(digest)).await,
            // Kept, since a row may name it. The next start deletes it if none
            // does.
            Err(err) => crate::report(&err.to_string()),
        }
    }

    fn blob_path(&self, digest: &Digest) -> PathBuf {
        self.0
            .dir
            .join(BLOBS)
            .join(digest.algorithm())
            .join(digest.encoded())
    }
}

/// A damaged blob counts as absent, so that clients push it again (ADR 1,
/// point 3).
fn size(connection: &Connection, name: &Name, digest: &Digest) -> rusqlite::Result<Option<u64>> {
    connection
        .query_row(
            "SELECT blobs.size FROM blobs
             JOIN repositories ON repositories.id = blobs.repository_id
             WHERE repositories.name = ?1 AND blobs.digest = ?2 AND NOT blobs.damaged",
            (name.as_str(), digest.as_str()),
            |row| row.get(0),
        )
        .optional()
}

/// Whether any repository's row of the digest is marked damaged.
fn is_damaged(connection: &Connection, digest: &Digest) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS (SELECT 1 FROM blobs WHERE digest = ?1 AND damaged)",
        [digest.as_str()],
        |row| row.get(0),
    )
}

#[derive(Debug)]
pub struct BlobWriter {
    store: Store,
    name: Name,
    digest: Digest,
    upload: Upload,
    content: Batched<Content>,
}

#[derive(Debug)]
enum Upload {
    /// Locked, because two requests writing one upload at once could publish
    /// a file whose content neither of them hashed.
    Session {
        id: UploadId,
        committed: u64,
        _lock: SessionLock,
    },
    Temporary(UploadId),
}

impl Upload {
    fn id(&self) -> &UploadId {
        let (Self::Session { id, .. } | Self::Temporary(id)) = self;
        id
    }
}

/// The hasher has seen exactly what the file holds.
#[derive(Debug)]
struct Content {
    file: File,
    hasher: Hasher,
}

impl Write for Content {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let written = self.file.write(data)?;
        self.hasher.update(&data[..written]);
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl BlobWriter {
    fn new(store: &Store, name: &Name, digest: &Digest, upload: Upload, content: Content) -> Self {
        let path = store.upload_path(upload.id());
        Self {
            store: store.clone(),
            name: name.clone(),
            digest: digest.clone(),
            upload,
            content: Batched::new(content, path),
        }
    }

    pub async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.content.write(data).await
    }

    /// Returns once the row is committed, so that `201 Created` comes after
    /// the commit (ADR 1, point 3).
    pub async fn publish(mut self) -> Result<(), PushError> {
        let size = match self.verified_size().await {
            Ok(size) => size,
            Err(err) => {
                self.abandon().await;
                return Err(err);
            }
        };
        let store = self.store.clone();
        let _lock = store.0.publishing.lock(self.digest.clone()).await;
        let from = self.upload_path();
        let to = store.blob_path(&self.digest);
        let (renamed_from, renamed_to) = (from.clone(), to.clone());
        let renamed = blocking(move || rename(&renamed_from, &renamed_to))
            .await
            .and_then(identity);
        if let Err(err) = renamed {
            self.abandon().await;
            return Err(err.into());
        }
        let synced = blocking(move || sync_parents(&from, &to))
            .await
            .and_then(identity);
        let committed = match synced {
            Ok(()) => self.commit(size).await,
            Err(err) => Err(err),
        };
        if let Err(err) = committed {
            store.remove_unnamed_blob(&self.digest).await;
            return Err(err.into());
        }
        if let Upload::Session { id, .. } = &self.upload {
            store.0.last_use.forget(id);
        }
        Ok(())
    }

    /// After a failed request, a session keeps its committed offset, and a
    /// single POST leaves nothing behind.
    pub async fn abandon(self) {
        let path = self.upload_path();
        match self.upload {
            Upload::Temporary(_) => discard(path).await,
            Upload::Session { committed, .. } => {
                let result = blocking(move || {
                    File::options()
                        .write(true)
                        .open(&path)
                        .and_then(|file| cut_back(&file, committed))
                        .map_err(Error::io("cut back", &path))
                })
                .await
                .and_then(identity);
                // The next request on the session cuts it back too.
                if let Err(err) = result {
                    crate::report(&err.to_string());
                }
            }
        }
    }

    async fn verified_size(&mut self) -> Result<u64, PushError> {
        let Content { file, hasher } = self.content.finish().await?;
        let path = self.upload_path();
        let (size, encoded) = blocking(move || -> io::Result<(u64, String)> {
            file.sync_all()?;
            Ok((file.metadata()?.len(), hasher.finish()))
        })
        .await?
        .map_err(Error::io("sync", &path))?;
        if encoded == self.digest.encoded() {
            Ok(size)
        } else {
            Err(PushError::DigestMismatch)
        }
    }

    /// The first push to a repository creates it. Every repository shares the
    /// file that the push replaced with verified content, so no row of the
    /// digest stays damaged.
    async fn commit(&self, size: u64) -> Result<(), Error> {
        let (name, digest) = (self.name.clone(), self.digest.clone());
        let session = match &self.upload {
            Upload::Session { id, .. } => Some(id.clone()),
            Upload::Temporary(_) => None,
        };
        self.store
            .0
            .database
            .write(move |connection| {
                let transaction =
                    connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
                create_repository(&transaction, &name)?;
                transaction.execute(
                    "INSERT INTO blobs (repository_id, digest, size)
                     SELECT id, ?2, ?3 FROM repositories WHERE name = ?1
                     ON CONFLICT DO NOTHING",
                    (name.as_str(), digest.as_str(), size),
                )?;
                transaction.execute(
                    "UPDATE blobs SET damaged = 0 WHERE digest = ?1 AND damaged",
                    [digest.as_str()],
                )?;
                if let Some(id) = session {
                    transaction.execute("DELETE FROM uploads WHERE id = ?1", [id.as_str()])?;
                }
                transaction.commit()
            })
            .await
    }

    fn upload_path(&self) -> PathBuf {
        self.store.upload_path(self.upload.id())
    }
}

/// Replaces a file of the same digest, which has the same content.
fn rename(from: &Path, to: &Path) -> Result<(), Error> {
    if let Some(dir) = to.parent() {
        create_dir(dir)?;
    }
    fs::rename(from, to).map_err(Error::io("rename", from))
}

fn sync_parents(from: &Path, to: &Path) -> Result<(), Error> {
    [to, from]
        .into_iter()
        .filter_map(Path::parent)
        .try_for_each(sync_dir)
}

/// "Registered algorithms" of the Image Spec. Kuramoci cannot check a digest
/// of any other algorithm.
#[derive(Debug)]
pub(super) enum Hasher {
    Sha256(Sha256),
    Sha512(Sha512),
}

impl Hasher {
    pub(super) fn new(digest: &Digest) -> Option<Self> {
        match digest.algorithm() {
            "sha256" => Some(Self::Sha256(Sha256::new())),
            "sha512" => Some(Self::Sha512(Sha512::new())),
            _ => None,
        }
    }

    pub(super) fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(hasher) => hasher.update(data),
            Self::Sha512(hasher) => hasher.update(data),
        }
    }

    /// The encoded part of the digest.
    pub(super) fn finish(self) -> String {
        match self {
            Self::Sha256(hasher) => to_hex(&hasher.finalize()),
            Self::Sha512(hasher) => to_hex(&hasher.finalize()),
        }
    }
}

impl Write for Hasher {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.update(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
