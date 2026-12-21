//! Blob files: how they are read, how an upload is published as one, how a
//! repository mounts one and how it gives one up. ADR 1, points 2 and 3, and
//! ADR 4, point 4.

use std::convert::identity;
use std::fmt;
use std::fs::{self, File, Metadata};
use std::io::{self, Read, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest as _, Sha256, Sha512};

use super::garbage::{Kind, RecentRoots};
use super::uploads::{Batched, Chunk, SessionLock, cut_back};
use super::{
    BLOBS, Error, PushError, Store, blocking, create_dir, create_repository, discard, sync_dir,
    unpoisoned,
};
use crate::reference::{Digest, Name, UploadId, to_hex};

impl Store {
    /// The blob's file, opened while its row is read (ADR 1, point 1). `None`
    /// if the repository does not hold the blob, or if the file is missing or
    /// its length differs from the size that the row records, which marks the
    /// blob damaged (point 3).
    pub async fn open_blob(&self, name: &Name, digest: &Digest) -> Result<Option<BlobFile>, Error> {
        let path = self.blob_path(digest);
        let found = {
            let (name, digest, path) = (name.clone(), digest.clone(), path.clone());
            self.0
                .database
                .read(move |connection| {
                    let transaction = connection.transaction()?;
                    let found = size(&transaction, &name, &digest)?
                        .map(|size| (open_if_exists(&path), size));
                    transaction.commit()?;
                    Ok(found)
                })
                .await?
        };
        let Some((opened, size)) = found else {
            return Ok(None);
        };
        let Some((file, metadata)) = opened.map_err(Error::io("open", &path))? else {
            self.mark_damaged(digest, Damage::Missing).await;
            return Ok(None);
        };
        let (id, len) = (FileId::of(&metadata), metadata.len());
        if len != size {
            let damage = Damage::Size {
                _file: file,
                id,
                len,
                size,
            };
            self.mark_damaged(digest, damage).await;
            return Ok(None);
        }
        Ok(Some(BlobFile {
            store: self.clone(),
            digest: digest.clone(),
            file,
            id,
            size,
        }))
    }

    /// Marks every row of the digest damaged: the repositories that hold the
    /// blob share its file (ADR 1, point 2), and each counts it as absent
    /// until a push replaces the file and clears the marks (point 3).
    ///
    /// The damage was found on an older snapshot, whose row may have been
    /// removed since, with its file, or whose file a push may have replaced
    /// since. Under the digest lock, no push replaces the file and no delete
    /// removes it. So the rows are marked only if the blob's path still names
    /// the file found damaged, or no file at all, which no row may lack.
    ///
    /// The report is written in the closure that marks the rows: once the
    /// database runs a closure, it runs to the end even if the request is
    /// dropped, and a shutdown waits for it. A mark that the request had to
    /// report itself could commit unreported, and every later request would
    /// find the rows marked already and report nothing.
    ///
    /// A request dropped before the closure runs marks nothing, and a later
    /// request finds the damage again. One dropped after it may release the
    /// digest lock before the rows are marked. A push can then replace the
    /// file, but the closure holds the database's writer, which takes its
    /// users in turn, so the push commits after the mark and clears it.
    async fn mark_damaged(&self, digest: &Digest, damage: Damage) {
        if let Err(err) = self.mark_if_still_damaged(digest, &damage).await {
            crate::report(&format!(
                "cannot mark blob {digest} damaged ({damage}): {err}"
            ));
        }
    }

    async fn mark_if_still_damaged(&self, digest: &Digest, damage: &Damage) -> Result<(), Error> {
        let _lock = self.0.publishing.lock(digest.clone()).await;
        let path = self.blob_path(digest);
        let found = damage.file();
        let still_damaged = blocking(move || match fs::metadata(&path) {
            Ok(metadata) => Ok(Some(FileId::of(&metadata)) == found),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(err) => Err(Error::io("read", &path)(err)),
        })
        .await??;
        if !still_damaged {
            return Ok(());
        }
        let report = format!(
            "blob {digest} is damaged, {damage}; it counts as absent until it is pushed again"
        );
        let digest = digest.clone();
        self.0
            .database
            .write(move |connection| {
                let marked = connection.execute(
                    "UPDATE blobs SET damaged = 1 WHERE digest = ?1 AND NOT damaged",
                    [digest.as_str()],
                )?;
                if marked > 0 {
                    crate::report(&report);
                }
                Ok(())
            })
            .await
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
        let recent = Arc::clone(&self.0.recent);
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
                    recent.record(&name, Kind::Blob, digest.as_str());
                    transaction.commit()?;
                } else {
                    transaction.rollback()?;
                }
                Ok(mounted)
            })
            .await
    }

    /// "Deleting Blobs", as ADR 4, point 4, decides: the repository's row is
    /// removed only if no manifest of the repository references the blob, see
    /// `delete_row`, and then the file as `delete_blob_file` describes. This
    /// returns after that step, as a blob delete frees the file at once if no
    /// other repository holds it (ADR 4, "Consequences").
    pub async fn delete_blob(&self, name: &Name, digest: &Digest) -> Result<BlobDelete, Error> {
        let (row_name, row_digest) = (name.clone(), digest.clone());
        let recent = Arc::clone(&self.0.recent);
        let deleted = self
            .0
            .database
            .write(move |connection| delete_row(connection, &recent, &row_name, &row_digest))
            .await?;
        if deleted == BlobDelete::Deleted {
            self.delete_blob_file(digest).await;
        }
        Ok(deleted)
    }

    /// After the commit that removed a row of the digest. The file stays while
    /// another repository's row names it, or while the database is foreign,
    /// see `remove_unnamed_blob`. Otherwise it is deleted, under the digest
    /// lock, unless a push has named it again in between (ADR 2, point 4). A
    /// mount cannot, since it needs a row of the digest.
    pub(super) async fn delete_blob_file(&self, digest: &Digest) {
        let _lock = self.0.publishing.lock(digest.clone()).await;
        self.remove_unnamed_blob(digest).await;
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

    /// Deletes the file unless a row names it. Only under the digest lock,
    /// ADR 1, point 3, which also says that a missing, new or foreign database
    /// never deletes blobs: a row of the directory's own database may name the
    /// file, and the next start with that database deletes it if none does.
    async fn remove_unnamed_blob(&self, digest: &Digest) {
        if self.0.foreign_database.is_some() {
            return;
        }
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

/// What a blob delete did (ADR 4, point 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobDelete {
    Deleted,
    /// The repository does not hold the blob, or holds it damaged, which
    /// counts as absent (ADR 1, point 3).
    Unknown,
    /// A manifest of the repository references the blob, so it stays.
    Referenced,
}

/// Removes the repository's row of the blob unless a manifest of the
/// repository references it. The check and the removal share one
/// `BEGIN IMMEDIATE` transaction, so a manifest push that commits after it
/// finds the blob missing and fails (ADR 1, point 4). Once a removal has
/// committed, it forgets the blob's recent root.
///
/// Only references of kind `blob`, from a config or a layer, count. An index
/// records every entry of its `manifests` as a reference of kind `manifest`,
/// whatever the entry's media type, so such an entry can carry a blob's
/// digest. It names a manifest that the index lists, which the repository need
/// not hold (ADR 3, point 1), not a blob that a manifest needs.
fn delete_row(
    connection: &mut Connection,
    recent: &RecentRoots,
    name: &Name,
    digest: &Digest,
) -> rusqlite::Result<BlobDelete> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let key = (name.as_str(), digest.as_str());
    let deleted = if size(&transaction, name, digest)?.is_none() {
        BlobDelete::Unknown
    } else if transaction.query_row(
        "SELECT EXISTS (SELECT 1 FROM manifest_references
         WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
             AND digest = ?2 AND kind = 'blob')",
        key,
        |row| row.get(0),
    )? {
        BlobDelete::Referenced
    } else {
        transaction.execute(
            "DELETE FROM blobs
             WHERE repository_id = (SELECT id FROM repositories WHERE name = ?1)
                 AND digest = ?2",
            key,
        )?;
        BlobDelete::Deleted
    };
    transaction.commit()?;
    if deleted == BlobDelete::Deleted {
        recent.forget(name, Kind::Blob, digest.as_str());
    }
    Ok(deleted)
}

/// Whether any repository's row of the digest is marked damaged.
fn is_damaged(connection: &Connection, digest: &Digest) -> rusqlite::Result<bool> {
    connection.query_row(
        "SELECT EXISTS (SELECT 1 FROM blobs WHERE digest = ?1 AND damaged)",
        [digest.as_str()],
        |row| row.get(0),
    )
}

/// `None` if the file is missing.
fn open_if_exists(path: &Path) -> io::Result<Option<(File, Metadata)>> {
    match File::open(path) {
        Ok(file) => {
            let metadata = file.metadata()?;
            Ok(Some((file, metadata)))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// A file's device and inode number, by which a path can be checked to still
/// name the file. Only while the file is open: once a file is deleted and
/// closed, a new file can take its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    device: u64,
    inode: u64,
}

impl FileId {
    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
        }
    }
}

/// What a request found wrong with a blob's file. It keeps the file found
/// damaged open, see `FileId`.
#[derive(Debug)]
enum Damage {
    Missing,
    /// The file's length is `len`, its rows record `size`.
    Size {
        _file: File,
        id: FileId,
        len: u64,
        size: u64,
    },
    /// The content that the reader read does not match the digest.
    Content(Arc<Reader>),
}

impl Damage {
    /// The file found damaged. `None` if it was missing.
    fn file(&self) -> Option<FileId> {
        match self {
            Self::Missing => None,
            Self::Size { id, .. } => Some(*id),
            Self::Content(reader) => Some(reader.blob.id),
        }
    }
}

impl fmt::Display for Damage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => write!(f, "its file is missing"),
            Self::Size { len, size, .. } => write!(f, "its file holds {len} bytes, not {size}"),
            Self::Content(_) => write!(f, "its content does not match the digest"),
        }
    }
}

/// A blob's file, opened while its row was read, and as long as the row
/// records.
#[derive(Debug)]
pub struct BlobFile {
    store: Store,
    digest: Digest,
    file: File,
    id: FileId,
    size: u64,
}

impl BlobFile {
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Reads parts of the content as they are: only a read of the whole
    /// content can check it against the digest.
    pub fn unchecked(self) -> BlobReader {
        BlobReader(Arc::new(Reader {
            blob: self,
            check: None,
        }))
    }

    /// Reads the whole content, in order from its start, and checks it against
    /// the digest before it returns the last part. If the content does not
    /// match, the read fails and the blob is marked damaged (ADR 1, point 3),
    /// so that the content never arrives in full. A digest that Kuramoci
    /// cannot check has no row, since no upload of it is accepted.
    pub fn checked(self) -> BlobReader {
        let check = Hasher::new(&self.digest).map(|hasher| Mutex::new(Check { hasher, hashed: 0 }));
        BlobReader(Arc::new(Reader { blob: self, check }))
    }
}

/// Reads a blob's content a part at a time, on blocking threads.
#[derive(Debug, Clone)]
pub struct BlobReader(Arc<Reader>);

#[derive(Debug)]
struct Reader {
    blob: BlobFile,
    /// `None` if the content is not checked.
    check: Option<Mutex<Check>>,
}

/// What a checked read has hashed so far.
#[derive(Debug)]
struct Check {
    hasher: Hasher,
    hashed: u64,
}

impl BlobReader {
    /// `len` bytes from `offset`.
    pub async fn read(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let reader = Arc::clone(&self.0);
        let (data, intact) = blocking(move || reader.read(offset, len))
            .await
            .map_err(io::Error::other)??;
        if !intact {
            let blob = &self.0.blob;
            let damage = Damage::Content(Arc::clone(&self.0));
            blob.store.mark_damaged(&blob.digest, damage).await;
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the content does not match the digest",
            ));
        }
        Ok(data)
    }
}

impl Reader {
    /// The data, and whether the content can still match the digest.
    fn read(&self, offset: u64, len: usize) -> io::Result<(Bytes, bool)> {
        let mut data = vec![0; len];
        // Fails on a file shorter than its row says.
        self.blob.file.read_exact_at(&mut data, offset)?;
        let intact = match &self.check {
            Some(check) => unpoisoned(check).update(offset, &data, &self.blob)?,
            None => true,
        };
        Ok((Bytes::from(data), intact))
    }
}

impl Check {
    /// Hashes `data`, read at `offset`. Returns whether the content can still
    /// match the digest, and after its last part, whether it does.
    fn update(&mut self, offset: u64, data: &[u8], blob: &BlobFile) -> io::Result<bool> {
        // A hash of parts out of order would condemn intact content.
        if offset != self.hashed {
            return Err(io::Error::other("a checked blob was read out of order"));
        }
        self.hasher.update(data);
        self.hashed += data.len() as u64;
        Ok(self.hashed < blob.size || self.hasher.clone().finish() == blob.digest.encoded())
    }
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
            content: Batched::new(content, path, &store.0.space),
        }
    }

    pub async fn write(&mut self, data: Bytes) -> Result<(), PushError> {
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
        let recent = Arc::clone(&self.store.0.recent);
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
                recent.record(&name, Kind::Blob, digest.as_str());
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
#[derive(Debug, Clone)]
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

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::storage::{DataDir, Reserve};

    /// A publish commits its row under the digest lock. One that does so
    /// after a delete removed the last row of the digest, while the delete
    /// waits for the lock, keeps the file: the delete looks for rows only once
    /// it holds the lock (ADR 2, point 4).
    #[tokio::test]
    async fn a_delete_keeps_a_file_that_a_publish_names_while_it_waits() {
        let dir = tempfile::tempdir().expect("create a data directory");
        let data_dir =
            DataDir::open(dir.path(), Reserve::Bytes(0)).expect("open the data directory");
        let store = data_dir.store();
        let [a, b] = ["a", "b"].map(|name| Name::parse(name).expect("a name"));
        let digest = Digest::sha256(b"content");
        let mut upload = store.upload(&a, &digest).await.expect("start an upload");
        upload
            .write(Bytes::from_static(b"content"))
            .await
            .expect("write");
        upload.publish().await.expect("publish the blob");

        let lock = store.0.publishing.lock(digest.clone()).await;
        let mut delete = tokio::spawn({
            let (store, digest) = (store.clone(), digest.clone());
            async move { store.delete_blob(&a, &digest).await }
        });
        let waited = tokio::time::timeout(Duration::from_millis(100), &mut delete).await;
        assert!(waited.is_err(), "the delete did not wait for the lock");
        // The delete holds the writer or has used it, and the writer serves
        // its users in turn, so this runs after the delete's transaction.
        let row = digest.clone();
        let rows_before = store
            .0
            .database
            .write(move |connection| {
                let rows: i64 = connection.query_row(
                    "SELECT count(*) FROM blobs WHERE digest = ?1",
                    [row.as_str()],
                    |row| row.get(0),
                )?;
                create_repository(connection, &b)?;
                connection.execute(
                    "INSERT INTO blobs (repository_id, digest, size)
                     SELECT id, ?2, 7 FROM repositories WHERE name = ?1",
                    (b.as_str(), row.as_str()),
                )?;
                Ok(rows)
            })
            .await
            .expect("insert a row for b");
        assert_eq!(rows_before, 0, "the delete has not removed the last row");
        drop(lock);
        let deleted = delete.await.expect("the delete task");
        assert_eq!(deleted.expect("delete the blob"), BlobDelete::Deleted);
        assert!(store.blob_path(&digest).exists());
    }
}
