//! Blob files and the uploads that become them, ADR 1, points 2 and 3.

use std::convert::identity;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::mem;
use std::path::{Path, PathBuf};

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use sha2::{Digest as _, Sha256, Sha512};

use super::locks::Guard;
use super::{BLOBS, Error, Store, UPLOADS, blocking, create_dir, sync_dir};
use crate::reference::{Digest, Name, UploadId, to_hex};

/// Frames are collected until they reach this size, so that small frames do
/// not each take a blocking thread.
const BATCH: usize = 128 * 1024;

#[derive(Debug)]
pub enum PushError {
    DigestUnsupported,
    UploadUnknown,
    DigestMismatch,
    Storage(Error),
}

impl From<Error> for PushError {
    fn from(err: Error) -> Self {
        Self::Storage(err)
    }
}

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

    /// "POST then PUT": the session that the PUT finishes.
    pub async fn start_upload(&self, name: &Name) -> Result<UploadId, Error> {
        let (id, file) = self.create_upload_file().await?;
        drop(file);
        if let Err(err) = self.insert_upload(&id, name).await {
            discard(self.upload_path(&id)).await;
            return Err(err);
        }
        Ok(id)
    }

    async fn insert_upload(&self, id: &UploadId, name: &Name) -> Result<(), Error> {
        let uploads = self.0.dir.join(UPLOADS);
        blocking(move || sync_dir(&uploads)).await??;
        let (id, name) = (id.clone(), name.clone());
        self.0
            .database
            .write(move |connection| {
                connection.execute(
                    "INSERT INTO uploads (id, repository) VALUES (?1, ?2)",
                    (id.as_str(), name.as_str()),
                )
            })
            .await?;
        Ok(())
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
    pub async fn resume_upload(
        &self,
        name: &Name,
        id: &UploadId,
        digest: &Digest,
    ) -> Result<BlobWriter, PushError> {
        let mut hasher = Hasher::new(digest).ok_or(PushError::DigestUnsupported)?;
        let lock = self.0.uploads.lock(id.clone()).await;
        let (row, repository) = (id.clone(), name.clone());
        let committed = self
            .0
            .database
            .read(move |connection| {
                connection
                    .query_row(
                        "SELECT committed FROM uploads WHERE id = ?1 AND repository = ?2",
                        (row.as_str(), repository.as_str()),
                        |row| row.get(0),
                    )
                    .optional()
            })
            .await?
            .ok_or(PushError::UploadUnknown)?;
        let path = self.upload_path(id);
        let file_path = path.clone();
        let opened = blocking(move || -> io::Result<Content> {
            let file = File::options().read(true).write(true).open(&file_path)?;
            cut_back(&file, committed)?;
            // No seek follows: the read stops at the end, where writes go on.
            io::copy(&mut (&file).take(committed), &mut hasher)?;
            Ok(Content { file, hasher })
        })
        .await?;
        let content = match opened {
            Ok(content) => content,
            // The file became a blob, but the session's row was not deleted.
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Err(PushError::UploadUnknown);
            }
            Err(err) => return Err(Error::io("open", &path)(err).into()),
        };
        let upload = Upload::Session {
            id: id.clone(),
            committed,
            _lock: lock,
        };
        Ok(BlobWriter::new(self, name, digest, upload, content))
    }

    async fn create_upload_file(&self) -> Result<(UploadId, File), Error> {
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(Error::Random)?;
        let id = UploadId::from_random(random);
        let path = self.upload_path(&id);
        let file = blocking(move || {
            File::options()
                .write(true)
                .create_new(true)
                .open(&path)
                .map_err(Error::io("create", &path))
        })
        .await??;
        Ok((id, file))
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

    fn upload_path(&self, id: &UploadId) -> PathBuf {
        self.0.dir.join(UPLOADS).join(id.as_str())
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

#[derive(Debug)]
pub struct BlobWriter {
    store: Store,
    name: Name,
    digest: Digest,
    upload: Upload,
    /// `None` once `verified_size` took it, or a blocking task that had it was
    /// interrupted.
    content: Option<Content>,
    batch: Vec<Bytes>,
    batched: usize,
}

#[derive(Debug)]
enum Upload {
    /// Locked, because two requests writing one upload at once could publish
    /// a file whose content neither of them hashed.
    Session {
        id: UploadId,
        committed: u64,
        _lock: Guard<UploadId>,
    },
    Temporary(UploadId),
}

/// The hasher has seen exactly what the file holds.
#[derive(Debug)]
struct Content {
    file: File,
    hasher: Hasher,
}

impl BlobWriter {
    fn new(store: &Store, name: &Name, digest: &Digest, upload: Upload, content: Content) -> Self {
        Self {
            store: store.clone(),
            name: name.clone(),
            digest: digest.clone(),
            upload,
            content: Some(content),
            batch: Vec::new(),
            batched: 0,
        }
    }

    pub async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.batched += data.len();
        self.batch.push(data);
        if self.batched >= BATCH {
            self.flush().await?;
        }
        Ok(())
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

    async fn flush(&mut self) -> Result<(), Error> {
        let batch = mem::take(&mut self.batch);
        self.batched = 0;
        let mut content = self.content.take().ok_or(Error::Interrupted)?;
        let (content, written) = blocking(move || {
            let written = batch.iter().try_for_each(|data| {
                content.file.write_all(data)?;
                content.hasher.update(data);
                Ok(())
            });
            (content, written)
        })
        .await?;
        self.content = Some(content);
        written.map_err(Error::io("write", &self.upload_path()))
    }

    async fn verified_size(&mut self) -> Result<u64, PushError> {
        self.flush().await?;
        let Content { file, hasher } = self.content.take().ok_or(Error::Interrupted)?;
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
                transaction.execute(
                    "INSERT INTO repositories (name, kind) VALUES (?1, 'pushed')
                     ON CONFLICT (name) DO NOTHING",
                    [name.as_str()],
                )?;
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
        let (Upload::Session { id, .. } | Upload::Temporary(id)) = &self.upload;
        self.store.upload_path(id)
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

/// Leaves a shorter file as it is: what it holds is hashed, so a digest that
/// does not match it fails the push.
fn cut_back(file: &File, committed: u64) -> io::Result<()> {
    if file.metadata()?.len() > committed {
        file.set_len(committed)?;
    }
    Ok(())
}

/// A failure is only reported: the clean-up at the next start deletes the
/// file, since no row names it.
async fn discard(path: PathBuf) {
    let result = blocking(move || match fs::remove_file(&path) {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(Error::io("delete", &path)(err)),
        _ => Ok(()),
    })
    .await
    .and_then(identity);
    if let Err(err) = result {
        crate::report(&err.to_string());
    }
}

/// "Registered algorithms" of the Image Spec. Kuramoci cannot check a digest
/// of any other algorithm.
#[derive(Debug)]
enum Hasher {
    Sha256(Sha256),
    Sha512(Sha512),
}

impl Hasher {
    fn new(digest: &Digest) -> Option<Self> {
        match digest.algorithm() {
            "sha256" => Some(Self::Sha256(Sha256::new())),
            "sha512" => Some(Self::Sha512(Sha512::new())),
            _ => None,
        }
    }

    fn update(&mut self, data: &[u8]) {
        match self {
            Self::Sha256(hasher) => hasher.update(data),
            Self::Sha512(hasher) => hasher.update(data),
        }
    }

    /// The encoded part of the digest.
    fn finish(self) -> String {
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
