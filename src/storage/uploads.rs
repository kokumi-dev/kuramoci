//! Upload files and sessions: how a session starts, the chunks that extend
//! it, its offset and its expiry. "Pushing a blob in chunks", ADR 1, point 3.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Seek, SeekFrom, Write};
use std::mem;
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use hyper::body::Bytes;
use rusqlite::{Connection, OptionalExtension};

use super::locks::Guard;
use super::{Error, PushError, Store, UPLOADS, blocking, discard, sync_dir, unpoisoned};
use crate::reference::{Name, UploadId};

/// Frames are collected until they reach this size, so that small frames do
/// not each take a blocking thread.
const BATCH: usize = 128 * 1024;

impl Store {
    /// "POST then PUT": the session that the PUT finishes.
    pub async fn start_upload(&self, name: &Name) -> Result<UploadId, Error> {
        let (id, file) = self.create_upload_file().await?;
        drop(file);
        if let Err(err) = self.insert_upload(&id, name).await {
            discard(self.upload_path(&id)).await;
            return Err(err);
        }
        self.0.last_use.insert(id.clone());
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

    /// The committed offset of a session of `name`.
    pub async fn upload_offset(&self, name: &Name, id: &UploadId) -> Result<Option<u64>, Error> {
        let (id, name) = (id.clone(), name.clone());
        self.0
            .database
            .read(move |connection| {
                connection
                    .query_row(
                        "SELECT committed FROM uploads WHERE id = ?1 AND repository = ?2",
                        (id.as_str(), name.as_str()),
                        |row| row.get(0),
                    )
                    .optional()
            })
            .await
    }

    /// A chunk, from a PATCH or from the PUT that closes the session. It goes
    /// after the committed offset, where it must start if the request says
    /// where it starts (`first`).
    pub async fn append_upload(
        &self,
        name: &Name,
        id: &UploadId,
        first: Option<u64>,
    ) -> Result<Chunk, PushError> {
        let (lock, committed) = self.open_session(name, id, first).await?;
        let file = self
            .open_upload(id, committed, move |mut file| {
                file.seek(SeekFrom::Start(committed))?;
                Ok(file)
            })
            .await?;
        Ok(Chunk {
            store: self.clone(),
            id: id.clone(),
            committed,
            file: Batched::new(file, self.upload_path(id)),
            lock,
        })
    }

    /// Locks a session of `name` and reads its committed offset. Refuses a
    /// `first` other than the committed offset with `OutOfOrder`.
    pub(super) async fn open_session(
        &self,
        name: &Name,
        id: &UploadId,
        first: Option<u64>,
    ) -> Result<(SessionLock, u64), PushError> {
        let lock = SessionLock::new(self, id).await;
        let committed = self
            .upload_offset(name, id)
            .await?
            .ok_or(PushError::UploadUnknown)?;
        if first.is_some_and(|first| first != committed) {
            return Err(PushError::OutOfOrder);
        }
        Ok((lock, committed))
    }

    /// Opens the file of a session, cuts it back to its committed offset and
    /// hands it to `prepare`, all on a blocking thread.
    pub(super) async fn open_upload<T: Send + 'static>(
        &self,
        id: &UploadId,
        committed: u64,
        prepare: impl FnOnce(File) -> io::Result<T> + Send + 'static,
    ) -> Result<T, PushError> {
        let path = self.upload_path(id);
        let file_path = path.clone();
        let opened = blocking(move || {
            let file = File::options().read(true).write(true).open(&file_path)?;
            cut_back(&file, committed)?;
            prepare(file)
        })
        .await?;
        match opened {
            Ok(prepared) => Ok(prepared),
            // The file became a blob, but the session's row was not deleted.
            Err(err) if err.kind() == io::ErrorKind::NotFound => Err(PushError::UploadUnknown),
            Err(err) => Err(Error::io("open", &path)(err).into()),
        }
    }

    pub(super) async fn create_upload_file(&self) -> Result<(UploadId, File), Error> {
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

    pub(super) fn upload_path(&self, id: &UploadId) -> PathBuf {
        self.0.dir.join(UPLOADS).join(id.as_str())
    }

    /// Deletes the sessions that no PATCH or PUT has used for `timeout`, and
    /// then their files. Checks every half `timeout` until the runtime stops.
    /// Stopped between the two deletions, it leaves a file without a row,
    /// which the next start deletes (ADR 1, point 3).
    pub async fn expire_uploads(self, timeout: Duration) {
        loop {
            tokio::time::sleep(timeout / 2).await;
            for id in self.0.last_use.unused(timeout) {
                self.expire_upload(id, timeout).await;
            }
        }
    }

    async fn expire_upload(&self, id: UploadId, timeout: Duration) {
        // A request that holds the session uses it, however long it takes.
        let Some(_lock) = self.0.uploads.try_lock(id.clone()) else {
            return;
        };
        // A request may have used the session since `unused` looked.
        if !self.0.last_use.is_unused(&id, timeout) {
            return;
        }
        let row = id.clone();
        let deleted = self
            .0
            .database
            .write(move |connection| {
                connection.execute("DELETE FROM uploads WHERE id = ?1", [row.as_str()])
            })
            .await;
        match deleted {
            Ok(_) => {
                self.0.last_use.forget(&id);
                discard(self.upload_path(&id)).await;
            }
            // Tried again at the next check.
            Err(err) => crate::report(&err.to_string()),
        }
    }
}

/// A chunk on its way into the file of its session. It holds the session's
/// lock for as long as it exists.
#[derive(Debug)]
pub struct Chunk {
    store: Store,
    id: UploadId,
    /// The session's committed offset: where the chunk starts, and once
    /// committed, where it ends.
    committed: u64,
    file: Batched<File>,
    lock: SessionLock,
}

impl Chunk {
    pub async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.file.write(data).await
    }

    /// Syncs what reached the file in full and commits where it ends as the
    /// session's offset, which it returns. A chunk is acknowledged only after
    /// this, and a request that breaks off calls it too, so that the client
    /// can resume (ADR 1, point 3). Called once per chunk.
    pub async fn commit(&mut self) -> Result<u64, Error> {
        let file = self.file.finish().await?;
        if self.file.written() == 0 {
            return Ok(self.committed);
        }
        let end = self.committed + self.file.written();
        let path = self.store.upload_path(&self.id);
        blocking(move || file.sync_all())
            .await?
            .map_err(Error::io("sync", &path))?;
        let id = self.id.clone();
        self.store
            .0
            .database
            .write(move |connection| {
                connection.execute(
                    "UPDATE uploads SET committed = ?2 WHERE id = ?1",
                    (id.as_str(), end),
                )
            })
            .await?;
        self.committed = end;
        Ok(end)
    }

    /// The session, still locked, and its committed offset, for the PUT that
    /// closes the session after this chunk.
    pub(super) fn into_session(self) -> (UploadId, SessionLock, u64) {
        (self.id, self.lock, self.committed)
    }
}

/// Writes frames to an upload file on a blocking thread once they add up to
/// `BATCH` bytes.
#[derive(Debug)]
pub(super) struct Batched<W> {
    /// `None` once `finish` took it, or a blocking task that had it was
    /// interrupted.
    target: Option<W>,
    path: PathBuf,
    frames: Vec<Bytes>,
    len: usize,
    /// What reached the target in full.
    written: u64,
}

impl<W: Write + Send + 'static> Batched<W> {
    pub(super) fn new(target: W, path: PathBuf) -> Self {
        Self {
            target: Some(target),
            path,
            frames: Vec::new(),
            len: 0,
            written: 0,
        }
    }

    pub(super) async fn write(&mut self, data: Bytes) -> Result<(), Error> {
        self.len += data.len();
        self.frames.push(data);
        if self.len >= BATCH {
            self.flush().await?;
        }
        Ok(())
    }

    pub(super) fn written(&self) -> u64 {
        self.written
    }

    /// Writes the frames that are left and gives the target back.
    pub(super) async fn finish(&mut self) -> Result<W, Error> {
        self.flush().await?;
        self.target.take().ok_or(Error::Interrupted)
    }

    async fn flush(&mut self) -> Result<(), Error> {
        if self.frames.is_empty() {
            return Ok(());
        }
        let frames = mem::take(&mut self.frames);
        let len = mem::take(&mut self.len);
        let mut target = self.target.take().ok_or(Error::Interrupted)?;
        let (target, written) = blocking(move || {
            let written = frames.iter().try_for_each(|data| target.write_all(data));
            (target, written)
        })
        .await?;
        self.target = Some(target);
        written.map_err(Error::io("write", &self.path))?;
        self.written += len as u64;
        Ok(())
    }
}

/// Leaves a shorter file as it is: what it holds is hashed, so a digest that
/// does not match it fails the push.
pub(super) fn cut_back(file: &File, committed: u64) -> io::Result<()> {
    if file.metadata()?.len() > committed {
        file.set_len(committed)?;
    }
    Ok(())
}

/// Held by a request that uses an upload session, so that neither another
/// request nor the expiry changes the session meanwhile. The expiry skips a
/// session that is held, and its idle time starts again when the request
/// drops it.
#[derive(Debug)]
pub(super) struct SessionLock {
    store: Store,
    id: UploadId,
    _guard: Guard<UploadId>,
}

impl SessionLock {
    async fn new(store: &Store, id: &UploadId) -> Self {
        let guard = store.0.uploads.lock(id.clone()).await;
        Self {
            store: store.clone(),
            id: id.clone(),
            _guard: guard,
        }
    }
}

impl Drop for SessionLock {
    fn drop(&mut self) {
        self.store.0.last_use.touch(&self.id);
    }
}

/// When each upload session was last used. Timed with the monotonic clock,
/// for the reason ADR 2, point 2, gives for recent roots: the wall clock may
/// be wrong, or jump. A session found on start counts as used then, so that a
/// restart ends none early.
#[derive(Debug)]
pub(super) struct LastUse(Mutex<HashMap<UploadId, Instant>>);

impl LastUse {
    /// A row whose id is not valid is left alone: no request can name it.
    pub(super) fn load(connection: &Connection) -> rusqlite::Result<Self> {
        let now = Instant::now();
        let mut select = connection.prepare("SELECT id FROM uploads")?;
        let ids = select
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let sessions = ids
            .iter()
            .filter_map(|id| UploadId::parse(id))
            .map(|id| (id, now))
            .collect();
        Ok(Self(Mutex::new(sessions)))
    }

    pub(super) fn insert(&self, id: UploadId) {
        unpoisoned(&self.0).insert(id, Instant::now());
    }

    pub(super) fn forget(&self, id: &UploadId) {
        unpoisoned(&self.0).remove(id);
    }

    /// Only a session that is known, so that a request for an unknown or
    /// expired one adds nothing.
    fn touch(&self, id: &UploadId) {
        if let Some(used) = unpoisoned(&self.0).get_mut(id) {
            *used = Instant::now();
        }
    }

    fn unused(&self, timeout: Duration) -> Vec<UploadId> {
        unpoisoned(&self.0)
            .iter()
            .filter(|(_, used)| used.elapsed() >= timeout)
            .map(|(id, _)| id.clone())
            .collect()
    }

    fn is_unused(&self, id: &UploadId, timeout: Duration) -> bool {
        unpoisoned(&self.0)
            .get(id)
            .is_some_and(|used| used.elapsed() >= timeout)
    }
}
