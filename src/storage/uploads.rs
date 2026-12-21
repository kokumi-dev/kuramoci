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
use super::reserve::Space;
use super::{Error, PushError, Store, UPLOADS, blocking, discard, sync_dir, unpoisoned};
use crate::reference::{Name, UploadId};

/// Small frames are gathered into batches of this size, so that they do not
/// each take a blocking thread.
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
            file: Batched::new(file, self.upload_path(id), &self.0.space),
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
    pub async fn write(&mut self, data: Bytes) -> Result<(), PushError> {
        self.file.write(data).await
    }

    /// Syncs what reached the file in full and commits where it ends as the
    /// session's offset, which it returns. A chunk is acknowledged only after
    /// this, and a request that breaks off calls it too, so that the client
    /// can resume (ADR 1, point 3). A last batch that is refused or fails to
    /// write is dropped, and its error returned after the commit. Called once
    /// per chunk.
    pub async fn commit(&mut self) -> Result<u64, PushError> {
        let flushed = self.file.flush().await;
        let file = self.file.finish().await?;
        if self.file.written() == 0 {
            return flushed.map(|()| self.committed);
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
        flushed.map(|()| end)
    }

    /// The session, still locked, and its committed offset, for the PUT that
    /// closes the session after this chunk.
    pub(super) fn into_session(self) -> (UploadId, SessionLock, u64) {
        (self.id, self.lock, self.committed)
    }
}

/// Writes a body to an upload file on blocking threads, in batches of
/// `BATCH` bytes. A frame is a slice of hyper's read buffer and keeps all of
/// that buffer alive, so no frame waits until frames add up to a batch: each
/// part of it is either copied into one reused buffer or written as it is, as
/// `write` describes. A body then holds at most a batch and the frame being
/// written, however its bytes arrive.
///
/// Each write first checks the reserve, so that a large body stops at it
/// (ADR 2, point 6). What reached the target before stays.
#[derive(Debug)]
pub(super) struct Batched<W> {
    /// `None` once `finish` took it, or a blocking task that had it was
    /// interrupted.
    target: Option<W>,
    path: PathBuf,
    space: Space,
    /// What is not written yet. Allocated at the first frame that is copied,
    /// with room for a batch, it moves to each blocking write and back.
    batch: Vec<u8>,
    /// What reached the target in full.
    written: u64,
}

impl<W: Write + Send + 'static> Batched<W> {
    pub(super) fn new(target: W, path: PathBuf, space: &Space) -> Self {
        Self {
            target: Some(target),
            path,
            space: space.clone(),
            batch: Vec::new(),
            written: 0,
        }
    }

    /// What is left of a frame is written as it is if it is at least a batch
    /// and the batch is empty. Otherwise it is copied, up to the room left in
    /// the batch, and the batch is written once it is full.
    pub(super) async fn write(&mut self, mut data: Bytes) -> Result<(), PushError> {
        while !data.is_empty() {
            if self.batch.is_empty() && data.len() >= BATCH {
                self.write_out(data).await?;
                return Ok(());
            }
            if self.batch.capacity() == 0 {
                self.batch.reserve_exact(BATCH);
            }
            let len = data.len().min(BATCH - self.batch.len());
            self.batch.extend_from_slice(&data.split_to(len));
            if self.batch.len() == BATCH {
                self.flush().await?;
            }
        }
        Ok(())
    }

    pub(super) fn written(&self) -> u64 {
        self.written
    }

    /// Writes what is left, frees the batch and gives the target back.
    pub(super) async fn finish(&mut self) -> Result<W, PushError> {
        self.flush().await?;
        self.batch = Vec::new();
        Ok(self.target.take().ok_or(Error::Interrupted)?)
    }

    /// A batch that is refused or fails to write is dropped, so that `finish`
    /// does not write it again after what may have reached the target.
    async fn flush(&mut self) -> Result<(), PushError> {
        if self.batch.is_empty() {
            return Ok(());
        }
        let batch = mem::take(&mut self.batch);
        let mut batch = self.write_out(batch).await?;
        batch.clear();
        self.batch = batch;
        Ok(())
    }

    /// Checks the reserve and writes `data` on a blocking thread, and gives
    /// `data` back.
    async fn write_out<D>(&mut self, data: D) -> Result<D, PushError>
    where
        D: AsRef<[u8]> + Send + 'static,
    {
        let mut target = self.target.take().ok_or(Error::Interrupted)?;
        let space = self.space.clone();
        let (target, data, written) = blocking(move || {
            let written = space.check().map(|()| target.write_all(data.as_ref()));
            (target, data, written)
        })
        .await?;
        self.target = Some(target);
        written?.map_err(Error::io("write", &self.path))?;
        self.written += data.as_ref().len() as u64;
        Ok(data)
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

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::reference::{Digest, Reference};
    use crate::storage::{DataDir, Reserve};

    /// Keeps what it is given, and the size of each write.
    #[derive(Debug, Default)]
    struct Writes {
        data: Vec<u8>,
        sizes: Vec<usize>,
        fail: bool,
    }

    impl Write for Writes {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            if self.fail {
                return Err(io::ErrorKind::StorageFull.into());
            }
            self.data.extend_from_slice(data);
            self.sizes.push(data.len());
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// With a reserve of zero, which turns the check off.
    fn unchecked(target: Writes) -> Batched<Writes> {
        let space = Space::new(Path::new(""), Reserve::Bytes(0));
        Batched::new(target, PathBuf::new(), &space)
    }

    /// A byte, a frame that fills the batch and leaves a byte over, a frame
    /// that fills it and leaves more than a batch over, and the rest.
    #[tokio::test]
    async fn writes_full_batches_and_large_frames_as_they_are() {
        let content: Vec<u8> = (0..=u8::MAX).cycle().take(4 * BATCH).collect();
        let mut batched = unchecked(Writes::default());
        for frame in [
            0..1,
            1..BATCH + 1,
            BATCH + 1..3 * BATCH + 1,
            3 * BATCH + 1..4 * BATCH,
        ] {
            let frame = Bytes::copy_from_slice(&content[frame]);
            batched.write(frame).await.expect("write a frame");
        }
        let writes = batched.finish().await.expect("finish");
        assert_eq!(batched.batch.capacity(), 0);
        assert!(writes.data == content);
        assert_eq!(writes.sizes, [BATCH, BATCH, BATCH + 1, BATCH - 1]);
        assert_eq!(batched.written(), content.len() as u64);
    }

    /// The last batch, refused at the commit, is dropped, and the batch
    /// before it committed all the same.
    #[tokio::test]
    async fn commits_what_was_written_before_a_last_batch_that_is_refused() {
        let dir = tempfile::tempdir().expect("create a data directory");
        let data_dir =
            DataDir::open(dir.path(), Reserve::Bytes(0)).expect("open the data directory");
        let store = data_dir.store();
        let name = Name::parse("a").expect("a name");
        let id = store.start_upload(&name).await.expect("start an upload");
        let mut chunk = store
            .append_upload(&name, &id, None)
            .await
            .expect("open the session");
        chunk
            .write(Bytes::from(vec![0; BATCH]))
            .await
            .expect("write a batch");
        chunk
            .write(Bytes::from_static(b"0"))
            .await
            .expect("copy a byte");
        chunk.file.space = Space::new(dir.path(), Reserve::Bytes(u64::MAX));
        assert!(matches!(chunk.commit().await, Err(PushError::BelowReserve)));
        drop(chunk);
        let offset = store
            .upload_offset(&name, &id)
            .await
            .expect("read the offset");
        assert_eq!(offset, Some(BATCH as u64));
    }

    /// Blob and manifest bodies are checked before each batch too.
    #[tokio::test]
    async fn refuses_a_batch_of_a_blob_or_a_manifest_below_the_reserve() {
        let dir = tempfile::tempdir().expect("create a data directory");
        let data_dir =
            DataDir::open(dir.path(), Reserve::Bytes(u64::MAX)).expect("open the data directory");
        let store = data_dir.store();
        let name = Name::parse("a").expect("a name");
        let digest = Digest::sha256(b"");
        let batch = Bytes::from(vec![0; BATCH]);
        let mut blob = store.upload(&name, &digest).await.expect("start a blob");
        let written = blob.write(batch.clone()).await;
        assert!(matches!(written, Err(PushError::BelowReserve)));
        let reference = Reference::Digest(digest);
        let mut manifest = store
            .start_manifest_push(&reference, BATCH as u64)
            .await
            .expect("start a manifest");
        let written = manifest.write(batch).await;
        assert!(matches!(written, Err(PushError::BelowReserve)));
    }

    #[tokio::test]
    async fn drops_a_batch_that_fails_to_write() {
        let failing = Writes {
            fail: true,
            ..Writes::default()
        };
        let mut batched = unchecked(failing);
        let frame = Bytes::from(vec![0; BATCH]);
        batched.write(frame.slice(..1)).await.expect("copy a frame");
        assert!(batched.write(frame).await.is_err());
        // The target still fails, so `finish` succeeds only if it writes
        // nothing.
        assert!(batched.finish().await.is_ok());
        assert_eq!(batched.written(), 0);
    }
}
