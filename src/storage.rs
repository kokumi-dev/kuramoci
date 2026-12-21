//! The data directory, laid out as ADR 1 (`docs/adr/0001-storage.md`)
//! describes.

mod blobs;
mod database;
mod garbage;
mod locks;
mod manifests;
mod recovery;
mod referrers;
mod reserve;
mod tags;
mod uploads;

use std::convert::identity;
use std::error;
use std::fmt;
use std::fs::{self, DirBuilder, File, TryLockError};
use std::io::{self, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{self, Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::Connection;
use tokio::sync::Semaphore;

pub use blobs::{BlobDelete, BlobReader, BlobWriter};
use database::Database;
use garbage::RecentRoots;
use locks::Locks;
pub use manifests::{ManifestWriter, StoredManifest};
pub use referrers::ReferrerPage;
pub use reserve::Reserve;
use reserve::Space;
pub use uploads::Chunk;
use uploads::LastUse;

use crate::reference::{Digest, Name, UploadId};

const DATABASE: &str = "kuramoci.db";
const LOCK: &str = "lock";
const ID: &str = "id";
const ID_TEMPORARY: &str = "id.tmp";
const BLOBS: &str = "blobs";
const UPLOADS: &str = "uploads";

/// No other process can open the data directory until this value is dropped
/// or the process exits.
#[derive(Debug)]
pub struct DataDir {
    _lock: File,
    store: Store,
}

impl DataDir {
    pub fn open(path: &Path, reserve: Reserve) -> Result<Self, Error> {
        // The bundled SQLite reads a path that starts with `file:` as a URI.
        let path = &path::absolute(path).map_err(Error::io("resolve", path))?;
        create_dir(path)?;
        let lock = lock(path)?;
        // Asked before anything but the lock is created.
        let new = is_new(path)?;
        let database_path = path.join(DATABASE);
        let database = database::open(&database_path)?;
        // The database must not be lost if the ID survives a power failure.
        sync_dir(path)?;
        if new {
            write_id(path, &database)?;
        }
        create_dir(&path.join(BLOBS))?;
        create_dir(&path.join(UPLOADS))?;
        let foreign_database = if ids_match(path, &database)? {
            recovery::recover(path, &database)?;
            None
        } else {
            Some(database_path.clone())
        };
        let last_use = LastUse::load(&database).map_err(Error::database(&database_path))?;
        Ok(Self {
            _lock: lock,
            store: Store(Arc::new(Shared {
                dir: path.clone(),
                database: Database::new(database_path, database),
                foreign_database,
                publishing: Locks::default(),
                uploads: Locks::default(),
                last_use,
                recent: Arc::default(),
                manifests_in_memory: Semaphore::new(manifests::IN_MEMORY),
                space: Space::new(path, reserve),
            })),
        })
    }

    /// A new database is foreign too: only the first start writes the ID.
    pub fn foreign_database(&self) -> Option<&Path> {
        self.store.0.foreign_database.as_deref()
    }

    pub fn store(&self) -> Store {
        self.store.clone()
    }
}

/// The data directory as handlers use it.
#[derive(Debug, Clone)]
pub struct Store(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    dir: PathBuf,
    database: Database,
    /// The database's path, if it does not belong to `dir`.
    foreign_database: Option<PathBuf>,
    /// ADR 1, point 3.
    publishing: Locks<Digest>,
    uploads: Locks<UploadId>,
    last_use: LastUse,
    /// ADR 2, point 2. Shared with the closures that write rows, which
    /// record their roots in their transactions.
    recent: Arc<RecentRoots>,
    /// Manifest pushes whose content is in memory.
    manifests_in_memory: Semaphore,
    space: Space,
}

async fn blocking<T: Send + 'static>(
    task: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Error> {
    // A panic has been reported by the panic hook already.
    tokio::task::spawn_blocking(task)
        .await
        .map_err(|_| Error::Interrupted)
}

/// Nothing panics while Kuramoci's mutexes are locked, so what they guard is
/// intact.
fn unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn lock(path: &Path) -> Result<File, Error> {
    let path = path.join(LOCK);
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(Error::io("open", &path))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(Error::Locked(path)),
        Err(TryLockError::Error(err)) => Err(Error::io("lock", &path)(err)),
    }
}

/// Whether the directory holds nothing but what an interrupted first start can
/// leave behind.
fn is_new(path: &Path) -> Result<bool, Error> {
    for entry in fs::read_dir(path).map_err(Error::io("read", path))? {
        let name = entry.map_err(Error::io("read", path))?.file_name();
        let expected = name.to_str().is_some_and(|name| {
            // The root of an ext4 volume holds `lost+found`.
            matches!(name, LOCK | ID_TEMPORARY | "lost+found") || name.starts_with(DATABASE)
        });
        if !expected {
            return Ok(false);
        }
    }
    Ok(true)
}

fn write_id(dir: &Path, database: &Connection) -> Result<(), Error> {
    let id = database::new_id(database).map_err(Error::database(&dir.join(DATABASE)))?;
    let temporary = dir.join(ID_TEMPORARY);
    File::create(&temporary)
        .and_then(|mut file| {
            file.write_all(id.as_bytes())?;
            file.sync_all()
        })
        .map_err(Error::io("write", &temporary))?;
    let path = dir.join(ID);
    // So that the file is never there in part.
    fs::rename(&temporary, &path).map_err(Error::io("write", &path))?;
    sync_dir(dir)
}

fn ids_match(dir: &Path, database: &Connection) -> Result<bool, Error> {
    let path = dir.join(ID);
    let in_directory = match fs::read(&path) {
        Ok(id) => id,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(err) => return Err(Error::io("read", &path)(err)),
    };
    let in_database = database::id(database).map_err(Error::database(&dir.join(DATABASE)))?;
    Ok(in_database.is_some_and(|id| id.as_bytes() == in_directory))
}

/// Syncs the parent of each new directory, so that it survives a power failure.
fn create_dir(path: &Path) -> Result<(), Error> {
    // An absolute path without a parent is the root, which exists.
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    if path.is_dir() {
        return Ok(());
    }
    create_dir(parent)?;
    // Pushed images can be private.
    DirBuilder::new()
        .mode(0o700)
        .create(path)
        .map_err(Error::io("create", path))?;
    sync_dir(parent)
}

fn sync_dir(path: &Path) -> Result<(), Error> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(Error::io("sync", path))
}

/// A failure is only reported: the clean-up at the next start deletes the
/// file, since no row names it.
pub(super) async fn discard(path: PathBuf) {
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

/// The first push or mount to a repository creates it, as one that takes
/// pushes. One that exists keeps its kind.
fn create_repository(connection: &Connection, name: &Name) -> rusqlite::Result<()> {
    connection.execute(
        "INSERT INTO repositories (name, kind) VALUES (?1, 'pushed')
         ON CONFLICT (name) DO NOTHING",
        [name.as_str()],
    )?;
    Ok(())
}

#[derive(Debug)]
pub enum Error {
    Io {
        action: &'static str,
        path: PathBuf,
        source: io::Error,
    },
    Database {
        path: PathBuf,
        source: rusqlite::Error,
    },
    Locked(PathBuf),
    NewerSchema {
        path: PathBuf,
        version: i64,
    },
    NoWal {
        path: PathBuf,
        journal_mode: String,
    },
    /// A blocking task panicked, or the runtime stopped it.
    Interrupted,
    Random(getrandom::Error),
}

impl Error {
    fn io(action: &'static str, path: &Path) -> impl FnOnce(io::Error) -> Self {
        move |source| Self::Io {
            action,
            path: path.to_owned(),
            source,
        }
    }

    fn database(path: &Path) -> impl FnOnce(rusqlite::Error) -> Self {
        move |source| Self::Database {
            path: path.to_owned(),
            source,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io {
                action,
                path,
                source,
            } => write!(f, "cannot {action} {}: {source}", path.display()),
            Self::Database { path, source } => {
                write!(f, "cannot use the database {}: {source}", path.display())
            }
            Self::Locked(path) => write!(
                f,
                "{} is locked, another kuramoci uses this data directory",
                path.display()
            ),
            Self::NewerSchema { path, version } => write!(
                f,
                "{} has schema version {version}, written by a newer kuramoci",
                path.display()
            ),
            Self::NoWal { path, journal_mode } => write!(
                f,
                "{} cannot use WAL mode, SQLite left it in {journal_mode} mode",
                path.display()
            ),
            Self::Interrupted => write!(f, "a storage task was interrupted"),
            Self::Random(source) => write!(f, "cannot get random bytes: {source}"),
        }
    }
}

impl error::Error for Error {}

#[derive(Debug)]
pub enum PushError {
    DigestUnsupported,
    UploadUnknown,
    /// A chunk that does not start at the session's committed offset.
    OutOfOrder,
    DigestMismatch,
    ManifestInvalid,
    /// Larger than the 4 MiB that "Pushing Manifests" asks registries to
    /// accept, or a referrer whose descriptor does not fit in a page of the
    /// referrers list on its own.
    ManifestTooLarge,
    /// The repository lacks a blob that the manifest needs (ADR 1, point 4,
    /// and ADR 3, point 1).
    ManifestBlobUnknown,
    /// Free disk space is below the reserve (ADR 2, point 6).
    BelowReserve,
    Storage(Error),
}

impl From<Error> for PushError {
    fn from(err: Error) -> Self {
        Self::Storage(err)
    }
}
