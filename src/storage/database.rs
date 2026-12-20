//! `kuramoci.db`, ADR 1, points 1 and 5.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use super::{Error, blocking, unpoisoned};

/// Kept in `PRAGMA user_version`. May still change until the first release,
/// after that a change needs a migration.
const SCHEMA_VERSION: i64 = 1;

/// Each has a page cache of its own. Not measured yet: reads look rows up by
/// key, so a few connections should serve many requests.
const READERS: usize = 4;

/// How handlers query the database.
///
/// A SQLite call blocks its thread, so each one runs on tokio's blocking
/// threads, not on a worker that serves connections. Writes take turns on one
/// connection behind an async mutex: SQLite runs one write transaction at a
/// time anyway, and a writer waiting for the mutex holds no thread, where
/// SQLite's busy handler would sleep and retry on one. Reads have connections
/// of their own, so that in WAL mode they wait neither for writes nor for the
/// fsync of a commit (ADR 2, point 5). Callers pass a closure that runs on
/// the connection, and keep network I/O out of it (ADR 1, point 1).
#[derive(Debug)]
pub struct Database {
    path: PathBuf,
    writer: Arc<AsyncMutex<Connection>>,
    idle_readers: Arc<Mutex<Vec<Connection>>>,
    readers: Arc<Semaphore>,
}

impl Database {
    pub fn new(path: PathBuf, writer: Connection) -> Self {
        Self {
            path,
            writer: Arc::new(AsyncMutex::new(writer)),
            idle_readers: Arc::default(),
            readers: Arc::new(Semaphore::new(READERS)),
        }
    }

    pub async fn read<T: Send + 'static>(
        &self,
        query: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        // The semaphore is never closed.
        let permit = Arc::clone(&self.readers)
            .acquire_owned()
            .await
            .map_err(|_| Error::Interrupted)?;
        let path = self.path.clone();
        let idle = Arc::clone(&self.idle_readers);
        let result = blocking(move || {
            let popped = unpoisoned(&idle).pop();
            let mut connection = match popped {
                Some(connection) => connection,
                None => open_reader(&path)?,
            };
            let result = query(&mut connection);
            unpoisoned(&idle).push(connection);
            drop(permit);
            result
        })
        .await?;
        result.map_err(Error::database(&self.path))
    }

    pub async fn write<T: Send + 'static>(
        &self,
        transaction: impl FnOnce(&mut Connection) -> rusqlite::Result<T> + Send + 'static,
    ) -> Result<T, Error> {
        let mut connection = Arc::clone(&self.writer).lock_owned().await;
        blocking(move || transaction(&mut connection))
            .await?
            .map_err(Error::database(&self.path))
    }
}

fn open_reader(path: &Path) -> rusqlite::Result<Connection> {
    let connection = Connection::open(path)?;
    configure(&connection)?;
    connection.pragma_update(None, "query_only", true)?;
    Ok(connection)
}

pub fn open(path: &Path) -> Result<Connection, Error> {
    let mut connection = Connection::open(path).map_err(Error::database(path))?;
    // Read before anything writes: a newer database stays as it is.
    let version: i64 = connection
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(Error::database(path))?;
    if version > SCHEMA_VERSION {
        return Err(Error::NewerSchema {
            path: path.to_owned(),
            version,
        });
    }
    let journal_mode: String = connection
        .query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))
        .map_err(Error::database(path))?;
    if journal_mode != "wal" {
        return Err(Error::NoWal {
            path: path.to_owned(),
            journal_mode,
        });
    }
    configure(&connection).map_err(Error::database(path))?;
    if version == 0 {
        create_schema(&mut connection).map_err(Error::database(path))?;
    }
    Ok(connection)
}

/// Every connection needs these: SQLite does not keep them in the database.
fn configure(connection: &Connection) -> rusqlite::Result<()> {
    // NORMAL can roll back the last commits after a power failure.
    connection.pragma_update(None, "synchronous", "FULL")?;
    // In KiB if negative. It is SQLite's default, set so that it stays fixed.
    connection.pragma_update(None, "cache_size", -2000)?;
    connection.pragma_update(None, "foreign_keys", true)
}

fn create_schema(connection: &mut Connection) -> rusqlite::Result<()> {
    let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    transaction.execute_batch(include_str!("schema.sql"))?;
    transaction.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    transaction.commit()
}

pub fn new_id(connection: &Connection) -> rusqlite::Result<String> {
    connection.query_row(
        "INSERT OR REPLACE INTO data_directory (only, id)
         VALUES (1, lower(hex(randomblob(16)))) RETURNING id",
        [],
        |row| row.get(0),
    )
}

pub fn id(connection: &Connection) -> rusqlite::Result<Option<String>> {
    connection
        .query_row("SELECT id FROM data_directory", [], |row| row.get(0))
        .optional()
}
