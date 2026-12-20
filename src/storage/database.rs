//! `kuramoci.db`, ADR 1, points 1 and 5.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use super::Error;

/// Kept in `PRAGMA user_version`. May still change until the first release,
/// after that a change needs a migration.
const SCHEMA_VERSION: i64 = 1;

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
