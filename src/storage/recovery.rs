//! Recovery from a crash before Kuramoci serves, ADR 1, point 3.

use std::ffi::OsString;
use std::fs::{self, DirEntry, File};
use std::io;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Statement};

use super::{BLOBS, DATABASE, Error, UPLOADS};

/// Only for a directory whose database carries its ID. It must run before
/// anything adds files, whose rows come later.
pub fn recover(dir: &Path, database: &Connection) -> Result<(), Error> {
    let database_path = dir.join(DATABASE);
    recover_blobs(&dir.join(BLOBS), database, &database_path)?;
    recover_uploads(&dir.join(UPLOADS), database, &database_path)
}

fn recover_blobs(blobs: &Path, database: &Connection, database_path: &Path) -> Result<(), Error> {
    let mut exists = database
        .prepare("SELECT EXISTS (SELECT 1 FROM blobs WHERE digest = ?1)")
        .map_err(Error::database(database_path))?;
    for entry in entries(blobs)? {
        let entry = entry?;
        let path = entry.path();
        // Not followed if it is a symbolic link, which could lead out of the
        // data directory.
        if !entry
            .file_type()
            .map_err(Error::io("read", &path))?
            .is_dir()
        {
            delete_if_file(&entry)?;
            continue;
        }
        let algorithm = entry.file_name();
        for entry in entries(&path)? {
            let entry = entry?;
            // A name that is not UTF-8 is no digest, so no row names it.
            let digest = algorithm
                .to_str()
                .zip(entry.file_name().to_str())
                .map(|(algorithm, encoded)| format!("{algorithm}:{encoded}"));
            let named = match digest {
                Some(digest) => exists
                    .query_row([digest], |row| row.get(0))
                    .map_err(Error::database(database_path))?,
                None => false,
            };
            if !named {
                delete_if_file(&entry)?;
            }
        }
    }
    Ok(())
}

fn recover_uploads(
    uploads: &Path,
    database: &Connection,
    database_path: &Path,
) -> Result<(), Error> {
    let mut select = database
        .prepare("SELECT committed FROM uploads WHERE id = ?1")
        .map_err(Error::database(database_path))?;
    let mut update = database
        .prepare("UPDATE uploads SET committed = ?2 WHERE id = ?1")
        .map_err(Error::database(database_path))?;
    for entry in entries(uploads)? {
        let entry = entry?;
        let path = entry.path();
        let metadata = entry.metadata().map_err(Error::io("read", &path))?;
        // Kuramoci writes regular files only, and a symbolic link could lead
        // out of the data directory.
        if !metadata.is_file() {
            continue;
        }
        let row = upload(&mut select, entry.file_name()).map_err(Error::database(database_path))?;
        let Some((id, committed)) = row else {
            fs::remove_file(&path).map_err(Error::io("delete", &path))?;
            continue;
        };
        if metadata.len() > committed {
            File::options()
                .write(true)
                .open(&path)
                .and_then(|file| {
                    file.set_len(committed)?;
                    file.sync_all()
                })
                .map_err(Error::io("cut back", &path))?;
        } else if metadata.len() < committed {
            // After a 416, a client asks for the offset and resumes from there
            // ("Pushing a blob in chunks").
            update
                .execute((id, metadata.len()))
                .map_err(Error::database(database_path))?;
        }
    }
    delete_sessions_without_file(uploads, database, database_path)
}

/// A session's file becomes a blob before the commit that deletes its row, so
/// a crash or a failed commit in between leaves the row.
fn delete_sessions_without_file(
    uploads: &Path,
    database: &Connection,
    database_path: &Path,
) -> Result<(), Error> {
    let mut select = database
        .prepare("SELECT id FROM uploads")
        .map_err(Error::database(database_path))?;
    let mut without_file = Vec::new();
    for id in select
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(Error::database(database_path))?
    {
        let id = id.map_err(Error::database(database_path))?;
        let path = uploads.join(&id);
        match fs::symlink_metadata(&path) {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => without_file.push(id),
            Err(err) => return Err(Error::io("read", &path)(err)),
        }
    }
    let mut delete = database
        .prepare("DELETE FROM uploads WHERE id = ?1")
        .map_err(Error::database(database_path))?;
    for id in without_file {
        delete
            .execute([id])
            .map_err(Error::database(database_path))?;
    }
    Ok(())
}

/// A name that is not UTF-8 is no ID, so no row names it.
fn upload(select: &mut Statement<'_>, name: OsString) -> rusqlite::Result<Option<(String, u64)>> {
    let Ok(id) = name.into_string() else {
        return Ok(None);
    };
    let committed = select.query_row([&id], |row| row.get(0)).optional()?;
    Ok(committed.map(|committed| (id, committed)))
}

fn entries(dir: &Path) -> Result<impl Iterator<Item = Result<DirEntry, Error>>, Error> {
    let entries = fs::read_dir(dir).map_err(Error::io("read", dir))?;
    Ok(entries.map(move |entry| entry.map_err(Error::io("read", dir))))
}

/// Kuramoci writes regular files only, so anything else stays.
fn delete_if_file(entry: &DirEntry) -> Result<(), Error> {
    let path = entry.path();
    if entry
        .file_type()
        .map_err(Error::io("read", &path))?
        .is_file()
    {
        fs::remove_file(&path).map_err(Error::io("delete", &path))?;
    }
    Ok(())
}
