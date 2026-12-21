use std::fs;
use std::io;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::PathBuf;
use std::process::Output;

use rusqlite::Connection;
use tempfile::TempDir;

use crate::support::{self, Kuramoci};

const DATABASE: &str = "kuramoci.db";
const WAL: &str = "kuramoci.db-wal";

/// A data directory that outlives the `kuramoci` processes that use it.
struct Data(TempDir);

impl Data {
    fn new() -> Self {
        Self(tempfile::tempdir().expect("create a data directory"))
    }

    fn path(&self, file: &str) -> PathBuf {
        self.0.path().join(file)
    }

    fn start(&self) -> Kuramoci {
        Kuramoci::start_in(self.0.path(), &[])
    }

    /// Starts `kuramoci`, which cleans up before it listens, and kills it.
    fn restart(&self) {
        drop(self.start());
    }

    fn write(&self, file: &str) {
        let path = self.path(file);
        fs::create_dir_all(path.parent().expect("a parent")).expect("create a directory");
        fs::write(path, "content").expect("write a file");
    }

    fn exists(&self, file: &str) -> bool {
        self.path(file).exists()
    }

    fn database(&self) -> Connection {
        Connection::open(self.path(DATABASE)).expect("open the database")
    }

    /// Its WAL and shared memory files remain if the process was killed with
    /// the database open.
    fn remove_database(&self) {
        fs::remove_file(self.path(DATABASE)).expect("remove the database");
        for file in [WAL, "kuramoci.db-shm"] {
            ignore_missing(fs::remove_file(self.path(file)));
        }
    }

    fn copy_database_from(&self, other: &Data) {
        self.remove_database();
        fs::copy(other.path(DATABASE), self.path(DATABASE)).expect("copy the database");
        ignore_missing(fs::copy(other.path(WAL), self.path(WAL)));
    }
}

fn ignore_missing<T>(result: io::Result<T>) {
    if let Err(err) = result {
        assert_eq!(err.kind(), io::ErrorKind::NotFound, "{err}");
    }
}

fn refused(data: &Data) -> Output {
    let output = support::command()
        .arg("--data-dir")
        .arg(data.0.path())
        .output()
        .expect("run kuramoci");
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(output.stdout, b"", "listened");
    output
}

/// Files without a row, as a crash leaves them.
const ORPHANS: [&str; 3] = ["blobs/sha256/orphan", "blobs/orphan", "uploads/orphan"];

/// Shows that the database carries the ID of the directory.
fn assert_deletes_orphans(data: &Data) {
    for file in ORPHANS {
        data.write(file);
    }
    data.restart();
    for file in ORPHANS {
        assert!(!data.exists(file), "{file} kept");
    }
}

/// Restarts twice, so that a first start cannot make the database look like
/// the one that belongs to the directory.
fn assert_deletes_nothing(data: &Data) {
    for file in ORPHANS {
        data.write(file);
    }
    data.restart();
    data.restart();
    for file in ORPHANS {
        assert!(data.exists(file), "{file} deleted");
    }
}

#[test]
fn creates_the_data_directory() {
    let data = Data::new();
    let path = data.path("missing/data");
    drop(Kuramoci::start_in(&path, &[]));
    for file in ["kuramoci.db", "id", "lock", "blobs", "uploads"] {
        assert!(path.join(file).exists(), "{file}");
    }
    for dir in ["missing", "missing/data", "missing/data/blobs"] {
        let mode = fs::metadata(data.path(dir))
            .expect("read metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o700, "{dir}");
    }
    let database = Connection::open(path.join(DATABASE)).expect("open the database");
    let pragma = |name| {
        database
            .pragma_query_value(None, name, |row| row.get::<_, rusqlite::types::Value>(0))
            .expect("read a pragma")
    };
    assert_eq!(pragma("user_version"), 1.into());
    assert_eq!(pragma("journal_mode"), "wal".to_owned().into());
}

/// SQLite reads a file name that starts with `file:` as a URI, unless told
/// otherwise.
#[test]
fn keeps_the_database_in_the_data_directory_whatever_its_name() {
    let cwd = Data::new();
    let mut command = support::command();
    command
        .current_dir(cwd.0.path())
        .args(["--data-dir", "file:data#"]);
    drop(Kuramoci::spawn(command));
    assert!(cwd.exists("file:data#/kuramoci.db"));
}

#[test]
fn a_data_directory_in_use_exits_with_status_1() {
    let data = Data::new();
    let running = data.start();
    let output = refused(&data);
    assert!(String::from_utf8_lossy(&output.stderr).contains("another kuramoci"));
    // The kernel releases the lock of a killed process.
    drop(running);
    data.restart();
}

#[test]
fn deletes_the_files_that_no_row_names() {
    let data = Data::new();
    data.restart();
    data.database()
        .execute_batch(
            "INSERT INTO repositories (id, name, kind) VALUES (1, 'a', 'pushed');
             INSERT INTO blobs (repository_id, digest, size) VALUES (1, 'sha256:kept', 7);
             INSERT INTO uploads (id, repository, committed) VALUES ('kept', 'a', 7);",
        )
        .expect("insert rows");
    let named = ["blobs/sha256/kept", "uploads/kept"];
    // A row names a file under its own algorithm only.
    let other_algorithm = "blobs/sha512/kept";
    for file in named.into_iter().chain(ORPHANS).chain([other_algorithm]) {
        data.write(file);
    }

    data.restart();

    for file in named {
        assert!(data.exists(file), "{file} deleted");
    }
    for file in ORPHANS.into_iter().chain([other_algorithm]) {
        assert!(!data.exists(file), "{file} kept");
    }
}

#[test]
fn cuts_uploads_and_offsets_back_to_the_shorter_length() {
    let data = Data::new();
    data.restart();
    data.database()
        .execute_batch(
            "INSERT INTO uploads (id, repository, committed)
             VALUES ('longer', 'a', 3), ('shorter', 'a', 10), ('equal', 'a', 7);",
        )
        .expect("insert rows");
    for upload in ["longer", "shorter", "equal"] {
        data.write(&format!("uploads/{upload}"));
    }

    data.restart();

    for (upload, content) in [
        ("longer", "con"),
        ("shorter", "content"),
        ("equal", "content"),
    ] {
        let path = data.path(&format!("uploads/{upload}"));
        assert_eq!(fs::read_to_string(path).expect("read an upload"), content);
    }
    let database = data.database();
    let mut offsets = database
        .prepare("SELECT id, committed FROM uploads ORDER BY id")
        .expect("prepare a query");
    let offsets: Vec<(String, i64)> = offsets
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("query the offsets")
        .collect::<Result<_, _>>()
        .expect("read the offsets");
    let expected =
        [("equal", 7), ("longer", 3), ("shorter", 7)].map(|(id, offset)| (id.into(), offset));
    assert_eq!(offsets, expected);
}

/// A crash or a failed commit after a session's file became a blob leaves the
/// session's row without a file.
#[test]
fn deletes_the_sessions_whose_file_is_gone() {
    let data = Data::new();
    data.restart();
    data.database()
        .execute(
            "INSERT INTO uploads (id, repository) VALUES ('kept', 'a'), ('gone', 'a')",
            [],
        )
        .expect("insert rows");
    data.write("uploads/kept");

    data.restart();

    let sessions: Vec<String> = data
        .database()
        .prepare("SELECT id FROM uploads")
        .and_then(|mut select| select.query_map([], |row| row.get(0))?.collect())
        .expect("read the sessions");
    assert_eq!(sessions, ["kept"]);
}

/// A symbolic link could lead the clean-up out of the data directory.
#[test]
fn keeps_what_is_not_a_regular_file() {
    let data = Data::new();
    let outside = Data::new();
    data.restart();
    data.database()
        .execute(
            "INSERT INTO uploads (id, repository) VALUES ('link', 'a')",
            [],
        )
        .expect("insert a row");
    outside.write("algorithm/blob");
    outside.write("upload");
    symlink(outside.path("algorithm"), data.path("blobs/sha256")).expect("link a directory");
    symlink(outside.path("upload"), data.path("uploads/link")).expect("link a file");
    data.write("uploads/directory/file");

    data.restart();

    assert!(outside.exists("algorithm/blob"));
    assert_eq!(
        fs::read_to_string(outside.path("upload")).expect("read"),
        "content"
    );
    for file in ["blobs/sha256", "uploads/link", "uploads/directory/file"] {
        assert!(data.path(file).symlink_metadata().is_ok(), "{file} deleted");
    }
}

#[test]
fn a_deleted_database_deletes_nothing() {
    let data = Data::new();
    data.restart();
    data.remove_database();
    assert_deletes_nothing(&data);
}

#[test]
fn a_foreign_database_deletes_nothing() {
    let data = Data::new();
    let other = Data::new();
    data.restart();
    other.restart();
    data.copy_database_from(&other);
    assert_deletes_nothing(&data);
}

/// A blob delete with a foreign database removes the row, but keeps the file,
/// which a row of the directory's own database may name (ADR 1, point 3), as
/// here, where the blob was pushed before the database was replaced.
#[test]
fn a_foreign_database_deletes_no_blob_file() {
    let data = Data::new();
    let other = Data::new();
    let content = b"named by the directory's own database";
    let digest = support::push_blob(&data.start(), "a", content);
    other.restart();
    data.copy_database_from(&other);
    let kuramoci = data.start();
    support::push_blob(&kuramoci, "a", content);
    let path = format!("/v2/a/blobs/{digest}");
    support::assert_accepted(&support::delete(&kuramoci, &path));
    support::assert_unknown(&kuramoci, &path, support::BLOB_UNKNOWN);
    assert!(support::blob_file(data.0.path(), &digest).exists());
}

#[test]
fn a_directory_that_was_not_empty_gets_no_id() {
    let data = Data::new();
    data.write("blobs/sha256/from-before");
    assert_deletes_nothing(&data);
    assert!(data.exists("blobs/sha256/from-before"));
    assert!(!data.exists("id"));
}

/// An empty volume may hold `lost+found`, and a first start may be cut short
/// after it created the database.
#[test]
fn a_new_directory_gets_an_id() {
    let data = Data::new();
    fs::create_dir(data.path("lost+found")).expect("create lost+found");
    data.restart();
    assert_deletes_orphans(&data);

    // As if the first start had been cut short before it wrote the ID.
    fs::remove_file(data.path("id")).expect("remove the ID");
    for dir in ["blobs", "uploads"] {
        fs::remove_dir_all(data.path(dir)).expect("remove a directory");
    }
    data.write("id.tmp");
    data.restart();
    assert_deletes_orphans(&data);
}

#[test]
fn a_newer_database_exits_with_status_1() {
    let data = Data::new();
    data.restart();
    data.database()
        .pragma_update(None, "user_version", 2)
        .expect("set the schema version");
    data.write("uploads/orphan");
    let output = refused(&data);
    assert!(String::from_utf8_lossy(&output.stderr).contains("newer kuramoci"));
    assert!(data.exists("uploads/orphan"));
}
