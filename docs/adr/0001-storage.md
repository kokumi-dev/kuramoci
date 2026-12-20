# 1. Storage: metadata in SQLite, blobs in one shared directory

- Status: accepted
- Date: 2026-12-19
- Amended by: [ADR 3](0003-sparse-indexes.md), for the manifests an image
  index lists

## Context

Kuramoci promises that an acknowledged push survives power loss, that it finds
damaged content, and that it cleans up before the disk is full, with nobody on
site. Its storage decides whether it can keep these promises, and the on-disk
format is the part of Kuramoci that is hardest to change once sites run it.
Garbage collection builds on this record and is decided in
[ADR 2](0002-garbage-collection.md).

The [OCI Distribution Specification v1.1.1](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md)
requires:

- Content is found per repository. A `HEAD` or `GET` for a blob the repository
  does not hold returns 404, even if another repository holds it ("Checking if
  content exists in the registry"), and a blob can be mounted from another
  repository ("Mounting a blob from another repository").
- A client pushes the blobs first and the manifest last ("Push"). Nothing tells
  the registry whether or when a manifest will follow an upload. A registry may
  reject a manifest that references content it does not hold with
  `MANIFEST_BLOB_UNKNOWN`, but must accept one whose `subject` does not exist
  yet.
- Tags are listed in pages, in "lexical order (i.e. case-insensitive
  alphanumeric order)" ("Listing Tags"). Referrers are listed by subject digest
  and filtered by `artifactType` ("Listing Referrers").
- A chunked upload reports its offset and can be resumed ("Pushing a blob in
  chunks").

The sites add:

- Power can fail at any point, including between writing a blob and recording
  it.
- Nobody can repair the registry by hand.
- Disks are small, and images in different repositories share layers.
- Kuramoci caches images from an upstream registry and takes pushes. Some
  sites have no upstream registry at all. There, pushed content is the only
  copy.

## Decision

1. **Metadata lives in one SQLite database**, `kuramoci.db`, in WAL mode with
   `synchronous=FULL`, through `rusqlite` with the bundled SQLite. In WAL mode
   `NORMAL` keeps the database consistent but may roll back the last commits
   after a power failure ([PRAGMA synchronous](https://www.sqlite.org/pragma.html#pragma_synchronous)),
   which would lose acknowledged pushes. The database holds the repositories,
   each marked as taking pushes or caching an upstream registry, their tags,
   manifests with their bytes, the blobs each repository holds, the references
   of each manifest, the subject and `artifactType` of each referrer, and
   upload sessions. Pushing a manifest is one transaction.
   - The page cache has a fixed size (`cache_size`), and queries never load all
     digests at once.
   - No transaction stays open during network I/O. A pull looks up its rows,
     opens the file and ends the transaction before it streams; the open file
     survives its deletion. A reader that stays open keeps a checkpoint from
     resetting the WAL ([WAL](https://www.sqlite.org/wal.html), "Checkpoint
     starvation"), so this rule is what bounds the WAL.
2. **Blob contents are files** in one directory shared by all repositories,
   named as in an OCI image layout: `blobs/<alg>/<encoded>` (Image Spec, "Image
   Layout", "Blobs"). Only the naming follows the layout: there is no
   `index.json`, and other tools cannot read the directory as a layout. A
   repository holds a blob when the database says so. A mount inserts its row
   only if a row of the source repository still exists, in the same statement.
   Uploads in progress are files in `uploads/`.
3. **Files exist before the rows that name them, and outlive them.**
   - To add a blob, Kuramoci writes the upload file, fsyncs it, checks its
     digest, renames it into `blobs/`, fsyncs every directory the rename
     changed or created, and then commits the row. It answers `201 Created`
     only after the commit.
   - A chunk is acknowledged only after it is fsynced and the session's new
     offset is committed. When a request breaks off, the data received so far
     is fsynced and its offset committed, so that the client can ask for the
     offset and resume. Downloads from an upstream registry resume the same
     way. On start, each upload file is cut back to its committed offset.
   - To remove a blob, Kuramoci commits the removal of the row, then deletes
     the file.
   - Publishing a blob file, from the rename to the commit, holds a lock for
     its digest, and so does every deletion of a blob file. One process owns
     the data directory, enforced by an exclusive lock on a file in it, so an
     in-process lock is enough.
   - If a step fails while Kuramoci runs, it deletes the file at once unless a
     row names it, holding the digest lock, and answers with an error.
   - A crash can therefore leave a file without a row, but not a row without a
     file. On start, before it serves, collects garbage or fetches from
     upstream, Kuramoci deletes the files in `blobs/` and `uploads/` that no
     row names. It does so only if the database and the data directory carry
     the same random ID, written to both when the directory is created. A
     missing, new or foreign database never deletes blobs.
   - A blob file found missing or damaged marks its row as damaged, after a
     check under the digest lock: a reader on an older snapshot can see a row
     whose file was just removed. A damaged blob counts as absent for `HEAD`,
     `GET`, mounts and point 4, so that clients upload it again, and garbage
     collection treats it like any other blob. Cached content is fetched
     again; pushed content is replaced by the next push.
4. **A pushed manifest is accepted only if its repository holds everything it
   references**, except its `subject` and non-distributable layers, which are
   recognised by their media type, not by `urls` (Image Spec, "Non-Distributable
   Layers"). Otherwise the push fails with `MANIFEST_BLOB_UNKNOWN`. The check
   runs in the transaction that stores the manifest.
   - This is stricter than the specification, which allows rejecting only
     content the registry does not hold at all. The client got a 404 for the
     blob in this repository, so it should have uploaded or mounted it.
   - A cached repository receives manifests before their blobs. A blob it does
     not hold yet is fetched from upstream instead of answering 404.
5. **The database records its schema version** in `PRAGMA user_version`. A
   newer Kuramoci copies the database with `VACUUM INTO` and then migrates it
   in one transaction on start, so that the previous release can be restored
   with the copy. An older one refuses to start.

## Alternatives

- **Metadata as files**, such as a file per tag and per repository link, or an
  OCI image layout with an `index.json` per repository. This needs no
  dependency, the state can be read with `ls` and `cat`, and other tools can
  read image layouts. But a push changes several files, and files cannot change
  together. Each crash point leaves a state that a repair pass has to find and
  fix, and a file rewritten in place can be left empty by a power failure or a
  full disk. Garbage collection would need a lock that stops pushes, and the
  tag and referrer listings would need indexes kept in step by hand.
- **An embedded key-value store, such as redb.** It is written in Rust, so the
  static build would stay free of C, adds about half as much to the binary,
  and checksums every page. But as of redb 5.0 its crash fuzzing injects I/O
  errors with `fsync` as a no-op, so it does not test the loss of
  unsynchronised writes that a power failure causes. SQLite's crash tests do
  exactly that ([How SQLite Is Tested](https://www.sqlite.org/testing.html),
  "Crash testing"). The tag and referrer listings would also need index tables
  built by hand, and no standard tool could inspect the database at a site.
- **A database server**, such as PostgreSQL: a second service to run and repair
  at every site, against starting without a config file.
- **Blobs per repository**: a layer is stored once per repository that holds
  it, on small disks. Avoiding that takes hardlinks and an index of them, which
  brings back shared state.

## Consequences

- Kuramoci links C code into its static binary, which grows by about 1–2 MB,
  measured once with a static musl test build. The image build has to compile
  SQLite for each target platform, which the change that adds `rusqlite` shows.
- Pushing an image is not one transaction. Blobs uploaded before a failed
  manifest push stay until garbage collection removes them.
- An acknowledged blob costs at least three fsyncs, of the file, the directory
  and the database. A throughput target has to be measured with them.
- The database is the only copy of tags, manifests and repository membership.
  Blob files can be checked against their digests, but tags cannot be rebuilt
  from them. How the database is protected, for example by copies made with
  SQLite's backup API, is decided with the integrity checks.
- A site can be inspected with the `sqlite3` tool.
- "An acknowledged push survives power loss" stays a goal until a test shows
  it. Killing the process is not enough: the test has to lose unsynchronised
  writes, as a power failure does. The guarantee also assumes that the storage
  device honours flushes; one that does not can lose acknowledged pushes
  whatever Kuramoci does.

## Not decided here

- When and how stored content is verified, and how damaged content is fetched
  again.
