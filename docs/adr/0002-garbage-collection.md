# 2. Garbage collection while Kuramoci serves

- Status: accepted
- Date: 2026-12-19

## Context

[ADR 1](0001-storage.md) stores metadata in SQLite and blob contents as files.
Its rows say what each repository holds, its files exist before the rows that
name them and outlive them, and a pushed manifest is accepted only if its
repository holds everything it references (ADR 1, point 4).

Garbage collection removes what is no longer needed:

- Nobody can stop the registry for garbage collection, so it has to run while
  pushes and pulls go on.
- A push is a series of requests. Between a blob upload and the manifest that
  references it, the blob is referenced by nothing, and a multi-platform push
  sends its platform manifests untagged before the index. Nothing tells the
  registry how long that takes.
- The wall clock may be wrong, or jump.
- Disks are small. On a site without an upstream registry, pushed content is
  the only copy.

## Decision

1. **Garbage collection removes the manifests and blobs that no root
   reaches.** Roots are tags, blobs and manifests a repository received,
   mounted or confirmed with a `HEAD` less than a grace period ago, and content
   held by a bundle that is being pushed. Which other manifests are roots, such
   as older untagged manifests and referrers, is part of the retention policy,
   not of this record.
2. **Recent roots are kept in memory** and timed with the monotonic clock, so a
   `HEAD` writes nothing and the wall clock does not matter. Garbage collection
   deletes nothing for one grace period after start, so a restart loses no
   protection. A bundle is held in the database, since it can outlast a
   restart.
3. **Removals are conditional deletes in short `BEGIN IMMEDIATE`
   transactions.** Each delete checks again that no root reaches the row, so
   nothing is removed on a decision taken from an earlier snapshot. SQLite runs
   one write transaction at a time, so a manifest push commits either before a
   removal, which then finds its blobs reachable, or after it, and then fails
   the check in ADR 1, point 4. No pushed image is lost. The grace period only
   keeps pushes from failing.
4. **A blob file is deleted after its last row**, under the digest lock that
   publishing also holds (ADR 1, point 3), and only after a check that no row
   names it.
5. **Pulls do not wait for garbage collection**, because readers in WAL mode do
   not wait for writers.
6. **Only cached repositories give up content to free disk space.** Pushed
   content is removed only when no root reaches it. Pushes are rejected once
   free space falls below a reserve, because removing rows writes to the WAL,
   and on a full disk garbage collection could free nothing.

## Alternatives

- **Garbage collection with the registry stopped or read-only.** It cannot race
  with pushes, but pushes fail for the whole run, and nobody on site can choose
  a time for it.
- **Grace periods as timestamps in the database.** They would survive a
  restart without a pause, but every `HEAD` that refreshes one would be a write
  with an fsync, and a jump of the wall clock would end all of them at once.

## Consequences

- After a start, garbage collection frees no space for one grace period.
- The grace period has to outlast the slowest push of a single image. A push
  that takes longer fails with `MANIFEST_BLOB_UNKNOWN` and has to be retried.

## Not decided here

- The retention policy: which untagged manifests and referrers are kept, and
  what is evicted first when the disk runs low.
- How a bundle of images is pushed and published at once, as an extension or
  an import command, and how it holds its content until then.
- Which deletes Kuramoci supports. The specification allows refusing them with
  405, and a blob delete must not break ADR 1, point 4.
