-- Schema version 1, ADR 1, point 1.

-- The ID that the data directory carries too, ADR 1, point 3.
CREATE TABLE data_directory (
    only INTEGER PRIMARY KEY CHECK (only = 1),
    id TEXT NOT NULL
) STRICT;

CREATE TABLE repositories (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL CHECK (kind IN ('pushed', 'cached'))
) STRICT;

CREATE TABLE blobs (
    repository_id INTEGER NOT NULL REFERENCES repositories,
    digest TEXT NOT NULL,
    size INTEGER NOT NULL CHECK (size >= 0),
    damaged INTEGER NOT NULL DEFAULT 0 CHECK (damaged IN (0, 1)),
    PRIMARY KEY (repository_id, digest)
) STRICT, WITHOUT ROWID;
CREATE INDEX blobs_by_digest ON blobs (digest);

-- A manifest with a subject also keeps the descriptor that lists it among the
-- referrers of the subject, so that a listing need not parse its content.
-- SQLite stores the columns of a row in the order declared here, and the part
-- of a row that does not fit in its page goes to a linked list of overflow
-- pages: a column stored there is reached only by reading through the pages
-- of the columns before it. Content comes last, so that a listing reads the
-- descriptors without reading through contents. In turn, a pull of a referrer
-- whose descriptor overflows reads through the descriptor for each chunk of
-- the content that it sends.
CREATE TABLE manifests (
    repository_id INTEGER NOT NULL REFERENCES repositories,
    digest TEXT NOT NULL,
    media_type TEXT NOT NULL,
    subject TEXT,
    artifact_type TEXT,
    descriptor BLOB,
    content BLOB NOT NULL,
    PRIMARY KEY (repository_id, digest),
    CHECK ((subject IS NULL) = (descriptor IS NULL))
) STRICT;
-- Referrers are listed in the order of their digests, all or by artifactType.
CREATE INDEX manifests_by_subject ON manifests (repository_id, subject, digest)
    WHERE subject IS NOT NULL;
CREATE INDEX manifests_by_subject_and_type
    ON manifests (repository_id, subject, artifact_type, digest)
    WHERE subject IS NOT NULL;

-- No foreign key on the target: a cached repository receives manifests before
-- their blobs (ADR 1, point 4), and an index may list manifests that its
-- repository lacks (ADR 3, point 2).
CREATE TABLE manifest_references (
    repository_id INTEGER NOT NULL,
    manifest TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('blob', 'manifest')),
    digest TEXT NOT NULL,
    PRIMARY KEY (repository_id, manifest, kind, digest),
    FOREIGN KEY (repository_id, manifest) REFERENCES manifests ON DELETE CASCADE
) STRICT, WITHOUT ROWID;
CREATE INDEX manifest_references_by_digest ON manifest_references (repository_id, digest);

CREATE TABLE tags (
    repository_id INTEGER NOT NULL,
    name TEXT NOT NULL,
    manifest TEXT NOT NULL,
    PRIMARY KEY (repository_id, name),
    FOREIGN KEY (repository_id, manifest) REFERENCES manifests
) STRICT, WITHOUT ROWID;
-- "Listing Tags" asks for case-insensitive order, but tags differ by case.
CREATE INDEX tags_in_order ON tags (repository_id, name COLLATE NOCASE, name);
CREATE INDEX tags_by_manifest ON tags (repository_id, manifest);

-- The repository is a name, so that an upload does not create one.
CREATE TABLE uploads (
    id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    committed INTEGER NOT NULL DEFAULT 0 CHECK (committed >= 0)
) STRICT, WITHOUT ROWID;
