-- EpochFS canonical SQLite WAL schema (contract_zone, M1+).
-- All DDL statements are idempotent so repeated bootstrap calls are safe.

CREATE TABLE IF NOT EXISTS meta_kv (
    key           TEXT PRIMARY KEY,
    value         TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cas_objects (
    blob_hash     TEXT PRIMARY KEY,
    raw_size      INTEGER NOT NULL CHECK (raw_size >= 0),
    stored_size   INTEGER NOT NULL CHECK (stored_size >= 0),
    compression   TEXT NOT NULL CHECK (compression IN ('none', 'zstd')),
    created_at_ms INTEGER NOT NULL,
    ref_count     INTEGER NOT NULL DEFAULT 0 CHECK (ref_count >= 0)
);

CREATE TABLE IF NOT EXISTS epochs (
    epoch_id        INTEGER PRIMARY KEY,
    parent_epoch_id INTEGER NULL REFERENCES epochs(epoch_id),
    kind            TEXT NOT NULL CHECK (kind IN ('MANUAL_CHECKPOINT', 'MICRO_BURST', 'RESTORE', 'FORK')),
    status          TEXT NOT NULL CHECK (status IN ('PENDING', 'COMMITTED', 'ABORTED')),
    summary         TEXT NOT NULL DEFAULT '',
    principal_id    TEXT NOT NULL,
    created_at_ms   INTEGER NOT NULL,
    committed_at_ms INTEGER NULL
);

CREATE INDEX IF NOT EXISTS idx_epochs_parent
    ON epochs(parent_epoch_id);

CREATE INDEX IF NOT EXISTS idx_epochs_status_created
    ON epochs(status, created_at_ms);

CREATE TABLE IF NOT EXISTS epoch_tree_entries (
    epoch_id       INTEGER NOT NULL REFERENCES epochs(epoch_id) ON DELETE CASCADE,
    rel_path       TEXT NOT NULL,
    entry_kind     TEXT NOT NULL CHECK (entry_kind IN ('FILE', 'DIR', 'SYMLINK', 'TOMBSTONE', 'UNVERSIONED_DERIVED')),
    mode           INTEGER NOT NULL,
    size           INTEGER NOT NULL CHECK (size >= 0),
    mtime_ns       INTEGER NOT NULL,
    blob_hash      TEXT NULL REFERENCES cas_objects(blob_hash),
    symlink_target TEXT NULL,
    is_sensitive   INTEGER NOT NULL DEFAULT 0 CHECK (is_sensitive IN (0, 1)),
    PRIMARY KEY (epoch_id, rel_path)
);

CREATE INDEX IF NOT EXISTS idx_epoch_tree_rel_path
    ON epoch_tree_entries(rel_path, epoch_id);

-- H-01 exact contract:
-- 1. OpenFileContext never caches blob_hash; ReadSetEntry records actual bytes returned on read().
-- 2. During Dirty-Burst Window, read_at_epoch may be NULL (never pinned to stale committed EpochID).
-- 3. When concurrent windows or unverified mmap prevent hash confirmation, hash_verified = 0 and blob_hash may be NULL.
CREATE TABLE IF NOT EXISTS read_set_entries (
    entry_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id     TEXT NOT NULL,
    principal_id   TEXT NOT NULL,
    pid            INTEGER NOT NULL,
    rel_path       TEXT NOT NULL,
    read_at_epoch  INTEGER NULL REFERENCES epochs(epoch_id),
    blob_hash      TEXT NULL,
    hash_verified  INTEGER NOT NULL DEFAULT 1 CHECK (hash_verified IN (0, 1)),
    byte_offset    INTEGER NOT NULL CHECK (byte_offset >= 0),
    byte_len       INTEGER NOT NULL CHECK (byte_len >= 0),
    recorded_at_ms INTEGER NOT NULL,
    CHECK (hash_verified = 0 OR blob_hash IS NOT NULL)
);

CREATE INDEX IF NOT EXISTS idx_read_set_session_path
    ON read_set_entries(session_id, rel_path);

CREATE INDEX IF NOT EXISTS idx_read_set_path_hash
    ON read_set_entries(rel_path, blob_hash);

-- H-02 exact contract:
-- KnowledgeArtifact invalidation (VALID -> STALE) must execute inside the same SQLite WAL
-- transaction before COMMIT when an epoch changes dependent file contents.
CREATE TABLE IF NOT EXISTS knowledge_artifacts (
    artifact_id          TEXT PRIMARY KEY,
    title                TEXT NOT NULL,
    status               TEXT NOT NULL CHECK (status IN ('VALID', 'STALE')),
    created_at_epoch     INTEGER NOT NULL REFERENCES epochs(epoch_id),
    invalidated_at_epoch INTEGER NULL REFERENCES epochs(epoch_id),
    invalidated_reason   TEXT NULL,
    created_at_ms        INTEGER NOT NULL,
    updated_at_ms        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS knowledge_dependencies (
    artifact_id     TEXT NOT NULL REFERENCES knowledge_artifacts(artifact_id) ON DELETE CASCADE,
    rel_path        TEXT NOT NULL,
    bound_epoch_id  INTEGER NOT NULL REFERENCES epochs(epoch_id),
    bound_blob_hash TEXT NOT NULL,
    PRIMARY KEY (artifact_id, rel_path)
);

CREATE INDEX IF NOT EXISTS idx_knowledge_deps_path_hash
    ON knowledge_dependencies(rel_path, bound_blob_hash);
