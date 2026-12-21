CREATE TABLE cluster_declarations (
    cluster_id       TEXT    NOT NULL REFERENCES clusters(id),
    version          INTEGER NOT NULL CHECK (version > 0),
    id               TEXT    NOT NULL UNIQUE,
    base_revision_id TEXT    NOT NULL,
    key_hash         TEXT    NOT NULL,
    manifest         BLOB    NOT NULL CHECK (length(manifest) > 0),
    PRIMARY KEY (cluster_id, version),
    UNIQUE (cluster_id, key_hash)
);

PRAGMA user_version = 12;
