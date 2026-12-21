CREATE TABLE node_join_tokens (
    id              TEXT NOT NULL PRIMARY KEY,
    cluster_id      TEXT NOT NULL REFERENCES clusters(id),
    location        TEXT NOT NULL,
    declaration_id  TEXT NOT NULL REFERENCES cluster_declarations(id),
    key_hash        BLOB NOT NULL CHECK (length(key_hash) = 32),
    token_hash      BLOB NOT NULL UNIQUE CHECK (length(token_hash) = 32),
    expires_at      TEXT NOT NULL,
    UNIQUE (cluster_id, key_hash)
) STRICT;

PRAGMA user_version = 13;
