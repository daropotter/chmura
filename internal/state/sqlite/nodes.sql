CREATE TABLE nodes (
    id              TEXT NOT NULL PRIMARY KEY,
    cluster_id      TEXT NOT NULL REFERENCES clusters(id),
    location        TEXT NOT NULL,
    declaration_id  TEXT NOT NULL REFERENCES cluster_declarations(id),
    join_token_id   TEXT NOT NULL UNIQUE REFERENCES node_join_tokens(id),
    join_key_hash   BLOB NOT NULL CHECK (length(join_key_hash) = 32),
    public_key_hash BLOB NOT NULL UNIQUE CHECK (length(public_key_hash) = 32)
) STRICT;

PRAGMA user_version = 14;
