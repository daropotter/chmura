CREATE TABLE node_assignments (
    scope         TEXT NOT NULL,
    slot_id       TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    node_id       TEXT NOT NULL REFERENCES nodes(id),
    version       INTEGER NOT NULL CHECK (version > 0),
    PRIMARY KEY (scope, slot_id, generation_id),
    UNIQUE (node_id, version),
    FOREIGN KEY (scope, slot_id, generation_id) REFERENCES generations(scope, slot_id, id)
) STRICT;

PRAGMA user_version = 16;
