CREATE TABLE process_terminals_next (
    scope TEXT NOT NULL,
    slot_id TEXT NOT NULL,
    generation_id TEXT NOT NULL,
    key_hash TEXT NOT NULL,
    cause TEXT NOT NULL CHECK (cause IN ('runtime-exit', 'startup-timeout', 'unhealthy', 'instance-lost')),
    occurred_at TEXT NOT NULL,
    evidence BLOB NOT NULL CHECK (length(evidence) > 0),
    PRIMARY KEY (scope, slot_id, generation_id),
    FOREIGN KEY (scope, slot_id, generation_id) REFERENCES generation_processes(scope, slot_id, generation_id)
) STRICT;
INSERT INTO process_terminals_next (scope, slot_id, generation_id, key_hash, cause, occurred_at, evidence)
    SELECT scope, slot_id, generation_id, key_hash, cause, occurred_at, evidence FROM process_terminals;
DROP TABLE process_terminals;
ALTER TABLE process_terminals_next RENAME TO process_terminals;

PRAGMA user_version = 18;
