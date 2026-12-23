ALTER TABLE node_assignments ADD COLUMN stopped_at TEXT;

PRAGMA user_version = 17;
