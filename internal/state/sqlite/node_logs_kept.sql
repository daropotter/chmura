ALTER TABLE node_assignments ADD COLUMN logs_kept_at TEXT;

PRAGMA user_version = 23;
