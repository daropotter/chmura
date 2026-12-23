-- Earlier failures count from the upgrade, because only their node's time is known.
ALTER TABLE process_terminals ADD COLUMN recorded_at TEXT NOT NULL DEFAULT '';
UPDATE process_terminals SET recorded_at = strftime('%Y-%m-%dT%H:%M:%fZ', 'now');

PRAGMA user_version = 19;
