-- The rules for what a slot keeps look up the runs of one version.
CREATE INDEX generations_by_origin ON generations (scope, slot_id, origin_version, version);

PRAGMA user_version = 21;
