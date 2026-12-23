-- The slot version of the deploy that a generation belongs to. A restart
-- continues the deploy before it; every other generation starts its own.
ALTER TABLE generations ADD COLUMN origin_version INTEGER NOT NULL DEFAULT 0;
UPDATE generations SET origin_version = COALESCE((
    SELECT MAX(origin.version) FROM generations origin JOIN operations o ON o.id = origin.operation_id
    WHERE origin.scope = generations.scope AND origin.slot_id = generations.slot_id
        AND origin.version <= generations.version AND o.kind <> 'restart'), version);

PRAGMA user_version = 20;
