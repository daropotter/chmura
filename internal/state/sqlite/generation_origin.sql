-- The slot version of the deploy that a generation belongs to. A restart
-- continues the deploy before it; every other generation starts its own.
ALTER TABLE generations ADD COLUMN origin_version INTEGER NOT NULL DEFAULT 0;
UPDATE generations SET origin_version = COALESCE((
    SELECT MAX(origin.version) FROM generations origin JOIN operations o ON o.id = origin.operation_id
    WHERE origin.scope = generations.scope AND origin.slot_id = generations.slot_id
        AND origin.version <= generations.version AND o.kind <> 'restart'), version);

-- Earlier rules stopped a restart that this version keeps. Forget the stop of
-- the latest run of every version: a run that must still stop is confirmed again.
UPDATE node_assignments AS a SET stopped_at = NULL FROM generations g
    WHERE g.scope = a.scope AND g.slot_id = a.slot_id AND g.id = a.generation_id
        AND NOT EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id
            AND later.origin_version = g.origin_version AND later.version > g.version);

PRAGMA user_version = 20;
