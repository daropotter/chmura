-- The project's revision version of the deploy that a generation belongs to. It
-- orders the versions of different slots, because a slot is named after its
-- application and a deploy may rename that. Empty for work outside a deploy.
ALTER TABLE generations ADD COLUMN deploy_version INTEGER;
UPDATE generations SET deploy_version = (
    SELECT s.version FROM generations origin
        JOIN revision_selections s ON s.project_id = origin.scope AND s.operation_id = origin.operation_id
    WHERE origin.scope = generations.scope AND origin.slot_id = generations.slot_id
        AND origin.version = generations.origin_version);
CREATE INDEX generations_by_deploy ON generations (scope, deploy_version, slot_id);

PRAGMA user_version = 22;
