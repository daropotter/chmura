package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/daropotter/chmura/internal/state"
)

// GetProjectDeployStatus reads the current accepted deploy and its recorded
// progress in one snapshot for a project in the authorized space.
func (s *Store) GetProjectDeployStatus(ctx context.Context, spaceID, projectID string) (state.ProjectDeployStatus, error) {
	var status state.ProjectDeployStatus
	var ready sql.NullBool
	var terminal state.ProcessTerminalCause
	var failure []byte
	err := s.db.QueryRowContext(ctx, `SELECT p.id, COALESCE(r.id, ''), COALESCE(s.version, 0),
		COALESCE(o.id, ''), COALESCE(o.kind, ''), COALESCE(o.status, ''), COALESCE(o.version, 0),
		h.ever_ready, COALESCE(t.cause, ''), COALESCE(g.version - d.version, 0), `+deployFailureResult+` `+projectDeployRows, deployRecordKeyPrefix, deployGenerationKeyPrefix+"*", spaceID, projectID).
		Scan(&status.ProjectID, &status.RevisionID, &status.RevisionVersion, &status.Operation.ID, &status.Operation.Kind,
			&status.Operation.Status, &status.Operation.Version, &ready, &terminal, &status.Restarts, &failure)
	if errors.Is(err, sql.ErrNoRows) {
		return state.ProjectDeployStatus{}, state.ErrNotFound
	}
	if err != nil {
		return state.ProjectDeployStatus{}, fmt.Errorf("read project deploy status: %w", err)
	}
	if status.Operation.ID == "" {
		return state.ProjectDeployStatus{ProjectID: status.ProjectID}, nil
	}
	status.Operation.FailureCause = deployFailureCause(failure)
	if ready.Valid {
		status.Process = &state.DeployProcessStatus{EverReady: ready.Bool, TerminalCause: terminal}
	}
	return status, nil
}

// The deploy admitted generation d. Generation g is the latest restart of it,
// or d itself.
const projectDeployRows = `FROM projects p
	LEFT JOIN revision_selections s ON s.project_id = p.id AND s.key_hash = ? || s.operation_id
		AND ` + deploySelectionIsCurrent + `
	LEFT JOIN revisions r ON r.project_id = p.id AND r.id = s.revision_id AND r.key_hash = s.key_hash
	LEFT JOIN operations o ON o.scope = p.id AND o.id = s.operation_id AND o.kind = 'deploy' AND r.id IS NOT NULL
	LEFT JOIN generations d ON d.scope = p.id AND d.operation_id = o.id AND d.key_hash GLOB ?
	LEFT JOIN generations g ON g.scope = d.scope AND g.slot_id = d.slot_id AND g.version = (
		SELECT MAX(run.version) FROM generations run WHERE run.scope = d.scope AND run.slot_id = d.slot_id AND run.version >= d.version
			AND NOT EXISTS (SELECT 1 FROM generations other WHERE other.scope = d.scope AND other.slot_id = d.slot_id
				AND other.version > d.version AND other.version <= run.version AND other.key_hash NOT GLOB '` + restartKeyPrefix + `*'))
	LEFT JOIN generation_processes h ON h.scope = g.scope AND h.slot_id = g.slot_id AND h.generation_id = g.id
	LEFT JOIN process_terminals t ON t.scope = h.scope AND t.slot_id = h.slot_id AND t.generation_id = h.generation_id
	WHERE p.space_id = ? AND p.id = ?`

// GetProjectLogProcess selects the bound process for the current desired
// deploy and slot head. The caller authorizes the project in its space.
func (s *Store) GetProjectLogProcess(ctx context.Context, spaceID, projectID string) (state.Process, error) {
	process, err := scanProcess(s.db.QueryRowContext(ctx, `SELECT h.scope, h.slot_id, h.generation_id, h.identity, h.started_at,
		h.ever_ready, t.cause, t.occurred_at, t.evidence `+projectDeployRows+`
		AND h.generation_id IS NOT NULL
		AND NOT EXISTS (SELECT 1 FROM generations newer WHERE newer.scope = g.scope AND newer.slot_id = g.slot_id AND newer.version > g.version)`,
		deployRecordKeyPrefix, deployGenerationKeyPrefix+"*", spaceID, projectID))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Process{}, state.ErrNotFound
	}
	if err != nil {
		return state.Process{}, fmt.Errorf("read project log process: %w", err)
	}
	return process, nil
}
