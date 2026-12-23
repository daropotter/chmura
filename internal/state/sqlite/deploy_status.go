package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/daropotter/chmura/internal/state"
)

// GetProjectDeployStatus reads the current accepted deploy, its recorded
// progress and the earlier versions still in place in one snapshot for a project in the authorized space.
func (s *Store) GetProjectDeployStatus(ctx context.Context, spaceID, projectID string) (state.ProjectDeployStatus, error) {
	var status state.ProjectDeployStatus
	var ready sql.NullBool
	var terminal state.ProcessTerminalCause
	var failure []byte
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.ProjectDeployStatus{}, fmt.Errorf("begin project deploy status: %w", err)
	}
	defer tx.Rollback()
	err = tx.QueryRowContext(ctx, `SELECT p.id, COALESCE(r.id, ''), COALESCE(s.version, 0),
		COALESCE(o.id, ''), COALESCE(o.kind, ''), COALESCE(o.status, ''), COALESCE(o.version, 0),
		h.ever_ready, COALESCE(t.cause, ''), (SELECT count(*) FROM generations run
			WHERE run.scope = d.scope AND run.slot_id = d.slot_id AND run.origin_version = d.origin_version AND run.version > d.version), `+deployFailureResult+` `+projectDeployRows, deployRecordKeyPrefix, deployGenerationKeyPrefix+"*", spaceID, projectID).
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
	if status.Earlier, err = listEarlierVersions(ctx, tx, status.ProjectID, status.Operation.ID); err != nil {
		return state.ProjectDeployStatus{}, err
	}
	return status, nil
}

// listEarlierVersions reads the versions that the project keeps from other deploys
// than the current one. It starts from the deploys and looks only at the latest
// run of each, because a failing application may have thousands of runs. A
// version that must stop is still listed when no node was told to stop it.
func listEarlierVersions(ctx context.Context, tx *sql.Tx, projectID, operationID string) ([]state.EarlierVersionStatus, error) {
	rows, err := tx.QueryContext(ctx, `SELECT g.slot_id, s.revision_id, s.version, (SELECT count(*) FROM generations run
			WHERE run.scope = g.scope AND run.slot_id = g.slot_id AND run.origin_version = g.origin_version AND run.version > g.origin_version),
		h.ever_ready, COALESCE(t.cause, '')
		FROM generations d
		JOIN generations g ON g.scope = d.scope AND g.slot_id = d.slot_id AND g.version = (SELECT MAX(run.version) FROM generations run
			WHERE run.scope = d.scope AND run.slot_id = d.slot_id AND run.origin_version = d.version)
		JOIN revision_selections s ON s.project_id = d.scope AND s.operation_id = d.operation_id
		LEFT JOIN generation_processes h ON h.scope = g.scope AND h.slot_id = g.slot_id AND h.generation_id = g.id
		LEFT JOIN process_terminals t ON t.scope = h.scope AND t.slot_id = h.slot_id AND t.generation_id = h.generation_id
		WHERE d.scope = ? AND d.version = d.origin_version AND d.operation_id <> ? AND `+versionWasReady+`
			AND (NOT `+generationMustStop+` OR NOT `+generationIsAssigned+`) ORDER BY g.slot_id`,
		projectID, operationID)
	if err != nil {
		return nil, fmt.Errorf("list earlier versions: %w", err)
	}
	defer rows.Close()
	var versions []state.EarlierVersionStatus
	for rows.Next() {
		var version state.EarlierVersionStatus
		var ready sql.NullBool
		var terminal state.ProcessTerminalCause
		if err := rows.Scan(&version.SlotID, &version.RevisionID, &version.RevisionVersion, &version.Restarts, &ready, &terminal); err != nil {
			return nil, fmt.Errorf("read earlier version: %w", err)
		}
		if ready.Valid {
			version.Process = &state.DeployProcessStatus{EverReady: ready.Bool, TerminalCause: terminal}
		}
		versions = append(versions, version)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list earlier versions: %w", err)
	}
	return versions, nil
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
		SELECT MAX(run.version) FROM generations run WHERE run.scope = d.scope AND run.slot_id = d.slot_id AND run.origin_version = d.origin_version)
	LEFT JOIN generation_processes h ON h.scope = g.scope AND h.slot_id = g.slot_id AND h.generation_id = g.id
	LEFT JOIN process_terminals t ON t.scope = h.scope AND t.slot_id = h.slot_id AND t.generation_id = h.generation_id
	WHERE p.space_id = ? AND p.id = ?`

// GetProjectLogProcess selects the bound process for the current desired
// deploy and slot head. The caller authorizes the project in its space.
func (s *Store) GetProjectLogProcess(ctx context.Context, spaceID, projectID string) (state.Process, error) {
	process, err := scanProcess(s.db.QueryRowContext(ctx, `SELECT h.scope, h.slot_id, h.generation_id, h.identity, h.started_at,
		h.ever_ready, t.cause, t.occurred_at, t.evidence `+projectDeployRows+`
		AND h.generation_id IS NOT NULL
		AND NOT `+generationIsReplaced,
		deployRecordKeyPrefix, deployGenerationKeyPrefix+"*", spaceID, projectID))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Process{}, state.ErrNotFound
	}
	if err != nil {
		return state.Process{}, fmt.Errorf("read project log process: %w", err)
	}
	return process, nil
}
