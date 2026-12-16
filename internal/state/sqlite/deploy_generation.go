package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

const deployGenerationKeyPrefix = "deploy-generation:"

// GetCurrentDeployGeneration reads the admitted generation, its running
// operation and both desired heads in one SQLite snapshot. The caller must
// provide authorization and serialize execution with conflicting actions.
func (s *Store) GetCurrentDeployGeneration(ctx context.Context, selection state.DeployGenerationSelection) (state.Generation, error) {
	return currentDeployGeneration(ctx, s.db, selection)
}

func currentDeployGeneration(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, selection state.DeployGenerationSelection) (state.Generation, error) {
	var generation state.Generation
	var status state.OperationStatus
	var currentRevision, currentGeneration bool
	key := deployRecordKey(selection.OperationID)
	err := db.QueryRowContext(ctx, `SELECT g.scope, g.slot_id, g.id, g.operation_id, g.version, g.intent, o.status,
		`+deploySelectionIsCurrent+`, NOT EXISTS (SELECT 1 FROM generations newer
			WHERE newer.scope = g.scope AND newer.slot_id = g.slot_id AND newer.version > g.version)
		FROM `+deployRevisionJoin+`
		JOIN operations o ON o.id = s.operation_id AND o.scope = s.project_id AND o.kind = 'deploy'
		JOIN projects p ON p.id = s.project_id
		JOIN generations g ON g.scope = o.scope AND g.operation_id = o.id
		WHERE p.space_id = ? AND g.scope = ? AND g.slot_id = ? AND g.id = ? AND o.id = ?
		AND s.key_hash = ? AND r.key_hash = ? AND g.key_hash GLOB ?`,
		selection.SpaceID, selection.ProjectID, selection.SlotID, selection.GenerationID, selection.OperationID,
		key, key, deployGenerationKeyPrefix+"*").Scan(&generation.Scope, &generation.SlotID, &generation.ID,
		&generation.OperationID, &generation.Version, &generation.Intent, &status, &currentRevision, &currentGeneration)
	if errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, state.ErrNotFound
	}
	if err != nil {
		return state.Generation{}, fmt.Errorf("read current deploy generation: %w", err)
	}
	if status != state.OperationRunning || generation.Version != 1 || !currentRevision || !currentGeneration {
		return state.Generation{}, state.ErrConflict
	}
	return generation, nil
}

// AdmitDeployGeneration binds the first slot generation to a current started
// deploy. Exact retries read the slot head with created=false. Admission
// records desired state and does not fence runtime I/O.
func (s *Store) AdmitDeployGeneration(ctx context.Context, request state.DeployGenerationRequest) (state.Generation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Generation{}, false, err
	}
	if strings.TrimSpace(request.SpaceID) == "" || strings.TrimSpace(request.RevisionID) == "" ||
		request.RevisionVersion < 1 || request.OperationVersion < 2 || request.Generation.ExpectedVersion != 0 {
		return state.Generation{}, false, errors.New("deploy generation admission requires a space, revision, running version and an empty slot base")
	}
	generation, created, err := s.admitGeneration(ctx, request.Generation, "", &request)
	if err != nil && ctx.Err() != nil {
		return state.Generation{}, false, ctx.Err()
	}
	return generation, created, err
}

func checkDeployGeneration(ctx context.Context, tx *sql.Tx, request state.DeployGenerationRequest) (bool, error) {
	generation := request.Generation
	current, err := acceptedDeploySelectionCurrent(ctx, tx, request.SpaceID, state.RevisionSelection{
		ProjectID: generation.Scope, OperationID: generation.OperationID, RevisionID: request.RevisionID, Version: request.RevisionVersion,
	})
	if err != nil {
		return false, err
	}
	var started bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM operation_updates
		WHERE operation_id = ? AND expected_version = ? AND status = 'running' AND key_hash GLOB ?)`,
		generation.OperationID, request.OperationVersion-1, deployStartKeyPrefix+"*").Scan(&started)
	if err != nil {
		return false, fmt.Errorf("read deploy start receipt: %w", err)
	}
	if !started {
		return false, state.ErrConflict
	}
	return current, nil
}

func checkFirstDeployGeneration(ctx context.Context, tx *sql.Tx, request state.GenerationRequest) error {
	var admitted bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM generations WHERE scope = ? AND operation_id = ?)`,
		request.Scope, request.OperationID).Scan(&admitted)
	if err != nil {
		return fmt.Errorf("read existing deploy generation: %w", err)
	}
	if admitted {
		return state.ErrConflict
	}
	return nil
}
