package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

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
