package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

// StartDeploy atomically records running for a pending, current deploy.
// Matching retries return current progress with started=false. The committed
// start does not by itself establish a worker lease or fence runtime actions.
func (s *Store) StartDeploy(ctx context.Context, request state.DeployStart) (state.Operation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, false, err
	}
	if strings.TrimSpace(request.SpaceID) == "" || strings.TrimSpace(request.RevisionID) == "" || request.RevisionVersion < 1 {
		return state.Operation{}, false, errors.New("deploy start requires a space and a positive revision version with its ID")
	}
	return s.updateOperation(ctx, operationUpdate{OperationUpdate: state.OperationUpdate{
		Scope: request.ProjectID, OperationID: request.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: state.OperationRunning,
	}, start: &request})
}

const deployStartKeyPrefix = "deploy-start:"

func acceptedDeploySelectionCurrent(ctx context.Context, tx *sql.Tx, spaceID string, selection state.RevisionSelection) (bool, error) {
	key := deployRecordKey(selection.OperationID)
	var revisionID string
	var version int64
	var current bool
	err := tx.QueryRowContext(ctx, `SELECT s.revision_id, s.version, `+deploySelectionIsCurrent+`
		FROM `+deployRevisionJoin+` JOIN projects p ON p.id = s.project_id
		JOIN operations o ON o.id = s.operation_id AND o.scope = s.project_id AND o.kind = 'deploy'
		WHERE s.project_id = ? AND s.operation_id = ? AND s.key_hash = ? AND r.key_hash = ? AND p.space_id = ?`,
		selection.ProjectID, selection.OperationID, key, key, spaceID).Scan(&revisionID, &version, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return false, state.ErrNotFound
	}
	if err != nil {
		return false, fmt.Errorf("read accepted deploy selection: %w", err)
	}
	if revisionID != selection.RevisionID || version != selection.Version {
		return false, state.ErrConflict
	}
	return current, nil
}

func isAcceptedDeploy(ctx context.Context, tx *sql.Tx, scope, operationID string) (bool, error) {
	var accepted bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM revision_selections
		WHERE project_id = ? AND operation_id = ? AND key_hash = ?)`, scope, operationID, deployRecordKey(operationID)).Scan(&accepted)
	if err != nil {
		return false, fmt.Errorf("check accepted deploy: %w", err)
	}
	return accepted, nil
}
