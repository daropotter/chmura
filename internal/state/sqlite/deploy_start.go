package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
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
	return s.updatePendingDeploy(ctx, state.OperationUpdate{
		Scope: request.ProjectID, OperationID: request.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: state.OperationRunning,
	}, pendingDeployUpdate{spaceID: request.SpaceID, keyPrefix: deployStartKeyPrefix,
		selection: state.RevisionSelection{ProjectID: request.ProjectID, OperationID: request.OperationID,
			RevisionID: request.RevisionID, Version: request.RevisionVersion}})
}

const (
	deployStartKeyPrefix         = "deploy-start:"
	deployPreflightFailurePrefix = "deploy-preflight-failure:"
	deployReadinessTimeoutPrefix = "deploy-readiness-timeout:"
)

// FailPendingDeploy records a verified preflight failure for a current deploy
// that is pending, or that was started but has no admitted generation. Nothing
// can run for either. Exact retries recover the failed result even after
// supersession.
func (s *Store) FailPendingDeploy(ctx context.Context, request state.DeployPreflightFailure) (state.Operation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, false, err
	}
	if request.Cause != state.DeployImageDigestRequired && request.Cause != state.DeployUnsupportedPlan && request.Cause != state.DeployAgentNodeRequired {
		return state.Operation{}, false, errors.New("pending deploy failure requires a known preflight cause")
	}
	result, err := json.Marshal(struct {
		Cause state.DeployPreflightCause `json:"cause"`
	}{Cause: request.Cause})
	if err != nil {
		return state.Operation{}, false, fmt.Errorf("encode deploy preflight result: %w", err)
	}
	return s.updatePendingDeploy(ctx, state.OperationUpdate{
		Scope: request.Selection.ProjectID, OperationID: request.Selection.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: state.OperationFailed, Result: result,
	}, pendingDeployUpdate{spaceID: request.SpaceID, selection: request.Selection, keyPrefix: deployPreflightFailurePrefix})
}

// FailUnreadyDeploy records that a current running deploy did not become ready in
// time. It conflicts if readiness was ever recorded. The version must then stop,
// so later facts about it conflict. Exact retries, with the same start problem,
// recover the failed result even after supersession.
func (s *Store) FailUnreadyDeploy(ctx context.Context, request state.UnreadyDeploy) (state.Operation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, false, err
	}
	result, err := json.Marshal(struct {
		Cause        string             `json:"cause"`
		StartProblem state.StartProblem `json:"start-problem,omitempty"`
	}{state.DeployReadinessTimeout, request.StartProblem})
	if err != nil {
		return state.Operation{}, false, fmt.Errorf("encode unready deploy result: %w", err)
	}
	return s.updatePendingDeploy(ctx, state.OperationUpdate{
		Scope: request.Selection.ProjectID, OperationID: request.Selection.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: state.OperationFailed, Result: result,
	}, pendingDeployUpdate{spaceID: request.SpaceID, selection: request.Selection, keyPrefix: deployReadinessTimeoutPrefix})
}

type pendingDeployUpdate struct {
	spaceID   string
	selection state.RevisionSelection
	keyPrefix string
}

func (s *Store) updatePendingDeploy(ctx context.Context, update state.OperationUpdate, pending pendingDeployUpdate) (state.Operation, bool, error) {
	if strings.TrimSpace(pending.spaceID) == "" || strings.TrimSpace(pending.selection.RevisionID) == "" || pending.selection.Version < 1 {
		return state.Operation{}, false, errors.New("pending deploy transition requires a space and a positive revision version with its ID")
	}
	return s.updateOperation(ctx, operationUpdate{OperationUpdate: update, pending: &pending})
}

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
