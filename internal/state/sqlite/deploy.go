package sqlite

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

// GetDeployProgress reads an atomically accepted deploy by installation-wide
// ID. The caller must have installation-wide authorization.
func (s *Store) GetDeployProgress(ctx context.Context, id string) (state.OperationProgress, error) {
	var progress state.OperationProgress
	var failure []byte
	err := s.db.QueryRowContext(ctx, `SELECT o.id, o.kind, o.status, o.version, `+deployFailureResult+` FROM operations o
		WHERE o.id = ? AND o.kind = 'deploy' AND EXISTS (
			SELECT 1 FROM revision_selections r WHERE r.project_id = o.scope AND r.operation_id = o.id AND r.key_hash = ?
		)`, id, deployRecordKey(id)).Scan(&progress.ID, &progress.Kind, &progress.Status, &progress.Version, &failure)
	if errors.Is(err, sql.ErrNoRows) {
		return state.OperationProgress{}, state.ErrNotFound
	}
	if err != nil {
		return state.OperationProgress{}, fmt.Errorf("read deploy progress: %w", err)
	}
	setDeployFailure(&progress, failure)
	return progress, nil
}

// Only guarded deploy transitions record results with a public failure cause.
const deployFailureResult = `(SELECT u.result FROM operation_updates u
	WHERE o.status IN ('failed', 'canceled') AND u.operation_id = o.id AND u.status = o.status
	AND u.expected_version = o.version - 1
	AND (u.key_hash = '` + deploySupersededKey + `' OR u.key_hash GLOB '` + deployPreflightFailurePrefix + `*' OR u.key_hash GLOB '` + deployReadinessTimeoutPrefix + `*'
		OR u.key_hash GLOB '` + deployCompletionKeyPrefix + `*'))`

// setDeployFailure adds the public facts of a recorded result. It leaves out what
// this release does not know.
func setDeployFailure(progress *state.OperationProgress, result []byte) {
	var failure struct {
		Cause        string             `json:"cause"`
		StartProblem state.StartProblem `json:"start-problem"`
	}
	if len(result) == 0 || json.Unmarshal(result, &failure) != nil {
		return
	}
	switch failure.Cause {
	case string(state.DeployImageDigestRequired), string(state.DeployUnsupportedPlan), string(state.DeployAgentNodeRequired),
		string(state.ProcessStartupTimeout), string(state.ProcessExited), string(state.InstanceLost), state.DeploySuperseded, state.DeployReadinessTimeout:
		progress.FailureCause = failure.Cause
	}
	if failure.StartProblem.Known() {
		progress.StartProblem = failure.StartProblem
	}
}

// GetPendingDeploy reads the accepted operation, its immutable revision and
// its target at one point in time. The caller authorizes installation access.
func (s *Store) GetPendingDeploy(ctx context.Context, id string) (state.PendingDeploy, error) {
	var pending state.PendingDeploy
	var status state.OperationStatus
	var current bool
	receiptKey := deployRecordKey(id)
	err := s.db.QueryRowContext(ctx, `SELECT p.id, p.name, p.space_id, sp.cluster_id,
		s.revision_id, s.operation_id, s.version, s.base_revision_id, o.version, o.status, r.manifest,
		`+deploySelectionIsCurrent+`
		FROM `+deployRevisionJoin+`
		JOIN operations o ON o.id = s.operation_id AND o.scope = s.project_id
		JOIN projects p ON p.id = s.project_id JOIN spaces sp ON sp.id = p.space_id
		WHERE o.id = ? AND o.kind = 'deploy' AND s.key_hash = ? AND r.key_hash = ?`, id, receiptKey, receiptKey).
		Scan(&pending.Project.ID, &pending.Project.Name, &pending.Project.SpaceID, &pending.ClusterID,
			&pending.Selection.RevisionID, &pending.Selection.OperationID, &pending.Selection.Version, &pending.Selection.BaseRevisionID,
			&pending.OperationVersion, &status, &pending.Manifest, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return state.PendingDeploy{}, state.ErrNotFound
	}
	if err != nil {
		return state.PendingDeploy{}, fmt.Errorf("read pending deploy: %w", err)
	}
	if status != state.OperationPending {
		return state.PendingDeploy{}, fmt.Errorf("deploy operation is %s: %w", status, state.ErrConflict)
	}
	if !current {
		return state.PendingDeploy{}, fmt.Errorf("deploy revision is superseded: %w", state.ErrConflict)
	}
	pending.Selection.ProjectID = pending.Project.ID
	return pending, nil
}

// AcceptDeploy commits a manifest, pending operation and desired selection
// against the requested base in one transaction. It also cancels the project's
// earlier deploys that are still open, because only the current one can finish.
// An exact retry returns the
// original acceptance with created=false, even after the head has moved. A
// canceled or lost response can follow commit, so retry the exact request.
func (s *Store) AcceptDeploy(ctx context.Context, request state.DeployRequest) (state.DeployAcceptance, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.DeployAcceptance{}, false, err
	}
	if strings.TrimSpace(request.SpaceID) == "" || strings.TrimSpace(request.ProjectID) == "" ||
		strings.TrimSpace(request.IdempotencyKey) == "" || len(request.Manifest) == 0 ||
		!validRevisionBase(request.ExpectedVersion, request.ExpectedRevisionID) {
		return state.DeployAcceptance{}, false, errors.New("deploy requires space, project, key, manifest and a valid base version/revision pair")
	}
	accepted, created, err := s.acceptDeploy(ctx, request)
	if err != nil && ctx.Err() != nil {
		return state.DeployAcceptance{}, false, ctx.Err()
	}
	return accepted, created, err
}

func (s *Store) acceptDeploy(ctx context.Context, request state.DeployRequest) (state.DeployAcceptance, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.DeployAcceptance{}, false, fmt.Errorf("begin deploy acceptance: %w", err)
	}
	defer tx.Rollback()
	if _, err := projectResult(tx.QueryRowContext(ctx, `SELECT id, name, space_id FROM projects WHERE space_id = ? AND id = ?`, request.SpaceID, request.ProjectID)); err != nil {
		return state.DeployAcceptance{}, false, err
	}
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	keyHash := hex.EncodeToString(key[:])
	op, err := scanOperation(tx.QueryRowContext(ctx, operationByKeyQuery, request.ProjectID, keyHash))
	var accepted state.DeployAcceptance
	var created bool
	switch {
	case errors.Is(err, sql.ErrNoRows):
		accepted, err = createDeploy(ctx, tx, request, keyHash)
		created = true
	case err == nil:
		accepted, err = replayDeploy(ctx, tx, request, op)
	default:
		err = fmt.Errorf("read deploy operation: %w", err)
	}
	if err != nil {
		return state.DeployAcceptance{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return state.DeployAcceptance{}, false, fmt.Errorf("commit deploy acceptance: %w", err)
	}
	return accepted, created, nil
}

// deploySupersededKey is the receipt key of a cancellation by a newer deploy.
// An operation has at most one, so the key needs no further identity.
const deploySupersededKey = "deploy-superseded"

func cancelSupersededDeploys(ctx context.Context, tx *sql.Tx, projectID string) error {
	result, err := json.Marshal(struct {
		Cause string `json:"cause"`
	}{state.DeploySuperseded})
	if err != nil {
		return fmt.Errorf("encode superseded deploy result: %w", err)
	}
	const open = `scope = ? AND kind = 'deploy' AND status IN ('pending', 'running')
		AND EXISTS (SELECT 1 FROM revision_selections s WHERE s.project_id = operations.scope AND s.operation_id = operations.id
			AND s.key_hash = '` + deployRecordKeyPrefix + `' || operations.id)`
	if _, err := tx.ExecContext(ctx, `INSERT INTO operation_updates (operation_id, key_hash, expected_version, status, result)
		SELECT id, ?, version, 'canceled', ? FROM operations WHERE `+open, deploySupersededKey, result, projectID); err != nil {
		return fmt.Errorf("record superseded deploys: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE operations SET status = 'canceled', version = version + 1, result = ? WHERE `+open, result, projectID); err != nil {
		return fmt.Errorf("cancel superseded deploys: %w", err)
	}
	return nil
}

func createDeploy(ctx context.Context, tx *sql.Tx, request state.DeployRequest, keyHash string) (state.DeployAcceptance, error) {
	head, err := scanRevisionSelection(tx.QueryRowContext(ctx, currentRevisionQuery, request.SpaceID, request.ProjectID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state.DeployAcceptance{}, fmt.Errorf("read deploy base: %w", err)
	}
	if head.Version != request.ExpectedVersion || head.RevisionID != request.ExpectedRevisionID {
		return state.DeployAcceptance{}, state.ErrConflict
	}
	if err := cancelSupersededDeploys(ctx, tx, request.ProjectID); err != nil {
		return state.DeployAcceptance{}, err
	}
	operationID, revisionID := "op_"+rand.Text(), "rev_"+rand.Text()
	receiptKey := deployRecordKey(operationID)
	intent, err := json.Marshal(struct {
		RevisionID string `json:"revision-id"`
	}{RevisionID: revisionID})
	if err != nil {
		return state.DeployAcceptance{}, fmt.Errorf("encode deploy intent: %w", err)
	}
	op, err := scanOperation(tx.QueryRowContext(ctx, `INSERT INTO operations (id, scope, key_hash, kind, intent)
		VALUES (?, ?, ?, 'deploy', ?) RETURNING `+operationColumns, operationID, request.ProjectID, keyHash, intent))
	if err != nil {
		return state.DeployAcceptance{}, fmt.Errorf("record deploy operation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO revisions (id, project_id, key_hash, manifest) VALUES (?, ?, ?, ?)`,
		revisionID, request.ProjectID, receiptKey, request.Manifest); err != nil {
		return state.DeployAcceptance{}, fmt.Errorf("record deploy revision: %w", err)
	}
	selection, err := insertRevisionSelection(ctx, tx, state.RevisionSelection{
		ProjectID: request.ProjectID, RevisionID: revisionID, OperationID: op.ID,
		Version: request.ExpectedVersion + 1, BaseRevisionID: request.ExpectedRevisionID,
	}, receiptKey)
	if err != nil {
		return state.DeployAcceptance{}, err
	}
	return state.DeployAcceptance{Operation: op, Selection: selection}, nil
}

func replayDeploy(ctx context.Context, tx *sql.Tx, request state.DeployRequest, op state.Operation) (state.DeployAcceptance, error) {
	if op.Kind != "deploy" {
		return state.DeployAcceptance{}, state.ErrConflict
	}
	receiptKey := deployRecordKey(op.ID)
	var selection state.RevisionSelection
	var manifest []byte
	err := tx.QueryRowContext(ctx, `SELECT s.project_id, s.revision_id, s.operation_id, s.version, s.base_revision_id, r.manifest
		FROM `+deployRevisionJoin+`
		WHERE s.project_id = ? AND s.operation_id = ? AND s.key_hash = ? AND r.key_hash = ?`,
		op.Scope, op.ID, receiptKey, receiptKey).
		Scan(&selection.ProjectID, &selection.RevisionID, &selection.OperationID, &selection.Version, &selection.BaseRevisionID, &manifest)
	if errors.Is(err, sql.ErrNoRows) {
		return state.DeployAcceptance{}, state.ErrConflict
	}
	if err != nil {
		return state.DeployAcceptance{}, fmt.Errorf("read deploy acceptance: %w", err)
	}
	if selection.Version-1 != request.ExpectedVersion || selection.BaseRevisionID != request.ExpectedRevisionID || !bytes.Equal(manifest, request.Manifest) {
		return state.DeployAcceptance{}, state.ErrConflict
	}
	return state.DeployAcceptance{Operation: op, Selection: selection}, nil
}

const deployRevisionJoin = `revision_selections s JOIN revisions r ON r.project_id = s.project_id AND r.id = s.revision_id`
const deploySelectionIsCurrent = `NOT EXISTS (SELECT 1 FROM revision_selections newer WHERE newer.project_id = s.project_id AND newer.version > s.version)`

// The operation owns the client key. The prefix distinguishes the linked
// receipts from the bare hexadecimal hashes used by standalone writes.
func deployRecordKey(operationID string) string {
	return deployRecordKeyPrefix + operationID
}

const deployRecordKeyPrefix = "deploy:"
