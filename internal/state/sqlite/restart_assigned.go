package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

// restartKeyPrefix marks the receipts of a restart. Its key is the generation
// it replaces, so one failure leads to at most one restart.
const restartKeyPrefix = "restart:"

// maxListedFailures bounds the history of one candidate.
const maxListedFailures = 16

// generationNeedsRestart selects a generation g that its slot keeps and whose
// process exited, became unhealthy, was lost or missed its startup deadline. A
// version that was never ready has failed instead: its deploy failed.
const generationNeedsRestart = `NOT ` + generationIsGivenUp + ` AND ` + versionWasReady + ` AND EXISTS (SELECT 1 FROM process_terminals t
	WHERE t.scope = g.scope AND t.slot_id = g.slot_id AND t.generation_id = g.id AND t.cause IN ('runtime-exit', 'unhealthy', 'instance-lost', 'startup-timeout'))`

// ListRestartCandidates returns the failed assignments of a node that a
// restart may replace. The caller decides when.
func (s *Store) ListRestartCandidates(ctx context.Context, nodeID string) ([]state.RestartCandidate, error) {
	assignments, err := s.listNodeAssignments(ctx, nodeID, nodeAssignmentQuery, generationNeedsRestart)
	if err != nil {
		return nil, err
	}
	var candidates []state.RestartCandidate
	for _, assignment := range assignments {
		failures, err := s.failuresInARow(ctx, assignment.Generation)
		if err != nil {
			return nil, err
		}
		candidates = append(candidates, state.RestartCandidate{Assignment: assignment, Failures: failures})
	}
	return candidates, nil
}

func (s *Store) failuresInARow(ctx context.Context, head state.Generation) ([]state.ProcessFailure, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT p.started_at, t.occurred_at, t.recorded_at, p.ever_ready FROM generations g
		JOIN generation_processes p ON p.scope = g.scope AND p.slot_id = g.slot_id AND p.generation_id = g.id
		JOIN process_terminals t ON t.scope = g.scope AND t.slot_id = g.slot_id AND t.generation_id = g.id
		WHERE g.scope = ? AND g.slot_id = ? AND g.origin_version = (SELECT origin_version FROM generations WHERE scope = g.scope AND slot_id = g.slot_id AND id = ?)
		ORDER BY g.version DESC LIMIT ?`,
		head.Scope, head.SlotID, head.ID, maxListedFailures)
	if err != nil {
		return nil, fmt.Errorf("list process failures: %w", err)
	}
	defer rows.Close()
	var failures []state.ProcessFailure
	for rows.Next() {
		var started, failed, recorded string
		var failure state.ProcessFailure
		if err := rows.Scan(&started, &failed, &recorded, &failure.EverReady); err != nil {
			return nil, fmt.Errorf("read process failure: %w", err)
		}
		if failure.StartedAt, err = time.Parse(time.RFC3339Nano, started); err != nil {
			return nil, fmt.Errorf("read process start: %w", err)
		}
		if failure.FailedAt, err = time.Parse(time.RFC3339Nano, failed); err != nil {
			return nil, fmt.Errorf("read process failure time: %w", err)
		}
		if failure.RecordedAt, err = time.Parse(time.RFC3339Nano, recorded); err != nil {
			return nil, fmt.Errorf("read process failure receipt time: %w", err)
		}
		failures = append(failures, failure)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list process failures: %w", err)
	}
	return failures, nil
}

// RestartAssigned replaces a failed generation with a successor on the same
// node. One transaction records the restart operation, the generation and its
// assignment, so no unfinished restart can remain. The operation is complete at
// once: it orders the restart, and the successor's process shows the outcome.
// The version of the successor is the slot's next one, also when a newer version
// is starting, and it does not replace that version. A generation that did not
// fail, was already restarted, whose version was never ready or is given up
// conflicts, also after a lost response.
func (s *Store) RestartAssigned(ctx context.Context, request state.RestartAssignedRequest) (state.NodeAssignment, error) {
	assignment, err := s.restartAssigned(ctx, request)
	if err != nil && ctx.Err() != nil {
		return state.NodeAssignment{}, ctx.Err()
	}
	return assignment, err
}

func (s *Store) restartAssigned(ctx context.Context, request state.RestartAssignedRequest) (state.NodeAssignment, error) {
	if strings.TrimSpace(request.OperationID) == "" || len(request.Intent) == 0 {
		return state.NodeAssignment{}, errors.New("a restart requires an operation ID and a creation intent")
	}
	result, err := json.Marshal(struct {
		GenerationID string `json:"generation-id"`
	}{request.OperationID})
	if err != nil {
		return state.NodeAssignment{}, fmt.Errorf("encode restart result: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.NodeAssignment{}, fmt.Errorf("begin restart: %w", err)
	}
	defer tx.Rollback()
	previous, err := scanNodeAssignment(tx.QueryRowContext(ctx, nodeAssignmentQuery+`WHERE a.node_id = ? AND a.scope = ? AND a.slot_id = ? AND a.generation_id = ?
		AND `+generationNeedsRestart, request.NodeID, request.Scope, request.SlotID, request.PreviousGenerationID))
	if errors.Is(err, sql.ErrNoRows) {
		return state.NodeAssignment{}, state.ErrConflict
	}
	if err != nil {
		return state.NodeAssignment{}, fmt.Errorf("read failed assignment: %w", err)
	}
	key := restartKeyPrefix + previous.Generation.ID
	if _, err := tx.ExecContext(ctx, `INSERT INTO operations (id, scope, key_hash, kind, intent, status, result) VALUES (?, ?, ?, ?, ?, 'succeeded', ?)`,
		request.OperationID, request.Scope, key, state.RestartOperationKind, request.Intent, result); err != nil {
		return state.NodeAssignment{}, fmt.Errorf("record restart operation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO generations (scope, slot_id, id, operation_id, key_hash, intent, origin_version, deploy_version, version)
		SELECT scope, slot_id, ?, ?, ?, ?, origin_version, deploy_version, (SELECT MAX(version) + 1 FROM generations WHERE scope = g.scope AND slot_id = g.slot_id)
		FROM generations g WHERE scope = ? AND slot_id = ? AND id = ?`,
		request.OperationID, request.OperationID, key, request.Intent, request.Scope, request.SlotID, previous.Generation.ID); err != nil {
		return state.NodeAssignment{}, fmt.Errorf("record restarted generation: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO node_assignments (scope, slot_id, generation_id, node_id, version)
		SELECT ?, ?, ?, ?, MAX(version) + 1 FROM node_assignments WHERE node_id = ?`,
		request.Scope, request.SlotID, request.OperationID, request.NodeID, request.NodeID); err != nil {
		return state.NodeAssignment{}, fmt.Errorf("assign restarted generation: %w", err)
	}
	assignment, err := scanNodeAssignment(tx.QueryRowContext(ctx, nodeAssignmentQuery+`WHERE a.scope = ? AND a.slot_id = ? AND a.generation_id = ?`,
		request.Scope, request.SlotID, request.OperationID))
	if err != nil {
		return state.NodeAssignment{}, fmt.Errorf("read restarted assignment: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return state.NodeAssignment{}, fmt.Errorf("commit restart: %w", err)
	}
	return assignment, nil
}
