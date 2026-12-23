package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

const nodeAssignmentQuery = `SELECT a.node_id, p.space_id, a.version, g.scope, g.slot_id, g.id, g.operation_id, g.version, g.intent
	FROM node_assignments a JOIN generations g ON g.scope = a.scope AND g.slot_id = a.slot_id AND g.id = a.generation_id
	JOIN projects p ON p.id = a.scope `

// AssignGeneration gives a slot's current generation to a node of the
// project's cluster. The generation identifies the request: repeating it for
// the same node returns the original assignment with false, even after a newer
// generation, and another node conflicts. A stale generation or a node of
// another cluster conflicts. The caller checks whether the node's location is
// still declared.
func (s *Store) AssignGeneration(ctx context.Context, request state.AssignGenerationRequest) (state.NodeAssignment, bool, error) {
	assignment, created, err := s.assignGeneration(ctx, request)
	if err != nil && ctx.Err() != nil {
		return state.NodeAssignment{}, false, ctx.Err()
	}
	return assignment, created, err
}

func (s *Store) assignGeneration(ctx context.Context, request state.AssignGenerationRequest) (state.NodeAssignment, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("begin node assignment: %w", err)
	}
	defer tx.Rollback()
	read := func() (state.NodeAssignment, error) {
		return scanNodeAssignment(tx.QueryRowContext(ctx, nodeAssignmentQuery+`WHERE a.scope = ? AND a.slot_id = ? AND a.generation_id = ?`,
			request.Scope, request.SlotID, request.GenerationID))
	}
	prior, err := read()
	if err == nil {
		if prior.NodeID != request.NodeID {
			return state.NodeAssignment{}, false, state.ErrConflict
		}
		return prior, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state.NodeAssignment{}, false, fmt.Errorf("read node assignment: %w", err)
	}
	var sameCluster, current bool
	err = tx.QueryRowContext(ctx, `SELECT n.cluster_id = s.cluster_id,
			NOT EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id AND later.version > g.version)
		FROM generations g JOIN projects p ON p.id = g.scope JOIN spaces s ON s.id = p.space_id JOIN nodes n ON n.id = ?
		WHERE g.scope = ? AND g.slot_id = ? AND g.id = ?`,
		request.NodeID, request.Scope, request.SlotID, request.GenerationID).Scan(&sameCluster, &current)
	if errors.Is(err, sql.ErrNoRows) {
		return state.NodeAssignment{}, false, state.ErrNotFound
	}
	if err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("check node assignment: %w", err)
	}
	if !sameCluster || !current {
		return state.NodeAssignment{}, false, state.ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO node_assignments (scope, slot_id, generation_id, node_id, version)
		SELECT ?, ?, ?, ?, COALESCE(MAX(version), 0) + 1 FROM node_assignments WHERE node_id = ?`,
		request.Scope, request.SlotID, request.GenerationID, request.NodeID, request.NodeID); err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("record node assignment: %w", err)
	}
	assignment, err := read()
	if err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("read recorded node assignment: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("commit node assignment: %w", err)
	}
	return assignment, true, nil
}

// GetNodeAssignment reads one assignment of a node by its version, also after
// its generation stopped being current.
func (s *Store) GetNodeAssignment(ctx context.Context, nodeID string, version int64) (state.NodeAssignment, error) {
	assignment, err := scanNodeAssignment(s.db.QueryRowContext(ctx, nodeAssignmentQuery+`WHERE a.node_id = ? AND a.version = ?`, nodeID, version))
	if errors.Is(err, sql.ErrNoRows) {
		return state.NodeAssignment{}, state.ErrNotFound
	}
	if err != nil {
		return state.NodeAssignment{}, fmt.Errorf("read node assignment: %w", err)
	}
	return assignment, nil
}

const (
	generationIsReplaced = `EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id AND later.version > g.version)`
	generationFailed     = `EXISTS (SELECT 1 FROM process_terminals t JOIN generation_processes p USING (scope, slot_id, generation_id)
		WHERE p.scope = g.scope AND p.slot_id = g.slot_id AND p.generation_id = g.id AND p.ever_ready = 0)`
	generationTimedOut = `EXISTS (SELECT 1 FROM process_terminals t WHERE t.scope = g.scope AND t.slot_id = g.slot_id AND t.generation_id = g.id
		AND t.cause = 'startup-timeout')`
	generationIsRestarted = `EXISTS (SELECT 1 FROM generations next WHERE next.scope = g.scope AND next.slot_id = g.slot_id
		AND next.version = g.version + 1 AND next.key_hash GLOB '` + restartKeyPrefix + `*')`
	// A restart runs in the same slot, so it waits until the failed instance is gone.
	generationWaitsForSlot = `(g.key_hash GLOB '` + restartKeyPrefix + `*' AND EXISTS (SELECT 1 FROM generations failed
		JOIN node_assignments f ON f.scope = failed.scope AND f.slot_id = failed.slot_id AND f.generation_id = failed.id
		WHERE failed.scope = g.scope AND failed.slot_id = g.slot_id AND failed.version = g.version - 1 AND f.stopped_at IS NULL))`
	// A slot keeps its newest generation and the newest one that became ready.
	// Every other generation must stop, and so must a failed one that is being
	// restarted and one that still runs after its startup deadline. A newest generation that exited stays until it is
	// replaced, because its logs explain the failure. This never reverts: a
	// replaced generation can no longer record readiness.
	generationMustStop = `(` + generationTimedOut + ` OR ` + generationIsRestarted + ` OR (` + generationIsReplaced + ` AND (
		NOT EXISTS (SELECT 1 FROM generation_processes p WHERE p.scope = g.scope AND p.slot_id = g.slot_id AND p.generation_id = g.id AND p.ever_ready = 1)
		OR EXISTS (SELECT 1 FROM generations later JOIN generation_processes p ON p.scope = later.scope AND p.slot_id = later.slot_id AND p.generation_id = later.id
			WHERE later.scope = g.scope AND later.slot_id = g.slot_id AND later.version > g.version AND p.ever_ready = 1))))`
)

// ListNodeAssignments returns the assignments a node must run, in version
// order. An assignment leaves the list when its slot admits a newer generation,
// even before that generation is assigned, or when it failed to start. A restart
// joins the list once the instance it replaces is gone. An unlisted
// process may still have to run; see ListNodeRetirements.
func (s *Store) ListNodeAssignments(ctx context.Context, nodeID string) ([]state.NodeAssignment, error) {
	return s.listNodeAssignments(ctx, nodeID, `NOT `+generationIsReplaced+` AND NOT `+generationFailed+` AND NOT `+generationWaitsForSlot)
}

// ListNodeRetirements returns the assignments whose process a node must stop,
// in version order, until RecordNodeRetirement confirms each. A replaced
// generation that became ready stays out of both lists while no newer one is
// ready, so it keeps running during an update and after a failed one.
func (s *Store) ListNodeRetirements(ctx context.Context, nodeID string) ([]state.NodeAssignment, error) {
	return s.listNodeAssignments(ctx, nodeID, `a.stopped_at IS NULL AND `+generationMustStop)
}

func (s *Store) listNodeAssignments(ctx context.Context, nodeID, condition string) ([]state.NodeAssignment, error) {
	if _, err := s.GetNode(ctx, nodeID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, nodeAssignmentQuery+`WHERE a.node_id = ? AND `+condition+` ORDER BY a.version`, nodeID)
	if err != nil {
		return nil, fmt.Errorf("list node assignments: %w", err)
	}
	defer rows.Close()
	var assignments []state.NodeAssignment
	for rows.Next() {
		assignment, err := scanNodeAssignment(rows)
		if err != nil {
			return nil, fmt.Errorf("read node assignment: %w", err)
		}
		assignments = append(assignments, assignment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list node assignments: %w", err)
	}
	return assignments, nil
}

// RecordNodeRetirement records that the process of a retired assignment no
// longer exists on its node. Repeating it changes nothing. An assignment that
// may still run conflicts.
func (s *Store) RecordNodeRetirement(ctx context.Context, nodeID string, version int64) error {
	stopped, err := time.Now().UTC().MarshalText()
	if err != nil {
		return fmt.Errorf("encode retirement time: %w", err)
	}
	result, err := s.db.ExecContext(ctx, `UPDATE node_assignments AS a SET stopped_at = COALESCE(a.stopped_at, ?)
		FROM generations g WHERE g.scope = a.scope AND g.slot_id = a.slot_id AND g.id = a.generation_id
		AND a.node_id = ? AND a.version = ? AND `+generationMustStop, string(stopped), nodeID, version)
	if err != nil {
		return fmt.Errorf("record node retirement: %w", err)
	}
	count, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("confirm node retirement: %w", err)
	}
	if count == 1 {
		return nil
	}
	if _, err := s.GetNodeAssignment(ctx, nodeID, version); err != nil {
		return err
	}
	return state.ErrConflict
}

func scanNodeAssignment(row interface{ Scan(...any) error }) (state.NodeAssignment, error) {
	var assignment state.NodeAssignment
	generation := &assignment.Generation
	err := row.Scan(&assignment.NodeID, &assignment.SpaceID, &assignment.Version, &generation.Scope, &generation.SlotID, &generation.ID,
		&generation.OperationID, &generation.Version, &generation.Intent)
	return assignment, err
}
