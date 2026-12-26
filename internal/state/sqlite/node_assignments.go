package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

const nodeAssignmentColumns = `a.node_id, p.space_id, a.version, g.scope, g.slot_id, g.id, g.operation_id, g.version, g.intent`
const nodeAssignmentQuery = `SELECT ` + nodeAssignmentColumns + `, 0 ` + nodeAssignmentRows
const nodeAssignmentRows = `FROM node_assignments a JOIN generations g ON g.scope = a.scope AND g.slot_id = a.slot_id AND g.id = a.generation_id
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
	assignment, created, err := assignGeneration(ctx, tx, request.NodeID, state.Generation{Scope: request.Scope, SlotID: request.SlotID, ID: request.GenerationID})
	if err != nil || !created {
		return assignment, false, err
	}
	if err := tx.Commit(); err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("commit node assignment: %w", err)
	}
	return assignment, true, nil
}

// assignGeneration records the assignment of an admitted generation in tx, or
// returns the one that the node already has.
func assignGeneration(ctx context.Context, tx *sql.Tx, nodeID string, generation state.Generation) (state.NodeAssignment, bool, error) {
	read := func() (state.NodeAssignment, error) {
		return scanNodeAssignment(tx.QueryRowContext(ctx, nodeAssignmentQuery+`WHERE a.scope = ? AND a.slot_id = ? AND a.generation_id = ?`,
			generation.Scope, generation.SlotID, generation.ID))
	}
	prior, err := read()
	if err == nil {
		if prior.NodeID != nodeID {
			return state.NodeAssignment{}, false, state.ErrConflict
		}
		return prior, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state.NodeAssignment{}, false, fmt.Errorf("read node assignment: %w", err)
	}
	var sameCluster, current bool
	err = tx.QueryRowContext(ctx, `SELECT n.cluster_id = s.cluster_id, NOT `+generationIsReplaced+`
		FROM generations g JOIN projects p ON p.id = g.scope JOIN spaces s ON s.id = p.space_id JOIN nodes n ON n.id = ?
		WHERE g.scope = ? AND g.slot_id = ? AND g.id = ?`,
		nodeID, generation.Scope, generation.SlotID, generation.ID).Scan(&sameCluster, &current)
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
		generation.Scope, generation.SlotID, generation.ID, nodeID, nodeID); err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("record node assignment: %w", err)
	}
	assignment, err := read()
	if err != nil {
		return state.NodeAssignment{}, false, fmt.Errorf("read recorded node assignment: %w", err)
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

// These conditions describe a generation g of a slot. A version is a deploy's
// generation with all its restarts: they share origin_version. Versions follow
// each other by origin_version, and the runs of one version by version. A later
// run of an earlier version therefore never replaces a later version.
//
// A project has one application, and its slot is named after it. A deploy that
// renames the application therefore continues in another slot, and deploy_version
// orders the versions of different slots.
const (
	// A newer version, or a restart of the same one, took over.
	generationIsReplaced = `EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id
		AND (later.origin_version > g.origin_version OR later.origin_version = g.origin_version AND later.version > g.version))`
	generationIsRestarted = `EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id
		AND later.origin_version = g.origin_version AND later.version > g.version)`
	versionWasReady = `EXISTS (SELECT 1 FROM generations run JOIN generation_processes p ON p.scope = run.scope AND p.slot_id = run.slot_id AND p.generation_id = run.id
		WHERE run.scope = g.scope AND run.slot_id = g.slot_id AND run.origin_version = g.origin_version AND p.ever_ready = 1)`
	newerVersionExists = `(EXISTS (SELECT 1 FROM generations later WHERE later.scope = g.scope AND later.slot_id = g.slot_id
		AND later.origin_version > g.origin_version) OR ` + applicationIsRenamed + `)`
	applicationIsRenamed = `EXISTS (SELECT 1 FROM generations renamed WHERE renamed.scope = g.scope
		AND renamed.deploy_version > g.deploy_version AND renamed.slot_id <> g.slot_id)`
	generationIsAssigned = `EXISTS (SELECT 1 FROM node_assignments a WHERE a.scope = g.scope AND a.slot_id = g.slot_id AND a.generation_id = g.id)`
	newerVersionWasReady = `(EXISTS (SELECT 1 FROM generations later JOIN generation_processes p ON p.scope = later.scope AND p.slot_id = later.slot_id AND p.generation_id = later.id
		WHERE later.scope = g.scope AND later.slot_id = g.slot_id AND later.origin_version > g.origin_version AND p.ever_ready = 1)
		OR EXISTS (SELECT 1 FROM generations renamed JOIN generation_processes p ON p.scope = renamed.scope AND p.slot_id = renamed.slot_id AND p.generation_id = renamed.id
		WHERE renamed.scope = g.scope AND renamed.deploy_version > g.deploy_version AND renamed.slot_id <> g.slot_id AND p.ever_ready = 1))`
	generationIsCanceled = `EXISTS (SELECT 1 FROM operations o WHERE o.id = g.operation_id AND o.status = 'canceled')`
	generationFailed     = `EXISTS (SELECT 1 FROM process_terminals t JOIN generation_processes p USING (scope, slot_id, generation_id)
		WHERE p.scope = g.scope AND p.slot_id = g.slot_id AND p.generation_id = g.id AND p.ever_ready = 0)`
	// The deploy missed its readiness deadline. Every other failed deploy with a
	// generation recorded how its process ended.
	deployWasUnready = `(EXISTS (SELECT 1 FROM operations o WHERE o.id = g.operation_id AND o.status = 'failed')
		AND NOT EXISTS (SELECT 1 FROM process_terminals t WHERE t.scope = g.scope AND t.slot_id = g.slot_id AND t.generation_id = g.id))`
	generationTimedOut = `(EXISTS (SELECT 1 FROM process_terminals t WHERE t.scope = g.scope AND t.slot_id = g.slot_id AND t.generation_id = g.id
		AND t.cause = 'startup-timeout')
		OR ` + deployWasUnready + `)`
	// A restart runs in the same slot, so it waits until the failed instance is gone.
	generationWaitsForSlot = `EXISTS (SELECT 1 FROM generations earlier
		JOIN node_assignments e ON e.scope = earlier.scope AND e.slot_id = earlier.slot_id AND e.generation_id = earlier.id
		WHERE earlier.scope = g.scope AND earlier.slot_id = g.slot_id AND earlier.origin_version = g.origin_version
		AND earlier.version < g.version AND e.stopped_at IS NULL)`
	// A project keeps its newest version and the newest one that was ever ready, so
	// a version that works is given up only for one that works. A version stops
	// earlier when its deploy was canceled before it was ready. Of one version
	// only the latest run stays. This never reverts: a version that must stop can
	// no longer record readiness. The search for a newer ready version may read all
	// newer ones, so it comes last, when only a few generations are left.
	generationIsGivenUp = `(` + generationIsRestarted + `
		OR (NOT ` + versionWasReady + ` AND (` + newerVersionExists + ` OR ` + generationIsCanceled + `)) OR ` + newerVersionWasReady + `)`
	// The process of a run that missed its deadline must stop as well. Its
	// instance stays until the run is restarted or its version is given up, like
	// the one of a process that exited, because its logs explain the failure. An
	// application may have thousands of earlier runs, so the cheap check comes first.
	generationMustStop = `(` + generationIsRestarted + ` OR ` + generationTimedOut + ` OR ` + generationIsGivenUp + `)`
)

// ListNodeAssignments returns the assignments a node must run and supervise, in
// version order. During an update and after a failed one that includes the last
// version that worked. An assignment leaves the list when it must stop or when
// it failed to start. A restart joins the list once the instance it replaces is
// gone.
func (s *Store) ListNodeAssignments(ctx context.Context, nodeID string) ([]state.NodeAssignment, error) {
	return s.listNodeAssignments(ctx, nodeID, nodeAssignmentQuery, `NOT `+generationMustStop+` AND NOT `+generationFailed+` AND NOT `+generationWaitsForSlot)
}

// ListNodeRetirements returns the assignments whose process a node must stop,
// in version order, until RecordNodeRetirement confirms each. One that missed its
// deadline is listed twice: first to stop its process and keep its logs,
// and once it is given up, to remove them. A version that failed to start and
// whose process is gone is in neither list while it keeps its logs.
func (s *Store) ListNodeRetirements(ctx context.Context, nodeID string) ([]state.NodeAssignment, error) {
	return s.listNodeAssignments(ctx, nodeID, `SELECT `+nodeAssignmentColumns+`, NOT `+generationIsGivenUp+` `+nodeAssignmentRows,
		`a.stopped_at IS NULL AND (a.logs_kept_at IS NULL AND `+generationTimedOut+` OR `+generationIsGivenUp+`)`)
}

func (s *Store) listNodeAssignments(ctx context.Context, nodeID, query, condition string) ([]state.NodeAssignment, error) {
	if _, err := s.GetNode(ctx, nodeID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, query+`WHERE a.node_id = ? AND `+condition+` ORDER BY a.version`, nodeID)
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
// longer exists on its node, and with logsKept that the instance stays with its
// logs. Repeating it changes nothing. An assignment that may still run conflicts.
func (s *Store) RecordNodeRetirement(ctx context.Context, nodeID string, version int64, logsKept bool) error {
	stopped, err := time.Now().UTC().MarshalText()
	if err != nil {
		return fmt.Errorf("encode retirement time: %w", err)
	}
	column := "stopped_at"
	if logsKept {
		column = "logs_kept_at"
	}
	result, err := s.db.ExecContext(ctx, `UPDATE node_assignments AS a SET `+column+` = COALESCE(a.`+column+`, ?)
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
		&generation.OperationID, &generation.Version, &generation.Intent, &assignment.KeepLogs)
	return assignment, err
}
