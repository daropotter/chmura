package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

// AdmitGeneration appends immutable desired intent using an explicit slot
// version and a running same-scope operation. One operation admits at most one
// generation per slot. Matching retries return the current head with false,
// even after later admissions or operation completion; they never restore it.
// A canceled/lost response can follow commit; retry the same request to recover.
// Admission is not runtime execution permission, a lease or physical fencing.
func (s *Store) AdmitGeneration(ctx context.Context, request state.GenerationRequest) (state.Generation, bool, error) {
	generation, created, err := s.admitGeneration(ctx, request, "", nil)
	if err != nil && ctx.Err() != nil {
		return state.Generation{}, false, ctx.Err()
	}
	return generation, created, err
}

func (s *Store) admitGeneration(ctx context.Context, request state.GenerationRequest, restartPrevious string, deploy *state.DeployGenerationRequest) (state.Generation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Generation{}, false, err
	}
	if strings.TrimSpace(request.Scope) == "" || strings.TrimSpace(request.SlotID) == "" || strings.TrimSpace(request.ID) == "" ||
		strings.TrimSpace(request.OperationID) == "" || strings.TrimSpace(request.IdempotencyKey) == "" ||
		request.ExpectedVersion < 0 || request.ExpectedVersion == math.MaxInt64 || len(request.Intent) == 0 {
		return state.Generation{}, false, errors.New("generation admission requires scope, slot, identity, operation, key, nonnegative version and canonical intent")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.Generation{}, false, fmt.Errorf("begin generation admission: %w", err)
	}
	defer tx.Rollback()
	currentDeploy := true
	if deploy != nil {
		currentDeploy, err = checkDeployGeneration(ctx, tx, *deploy)
		if err != nil {
			return state.Generation{}, false, err
		}
	}
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	keyHash := hex.EncodeToString(key[:])
	if deploy != nil {
		keyHash = deployGenerationKeyPrefix + keyHash
	}
	stored, err := scanGeneration(tx.QueryRowContext(ctx, `SELECT `+generationColumns+` FROM generations WHERE scope = ? AND slot_id = ? AND key_hash = ?`, request.Scope, request.SlotID, keyHash))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, false, fmt.Errorf("read generation admission: %w", err)
	}
	if err == nil {
		if stored.ID != request.ID || stored.OperationID != request.OperationID || stored.Version-1 != request.ExpectedVersion || !bytes.Equal(stored.Intent, request.Intent) {
			return state.Generation{}, false, state.ErrConflict
		}
		if restartPrevious != "" {
			if _, err := restartSnapshot(ctx, tx, stored, restartPrevious, false); err != nil {
				return state.Generation{}, false, err
			}
		}
		// An earlier release assigned the generation in a second step.
		if deploy != nil && deploy.NodeID != "" {
			if _, _, err := assignGeneration(ctx, tx, deploy.NodeID, stored); err != nil {
				return state.Generation{}, false, err
			}
		}
		head, err := scanGeneration(tx.QueryRowContext(ctx, desiredGenerationQuery, request.Scope, request.SlotID))
		if err != nil {
			return state.Generation{}, false, fmt.Errorf("read current generation: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return state.Generation{}, false, fmt.Errorf("confirm generation admission: %w", err)
		}
		return head, false, nil
	}
	var status state.OperationStatus
	var kind string
	var version int64
	err = tx.QueryRowContext(ctx, `SELECT status, kind, version FROM operations WHERE scope = ? AND id = ?`, request.Scope, request.OperationID).Scan(&status, &kind, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, false, state.ErrNotFound
	}
	if err != nil {
		return state.Generation{}, false, fmt.Errorf("read generation operation: %w", err)
	}
	if status != state.OperationRunning {
		return state.Generation{}, false, state.ErrConflict
	}
	if deploy != nil {
		if !currentDeploy || version != deploy.OperationVersion {
			return state.Generation{}, false, state.ErrConflict
		}
		if err := checkFirstDeployGeneration(ctx, tx, request); err != nil {
			return state.Generation{}, false, err
		}
	} else if kind == "deploy" {
		accepted, err := isAcceptedDeploy(ctx, tx, request.Scope, request.OperationID)
		if err != nil {
			return state.Generation{}, false, err
		}
		if accepted {
			return state.Generation{}, false, fmt.Errorf("accepted deploy requires guarded generation admission: %w", state.ErrConflict)
		}
	}
	head, err := scanGeneration(tx.QueryRowContext(ctx, currentGenerationQuery, request.Scope, request.SlotID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, false, fmt.Errorf("read slot head: %w", err)
	}
	if head.Version != request.ExpectedVersion {
		return state.Generation{}, false, state.ErrConflict
	}
	if restartPrevious != "" {
		candidate := state.Generation{Scope: request.Scope, SlotID: request.SlotID, ID: request.ID, OperationID: request.OperationID,
			Version: request.ExpectedVersion + 1, Intent: request.Intent}
		if _, err := restartSnapshot(ctx, tx, candidate, restartPrevious, true); err != nil {
			return state.Generation{}, false, err
		}
	}
	var deployVersion any
	if deploy != nil {
		deployVersion = deploy.RevisionVersion
	}
	generation, err := scanGeneration(tx.QueryRowContext(ctx, `INSERT INTO generations (scope, slot_id, id, operation_id, key_hash, version, intent, origin_version, deploy_version)
		VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, COALESCE((SELECT origin_version FROM generations WHERE scope = ?1 AND slot_id = ?2 AND id = ?8), ?6),
			COALESCE(?9, (SELECT deploy_version FROM generations WHERE scope = ?1 AND slot_id = ?2 AND id = ?8)))
		ON CONFLICT DO NOTHING RETURNING `+generationColumns,
		request.Scope, request.SlotID, request.ID, request.OperationID, keyHash, request.ExpectedVersion+1, request.Intent, restartPrevious, deployVersion))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, false, state.ErrConflict
	}
	if err != nil {
		return state.Generation{}, false, fmt.Errorf("admit generation: %w", err)
	}
	if deploy != nil && deploy.NodeID != "" {
		if _, _, err := assignGeneration(ctx, tx, deploy.NodeID, generation); err != nil {
			return state.Generation{}, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return state.Generation{}, false, fmt.Errorf("commit generation admission: %w", err)
	}
	return generation, true, nil
}

// CurrentGeneration returns the latest admitted desired generation of a slot.
func (s *Store) CurrentGeneration(ctx context.Context, scope, slot string) (state.Generation, error) {
	return generationResult(s.db.QueryRowContext(ctx, currentGenerationQuery, scope, slot))
}

// ListCurrentGenerations returns the latest admitted generation of every slot
// in the scope, also of slots that the current deploy does not use.
func (s *Store) ListCurrentGenerations(ctx context.Context, scope string) ([]state.Generation, error) {
	return s.listGenerations(ctx, scope, `g.version = (SELECT MAX(version) FROM generations WHERE scope = g.scope AND slot_id = g.slot_id)`)
}

func (s *Store) listGenerations(ctx context.Context, scope, condition string) ([]state.Generation, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+generationColumns+` FROM generations g WHERE scope = ? AND `+condition+` ORDER BY slot_id`, scope)
	if err != nil {
		return nil, fmt.Errorf("list generations: %w", err)
	}
	defer rows.Close()
	var generations []state.Generation
	for rows.Next() {
		generation, err := scanGeneration(rows)
		if err != nil {
			return nil, fmt.Errorf("read listed generation: %w", err)
		}
		generations = append(generations, generation)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list generations: %w", err)
	}
	return generations, nil
}

// ListRenamedWithoutNode returns the generations that a deploy under another
// application name replaces, but that no node was given. Earlier releases left
// them when the server itself had started the application. The search for another
// name may read all newer deploys, so it comes last.
func (s *Store) ListRenamedWithoutNode(ctx context.Context, scope string) ([]state.Generation, error) {
	return s.listGenerations(ctx, scope, `NOT `+generationIsAssigned+` AND NOT `+generationIsReplaced+` AND `+applicationIsRenamed)
}

// GetGeneration reads immutable history within the already authorized scope/slot.
func (s *Store) GetGeneration(ctx context.Context, scope, slot, id string) (state.Generation, error) {
	return generationResult(s.db.QueryRowContext(ctx, `SELECT `+generationColumns+` FROM generations WHERE scope = ? AND slot_id = ? AND id = ?`, scope, slot, id))
}

const generationColumns = "scope, slot_id, id, operation_id, version, intent"
const currentGenerationQuery = `SELECT ` + generationColumns + ` FROM generations WHERE scope = ? AND slot_id = ? ORDER BY version DESC LIMIT 1`

// desiredGenerationQuery reads the generation that nothing replaced. It differs
// from the latest one after an earlier version restarted during an update.
const desiredGenerationQuery = `SELECT ` + generationColumns + ` FROM generations WHERE scope = ? AND slot_id = ? ORDER BY origin_version DESC, version DESC LIMIT 1`

func scanGeneration(row interface{ Scan(...any) error }) (state.Generation, error) {
	var generation state.Generation
	err := row.Scan(&generation.Scope, &generation.SlotID, &generation.ID, &generation.OperationID, &generation.Version, &generation.Intent)
	return generation, err
}

func generationResult(row *sql.Row) (state.Generation, error) {
	generation, err := scanGeneration(row)
	if errors.Is(err, sql.ErrNoRows) {
		return state.Generation{}, state.ErrNotFound
	}
	if err != nil {
		return state.Generation{}, fmt.Errorf("read generation: %w", err)
	}
	return generation, nil
}
