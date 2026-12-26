package sqlite

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

// RecordProcess binds immutable runtime identity/start and monotonically retains
// first readiness. The boolean means a new observation receipt was committed,
// even when its facts were already known. Matching retries return stored facts.
// Fresh writes require the slot head or a generation its node must still run; historical replays grant
// no right to resume a superseded or terminal process. A terminal decision
// rejects fresh observations; old receipts return the terminal snapshot.
// A canceled/lost response may follow commit; repeat the same request to recover.
// Call outside probe callbacks.
func (s *Store) RecordProcess(ctx context.Context, request state.ProcessObservation) (state.Process, bool, error) {
	return s.recordProcessObservation(ctx, request, nil)
}

// RecordDeployProcess records an owner-verified process observation while its
// admitted deploy is current and running. Both steps use the same transaction.
func (s *Store) RecordDeployProcess(ctx context.Context, selection state.DeployGenerationSelection, request state.ProcessObservation) (state.Process, bool, error) {
	if request.Scope != selection.ProjectID || request.SlotID != selection.SlotID || request.GenerationID != selection.GenerationID {
		return state.Process{}, false, state.ErrConflict
	}
	return s.recordProcessObservation(ctx, request, &selection)
}

func (s *Store) recordProcessObservation(ctx context.Context, request state.ProcessObservation, deploy *state.DeployGenerationSelection) (state.Process, bool, error) {
	process, recorded, err := s.recordProcess(ctx, request, deploy)
	if err != nil && ctx.Err() != nil {
		return state.Process{}, false, ctx.Err()
	}
	return process, recorded, err
}

func (s *Store) recordProcess(ctx context.Context, request state.ProcessObservation, deploy *state.DeployGenerationSelection) (state.Process, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Process{}, false, err
	}
	if strings.TrimSpace(request.Scope) == "" || strings.TrimSpace(request.SlotID) == "" || strings.TrimSpace(request.GenerationID) == "" ||
		strings.TrimSpace(request.IdempotencyKey) == "" || len(request.Identity) == 0 || request.StartedAt.IsZero() {
		return state.Process{}, false, errors.New("process observation requires scope, slot, generation, key, complete identity and actual start time")
	}
	started, err := request.StartedAt.UTC().MarshalText()
	if err != nil {
		return state.Process{}, false, fmt.Errorf("encode process start time: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.Process{}, false, fmt.Errorf("begin process observation: %w", err)
	}
	defer tx.Rollback()
	if deploy != nil {
		if _, err := currentDeployGeneration(ctx, tx, *deploy); err != nil {
			return state.Process{}, false, err
		}
	}
	process, err := scanProcess(tx.QueryRowContext(ctx, selectProcess, request.Scope, request.SlotID, request.GenerationID))
	bound := err == nil
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state.Process{}, false, fmt.Errorf("read process binding: %w", err)
	}
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	keyHash := hex.EncodeToString(key[:])
	if bound {
		if !bytes.Equal(process.Identity, request.Identity) || !process.StartedAt.Equal(request.StartedAt) {
			return state.Process{}, false, state.ErrConflict
		}
		var ready bool
		err = tx.QueryRowContext(ctx, `SELECT ever_ready FROM process_observations WHERE scope = ? AND slot_id = ? AND generation_id = ? AND key_hash = ?`, request.Scope, request.SlotID, request.GenerationID, keyHash).Scan(&ready)
		if err == nil {
			if ready != request.EverReady {
				return state.Process{}, false, state.ErrConflict
			}
			if err := tx.Commit(); err != nil {
				return state.Process{}, false, fmt.Errorf("confirm process observation: %w", err)
			}
			return process, false, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return state.Process{}, false, fmt.Errorf("read process receipt: %w", err)
		}
		if process.Terminal != nil {
			return state.Process{}, false, state.ErrConflict
		}
	}
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM generations WHERE scope = ? AND slot_id = ? AND id = ?`, request.Scope, request.SlotID, request.GenerationID).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return state.Process{}, false, state.ErrNotFound
	}
	if err != nil {
		return state.Process{}, false, fmt.Errorf("read process generation: %w", err)
	}
	head, err := scanGeneration(tx.QueryRowContext(ctx, currentGenerationQuery, request.Scope, request.SlotID))
	if err != nil {
		return state.Process{}, false, fmt.Errorf("read process slot head: %w", err)
	}
	if err := checkKeptGeneration(ctx, tx, head, request.GenerationID, !bound && !request.EverReady); err != nil {
		return state.Process{}, false, err
	}
	if !bound {
		identityHash := sha256.Sum256(request.Identity)
		result, err := tx.ExecContext(ctx, `INSERT INTO generation_processes (scope, slot_id, generation_id, identity, identity_hash, started_at, ever_ready)
			VALUES (?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING`,
			request.Scope, request.SlotID, request.GenerationID, request.Identity, hex.EncodeToString(identityHash[:]), string(started), request.EverReady)
		if err != nil {
			return state.Process{}, false, fmt.Errorf("bind generation process: %w", err)
		}
		count, err := result.RowsAffected()
		if err != nil {
			return state.Process{}, false, fmt.Errorf("confirm process binding: %w", err)
		}
		if count != 1 {
			return state.Process{}, false, state.ErrConflict
		}
	} else if request.EverReady && !process.EverReady {
		_, err = tx.ExecContext(ctx, `UPDATE generation_processes SET ever_ready = 1 WHERE scope = ? AND slot_id = ? AND generation_id = ?`, request.Scope, request.SlotID, request.GenerationID)
		if err != nil {
			return state.Process{}, false, fmt.Errorf("retain first readiness: %w", err)
		}
	}
	process, err = scanProcess(tx.QueryRowContext(ctx, selectProcess, request.Scope, request.SlotID, request.GenerationID))
	if err != nil {
		return state.Process{}, false, fmt.Errorf("read retained process facts: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO process_observations (scope, slot_id, generation_id, key_hash, ever_ready) VALUES (?, ?, ?, ?, ?)`, request.Scope, request.SlotID, request.GenerationID, keyHash, request.EverReady); err != nil {
		return state.Process{}, false, fmt.Errorf("record process receipt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return state.Process{}, false, fmt.Errorf("commit process observation: %w", err)
	}
	return process, true, nil
}

// GetProcess reads binding, readiness and terminal history in one snapshot for
// the exact generation in an authorized scope.
// No row means unbound/missing, never assumed current readiness or failed startup.
func (s *Store) GetProcess(ctx context.Context, scope, slot, generation string) (state.Process, error) {
	process, err := scanProcess(s.db.QueryRowContext(ctx, selectProcess, scope, slot, generation))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Process{}, state.ErrNotFound
	}
	if err != nil {
		return state.Process{}, fmt.Errorf("read retained process: %w", err)
	}
	return process, nil
}

// checkKeptGeneration accepts facts about the slot head, or about a generation
// that a node runs behind it, unless that generation must stop. The process of one
// whose deploy ran out of time may still be bound: its logs are found by it.
func checkKeptGeneration(ctx context.Context, tx *sql.Tx, head state.Generation, id string, binding bool) error {
	var kept bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM generations g WHERE g.scope = ? AND g.slot_id = ? AND g.id = ?
		AND (g.id = ? OR `+generationIsAssigned+`)
		AND (NOT `+generationMustStop+` OR ? AND `+deployWasUnready+` AND NOT `+generationIsGivenUp+`))`, head.Scope, head.SlotID, id, head.ID, binding).Scan(&kept); err != nil {
		return fmt.Errorf("read kept generation: %w", err)
	}
	if !kept {
		return state.ErrConflict
	}
	return nil
}

const selectProcess = `SELECT p.scope, p.slot_id, p.generation_id, p.identity, p.started_at, p.ever_ready,
	t.cause, t.occurred_at, t.evidence FROM generation_processes p LEFT JOIN process_terminals t
	ON t.scope = p.scope AND t.slot_id = p.slot_id AND t.generation_id = p.generation_id
	WHERE p.scope = ? AND p.slot_id = ? AND p.generation_id = ?`

func scanProcess(row *sql.Row) (state.Process, error) {
	var process state.Process
	var started string
	var cause, occurred sql.NullString
	var evidence []byte
	if err := row.Scan(&process.Scope, &process.SlotID, &process.GenerationID, &process.Identity, &started, &process.EverReady, &cause, &occurred, &evidence); err != nil {
		return state.Process{}, err
	}
	var err error
	process.StartedAt, err = time.Parse(time.RFC3339Nano, started)
	if err != nil {
		return state.Process{}, err
	}
	if cause.Valid {
		at, err := time.Parse(time.RFC3339Nano, occurred.String)
		if err != nil {
			return state.Process{}, err
		}
		process.Terminal = &state.ProcessTerminal{Cause: state.ProcessTerminalCause(cause.String), OccurredAt: at, Evidence: evidence}
	}
	return process, err
}
