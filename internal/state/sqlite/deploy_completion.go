package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/daropotter/chmura/internal/state"
)

const deployCompletionKeyPrefix = "deploy-complete:"

// CompleteDeploy acknowledges success with retained first readiness or commits
// verified startup failure with its terminal process receipt. Exact retries
// recover the result even after the desired revision or slot head advances.
func (s *Store) CompleteDeploy(ctx context.Context, request state.DeployCompletion) (state.Operation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, false, err
	}
	selection := request.Selection
	if strings.TrimSpace(selection.SpaceID) == "" || strings.TrimSpace(selection.SlotID) == "" || strings.TrimSpace(selection.GenerationID) == "" ||
		!utf8.ValidString(selection.SlotID) || !utf8.ValidString(selection.GenerationID) {
		return state.Operation{}, false, errors.New("deploy completion requires a space and valid UTF-8 slot and generation IDs")
	}
	status := state.OperationSucceeded
	var cause state.ProcessTerminalCause
	if failure := request.Failure; failure != nil {
		cause = failure.Terminal.Cause
		if failure.Scope != selection.ProjectID || failure.SlotID != selection.SlotID || failure.GenerationID != selection.GenerationID ||
			(cause != state.ProcessStartupTimeout && cause != state.ProcessExited && cause != state.InstanceLost) {
			return state.Operation{}, false, state.ErrConflict
		}
		status = state.OperationFailed
	}
	result, err := json.Marshal(struct {
		SlotID       string                     `json:"slot-id"`
		GenerationID string                     `json:"generation-id"`
		Cause        state.ProcessTerminalCause `json:"cause,omitempty"`
		StartProblem state.StartProblem         `json:"start-problem,omitempty"`
	}{SlotID: selection.SlotID, GenerationID: selection.GenerationID, Cause: cause, StartProblem: request.StartProblem})
	if err != nil {
		return state.Operation{}, false, fmt.Errorf("encode deploy result: %w", err)
	}
	return s.updateOperation(ctx, operationUpdate{OperationUpdate: state.OperationUpdate{
		Scope: selection.ProjectID, OperationID: selection.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: status, Result: result,
	}, complete: &request})
}

func acknowledgeDeployProcess(ctx context.Context, tx *sql.Tx, request state.DeployCompletion, replay bool) error {
	if !replay {
		if _, err := currentDeployGeneration(ctx, tx, request.Selection); err != nil {
			return err
		}
	}
	if failure := request.Failure; failure != nil {
		occurred, err := processTerminalTime(*failure)
		if err != nil {
			return err
		}
		process, _, err := recordProcessTerminalInTx(ctx, tx, *failure, occurred, !replay)
		if err != nil {
			return err
		}
		if process.EverReady {
			return fmt.Errorf("deploy process already reached first readiness: %w", state.ErrConflict)
		}
		return nil
	}
	if replay {
		return nil
	}
	return requireReadyDeploy(ctx, tx, request.Selection)
}

func requireReadyDeploy(ctx context.Context, tx *sql.Tx, selection state.DeployGenerationSelection) error {
	process, err := scanProcess(tx.QueryRowContext(ctx, selectProcess, selection.ProjectID, selection.SlotID, selection.GenerationID))
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("deploy has no bound process: %w", state.ErrConflict)
	}
	if err != nil {
		return fmt.Errorf("read deploy process for completion: %w", err)
	}
	if !process.EverReady || process.Terminal != nil {
		return fmt.Errorf("deploy process requires first readiness and open history: %w", state.ErrConflict)
	}
	return nil
}
