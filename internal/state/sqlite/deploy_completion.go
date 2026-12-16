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

// CompleteDeploy succeeds a current single-slot deploy with retained first
// readiness and no recorded terminal process outcome. Exact retries return
// the committed result even after the desired revision or slot head advances.
func (s *Store) CompleteDeploy(ctx context.Context, request state.DeployCompletion) (state.Operation, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, false, err
	}
	selection := request.Selection
	if strings.TrimSpace(selection.SpaceID) == "" || strings.TrimSpace(selection.SlotID) == "" || strings.TrimSpace(selection.GenerationID) == "" ||
		!utf8.ValidString(selection.SlotID) || !utf8.ValidString(selection.GenerationID) {
		return state.Operation{}, false, errors.New("deploy completion requires a space and valid UTF-8 slot and generation IDs")
	}
	result, err := json.Marshal(struct {
		SlotID       string `json:"slot-id"`
		GenerationID string `json:"generation-id"`
	}{SlotID: selection.SlotID, GenerationID: selection.GenerationID})
	if err != nil {
		return state.Operation{}, false, fmt.Errorf("encode deploy result: %w", err)
	}
	return s.updateOperation(ctx, operationUpdate{OperationUpdate: state.OperationUpdate{
		Scope: selection.ProjectID, OperationID: selection.OperationID, IdempotencyKey: request.IdempotencyKey,
		ExpectedVersion: request.OperationVersion, Status: state.OperationSucceeded, Result: result,
	}, complete: &selection})
}

func requireReadyDeploy(ctx context.Context, tx *sql.Tx, selection state.DeployGenerationSelection) error {
	if _, err := currentDeployGeneration(ctx, tx, selection); err != nil {
		return err
	}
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
