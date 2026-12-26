package server

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
)

const (
	firstRestartDelay = 10 * time.Second
	maxRestartDelay   = 5 * time.Minute
	// stableRun is how long a process that was ready must run so that its failure
	// starts a new series instead of prolonging the delay.
	stableRun = 10 * time.Minute
)

// restartFailed restarts every failed application of the agent's node whose
// delay has passed. It runs in the same loop as deploys, so a waiting deploy
// replaces a failed version first.
func (w DeployWorker) restartFailed(ctx context.Context, now time.Time) error {
	candidates, err := w.Store.ListRestartCandidates(ctx, w.AgentNodeID)
	if err != nil {
		return fmt.Errorf("list failed applications: %w", err)
	}
	var failures []error
	for _, candidate := range candidates {
		if len(candidate.Failures) == 0 || now.Before(candidate.Failures[0].RecordedAt.Add(restartDelay(candidate.Failures))) {
			continue
		}
		generation, operationID := candidate.Assignment.Generation, "op_"+rand.Text()
		intent, err := k3s.EncodeRestartIntent(generation, operationID)
		if err == nil {
			_, err = w.Store.RestartAssigned(ctx, state.RestartAssignedRequest{NodeID: w.AgentNodeID, Scope: generation.Scope, SlotID: generation.SlotID,
				PreviousGenerationID: generation.ID, OperationID: operationID, Intent: intent})
		}
		// A conflict means that the slot has already moved on.
		if err != nil && !errors.Is(err, state.ErrConflict) {
			failures = append(failures, fmt.Errorf("restart %s of project %s: %w", generation.SlotID, generation.Scope, err))
		}
	}
	return errors.Join(failures...)
}

// restartDelay is how long an application waits after its latest failure was
// recorded. The first failure restarts at once, also the one that ends a stable
// run. Each further one in a row doubles the delay. Only the length of a run uses the node's clock.
func restartDelay(failures []state.ProcessFailure) time.Duration {
	inARow := 0
	for _, failure := range failures {
		stable := failure.EverReady && failure.FailedAt.Sub(failure.StartedAt) >= stableRun
		if stable && inARow == 0 {
			return 0
		}
		inARow++
		if stable {
			break
		}
	}
	if inARow < 2 {
		return 0
	}
	delay := firstRestartDelay
	for ; inARow > 2 && delay < maxRestartDelay; inARow-- {
		delay *= 2
	}
	return min(delay, maxRestartDelay)
}
