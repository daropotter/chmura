package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

const (
	// A deploy has at least this long to become ready, which includes pulling its
	// image. A longer startup-timeout keeps its full time after a usual pull.
	minReadinessTimeout = 5 * time.Minute
	pullAllowance       = 3 * time.Minute
	// A longer time between two passes means that the server itself was paused.
	maxPassGap = 10 * time.Second
)

// readinessClock measures how long the worker has seen each deploy run. It is
// kept in memory: after the server was stopped or paused, agents first have to
// reconnect and deliver the reports that waited, so every deploy gets its whole
// time again.
type readinessClock struct {
	interval time.Duration // between two passes
	last     time.Time
	seen     map[string]time.Time
}

// observe notes the deploys that run at a moment and forgets all others.
func (c *readinessClock) observe(now time.Time, items []state.DeployWork) {
	// The system clock also counts the time that the machine slept.
	gap := max(now.Sub(c.last), now.Round(0).Sub(c.last.Round(0)))
	running := make(map[string]time.Time)
	for _, item := range items {
		if item.OperationVersion == item.StartVersion {
			continue // still pending
		}
		id := item.Selection.OperationID
		since, known := c.seen[id]
		if !known || gap > c.interval+maxPassGap {
			since = now
		}
		running[id] = since
	}
	c.last, c.seen = now, running
}

func (c *readinessClock) elapsed(item state.DeployWork) time.Duration {
	since, known := c.seen[item.Selection.OperationID]
	if !known {
		return 0
	}
	return c.last.Sub(since)
}

// endOverdue ends a deploy that did not become ready in time, and reports whether
// it did. It covers the deploys that a node's agent runs, or should run. A version
// that the server runs itself has no node that could stop it.
func (w DeployWorker) endOverdue(ctx context.Context, item state.DeployWork, elapsed time.Duration) (bool, error) {
	if elapsed < minReadinessTimeout {
		return false, nil
	}
	if w.AgentNodeID == "" {
		var waiting waitsForNodeError
		if item.GenerationID == "" {
			return false, nil
		}
		if err := w.checkNode(ctx, item); !errors.As(err, &waiting) {
			return false, err
		}
	}
	revision, err := w.Store.GetRevision(ctx, item.Project.SpaceID, item.Project.ID, item.Selection.RevisionID)
	if err != nil {
		return false, fmt.Errorf("read the time that the deploy has: %w", err)
	}
	prepared, err := prepareDeploy(item.Project, item.ClusterID, item.Selection, item.StartVersion, revision.Manifest)
	if err != nil {
		return false, fmt.Errorf("read the time that the deploy has: %w", err)
	}
	if elapsed < max(minReadinessTimeout, time.Duration(prepared.Plan.Health.Effective().StartupTimeout)+pullAllowance) {
		return false, nil
	}
	if item.GenerationID != "" {
		process, err := w.Store.GetProcess(ctx, item.Project.ID, item.SlotID, item.GenerationID)
		if err != nil && !errors.Is(err, state.ErrNotFound) {
			return false, err
		}
		if err == nil && process.EverReady {
			// The report was cut off after it recorded readiness.
			_, _, err := w.Store.CompleteDeploy(ctx, state.DeployCompletion{OperationVersion: item.OperationVersion, IdempotencyKey: agentCompletionKey,
				Selection: state.DeployGenerationSelection{SpaceID: item.Project.SpaceID, ProjectID: item.Project.ID,
					SlotID: item.SlotID, GenerationID: item.GenerationID, OperationID: item.Selection.OperationID}})
			return true, ignoreConflict(err)
		}
	}
	_, _, err = w.Store.FailUnreadyDeploy(ctx, state.UnreadyDeploy{SpaceID: item.Project.SpaceID, Selection: item.Selection,
		OperationVersion: item.OperationVersion, IdempotencyKey: "deploy-readiness-timeout-v1"})
	return true, ignoreConflict(err)
}

// ignoreConflict accepts that a report or a newer deploy was faster. The next
// pass sees what it recorded.
func ignoreConflict(err error) error {
	if errors.Is(err, state.ErrConflict) {
		return nil
	}
	return err
}
