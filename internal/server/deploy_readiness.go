package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/state"
)

const (
	// Agents need this long to reconnect after the server started or was paused:
	// their longest usual wait and one attempt that gets no answer.
	reconnectTime = 2 * time.Minute
	// A longer time between two passes means that the server itself was paused.
	maxPassGap = 10 * time.Second
)

// readinessClock measures how long the worker has seen each deploy run. It is
// kept in memory: after the server was stopped or paused, agents first have to
// reconnect and deliver the reports that waited, so every deploy gets its whole
// time again.
type readinessClock struct {
	interval time.Duration // between two passes
	resumed  time.Time     // when the server started or was last paused
	last     time.Time
	seen     map[string]time.Time
}

// observe notes the deploys that run at a moment and forgets all others.
func (c *readinessClock) observe(now time.Time, items []state.DeployWork) {
	gap := elapsedBetween(c.last, now)
	if gap > c.interval+maxPassGap {
		c.resumed = now
	}
	running := make(map[string]time.Time)
	for _, item := range items {
		if item.OperationVersion == item.StartVersion {
			continue // still pending
		}
		id := item.Selection.OperationID
		since, known := c.seen[id]
		if !known || since.Before(c.resumed) {
			since = now
		}
		running[id] = since
	}
	c.last, c.seen = now, running
}

// elapsed is zero for as long as agents may still have to reconnect.
func (c *readinessClock) elapsed(item state.DeployWork) time.Duration {
	since, known := c.seen[item.Selection.OperationID]
	if !known || c.last.Sub(c.resumed) < reconnectTime {
		return 0
	}
	return c.last.Sub(since)
}

// elapsedBetween also counts the time that the machine slept, which only the system
// clock sees.
func elapsedBetween(start, end time.Time) time.Duration {
	return max(end.Sub(start), end.Round(0).Sub(start.Round(0)))
}

// endOverdue ends a deploy that did not become ready in time, and reports whether
// it did. It covers the deploys that a node's agent runs, or should run. A version
// that the server runs itself has no node that could stop it.
func (w DeployWorker) endOverdue(ctx context.Context, item state.DeployWork, elapsed time.Duration) (bool, error) {
	if elapsed == 0 {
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
	timeout, _, err := w.readinessTimeout(ctx, item)
	if errors.Is(err, state.ErrConflict) {
		return true, nil // it has just ended
	}
	if err != nil {
		return false, fmt.Errorf("read the time that the deploy has: %w", err)
	}
	if elapsed < timeout {
		return false, nil
	}
	selection := deployGeneration(item)
	var problem state.StartProblem
	if item.GenerationID != "" {
		process, err := w.Store.GetProcess(ctx, item.Project.ID, item.SlotID, item.GenerationID)
		if err != nil && !errors.Is(err, state.ErrNotFound) {
			return false, err
		}
		if err == nil && process.EverReady {
			// The report was cut off after it recorded readiness.
			_, _, err := w.Store.CompleteDeploy(ctx, state.DeployCompletion{Selection: selection, OperationVersion: item.OperationVersion, IdempotencyKey: agentCompletionKey})
			return true, ignoreConflict(err)
		}
		if err != nil {
			problem = w.Contacts.startProblem(item.Selection.OperationID) // no process has started
		}
	}
	_, _, err = w.Store.FailUnreadyDeploy(ctx, state.UnreadyDeploy{SpaceID: item.Project.SpaceID, Selection: item.Selection,
		OperationVersion: item.OperationVersion, IdempotencyKey: "deploy-readiness-timeout-v1", StartProblem: problem})
	return true, ignoreConflict(err)
}

// readinessTimeout is the time that a deploy has, and whether its manifest declares
// it. Another release of the server may
// not accept its manifest any more. An admitted deploy then gets the default for the
// plan that it was admitted with. One that is not cannot run at all.
func (w DeployWorker) readinessTimeout(ctx context.Context, item state.DeployWork) (timeout time.Duration, declared bool, err error) {
	revision, err := w.Store.GetRevision(ctx, item.Project.SpaceID, item.Project.ID, item.Selection.RevisionID)
	if err != nil {
		return 0, false, err
	}
	prepared, err := prepareDeploy(item.Project, item.ClusterID, item.Selection, item.StartVersion, revision.Manifest)
	if !errors.Is(err, ErrInvalidDeployManifest) {
		return prepared.ReadinessTimeout, prepared.ReadinessDeclared, err
	}
	if item.GenerationID == "" {
		return manifest.DefaultReadinessTimeout(nil), false, nil
	}
	instance, err := k3s.LoadDeployInstanceRequest(ctx, w.Store, deployGeneration(item))
	if err != nil {
		return 0, false, err
	}
	return manifest.DefaultReadinessTimeout(&instance.Plan.Health), false, nil
}

func deployGeneration(item state.DeployWork) state.DeployGenerationSelection {
	return state.DeployGenerationSelection{SpaceID: item.Project.SpaceID, ProjectID: item.Project.ID, SlotID: item.SlotID,
		GenerationID: item.GenerationID, OperationID: item.Selection.OperationID}
}

// ignoreConflict accepts that a report or a newer deploy was faster. The next
// pass sees what it recorded.
func ignoreConflict(err error) error {
	if errors.Is(err, state.ErrConflict) {
		return nil
	}
	return err
}
