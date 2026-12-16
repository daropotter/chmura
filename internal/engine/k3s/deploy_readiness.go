package k3s

import (
	"bytes"
	"context"
	"fmt"

	"github.com/daropotter/chmura/internal/probe"
	"github.com/daropotter/chmura/internal/state"
)

type deployReadinessStore interface {
	deployProcessStore
	SupervisionHistory
}

// AwaitDeployReadiness observes the admitted process until it satisfies the
// Chmura readiness threshold, then acknowledges the retained first readiness.
// The owner authorizes and serializes the work. Success is historical evidence
// for this process; the monitor is joined before return.
func (s Supervisor) AwaitDeployReadiness(ctx context.Context, store deployReadinessStore, selection state.DeployGenerationSelection, identity PodIdentity) (state.Process, error) {
	resume, err := s.Resolver.BindDeployProcess(ctx, store, selection, identity)
	if err != nil {
		return state.Process{}, err
	}
	process, err := retainedSupervisionProcess(ctx, store, resume)
	if err != nil {
		return state.Process{}, err
	}
	if process.EverReady {
		if _, err := store.GetCurrentDeployGeneration(ctx, selection); err != nil {
			return state.Process{}, err
		}
		if err := ctx.Err(); err != nil {
			return state.Process{}, err
		}
		return process, nil
	}

	monitor, stop := context.WithCancel(ctx)
	defer stop()
	observed := false
	outcome := s.monitor(monitor, SupervisionRequest{Instance: resume.Instance, Plan: resume.Plan}, func(value probe.Readiness) {
		if value.Ready {
			observed = true
			stop()
		}
	}, process.StartedAt)
	if err := ctx.Err(); err != nil {
		return state.Process{}, err
	}
	if !observed {
		return state.Process{}, outcome
	}

	ack, _, err := store.RecordDeployProcess(ctx, selection, state.ProcessObservation{
		Scope: process.Scope, SlotID: process.SlotID, GenerationID: process.GenerationID,
		IdempotencyKey: "deploy-first-readiness-v1", Identity: process.Identity, StartedAt: process.StartedAt, EverReady: true,
	})
	if err != nil {
		return state.Process{}, fmt.Errorf("acknowledge deploy first readiness: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return state.Process{}, err
	}
	if ack.Scope != process.Scope || ack.SlotID != process.SlotID || ack.GenerationID != process.GenerationID ||
		!bytes.Equal(ack.Identity, process.Identity) || !ack.StartedAt.Equal(process.StartedAt) || !ack.EverReady || ack.Terminal != nil {
		return state.Process{}, fmt.Errorf("deploy first readiness acknowledgement differs: %w", state.ErrConflict)
	}
	return ack, nil
}
