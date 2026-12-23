package k3s

import (
	"context"
	"errors"
	"time"

	"github.com/daropotter/chmura/internal/probe"
	"github.com/daropotter/chmura/internal/state"
)

// AssignedDeployStore holds one assigned deploy generation away from the state
// database. First readiness and a terminal failure return only after the control
// plane acknowledged them. The first process binding may return earlier.
type AssignedDeployStore interface {
	deployReadinessStore
	RecordTerminal(context.Context, state.ProcessTerminalObservation) error
}

// RunAssignedDeploy creates the instance of an assigned generation, records its
// first readiness or a verified startup failure, and then supervises the
// process until it exits, its healthy rule fails or its instance is lost, which
// it records as well.
// Repeat it after an error. A process that already failed needs no work. One
// that was already ready is acknowledged again, in case the control plane did
// not finish the deploy, and its instance is never created anew.
func (s Supervisor) RunAssignedDeploy(ctx context.Context, store AssignedDeployStore, selection state.DeployGenerationSelection) error {
	process, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	if err != nil && !errors.Is(err, state.ErrNotFound) {
		return err
	}
	if err == nil && process.Terminal != nil {
		return nil
	}
	if err == nil && process.EverReady {
		if process, _, err = store.RecordDeployProcess(ctx, selection, state.ProcessObservation{Scope: process.Scope, SlotID: process.SlotID,
			GenerationID: process.GenerationID, Identity: process.Identity, StartedAt: process.StartedAt, EverReady: true}); err != nil {
			return err
		}
	} else {
		if err == nil {
			// The process is bound, so a new instance could not take its place.
			lost, err := s.lostTerminal(ctx, store, selection, process)
			if err != nil {
				return err
			}
			if lost != nil {
				return store.RecordTerminal(ctx, *lost)
			}
		}
		created, err := (Creator{Client: s.Resolver.Client}).EnsureAdmittedDeploy(ctx, store, selection)
		if err != nil {
			return err
		}
		process, err = s.AwaitDeployReadiness(ctx, store, selection, created.Identity)
		var startup *deployStartupError
		if errors.As(err, &startup) {
			return store.RecordTerminal(ctx, startup.observation)
		}
		if err != nil {
			if _, unbound := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID); errors.Is(unbound, state.ErrNotFound) {
				return errors.Join(err, s.removeRejected(ctx, created.Identity))
			}
			return err
		}
	}
	return s.superviseAssigned(ctx, store, selection, process)
}

// superviseAssigned watches a process that was ready. A gap in observation is
// not a failure: it returns as an error, and the next call observes the process
// again, so a failure during the gap is still found. Only the runtime's own
// answer that the instance is gone or stopped counts as a lost instance.
func (s Supervisor) superviseAssigned(ctx context.Context, store AssignedDeployStore, selection state.DeployGenerationSelection, process state.Process) error {
	instance, err := decodeProcessIdentity(process.Identity)
	if err != nil {
		return err
	}
	request, err := LoadDeployInstanceRequest(ctx, store, selection)
	if err != nil {
		return err
	}
	outcome := s.Resume(ctx, store, ResumeRequest{Scope: process.Scope, SlotID: process.SlotID, GenerationID: process.GenerationID,
		Instance: instance, Plan: request.Plan}, func(probe.Readiness) {})
	if err := ctx.Err(); err != nil {
		return err
	}
	terminal, err := PrepareProcessTerminal(ProcessTerminalRequest{Process: process, Instance: instance, Plan: request.Plan,
		Cause: outcome, IdempotencyKey: "assigned-terminal-v1", ObservedAt: time.Now().UTC()})
	if errors.Is(err, ErrNoTerminalEvidence) && outcome != nil {
		lost, err := s.lostTerminal(ctx, store, selection, process)
		if err != nil || lost == nil {
			return errors.Join(outcome, err)
		}
		return store.RecordTerminal(ctx, *lost)
	}
	if err != nil {
		return err
	}
	return store.RecordTerminal(ctx, terminal)
}
