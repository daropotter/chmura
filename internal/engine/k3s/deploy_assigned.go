package k3s

import (
	"context"
	"errors"

	"github.com/daropotter/chmura/internal/state"
)

// AssignedDeployStore holds one assigned deploy generation away from the state
// database. First readiness and a startup failure return only after the control
// plane acknowledged them. The first process binding may return earlier.
type AssignedDeployStore interface {
	deployReadinessStore
	RecordStartupFailure(context.Context, state.ProcessTerminalObservation) error
}

// RunAssignedDeploy creates the instance of an assigned generation, waits for
// its first readiness, and records readiness or a verified startup failure.
// Repeat it after an error. A process that already failed needs no work. One
// that was already ready is only acknowledged again, in case the control plane
// did not finish the deploy, and its instance is never created anew.
func (s Supervisor) RunAssignedDeploy(ctx context.Context, store AssignedDeployStore, selection state.DeployGenerationSelection) error {
	process, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	switch {
	case errors.Is(err, state.ErrNotFound):
	case err != nil:
		return err
	case process.Terminal != nil:
		return nil
	case process.EverReady:
		_, _, err := store.RecordDeployProcess(ctx, selection, state.ProcessObservation{Scope: process.Scope, SlotID: process.SlotID,
			GenerationID: process.GenerationID, Identity: process.Identity, StartedAt: process.StartedAt, EverReady: true})
		return err
	}
	created, err := (Creator{Client: s.Resolver.Client}).EnsureAdmittedDeploy(ctx, store, selection)
	if err != nil {
		return err
	}
	_, err = s.AwaitDeployReadiness(ctx, store, selection, created.Identity)
	var startup *deployStartupError
	if errors.As(err, &startup) {
		return store.RecordStartupFailure(ctx, startup.observation)
	}
	return err
}
