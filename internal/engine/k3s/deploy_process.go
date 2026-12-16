package k3s

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

type deployProcessStore interface {
	deployGenerationReader
	GetProcess(context.Context, string, string, string) (state.Process, error)
	RecordDeployProcess(context.Context, state.DeployGenerationSelection, state.ProcessObservation) (state.Process, bool, error)
}

// BindDeployProcess binds the process of an acknowledged deploy instance and
// returns its supervision inputs. The owner authorizes and serializes work.
func (r Resolver) BindDeployProcess(ctx context.Context, store deployProcessStore, selection state.DeployGenerationSelection, identity PodIdentity) (ResumeRequest, error) {
	request, err := LoadDeployInstanceRequest(ctx, store, selection)
	if err != nil {
		return ResumeRequest{}, err
	}
	desired, err := PrepareInstance(request)
	if err != nil {
		return ResumeRequest{}, err
	}
	if identity.Namespace != desired.Namespace || identity.PodName != desired.Name || identity.ContainerName != desired.Spec.Containers[0].Name || strings.TrimSpace(identity.PodUID) == "" {
		return ResumeRequest{}, fmt.Errorf("instance identity differs from the admitted deploy: %w", state.ErrConflict)
	}
	process, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	if errors.Is(err, state.ErrNotFound) {
		process, err = r.recordDeployBinding(ctx, store, selection, request, identity)
	}
	if err != nil {
		return ResumeRequest{}, err
	}
	if process.Scope != selection.ProjectID || process.SlotID != selection.SlotID || process.GenerationID != selection.GenerationID || process.StartedAt.IsZero() || process.Terminal != nil {
		return ResumeRequest{}, fmt.Errorf("deploy process history is mismatched or closed: %w", state.ErrConflict)
	}
	ref, err := decodeProcessIdentity(process.Identity)
	if err != nil {
		return ResumeRequest{}, err
	}
	if ref.Namespace != identity.Namespace || ref.PodName != identity.PodName || ref.PodUID != identity.PodUID || ref.ContainerName != identity.ContainerName {
		return ResumeRequest{}, fmt.Errorf("bound process differs from the deploy instance: %w", state.ErrConflict)
	}
	if _, err := store.GetCurrentDeployGeneration(ctx, selection); err != nil {
		return ResumeRequest{}, err
	}
	if err := ctx.Err(); err != nil {
		return ResumeRequest{}, err
	}
	return ResumeRequest{Scope: selection.ProjectID, SlotID: selection.SlotID, GenerationID: selection.GenerationID, Instance: ref, Plan: request.Plan}, nil
}

func (r Resolver) recordDeployBinding(ctx context.Context, store deployProcessStore, selection state.DeployGenerationSelection, request InstanceRequest, identity PodIdentity) (state.Process, error) {
	ref, started, err := r.discoverStartedInstance(ctx, request, identity)
	if err != nil {
		return state.Process{}, err
	}
	encoded, err := EncodeProcessIdentity(ref)
	if err != nil {
		return state.Process{}, err
	}
	process, _, err := store.RecordDeployProcess(ctx, selection, state.ProcessObservation{
		Scope: selection.ProjectID, SlotID: selection.SlotID, GenerationID: selection.GenerationID,
		IdempotencyKey: "deploy-bind-v1", Identity: encoded, StartedAt: started,
	})
	if err != nil {
		return state.Process{}, fmt.Errorf("acknowledge deploy process binding: %w", err)
	}
	if !bytes.Equal(process.Identity, encoded) || !process.StartedAt.Equal(started) {
		return state.Process{}, fmt.Errorf("deploy binding acknowledgement differs: %w", state.ErrConflict)
	}
	return process, nil
}
