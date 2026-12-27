package k3s

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/supervision"
)

// DeployOwnerStore supplies the durable steps of one accepted deploy.
// sqlite.Store implements it.
type DeployOwnerStore interface {
	deployReadinessStore
	StartDeploy(context.Context, state.DeployStart) (state.Operation, bool, error)
	AdmitDeployGeneration(context.Context, state.DeployGenerationRequest) (state.Generation, bool, error)
	CompleteDeploy(context.Context, state.DeployCompletion) (state.Operation, bool, error)
}

// DeployOwner runs one explicitly authorized deployment under a shared
// process-local slot runner. Share Slots with the other owners of that slot.
type DeployOwner struct {
	Slots      *supervision.SlotRunner
	Supervisor Supervisor
}

// DeployOwnerRequest carries the prepared start, selected first slot and
// generation, and the admitted plan, resolved image and placement. Repeat the
// same request on retry. The creation key is derived from the operation ID.
type DeployOwnerRequest struct {
	Start        state.DeployStart
	SlotID       string
	GenerationID string
	// ReplacedVersion is the slot version this deploy replaces, or zero for an
	// empty slot. The owner of the slot retires the replaced instance.
	ReplacedVersion int64
	Instance        InstanceRequest
}

// Run starts the deploy, admits its first generation, creates its instance,
// observes first readiness, and acknowledges success or verified startup
// failure. Pending runtime discovery and ambiguous writes return to the caller
// for exact retry. A completed retry uses durable receipts without contacting k3s.
func (o DeployOwner) Run(ctx context.Context, store DeployOwnerStore, request DeployOwnerRequest) (state.Operation, error) {
	if err := ctx.Err(); err != nil {
		return state.Operation{}, err
	}
	if o.Slots == nil || store == nil || o.Supervisor.Resolver.Client == nil ||
		strings.TrimSpace(request.GenerationID) == "" || !utf8.ValidString(request.GenerationID) {
		return state.Operation{}, errors.New("deploy owner requires shared slots, storage, a runtime client and a UTF-8 generation ID")
	}
	intent, err := EncodeDeployGenerationIntent(request.Start.OperationID, request.Instance)
	if err != nil {
		return state.Operation{}, err
	}
	var result state.Operation
	err = o.Slots.Run(ctx, request.Start.ProjectID, request.SlotID, func(ctx context.Context) error {
		var runErr error
		result, runErr = o.run(ctx, store, request, intent)
		return runErr
	})
	if err != nil {
		return state.Operation{}, err
	}
	if err := ctx.Err(); err != nil {
		return state.Operation{}, err
	}
	return result, nil
}

// admittedDeploy is a started deploy with its generation. Completed
// means that an exact retry found an already finished operation.
type admittedDeploy struct {
	operation      state.Operation
	runningVersion int64
	completed      bool
	selection      state.DeployGenerationSelection
}

// deployAdmissionStore holds the durable steps before execution.
type deployAdmissionStore interface {
	StartDeploy(context.Context, state.DeployStart) (state.Operation, bool, error)
	AdmitDeployGeneration(context.Context, state.DeployGenerationRequest) (state.Generation, bool, error)
}

// AdmitDeploy starts the deploy, admits its generation and gives it to the node
// in the same step, without running it. Repeat the same request on retry.
func AdmitDeploy(ctx context.Context, store deployAdmissionStore, request DeployOwnerRequest, nodeID string) (state.DeployGenerationSelection, error) {
	intent, err := EncodeDeployGenerationIntent(request.Start.OperationID, request.Instance)
	if err != nil {
		return state.DeployGenerationSelection{}, err
	}
	admitted, err := admitDeploy(ctx, store, request, nodeID, intent)
	return admitted.selection, err
}

func admitDeploy(ctx context.Context, store deployAdmissionStore, request DeployOwnerRequest, nodeID string, intent []byte) (admittedDeploy, error) {
	start := request.Start
	op, _, err := store.StartDeploy(ctx, start)
	if err != nil {
		return admittedDeploy{}, fmt.Errorf("acknowledge deploy start: %w", err)
	}
	runningVersion := start.OperationVersion + 1
	completed := (op.Status == state.OperationSucceeded || op.Status == state.OperationFailed) &&
		op.Version == runningVersion+1 && len(op.Result) > 0
	running := op.Status == state.OperationRunning && op.Version == runningVersion && len(op.Result) == 0
	if op.ID != start.OperationID || op.Scope != start.ProjectID || op.Kind != "deploy" || (!running && !completed) {
		return admittedDeploy{}, fmt.Errorf("deploy start did not acknowledge running or completed work: %w", state.ErrConflict)
	}

	selection := state.DeployGenerationSelection{SpaceID: start.SpaceID, ProjectID: start.ProjectID,
		SlotID: request.SlotID, GenerationID: request.GenerationID, OperationID: start.OperationID}
	generation, admitted, err := store.AdmitDeployGeneration(ctx, state.DeployGenerationRequest{
		SpaceID: start.SpaceID, RevisionID: start.RevisionID, RevisionVersion: start.RevisionVersion, OperationVersion: runningVersion, NodeID: nodeID,
		Generation: state.GenerationRequest{Scope: selection.ProjectID, SlotID: selection.SlotID, ID: selection.GenerationID,
			OperationID: selection.OperationID, IdempotencyKey: "deploy-admit-v1/" + selection.OperationID,
			ExpectedVersion: request.ReplacedVersion, Intent: intent},
	})
	if err != nil {
		return admittedDeploy{}, fmt.Errorf("acknowledge deploy generation: %w", err)
	}
	if completed {
		// A replay verifies the immutable admission request but can return a newer slot head.
		if admitted {
			return admittedDeploy{}, fmt.Errorf("completed deploy admitted a new generation: %w", state.ErrConflict)
		}
	} else if generation.Scope != selection.ProjectID || generation.SlotID != selection.SlotID ||
		generation.ID != selection.GenerationID || generation.OperationID != selection.OperationID ||
		generation.Version != request.ReplacedVersion+1 || !bytes.Equal(generation.Intent, intent) {
		return admittedDeploy{}, fmt.Errorf("deploy admission did not acknowledge the selected generation: %w", state.ErrConflict)
	}
	return admittedDeploy{operation: op, runningVersion: runningVersion, completed: completed, selection: selection}, nil
}

func (o DeployOwner) run(ctx context.Context, store DeployOwnerStore, request DeployOwnerRequest, intent []byte) (state.Operation, error) {
	admitted, err := admitDeploy(ctx, store, request, "", intent)
	if err != nil {
		return state.Operation{}, err
	}
	op, runningVersion, completed, selection := admitted.operation, admitted.runningVersion, admitted.completed, admitted.selection
	completion := state.DeployCompletion{Selection: selection, OperationVersion: runningVersion, IdempotencyKey: "deploy-complete-v1"}
	if completed {
		if op.Status == state.OperationFailed {
			failure, err := recoverDeployStartupFailure(ctx, store, selection)
			if err != nil {
				return state.Operation{}, err
			}
			completion.Failure = &failure
		}
	} else {
		created, err := (Creator{Client: o.Supervisor.Resolver.Client}).EnsureAdmittedDeploy(ctx, store, selection)
		if err != nil {
			return state.Operation{}, err
		}
		if _, err := o.Supervisor.AwaitDeployReadiness(ctx, store, selection, created.Identity); err != nil {
			var startup *deployStartupError
			if !errors.As(err, &startup) {
				return state.Operation{}, o.Supervisor.afterFailedStart(ctx, store, selection, created.Identity, err)
			}
			completion.Failure = &startup.observation
		}
	}
	if completion.Failure != nil {
		completion.StartProblem = TerminalStartProblem(completion.Failure.Terminal)
	}
	result, changed, err := store.CompleteDeploy(ctx, completion)
	if err != nil {
		return state.Operation{}, fmt.Errorf("acknowledge deploy completion: %w", err)
	}
	expected := state.OperationSucceeded
	if completion.Failure != nil {
		expected = state.OperationFailed
	}
	if result.ID != op.ID || result.Scope != op.Scope || result.Kind != op.Kind || !bytes.Equal(result.Intent, op.Intent) ||
		result.Status != expected || result.Version != runningVersion+1 || len(result.Result) == 0 ||
		(completed && (changed || !bytes.Equal(result.Result, op.Result))) {
		return state.Operation{}, fmt.Errorf("deploy completion acknowledgement differs: %w", state.ErrConflict)
	}
	return result, nil
}

func recoverDeployStartupFailure(ctx context.Context, store DeployOwnerStore, selection state.DeployGenerationSelection) (state.ProcessTerminalObservation, error) {
	process, err := store.GetProcess(ctx, selection.ProjectID, selection.SlotID, selection.GenerationID)
	if err != nil {
		return state.ProcessTerminalObservation{}, fmt.Errorf("recover deploy startup terminal: %w", err)
	}
	if process.Terminal == nil || process.EverReady {
		return state.ProcessTerminalObservation{}, fmt.Errorf("failed deploy lacks a startup terminal receipt: %w", state.ErrConflict)
	}
	return state.ProcessTerminalObservation{
		Scope: process.Scope, SlotID: process.SlotID, GenerationID: process.GenerationID,
		Identity: process.Identity, StartedAt: process.StartedAt,
		IdempotencyKey: deployStartupTerminalKey, Terminal: *process.Terminal,
	}, nil
}
