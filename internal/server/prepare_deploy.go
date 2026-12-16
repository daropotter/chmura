package server

import (
	"context"

	"github.com/daropotter/chmura/internal/deployment"
	"github.com/daropotter/chmura/internal/state"
)

// PreparedDeploy binds a portable instance plan to the accepted revision and
// operation version used to derive it.
type PreparedDeploy struct {
	Project          state.Project
	ClusterID        string
	Selection        state.RevisionSelection
	OperationVersion int64
	Plan             deployment.InstancePlan
}

type pendingDeployReader interface {
	GetPendingDeploy(context.Context, string) (state.PendingDeploy, error)
}

type deployStarter interface {
	StartDeploy(context.Context, state.DeployStart) (state.Operation, bool, error)
}

// PrepareDeploy rebuilds a plan for a pending, currently selected deploy. An
// execution owner must recheck the versions when claiming work.
func PrepareDeploy(ctx context.Context, store pendingDeployReader, operationID string) (PreparedDeploy, error) {
	pending, err := store.GetPendingDeploy(ctx, operationID)
	if err != nil {
		return PreparedDeploy{}, err
	}
	return prepareDeploy(pending.Project, pending.ClusterID, pending.Selection, pending.OperationVersion, pending.Manifest)
}

func prepareDeploy(target state.Project, clusterID string, selection state.RevisionSelection, version int64, manifest []byte) (PreparedDeploy, error) {
	project, err := parseDeployManifest(manifest)
	if err != nil {
		return PreparedDeploy{}, err
	}
	plan, err := planDeploy(project, target.Name)
	if err != nil {
		return PreparedDeploy{}, err
	}
	return PreparedDeploy{
		Project: target, ClusterID: clusterID, Selection: selection, OperationVersion: version, Plan: *plan,
	}, nil
}

// StartPreparedDeploy records a guarded start using the versions captured by
// preparation. The boolean distinguishes a new start from receipt replay.
func StartPreparedDeploy(ctx context.Context, store deployStarter, prepared PreparedDeploy, idempotencyKey string) (state.Operation, bool, error) {
	return store.StartDeploy(ctx, deployStart(prepared, idempotencyKey))
}

func deployStart(prepared PreparedDeploy, idempotencyKey string) state.DeployStart {
	return state.DeployStart{
		SpaceID: prepared.Project.SpaceID, ProjectID: prepared.Project.ID,
		OperationID: prepared.Selection.OperationID, OperationVersion: prepared.OperationVersion,
		RevisionID: prepared.Selection.RevisionID, RevisionVersion: prepared.Selection.Version,
		IdempotencyKey: idempotencyKey,
	}
}
