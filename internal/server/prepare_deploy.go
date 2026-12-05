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

// PrepareDeploy rebuilds a plan for a pending, currently selected deploy. An
// execution owner must recheck the versions when claiming work.
func PrepareDeploy(ctx context.Context, store pendingDeployReader, operationID string) (PreparedDeploy, error) {
	pending, err := store.GetPendingDeploy(ctx, operationID)
	if err != nil {
		return PreparedDeploy{}, err
	}
	project, err := parseDeployManifest(pending.Manifest)
	if err != nil {
		return PreparedDeploy{}, err
	}
	plan, err := planDeploy(project, pending.Project.Name)
	if err != nil {
		return PreparedDeploy{}, err
	}
	return PreparedDeploy{
		Project: pending.Project, ClusterID: pending.ClusterID, Selection: pending.Selection,
		OperationVersion: pending.OperationVersion, Plan: *plan,
	}, nil
}
