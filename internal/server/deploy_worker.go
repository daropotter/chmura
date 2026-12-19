package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/daropotter/chmura/internal/engine/k3s"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/supervision"
)

const deployWorkerStartKey = "deploy-worker-start-v1"

// ErrDeployImageDigestRequired identifies a declared image a configured
// placement provider cannot use without a digest.
var ErrDeployImageDigestRequired = errors.New("deployment requires an image declared by digest")

type DeployWorkerStore interface {
	k3s.DeployOwnerStore
	ListDeployWork(context.Context, string) ([]state.DeployWork, error)
	GetRevision(context.Context, string, string, string) (state.Revision, error)
	FailPendingDeploy(context.Context, state.DeployPreflightFailure) (state.Operation, bool, error)
}

// DeployWorker dispatches current single-slot deploys. The caller authorizes
// installation access and configures one loop with its shared slot runner.
// Runtime selects the supervisor for the registered cluster. Place provides
// the explicit digest, namespace, node and allocation from the prepared plan.
type DeployWorker struct {
	Store   DeployWorkerStore
	Slots   *supervision.SlotRunner
	Runtime func(context.Context, string) (k3s.Supervisor, error)
	Place   func(context.Context, PreparedDeploy) (k3s.InstanceRequest, error)
}

// Run repeats dispatch passes at the configured interval. Report receives
// pass errors, including recoverable runtime discovery errors. Cancellation
// stops the active owner and waits for it to return.
func (w DeployWorker) Run(ctx context.Context, interval time.Duration, report func(error)) error {
	if err := w.validate(); err != nil {
		return err
	}
	if interval <= 0 || report == nil {
		return errors.New("deploy worker loop requires a positive interval and error reporter")
	}
	for ctx.Err() == nil {
		if err := w.RunOnce(ctx); err != nil && ctx.Err() == nil {
			report(err)
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// RunOnce tries each eligible operation once. A failed operation does not
// block other projects in the same pass.
func (w DeployWorker) RunOnce(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.validate(); err != nil {
		return err
	}
	items, err := w.Store.ListDeployWork(ctx, deployWorkerStartKey)
	if err != nil {
		return err
	}
	var failures []error
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.dispatch(ctx, item); err != nil {
			failures = append(failures, fmt.Errorf("deploy %s: %w", item.Selection.OperationID, err))
		}
	}
	return errors.Join(failures...)
}

func (w DeployWorker) validate() error {
	if w.Store == nil || w.Slots == nil || w.Runtime == nil || w.Place == nil {
		return errors.New("deploy worker requires storage, shared slots, a runtime selector and placement")
	}
	return nil
}

func (w DeployWorker) dispatch(ctx context.Context, item state.DeployWork) error {
	prepared := PreparedDeploy{Project: item.Project, ClusterID: item.ClusterID, Selection: item.Selection, OperationVersion: item.StartVersion}
	request := k3s.DeployOwnerRequest{Start: deployStart(prepared, deployWorkerStartKey), SlotID: item.SlotID, GenerationID: item.GenerationID}
	if item.GenerationID != "" {
		instance, err := k3s.LoadDeployInstanceRequest(ctx, w.Store, state.DeployGenerationSelection{
			SpaceID: item.Project.SpaceID, ProjectID: item.Project.ID, SlotID: item.SlotID,
			GenerationID: item.GenerationID, OperationID: item.Selection.OperationID,
		})
		if err != nil {
			return err
		}
		request.Instance = instance
	} else {
		revision, err := w.Store.GetRevision(ctx, item.Project.SpaceID, item.Project.ID, item.Selection.RevisionID)
		if err != nil {
			return err
		}
		prepared, err = prepareDeploy(item.Project, item.ClusterID, item.Selection, item.StartVersion, revision.Manifest)
		if err != nil {
			return err
		}
		instance, err := w.Place(ctx, prepared)
		if errors.Is(err, ErrDeployImageDigestRequired) {
			return w.failPreflight(ctx, item, state.DeployImageDigestRequired)
		}
		if err != nil {
			return err
		}
		instance.Plan = prepared.Plan
		request.Instance, request.SlotID, request.GenerationID = instance, prepared.Plan.ApplicationName+"/0", item.Selection.OperationID
	}
	supervisor, err := w.Runtime(ctx, item.ClusterID)
	if err != nil {
		return err
	}
	_, err = (k3s.DeployOwner{Slots: w.Slots, Supervisor: supervisor}).Run(ctx, w.Store, request)
	if item.GenerationID == "" && errors.Is(err, k3s.ErrUnsupportedPlan) {
		return w.failPreflight(ctx, item, state.DeployUnsupportedPlan)
	}
	return err
}

func (w DeployWorker) failPreflight(ctx context.Context, item state.DeployWork, cause state.DeployPreflightCause) error {
	_, _, err := w.Store.FailPendingDeploy(ctx, state.DeployPreflightFailure{
		SpaceID: item.Project.SpaceID, Selection: item.Selection, OperationVersion: item.StartVersion,
		IdempotencyKey: "deploy-preflight-failure-v1", Cause: cause,
	})
	return err
}
