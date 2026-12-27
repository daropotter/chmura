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
	GetGeneration(context.Context, string, string, string) (state.Generation, error)
	GetRevision(context.Context, string, string, string) (state.Revision, error)
	ListCurrentGenerations(context.Context, string) ([]state.Generation, error)
	FailPendingDeploy(context.Context, state.DeployPreflightFailure) (state.Operation, bool, error)
	FailUnreadyDeploy(context.Context, state.UnreadyDeploy) (state.Operation, bool, error)
	AssignGeneration(context.Context, state.AssignGenerationRequest) (state.NodeAssignment, bool, error)
	ListRestartCandidates(context.Context, string) ([]state.RestartCandidate, error)
	RestartAssigned(context.Context, state.RestartAssignedRequest) (state.NodeAssignment, error)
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
	// AgentNodeID gives every deploy to the agent of this enrolled node. The
	// worker then only starts, admits and assigns the deploy, and the agent's
	// reports complete it. The worker also restarts that node's failed
	// applications. Slots and Runtime are unused.
	AgentNodeID string
	// Contacts tells what held a deploy that runs out of time, and learns what
	// holds the ones that the server runs itself. It may be nil.
	Contacts *NodeContacts
}

// Run repeats dispatch passes at the configured interval, and ends the deploys of
// a node's agent that do not become ready in time. Report receives pass errors,
// including recoverable runtime discovery errors, but the same one only once. Cancellation stops the active
// owner and waits for it to return.
func (w DeployWorker) Run(ctx context.Context, interval time.Duration, report func(error)) error {
	if err := w.validate(); err != nil {
		return err
	}
	if interval <= 0 || report == nil {
		return errors.New("deploy worker loop requires a positive interval and error reporter")
	}
	clock := &readinessClock{interval: interval}
	reports := passReports{contacts: w.Contacts}
	for ctx.Err() == nil {
		err := w.pass(ctx, clock)
		if ctx.Err() == nil {
			for _, told := range reports.next(err) {
				report(told)
			}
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

// RunOnce tries each eligible operation once and then restarts the failed
// applications that are due. A failed operation does not block other projects
// in the same pass. Only Run knows how long a deploy has been running.
func (w DeployWorker) RunOnce(ctx context.Context) error {
	return w.pass(ctx, &readinessClock{})
}

func (w DeployWorker) pass(ctx context.Context, clock *readinessClock) error {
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
	clock.observe(time.Now(), items)
	w.Contacts.keepOwn(items)
	var failures []error
	for _, item := range items {
		if err := ctx.Err(); err != nil {
			return err
		}
		ended, err := w.endOverdue(ctx, item, clock.elapsed(item))
		if err != nil {
			failures = append(failures, deployError{item.Selection.OperationID, err})
		}
		if ended {
			continue
		}
		if err := w.dispatch(ctx, item); err != nil {
			failures = append(failures, deployError{item.Selection.OperationID, err})
		}
	}
	if w.AgentNodeID != "" {
		failures = append(failures, w.restartFailed(ctx, time.Now()))
	}
	return errors.Join(failures...)
}

func (w DeployWorker) validate() error {
	if w.Store == nil || w.Place == nil || w.AgentNodeID == "" && (w.Slots == nil || w.Runtime == nil) {
		return errors.New("deploy worker requires storage, shared slots, a runtime selector and placement")
	}
	return nil
}

func (w DeployWorker) dispatch(ctx context.Context, item state.DeployWork) error {
	prepared := PreparedDeploy{Project: item.Project, ClusterID: item.ClusterID, Selection: item.Selection, OperationVersion: item.StartVersion}
	request := k3s.DeployOwnerRequest{Start: deployStart(prepared, deployWorkerStartKey), SlotID: item.SlotID, GenerationID: item.GenerationID}
	if item.GenerationID != "" {
		instance, err := k3s.LoadDeployInstanceRequest(ctx, w.Store, deployGeneration(item))
		if err != nil {
			return err
		}
		if err := w.checkNode(ctx, item); err != nil {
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
		if w.AgentNodeID == "" {
			// The server runs a first version, but it cannot retire a replaced
			// one, or one that is not ready in the declared time. The application
			// may have had another name.
			earlier, err := w.Store.ListCurrentGenerations(ctx, item.Project.ID)
			if err != nil {
				return err
			}
			if len(earlier) > 0 || prepared.ReadinessDeclared {
				return w.failPreflight(ctx, item, state.DeployAgentNodeRequired)
			}
		}
	}
	err := w.execute(ctx, item.ClusterID, request)
	if item.GenerationID == "" && errors.Is(err, k3s.ErrUnsupportedPlan) {
		return w.failPreflight(ctx, item, state.DeployUnsupportedPlan)
	}
	return err
}

// waitsForNodeError is a deploy that only the agent of another node can finish.
type waitsForNodeError string

func (e waitsForNodeError) Error() string { return string(e) }

// checkNode reports an admitted deploy that this worker cannot finish, because the
// configuration does not name its node. The node's agent finishes it. A server
// without a node takes over a project's first deploy, unless it declares a time to
// become ready. It cannot stop a version that is late, or one that an update
// replaces, which may have another name.
func (w DeployWorker) checkNode(ctx context.Context, item state.DeployWork) error {
	if w.AgentNodeID != "" && (item.NodeID == "" || item.NodeID == w.AgentNodeID) {
		return nil
	}
	if w.AgentNodeID == "" {
		admitted, err := w.Store.GetGeneration(ctx, item.Project.ID, item.SlotID, item.GenerationID)
		if err != nil {
			return err
		}
		needsNode := admitted.Version > 1
		if !needsNode {
			slots, err := w.Store.ListCurrentGenerations(ctx, item.Project.ID)
			if err != nil {
				return err
			}
			needsNode = len(slots) > 1
		}
		if !needsNode {
			if _, needsNode, err = w.readinessTimeout(ctx, item); err != nil {
				return err
			}
		}
		if !needsNode {
			return nil
		}
	}
	if item.NodeID == "" {
		return waitsForNodeError("the deploy has no node; set agent-node-id")
	}
	return waitsForNodeError("the deploy waits for the agent of node " + item.NodeID)
}

// execute runs the deploy here, or hands it to the configured agent. Both are
// idempotent, so every pass may repeat them for a running deploy.
func (w DeployWorker) execute(ctx context.Context, clusterID string, request k3s.DeployOwnerRequest) error {
	if w.AgentNodeID != "" {
		if err := w.prepareReplacement(ctx, &request); err != nil {
			return err
		}
		_, err := k3s.AdmitDeploy(ctx, w.Store, request, w.AgentNodeID)
		return err
	}
	supervisor, err := w.Runtime(ctx, clusterID)
	if err != nil {
		return err
	}
	store := &startedStore{DeployWorkerStore: w.Store, contacts: w.Contacts, operationID: request.Start.OperationID}
	_, err = (k3s.DeployOwner{Slots: w.Slots, Supervisor: supervisor}).Run(ctx, store, request)
	w.Contacts.recordOwn(request.Start.OperationID, err)
	if store.failed != nil {
		// The deploy has ended, so this is the only time to tell the operator.
		return errors.Join(err, fmt.Errorf("the application did not start: %w", store.failed))
	}
	return err
}

// prepareReplacement selects the slot version that the deploy replaces. The
// node keeps it running until the new version is ready and then stops it, so
// it must be assigned as well, even if the server itself started it earlier.
// That includes the slots of names that the application had before.
func (w DeployWorker) prepareReplacement(ctx context.Context, request *k3s.DeployOwnerRequest) error {
	project := request.Start.ProjectID
	admitted, err := w.Store.GetGeneration(ctx, project, request.SlotID, request.GenerationID)
	if err == nil {
		request.ReplacedVersion = admitted.Version - 1
		return nil
	}
	if !errors.Is(err, state.ErrNotFound) {
		return fmt.Errorf("read the admitted version: %w", err)
	}
	heads, err := w.Store.ListCurrentGenerations(ctx, project)
	if err != nil {
		return fmt.Errorf("read the versions to replace: %w", err)
	}
	for _, head := range heads {
		if head.SlotID == request.SlotID {
			request.ReplacedVersion = head.Version
		}
		_, _, err = w.Store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: w.AgentNodeID, Scope: project,
			SlotID: head.SlotID, GenerationID: head.ID})
		// A conflict means that another node already runs it and will stop it.
		if err != nil && !errors.Is(err, state.ErrConflict) {
			return fmt.Errorf("assign the version to replace: %w", err)
		}
	}
	return nil
}

func (w DeployWorker) failPreflight(ctx context.Context, item state.DeployWork, cause state.DeployPreflightCause) error {
	_, _, err := w.Store.FailPendingDeploy(ctx, state.DeployPreflightFailure{
		SpaceID: item.Project.SpaceID, Selection: item.Selection, OperationVersion: item.OperationVersion,
		IdempotencyKey: "deploy-preflight-failure-v1", Cause: cause,
	})
	return err
}
