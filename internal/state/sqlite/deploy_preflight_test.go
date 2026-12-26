package sqlite_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
)

func TestFailPendingDeployChecksCurrentPendingVersionAndReplays(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project := registeredProject(t, store, "test", "shop")
	first, _, err := store.AcceptDeploy(ctx, deployRequest(project, "first"))
	if err != nil {
		t.Fatal(err)
	}
	secondRequest := deployRequest(project, "second")
	secondRequest.ExpectedVersion, secondRequest.ExpectedRevisionID = first.Selection.Version, first.Selection.RevisionID
	second, _, err := store.AcceptDeploy(ctx, secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	failure := state.DeployPreflightFailure{Selection: first.Selection, SpaceID: project.SpaceID,
		OperationVersion: first.Operation.Version, IdempotencyKey: "preflight", Cause: state.DeployUnsupportedPlan}
	if _, changed, err := store.FailPendingDeploy(ctx, failure); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("superseded deploy failed: changed=%v error=%v", changed, err)
	}
	failure.Selection, failure.OperationVersion = second.Selection, second.Operation.Version
	final, changed, err := store.FailPendingDeploy(ctx, failure)
	if err != nil || !changed || final.Status != state.OperationFailed || final.Version != second.Operation.Version+1 ||
		!bytes.Contains(final.Result, []byte(state.DeployUnsupportedPlan)) {
		t.Fatalf("pending deploy did not fail: %+v changed=%v error=%v", final, changed, err)
	}
	next := deployRequest(project, "next")
	next.ExpectedVersion, next.ExpectedRevisionID = second.Selection.Version, second.Selection.RevisionID
	third, _, err := store.AcceptDeploy(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if op, changed, err := store.FailPendingDeploy(ctx, failure); err != nil || changed || op.Status != final.Status || !bytes.Equal(op.Result, final.Result) {
		t.Fatalf("failed deploy replay: %+v changed=%v error=%v", op, changed, err)
	}
	failure.Cause = state.DeployImageDigestRequired
	if _, changed, err := store.FailPendingDeploy(ctx, failure); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("changed reason reused receipt: changed=%v error=%v", changed, err)
	}
	running, _, err := store.StartDeploy(ctx, startRequest(project, third, "start"))
	if err != nil {
		t.Fatal(err)
	}
	// A started deploy fails as long as nothing was admitted for it.
	failure.Selection, failure.OperationVersion = third.Selection, third.Operation.Version
	if _, changed, err := store.FailPendingDeploy(ctx, failure); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("started deploy failed at its pending version: changed=%v error=%v", changed, err)
	}
	failure.OperationVersion = running.Version
	if op, changed, err := store.FailPendingDeploy(ctx, failure); err != nil || !changed || op.Status != state.OperationFailed {
		t.Fatalf("started deploy did not fail: %+v changed=%v error=%v", op, changed, err)
	}
	if progress, err := store.GetDeployProgress(ctx, running.ID); err != nil || progress.FailureCause != string(failure.Cause) {
		t.Fatalf("started deploy does not name its cause: %+v error=%v", progress, err)
	}
	if work, err := store.ListDeployWork(ctx, "start"); err != nil || len(work) != 0 {
		t.Fatalf("failed deploy is still work: %+v error=%v", work, err)
	}

	next = deployRequest(project, "admitted")
	next.ExpectedVersion, next.ExpectedRevisionID = third.Selection.Version, third.Selection.RevisionID
	fourth, _, err := store.AcceptDeploy(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	if running, _, err = store.StartDeploy(ctx, startRequest(project, fourth, "start")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AdmitDeployGeneration(ctx, firstDeployGeneration(project, fourth)); err != nil {
		t.Fatal(err)
	}
	failure.Selection, failure.OperationVersion = fourth.Selection, running.Version
	if _, changed, err := store.FailPendingDeploy(ctx, failure); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("admitted deploy accepted a preflight failure: changed=%v error=%v", changed, err)
	}
}

func TestDeployProgressKeepsGenericFailureResultPrivate(t *testing.T) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	project := registeredProject(t, store, "test", "shop")
	deploy, _, err := store.AcceptDeploy(ctx, deployRequest(project, "deploy"))
	if err != nil {
		t.Fatal(err)
	}
	failed, _, err := store.Update(ctx, state.OperationUpdate{
		Scope: project.ID, OperationID: deploy.Operation.ID, ExpectedVersion: deploy.Operation.Version,
		IdempotencyKey: "deploy-preflight-failure:generic", Status: state.OperationFailed,
		Result: []byte(`{"cause":"unsupported-plan","detail":"private result"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	progress, err := store.GetDeployProgress(ctx, failed.ID)
	if err != nil || progress.Status != state.OperationFailed || progress.FailureCause != "" {
		t.Fatalf("read deploy progress: %+v, error=%v", progress, err)
	}
	status, err := store.GetProjectDeployStatus(ctx, project.SpaceID, project.ID)
	if err != nil || status.Operation.Status != state.OperationFailed || status.Operation.FailureCause != "" {
		t.Fatalf("read project deploy status: %+v, error=%v", status, err)
	}
}
