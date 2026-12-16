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
	failure.Selection, failure.OperationVersion = third.Selection, running.Version
	if _, changed, err := store.FailPendingDeploy(ctx, failure); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("running deploy accepted pending failure: changed=%v error=%v", changed, err)
	}
}
