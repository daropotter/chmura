package sqlite_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func startRequest(project state.Project, accepted state.DeployAcceptance, key string) state.DeployStart {
	return state.DeployStart{
		SpaceID: project.SpaceID, ProjectID: project.ID, OperationID: accepted.Operation.ID,
		RevisionID: accepted.Selection.RevisionID, RevisionVersion: accepted.Selection.Version,
		OperationVersion: accepted.Operation.Version, IdempotencyKey: key,
	}
}

func TestStartDeployChecksSelectionAndRetainsReceipt(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project := registeredProject(t, store, "production", "shop")
	first, _, err := store.AcceptDeploy(ctx, deployRequest(project, "first"))
	if err != nil {
		t.Fatal(err)
	}
	superseded := startRequest(project, first, "start")
	request := deployRequest(project, "second")
	request.ExpectedVersion, request.ExpectedRevisionID = first.Selection.Version, first.Selection.RevisionID
	second, _, err := store.AcceptDeploy(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, started, err := store.StartDeploy(ctx, superseded); !errors.Is(err, state.ErrConflict) || started {
		t.Fatalf("superseded start: started=%v, error=%v", started, err)
	}
	start := startRequest(project, second, "start")
	standalone, _, err := store.Accept(ctx, state.Submission{Scope: project.ID, Kind: "deploy", IdempotencyKey: "standalone", Intent: []byte(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*state.DeployStart)
		want error
	}{
		{"wrong revision", func(r *state.DeployStart) { r.RevisionID = first.Selection.RevisionID }, state.ErrConflict},
		{"wrong selection version", func(r *state.DeployStart) { r.RevisionVersion++ }, state.ErrConflict},
		{"wrong operation version", func(r *state.DeployStart) { r.OperationVersion++ }, state.ErrConflict},
		{"wrong space", func(r *state.DeployStart) { r.SpaceID = "other-space" }, state.ErrNotFound},
		{"standalone operation", func(r *state.DeployStart) { r.OperationID = standalone.ID }, state.ErrNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := start
			tc.edit(&invalid)
			if got, started, err := store.StartDeploy(ctx, invalid); !errors.Is(err, tc.want) || started || got.ID != "" {
				t.Fatalf("rejected start: started=%v, error=%v, want %v", started, err, tc.want)
			}
		})
	}
	if _, changed, err := store.Update(ctx, progressUpdate(second.Operation, "start", state.OperationRunning, "")); !errors.Is(err, state.ErrConflict) || changed {
		t.Fatalf("unguarded deploy start: changed=%v, error=%v", changed, err)
	}
	running, started, err := store.StartDeploy(ctx, start)
	if err != nil || !started || running.ID != second.Operation.ID || running.Status != state.OperationRunning || running.Version != second.Operation.Version+1 {
		t.Fatalf("start current deploy: %+v, started=%v, error=%v", running, started, err)
	}
	if _, changed, err := store.Update(ctx, progressUpdate(running, "start", state.OperationSucceeded, "{}")); err != nil || !changed {
		t.Fatalf("finish with same key in progress namespace: changed=%v, error=%v", changed, err)
	}
	request.IdempotencyKey = "third"
	request.ExpectedVersion, request.ExpectedRevisionID = second.Selection.Version, second.Selection.RevisionID
	if _, _, err := store.AcceptDeploy(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if got, started, err := store.StartDeploy(ctx, start); err != nil || started || got.Status != state.OperationSucceeded || got.Version != running.Version+1 {
		t.Fatalf("historical retry: %+v, started=%v, error=%v", got, started, err)
	}
	changed := start
	changed.RevisionVersion++
	if _, started, err := store.StartDeploy(ctx, changed); !errors.Is(err, state.ErrConflict) || started {
		t.Fatalf("changed retry: started=%v, error=%v", started, err)
	}
}

func TestStartDeployConcurrentAttempts(t *testing.T) {
	for _, sameKey := range []bool{false, true} {
		t.Run(fmt.Sprintf("same-key=%t", sameKey), func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "state.db")
			first, second := openStore(t, path), openStore(t, path)
			project := registeredProject(t, first, "production", "shop")
			accepted, _, err := first.AcceptDeploy(ctx, deployRequest(project, "deploy"))
			if err != nil {
				t.Fatal(err)
			}
			type result struct {
				op      state.Operation
				started bool
				err     error
			}
			goAtOnce := make(chan struct{})
			results := make(chan result, 2)
			for i, store := range []*sqlite.Store{first, second} {
				key := "start"
				if !sameKey {
					key = fmt.Sprintf("start-%d", i)
				}
				go func() {
					<-goAtOnce
					op, started, err := store.StartDeploy(ctx, startRequest(project, accepted, key))
					results <- result{op, started, err}
				}()
			}
			close(goAtOnce)
			a, b := <-results, <-results
			if b.started {
				a, b = b, a
			}
			if a.err != nil || !a.started || b.started || a.op.Status != state.OperationRunning || a.op.Version != 2 {
				t.Fatalf("expected one committed start: %+v %+v", a, b)
			}
			if sameKey {
				if b.err != nil || b.op.ID != a.op.ID || b.op.Version != a.op.Version {
					t.Fatalf("duplicate start did not recover its receipt: %+v", b)
				}
			} else if !errors.Is(b.err, state.ErrConflict) || b.op.ID != "" {
				t.Fatalf("competing start did not conflict: %+v", b)
			}
		})
	}
}
