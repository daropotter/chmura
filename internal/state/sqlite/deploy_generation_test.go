package sqlite_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func firstDeployGeneration(project state.Project, accepted state.DeployAcceptance) state.DeployGenerationRequest {
	return state.DeployGenerationRequest{
		SpaceID: project.SpaceID, RevisionID: accepted.Selection.RevisionID,
		RevisionVersion: accepted.Selection.Version, OperationVersion: accepted.Operation.Version + 1,
		Generation: state.GenerationRequest{
			Scope: project.ID, SlotID: "web/0", ID: "first-generation", OperationID: accepted.Operation.ID,
			IdempotencyKey: "admit", Intent: []byte(`{"image":"resolved-image","node":"node-a"}`),
		},
	}
}

func TestAdmitDeployGenerationBindsCurrentStartedDeploy(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project := registeredProject(t, store, "production", "shop")
	accepted, _, err := store.AcceptDeploy(ctx, deployRequest(project, "deploy"))
	if err != nil {
		t.Fatal(err)
	}
	request := firstDeployGeneration(project, accepted)
	if _, created, err := store.AdmitDeployGeneration(ctx, request); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("pending deploy admitted a generation: created=%v error=%v", created, err)
	}
	if _, started, err := store.StartDeploy(ctx, startRequest(project, accepted, "start")); err != nil || !started {
		t.Fatalf("start: started=%v error=%v", started, err)
	}
	for _, edit := range []func(*state.DeployGenerationRequest){
		func(r *state.DeployGenerationRequest) { r.RevisionID = "other-revision" },
		func(r *state.DeployGenerationRequest) { r.RevisionVersion++ },
		func(r *state.DeployGenerationRequest) { r.OperationVersion++ },
	} {
		wrong := request
		edit(&wrong)
		if _, created, err := store.AdmitDeployGeneration(ctx, wrong); !errors.Is(err, state.ErrConflict) || created {
			t.Fatalf("mismatched admission: created=%v error=%v", created, err)
		}
	}
	if _, created, err := store.AdmitGeneration(ctx, request.Generation); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("unguarded admission: created=%v error=%v", created, err)
	}
	admitted, created, err := store.AdmitDeployGeneration(ctx, request)
	if err != nil || !created || admitted.ID != request.Generation.ID || admitted.Version != 1 || string(admitted.Intent) != string(request.Generation.Intent) {
		t.Fatalf("first admission: %+v created=%v error=%v", admitted, created, err)
	}
	changed := request
	changed.Generation.Intent = []byte(`{"image":"different-image","node":"node-b"}`)
	if _, created, err := store.AdmitDeployGeneration(ctx, changed); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("changed placement replay: created=%v error=%v", created, err)
	}
	changed = request
	changed.Generation.SlotID = "web/1"
	if _, created, err := store.AdmitDeployGeneration(ctx, changed); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("second slot admission: created=%v error=%v", created, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if _, changed, err := store.Update(ctx, state.OperationUpdate{
		Scope: project.ID, OperationID: accepted.Operation.ID, IdempotencyKey: "finish",
		ExpectedVersion: request.OperationVersion, Status: state.OperationCanceled, Result: []byte(`{}`),
	}); err != nil || !changed {
		t.Fatalf("complete deploy: changed=%v error=%v", changed, err)
	}
	nextRequest := deployRequest(project, "next")
	nextRequest.ExpectedVersion, nextRequest.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
	next, _, err := store.AcceptDeploy(ctx, nextRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.StartDeploy(ctx, startRequest(project, next, "start")); err != nil {
		t.Fatal(err)
	}
	occupied := firstDeployGeneration(project, next)
	occupied.Generation.ID, occupied.Generation.IdempotencyKey = "next-generation", "admit-next"
	if _, created, err := store.AdmitDeployGeneration(ctx, occupied); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("occupied slot admission: created=%v error=%v", created, err)
	}
	if got, created, err := store.AdmitDeployGeneration(ctx, request); err != nil || created || got.ID != admitted.ID || string(got.Intent) != string(admitted.Intent) {
		t.Fatalf("historical replay: %+v created=%v error=%v", got, created, err)
	}
}

func TestAdmitDeployGenerationConcurrentSlots(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	first, second := openStore(t, path), openStore(t, path)
	project := registeredProject(t, first, "production", "shop")
	accepted, _, err := first.AcceptDeploy(ctx, deployRequest(project, "deploy"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := first.StartDeploy(ctx, startRequest(project, accepted, "start")); err != nil {
		t.Fatal(err)
	}
	type result struct {
		created bool
		err     error
	}
	ready, results := make(chan struct{}), make(chan result, 2)
	for i, store := range []*sqlite.Store{first, second} {
		go func() {
			request := firstDeployGeneration(project, accepted)
			request.Generation.SlotID = fmt.Sprintf("web/%d", i)
			<-ready
			_, created, err := store.AdmitDeployGeneration(ctx, request)
			results <- result{created, err}
		}()
	}
	close(ready)
	a, b := <-results, <-results
	if b.created {
		a, b = b, a
	}
	if !a.created || a.err != nil || b.created || !errors.Is(b.err, state.ErrConflict) {
		t.Fatalf("expected one generation for the deploy: %+v %+v", a, b)
	}
}

func TestAdmitDeployGenerationRejectsSupersededStart(t *testing.T) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	project := registeredProject(t, store, "production", "shop")
	first, _, err := store.AcceptDeploy(ctx, deployRequest(project, "first"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.StartDeploy(ctx, startRequest(project, first, "start")); err != nil {
		t.Fatal(err)
	}
	next := deployRequest(project, "next")
	next.ExpectedVersion, next.ExpectedRevisionID = first.Selection.Version, first.Selection.RevisionID
	if _, _, err := store.AcceptDeploy(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, created, err := store.AdmitDeployGeneration(ctx, firstDeployGeneration(project, first)); !errors.Is(err, state.ErrConflict) || created {
		t.Fatalf("superseded generation: created=%v error=%v", created, err)
	}
	if _, err := store.CurrentGeneration(ctx, project.ID, "web/0"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("superseded start changed the slot: %v", err)
	}
}

func TestAdmittedDeployHasItsNodeFromTheStart(t *testing.T) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	declaration, _, _ := enrollmentFixture(t, store)
	project := registeredProject(t, store, "production", "shop")
	node, neighbor := enrolledNode(t, store, declaration.ClusterID, "a"), enrolledNode(t, store, declaration.ClusterID, "b")
	start := func(key string, base state.RevisionSelection) state.DeployAcceptance {
		t.Helper()
		request := deployRequest(project, key)
		request.ExpectedVersion, request.ExpectedRevisionID = base.Version, base.RevisionID
		accepted, _, err := store.AcceptDeploy(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := store.StartDeploy(ctx, startRequest(project, accepted, "start-"+key)); err != nil {
			t.Fatal(err)
		}
		return accepted
	}
	assigned := func(want ...string) {
		t.Helper()
		assignments, err := store.ListNodeAssignments(ctx, node.ID)
		var got []string
		for _, assignment := range assignments {
			got = append(got, assignment.Generation.ID)
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("node has %v, want %v, error=%v", got, want, err)
		}
	}

	first := start("first", state.RevisionSelection{})
	request := firstDeployGeneration(project, first)
	request.NodeID = "node_unknown"
	if _, admitted, err := store.AdmitDeployGeneration(ctx, request); admitted || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("admission for an unknown node: admitted=%v error=%v", admitted, err)
	}
	if generations, err := store.ListCurrentGenerations(ctx, project.ID); err != nil || len(generations) != 0 {
		t.Fatalf("a generation without its node remained: %+v error=%v", generations, err)
	}
	request.NodeID = node.ID
	for _, created := range []bool{true, false} {
		if _, admitted, err := store.AdmitDeployGeneration(ctx, request); err != nil || admitted != created {
			t.Fatalf("admission for a node: admitted=%v, want %v, error=%v", admitted, created, err)
		}
		assigned(request.Generation.ID)
	}
	request.NodeID = neighbor.ID
	if _, admitted, err := store.AdmitDeployGeneration(ctx, request); admitted || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("another node took over: admitted=%v error=%v", admitted, err)
	}

	// An earlier release could stop between the admission and the assignment.
	request = firstDeployGeneration(project, start("second", first.Selection))
	request.Generation.ID, request.Generation.IdempotencyKey, request.Generation.ExpectedVersion = "second-generation", "admit-second", 1
	if _, admitted, err := store.AdmitDeployGeneration(ctx, request); err != nil || !admitted {
		t.Fatalf("second admission: admitted=%v error=%v", admitted, err)
	}
	assigned()
	request.NodeID = node.ID
	if _, admitted, err := store.AdmitDeployGeneration(ctx, request); err != nil || admitted {
		t.Fatalf("repeated admission: admitted=%v error=%v", admitted, err)
	}
	assigned(request.Generation.ID)
}
