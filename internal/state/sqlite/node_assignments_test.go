package sqlite_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// admittedSlot appends the next generation of a project slot.
func admittedSlot(t *testing.T, store *sqlite.Store, project state.Project, slot, id string, base int64) state.AssignGenerationRequest {
	t.Helper()
	ctx := context.Background()
	op, _, err := store.Accept(ctx, state.Submission{Scope: project.ID, IdempotencyKey: "operation-" + id, Kind: "deploy", Intent: []byte(`{"slot":"` + slot + `"}`)})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Update(ctx, progressUpdate(op, "start", state.OperationRunning, "")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.AdmitGeneration(ctx, state.GenerationRequest{Scope: project.ID, SlotID: slot, ID: id, OperationID: op.ID,
		IdempotencyKey: "generation-" + id, ExpectedVersion: base, Intent: []byte(`{"id":"` + id + `"}`)}); err != nil {
		t.Fatal(err)
	}
	return state.AssignGenerationRequest{Scope: project.ID, SlotID: slot, GenerationID: id}
}

// enrolledNode joins one more node to room-a of the declared cluster.
func enrolledNode(t *testing.T, store *sqlite.Store, clusterID, name string) state.Node {
	t.Helper()
	ctx := context.Background()
	digest := sha256.Sum256([]byte("token-" + name))
	if _, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{ClusterID: clusterID, Location: "room-a",
		IdempotencyKey: "issue-" + name, TokenDigest: digest, ExpiresAt: time.Now().Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	node, _, err := store.RedeemNodeJoinToken(ctx, state.RedeemNodeJoinTokenRequest{TokenDigest: digest,
		PublicKeyDigest: sha256.Sum256([]byte("key-" + name)), IdempotencyKey: "join-" + name})
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestNodeAssignmentsOrderCurrentGenerationsAcrossReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, _, _ := enrollmentFixture(t, store)
	project := registeredProject(t, store, "production", "shop")
	node, neighbor := enrolledNode(t, store, declaration.ClusterID, "a"), enrolledNode(t, store, declaration.ClusterID, "b")

	assign := func(node state.Node, request state.AssignGenerationRequest) state.NodeAssignment {
		t.Helper()
		request.NodeID = node.ID
		assignment, created, err := store.AssignGeneration(ctx, request)
		if err != nil || !created || assignment.NodeID != node.ID || assignment.Generation.ID != request.GenerationID ||
			assignment.Generation.SlotID != request.SlotID || len(assignment.Generation.Intent) == 0 {
			t.Fatalf("assignment was not recorded: %+v created=%v error=%v", assignment, created, err)
		}
		return assignment
	}
	webRequest := admittedSlot(t, store, project, "web/0", "web-1", 0)
	web := assign(node, webRequest)
	api := assign(node, admittedSlot(t, store, project, "api/0", "api-1", 0))
	other := assign(neighbor, admittedSlot(t, store, project, "job/0", "job-1", 0))
	if web.Version != 1 || api.Version != 2 || other.Version != 1 {
		t.Fatalf("versions do not count per node: %d, %d, %d", web.Version, api.Version, other.Version)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	versions := func(node state.Node) []int64 {
		t.Helper()
		current, err := store.ListNodeAssignments(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		var result []int64
		for _, assignment := range current {
			result = append(result, assignment.Version)
		}
		return result
	}
	if got := versions(node); !slices.Equal(got, []int64{1, 2}) {
		t.Fatalf("current assignments after reopen: %v", got)
	}

	// A newer generation makes the older assignment stale before it is assigned anywhere.
	nextRequest := admittedSlot(t, store, project, "web/0", "web-2", 1)
	if got := versions(node); !slices.Equal(got, []int64{2}) {
		t.Fatalf("stale assignment is still current: %v", got)
	}
	webRequest.NodeID = node.ID
	replay, created, err := store.AssignGeneration(ctx, webRequest)
	if err != nil || created || replay.Version != web.Version || replay.Generation.ID != web.Generation.ID {
		t.Fatalf("exact retry did not recover the original assignment: %+v created=%v error=%v", replay, created, err)
	}
	if next := assign(node, nextRequest); next.Version != 3 {
		t.Fatalf("next version = %d, want 3", next.Version)
	}
	if got := versions(node); !slices.Equal(got, []int64{2, 3}) {
		t.Fatalf("current assignments after the replacement: %v", got)
	}
	if got := versions(neighbor); !slices.Equal(got, []int64{1}) {
		t.Fatalf("another node's assignments changed: %v", got)
	}
}

func TestAssignGenerationRejectsInvalidTargets(t *testing.T) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	declaration, _, _ := enrollmentFixture(t, store)
	project := registeredProject(t, store, "production", "shop")
	node, neighbor := enrolledNode(t, store, declaration.ClusterID, "a"), enrolledNode(t, store, declaration.ClusterID, "b")
	foreign := registeredCluster(t, store, "office")
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: foreign.ID, IdempotencyKey: "declare-office", Manifest: clusterManifest("room-a"),
	}); err != nil {
		t.Fatal(err)
	}
	outsider := enrolledNode(t, store, foreign.ID, "c")

	stale := admittedSlot(t, store, project, "web/0", "web-1", 0)
	current := admittedSlot(t, store, project, "web/0", "web-2", 1)
	for name, test := range map[string]struct {
		request state.AssignGenerationRequest
		node    string
		want    error
	}{
		"unknown node":       {current, "node_unknown", state.ErrNotFound},
		"unknown generation": {state.AssignGenerationRequest{Scope: project.ID, SlotID: "web/0", GenerationID: "web-9"}, node.ID, state.ErrNotFound},
		"other cluster":      {current, outsider.ID, state.ErrConflict},
		"stale generation":   {stale, node.ID, state.ErrConflict},
	} {
		test.request.NodeID = test.node
		if _, created, err := store.AssignGeneration(ctx, test.request); created || !errors.Is(err, test.want) {
			t.Errorf("%s: created=%v error=%v, want %v", name, created, err, test.want)
		}
	}
	current.NodeID = node.ID
	if assignment, created, err := store.AssignGeneration(ctx, current); err != nil || !created || assignment.Version != 1 {
		t.Fatalf("rejected requests consumed a version: %+v created=%v error=%v", assignment, created, err)
	}
	current.NodeID = neighbor.ID
	if _, created, err := store.AssignGeneration(ctx, current); created || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("one generation was assigned to a second node: created=%v error=%v", created, err)
	}
	if _, err := store.ListNodeAssignments(ctx, "node_unknown"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("listing an unknown node: %v", err)
	}
}

func TestNodeAssignmentMigrationPreservesEnrollment(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, _, _ := enrollmentFixture(t, store)
	node := enrolledNode(t, store, declaration.ClusterID, "a")
	project := registeredProject(t, store, "production", "shop")
	request := admittedSlot(t, store, project, "web/0", "web-1", 0)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("DROP TABLE node_assignments; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; PRAGMA user_version = 15;"); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	request.NodeID = node.ID
	if assignment, created, err := store.AssignGeneration(ctx, request); err != nil || !created || assignment.Version != 1 {
		t.Fatalf("schema upgrade did not retain the node and generation: %+v created=%v error=%v", assignment, created, err)
	}
}

func TestNodeRetirementsFollowReadinessAndFailure(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, _, _ := enrollmentFixture(t, store)
	node, neighbor := enrolledNode(t, store, declaration.ClusterID, "a"), enrolledNode(t, store, declaration.ClusterID, "b")
	project := registeredProject(t, store, "production", "shop")
	// Version n of the node is the slot's generation n.
	admit := func(id string, base int64) state.ProcessObservation {
		t.Helper()
		request := admittedSlot(t, store, project, "web/0", id, base)
		request.NodeID = node.ID
		if _, _, err := store.AssignGeneration(ctx, request); err != nil {
			t.Fatal(err)
		}
		return state.ProcessObservation{Scope: project.ID, SlotID: "web/0", GenerationID: id, IdempotencyKey: "observe-" + id,
			Identity: []byte("process-" + id), StartedAt: time.Now().UTC()}
	}
	observe := func(process state.ProcessObservation, ready bool) {
		t.Helper()
		process.EverReady = ready
		if _, _, err := store.RecordProcess(ctx, process); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(moment string, running, retiring []int64) {
		t.Helper()
		assigned, err := store.ListNodeAssignments(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		retired, err := store.ListNodeRetirements(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		versions := func(list []state.NodeAssignment) (result []int64) {
			for _, item := range list {
				result = append(result, item.Version)
			}
			return result
		}
		if got, want := versions(assigned), running; !slices.Equal(got, want) {
			t.Fatalf("%s: assignments %v, want %v", moment, got, want)
		}
		if got, want := versions(retired), retiring; !slices.Equal(got, want) {
			t.Fatalf("%s: retirements %v, want %v", moment, got, want)
		}
	}

	observe(admit("one", 0), true)
	expect("first version ready", []int64{1}, nil)
	two := admit("two", 1)
	expect("second version starting", []int64{1, 2}, nil)
	if err := store.RecordNodeRetirement(ctx, node.ID, 1, false); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("the serving version was recorded as stopped: %v", err)
	}
	observe(two, false)
	if _, _, err := store.RecordProcessTerminal(ctx, terminalObservation(two, state.ProcessStartupTimeout)); err != nil {
		t.Fatal(err)
	}
	expect("second version failed", []int64{1}, []int64{2})
	admit("three", 2)
	four := admit("four", 3)
	expect("third version superseded before readiness", []int64{1, 4}, []int64{2, 3})
	observe(four, true)
	expect("fourth version ready", []int64{4}, []int64{1, 2, 3})

	if err := store.RecordNodeRetirement(ctx, neighbor.ID, 1, false); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("another node's retirement was accepted: %v", err)
	}
	for range 2 {
		if err := store.RecordNodeRetirement(ctx, node.ID, 2, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	expect("second version stopped, after reopen", []int64{4}, []int64{1, 3})

	// An exited process has nothing to stop, and its logs explain the failure.
	five := admit("five", 4)
	observe(five, false)
	if _, _, err := store.RecordProcessTerminal(ctx, terminalObservation(five, state.ProcessExited)); err != nil {
		t.Fatal(err)
	}
	expect("fifth version exited during startup", []int64{4}, []int64{1, 3})
	admit("six", 5)
	expect("sixth version starting", []int64{4, 6}, []int64{1, 3, 5})
}
