package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

func TestRestartAssignedKeepsTheSlotOnItsNode(t *testing.T) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	declaration, _, _ := enrollmentFixture(t, store)
	node := enrolledNode(t, store, declaration.ClusterID, "a")
	project := registeredProject(t, store, "production", "shop")
	first := admittedSlot(t, store, project, "web/0", "web-1", 0)
	first.NodeID = node.ID
	if _, _, err := store.AssignGeneration(ctx, first); err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC().Add(-time.Hour)
	// run records a process of a generation that fails after the given time.
	run := func(id string, ready bool, cause state.ProcessTerminalCause) {
		t.Helper()
		process := state.ProcessObservation{Scope: project.ID, SlotID: "web/0", GenerationID: id, IdempotencyKey: "bind", Identity: []byte("process-" + id), StartedAt: started, EverReady: ready}
		if _, _, err := store.RecordProcess(ctx, process); err != nil {
			t.Fatal(err)
		}
		if cause == "" {
			return
		}
		if _, _, err := store.RecordProcessTerminal(ctx, state.ProcessTerminalObservation{Scope: project.ID, SlotID: "web/0", GenerationID: id, IdempotencyKey: "end",
			Identity: process.Identity, StartedAt: started, Terminal: state.ProcessTerminal{Cause: cause, OccurredAt: started.Add(time.Minute), Evidence: []byte("{}")}}); err != nil {
			t.Fatal(err)
		}
	}
	candidates := func() []state.RestartCandidate {
		t.Helper()
		list, err := store.ListRestartCandidates(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		return list
	}
	restart := func(previous, operation string) error {
		_, err := store.RestartAssigned(ctx, state.RestartAssignedRequest{NodeID: node.ID, Scope: project.ID, SlotID: "web/0",
			PreviousGenerationID: previous, OperationID: operation, Intent: []byte("intent-" + operation)})
		return err
	}
	lists := func(moment string, running, retiring int) {
		t.Helper()
		assigned, err := store.ListNodeAssignments(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		retired, err := store.ListNodeRetirements(ctx, node.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(assigned) != running || len(retired) != retiring {
			t.Fatalf("%s: %d assignments and %d retirements, want %d and %d", moment, len(assigned), len(retired), running, retiring)
		}
	}

	if len(candidates()) != 0 || !errors.Is(restart("web-1", "op-early"), state.ErrConflict) {
		t.Fatal("a slot without a failure can be restarted")
	}
	run("web-1", true, state.ProcessUnhealthy)
	list := candidates()
	if len(list) != 1 || list[0].Assignment.Generation.ID != "web-1" || len(list[0].Failures) != 1 || !list[0].Failures[0].FailedAt.Equal(started.Add(time.Minute)) ||
		time.Since(list[0].Failures[0].RecordedAt).Abs() > time.Minute {
		t.Fatalf("failed slot is not a candidate: %+v", list)
	}
	if err := restart("web-1", "op-2"); err != nil {
		t.Fatal(err)
	}
	if err := restart("web-1", "op-again"); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("one failure was restarted twice: %v", err)
	}
	head, err := store.CurrentGeneration(ctx, project.ID, "web/0")
	if err != nil || head.ID != "op-2" || head.Version != 2 || string(head.Intent) != "intent-op-2" {
		t.Fatalf("restarted slot head: %+v, %v", head, err)
	}
	if op, err := store.Get(ctx, project.ID, "op-2"); err != nil || op.Kind != state.RestartOperationKind || op.Status != state.OperationSucceeded {
		t.Fatalf("restart operation: %+v, %v", op, err)
	}

	// The successor waits until the failed instance is gone.
	lists("before retirement", 0, 1)
	if err := store.RecordNodeRetirement(ctx, node.ID, 1, false); err != nil {
		t.Fatal(err)
	}
	lists("after retirement", 1, 0)

	// A restarted process that exits while starting is restarted again, unlike
	// a deploy, and the history shows both failures.
	run("op-2", false, state.InstanceLost)
	if list := candidates(); len(list) != 1 || len(list[0].Failures) != 2 {
		t.Fatalf("repeated failure: %+v", list)
	}
	if err := restart("op-2", "op-3"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordNodeRetirement(ctx, node.ID, 2, false); err != nil {
		t.Fatal(err)
	}
	// So is one that misses its startup deadline: the version worked before.
	run("op-3", false, state.ProcessStartupTimeout)
	lists("missed startup deadline", 0, 1)
	list = candidates()
	if len(list) != 1 || len(list[0].Failures) != 3 {
		t.Fatalf("missed startup deadline: %+v", list)
	}
	for i, ready := range []bool{false, false, true} {
		if list[0].Failures[i].EverReady != ready {
			t.Fatalf("failure %d was ready: %v, want %v", i, !ready, ready)
		}
	}
	if err := restart("op-3", "op-4"); err != nil {
		t.Fatal(err)
	}
	lists("before the timed out instance is gone", 0, 1)
	if err := store.RecordNodeRetirement(ctx, node.ID, 3, false); err != nil {
		t.Fatal(err)
	}
	lists("after the timed out instance is gone", 1, 0)
}

func TestFailedFirstStartIsNotRestarted(t *testing.T) {
	for _, cause := range []state.ProcessTerminalCause{state.ProcessExited, state.ProcessStartupTimeout} {
		t.Run(string(cause), func(t *testing.T) { testFailedFirstStartIsNotRestarted(t, cause) })
	}
}

func testFailedFirstStartIsNotRestarted(t *testing.T, cause state.ProcessTerminalCause) {
	ctx := context.Background()
	store := openStore(t, filepath.Join(t.TempDir(), "state.db"))
	declaration, _, _ := enrollmentFixture(t, store)
	node := enrolledNode(t, store, declaration.ClusterID, "a")
	project := registeredProject(t, store, "production", "shop")
	request := admittedSlot(t, store, project, "web/0", "web-1", 0)
	request.NodeID = node.ID
	if _, _, err := store.AssignGeneration(ctx, request); err != nil {
		t.Fatal(err)
	}
	started := time.Now().UTC()
	process := state.ProcessObservation{Scope: project.ID, SlotID: "web/0", GenerationID: "web-1", IdempotencyKey: "bind", Identity: []byte("process"), StartedAt: started}
	if _, _, err := store.RecordProcess(ctx, process); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordProcessTerminal(ctx, state.ProcessTerminalObservation{Scope: project.ID, SlotID: "web/0", GenerationID: "web-1", IdempotencyKey: "end",
		Identity: process.Identity, StartedAt: started, Terminal: state.ProcessTerminal{Cause: cause, OccurredAt: started, Evidence: []byte("{}")}}); err != nil {
		t.Fatal(err)
	}
	if list, err := store.ListRestartCandidates(ctx, node.ID); err != nil || len(list) != 0 {
		t.Fatalf("a failed deploy is a restart candidate: %+v, %v", list, err)
	}
}
