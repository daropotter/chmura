package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

// slotHistory drives one slot of an agent's node through its history.
type slotHistory struct {
	t       *testing.T
	store   *sqlite.Store
	project state.Project
	node    state.Node
	slot    string
	last    state.RevisionSelection
}

func newSlotHistory(t *testing.T, path string) *slotHistory {
	store := openStore(t, path)
	declaration, _, _ := enrollmentFixture(t, store)
	return &slotHistory{t: t, slot: "web/0", store: store, node: enrolledNode(t, store, declaration.ClusterID, "a"), project: registeredProject(t, store, "production", "shop")}
}

func (h *slotHistory) deploy(id string, base int64) {
	h.t.Helper()
	request := admittedSlot(h.t, h.store, h.project, "web/0", id, base)
	request.NodeID = h.node.ID
	if _, _, err := h.store.AssignGeneration(context.Background(), request); err != nil {
		h.t.Fatal(err)
	}
}

func (h *slotHistory) observe(id string, ready bool) error {
	_, _, err := h.store.RecordProcess(context.Background(), state.ProcessObservation{Scope: h.project.ID, SlotID: h.slot, GenerationID: id,
		IdempotencyKey: map[bool]string{false: "bind", true: "ready"}[ready], Identity: []byte("process-" + id), StartedAt: historyStart, EverReady: ready})
	return err
}

func (h *slotHistory) fail(id string, cause state.ProcessTerminalCause) error {
	_, _, err := h.store.RecordProcessTerminal(context.Background(), state.ProcessTerminalObservation{Scope: h.project.ID, SlotID: h.slot, GenerationID: id,
		IdempotencyKey: "end", Identity: []byte("process-" + id), StartedAt: historyStart,
		Terminal: state.ProcessTerminal{Cause: cause, OccurredAt: historyStart.Add(time.Minute), Evidence: []byte("{}")}})
	return err
}

func (h *slotHistory) restart(previous, id string) error {
	_, err := h.store.RestartAssigned(context.Background(), state.RestartAssignedRequest{NodeID: h.node.ID, Scope: h.project.ID, SlotID: h.slot,
		PreviousGenerationID: previous, OperationID: id, Intent: []byte("intent-" + id)})
	return err
}

// stopped confirms that every retired instance is gone.
func (h *slotHistory) stopped() {
	h.t.Helper()
	list, err := h.store.ListNodeRetirements(context.Background(), h.node.ID)
	for _, item := range list {
		err = errors.Join(err, h.store.RecordNodeRetirement(context.Background(), h.node.ID, item.Version, false))
	}
	h.must(err)
}

func (h *slotHistory) must(err error) {
	h.t.Helper()
	if err != nil {
		h.t.Fatal(err)
	}
}

func (h *slotHistory) expect(moment string, assigned, retired, candidates []string) {
	h.t.Helper()
	ctx := context.Background()
	names := func(list []state.NodeAssignment, err error) (result []string) {
		h.t.Helper()
		h.must(err)
		for _, item := range list {
			result = append(result, item.Generation.ID)
		}
		return result
	}
	if got := names(h.store.ListNodeAssignments(ctx, h.node.ID)); !slices.Equal(got, assigned) {
		h.t.Fatalf("%s: assignments %v, want %v", moment, got, assigned)
	}
	if got := names(h.store.ListNodeRetirements(ctx, h.node.ID)); !slices.Equal(got, retired) {
		h.t.Fatalf("%s: retirements %v, want %v", moment, got, retired)
	}
	list, err := h.store.ListRestartCandidates(ctx, h.node.ID)
	h.must(err)
	var got []string
	for _, item := range list {
		got = append(got, item.Assignment.Generation.ID)
	}
	if !slices.Equal(got, candidates) {
		h.t.Fatalf("%s: restart candidates %v, want %v", moment, got, candidates)
	}
}

var historyStart = time.Now().UTC().Add(-time.Hour).Truncate(time.Second)

func TestFailedUpdateDuringARestartKeepsTheLastWorkingVersion(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploy("one", 0)
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	h.must(h.restart("one", "one-again"))
	h.deploy("two", 2)
	h.expect("update during a restart", []string{"two"}, []string{"one"}, nil)
	h.stopped()
	h.expect("slot free", []string{"one-again", "two"}, nil, nil)

	// The restarted version fails and restarts while the update is starting.
	h.must(h.observe("two", false))
	h.must(h.observe("one-again", false))
	h.must(h.fail("one-again", state.ProcessExited))
	h.expect("restarted version failed", []string{"two"}, nil, []string{"one-again"})
	h.must(h.restart("one-again", "one-third"))
	h.stopped()
	h.expect("both start", []string{"two", "one-third"}, nil, nil)
	h.must(h.fail("two", state.ProcessExited))
	h.expect("update failed", []string{"one-third"}, nil, nil)
	h.must(h.observe("one-third", false))
	h.must(h.observe("one-third", true))

	// The next update replaces both.
	h.deploy("three", 4)
	h.expect("next update", []string{"one-third", "three"}, []string{"two"}, nil)
	h.must(h.observe("three", false))
	h.must(h.observe("three", true))
	h.expect("next update ready", []string{"three"}, []string{"two", "one-third"}, nil)
	if err := h.observe("two", true); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("a stopped version became ready: %v", err)
	}
}

func TestUpdateBecomesReadyAfterTheEarlierVersionRestarted(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploy("one", 0)
	h.must(h.observe("one", true))
	h.deploy("two", 1)
	h.must(h.observe("two", false))
	h.must(h.fail("one", state.InstanceLost))
	h.expect("earlier version failed during the update", []string{"one", "two"}, nil, []string{"one"})
	h.must(h.restart("one", "one-again"))
	h.must(h.observe("two", true))
	h.expect("update ready", []string{"two"}, []string{"one", "one-again"}, nil)
	h.must(h.fail("two", state.ProcessUnhealthy))
	h.expect("updated version failed", []string{"two"}, []string{"one", "one-again"}, []string{"two"})
	h.must(h.restart("two", "two-again"))
	h.expect("updated version restarts", nil, []string{"one", "two", "one-again"}, nil)
}

func TestCanceledDeployStopsItsVersion(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploy("one", 0)
	h.must(h.observe("one", true))
	h.deploy("two", 1)
	h.must(h.observe("two", false))
	ctx := context.Background()
	head, err := h.store.CurrentGeneration(ctx, h.project.ID, "web/0")
	h.must(err)
	operation, err := h.store.Get(ctx, h.project.ID, head.OperationID)
	h.must(err)
	_, _, err = h.store.Update(ctx, progressUpdate(operation, "cancel", state.OperationCanceled, `{"cause":"superseded"}`))
	h.must(err)
	h.expect("canceled update", []string{"one"}, []string{"two"}, nil)
	h.stopped()
	if err := h.observe("two", true); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("a stopped version became ready: %v", err)
	}
	h.must(h.fail("one", state.ProcessExited))
	h.expect("earlier version failed afterwards", []string{"one"}, nil, []string{"one"})
}

func TestOriginMigrationFollowsEarlierRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	h.deploy("one", 0)
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	h.must(h.restart("one", "one-again"))
	h.stopped()
	h.deploy("two", 2)
	h.must(h.store.Close())
	db, err := sql.Open("sqlite", path)
	h.must(err)
	defer db.Close()
	// Schema 19 retired a pending restart as soon as an update was admitted.
	_, err = db.Exec(`UPDATE node_assignments SET stopped_at = '2026-12-23T12:00:00Z' WHERE generation_id = 'one-again';
		DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; ALTER TABLE node_assignments DROP COLUMN logs_kept_at; PRAGMA user_version = 19;`)
	h.must(err)
	h.store = openStore(t, path)
	h.expect("after the upgrade", []string{"one-again", "two"}, nil, nil)
	h.must(h.observe("one-again", true))
	h.must(h.observe("two", true))
	h.expect("update ready", []string{"two"}, []string{"one-again"}, nil)
}
