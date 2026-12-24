package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"slices"
	"testing"

	"github.com/daropotter/chmura/internal/state"
)

// deploySlot runs one accepted deploy up to the assignment of its generation.
// The application's name gives the slot, so another slot is another name.
func (h *slotHistory) deploySlot(slot, key string) {
	h.t.Helper()
	ctx := context.Background()
	request := deployRequest(h.project, key)
	request.ExpectedVersion, request.ExpectedRevisionID = h.last.Version, h.last.RevisionID
	accepted, _, err := h.store.AcceptDeploy(ctx, request)
	h.must(err)
	h.last = accepted.Selection
	_, _, err = h.store.StartDeploy(ctx, startRequest(h.project, accepted, "start"))
	h.must(err)
	admission := firstDeployGeneration(h.project, accepted)
	admission.Generation.SlotID, admission.Generation.ID, admission.Generation.IdempotencyKey = slot, key, "admit-"+key
	if head, err := h.store.CurrentGeneration(ctx, h.project.ID, slot); err == nil {
		admission.Generation.ExpectedVersion = head.Version
	} else if !errors.Is(err, state.ErrNotFound) {
		h.t.Fatal(err)
	}
	_, _, err = h.store.AdmitDeployGeneration(ctx, admission)
	h.must(err)
	_, _, err = h.store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: h.node.ID, Scope: h.project.ID, SlotID: slot, GenerationID: key})
	h.must(err)
	h.slot = slot
}

// failDeploy completes the running deploy, whose process ended before it was ready.
func (h *slotHistory) failDeploy(id string, cause state.ProcessTerminalCause) {
	h.t.Helper()
	failure := terminalObservation(state.ProcessObservation{Scope: h.project.ID, SlotID: h.slot, GenerationID: id,
		Identity: []byte("process-" + id), StartedAt: historyStart}, cause)
	_, _, err := h.store.CompleteDeploy(context.Background(), state.DeployCompletion{OperationVersion: 2, IdempotencyKey: "start", Failure: &failure,
		Selection: state.DeployGenerationSelection{SpaceID: h.project.SpaceID, ProjectID: h.project.ID, SlotID: h.slot, GenerationID: id, OperationID: h.last.OperationID}})
	h.must(err)
}

// in selects the slot of the following observations.
func (h *slotHistory) in(slot string) *slotHistory {
	h.slot = slot
	return h
}

func (h *slotHistory) earlier(moment string, slots ...string) {
	h.t.Helper()
	status, err := h.store.GetProjectDeployStatus(context.Background(), h.project.SpaceID, h.project.ID)
	h.must(err)
	match := len(status.Earlier) == len(slots)
	for i := 0; match && i < len(slots); i++ {
		match = status.Earlier[i].SlotID == slots[i]
	}
	if !match {
		h.t.Fatalf("%s: earlier versions %+v, want slots %v", moment, status.Earlier, slots)
	}
}

func TestRenamedApplicationReplacesTheEarlierOne(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	// The slot of the old name has more versions than the one of the new name.
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.deploySlot("web/0", "two")
	h.must(h.observe("two", true))
	h.stopped()

	h.deploySlot("site/0", "renamed")
	h.must(h.observe("renamed", false))
	h.expect("new name starting", []string{"two", "renamed"}, nil, nil)
	h.earlier("new name starting", "web/0")

	// The old name serves until the new one is ready, so it is still restarted.
	h.must(h.in("web/0").fail("two", state.ProcessExited))
	h.expect("old name failed", []string{"two", "renamed"}, nil, []string{"two"})
	h.must(h.restart("two", "two-again"))
	h.stopped()
	h.expect("old name restarts", []string{"renamed", "two-again"}, nil, nil)
	h.must(h.observe("two-again", false))

	h.must(h.in("site/0").observe("renamed", true))
	h.expect("new name ready", []string{"renamed"}, []string{"two-again"}, nil)
	h.earlier("new name ready")
	if err := h.in("web/0").observe("two-again", true); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("a stopped application became ready: %v", err)
	}
	h.stopped()
	h.expect("old name stopped", []string{"renamed"}, nil, nil)

	// Renaming it back is a new version of the first slot.
	h.deploySlot("web/0", "back")
	h.must(h.observe("back", false))
	h.expect("first name starting again", []string{"renamed", "back"}, nil, nil)
	h.earlier("first name starting again", "site/0")
	h.must(h.observe("back", true))
	h.expect("first name ready again", []string{"back"}, []string{"renamed"}, nil)
	h.earlier("first name ready again")
}

func TestFailedRenamesKeepTheLastWorkingApplication(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.deploySlot("site/0", "two")
	h.must(h.observe("two", false))
	h.failDeploy("two", state.ProcessExited)
	h.expect("first rename failed", []string{"one"}, nil, nil)
	h.earlier("first rename failed", "web/0")

	// Another name gives up the failed one, but not the one that works.
	h.deploySlot("shop/0", "three")
	h.must(h.observe("three", false))
	h.expect("second rename starting", []string{"one", "three"}, []string{"two"}, nil)
	h.failDeploy("three", state.ProcessStartupTimeout)
	h.expect("second rename failed", []string{"one"}, []string{"two", "three"}, nil)
	h.stopped()
	h.must(h.in("web/0").fail("one", state.ProcessUnhealthy))
	h.expect("working application failed", []string{"one"}, nil, []string{"one"})
	h.earlier("working application failed", "web/0")
}

// Earlier releases left the application running under its old name.
func TestUpgradeStopsApplicationsLeftByARename(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	h.must(h.restart("one", "one-again"))
	h.stopped()
	h.must(h.observe("one-again", true))
	h.deploySlot("site/0", "two")
	h.must(h.observe("two", true))
	h.must(h.fail("two", state.ProcessExited))
	h.must(h.restart("two", "two-again"))
	h.must(h.store.Close())
	db, err := sql.Open("sqlite", path)
	h.must(err)
	defer db.Close()
	_, err = db.Exec(`DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN deploy_version; ALTER TABLE node_assignments DROP COLUMN logs_kept_at; PRAGMA user_version = 21;`)
	h.must(err)
	h.store = openStore(t, path)
	h.expect("after the upgrade", nil, []string{"one-again", "two"}, nil)
	h.stopped()
	h.expect("old name stopped", []string{"two-again"}, nil, nil)
	h.earlier("old name stopped")
}

// The server itself started the first version, so no node can stop it yet.
func TestRenamedApplicationWithoutANodeStaysInTheStatus(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	ctx := context.Background()
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	db, err := sql.Open("sqlite", path)
	h.must(err)
	defer db.Close()
	_, err = db.Exec(`DELETE FROM node_assignments`)
	h.must(err)
	waiting := func(moment string, want ...string) {
		t.Helper()
		list, err := h.store.ListRenamedWithoutNode(ctx, h.project.ID)
		h.must(err)
		var got []string
		for _, generation := range list {
			got = append(got, generation.ID)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s: %v wait for a node, want %v", moment, got, want)
		}
	}
	waiting("no rename")
	h.deploySlot("site/0", "two")
	h.must(h.observe("two", false))
	waiting("rename starting", "one")
	h.must(h.observe("two", true))
	h.expect("rename ready", []string{"two"}, nil, nil)
	h.earlier("rename ready", "web/0")
	waiting("rename ready", "one")

	_, _, err = h.store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: h.node.ID, Scope: h.project.ID, SlotID: "web/0", GenerationID: "one"})
	h.must(err)
	waiting("assigned")
	h.expect("assigned", []string{"two"}, []string{"one"}, nil)
	h.earlier("assigned")
}

// The server restarts its own applications through another admission.
func TestRestartByTheServerBelongsToItsDeploy(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	ctx := context.Background()
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	operation, _, err := h.store.Accept(ctx, state.Submission{Scope: h.project.ID, IdempotencyKey: "restart", Kind: state.RestartOperationKind, Intent: []byte(`{"again":1}`)})
	h.must(err)
	_, _, err = h.store.Update(ctx, progressUpdate(operation, "start", state.OperationRunning, ""))
	h.must(err)
	_, _, err = h.store.AdmitRestart(ctx, state.RestartAdmissionRequest{PreviousGenerationID: "one", GenerationRequest: state.GenerationRequest{Scope: h.project.ID,
		SlotID: "web/0", ID: "one-again", OperationID: operation.ID, IdempotencyKey: "restart", ExpectedVersion: 1, Intent: operation.Intent}})
	h.must(err)
	_, _, err = h.store.AssignGeneration(ctx, state.AssignGenerationRequest{NodeID: h.node.ID, Scope: h.project.ID, SlotID: "web/0", GenerationID: "one-again"})
	h.must(err)
	h.stopped()
	h.must(h.observe("one-again", true))
	h.deploySlot("site/0", "two")
	h.must(h.observe("two", true))
	h.expect("renamed after a restart", []string{"two"}, []string{"one-again"}, nil)
}
