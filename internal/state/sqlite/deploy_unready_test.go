package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
)

func (h *slotHistory) unready(version int64) (state.Operation, bool, error) {
	return h.unreadyWith(version, "")
}

func (h *slotHistory) unreadyWith(version int64, problem state.StartProblem) (state.Operation, bool, error) {
	return h.store.FailUnreadyDeploy(context.Background(), state.UnreadyDeploy{SpaceID: h.project.SpaceID, Selection: h.last,
		OperationVersion: version, IdempotencyKey: "timeout", StartProblem: problem})
}

func (h *slotHistory) refused(moment string, err error) {
	h.t.Helper()
	if !errors.Is(err, state.ErrConflict) {
		h.t.Fatalf("%s: %v, want a conflict", moment, err)
	}
}

func TestUnreadyDeployStopsAndLeavesTheEarlierVersion(t *testing.T) {
	for _, bound := range []bool{false, true} {
		t.Run(map[bool]string{false: "no process", true: "process not ready"}[bound], func(t *testing.T) {
			h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
			h.deploySlot("web/0", "one")
			h.must(h.observe("one", true))
			h.deploySlot("web/0", "two")
			if bound {
				h.must(h.observe("two", false))
			}
			_, _, err := h.unready(1)
			h.refused("wrong operation version", err)
			for _, first := range []bool{true, false} {
				op, changed, err := h.unready(2)
				if err != nil || changed != first || op.Status != state.OperationFailed {
					t.Fatalf("fail the deploy: %+v changed=%v error=%v", op, changed, err)
				}
			}
			progress, err := h.store.GetDeployProgress(context.Background(), h.last.OperationID)
			if err != nil || progress.FailureCause != state.DeployReadinessTimeout {
				t.Fatalf("recorded cause: %+v, %v", progress, err)
			}
			two := h.retiring("failed", map[string]bool{"two": true})["two"]
			h.expect("failed", []string{"one"}, []string{"two"}, nil)
			h.refused("late readiness", h.observe("two", true))
			// Its process is still recorded, because the logs are found by it.
			h.must(h.observe("two", false))
			h.refused("late readiness of a known process", h.observe("two", true))
			h.expect("late report", []string{"one"}, []string{"two"}, nil)
			h.report(two, true)
			h.expect("stopped", []string{"one"}, nil, nil)
			h.earlier("stopped", "web/0")

			// The earlier version is still restarted when it fails.
			h.must(h.fail("one", state.ProcessExited))
			h.expect("earlier version failed", []string{"one"}, nil, []string{"one"})
			h.must(h.restart("one", "one-again"))
			h.stopped()
			h.expect("earlier version restarted", []string{"one-again"}, nil, nil)

			// The next deploy removes what is left of the failed one.
			h.deploySlot("web/0", "three")
			h.retiring("next deploy", map[string]bool{"two": false})
			h.deploySlot("web/0", "four")
			h.refused("process of a version that was given up", h.observe("three", false))
		})
	}
}

func TestUnreadyDeployConflictsWithWhatWasFaster(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	_, _, err := h.unready(2)
	h.refused("readiness was recorded", err)

	h.deploySlot("web/0", "two")
	superseded := h.last
	h.deploySlot("web/0", "three")
	h.last = superseded
	_, _, err = h.unready(2)
	h.refused("a newer deploy", err)
	h.expect("newer deploy", []string{"one", "three"}, []string{"two"}, nil)
}

func TestUnreadyDeployKeepsWhyItDidNotStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	h.deploySlot("web/0", "one")
	for _, first := range []bool{true, false} {
		if _, changed, err := h.unreadyWith(2, state.ImageNotFound); err != nil || changed != first {
			t.Fatalf("fail the deploy: changed=%v error=%v", changed, err)
		}
	}
	_, _, err := h.unreadyWith(2, state.NodeRejected)
	h.refused("another reason for the same failure", err)
	progress, err := h.store.GetDeployProgress(context.Background(), h.last.OperationID)
	if err != nil || progress.FailureCause != state.DeployReadinessTimeout || progress.StartProblem != state.ImageNotFound {
		t.Fatalf("recorded failure: %+v, %v", progress, err)
	}
	status, err := h.store.GetProjectDeployStatus(context.Background(), h.project.SpaceID, h.project.ID)
	if err != nil || status.Operation.StartProblem != state.ImageNotFound {
		t.Fatalf("status of the failure: %+v, %v", status.Operation, err)
	}
	// The result can come from a newer server.
	h.deploySlot("web/0", "two")
	h.must(func() error { _, _, err := h.unreadyWith(2, "something-new"); return err }())
	if progress, err = h.store.GetDeployProgress(context.Background(), h.last.OperationID); err != nil || progress.StartProblem != "" {
		t.Fatalf("an unknown reason became public: %+v, %v", progress, err)
	}
}
