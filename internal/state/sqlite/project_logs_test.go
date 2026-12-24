package sqlite_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
)

// Logs can be read from the current deploy and from every version that the
// status lists as still in place.
func TestProjectLogProcessOfEachVersionInPlace(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	ctx := context.Background()
	// expect checks which generation's process a revision selects, or none.
	expect := func(moment, revision, generation string) {
		t.Helper()
		process, err := h.store.GetProjectLogProcess(ctx, h.project.SpaceID, h.project.ID, revision)
		if generation == "" {
			if !errors.Is(err, state.ErrNotFound) {
				t.Fatalf("%s: revision %q selects %q, %v, want none", moment, revision, process.GenerationID, err)
			}
			return
		}
		if err != nil || process.GenerationID != generation || string(process.Identity) != "process-"+generation {
			t.Fatalf("%s: revision %q selects %q, %v, want %q", moment, revision, process.GenerationID, err, generation)
		}
	}

	h.deploySlot("web/0", "one")
	first := h.last.RevisionID
	expect("no process", first, "")
	h.must(h.observe("one", true))
	expect("only version", first, "one")
	expect("only version", "", "one")
	expect("unknown revision", "rev_unknown", "")
	if _, err := h.store.GetProjectLogProcess(ctx, "sp_other", h.project.ID, first); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("another space reads the logs: %v", err)
	}

	// An update runs beside it, which is in place until the update is ready.
	h.deploySlot("web/0", "two")
	second := h.last.RevisionID
	expect("update without a process", "", "")
	expect("update without a process", first, "one")
	h.must(h.observe("two", false))
	expect("update starting", "", "two")
	expect("update starting", second, "two")
	expect("update starting", first, "one")

	// After a failure the logs explain it, and then follow the restart.
	h.must(h.fail("one", state.ProcessExited))
	expect("earlier version failed", first, "one")
	h.must(h.restart("one", "one-again"))
	h.stopped()
	expect("restart without a process", first, "")
	h.must(h.observe("one-again", false))
	expect("earlier version restarted", first, "one-again")

	// Another name replaces the update, which was never ready.
	h.in("web/0").failDeploy("two", state.ProcessExited)
	h.deploySlot("site/0", "three")
	h.must(h.observe("three", false))
	expect("renamed", second, "")
	expect("renamed", first, "one-again")
	expect("renamed", "", "three")
	h.must(h.observe("three", true))
	expect("renamed application ready", first, "")
	expect("renamed application ready", "", "three")
}
