package sqlite_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/state"
)

// retiring checks the versions that the node must stop, and which of them keep
// their logs. It returns the assignment version of each.
func (h *slotHistory) retiring(moment string, want map[string]bool) map[string]int64 {
	h.t.Helper()
	list, err := h.store.ListNodeRetirements(context.Background(), h.node.ID)
	h.must(err)
	versions := make(map[string]int64)
	for _, item := range list {
		keep, listed := want[item.Generation.ID]
		if !listed || keep != item.KeepLogs {
			h.t.Fatalf("%s: %s retires with its logs kept: %v, want %v", moment, item.Generation.ID, item.KeepLogs, want)
		}
		versions[item.Generation.ID] = item.Version
	}
	if len(versions) != len(want) {
		h.t.Fatalf("%s: %v retire, want %v", moment, versions, want)
	}
	return versions
}

func (h *slotHistory) report(version int64, logsKept bool) {
	h.t.Helper()
	h.must(h.store.RecordNodeRetirement(context.Background(), h.node.ID, version, logsKept))
}

func TestTimedOutVersionKeepsItsLogsUntilItIsReplaced(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.deploySlot("web/0", "two")
	h.must(h.observe("two", false))
	h.failDeploy("two", state.ProcessStartupTimeout)
	two := h.retiring("timed out", map[string]bool{"two": true})["two"]
	h.expect("timed out", []string{"one"}, []string{"two"}, nil)
	for range 2 {
		h.report(two, true)
		h.retiring("logs kept", nil)
	}
	h.expect("logs kept", []string{"one"}, nil, nil)
	if process, err := h.store.GetProjectLogProcess(context.Background(), h.project.SpaceID, h.project.ID, ""); err != nil || process.GenerationID != "two" {
		t.Fatalf("logs of the failed version: %+v, %v", process, err)
	}
	if err := h.observe("two", true); !errors.Is(err, state.ErrConflict) {
		t.Fatalf("a stopped version became ready: %v", err)
	}

	// The next deploy gives it up, also under another name and before it is ready.
	h.deploySlot("site/0", "three")
	h.retiring("next deploy", map[string]bool{"two": false})
	h.report(two, true)
	h.retiring("late report of kept logs", map[string]bool{"two": false})
	h.report(two, false)
	h.retiring("removed", nil)

	// The node may have stopped nothing yet when the version is given up.
	h.must(h.observe("three", false))
	h.failDeploy("three", state.ProcessStartupTimeout)
	h.retiring("second timeout", map[string]bool{"three": true})
	h.deploySlot("web/0", "four")
	three := h.retiring("given up before it stopped", map[string]bool{"three": false})["three"]
	h.report(three, false)
	h.retiring("both removed", nil)
}

func TestTimedOutRestartKeepsItsLogsUntilItIsRestarted(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	h.must(h.restart("one", "one-again"))
	h.report(h.retiring("restart", map[string]bool{"one": false})["one"], false)
	h.must(h.observe("one-again", false))
	h.must(h.fail("one-again", state.ProcessStartupTimeout))
	h.report(h.retiring("restart timed out", map[string]bool{"one-again": true})["one-again"], true)
	h.expect("restart timed out", nil, nil, []string{"one-again"})

	// The version worked before, so the next deploy does not give it up.
	h.deploySlot("web/0", "two")
	h.expect("next deploy", []string{"two"}, nil, []string{"one-again"})
	h.earlier("next deploy", "web/0")
	status, err := h.store.GetProjectDeployStatus(context.Background(), h.project.SpaceID, h.project.ID)
	h.must(err)
	logs, err := h.store.GetProjectLogProcess(context.Background(), h.project.SpaceID, h.project.ID, status.Earlier[0].RevisionID)
	if err != nil || logs.GenerationID != "one-again" {
		t.Fatalf("logs of the timed out restart: %+v, %v", logs, err)
	}

	h.must(h.restart("one-again", "one-third"))
	h.report(h.retiring("restarted again", map[string]bool{"one-again": false})["one-again"], false)
	h.expect("both start", []string{"two", "one-third"}, nil, nil)
	h.must(h.observe("two", false))
	h.failDeploy("two", state.ProcessStartupTimeout)
	h.must(h.observe("one-third", false))
	h.must(h.observe("one-third", true))
	h.expect("the earlier version works again", []string{"one-third"}, []string{"two"}, nil)
}

func TestNewerReadyVersionEndsTheRestartsOfATimedOutOne(t *testing.T) {
	h := newSlotHistory(t, filepath.Join(t.TempDir(), "state.db"))
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", true))
	h.must(h.fail("one", state.ProcessExited))
	h.must(h.restart("one", "one-again"))
	h.stopped()
	h.must(h.observe("one-again", false))
	h.must(h.fail("one-again", state.ProcessStartupTimeout))
	h.report(h.retiring("restart timed out", map[string]bool{"one-again": true})["one-again"], true)
	h.deploySlot("site/0", "two")
	h.expect("renamed", []string{"two"}, nil, []string{"one-again"})
	h.must(h.in("site/0").observe("two", true))
	h.expect("newer version ready", []string{"two"}, []string{"one-again"}, nil)
	h.earlier("newer version ready")
}

// An agent of an earlier release removed the instance before the upgrade, or
// had not reported it yet.
func TestLogsKeptMigrationContinuesRetirements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	h := newSlotHistory(t, path)
	h.deploySlot("web/0", "one")
	h.must(h.observe("one", false))
	h.failDeploy("one", state.ProcessStartupTimeout)
	h.stopped()
	h.deploySlot("web/0", "two")
	h.must(h.observe("two", false))
	h.failDeploy("two", state.ProcessStartupTimeout)
	h.must(h.store.Close())
	db, err := sql.Open("sqlite", path)
	h.must(err)
	defer db.Close()
	_, err = db.Exec(`ALTER TABLE node_assignments DROP COLUMN logs_kept_at; PRAGMA user_version = 22;`)
	h.must(err)
	h.store = openStore(t, path)
	h.retiring("after the upgrade", map[string]bool{"two": true})
}
