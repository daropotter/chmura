package sqlite_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

func TestInstanceLostMigrationPreservesFailures(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project := registeredProject(t, store, "production", "shop")
	started := time.Now().UTC().Add(-time.Hour)
	fail := func(id string, cause state.ProcessTerminalCause) error {
		process := state.ProcessObservation{Scope: project.ID, SlotID: id + "/0", GenerationID: id, IdempotencyKey: "bind",
			Identity: []byte("process-" + id), StartedAt: started, EverReady: true}
		admittedSlot(t, store, project, process.SlotID, id, 0)
		if _, _, err := store.RecordProcess(ctx, process); err != nil {
			return err
		}
		_, _, err := store.RecordProcessTerminal(ctx, state.ProcessTerminalObservation{Scope: project.ID, SlotID: process.SlotID, GenerationID: id,
			IdempotencyKey: "end", Identity: process.Identity, StartedAt: started,
			Terminal: state.ProcessTerminal{Cause: cause, OccurredAt: started.Add(time.Minute), Evidence: []byte("{}")}})
		return err
	}
	if err := fail("web", state.ProcessExited); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Schema 17 did not know this cause.
	if _, err := db.Exec(`CREATE TABLE old (scope TEXT NOT NULL, slot_id TEXT NOT NULL, generation_id TEXT NOT NULL, key_hash TEXT NOT NULL,
			cause TEXT NOT NULL CHECK (cause IN ('runtime-exit', 'startup-timeout', 'unhealthy')), occurred_at TEXT NOT NULL, evidence BLOB NOT NULL,
			PRIMARY KEY (scope, slot_id, generation_id),
			FOREIGN KEY (scope, slot_id, generation_id) REFERENCES generation_processes(scope, slot_id, generation_id)) STRICT;
		INSERT INTO old SELECT scope, slot_id, generation_id, key_hash, cause, occurred_at, evidence FROM process_terminals;
		DROP TABLE process_terminals; ALTER TABLE old RENAME TO process_terminals; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; ALTER TABLE node_assignments DROP COLUMN logs_kept_at; PRAGMA user_version = 17;`); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	process, err := store.GetProcess(ctx, project.ID, "web/0", "web")
	if err != nil || process.Terminal == nil || process.Terminal.Cause != state.ProcessExited || !process.Terminal.OccurredAt.Equal(started.Add(time.Minute)) {
		t.Fatalf("schema upgrade changed a recorded failure: %+v, %v", process, err)
	}
	var recorded string
	if err := db.QueryRow(`SELECT recorded_at FROM process_terminals`).Scan(&recorded); err != nil {
		t.Fatal(err)
	}
	if at, err := time.Parse(time.RFC3339Nano, recorded); err != nil || time.Since(at).Abs() > time.Minute {
		t.Fatalf("an earlier failure does not count from the upgrade: %q, %v", recorded, err)
	}
	if err := fail("api", state.InstanceLost); err != nil {
		t.Fatalf("upgraded store rejects a lost instance: %v", err)
	}
}
