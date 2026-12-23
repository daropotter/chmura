package sqlite_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

// Nothing removes old restarts, and the store has one connection, so a slow
// status of a failing application would hold up the whole server.
func TestStatusStaysFastAfterManyRestarts(t *testing.T) {
	const restarts = 4000
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	project, accepted, completion, process := deployCompletionFixture(t, store)
	recordDeployReadiness(t, store, completion.Selection, process)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// None of the restarts became ready, and their IDs sort before the deploy's.
	const count = `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < ?3) `
	for _, statement := range []string{
		`INSERT INTO operations (id, scope, key_hash, kind, intent) ` + count + `SELECT printf('!%05d', i), ?1, printf('restart-%d', i), 'restart', X'7B7D' FROM n WHERE ?2 <> ''`,
		`INSERT INTO generations (scope, slot_id, id, operation_id, key_hash, version, intent, origin_version) ` + count +
			`SELECT ?1, ?2, printf('!%05d', i), printf('!%05d', i), printf('restart:%d', i), i + 1, X'7B7D', 1 FROM n`,
		`INSERT INTO generation_processes ` + count + `SELECT ?1, ?2, printf('!%05d', i), X'01', printf('process-%d', i), '2026-12-23T12:00:00Z', 0 FROM n`,
	} {
		if _, err := db.Exec(statement, project.ID, completion.Selection.SlotID, restarts); err != nil {
			t.Fatal(err)
		}
	}
	request := deployRequest(project, "next")
	request.ExpectedVersion, request.ExpectedRevisionID = accepted.Selection.Version, accepted.Selection.RevisionID
	if _, _, err := store.AcceptDeploy(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	status, err := store.GetProjectDeployStatus(ctx, project.SpaceID, project.ID)
	if err != nil {
		t.Fatalf("read status after %d restarts: %v", restarts, err)
	}
	if len(status.Earlier) != 1 || status.Earlier[0].Restarts != restarts || status.Earlier[0].RevisionID != accepted.Selection.RevisionID ||
		status.Earlier[0].Process == nil || status.Earlier[0].Process.EverReady {
		t.Fatalf("status does not describe the latest restart: %+v", status.Earlier)
	}
}
