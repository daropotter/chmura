package sqlite_test

import (
	"context"
	"database/sql"
	"fmt"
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

// Agent sessions read the assignments every second.
func TestReadsStayFastAfterManyDeploys(t *testing.T) {
	// After deploys that worked only the last one is still in place. Failed ones
	// leave the first version in place, next to the last attempt.
	t.Run("ready", func(t *testing.T) { testReadsAfterManyDeploys(t, 1, 1, 0) })
	t.Run("never ready", func(t *testing.T) { testReadsAfterManyDeploys(t, 0, 2, 0) })
	t.Run("ready with other names", func(t *testing.T) { testReadsAfterManyDeploys(t, 1, 1, 1000) })
	t.Run("never ready with other names", func(t *testing.T) { testReadsAfterManyDeploys(t, 0, 2, 1000) })
	t.Run("never ready with one other name", func(t *testing.T) { testReadsAfterManyDeploys(t, 0, 2, 1) })
}

// testReadsAfterManyDeploys gives the later deploys this many other names for
// the application, or with none the name of the first deploy.
func testReadsAfterManyDeploys(t *testing.T, ready, assigned, names int) {
	const deploys = 2000
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, _, _ := enrollmentFixture(t, store)
	node := enrolledNode(t, store, declaration.ClusterID, "a")
	project, accepted, completion, process := deployCompletionFixture(t, store)
	recordDeployReadiness(t, store, completion.Selection, process)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	const count = `WITH RECURSIVE n(i) AS (SELECT 2 UNION ALL SELECT i + 1 FROM n WHERE i < ?4) `
	slot := `?2`
	if names > 0 {
		slot = fmt.Sprintf(`printf('name-%%d/0', i %% %d)`, names)
	}
	for _, statement := range []string{
		`INSERT INTO operations (id, scope, key_hash, kind, intent) ` + count + `SELECT printf('deploy-%05d', i), ?1, printf('deploy-%d', i), 'deploy', X'7B7D' FROM n`,
		`INSERT INTO revision_selections (project_id, version, revision_id, base_revision_id, operation_id, key_hash) ` + count +
			`SELECT ?1, i, ?5, ?5, printf('deploy-%05d', i), printf('selection-%d', i) FROM n`,
		`INSERT INTO generations (scope, slot_id, id, operation_id, key_hash, version, intent, origin_version, deploy_version) ` + count +
			`SELECT ?1, ` + slot + `, printf('deploy-%05d', i), printf('deploy-%05d', i), printf('deploy-%d', i), i, X'7B7D', i, i FROM n`,
		`INSERT INTO generation_processes ` + count + `SELECT ?1, ` + slot + `, printf('deploy-%05d', i), X'01', printf('process-%d', i), '2026-12-23T12:00:00Z', ?6 FROM n`,
		`INSERT INTO node_assignments (scope, slot_id, generation_id, node_id, version) SELECT scope, slot_id, id, ?3, 1 FROM generations
			WHERE scope = ?1 AND slot_id = ?2 AND version = 1`,
		`INSERT INTO node_assignments (scope, slot_id, generation_id, node_id, version, stopped_at) ` + count +
			`SELECT ?1, ` + slot + `, printf('deploy-%05d', i), ?3, i, CASE WHEN i < ?4 THEN '2026-12-23T12:00:00Z' END FROM n`,
	} {
		if _, err := db.Exec(statement, project.ID, completion.Selection.SlotID, node.ID, deploys, accepted.Selection.RevisionID, ready); err != nil {
			t.Fatalf("%s: %v", statement[:40], err)
		}
	}
	request := deployRequest(project, "next")
	request.ExpectedVersion, request.ExpectedRevisionID = deploys, accepted.Selection.RevisionID
	if _, _, err := store.AcceptDeploy(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	// With the race detector on a busy machine the slower reads take up to 2
	// seconds. Without their indexes they take more than 30.
	const fast, slower = 2 * time.Second, 10 * time.Second
	read := func(name string, limit time.Duration, want int, read func(context.Context) (int, error)) {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		began := time.Now()
		if versions, err := read(ctx); err != nil || versions != want {
			t.Errorf("%s after %d deploys: %d versions, want %d, error %v", name, deploys, versions, want, err)
		}
		t.Logf("%s took %s", name, time.Since(began))
	}
	read("assignments", slower, assigned, func(ctx context.Context) (int, error) {
		list, err := store.ListNodeAssignments(ctx, node.ID)
		return len(list), err
	})
	// Nothing has confirmed the stop of the first version.
	read("retirements", fast, ready, func(ctx context.Context) (int, error) {
		list, err := store.ListNodeRetirements(ctx, node.ID)
		return len(list), err
	})
	read("restart candidates", fast, 0, func(ctx context.Context) (int, error) {
		list, err := store.ListRestartCandidates(ctx, node.ID)
		return len(list), err
	})
	// Every start of a server with an agent node reads these.
	read("renamed without a node", fast, 0, func(ctx context.Context) (int, error) {
		list, err := store.ListRenamedWithoutNode(ctx, project.ID)
		return len(list), err
	})
	read("status", slower, 1, func(ctx context.Context) (int, error) {
		status, err := store.GetProjectDeployStatus(ctx, project.SpaceID, project.ID)
		return len(status.Earlier), err
	})
	// The same revision was deployed every time here, so all of them match.
	read("logs of an earlier version", slower, 1, func(ctx context.Context) (int, error) {
		_, err := store.GetProjectLogProcess(ctx, project.SpaceID, project.ID, accepted.Selection.RevisionID)
		return 1, err
	})
}
