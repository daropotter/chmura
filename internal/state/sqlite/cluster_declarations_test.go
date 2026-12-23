package sqlite_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func clusterManifest(location string) []byte {
	return fmt.Appendf(nil, "version: 1\nruntime: {engine: k3s}\nlocations:\n  %s: {}\n", location)
}

func TestClusterDeclarationPersistsAndReplaysAcrossVersions(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	cluster := registeredCluster(t, store, "home")
	other := registeredCluster(t, store, "work")
	if _, err := store.CurrentClusterDeclaration(ctx, cluster.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("empty cluster unexpectedly had a declaration: %v", err)
	}
	first := state.WriteClusterDeclarationRequest{ClusterID: cluster.ID, IdempotencyKey: "apply-first", Manifest: clusterManifest("room-a")}
	unknown := first
	unknown.ClusterID = "missing"
	if _, changed, err := store.WriteClusterDeclaration(ctx, unknown); changed || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("write for missing cluster: changed=%v, error=%v", changed, err)
	}
	one, changed, err := store.WriteClusterDeclaration(ctx, first)
	if err != nil || !changed || one.ID == "" || one.ClusterID != cluster.ID || one.Version != 1 || !bytes.Equal(one.Manifest, first.Manifest) {
		t.Fatalf("first declaration: %+v, changed=%v, error=%v", one, changed, err)
	}
	independent := first
	independent.ClusterID = other.ID
	if result, changed, err := store.WriteClusterDeclaration(ctx, independent); err != nil || !changed || result.ID == one.ID || result.Version != 1 {
		t.Fatalf("other cluster did not have an independent key scope: %+v, changed=%v, error=%v", result, changed, err)
	}
	update := state.WriteClusterDeclarationRequest{ClusterID: cluster.ID, IdempotencyKey: "apply-second", Manifest: clusterManifest("room-b")}
	if _, changed, err := store.WriteClusterDeclaration(ctx, update); changed || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("stale base overwritten: changed=%v, error=%v", changed, err)
	}
	update.ExpectedVersion, update.ExpectedRevisionID = one.Version, "different-revision"
	if _, changed, err := store.WriteClusterDeclaration(ctx, update); changed || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("wrong revision at the current version was accepted: changed=%v, error=%v", changed, err)
	}
	update.ExpectedRevisionID = one.ID
	two, changed, err := store.WriteClusterDeclaration(ctx, update)
	if err != nil || !changed || two.ID == one.ID || two.Version != 2 {
		t.Fatalf("second declaration: %+v, changed=%v, error=%v", two, changed, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if result, changed, err := store.WriteClusterDeclaration(ctx, first); err != nil || changed || result.ID != one.ID || !bytes.Equal(result.Manifest, first.Manifest) {
		t.Fatalf("exact replay after supersession: %+v, changed=%v, error=%v", result, changed, err)
	}
	first.Manifest = update.Manifest
	if _, changed, err := store.WriteClusterDeclaration(ctx, first); changed || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("same key accepted with different manifest: changed=%v, error=%v", changed, err)
	}
	update.ExpectedRevisionID = "different-revision"
	if _, changed, err := store.WriteClusterDeclaration(ctx, update); changed || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("same key accepted with different base: changed=%v, error=%v", changed, err)
	}
	current, err := store.CurrentClusterDeclaration(ctx, cluster.ID)
	if err != nil || current.ID != two.ID || current.Version != 2 {
		t.Fatalf("current declaration: %+v, error=%v", current, err)
	}
	declaration, err := manifest.ParseCluster(current.Manifest)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := declaration.Locations["room-b"]; !ok || len(declaration.Locations) != 1 {
		t.Fatalf("current declaration returned the wrong locations: %+v", declaration.Locations)
	}
}

func TestClusterDeclarationSerializesConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	stores := []*sqlite.Store{openStore(t, path), openStore(t, path)}
	cluster := registeredCluster(t, stores[0], "home")
	start, results := make(chan struct{}), make(chan error, len(stores))
	for i, store := range stores {
		go func() {
			<-start
			_, changed, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
				ClusterID: cluster.ID, IdempotencyKey: fmt.Sprintf("apply-%d", i), Manifest: clusterManifest("room-a"),
			})
			if err == nil && !changed {
				err = errors.New("independent key was treated as a replay")
			}
			results <- err
		}()
	}
	close(start)
	var writes, conflicts int
	for range stores {
		switch err := <-results; {
		case err == nil:
			writes++
		case errors.Is(err, state.ErrConflict):
			conflicts++
		default:
			t.Errorf("unexpected write error: %v", err)
		}
	}
	if writes != 1 || conflicts != 1 {
		t.Fatalf("writes=%d conflicts=%d, want one of each", writes, conflicts)
	}
}

func TestClusterDeclarationUpgradesExistingState(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	cluster := registeredCluster(t, store, "home")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("DROP TABLE node_assignments; DROP TABLE nodes; DROP TABLE node_join_tokens; DROP TABLE cluster_declarations; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; PRAGMA user_version = 11;"); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if got, err := store.GetCluster(ctx, cluster.ID); err != nil || got != cluster {
		t.Fatalf("migration changed cluster: %+v, error=%v", got, err)
	}
	if _, changed, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "apply", Manifest: clusterManifest("room-a"),
	}); err != nil || !changed {
		t.Fatalf("write after migration: changed=%v, error=%v", changed, err)
	}
}

func TestClusterApplyRollsBackDeclarationWhenOperationWriteFails(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	cluster := registeredCluster(t, store, "home")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER reject_cluster_apply BEFORE INSERT ON operations
		WHEN NEW.kind = 'cluster-apply' BEGIN SELECT RAISE(ABORT, 'operation write failed'); END;`); err != nil {
		t.Fatal(err)
	}
	request := state.WriteClusterDeclarationRequest{ClusterID: cluster.ID, IdempotencyKey: "apply", Manifest: clusterManifest("room-a")}
	if _, changed, err := store.AcceptClusterApply(ctx, request); err == nil || changed {
		t.Fatalf("apply returned success after operation write failed: changed=%v, error=%v", changed, err)
	}
	if _, err := store.CurrentClusterDeclaration(ctx, cluster.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("failed apply left a declaration: %v", err)
	}
	if _, err := db.Exec(`DROP TRIGGER reject_cluster_apply`); err != nil {
		t.Fatal(err)
	}
	if result, changed, err := store.AcceptClusterApply(ctx, request); err != nil || !changed || result.Operation.Status != state.OperationSucceeded || result.Declaration.Version != 1 {
		t.Fatalf("retry after rollback did not commit declaration and operation: %+v, changed=%v, error=%v", result, changed, err)
	}
}
