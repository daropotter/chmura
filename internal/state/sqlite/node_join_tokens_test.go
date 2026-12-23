package sqlite_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
)

func TestIssueNodeJoinTokenBindsCurrentDeclaredLocation(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	cluster := registeredCluster(t, store, "home")
	now := time.Now().UTC()
	request := state.IssueNodeJoinTokenRequest{ClusterID: cluster.ID, Location: "room-a", IdempotencyKey: "invite-a",
		TokenDigest: sha256.Sum256([]byte("fixture-a")), ExpiresAt: now.Add(time.Hour)}
	if _, created, err := store.IssueNodeJoinToken(ctx, request); created || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("cluster without a declaration issued a token: created=%v, error=%v", created, err)
	}
	base, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare-a", Manifest: clusterManifest("room-a"),
	})
	if err != nil {
		t.Fatal(err)
	}
	invalid := request
	invalid.Location = "room-b"
	if _, created, err := store.IssueNodeJoinToken(ctx, invalid); created || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("undeclared location issued a token: created=%v, error=%v", created, err)
	}
	invalid = request
	invalid.ExpiresAt = now.Add(-time.Hour)
	if _, created, err := store.IssueNodeJoinToken(ctx, invalid); created || err == nil {
		t.Fatalf("expired request issued a token: created=%v, error=%v", created, err)
	}
	token, created, err := store.IssueNodeJoinToken(ctx, request)
	if err != nil || !created || token.ID == "" || token.ClusterID != cluster.ID || token.Location != request.Location ||
		token.DeclarationID != base.ID || !token.ExpiresAt.Equal(request.ExpiresAt) {
		t.Fatalf("unexpected token receipt: %+v, created=%v, error=%v", token, created, err)
	}
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare-b", Manifest: clusterManifest("room-b"),
		ExpectedVersion: base.Version, ExpectedRevisionID: base.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if replay, created, err := store.IssueNodeJoinToken(ctx, request); err != nil || created || replay.ID != token.ID || replay.DeclarationID != base.ID {
		t.Fatalf("exact replay did not recover the original receipt: %+v, created=%v, error=%v", replay, created, err)
	}
	for _, change := range []func(*state.IssueNodeJoinTokenRequest){
		func(r *state.IssueNodeJoinTokenRequest) { r.Location = "room-b" },
		func(r *state.IssueNodeJoinTokenRequest) { r.ExpiresAt = r.ExpiresAt.Add(time.Minute) },
		func(r *state.IssueNodeJoinTokenRequest) { r.TokenDigest = sha256.Sum256([]byte("different-verifier")) },
	} {
		conflict := request
		change(&conflict)
		if _, created, err := store.IssueNodeJoinToken(ctx, conflict); created || !errors.Is(err, state.ErrConflict) {
			t.Fatalf("changed request reused a receipt: created=%v, error=%v", created, err)
		}
	}
	removed := request
	removed.IdempotencyKey = "invite-removed"
	removed.TokenDigest = sha256.Sum256([]byte("another-verifier"))
	if _, created, err := store.IssueNodeJoinToken(ctx, removed); created || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("removed location issued a token: created=%v, error=%v", created, err)
	}

	other := registeredCluster(t, store, "work")
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: other.ID, IdempotencyKey: "declare-a", Manifest: clusterManifest("room-a"),
	}); err != nil {
		t.Fatal(err)
	}
	crossCluster := request
	crossCluster.ClusterID = other.ID
	if _, created, err := store.IssueNodeJoinToken(ctx, crossCluster); created || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("one token digest could identify two clusters: created=%v, error=%v", created, err)
	}
	crossCluster.TokenDigest = sha256.Sum256([]byte("fixture-work"))
	if otherToken, created, err := store.IssueNodeJoinToken(ctx, crossCluster); err != nil || !created || otherToken.ID == token.ID {
		t.Fatalf("cluster key was not independent: %+v, created=%v, error=%v", otherToken, created, err)
	}
}

func TestNodeJoinTokenMigrationPreservesDeclarations(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	cluster := registeredCluster(t, store, "home")
	base, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare", Manifest: clusterManifest("room-a"),
	})
	if err != nil {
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
	if _, err := db.Exec("DROP TABLE node_assignments; DROP TABLE nodes; DROP TABLE node_join_tokens; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; PRAGMA user_version = 12;"); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if current, err := store.CurrentClusterDeclaration(ctx, cluster.ID); err != nil || current.ID != base.ID {
		t.Fatalf("migration changed declaration: %+v, error=%v", current, err)
	}
	token, created, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{ClusterID: cluster.ID,
		Location: "room-a", IdempotencyKey: "invite", TokenDigest: sha256.Sum256([]byte("fixture")), ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil || !created || token.DeclarationID != base.ID {
		t.Fatalf("token write after migration: %+v, created=%v, error=%v", token, created, err)
	}
	var digestSize, keySize int
	if err := db.QueryRowContext(ctx, `SELECT length(token_hash), length(key_hash) FROM node_join_tokens WHERE id = ?`, token.ID).
		Scan(&digestSize, &keySize); err != nil || digestSize != sha256.Size || keySize != sha256.Size {
		t.Fatalf("token receipt did not store only fixed-size digests: token bytes=%d, key bytes=%d, error=%v", digestSize, keySize, err)
	}
}
