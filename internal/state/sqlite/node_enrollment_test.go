package sqlite_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func enrollmentFixture(t *testing.T, store *sqlite.Store) (state.ClusterDeclaration, state.NodeJoinToken, state.RedeemNodeJoinTokenRequest) {
	t.Helper()
	ctx := context.Background()
	cluster := registeredCluster(t, store, "home")
	declaration, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: cluster.ID, IdempotencyKey: "declare", Manifest: clusterManifest("room-a"),
	})
	if err != nil {
		t.Fatal(err)
	}
	request := state.RedeemNodeJoinTokenRequest{TokenDigest: sha256.Sum256([]byte("fixture-enrollment")),
		PublicKeyDigest: sha256.Sum256([]byte("fixture-key")), IdempotencyKey: "enroll"}
	issued, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{
		ClusterID: cluster.ID, Location: "room-a", IdempotencyKey: "issue", TokenDigest: request.TokenDigest, ExpiresAt: time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	return declaration, issued, request
}

func TestRedeemNodeJoinTokenRecordsIdentityAndReplays(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	first, token, request := enrollmentFixture(t, store)
	current, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: first.ClusterID, IdempotencyKey: "declare-again", Manifest: clusterManifest("room-a"),
		ExpectedVersion: first.Version, ExpectedRevisionID: first.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	node, joined, err := store.RedeemNodeJoinToken(ctx, request)
	if err != nil || !joined || node.ID == "" || node.ClusterID != token.ClusterID || node.Location != token.Location ||
		node.DeclarationID != current.ID || node.PublicKeyDigest != request.PublicKeyDigest {
		t.Fatalf("enrollment did not record the expected identity and binding: joined=%v, error=%v", joined, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if replay, joined, err := store.RedeemNodeJoinToken(ctx, request); err != nil || joined || replay != node {
		t.Fatalf("exact replay did not recover the original node: joined=%v, error=%v", joined, err)
	}
	changed := request
	changed.PublicKeyDigest = sha256.Sum256([]byte("another-fixture-key"))
	if _, joined, err := store.RedeemNodeJoinToken(ctx, changed); joined || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("redeemed token accepted a different key identity: joined=%v, error=%v", joined, err)
	}
	changed = request
	changed.IdempotencyKey = "another-request"
	if _, joined, err := store.RedeemNodeJoinToken(ctx, changed); joined || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("redeemed token accepted another request: joined=%v, error=%v", joined, err)
	}

	second := request
	second.TokenDigest = sha256.Sum256([]byte("second-fixture-enrollment"))
	if _, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{
		ClusterID: token.ClusterID, Location: token.Location, IdempotencyKey: "issue-second", TokenDigest: second.TokenDigest, ExpiresAt: time.Now().Add(time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if _, joined, err := store.RedeemNodeJoinToken(ctx, second); joined || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("same public key joined a second node: joined=%v, error=%v", joined, err)
	}
	second.PublicKeyDigest = sha256.Sum256([]byte("second-fixture-key"))
	if next, joined, err := store.RedeemNodeJoinToken(ctx, second); err != nil || !joined || next.ID == node.ID {
		t.Fatalf("rejected enrollment consumed the second token: joined=%v, error=%v", joined, err)
	}
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: current.ClusterID, IdempotencyKey: "remove-location", Manifest: clusterManifest("room-b"),
		ExpectedVersion: current.Version, ExpectedRevisionID: current.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if replay, joined, err := store.RedeemNodeJoinToken(ctx, request); err != nil || joined || replay != node {
		t.Fatalf("replay after declaration changes did not retain the node: joined=%v, error=%v", joined, err)
	}
}

func TestRedeemNodeJoinTokenRejectsExpiredAndRemovedLocations(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, token, request := enrollmentFixture(t, store)
	unknown := request
	unknown.TokenDigest = sha256.Sum256([]byte("unknown-fixture-enrollment"))
	if _, joined, err := store.RedeemNodeJoinToken(ctx, unknown); joined || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown token joined: joined=%v, error=%v", joined, err)
	}
	other := request
	other.TokenDigest = sha256.Sum256([]byte("expired-fixture-enrollment"))
	issued, _, err := store.IssueNodeJoinToken(ctx, state.IssueNodeJoinTokenRequest{ClusterID: token.ClusterID, Location: token.Location,
		IdempotencyKey: "issue-expiring", TokenDigest: other.TokenDigest, ExpiresAt: time.Now().Add(time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "UPDATE node_join_tokens SET expires_at = ? WHERE id = ?", time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), issued.ID); err != nil {
		t.Fatal(err)
	}
	if _, joined, err := store.RedeemNodeJoinToken(ctx, other); joined || !errors.Is(err, state.ErrNodeJoinTokenExpired) {
		t.Fatalf("expired token joined: joined=%v, error=%v", joined, err)
	}
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: token.ClusterID, IdempotencyKey: "remove-location", Manifest: clusterManifest("room-b"),
		ExpectedVersion: declaration.Version, ExpectedRevisionID: declaration.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if _, joined, err := store.RedeemNodeJoinToken(ctx, request); joined || !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("token joined a removed location: joined=%v, error=%v", joined, err)
	}
	var count int
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM nodes").Scan(&count); err != nil || count != 0 {
		t.Fatalf("rejected requests created nodes: count=%d, error=%v", count, err)
	}
}

func TestRedeemNodeJoinTokenSerializesCompetingRequests(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	stores := []*sqlite.Store{openStore(t, path), openStore(t, path)}
	_, _, request := enrollmentFixture(t, stores[0])
	start, results := make(chan struct{}), make(chan error, len(stores))
	for i, store := range stores {
		go func() {
			candidate := request
			candidate.IdempotencyKey = fmt.Sprintf("enroll-%d", i)
			candidate.PublicKeyDigest = sha256.Sum256([]byte(candidate.IdempotencyKey))
			<-start
			_, joined, err := store.RedeemNodeJoinToken(ctx, candidate)
			if err == nil && !joined {
				err = errors.New("independent enrollment was treated as a replay")
			}
			results <- err
		}()
	}
	close(start)
	var joined, conflicts int
	for range stores {
		switch err := <-results; {
		case err == nil:
			joined++
		case errors.Is(err, state.ErrConflict):
			conflicts++
		default:
			t.Errorf("unexpected enrollment error: %v", err)
		}
	}
	if joined != 1 || conflicts != 1 {
		t.Fatalf("joined=%d conflicts=%d, want one of each", joined, conflicts)
	}
}

func TestNodeEnrollmentMigrationPreservesIssuedTokens(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	_, issued, request := enrollmentFixture(t, store)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("DROP TABLE node_assignments; DROP TABLE nodes; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; PRAGMA user_version = 13;"); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if node, joined, err := store.RedeemNodeJoinToken(ctx, request); err != nil || !joined || node.ClusterID != issued.ClusterID {
		t.Fatalf("schema upgrade did not retain the issued token: joined=%v, error=%v", joined, err)
	}
}

func TestGetNodeReadsTheOriginalEnrollmentBinding(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	declaration, _, request := enrollmentFixture(t, store)
	node, _, err := store.RedeemNodeJoinToken(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openStore(t, path)
	if found, err := store.GetNode(ctx, node.ID); err != nil || found != node {
		t.Fatalf("lookup after reopen did not return the enrolled node: error=%v", err)
	}
	if _, err := store.GetNode(ctx, "node_unknown"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("unknown node ID did not report a missing record: error=%v", err)
	}
	if _, _, err := store.WriteClusterDeclaration(ctx, state.WriteClusterDeclarationRequest{
		ClusterID: declaration.ClusterID, IdempotencyKey: "remove-location", Manifest: clusterManifest("room-b"),
		ExpectedVersion: declaration.Version, ExpectedRevisionID: declaration.ID,
	}); err != nil {
		t.Fatal(err)
	}
	if found, err := store.GetNode(ctx, node.ID); err != nil || found != node {
		t.Fatalf("lookup after a declaration change did not retain the original binding: error=%v", err)
	}
}
