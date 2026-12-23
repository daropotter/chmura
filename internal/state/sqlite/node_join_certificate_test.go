package sqlite_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daropotter/chmura/internal/state"
	"github.com/daropotter/chmura/internal/state/sqlite"
)

func TestRedeemNodeJoinTokenCommitsCertificateWithEnrollment(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	store := openStore(t, path)
	_, issued, request := enrollmentFixture(t, store)
	signingError := errors.New("issuer unavailable")
	fail := func(state.Node) ([]byte, error) { return nil, signingError }
	if _, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, fail); joined || !errors.Is(err, signingError) {
		t.Fatalf("failed signing reported enrollment: joined=%v, error=%v", joined, err)
	}

	certificate := []byte("fixture certificate DER")
	var signingNode state.Node
	issue := func(node state.Node) ([]byte, error) {
		signingNode = node
		return certificate, nil
	}
	recorded, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, issue)
	if err != nil || !joined || signingNode.ID == "" || signingNode != recorded.Node ||
		signingNode.ClusterID != issued.ClusterID || signingNode.PublicKeyDigest != request.PublicKeyDigest ||
		!bytes.Equal(recorded.CertificateDER, certificate) {
		t.Fatalf("retry after signing failure did not create an enrollment and certificate: joined=%v, error=%v", joined, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	expireEnrollmentToken(t, path, issued.ID)
	store = openStore(t, path)

	replay, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, fail)
	if err != nil || joined || replay.Node != recorded.Node || !bytes.Equal(replay.CertificateDER, certificate) {
		t.Fatalf("retry after reopen and token expiry did not recover the original certificate: joined=%v, error=%v", joined, err)
	}
	request.IdempotencyKey = "another-request"
	if _, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, fail); joined || !errors.Is(err, state.ErrConflict) {
		t.Fatalf("a different request recovered the certificate: joined=%v, error=%v", joined, err)
	}
}

func TestNodeCertificateMigrationPreservesLegacyEnrollments(t *testing.T) {
	for _, expired := range []bool{false, true} {
		name := "valid token"
		if expired {
			name = "expired token"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			path := filepath.Join(t.TempDir(), "state.db")
			store := openStore(t, path)
			_, issued, request := enrollmentFixture(t, store)
			legacy, _, err := store.RedeemNodeJoinToken(ctx, request)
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
			if _, err := db.Exec("DROP TABLE node_assignments; ALTER TABLE nodes DROP COLUMN join_certificate_der; DROP INDEX generations_by_origin; DROP INDEX generations_by_deploy; ALTER TABLE generations DROP COLUMN origin_version; ALTER TABLE generations DROP COLUMN deploy_version; PRAGMA user_version = 14;"); err != nil {
				t.Fatal(err)
			}
			if expired {
				expireEnrollmentToken(t, path, issued.ID)
			}
			store = openStore(t, path)
			certificate := []byte("fixture certificate DER")
			calls := 0
			issue := func(node state.Node) ([]byte, error) {
				calls++
				if node != legacy {
					t.Error("signer received a different node from the legacy enrollment")
				}
				return certificate, nil
			}
			recorded, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, issue)
			if expired {
				if !errors.Is(err, state.ErrNodeJoinTokenExpired) || joined || calls != 0 {
					t.Fatalf("legacy enrollment issued a certificate after token expiry: joined=%v, error=%v", joined, err)
				}
			} else if err != nil || joined || calls != 1 || recorded.Node != legacy || !bytes.Equal(recorded.CertificateDER, certificate) {
				t.Fatalf("legacy enrollment did not recover its identity with a certificate: joined=%v, error=%v", joined, err)
			}
			if replay, joined, err := store.RedeemNodeJoinToken(ctx, request); err != nil || joined || replay != legacy {
				t.Fatalf("metadata replay did not preserve the legacy identity: joined=%v, error=%v", joined, err)
			}
		})
	}
}

func TestRedeemNodeJoinTokenSignsOnceAcrossConcurrentRetries(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.db")
	stores := []*sqlite.Store{openStore(t, path), openStore(t, path)}
	_, _, request := enrollmentFixture(t, stores[0])
	certificate := []byte("fixture certificate DER")
	var calls atomic.Int32
	issue := func(state.Node) ([]byte, error) {
		calls.Add(1)
		return certificate, nil
	}
	type result struct {
		recorded state.NodeEnrollment
		joined   bool
		err      error
	}
	start, results := make(chan struct{}), make(chan result, len(stores))
	for _, store := range stores {
		go func() {
			<-start
			recorded, joined, err := store.RedeemNodeJoinTokenWithCertificate(ctx, request, issue)
			results <- result{recorded: recorded, joined: joined, err: err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	if a.err != nil || b.err != nil || a.joined == b.joined || a.recorded.Node.ID == "" || a.recorded.Node != b.recorded.Node ||
		!bytes.Equal(a.recorded.CertificateDER, certificate) || !bytes.Equal(b.recorded.CertificateDER, certificate) || calls.Load() != 1 {
		t.Fatalf("competing retries did not recover one enrollment and certificate: errors=%v and %v, signing calls=%d", a.err, b.err, calls.Load())
	}
}

func expireEnrollmentToken(t *testing.T, path, tokenID string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE node_join_tokens SET expires_at = ? WHERE id = ?", time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano), tokenID); err != nil {
		t.Fatal(err)
	}
}
