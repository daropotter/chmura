package sqlite

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/daropotter/chmura/internal/manifest"
	"github.com/daropotter/chmura/internal/state"
)

const nodeJoinTokenColumns = `id, cluster_id, location, declaration_id, expires_at, token_hash`

// IssueNodeJoinToken records an expiring verifier for the location in the
// cluster's current declaration. Exact retries recover the original receipt.
// The caller authorizes cluster administration and supplies the verifier.
func (s *Store) IssueNodeJoinToken(ctx context.Context, request state.IssueNodeJoinTokenRequest) (state.NodeJoinToken, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.NodeJoinToken{}, false, err
	}
	if strings.TrimSpace(request.ClusterID) == "" || strings.TrimSpace(request.Location) == "" ||
		strings.TrimSpace(request.IdempotencyKey) == "" || request.TokenDigest == ([32]byte{}) || request.ExpiresAt.IsZero() {
		return state.NodeJoinToken{}, false, errors.New("node join token issuance requires a cluster, location, idempotency key, token digest and expiry")
	}
	expires, err := request.ExpiresAt.UTC().MarshalText()
	if err != nil {
		return state.NodeJoinToken{}, false, fmt.Errorf("encode node join token expiry: %w", err)
	}
	issued, created, err := s.issueNodeJoinToken(ctx, request, string(expires))
	if err != nil && ctx.Err() != nil {
		return state.NodeJoinToken{}, false, ctx.Err()
	}
	return issued, created, err
}

func (s *Store) issueNodeJoinToken(ctx context.Context, request state.IssueNodeJoinTokenRequest, expires string) (state.NodeJoinToken, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.NodeJoinToken{}, false, fmt.Errorf("begin node join token issuance: %w", err)
	}
	defer tx.Rollback()
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	prior, digest, err := scanNodeJoinToken(tx.QueryRowContext(ctx, `SELECT `+nodeJoinTokenColumns+` FROM node_join_tokens
		WHERE cluster_id = ? AND key_hash = ?`, request.ClusterID, key[:]))
	if err == nil {
		if prior.Location != request.Location || !prior.ExpiresAt.Equal(request.ExpiresAt) ||
			subtle.ConstantTimeCompare(digest, request.TokenDigest[:]) != 1 {
			return state.NodeJoinToken{}, false, state.ErrConflict
		}
		return prior, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state.NodeJoinToken{}, false, fmt.Errorf("read node join token receipt: %w", err)
	}
	declarationID, err := currentJoinLocation(ctx, tx, request.ClusterID, request.Location)
	if err != nil {
		return state.NodeJoinToken{}, false, err
	}
	if !request.ExpiresAt.After(time.Now()) {
		return state.NodeJoinToken{}, false, errors.New("node join token expiry must be in the future")
	}
	issued, _, err := scanNodeJoinToken(tx.QueryRowContext(ctx, `INSERT INTO node_join_tokens
		(id, cluster_id, location, declaration_id, key_hash, token_hash, expires_at) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING RETURNING `+nodeJoinTokenColumns, "jt_"+rand.Text(), request.ClusterID, request.Location,
		declarationID, key[:], request.TokenDigest[:], expires))
	if errors.Is(err, sql.ErrNoRows) {
		return state.NodeJoinToken{}, false, state.ErrConflict
	}
	if err != nil {
		return state.NodeJoinToken{}, false, fmt.Errorf("record node join token: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return state.NodeJoinToken{}, false, fmt.Errorf("commit node join token issuance: %w", err)
	}
	return issued, true, nil
}

func currentJoinLocation(ctx context.Context, tx *sql.Tx, clusterID, location string) (string, error) {
	current, err := scanClusterDeclaration(tx.QueryRowContext(ctx, currentClusterDeclarationQuery, clusterID))
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("cluster has no current declaration: %w", state.ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("read declaration for node join token: %w", err)
	}
	declaration, err := manifest.ParseCluster(current.Manifest)
	if err != nil {
		return "", fmt.Errorf("read locations from stored cluster declaration: %w", err)
	}
	if _, ok := declaration.Locations[location]; !ok {
		return "", fmt.Errorf("location %q is absent from the current cluster declaration: %w", location, state.ErrNotFound)
	}
	return current.ID, nil
}

func scanNodeJoinToken(row *sql.Row) (state.NodeJoinToken, []byte, error) {
	var token state.NodeJoinToken
	var digest []byte
	var expires string
	if err := row.Scan(&token.ID, &token.ClusterID, &token.Location, &token.DeclarationID, &expires, &digest); err != nil {
		return state.NodeJoinToken{}, nil, err
	}
	if err := token.ExpiresAt.UnmarshalText([]byte(expires)); err != nil {
		return state.NodeJoinToken{}, nil, fmt.Errorf("decode node join token expiry: %w", err)
	}
	return token, digest, nil
}
