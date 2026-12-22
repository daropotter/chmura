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

	"github.com/daropotter/chmura/internal/state"
)

const nodeEnrollmentColumns = `id, cluster_id, location, declaration_id, public_key_hash, join_key_hash`

// RedeemNodeJoinToken records a node and consumes the token in one transaction.
// Exact retries recover the original node. The caller verifies key possession.
func (s *Store) RedeemNodeJoinToken(ctx context.Context, request state.RedeemNodeJoinTokenRequest) (state.Node, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.Node{}, false, err
	}
	if request.TokenDigest == ([32]byte{}) || request.PublicKeyDigest == ([32]byte{}) || strings.TrimSpace(request.IdempotencyKey) == "" {
		return state.Node{}, false, errors.New("node enrollment requires a token verifier, public key digest and idempotency key")
	}
	node, joined, err := s.redeemNodeJoinToken(ctx, request)
	if err != nil && ctx.Err() != nil {
		return state.Node{}, false, ctx.Err()
	}
	return node, joined, err
}

func (s *Store) redeemNodeJoinToken(ctx context.Context, request state.RedeemNodeJoinTokenRequest) (state.Node, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.Node{}, false, fmt.Errorf("begin node enrollment: %w", err)
	}
	defer tx.Rollback()
	token, _, err := scanNodeJoinToken(tx.QueryRowContext(ctx, `SELECT `+nodeJoinTokenColumns+` FROM node_join_tokens WHERE token_hash = ?`, request.TokenDigest[:]))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Node{}, false, state.ErrNotFound
	}
	if err != nil {
		return state.Node{}, false, fmt.Errorf("read node join token: %w", err)
	}
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	prior, priorKey, err := scanNodeEnrollment(tx.QueryRowContext(ctx, `SELECT `+nodeEnrollmentColumns+` FROM nodes WHERE join_token_id = ?`, token.ID))
	if err == nil {
		if prior.PublicKeyDigest != request.PublicKeyDigest || subtle.ConstantTimeCompare(priorKey, key[:]) != 1 {
			return state.Node{}, false, state.ErrConflict
		}
		return prior, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state.Node{}, false, fmt.Errorf("read node enrollment receipt: %w", err)
	}
	declarationID, err := currentJoinLocation(ctx, tx, token.ClusterID, token.Location)
	if err != nil {
		return state.Node{}, false, err
	}
	if !token.ExpiresAt.After(time.Now()) {
		return state.Node{}, false, state.ErrNodeJoinTokenExpired
	}
	node, _, err := scanNodeEnrollment(tx.QueryRowContext(ctx, `INSERT INTO nodes
		(id, cluster_id, location, declaration_id, join_token_id, join_key_hash, public_key_hash) VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT DO NOTHING RETURNING `+nodeEnrollmentColumns, "node_"+rand.Text(), token.ClusterID, token.Location,
		declarationID, token.ID, key[:], request.PublicKeyDigest[:]))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Node{}, false, state.ErrConflict
	}
	if err != nil {
		return state.Node{}, false, fmt.Errorf("record node enrollment: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return state.Node{}, false, fmt.Errorf("commit node enrollment: %w", err)
	}
	return node, true, nil
}

func scanNodeEnrollment(row *sql.Row) (state.Node, []byte, error) {
	var node state.Node
	var digest, key []byte
	if err := row.Scan(&node.ID, &node.ClusterID, &node.Location, &node.DeclarationID, &digest, &key); err != nil {
		return state.Node{}, nil, err
	}
	if len(digest) != len(node.PublicKeyDigest) {
		return state.Node{}, nil, errors.New("invalid stored node public key digest")
	}
	copy(node.PublicKeyDigest[:], digest)
	return node, key, nil
}
