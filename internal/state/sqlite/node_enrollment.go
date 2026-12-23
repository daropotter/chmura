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

const nodeEnrollmentColumns = `id, cluster_id, location, declaration_id, public_key_hash, join_key_hash, join_certificate_der`

// RedeemNodeJoinToken records a node and consumes the token in one transaction.
// Exact retries recover the original node. The caller verifies key possession.
func (s *Store) RedeemNodeJoinToken(ctx context.Context, request state.RedeemNodeJoinTokenRequest) (state.Node, bool, error) {
	enrollment, joined, err := s.redeemNodeJoinToken(ctx, request, nil)
	return enrollment.Node, joined, err
}

// RedeemNodeJoinTokenWithCertificate records the initial client certificate
// in the enrollment transaction. Issue must sign locally and return the DER
// for the supplied node and verified key without publishing it. Exact retries
// return the stored certificate. The boolean reports creation of a node.
func (s *Store) RedeemNodeJoinTokenWithCertificate(ctx context.Context, request state.RedeemNodeJoinTokenRequest, issue func(state.Node) ([]byte, error)) (state.NodeEnrollment, bool, error) {
	if issue == nil {
		return state.NodeEnrollment{}, false, errors.New("node certificate issuance requires a signer")
	}
	return s.redeemNodeJoinToken(ctx, request, issue)
}

func (s *Store) redeemNodeJoinToken(ctx context.Context, request state.RedeemNodeJoinTokenRequest, issue func(state.Node) ([]byte, error)) (state.NodeEnrollment, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.NodeEnrollment{}, false, err
	}
	if request.TokenDigest == ([32]byte{}) || request.PublicKeyDigest == ([32]byte{}) || strings.TrimSpace(request.IdempotencyKey) == "" {
		return state.NodeEnrollment{}, false, errors.New("node enrollment requires a token verifier, public key digest and idempotency key")
	}
	enrollment, joined, err := s.redeemNodeJoinTokenTransaction(ctx, request, issue)
	if err != nil && ctx.Err() != nil {
		return state.NodeEnrollment{}, false, ctx.Err()
	}
	return enrollment, joined, err
}

func (s *Store) redeemNodeJoinTokenTransaction(ctx context.Context, request state.RedeemNodeJoinTokenRequest, issue func(state.Node) ([]byte, error)) (state.NodeEnrollment, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.NodeEnrollment{}, false, fmt.Errorf("begin node enrollment: %w", err)
	}
	defer tx.Rollback()
	token, _, err := scanNodeJoinToken(tx.QueryRowContext(ctx, `SELECT `+nodeJoinTokenColumns+` FROM node_join_tokens WHERE token_hash = ?`, request.TokenDigest[:]))
	if errors.Is(err, sql.ErrNoRows) {
		return state.NodeEnrollment{}, false, state.ErrNotFound
	}
	if err != nil {
		return state.NodeEnrollment{}, false, fmt.Errorf("read node join token: %w", err)
	}
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	enrollment, priorKey, err := scanNodeEnrollment(tx.QueryRowContext(ctx, `SELECT `+nodeEnrollmentColumns+` FROM nodes WHERE join_token_id = ?`, token.ID))
	joining := errors.Is(err, sql.ErrNoRows)
	switch {
	case err == nil:
		if enrollment.Node.PublicKeyDigest != request.PublicKeyDigest || subtle.ConstantTimeCompare(priorKey, key[:]) != 1 {
			return state.NodeEnrollment{}, false, state.ErrConflict
		}
		if issue == nil || len(enrollment.CertificateDER) != 0 {
			return enrollment, false, nil
		}
	case !joining:
		return state.NodeEnrollment{}, false, fmt.Errorf("read node enrollment receipt: %w", err)
	}
	declarationID, err := currentJoinLocation(ctx, tx, token.ClusterID, token.Location)
	if err != nil {
		return state.NodeEnrollment{}, false, err
	}
	if !token.ExpiresAt.After(time.Now()) {
		return state.NodeEnrollment{}, false, state.ErrNodeJoinTokenExpired
	}
	if joining {
		enrollment, _, err = scanNodeEnrollment(tx.QueryRowContext(ctx, `INSERT INTO nodes
			(id, cluster_id, location, declaration_id, join_token_id, join_key_hash, public_key_hash) VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT DO NOTHING RETURNING `+nodeEnrollmentColumns, "node_"+rand.Text(), token.ClusterID, token.Location,
			declarationID, token.ID, key[:], request.PublicKeyDigest[:]))
		if errors.Is(err, sql.ErrNoRows) {
			return state.NodeEnrollment{}, false, state.ErrConflict
		}
		if err != nil {
			return state.NodeEnrollment{}, false, fmt.Errorf("record node enrollment: %w", err)
		}
	}
	if issue != nil {
		der, err := issue(enrollment.Node)
		if err != nil {
			return state.NodeEnrollment{}, false, fmt.Errorf("issue node client certificate: %w", err)
		}
		if len(der) == 0 {
			return state.NodeEnrollment{}, false, errors.New("issued node client certificate is empty")
		}
		if _, err := tx.ExecContext(ctx, `UPDATE nodes SET join_certificate_der = ? WHERE id = ?`, der, enrollment.Node.ID); err != nil {
			return state.NodeEnrollment{}, false, fmt.Errorf("record node client certificate: %w", err)
		}
		enrollment.CertificateDER = der
	}
	if err := tx.Commit(); err != nil {
		return state.NodeEnrollment{}, false, fmt.Errorf("commit node enrollment: %w", err)
	}
	return enrollment, joining, nil
}

func scanNodeEnrollment(row *sql.Row) (state.NodeEnrollment, []byte, error) {
	var enrollment state.NodeEnrollment
	node := &enrollment.Node
	var digest, key []byte
	if err := row.Scan(&node.ID, &node.ClusterID, &node.Location, &node.DeclarationID, &digest, &key, &enrollment.CertificateDER); err != nil {
		return state.NodeEnrollment{}, nil, err
	}
	if len(digest) != len(node.PublicKeyDigest) {
		return state.NodeEnrollment{}, nil, errors.New("invalid stored node public key digest")
	}
	copy(node.PublicKeyDigest[:], digest)
	return enrollment, key, nil
}

// GetNode reads an enrolled node by its stable ID. It returns the binding
// recorded at enrollment, whatever the cluster declares now. The caller
// decides whether that location may still be served.
func (s *Store) GetNode(ctx context.Context, id string) (state.Node, error) {
	enrollment, _, err := scanNodeEnrollment(s.db.QueryRowContext(ctx, `SELECT `+nodeEnrollmentColumns+` FROM nodes WHERE id = ?`, id))
	if errors.Is(err, sql.ErrNoRows) {
		return state.Node{}, state.ErrNotFound
	}
	if err != nil {
		return state.Node{}, fmt.Errorf("read node: %w", err)
	}
	return enrollment.Node, nil
}
