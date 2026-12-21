package sqlite

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

const clusterDeclarationColumns = `id, cluster_id, version, base_revision_id, manifest`
const currentClusterDeclarationQuery = `SELECT ` + clusterDeclarationColumns + ` FROM cluster_declarations
	WHERE cluster_id = ? ORDER BY version DESC LIMIT 1`

// CurrentClusterDeclaration reads the latest declaration for the authorized
// cluster. A cluster with no declaration returns ErrNotFound.
func (s *Store) CurrentClusterDeclaration(ctx context.Context, clusterID string) (state.ClusterDeclaration, error) {
	declaration, err := scanClusterDeclaration(s.db.QueryRowContext(ctx, currentClusterDeclarationQuery, clusterID))
	if errors.Is(err, sql.ErrNoRows) {
		return state.ClusterDeclaration{}, state.ErrNotFound
	}
	if err != nil {
		return state.ClusterDeclaration{}, fmt.Errorf("read current cluster declaration: %w", err)
	}
	return declaration, nil
}

// WriteClusterDeclaration atomically selects a new revision for an existing
// cluster. Exact retries recover the original revision even after supersession.
func (s *Store) WriteClusterDeclaration(ctx context.Context, request state.WriteClusterDeclarationRequest) (state.ClusterDeclaration, bool, error) {
	result, changed, err := s.updateClusterDeclaration(ctx, request, false)
	return result.Declaration, changed, err
}

// AcceptClusterApply selects the new declaration and records a completed
// operation in one transaction. Exact retries recover both original receipts.
func (s *Store) AcceptClusterApply(ctx context.Context, request state.WriteClusterDeclarationRequest) (state.ClusterApplyAcceptance, bool, error) {
	return s.updateClusterDeclaration(ctx, request, true)
}

func (s *Store) updateClusterDeclaration(ctx context.Context, request state.WriteClusterDeclarationRequest, withOperation bool) (state.ClusterApplyAcceptance, bool, error) {
	if err := ctx.Err(); err != nil {
		return state.ClusterApplyAcceptance{}, false, err
	}
	if strings.TrimSpace(request.ClusterID) == "" || strings.TrimSpace(request.IdempotencyKey) == "" || len(request.Manifest) == 0 ||
		!validRevisionBase(request.ExpectedVersion, request.ExpectedRevisionID) {
		return state.ClusterApplyAcceptance{}, false, errors.New("cluster declaration requires a cluster, idempotency key, manifest and valid base")
	}
	result, changed, err := s.commitClusterDeclaration(ctx, request, withOperation)
	if err != nil && ctx.Err() != nil {
		return state.ClusterApplyAcceptance{}, false, ctx.Err()
	}
	return result, changed, err
}

func (s *Store) commitClusterDeclaration(ctx context.Context, request state.WriteClusterDeclarationRequest, withOperation bool) (state.ClusterApplyAcceptance, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return state.ClusterApplyAcceptance{}, false, fmt.Errorf("begin cluster declaration update: %w", err)
	}
	defer tx.Rollback()
	key := sha256.Sum256([]byte(request.IdempotencyKey))
	keyHash := hex.EncodeToString(key[:])
	declaration, changed, err := writeClusterDeclaration(ctx, tx, request, keyHash)
	if err != nil {
		return state.ClusterApplyAcceptance{}, false, err
	}
	result := state.ClusterApplyAcceptance{Declaration: declaration}
	if withOperation {
		result.Operation, err = clusterApplyOperation(ctx, tx, declaration, keyHash, changed)
		if err != nil {
			return state.ClusterApplyAcceptance{}, false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return state.ClusterApplyAcceptance{}, false, fmt.Errorf("commit cluster declaration: %w", err)
	}
	return result, changed, nil
}

func writeClusterDeclaration(ctx context.Context, tx *sql.Tx, request state.WriteClusterDeclarationRequest, keyHash string) (state.ClusterDeclaration, bool, error) {
	if _, err := clusterResult(tx.QueryRowContext(ctx, `SELECT id, name FROM clusters WHERE id = ?`, request.ClusterID)); err != nil {
		return state.ClusterDeclaration{}, false, err
	}
	previous, err := scanClusterDeclaration(tx.QueryRowContext(ctx, `SELECT `+clusterDeclarationColumns+` FROM cluster_declarations
		WHERE cluster_id = ? AND key_hash = ?`, request.ClusterID, keyHash))
	if err == nil {
		if previous.Version-1 != request.ExpectedVersion || previous.BaseRevisionID != request.ExpectedRevisionID ||
			!bytes.Equal(previous.Manifest, request.Manifest) {
			return state.ClusterDeclaration{}, false, state.ErrConflict
		}
		return previous, false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return state.ClusterDeclaration{}, false, fmt.Errorf("read cluster declaration receipt: %w", err)
	}
	current, err := scanClusterDeclaration(tx.QueryRowContext(ctx, currentClusterDeclarationQuery, request.ClusterID))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return state.ClusterDeclaration{}, false, fmt.Errorf("read cluster declaration base: %w", err)
	}
	if current.Version != request.ExpectedVersion || current.ID != request.ExpectedRevisionID {
		return state.ClusterDeclaration{}, false, state.ErrConflict
	}
	declaration, err := scanClusterDeclaration(tx.QueryRowContext(ctx, `INSERT INTO cluster_declarations
		(id, cluster_id, version, base_revision_id, key_hash, manifest) VALUES (?, ?, ?, ?, ?, ?)
		RETURNING `+clusterDeclarationColumns, "rev_"+rand.Text(), request.ClusterID, request.ExpectedVersion+1,
		request.ExpectedRevisionID, keyHash, request.Manifest))
	if err != nil {
		return state.ClusterDeclaration{}, false, fmt.Errorf("write cluster declaration: %w", err)
	}
	return declaration, true, nil
}

func scanClusterDeclaration(row *sql.Row) (state.ClusterDeclaration, error) {
	var declaration state.ClusterDeclaration
	err := row.Scan(&declaration.ID, &declaration.ClusterID, &declaration.Version, &declaration.BaseRevisionID, &declaration.Manifest)
	return declaration, err
}
