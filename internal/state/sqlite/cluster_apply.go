package sqlite

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/daropotter/chmura/internal/state"
)

const clusterApplyKind = "cluster-apply"
const clusterApplyKeyPrefix = clusterApplyKind + ":"

func clusterApplyOperation(ctx context.Context, tx *sql.Tx, declaration state.ClusterDeclaration, keyHash string, created bool) (state.Operation, error) {
	// The prefix ties the receipt to the declaration and distinguishes it from
	// standalone operations, whose keys are bare hexadecimal hashes.
	operationKey := clusterApplyKeyPrefix + keyHash
	if !created {
		operation, err := scanOperation(tx.QueryRowContext(ctx, operationByKeyQuery, declaration.ClusterID, operationKey))
		if errors.Is(err, sql.ErrNoRows) || (err == nil && operation.Kind != clusterApplyKind) {
			return state.Operation{}, state.ErrConflict
		}
		if err != nil {
			return state.Operation{}, fmt.Errorf("read cluster apply receipt: %w", err)
		}
		return operation, nil
	}
	result, err := json.Marshal(struct {
		RevisionID string `json:"revision-id"`
	}{RevisionID: declaration.ID})
	if err != nil {
		return state.Operation{}, fmt.Errorf("encode cluster apply receipt: %w", err)
	}
	operation, err := scanOperation(tx.QueryRowContext(ctx, `INSERT INTO operations (id, scope, key_hash, kind, intent, status, result)
		VALUES (?, ?, ?, ?, ?, 'succeeded', ?) RETURNING `+operationColumns,
		"op_"+rand.Text(), declaration.ClusterID, operationKey, clusterApplyKind, result, result))
	if err != nil {
		return state.Operation{}, fmt.Errorf("record cluster apply operation: %w", err)
	}
	return operation, nil
}

// GetPublicOperationProgress reads an accepted deployment or cluster apply for
// the installation administrator.
func (s *Store) GetPublicOperationProgress(ctx context.Context, id string) (state.OperationProgress, error) {
	progress, err := s.GetDeployProgress(ctx, id)
	if !errors.Is(err, state.ErrNotFound) {
		return progress, err
	}
	err = s.db.QueryRowContext(ctx, `SELECT o.id, o.kind, o.status, o.version FROM operations o
		JOIN cluster_declarations d ON d.cluster_id = o.scope AND o.key_hash = ? || d.key_hash
		WHERE o.id = ? AND o.kind = ?`, clusterApplyKeyPrefix, id, clusterApplyKind).
		Scan(&progress.ID, &progress.Kind, &progress.Status, &progress.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return state.OperationProgress{}, state.ErrNotFound
	}
	if err != nil {
		return state.OperationProgress{}, fmt.Errorf("read cluster apply progress: %w", err)
	}
	return progress, nil
}
