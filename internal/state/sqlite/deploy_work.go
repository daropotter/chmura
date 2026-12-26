package sqlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"

	"github.com/daropotter/chmura/internal/state"
)

// ListDeployWork lists current pending deploys and running deploys started
// with the supplied worker key. The caller authorizes installation access.
// The snapshot conveys no ownership or permission to skip execution guards.
func (s *Store) ListDeployWork(ctx context.Context, startKey string) ([]state.DeployWork, error) {
	if strings.TrimSpace(startKey) == "" {
		return nil, errors.New("deploy work requires a start key")
	}
	digest := sha256.Sum256([]byte(startKey))
	key := deployStartKeyPrefix + hex.EncodeToString(digest[:])
	rows, err := s.db.QueryContext(ctx, `SELECT p.id, p.name, p.space_id, sp.cluster_id,
		s.revision_id, s.operation_id, s.version, s.base_revision_id, COALESCE(u.expected_version, o.version), o.version,
		COALESCE(g.slot_id, ''), COALESCE(g.id, ''), COALESCE(a.node_id, '')
		FROM `+deployRevisionJoin+`
		JOIN operations o ON o.id = s.operation_id AND o.scope = s.project_id AND o.kind = 'deploy'
		JOIN projects p ON p.id = s.project_id JOIN spaces sp ON sp.id = p.space_id
		LEFT JOIN operation_updates u ON u.operation_id = o.id AND u.key_hash = ? AND u.status = 'running'
		LEFT JOIN generations g ON g.scope = o.scope AND g.operation_id = o.id AND g.key_hash GLOB ?
		LEFT JOIN node_assignments a ON a.scope = g.scope AND a.slot_id = g.slot_id AND a.generation_id = g.id
		WHERE s.key_hash = ? || o.id AND r.key_hash = s.key_hash AND `+deploySelectionIsCurrent+`
		AND (o.status = 'pending' OR (o.status = 'running' AND u.expected_version = o.version - 1))
		AND NOT `+generationIsReplaced+`
		ORDER BY o.id`, key, deployGenerationKeyPrefix+"*", deployRecordKeyPrefix)
	if err != nil {
		return nil, fmt.Errorf("list deploy work: %w", err)
	}
	defer rows.Close()
	var work []state.DeployWork
	for rows.Next() {
		var item state.DeployWork
		if err := rows.Scan(&item.Project.ID, &item.Project.Name, &item.Project.SpaceID, &item.ClusterID,
			&item.Selection.RevisionID, &item.Selection.OperationID, &item.Selection.Version, &item.Selection.BaseRevisionID,
			&item.StartVersion, &item.OperationVersion, &item.SlotID, &item.GenerationID, &item.NodeID); err != nil {
			return nil, fmt.Errorf("read deploy work: %w", err)
		}
		item.Selection.ProjectID = item.Project.ID
		work = append(work, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("scan deploy work: %w", err)
	}
	return work, nil
}
