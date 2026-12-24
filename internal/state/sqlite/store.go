// Package sqlite implements the single-mode control-plane state database.
package sqlite

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

//go:embed progress.sql
var progressSchema string

//go:embed generations.sql
var generationSchema string

//go:embed process.sql
var processSchema string

//go:embed terminal.sql
var terminalSchema string

//go:embed clusters.sql
var clusterSchema string

//go:embed spaces.sql
var spaceSchema string

//go:embed projects.sql
var projectSchema string

//go:embed revisions.sql
var revisionSchema string

//go:embed revision_admission.sql
var revisionAdmissionSchema string

//go:embed bootstrap.sql
var bootstrapSchema string

//go:embed cluster_declarations.sql
var clusterDeclarationSchema string

//go:embed node_join_tokens.sql
var nodeJoinTokenSchema string

//go:embed nodes.sql
var nodeSchema string

//go:embed node_join_certificate.sql
var nodeJoinCertificateSchema string

//go:embed node_assignments.sql
var nodeAssignmentSchema string

//go:embed node_retirements.sql
var nodeRetirementSchema string

//go:embed instance_lost.sql
var instanceLostSchema string

//go:embed terminal_recorded.sql
var terminalRecordedSchema string

//go:embed generation_origin.sql
var generationOriginSchema string

//go:embed generation_origin_index.sql
var generationOriginIndexSchema string

//go:embed generation_deploy.sql
var generationDeploySchema string

//go:embed node_logs_kept.sql
var nodeLogsKeptSchema string

// Store owns one database handle. Independent handles share database uniqueness
// constraints; the connection limit is not a distributed ownership mechanism.
type Store struct{ db *sql.DB }

// Open explicitly opens/creates a database at an absolute disk path. It creates
// no parent directories or domain objects. The caller owns its location, file
// permissions and backups. No configuration or kubeconfig is loaded implicitly.
func Open(ctx context.Context, path string) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !filepath.IsAbs(path) {
		return nil, errors.New("state database requires an absolute disk path")
	}
	u := url.URL{Scheme: "file", Path: filepath.Clean(path)}
	q := url.Values{"_pragma": {"busy_timeout(5000)", "synchronous(FULL)", "foreign_keys(1)"}, "_txlock": {"immediate"}}
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, fmt.Errorf("open state database: %w", err)
	}
	db.SetMaxOpenConns(1)
	if err := initialize(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize state database: %w", err)
	}
	return &Store{db: db}, nil
}

func initialize(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return err
		}
		fallthrough
	case 1:
		if _, err := tx.ExecContext(ctx, progressSchema); err != nil {
			return err
		}
		fallthrough
	case 2:
		if _, err := tx.ExecContext(ctx, generationSchema); err != nil {
			return err
		}
		fallthrough
	case 3:
		if _, err := tx.ExecContext(ctx, processSchema); err != nil {
			return err
		}
		fallthrough
	case 4:
		if _, err := tx.ExecContext(ctx, terminalSchema); err != nil {
			return err
		}
		fallthrough
	case 5:
		if _, err := tx.ExecContext(ctx, clusterSchema); err != nil {
			return err
		}
		fallthrough
	case 6:
		if _, err := tx.ExecContext(ctx, spaceSchema); err != nil {
			return err
		}
		fallthrough
	case 7:
		if _, err := tx.ExecContext(ctx, projectSchema); err != nil {
			return err
		}
		fallthrough
	case 8:
		if _, err := tx.ExecContext(ctx, revisionSchema); err != nil {
			return err
		}
		fallthrough
	case 9:
		if _, err := tx.ExecContext(ctx, revisionAdmissionSchema); err != nil {
			return err
		}
		fallthrough
	case 10:
		if _, err := tx.ExecContext(ctx, bootstrapSchema); err != nil {
			return err
		}
		fallthrough
	case 11:
		if _, err := tx.ExecContext(ctx, clusterDeclarationSchema); err != nil {
			return err
		}
		fallthrough
	case 12:
		if _, err := tx.ExecContext(ctx, nodeJoinTokenSchema); err != nil {
			return err
		}
		fallthrough
	case 13:
		if _, err := tx.ExecContext(ctx, nodeSchema); err != nil {
			return err
		}
		fallthrough
	case 14:
		if _, err := tx.ExecContext(ctx, nodeJoinCertificateSchema); err != nil {
			return err
		}
		fallthrough
	case 15:
		if _, err := tx.ExecContext(ctx, nodeAssignmentSchema); err != nil {
			return err
		}
		fallthrough
	case 16:
		if _, err := tx.ExecContext(ctx, nodeRetirementSchema); err != nil {
			return err
		}
		fallthrough
	case 17:
		if _, err := tx.ExecContext(ctx, instanceLostSchema); err != nil {
			return err
		}
		fallthrough
	case 18:
		if _, err := tx.ExecContext(ctx, terminalRecordedSchema); err != nil {
			return err
		}
		fallthrough
	case 19:
		if _, err := tx.ExecContext(ctx, generationOriginSchema); err != nil {
			return err
		}
		fallthrough
	case 20:
		if _, err := tx.ExecContext(ctx, generationOriginIndexSchema); err != nil {
			return err
		}
		fallthrough
	case 21:
		if _, err := tx.ExecContext(ctx, generationDeploySchema); err != nil {
			return err
		}
		fallthrough
	case 22:
		if _, err := tx.ExecContext(ctx, nodeLogsKeptSchema); err != nil {
			return err
		}
	case 23:
	default:
		return fmt.Errorf("unsupported state schema version %d", version)
	}
	return tx.Commit()
}

func (s *Store) Close() error { return s.db.Close() }
