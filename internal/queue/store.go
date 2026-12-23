package queue

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

//go:embed 001_jobs.sql
var firstMigration string

//go:embed 002_workers.sql
var secondMigration string

var (
	ErrConflict  = errors.New("id already belongs to a different job")
	ErrClaimLost = errors.New("job is no longer running under this worker")
)

type Job struct {
	ID         string          `json:"id"`
	Kind       string          `json:"kind"`
	Payload    json.RawMessage `json:"payload"`
	Status     string          `json:"status"`
	CreatedAt  time.Time       `json:"created_at"`
	ClaimedBy  *string         `json:"claimed_by,omitempty"`
	ClaimedAt  *time.Time      `json:"claimed_at,omitempty"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

func Migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Preserve the lock used by the first release during concurrent startup.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(61477421)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS queue_schema_migrations (version integer PRIMARY KEY)
	`); err != nil {
		return err
	}
	for i, script := range []string{firstMigration, secondMigration} {
		version := i + 1
		var applied bool
		err := tx.QueryRowContext(ctx, `
			SELECT EXISTS (SELECT 1 FROM queue_schema_migrations WHERE version = $1)
		`, version).Scan(&applied)
		if err != nil {
			return err
		}
		if applied {
			continue
		}
		if _, err := tx.ExecContext(ctx, script); err != nil {
			return fmt.Errorf("migration %d: %w", version, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO queue_schema_migrations VALUES ($1)`, version); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type Store struct {
	DB *sql.DB
}

const jobColumns = "id, kind, payload, status, created_at, claimed_by, claimed_at, finished_at"

func scanJob(row *sql.Row, extra ...any) (Job, error) {
	var job Job
	dest := []any{&job.ID, &job.Kind, &job.Payload, &job.Status, &job.CreatedAt, &job.ClaimedBy, &job.ClaimedAt, &job.FinishedAt}
	err := row.Scan(append(dest, extra...)...)
	return job, err
}

// Put creates a job or returns the original job for a retry with the same kind and JSON value.
func (s Store) Put(ctx context.Context, id, kind string, payload json.RawMessage) (Job, bool, error) {
	job, err := scanJob(s.DB.QueryRowContext(ctx, `
		INSERT INTO jobs (id, kind, payload)
		VALUES ($1, $2, $3::jsonb)
		ON CONFLICT (id) DO NOTHING
		RETURNING `+jobColumns, id, kind, string(payload)))
	if !errors.Is(err, sql.ErrNoRows) {
		return job, err == nil, err
	}

	// A separate statement sees a conflicting insert that committed while ours waited.
	var matches bool
	job, err = scanJob(s.DB.QueryRowContext(ctx, `
		SELECT `+jobColumns+`, kind = $2 AND payload = $3::jsonb
		FROM jobs WHERE id = $1
	`, id, kind, string(payload)), &matches)
	if err == nil && !matches {
		return Job{}, false, ErrConflict
	}
	return job, false, err
}

func (s Store) Get(ctx context.Context, id string) (Job, error) {
	return scanJob(s.DB.QueryRowContext(ctx, `
		SELECT `+jobColumns+` FROM jobs WHERE id = $1
	`, id))
}

// Claim marks one pending job as running in a single database statement.
// The lock is released before any job handler runs.
func (s Store) Claim(ctx context.Context, workerID, kind string) (Job, error) {
	return scanJob(s.DB.QueryRowContext(ctx, `
		WITH candidate AS (
			SELECT id FROM jobs
			WHERE kind = $1 AND status = 'pending'
			ORDER BY created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET status = 'running', claimed_by = $2, claimed_at = CURRENT_TIMESTAMP
		WHERE id = (SELECT id FROM candidate)
		RETURNING `+jobColumns, kind, workerID))
}

func (s Store) finish(ctx context.Context, id, workerID string, succeeded bool) error {
	status := "failed"
	if succeeded {
		status = "succeeded"
	}
	result, err := s.DB.ExecContext(ctx, `
		UPDATE jobs SET status = $3, finished_at = CURRENT_TIMESTAMP
		WHERE id = $1 AND status = 'running' AND claimed_by = $2
	`, id, workerID, status)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err == nil && updated == 0 {
		return ErrClaimLost
	}
	return err
}
