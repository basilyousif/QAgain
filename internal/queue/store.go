package queue

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"time"
)

//go:embed 001_jobs.sql
var firstMigration string

var ErrConflict = errors.New("id already belongs to a different job")

type Job struct {
	ID        string          `json:"id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	Status    string          `json:"status"`
	CreatedAt time.Time       `json:"created_at"`
}

func Migrate(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Serialize schema creation when two service instances start together.
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(61477421)`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, firstMigration); err != nil {
		return err
	}
	return tx.Commit()
}

type Store struct {
	DB *sql.DB
}

// Put creates a job or returns the original job for a retry with the same kind and JSON value.
func (s Store) Put(ctx context.Context, id, kind string, payload json.RawMessage) (Job, bool, error) {
	var job Job
	err := s.DB.QueryRowContext(ctx, `
		INSERT INTO jobs (id, kind, payload)
		VALUES ($1, $2, $3::jsonb)
		ON CONFLICT (id) DO NOTHING
		RETURNING id, kind, payload, status, created_at
	`, id, kind, string(payload)).Scan(&job.ID, &job.Kind, &job.Payload, &job.Status, &job.CreatedAt)
	if !errors.Is(err, sql.ErrNoRows) {
		return job, err == nil, err
	}

	// A separate statement sees a conflicting insert that committed while ours waited.
	var matches bool
	err = s.DB.QueryRowContext(ctx, `
		SELECT id, kind, payload, status, created_at, kind = $2 AND payload = $3::jsonb
		FROM jobs WHERE id = $1
	`, id, kind, string(payload)).Scan(&job.ID, &job.Kind, &job.Payload, &job.Status, &job.CreatedAt, &matches)
	if err == nil && !matches {
		return Job{}, false, ErrConflict
	}
	return job, false, err
}

func (s Store) Get(ctx context.Context, id string) (Job, error) {
	var job Job
	err := s.DB.QueryRowContext(ctx, `
		SELECT id, kind, payload, status, created_at FROM jobs WHERE id = $1
	`, id).Scan(&job.ID, &job.Kind, &job.Payload, &job.Status, &job.CreatedAt)
	return job, err
}
