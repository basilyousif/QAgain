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

//go:embed 003_claim_leases.sql
var thirdMigration string

const MaxAttempts = 3

var (
	ErrConflict  = errors.New("id already belongs to a different job")
	ErrClaimLost = errors.New("worker no longer owns an active claim")
)

type Job struct {
	ID             string          `json:"id"`
	Kind           string          `json:"kind"`
	Payload        json.RawMessage `json:"payload"`
	Status         string          `json:"status"`
	CreatedAt      time.Time       `json:"created_at"`
	ClaimedBy      *string         `json:"claimed_by,omitempty"`
	ClaimedAt      *time.Time      `json:"claimed_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	Attempts       int             `json:"attempts"`
	AvailableAt    time.Time       `json:"available_at"`
	LeaseExpiresAt *time.Time      `json:"lease_expires_at,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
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
	for i, script := range []string{firstMigration, secondMigration, thirdMigration} {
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

const jobColumns = "id, kind, payload, status, created_at, claimed_by, claimed_at, finished_at, attempts, available_at, lease_expires_at, last_error"

func scanJob(row *sql.Row, extra ...any) (Job, error) {
	var job Job
	dest := []any{&job.ID, &job.Kind, &job.Payload, &job.Status, &job.CreatedAt, &job.ClaimedBy, &job.ClaimedAt, &job.FinishedAt, &job.Attempts, &job.AvailableAt, &job.LeaseExpiresAt, &job.LastError}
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

// Claim starts one eligible attempt. An expired claim is eligible immediately
// unless the job has already used all its attempts.
func (s Store) Claim(ctx context.Context, workerID, kind string, lease time.Duration) (Job, error) {
	if lease < 3*time.Millisecond {
		return Job{}, errors.New("lease must be at least 3ms")
	}
	return scanJob(s.DB.QueryRowContext(ctx, `
		WITH exhausted AS (
			SELECT id FROM jobs
			WHERE kind = $1 AND status = 'running' AND attempts >= $3
			  AND lease_expires_at <= statement_timestamp()
			ORDER BY lease_expires_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		), failed AS (
			UPDATE jobs SET status = 'failed', finished_at = clock_timestamp(),
				lease_expires_at = NULL, last_error = 'last attempt expired'
			WHERE id = (SELECT id FROM exhausted)
		), candidate AS (
			SELECT id FROM jobs
			WHERE kind = $1 AND attempts < $3 AND (
				(status = 'pending' AND available_at <= statement_timestamp())
				OR (status = 'running' AND lease_expires_at <= statement_timestamp())
			)
			ORDER BY CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END,
				created_at, id
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs SET status = 'running', claimed_by = $2, claimed_at = clock_timestamp(),
			attempts = attempts + 1, lease_expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond'
		WHERE id = (SELECT id FROM candidate)
		RETURNING `+jobColumns, kind, workerID, MaxAttempts, lease.Milliseconds()))
}

const lockClaim = `WITH locked AS (SELECT id FROM jobs WHERE id = $1 FOR UPDATE) `
const activeClaim = `
	WHERE id = (SELECT id FROM locked) AND status = 'running' AND claimed_by = $2 AND attempts = $3
	  AND lease_expires_at > clock_timestamp()
`

func (s Store) renew(ctx context.Context, id, workerID string, attempt int, lease time.Duration) error {
	return s.updateClaim(ctx, lockClaim+`
		UPDATE jobs SET lease_expires_at = clock_timestamp() + $4::bigint * interval '1 millisecond'
	`+activeClaim, id, workerID, attempt, lease.Milliseconds())
}

func (s Store) finish(ctx context.Context, id, workerID string, attempt int, succeeded bool) error {
	return s.updateClaim(ctx, lockClaim+`
		UPDATE jobs SET
			status = CASE WHEN $4 THEN 'succeeded' WHEN attempts < $5 THEN 'pending' ELSE 'failed' END,
			available_at = CASE WHEN NOT $4 AND attempts < $5
				THEN clock_timestamp() + power(2, attempts - 1) * interval '1 second' ELSE available_at END,
			claimed_by = CASE WHEN NOT $4 AND attempts < $5 THEN NULL ELSE claimed_by END,
			claimed_at = CASE WHEN NOT $4 AND attempts < $5 THEN NULL ELSE claimed_at END,
			finished_at = CASE WHEN $4 OR attempts >= $5 THEN clock_timestamp() ELSE NULL END,
			lease_expires_at = NULL,
			last_error = CASE WHEN $4 THEN NULL ELSE 'handler failed' END
	`+activeClaim, id, workerID, attempt, succeeded, MaxAttempts)
}

func (s Store) updateClaim(ctx context.Context, query string, args ...any) error {
	result, err := s.DB.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	updated, err := result.RowsAffected()
	if err == nil && updated == 0 {
		return ErrClaimLost
	}
	return err
}
