package queue

import (
	"bufio"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestWorkerProcessCrashRecovery(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	kind := "crash-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := store.DB.ExecContext(ctx, `DELETE FROM jobs WHERE id = $1`, kind); err != nil {
			t.Errorf("clean up crash demo job: %v", err)
		}
	})
	t.Logf("submitted %s; starting the first worker process", kind)

	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestCrashWorkerHelper$")
	child.Env = append(os.Environ(), "QUEUE_CRASH_TEST_KIND="+kind)
	child.Stderr = os.Stderr
	stdout, err := child.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()

	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "claimed "+kind {
		t.Fatalf("first worker never entered its handler: %q, %v", line, err)
	}
	t.Logf("first worker claimed the job; killing PID %d", child.Process.Pid)
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := child.Wait(); err == nil {
		t.Fatal("crashed worker exited successfully")
	}
	waited = true

	job, err := store.Get(ctx, kind)
	if err != nil || job.Status != "running" || job.Attempts != 1 || job.LeaseExpiresAt == nil {
		t.Fatalf("first claim not persisted: %+v err=%v", job, err)
	}
	replacement := Worker{
		Store: Store{DB: openTestDB(t)}, ID: "replacement", Kind: kind,
		Handle: func(_ context.Context, job Job) error {
			if job.ID != kind || job.Attempts != 2 {
				t.Errorf("replacement got the wrong job or attempt: %+v", job)
			}
			return nil
		},
	}
	if processed, err := replacement.RunOne(ctx); err != nil || processed {
		t.Fatalf("replacement must wait for lease expiration: processed=%v err=%v", processed, err)
	}
	t.Logf("replacement could not claim early; waiting for the PostgreSQL lease deadline %s", job.LeaseExpiresAt.Format(time.RFC3339Nano))
	waitForDBTime(t, ctx, store, *job.LeaseExpiresAt)
	if processed, err := replacement.RunOne(ctx); err != nil || !processed {
		t.Fatalf("replacement failed to finish expired job: processed=%v err=%v", processed, err)
	}
	got, err := store.Get(ctx, kind)
	if err != nil || got.Status != "succeeded" || got.Attempts != 2 || got.ClaimedBy == nil || *got.ClaimedBy != "replacement" {
		t.Fatalf("recovered job state: %+v err=%v", got, err)
	}
	t.Logf("%s completed %s on attempt %d", *got.ClaimedBy, got.ID, got.Attempts)
}

func TestCrashWorkerHelper(t *testing.T) {
	kind := os.Getenv("QUEUE_CRASH_TEST_KIND")
	if kind == "" {
		t.Skip("subprocess helper")
	}
	worker := Worker{
		Store: Store{DB: openTestDB(t)}, ID: "first-worker", Kind: kind, Lease: 3 * time.Second,
		Handle: func(ctx context.Context, job Job) error {
			fmt.Println("claimed", job.ID)
			<-ctx.Done()
			return ctx.Err()
		},
	}
	if _, err := worker.RunOne(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRetriesRespectBackoffAndStopAtLimit(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	kind := "retry-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	worker := Worker{Store: store, Kind: kind, ID: "retry-worker", Handle: func(context.Context, Job) error {
		return errors.New("test handler failed")
	}}
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		if processed, err := worker.RunOne(ctx); err != nil || !processed {
			t.Fatalf("expected attempt %d: processed=%v err=%v", attempt, processed, err)
		}
		job, err := store.Get(ctx, kind)
		if err != nil || job.Attempts != attempt || job.LeaseExpiresAt != nil || job.LastError == nil {
			t.Fatalf("after attempt %d: %+v err=%v", attempt, job, err)
		}
		if attempt == MaxAttempts {
			if job.Status != "failed" || job.FinishedAt == nil {
				t.Fatalf("last failed attempt should be terminal: %+v", job)
			}
			break
		}
		if job.Status != "pending" || job.FinishedAt != nil || job.ClaimedBy != nil {
			t.Fatalf("failure should schedule a retry: %+v", job)
		}
		var delay float64
		err = store.DB.QueryRowContext(ctx, `
			SELECT EXTRACT(EPOCH FROM (available_at - clock_timestamp())) FROM jobs WHERE id = $1
		`, kind).Scan(&delay)
		expected := float64(int64(1) << (attempt - 1))
		if err != nil || delay < expected-0.5 || delay > expected {
			t.Fatalf("attempt %d should back off about %.0fs: got %.3fs, err=%v", attempt, expected, delay, err)
		}
		if _, err := store.Claim(ctx, "another-worker", kind, DefaultLease); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("retry became eligible too early: %v", err)
		}
		waitForDBTime(t, ctx, store, job.AvailableAt)
	}
	if processed, err := worker.RunOne(ctx); err != nil || processed {
		t.Fatalf("failed job was not terminal: processed=%v err=%v", processed, err)
	}
}

func TestExpiredClaimsFenceOldAttempts(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := "fence-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		// Reuse the worker ID to verify that the attempt number is also required.
		job, err := store.Claim(ctx, "same-worker", kind, DefaultLease)
		if err != nil || job.Attempts != attempt {
			t.Fatalf("claim attempt %d: %+v err=%v", attempt, job, err)
		}
		if attempt > 1 {
			if err := store.finish(ctx, kind, "same-worker", attempt-1, true); !errors.Is(err, ErrClaimLost) {
				t.Fatalf("stale completion accepted: %v", err)
			}
		}
		expireTestClaim(t, ctx, store, kind)
		if err := store.finish(ctx, kind, "same-worker", attempt, true); !errors.Is(err, ErrClaimLost) {
			t.Fatalf("expired completion accepted: %v", err)
		}
		if err := store.renew(ctx, kind, "same-worker", attempt, DefaultLease); !errors.Is(err, ErrClaimLost) {
			t.Fatalf("expired heartbeat accepted: %v", err)
		}
	}
	if _, err := store.Claim(ctx, "replacement", kind, DefaultLease); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected no claim after the last attempt expired: %v", err)
	}
	job, err := store.Get(ctx, kind)
	if err != nil || job.Status != "failed" || job.Attempts != MaxAttempts || job.FinishedAt == nil || job.LastError == nil || *job.LastError != "last attempt expired" {
		t.Fatalf("last expired attempt was not marked failed: %+v err=%v", job, err)
	}
}

func TestHeartbeatKeepsLongJobOwned(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	kind := "heartbeat-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	claimed := make(chan Job, 1)
	release := make(chan struct{})
	done := make(chan error, 1)
	worker := Worker{Store: store, ID: "healthy", Kind: kind, Lease: time.Second,
		Handle: func(ctx context.Context, job Job) error {
			claimed <- job
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
	go func() { _, err := worker.RunOne(ctx); done <- err }()
	var first Job
	select {
	case first = <-claimed:
	case <-ctx.Done():
		t.Fatal("worker did not claim the job")
	}
	if first.LeaseExpiresAt == nil {
		t.Fatal("claim is missing its deadline")
	}
	waitForDBTime(t, ctx, store, *first.LeaseExpiresAt)
	if _, err := store.Claim(ctx, "other-worker", kind, DefaultLease); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("a healthy worker lost its job: %v", err)
	}
	renewed, err := store.Get(ctx, kind)
	if err != nil || renewed.LeaseExpiresAt == nil || !renewed.LeaseExpiresAt.After(*first.LeaseExpiresAt) {
		t.Fatalf("heartbeat did not extend the lease: %+v err=%v", renewed, err)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("worker did not finish")
	}
}

func expireTestClaim(t *testing.T, ctx context.Context, store Store, id string) {
	t.Helper()
	if _, err := store.DB.ExecContext(ctx, `
		UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1
	`, id); err != nil {
		t.Fatal(err)
	}
}

func waitForDBTime(t *testing.T, ctx context.Context, store Store, deadline time.Time) {
	t.Helper()
	for {
		var reached bool
		if err := store.DB.QueryRowContext(ctx, `SELECT clock_timestamp() >= $1`, deadline).Scan(&reached); err != nil {
			t.Fatal(err)
		}
		if reached {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("timed out waiting for PostgreSQL's clock")
		case <-time.After(25 * time.Millisecond):
		}
	}
}

func TestRetryCanSucceed(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := "recover-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	worker := Worker{Store: store, Kind: kind, ID: "retry-worker",
		Handle: func(_ context.Context, job Job) error {
			if job.Attempts == 1 {
				return errors.New("first attempt failed")
			}
			return nil
		},
	}
	if processed, err := worker.RunOne(ctx); err != nil || !processed {
		t.Fatalf("first attempt: processed=%v err=%v", processed, err)
	}
	pending, err := store.Get(ctx, kind)
	if err != nil || pending.Status != "pending" || pending.LastError == nil {
		t.Fatalf("first failure should schedule a retry: %+v err=%v", pending, err)
	}
	waitForDBTime(t, ctx, store, pending.AvailableAt)
	if processed, err := worker.RunOne(ctx); err != nil || !processed {
		t.Fatalf("retry: processed=%v err=%v", processed, err)
	}
	succeeded, err := store.Get(ctx, kind)
	if err != nil || succeeded.Status != "succeeded" || succeeded.Attempts != 2 ||
		succeeded.LastError != nil || succeeded.FinishedAt == nil {
		t.Fatalf("expected a successful second attempt: %+v err=%v", succeeded, err)
	}
}
