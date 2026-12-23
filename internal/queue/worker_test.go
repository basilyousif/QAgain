package queue

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"testing"
	"time"
)

func putWorkerJob(t *testing.T, ctx context.Context, store Store, id, kind string) {
	t.Helper()
	if _, created, err := store.Put(ctx, id, kind, []byte(`{"hello":"world"}`)); err != nil || !created {
		t.Fatalf("seed %s: created=%v, err=%v", id, created, err)
	}
}

func TestWorkersProcessDifferentJobsConcurrently(t *testing.T) {
	first := Store{DB: openTestDB(t)}
	second := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := "test-" + rand.Text()
	ids := map[string]bool{kind + "-a": true, kind + "-b": true}
	for id := range ids {
		putWorkerJob(t, ctx, first, id, kind)
	}

	start := make(chan struct{})
	active := make(chan Job, 2)
	release := make(chan struct{})
	done := make(chan error, 2)
	for i, store := range []Store{first, second} {
		worker := Worker{
			Store: store, Kind: kind, ID: []string{"worker-a", "worker-b"}[i],
			Handle: func(ctx context.Context, job Job) error {
				active <- job
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			},
		}
		go func() {
			<-start
			worked, err := worker.RunOne(ctx)
			if err == nil && !worked {
				err = errors.New("worker did not claim a job")
			}
			done <- err
		}()
	}
	close(start)

	// Both handlers must enter while neither is allowed to finish.
	claims := make(map[string]string, 2)
	owners := make(map[string]bool, 2)
	for range 2 {
		select {
		case job := <-active:
			if !ids[job.ID] || claims[job.ID] != "" || job.ClaimedBy == nil || owners[*job.ClaimedBy] || job.ClaimedAt == nil {
				t.Fatalf("expected a new job and worker for each claim; got %+v", job)
			}
			claims[job.ID] = *job.ClaimedBy
			owners[*job.ClaimedBy] = true
			saved, err := first.Get(ctx, job.ID)
			if err != nil || saved.Status != "running" {
				t.Fatalf("claim not persisted: %+v, err=%v", saved, err)
			}
		case err := <-done:
			t.Fatalf("worker exited before both handlers started: %v", err)
		case <-ctx.Done():
			t.Fatal("both workers did not enter their handlers concurrently")
		}
	}
	if _, err := first.Claim(ctx, "worker-c", kind); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("another worker should not claim either running job: %v", err)
	}
	close(release)
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("workers did not complete")
		}
	}
	for id, owner := range claims {
		job, err := first.Get(ctx, id)
		if err != nil || job.Status != "succeeded" || job.ClaimedBy == nil || *job.ClaimedBy != owner || job.FinishedAt == nil {
			t.Fatalf("unexpected final job: %+v, err=%v", job, err)
		}
	}
}

func TestClaimSkipsLockedJob(t *testing.T) {
	db := openTestDB(t)
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := "test-" + rand.Text()
	first, second := kind+"-a", kind+"-b"
	putWorkerJob(t, ctx, store, first, kind)
	putWorkerJob(t, ctx, store, second, kind)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	var locked string
	err = tx.QueryRowContext(ctx, `
		SELECT id FROM jobs WHERE id = $1 FOR UPDATE
	`, first).Scan(&locked)
	if err != nil {
		t.Fatal(err)
	}
	job, err := store.Claim(ctx, "worker-b", kind)
	if err != nil || job.ID != second {
		t.Fatalf("claim must skip the locked job: %+v, err=%v", job, err)
	}
	if err := store.finish(ctx, second, "worker-a", true); !errors.Is(err, ErrClaimLost) {
		t.Fatalf("completion by wrong worker should fail: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	job, err = store.Claim(ctx, "worker-a", kind)
	if err != nil || job.ID != first {
		t.Fatalf("the unlocked job should still be claimable: %+v, err=%v", job, err)
	}
}

func TestWorkerRecordsHandlerFailure(t *testing.T) {
	store := Store{DB: openTestDB(t)}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	kind := "test-" + rand.Text()
	putWorkerJob(t, ctx, store, kind, kind)
	worker := Worker{
		Store: store, Kind: kind, ID: "worker-a",
		Handle: func(context.Context, Job) error { return errors.New("example handler error") },
	}
	if claimed, err := worker.RunOne(ctx); err != nil || !claimed {
		t.Fatalf("worker did not record handler failure: claimed=%v, err=%v", claimed, err)
	}
	job, err := store.Get(ctx, kind)
	if err != nil || job.Status != "failed" || job.FinishedAt == nil {
		t.Fatalf("expected a finished job with failed status: %+v, err=%v", job, err)
	}
}
