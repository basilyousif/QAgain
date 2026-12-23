package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

type Worker struct {
	Store  Store
	ID     string
	Kind   string
	Handle func(context.Context, Job) error
}

// RunOne returns false when no pending job of this worker's kind is available.
func (w Worker) RunOne(ctx context.Context) (bool, error) {
	job, err := w.Store.Claim(ctx, w.ID, w.Kind)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim job: %w", err)
	}
	handleErr := w.Handle(ctx, job)
	if handleErr != nil {
		slog.Error("job failed", "id", job.ID, "worker", w.ID, "error", handleErr)
	}
	// A shutdown signal can cancel the handler. Allow a short window to record its outcome.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := w.Store.finish(finishCtx, job.ID, w.ID, handleErr == nil); err != nil {
		return true, fmt.Errorf("finish job %s: %w", job.ID, err)
	}
	return true, nil
}

func (w Worker) Run(ctx context.Context, pollInterval time.Duration) error {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		worked, err := w.RunOne(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) && ctx.Err() != nil {
				return nil
			}
			return err
		}
		if !worked {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
		}
	}
	return nil
}
