package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const DefaultLease = 30 * time.Second

type Worker struct {
	Store  Store
	ID     string
	Kind   string
	Lease  time.Duration
	Handle func(context.Context, Job) error
}

// RunOne returns false when there is no eligible job of this worker's kind.
func (w Worker) RunOne(ctx context.Context) (bool, error) {
	lease := w.Lease
	if lease == 0 {
		lease = DefaultLease
	}
	job, err := w.Store.Claim(ctx, w.ID, w.Kind, lease)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim job: %w", err)
	}
	handlerCtx, stopHandler := context.WithCancel(ctx)
	defer stopHandler()
	renewed := make(chan error, 1)
	go func() {
		renewalErr := w.keepClaim(handlerCtx, job, lease)
		if renewalErr != nil {
			stopHandler()
		}
		renewed <- renewalErr
	}()
	handleErr := w.Handle(handlerCtx, job)
	stopHandler()
	if err := <-renewed; err != nil {
		if errors.Is(err, ErrClaimLost) {
			slog.Warn("claim lost", "id", job.ID, "worker", w.ID, "attempt", job.Attempts)
			return true, nil
		}
		return true, fmt.Errorf("renew job %s: %w", job.ID, err)
	}
	if handleErr != nil {
		slog.Error("job failed", "id", job.ID, "worker", w.ID, "error", handleErr)
	}
	// A shutdown signal can cancel the handler. Allow a short window to record its outcome.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := w.Store.finish(finishCtx, job.ID, w.ID, job.Attempts, handleErr == nil); errors.Is(err, ErrClaimLost) {
		slog.Warn("completion rejected for expired claim", "id", job.ID, "worker", w.ID, "attempt", job.Attempts)
	} else if err != nil {
		return true, fmt.Errorf("finish job %s: %w", job.ID, err)
	}
	return true, nil
}

func (w Worker) keepClaim(ctx context.Context, job Job, lease time.Duration) error {
	ticker := time.NewTicker(lease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			renewCtx, cancel := context.WithTimeout(ctx, lease/3)
			err := w.Store.renew(renewCtx, job.ID, w.ID, job.Attempts, lease)
			cancel()
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
		}
	}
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
