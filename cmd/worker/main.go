package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/basilyousif/distributed-task-queue/internal/queue"
	_ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
	poll := flag.Duration("poll", 250*time.Millisecond, "how often to check for a job when idle")
	lease := flag.Duration("lease", queue.DefaultLease, "how long a worker owns a job between heartbeats")
	flag.Parse()
	if *poll <= 0 || *lease < 3*time.Millisecond || flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*poll, *lease); err != nil {
		slog.Error("worker stopped", "error", err)
		os.Exit(1)
	}
}

func run(poll, lease time.Duration) error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("set DATABASE_URL to the PostgreSQL connection string")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return errors.New("invalid PostgreSQL connection configuration")
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancel := context.WithTimeout(ctx, 10*time.Second)
	err = queue.Migrate(startup, db)
	cancel()
	if err != nil {
		return fmt.Errorf("prepare PostgreSQL schema: %w", err)
	}

	id := "worker-" + rand.Text()
	worker := queue.Worker{
		Store: queue.Store{DB: db},
		ID:    id,
		Kind:  "echo",
		Lease: lease,
		Handle: func(_ context.Context, job queue.Job) error {
			slog.Info("echo job", "id", job.ID, "worker", id, "payload", string(job.Payload))
			return nil
		},
	}
	slog.Info("worker ready", "worker", id, "kind", worker.Kind)
	return worker.Run(ctx, poll)
}
