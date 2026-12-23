package queue

import (
	"context"
	"crypto/rand"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func BenchmarkWorkers(b *testing.B) {
	for _, count := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("workers-%d", count), func(b *testing.B) {
			benchmarkWorkers(b, count)
		})
	}
}

func benchmarkWorkers(b *testing.B, count int) {
	db := openTestDB(b)
	db.SetMaxOpenConns(2 * count)
	db.SetMaxIdleConns(2 * count)
	store := Store{DB: db}
	kind := "bench-" + rand.Text()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := db.ExecContext(ctx, `DELETE FROM jobs WHERE kind = $1`, kind); err != nil {
			b.Errorf("clean up benchmark jobs: %v", err)
		}
	})

	// Seed jobs outside the timer. Workers use the same claim and finish path as the CLI.
	if _, err := db.ExecContext(ctx, `
		INSERT INTO jobs (id, kind, payload)
		SELECT $1::text || '-' || job_number, $1::text, '{}'::jsonb
		FROM generate_series(1, $2::integer) AS jobs(job_number)
	`, kind, b.N); err != nil {
		b.Fatal(err)
	}

	var next atomic.Int64
	var workload sync.WaitGroup
	durations := make([]time.Duration, b.N)
	errs := make(chan error, count)
	b.ResetTimer()
	for i := range count {
		worker := Worker{Store: store, Kind: kind, ID: fmt.Sprintf("bench-worker-%d", i+1),
			Handle: func(context.Context, Job) error { return nil },
		}
		workload.Go(func() {
			for {
				index := int(next.Add(1) - 1)
				if index >= b.N {
					return
				}
				start := time.Now()
				completed, err := worker.RunOne(ctx)
				durations[index] = time.Since(start)
				if err != nil || !completed {
					errs <- fmt.Errorf("job %d: completed=%t, err=%v", index, completed, err)
					cancel()
					return
				}
			}
		})
	}
	workload.Wait()
	b.StopTimer()
	close(errs)
	for err := range errs {
		b.Error(err)
	}
	if b.Failed() {
		return
	}

	var completed, used int
	err := db.QueryRowContext(ctx, `
		SELECT count(*), count(DISTINCT claimed_by)
		FROM jobs WHERE kind = $1 AND status = 'succeeded'
	`, kind).Scan(&completed, &used)
	if err != nil || completed != b.N {
		b.Fatalf("expected %d completed jobs, got %d (err=%v)", b.N, completed, err)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[(95*len(durations)+99)/100-1]
	b.ReportMetric(float64(completed)/b.Elapsed().Seconds(), "jobs/s")
	b.ReportMetric(p95.Seconds()*1000, "p95-ms/job")
	b.ReportMetric(float64(used), "workers-used")
}
