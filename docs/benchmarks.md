# Queue benchmarks

Run against a development PostgreSQL database. Set `TEST_DATABASE_URL` using the README quickstart.

```sh
go test -run '^$' -bench '^BenchmarkWorkers$' -benchtime=1000x -count=3 ./internal/queue
```

Each run seeds 1,000 independent jobs of a unique kind and starts 1, 2, or 4 Go workers. The timed section includes PostgreSQL claims and completions, plus a no-op job handler. Seeding, checking the final rows, and deleting the benchmark jobs happen outside the timer.

- **jobs/s** is overall processing throughput.
- **p95-ms/job** is the 95th-percentile time from a worker beginning its claim to recording completion. It excludes time spent waiting in the backlog.
- **workers-used** confirms how many workers actually finished jobs. Go's standard **ns/op** reports elapsed batch time divided by completed jobs.

These figures describe this local setup and lightweight workload. Real handlers, remote database latency, and concurrent workloads can change the results.


## Measured results

Measured on Windows amd64 with Go 1.26, an AMD Ryzen 5 5600X, and PostgreSQL 17.12 in local Docker Compose. Each row summarizes three runs of 1,000 jobs. Every configured worker completed jobs in every run.

| Workers | Median jobs/s | Jobs/s range | Median of run p95 latencies |
| ---: | ---: | ---: | ---: |
| 1 | 15.56 | 13.98–15.76 | 81.35 ms |
| 2 | 16.02 | 14.33–16.51 | 186.00 ms |
| 4 | 30.15 | 24.11–32.76 | 170.50 ms |

Four workers completed the batch at about 1.9 times the one-worker throughput in these runs, while the median run's p95 latency was higher. Two workers showed little throughput change on this setup. The benchmark doesn't isolate which database or host resources limited throughput.

The full run took about eight minutes on this setup. For a quick check, substitute `-benchtime=20x -count=1`. Use the full command for comparisons.
