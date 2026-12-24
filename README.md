# Distributed Task Queue

A PostgreSQL-backed task queue with concurrent Go workers. Submit a job over HTTP, see which worker claimed it, and watch a replacement worker recover it if the original process dies.

## System architecture

```mermaid
flowchart TD
    Client["Client"]
    API["Go HTTP API<br/>Submit jobs and read status"]
    DB[("PostgreSQL<br/>Job rows, attempts, and lease deadlines")]

    subgraph Workers["Go workers"]
        direction LR
        A["Worker A"]
        B["Worker B"]
    end

    Client <-->|"PUT or GET a job"| API
    API <-->|"Insert or look up a job"| DB
    DB <-->|"Claim, renew, and finish"| A
    DB <-->|"Claim, renew, and finish"| B
```

For `job-123`, PostgreSQL saves a pending row. Worker A claims it and keeps the lease alive while it works. If A crashes, Worker B can claim the same row on attempt 2 after the deadline. Both workers use the same database, so job status survives API and worker restarts.

## Quickstart

Install Go 1.26, Docker with Compose, and Git. The database listens on loopback port 55432. The API listens on loopback port 8080.

```powershell
git clone https://github.com/basilyousif/distributed-task-queue.git
cd distributed-task-queue
docker compose up -d --wait
$env:DATABASE_URL = 'postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'
go run ./cmd/queue
```

In another terminal in the same folder, set the same `DATABASE_URL` and run `go run ./cmd/worker`. Add a second worker in another terminal to process jobs concurrently.

Submit an echo job from a third terminal. The first response contains the stored job. Repeat the GET after a worker logs the job ID to see `succeeded`, the worker ID, and the attempt count.

```powershell
$id = 'echo-' + [guid]::NewGuid().ToString('N')
$uri = "http://127.0.0.1:8080/jobs/$id"
$job = @{ kind = 'echo'; payload = @{ message = 'hello from the queue' } } | ConvertTo-Json
Invoke-RestMethod -Method Put -Uri $uri -ContentType 'application/json' -Body $job
Invoke-RestMethod -Uri $uri
```

For Bash or Zsh, use `export DATABASE_URL='postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'` in the API and worker terminals. To submit and read a job:

```sh
uri="http://127.0.0.1:8080/jobs/echo-$(date +%s)"
curl -fsS -X PUT "$uri" -H 'Content-Type: application/json' \
  --data '{"kind":"echo","payload":{"message":"hello from the queue"}}'
curl -fsS "$uri"
```

Stop the API and workers with Ctrl+C. `docker compose stop` stops PostgreSQL while preserving its named volume.

## Crash recovery demo

The demo starts a worker subprocess, waits for it to claim a job, kills it, and verifies that a replacement completes the same job on attempt 2. It prints the claim deadline and the outcome at each step. Only the database needs to be running because the test starts its own workers.

```powershell
$env:TEST_DATABASE_URL = 'postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'
go test -v -count=1 -run '^TestWorkerProcessCrashRecovery$' ./internal/queue
```

In Bash or Zsh, use `export TEST_DATABASE_URL='postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'` and run the same `go test` command. Use a development database for all tests and benchmarks.

## How it works

1. **Submit.** `PUT /jobs/{id}` stores a job in PostgreSQL. Retrying the same ID with the same kind and JSON payload returns the existing job. Different input under the same ID returns `409`.
2. **Claim.** A worker selects and marks a job running in one statement. `FOR UPDATE SKIP LOCKED` lets another worker claim an available row while the first row is locked. Work runs after the claim statement commits.
3. **Recover.** The default claim lasts 30 seconds. A healthy worker renews its deadline. If it stops renewing, another worker can claim the job after expiry. Completion requires the worker ID, attempt number, and a valid deadline.
4. **Retry.** Handler errors schedule a retry after 1 second, then 2 seconds. An expired claim is eligible immediately. The job becomes `failed` if all three attempts fail or expire.

A worker can perform a side effect and crash before recording completion. Make handlers safe to run again, for example by using the job ID as an idempotency key in the destination system. The bundled worker handles `echo` jobs. Other job kinds remain pending until a matching worker is available.

| Endpoint | Result |
| --- | --- |
| `PUT /jobs/{id}` | `201` on creation, `200` on an identical retry, or `409` if the ID is already used for different input. |
| `GET /jobs/{id}` | Job and current status, or `404` if it is missing. |
| `GET /readyz` | `204` when PostgreSQL responds. |

IDs and kinds accept up to 64 letters, digits, underscores, or hyphens and start with a letter or digit. Payloads are JSON objects, with a 64 KiB request limit. Stop older worker processes before upgrading an existing development database. The migration makes jobs claimed by workers from the pre-lease version eligible for recovery.

## Verify and benchmark

```sh
go test -v -count=1 ./...
go vet ./...
go test -run '^$' -bench '^BenchmarkWorkers$' -benchtime=1000x -count=3 ./internal/queue
```

Set `TEST_DATABASE_URL` as in the crash demo before running these commands. The integration suite covers restarts, simultaneous claims, crash recovery, heartbeats, retries, and stale completion rejection. [Benchmark method and local results](docs/benchmarks.md)
