# Distributed Task Queue

A Go service for submitting background jobs and storing them in PostgreSQL. Go workers claim independent jobs and record the outcome in PostgreSQL.

## Try it locally

Install Go 1.26 and Docker Compose. Start the local database, set the connection string, and run the API. In PowerShell:

```powershell
docker compose up -d --wait
$env:DATABASE_URL = 'postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'
go run ./cmd/queue
```

From another PowerShell terminal, submit a job and inspect it.

```powershell
$job = @{ kind = 'generate-report'; payload = @{ month = '2026-12' } } | ConvertTo-Json
Invoke-RestMethod -Method Put -Uri 'http://127.0.0.1:8080/jobs/report-december' -ContentType 'application/json' -Body $job
Invoke-RestMethod -Uri 'http://127.0.0.1:8080/jobs/report-december'
```

Stop the API with Ctrl+C and start it again. The same GET returns the same ID, payload, creation time, and status.

For Bash or Zsh, run `docker compose up -d --wait` and then start the API:

```sh
DATABASE_URL='postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable' go run ./cmd/queue
```

In a second shell:

```sh
curl -fsS -X PUT http://127.0.0.1:8080/jobs/report-december \
  -H 'Content-Type: application/json' \
  --data '{"kind":"generate-report","payload":{"month":"2026-12"}}'
curl -fsS http://127.0.0.1:8080/jobs/report-december
```

## Run workers

Start two instances of the worker in separate terminals. Set the same `DATABASE_URL` in each terminal as the API.

```powershell
go run ./cmd/worker
```

Both workers accept `echo` jobs and log the payload. Each instance gets its own worker ID. Submit several jobs with different IDs to give both workers work to claim.

```powershell
foreach ($i in 1..6) {
  $id = 'echo-' + [guid]::NewGuid().ToString('N')
  $job = @{ kind = 'echo'; payload = @{ number = $i } } | ConvertTo-Json
  Invoke-RestMethod -Method Put -Uri "http://127.0.0.1:8080/jobs/$id" -ContentType 'application/json' -Body $job
}
```

A job starts as `pending`, becomes `running` when claimed, and ends as `succeeded` or `failed`. The API exposes the worker ID and timestamps after a claim. Unsupported job kinds stay pending until a matching worker is available.

PostgreSQL selects and marks one job running in one statement. `FOR UPDATE SKIP LOCKED` lets a worker claim the next eligible row while another worker holds a row lock. The job handler runs after the statement releases its lock. A worker that exits abruptly may leave a job running. Expiring claims and retries are the next milestone.

## API

| Request | Behavior |
| --- | --- |
| `PUT /jobs/{id}` | Creates a job with a JSON object payload and returns `201`. Submitting the same ID, kind, and payload again returns the existing job with `200`. Reusing the ID for different input returns `409`. |
| `GET /jobs/{id}` | Returns the saved job, or `404` if it is missing. |
| `GET /readyz` | Returns `204` when PostgreSQL responds. |

IDs and job kinds use up to 64 letters, digits, underscores, or hyphens and start with a letter or digit. The request body limit is 64 KiB. IDs are caller-chosen so the caller can safely retry a request after a timeout.

The database primary key decides which concurrent request creates the job. The service compares retried payloads as JSON values, so object key order and whitespace do not affect the result. The Compose volume stores job data across API and database restarts. This local setup binds to loopback by default.

## Tests

```powershell
$env:TEST_DATABASE_URL = 'postgres://taskqueue:local-queue@127.0.0.1:55432/taskqueue?sslmode=disable'
go test -count=1 -v ./...
go vet ./...
```

The PostgreSQL tests check that concurrent submissions create one row, conflicting submissions preserve the original job, and jobs survive reopening the database connection. The worker tests hold two handlers open together and verify distinct job IDs. A separate test locks a pending row and verifies that a second database connection can claim another row before the first lock is released. The HTTP validation tests also run without a database.
