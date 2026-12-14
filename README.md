![CI](https://github.com/hvocr/sidequeue/actions/workflows/ci.yml/badge.svg)

# sidequeue

A durable background job queue on PostgreSQL. No Redis, no RabbitMQ, no extra infra.

## Why

Most apps reach for Redis the moment they need background jobs. That means a
second datastore to run, secure, and pay for — and it breaks transactionality:
you can save a user and *lose* the "send welcome email" job if the enqueue
call fails.

sidequeue's thesis: **your existing relational database is already a good
enough job queue.** Enqueue jobs in the same transaction as your business
data. Either both succeed, or neither does.

## How it works

Workers claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`. `FOR UPDATE`
locks the row; `SKIP LOCKED` tells other workers to skip past it instead of
waiting. N concurrent workers get N distinct jobs, zero contention, no broker.

Proven by `TestClaimExactlyOnce`: 32 goroutines race 200 jobs, every job
claimed exactly once, under Go's race detector.

## Install

    go get github.com/hvocr/sidequeue/pkg/queue

Then in your app:

    import "github.com/hvocr/sidequeue/pkg/queue"

    pool, _ := pgxpool.New(ctx, dsn)
    queue.Migrate(ctx, pool)   // creates the jobs table; idempotent

    store := queue.NewStore(pool)
    store.Enqueue(ctx, queue.EnqueueOptions{Kind: "send_email", Payload: myEmail})

    reg := queue.NewRegistry()
    reg.Register("send_email", myHandler)
    queue.NewWorker(store, reg, queue.WorkerConfig{}).Run(ctx)

See [examples/basic](examples/basic/main.go) for a runnable 40-line version.

## Quickstart
docker compose up -d
export DATABASE_URL="postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
go run ./cmd/sidequeue enqueue
go run ./cmd/sidequeue work

text

## CLI

Inspect and operate the queue without writing SQL:
go run ./cmd/sidequeue stats # queue depth by status
go run ./cmd/sidequeue dead # list dead-letter jobs
go run ./cmd/sidequeue retry 42 # requeue a dead job by ID

text

## Guarantees

- Transactional enqueue via `EnqueueTx` — commit or roll back atomically with your business data
- At-least-once delivery (handlers should be idempotent)
- Retries with exponential backoff + jitter
- Dead-letter state for exhausted jobs
- Stale-worker recovery sweeper
- Idempotent enqueue via unique key

## Metrics

The worker exposes Prometheus metrics on `:9090`:
go run ./cmd/sidequeue work &
curl -s localhost:9090/metrics | grep sidequeue_

text

Exposed:

- `sidequeue_jobs_enqueued_total` (counter) — `queue`, `kind`
- `sidequeue_jobs_claimed_total` (counter) — `queue`
- `sidequeue_jobs_completed_total` (counter) — `queue`, `kind`
- `sidequeue_jobs_failed_total` (counter) — `queue`, `kind`, `dead`
- `sidequeue_job_duration_seconds` (histogram) — `queue`, `kind`
- `sidequeue_jobs_inflight` (gauge) — `queue`

`/healthz` returns 200 when the process is up. Metrics are per-process.

## Benchmarks

`go test ./internal/queue -bench=ClaimThroughput -benchtime=10s -run='^$'`
on an Intel i5-10300H (4 cores / 8 threads), Postgres 16 local.

| Workers | Claims/sec |
|---------|------------|
| 1       | 297        |
| 4       | 505        |
| 16      | 1,488      |
| 32      | 1,301      |

Scales near-linearly 1→16 workers, drops at 32 as goroutines and Postgres
connections oversubscribe the 8 hardware threads. The shape is the point:
`SKIP LOCKED` eliminates worker contention, so throughput is limited by
hardware, not by the claim query.

## Design

See `DESIGN.md` for the trade-offs: polling vs `LISTEN/NOTIFY`,
at-least-once vs exactly-once, visibility-timeout recovery, and the
one-statement `CTE+UPDATE` claim.

## License

MIT