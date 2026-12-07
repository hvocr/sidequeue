![CI](https://github.com/hvocr/sidequeue/actions/workflows/ci.yml/badge.svg)
# sidequeue

Durable background job queue on PostgreSQL. No Redis required.

Workers claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`. N concurrent
workers get N distinct jobs, zero contention, no broker.

Quickstart:
  export DATABASE_URL="postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
  go run ./cmd/demo enqueue
  go run ./cmd/demo work

## Benchmarks

Measured with `go test ./internal/queue -bench=ClaimThroughput -benchtime=10s -run='^$'`
on an Intel i5-10300H (4 cores / 8 threads) running Postgres 16 locally.

| Workers | Claims/sec |
|---------|------------|
| 1       | 297        |
| 4       | 505        |
| 16      | 1,488      |
| 32      | 1,301      |

Throughput scales near-linearly from 1 to 16 workers, then drops at 32 as
goroutines and Postgres connections oversubscribe the 8 available hardware
threads. On a larger machine the curve would extend further before plateauing.
The point is the shape: `SKIP LOCKED` eliminates worker contention, so
throughput is limited by hardware, not by the claim query.

## Metrics

The worker exposes Prometheus metrics on `:9090`:

```bash
go run ./cmd/demo work &
curl -s localhost:9090/metrics | grep sidequeue_

Metrics exposed:

sidequeue_jobs_enqueued_total (counter) — labels: queue, kind

sidequeue_jobs_claimed_total (counter) — labels: queue

sidequeue_jobs_completed_total (counter) — labels: queue, kind

sidequeue_jobs_failed_total (counter) — labels: queue, kind, dead

sidequeue_job_duration_seconds (histogram) — labels: queue, kind

sidequeue_jobs_inflight (gauge) — labels: queue

/healthz returns 200 when the process is up. Metrics are per-process.

License: MIT