![CI](https://github.com/hvocr/sidequeue/actions/workflows/ci.yml/badge.svg)
# sidequeue

Durable background job queue on PostgreSQL. No Redis required.

Workers claim jobs with `SELECT ... FOR UPDATE SKIP LOCKED`. N concurrent
workers get N distinct jobs, zero contention, no broker.

Quickstart:
  export DATABASE_URL="postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
  go run ./cmd/demo enqueue
  go run ./cmd/demo work

License: MIT
