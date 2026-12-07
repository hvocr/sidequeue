# Design decisions

Trade-offs behind sidequeue's architecture. Not "the best possible queue" —
explicit about what was chosen, what was rejected, and why.

## 1. Claim: `FOR UPDATE SKIP LOCKED` over `LISTEN/NOTIFY`

**Chosen:** workers poll `SELECT ... FOR UPDATE SKIP LOCKED`.

**Rejected:** `LISTEN/NOTIFY` for real-time dispatch.

`LISTEN/NOTIFY` gives near-zero dispatch latency but is *ephemeral*: if no
worker is connected when `NOTIFY` fires, the notification is lost. Recovery
requires a fallback poll anyway — so you end up with two code paths to test.
Polling is durable, simpler, one path.

The cost is latency proportional to the poll interval (default 500ms) plus
jitter to prevent worker thundering-herd. For the target use case (background
emails, exports, webhooks) 0.5–1s is well within budget. For latency-critical
work this trade-off would be wrong — that's why the interval is configurable.

## 2. Delivery: at-least-once, not exactly-once

**Chosen:** at-least-once.

**Rejected:** exactly-once.

Exactly-once requires the queue and the side effect (sending an email,
charging a card) to share a transaction. They don't — the email goes over
SMTP, the charge goes to Stripe. Any protocol claiming otherwise is either
2PC (which most external services don't support) or wrong.

The honest contract: **a job may run more than once.** Handlers must be
idempotent. This is a documented property, not a hidden bug — same contract
as SQS, Cloud Tasks, every production queue in the wild.

`idempotency_key` on enqueue covers the *producer* side: if the caller
retries the enqueue (network hiccup, app restart), the queue returns the
original job ID instead of creating a duplicate. The consumer side is the
handler's responsibility, and the README says so explicitly.

## 3. Stale recovery: visibility timeout, not heartbeats

**Chosen:** a background sweeper resets jobs stuck in `running` past a
configurable `visibility_timeout`.

**Rejected:** per-job heartbeats.

Heartbeats give finer liveness detection but require a second thread per
worker and a heartbeat column that grows. For the target workloads (handlers
that complete in seconds to minutes), a coarse visibility timeout is
sufficient and the code stays tiny. A crash is recovered within
`visibility_timeout` — not instantly, but bounded and predictable.

The constraint: **`visibility_timeout` must exceed your longest handler
runtime.** If a handler runs 3 minutes and the timeout is 2, the sweeper
will reset it mid-execution and you'll get a duplicate run. Documented in
the README because it's the kind of footgun that must not be discovered in
production.

## 4. Claim query: one CTE+UPDATE, not SELECT-then-UPDATE

**Chosen:** a single `WITH next AS (... FOR UPDATE SKIP LOCKED) UPDATE ...`
statement.

**Rejected:** `SELECT` a job, then separately `UPDATE` it to `running`.

Two statements opens a window between them where a second worker can grab
the same row. Closing that window requires application-level locking or a
second transaction with its own bugs. The CTE form is atomic: the lock and
the state change happen in the same statement, and Postgres's `UPDATE ...
FROM` guarantees the row updated is the row locked.

This looks like a style preference until the first concurrent run — then
it's the entire reason the queue is correct.

## 5. What this design does *not* try to do

Explicit non-goals — knowing what you're not building is part of knowing
what you are:

- **Not a distributed system.** One Postgres, any number of workers. No
  replication, no partitioning, no cross-region.
- **Not high-throughput.** `SKIP LOCKED` scales to hundreds-to-low-thousands
  of jobs/sec on a single Postgres; if you need more, use a real broker.
- **Not zero-latency.** See §1.
- **Not a workflow engine.** No DAGs, no dependencies between jobs. If you
  need those, this is the wrong tool.

The thesis is narrow on purpose: **for the 95% of apps that reach for Redis
without needing it, a Postgres-backed queue is simpler, transactional, and
operationally cheaper.**