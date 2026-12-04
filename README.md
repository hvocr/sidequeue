# sidequeue

A durable background job queue that runs entirely on PostgreSQL.
No Redis. No RabbitMQ. No extra infra.

## Why

Most apps reach for Redis or RabbitMQ the moment they need background jobs.
That means a second datastore to run, secure, and pay for — and it breaks
transactionality: you can save a user and *lose* the "send welcome email" job
if the enqueue call fails.

sidequeue's thesis: **your existing relational database is already a good
enough job queue.** Enqueue jobs in the *same transaction* as your business
data. Either both succeed, or neither does.

## How it works

Concurrent workers claim jobs with:

```sql
SELECT id FROM jobs
WHERE status = 'pending' AND run_at <= NOW()
ORDER BY priority DESC, run_at
LIMIT 1
FOR UPDATE SKIP LOCKED;
