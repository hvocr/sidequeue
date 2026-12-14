package queue_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hvocr/sidequeue/pkg/queue"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)

		if err := queue.Migrate(ctx, pool); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := pool.Exec(ctx, "TRUNCATE jobs RESTART IDENTITY"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	return pool
}

func TestClaimExactlyOnce(t *testing.T) {
	pool := testPool(t)
	store := queue.NewStore(pool)
	ctx := context.Background()

	const numJobs = 200
	const numWorkers = 32

	for i := 0; i < numJobs; i++ {
		if _, err := store.Enqueue(ctx, queue.EnqueueOptions{
			Kind:    "noop",
			Payload: map[string]any{"n": i},
		}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	var (
		mu      sync.Mutex
		claimed = make(map[int64]int)
		wg      sync.WaitGroup
	)

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				job, err := store.Claim(ctx, "default", fmt.Sprintf("w%d", workerID))
				if err == queue.ErrEmpty {
					return
				}
				if err != nil {
					t.Errorf("claim: %v", err)
					return
				}
				mu.Lock()
				claimed[job.ID]++
				mu.Unlock()

				time.Sleep(time.Millisecond)
				if err := store.Complete(ctx, job.ID); err != nil {
					t.Errorf("complete: %v", err)
				}
			}
		}(w)
	}
	wg.Wait()

	if len(claimed) != numJobs {
		t.Fatalf("expected %d distinct jobs, got %d", numJobs, len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Errorf("job %d claimed %d times (want 1)", id, count)
		}
	}
}

func TestIdempotencyKey(t *testing.T) {
	pool := testPool(t)
	store := queue.NewStore(pool)
	ctx := context.Background()

	opts := queue.EnqueueOptions{
		Kind:           "noop",
		Payload:        map[string]any{},
		IdempotencyKey: "welcome:user@example.com",
	}
	id1, err := store.Enqueue(ctx, opts)
	if err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	id2, err := store.Enqueue(ctx, opts)
	if err != nil {
		t.Fatalf("second enqueue: %v", err)
	}
	if id1 != id2 {
		t.Fatalf("idempotency broken: first=%d second=%d", id1, id2)
	}
}
// TestFailRetryThenDead walks a single job through its full failure lifecycle:
// claim → fail (retries, backoff) → claim → fail (dead-letter).
func TestFailRetryThenDead(t *testing.T) {
	pool := testPool(t)
	store := queue.NewStore(pool)
	ctx := context.Background()

	id, err := store.Enqueue(ctx, queue.EnqueueOptions{
		Kind:        "always_fails",
		MaxAttempts: 2,
	})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	job, err := store.Claim(ctx, "default", "w1")
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if job.ID != id {
		t.Fatalf("claimed wrong job: got %d want %d", job.ID, id)
	}
	if job.Attempts != 1 {
		t.Fatalf("attempts after first claim: got %d want 1", job.Attempts)
	}

	if err := store.Fail(ctx, job, errors.New("boom")); err != nil {
		t.Fatalf("fail: %v", err)
	}

	var status, lastError string
	var runAt time.Time
	if err := pool.QueryRow(ctx,
		`SELECT status, COALESCE(last_error,''), run_at FROM jobs WHERE id = $1`, id).
		Scan(&status, &lastError, &runAt); err != nil {
		t.Fatalf("query: %v", err)
	}
	if status != "pending" {
		t.Errorf("after first fail: status = %q, want pending", status)
	}
	if lastError != "boom" {
		t.Errorf("after first fail: last_error = %q, want boom", lastError)
	}
	if !runAt.After(time.Now()) {
		t.Errorf("after first fail: run_at = %v, want future (backoff)", runAt)
	}

	// Rewind run_at so we can claim immediately without waiting on backoff.
	if _, err := pool.Exec(ctx, `UPDATE jobs SET run_at = NOW() WHERE id = $1`, id); err != nil {
		t.Fatalf("rewind: %v", err)
	}

	job, err = store.Claim(ctx, "default", "w1")
	if err != nil {
		t.Fatalf("claim2: %v", err)
	}
	if job.Attempts != 2 {
		t.Fatalf("attempts after second claim: got %d want 2", job.Attempts)
	}

	if err := store.Fail(ctx, job, errors.New("boom2")); err != nil {
		t.Fatalf("fail2: %v", err)
	}

	if err := pool.QueryRow(ctx,
		`SELECT status, COALESCE(last_error,'') FROM jobs WHERE id = $1`, id).
		Scan(&status, &lastError); err != nil {
		t.Fatalf("query2: %v", err)
	}
	if status != "dead" {
		t.Errorf("after final fail: status = %q, want dead", status)
	}
	if lastError != "boom2" {
		t.Errorf("after final fail: last_error = %q, want boom2", lastError)
	}
}

// TestEnqueueTxCommitAndRollback proves the headline claim: a job enqueued
// inside a caller's transaction is committed with it, and rolled back with it.
// If rollback left a job behind, "enqueue in the same transaction as your
// business data" would be false.
func TestEnqueueTxCommitAndRollback(t *testing.T) {
	pool := testPool(t)
	store := queue.NewStore(pool)
	ctx := context.Background()

	// Commit path: job must exist after commit.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	commitID, err := store.EnqueueTx(ctx, tx, queue.EnqueueOptions{
		Kind:    "tx_commit",
		Payload: map[string]any{"n": 1},
	})
	if err != nil {
		t.Fatalf("enqueue in tx: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE id = $1`, commitID).Scan(&count); err != nil {
		t.Fatalf("query after commit: %v", err)
	}
	if count != 1 {
		t.Errorf("after commit: job %d count = %d, want 1", commitID, count)
	}

	// Rollback path: job must NOT exist after rollback.
	tx, err = pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin2: %v", err)
	}
	rollbackID, err := store.EnqueueTx(ctx, tx, queue.EnqueueOptions{
		Kind:    "tx_rollback",
		Payload: map[string]any{"n": 2},
	})
	if err != nil {
		t.Fatalf("enqueue in tx2: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE id = $1`, rollbackID).Scan(&count); err != nil {
		t.Fatalf("query after rollback: %v", err)
	}
	if count != 0 {
		t.Errorf("after rollback: job %d count = %d, want 0 (transactional enqueue broken)", rollbackID, count)
	}
}

// TestRecoverStale verifies that a job stuck in 'running' (worker died mid-flight)
// is reset to 'pending' once its lock is older than the visibility timeout,
// while a freshly-locked job is left alone.
func TestRecoverStale(t *testing.T) {
	pool := testPool(t)
	store := queue.NewStore(pool)
	ctx := context.Background()

	// Enqueue two jobs and claim them both, so both are 'running'.
	for i := 0; i < 2; i++ {
		if _, err := store.Enqueue(ctx, queue.EnqueueOptions{Kind: "stale_test"}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	oldJob, err := store.Claim(ctx, "default", "dead-worker")
	if err != nil {
		t.Fatalf("claim old: %v", err)
	}
	freshJob, err := store.Claim(ctx, "default", "alive-worker")
	if err != nil {
		t.Fatalf("claim fresh: %v", err)
	}

	// Backdate the old job's lock so it looks like a dead worker from 10 min ago.
	if _, err := pool.Exec(ctx,
		`UPDATE jobs SET locked_at = NOW() - interval '10 minutes' WHERE id = $1`,
		oldJob.ID); err != nil {
		t.Fatalf("backdate: %v", err)
	}

	// Sweep with a 2-minute visibility timeout: old job (10m) must recover,
	// fresh job (0m) must be untouched.
	n, err := store.RecoverStale(ctx, 2*time.Minute)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if n != 1 {
		t.Errorf("recovered %d jobs, want 1", n)
	}

	var oldStatus, freshStatus string
	if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, oldJob.ID).Scan(&oldStatus); err != nil {
		t.Fatalf("query old: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, freshJob.ID).Scan(&freshStatus); err != nil {
		t.Fatalf("query fresh: %v", err)
	}
	if oldStatus != "pending" {
		t.Errorf("old job status = %q, want pending", oldStatus)
	}
	if freshStatus != "running" {
		t.Errorf("fresh job status = %q, want running (should not be swept)", freshStatus)
	}
}