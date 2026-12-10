package queue_test

import (
	"context"
	"fmt"
	"os"
	"sync"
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

	schema, err := os.ReadFile("../../migrations/001_init.sql")
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := pool.Exec(ctx, string(schema)); err != nil {
		t.Fatalf("apply schema: %v", err)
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
