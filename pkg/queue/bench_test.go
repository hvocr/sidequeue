package queue_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hvocr/sidequeue/pkg/queue"
)

// BenchmarkClaimThroughput measures jobs/sec at different worker counts.
//
//	go test ./internal/queue -bench=ClaimThroughput -benchtime=10s -run='^$' -v
func BenchmarkClaimThroughput(b *testing.B) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
	}
	ctx := context.Background()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		b.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	schema, err := os.ReadFile("../../migrations/001_init.sql")
	if err != nil {
		b.Fatalf("read schema: %v", err)
	}
	if _, err := pool.Exec(ctx, string(schema)); err != nil {
		b.Fatalf("apply schema: %v", err)
	}

	store := queue.NewStore(pool)

	for _, workers := range []int{1, 4, 16, 32} {
		workers := workers
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.StopTimer()
			if _, err := pool.Exec(ctx, "TRUNCATE jobs RESTART IDENTITY"); err != nil {
				b.Fatalf("truncate: %v", err)
			}
			if _, err := pool.Exec(ctx,
				`INSERT INTO jobs (kind) SELECT 'bench' FROM generate_series(1, $1)`,
				b.N); err != nil {
				b.Fatalf("seed: %v", err)
			}
			b.StartTimer()

			var (
				wg      sync.WaitGroup
				claimed int64
			)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(id int) {
					defer wg.Done()
					for {
						job, err := store.Claim(ctx, "default", fmt.Sprintf("bench-%d", id))
						if err == queue.ErrEmpty {
							return
						}
						if err != nil {
							b.Errorf("claim: %v", err)
							return
						}
						if err := store.Complete(ctx, job.ID); err != nil {
							b.Errorf("complete: %v", err)
						}
						atomic.AddInt64(&claimed, 1)
					}
				}(w)
			}
			wg.Wait()

			if claimed != int64(b.N) {
				b.Fatalf("claimed %d, want %d", claimed, b.N)
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "claims/sec")
		})
	}
}