// A minimal end-to-end example: connect, migrate, enqueue, work.
//
// Run:
//
//	go run ./examples/basic
//
// Requires DATABASE_URL pointing at a live Postgres.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/hvocr/sidequeue/pkg/queue"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL not set")
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if err := queue.Migrate(ctx, pool); err != nil {
		log.Fatal(err)
	}

		if _, err := pool.Exec(ctx, "TRUNCATE jobs RESTART IDENTITY"); err != nil {
		log.Fatal(err)
	}

	store := queue.NewStore(pool)

	for i := 0; i < 3; i++ {
		if _, err := store.Enqueue(ctx, queue.EnqueueOptions{
			Kind:    "greet",
			Payload: map[string]any{"name": fmt.Sprintf("user%d", i)},
		}); err != nil {
			log.Fatal(err)
		}
	}
	log.Println("enqueued 3 jobs")

	reg := queue.NewRegistry()
	reg.Register("greet", func(ctx context.Context, payload []byte) error {
		var p struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(payload, &p); err != nil {
			return err
		}
		log.Printf("hello, %s", p.Name)
		return nil
	})

	worker := queue.NewWorker(store, reg, queue.WorkerConfig{
		Concurrency: 2,
	})
	worker.Run(ctx) // blocks until ctx times out (~5s)
	log.Println("worker stopped")
}