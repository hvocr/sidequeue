package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"sidequeue/internal/queue"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, nil)))

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://sidequeue:sidequeue@127.0.0.1:5432/sidequeue?sslmode=disable"
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, dsn)
	must(err)
	defer pool.Close()
	must(pool.Ping(ctx))

	schema, err := os.ReadFile("migrations/001_init.sql")
	must(err)
	_, err = pool.Exec(ctx, string(schema))
	must(err)

	store := queue.NewStore(pool)

	cmd := "work"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}

	switch cmd {
	case "enqueue":
		runEnqueue(ctx, store)
	case "work":
		runWorker(ctx, store)
	case "stats", "retry", "dead":
		runCLI(ctx, store, os.Args)
	default:
		fmt.Fprintf(os.Stderr, "usage: %s [enqueue|work|stats|retry <id>|dead]\n", os.Args[0])
		os.Exit(1)
	}
}

func runEnqueue(ctx context.Context, store *queue.Store) {
	for i := 0; i < 20; i++ {
		id, err := store.Enqueue(ctx, queue.EnqueueOptions{
			Kind:    "send_welcome_email",
			Payload: map[string]any{"email": fmt.Sprintf("user%d@example.com", i)},
		})
		must(err)
		slog.Info("enqueued", "kind", "send_welcome_email", "id", id)
	}
	for i := 0; i < 10; i++ {
		id, err := store.Enqueue(ctx, queue.EnqueueOptions{
			Kind:        "flaky_task",
			Payload:     map[string]any{"n": i},
			MaxAttempts: 3,
		})
		must(err)
		slog.Info("enqueued", "kind", "flaky_task", "id", id)
	}
	id1, err := store.Enqueue(ctx, queue.EnqueueOptions{
		Kind: "send_welcome_email", Payload: map[string]any{"email": "dupe@example.com"},
		IdempotencyKey: "welcome:dupe@example.com",
	})
	must(err)
	id2, err := store.Enqueue(ctx, queue.EnqueueOptions{
		Kind: "send_welcome_email", Payload: map[string]any{"email": "dupe@example.com"},
		IdempotencyKey: "welcome:dupe@example.com",
	})
	must(err)
	slog.Info("idempotency check", "first_id", id1, "second_id", id2, "same", id1 == id2)
}

func runWorker(ctx context.Context, store *queue.Store) {
	reg := queue.NewRegistry()

	reg.Register("send_welcome_email", func(ctx context.Context, payload []byte) error {
		var p struct{ Email string `json:"email"` }
		if err := json.Unmarshal(payload, &p); err != nil {
			return err
		}
		time.Sleep(100 * time.Millisecond)
		slog.Info("email sent", "to", p.Email)
		return nil
	})

	reg.Register("flaky_task", func(ctx context.Context, payload []byte) error {
		if rand.Intn(2) == 0 {
			return errors.New("simulated upstream 503")
		}
		slog.Info("flaky_task succeeded")
		return nil
	})

	worker := queue.NewWorker(store, reg, queue.WorkerConfig{
		Queues:      []string{"default"},
		Concurrency: 4,
	})

	go func() {
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				n, err := store.RecoverStale(ctx, 2*time.Minute)
				if err != nil {
					slog.Error("recover stale", "err", err)
				} else if n > 0 {
					slog.Warn("recovered stale jobs", "count", n)
				}
			}
		}
	}()

	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				printStats(ctx, store)
			}
		}
	}()

	slog.Info("worker running — Ctrl+C to stop gracefully")
	worker.Run(ctx)
}

func printStats(ctx context.Context, store *queue.Store) {
	stats, err := store.Stats(ctx)
	if err != nil {
		slog.Error("stats", "err", err)
		return
	}
	for _, s := range stats {
		fmt.Printf("  %-8s %-10s %d\n", s.Queue, s.Status, s.Count)
	}
	fmt.Println("  ---")
}

func must(err error) {
	if err != nil {
		slog.Error("fatal", "err", err)
		os.Exit(1)
	}
}
