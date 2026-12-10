package queue

import (
	"context"
	_ "embed"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_init.sql
var schemaSQL string

// Migrate applies the queue's schema (the jobs table and indexes) to the
// database behind pool. Idempotent — safe to call on every process start.
//
// Call this once at startup, before enqueuing or claiming:
//
//	if err := queue.Migrate(ctx, pool); err != nil { ... }
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("queue: migrate: %w", err)
	}
	return nil
}