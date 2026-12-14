package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrEmpty = errors.New("queue: no jobs available")

type Store struct{ pool *pgxpool.Pool }

func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

type EnqueueOptions struct {
	Queue          string
	Kind           string
	Payload        any
	Priority       int
	RunAt          time.Time
	MaxAttempts    int
	IdempotencyKey string
}

type Job struct {
	ID          int64
	Queue       string
	Kind        string
	Payload     []byte
	Attempts    int
	MaxAttempts int
}

// rowQuerier is satisfied by both *pgxpool.Pool and pgx.Tx. It captures the
// single method Enqueue needs, letting the same code path run either on a
// pool (auto-commit) or inside a caller-supplied transaction.
type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Enqueue adds a job using the store's connection pool. The insert commits
// immediately. Use EnqueueTx if you need the job to be atomic with other
// writes.
func (s *Store) Enqueue(ctx context.Context, o EnqueueOptions) (int64, error) {
	return enqueue(ctx, s.pool, o)
}

// EnqueueTx adds a job inside the caller's transaction. If the transaction
// rolls back, the job is not enqueued — no row is created, no worker can
// claim it. This is the "transactional enqueue" that lets you pair business
// writes with job creation atomically:
//
//	tx, err := pool.Begin(ctx)
//	if err != nil { return err }
//	defer tx.Rollback(ctx)
//
//	_, err = tx.Exec(ctx, `INSERT INTO users (email) VALUES ($1)`, email)
//	if err != nil { return err }
//
//	_, err = store.EnqueueTx(ctx, tx, queue.EnqueueOptions{
//		Kind:    "send_welcome_email",
//		Payload: map[string]any{"email": email},
//	})
//	if err != nil { return err }
//
//	return tx.Commit(ctx) // both the user and the job, or neither
func (s *Store) EnqueueTx(ctx context.Context, tx pgx.Tx, o EnqueueOptions) (int64, error) {
	return enqueue(ctx, tx, o)
}

func enqueue(ctx context.Context, q rowQuerier, o EnqueueOptions) (int64, error) {
	if o.Queue == "" {
		o.Queue = "default"
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 5
	}
	if o.RunAt.IsZero() {
		o.RunAt = time.Now()
	}
	payload, err := json.Marshal(o.Payload)
	if err != nil {
		return 0, fmt.Errorf("marshal payload: %w", err)
	}

	var idem any
	if o.IdempotencyKey != "" {
		idem = o.IdempotencyKey
	}

	var id int64
	err = q.QueryRow(ctx, `
		INSERT INTO jobs (queue, kind, payload, priority, run_at, max_attempts, idempotency_key)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
		RETURNING id
	`, o.Queue, o.Kind, payload, o.Priority, o.RunAt, o.MaxAttempts, idem).Scan(&id)

	if errors.Is(err, pgx.ErrNoRows) {
		err = q.QueryRow(ctx,
			`SELECT id FROM jobs WHERE queue = $1 AND idempotency_key = $2`,
			o.Queue, o.IdempotencyKey).Scan(&id)
	}
	if err != nil {
		return 0, fmt.Errorf("enqueue: %w", err)
	}
	return id, nil
}

const claimSQL = `
WITH next AS (
    SELECT id
    FROM jobs
    WHERE status = 'pending'
      AND queue = $1
      AND run_at <= NOW()
    ORDER BY priority DESC, run_at ASC, id ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status    = 'running',
    locked_at = NOW(),
    locked_by = $2,
    attempts  = j.attempts + 1
FROM next
WHERE j.id = next.id
RETURNING j.id, j.queue, j.kind, j.payload, j.attempts, j.max_attempts;
`

func (s *Store) Claim(ctx context.Context, queueName, workerID string) (*Job, error) {
	j := &Job{}
	err := s.pool.QueryRow(ctx, claimSQL, queueName, workerID).
		Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.Attempts, &j.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrEmpty
	}
	if err != nil {
		return nil, fmt.Errorf("claim: %w", err)
	}
	return j, nil
}

func (s *Store) Complete(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed', finished_at = NOW(), locked_at = NULL, last_error = NULL
		WHERE id = $1 AND status = 'running'
	`, id)
	return err
}

func (s *Store) Fail(ctx context.Context, j *Job, jobErr error) error {
	if j.Attempts >= j.MaxAttempts {
		_, err := s.pool.Exec(ctx, `
			UPDATE jobs
			SET status = 'dead', last_error = $2, finished_at = NOW(), locked_at = NULL
			WHERE id = $1
		`, j.ID, jobErr.Error())
		return err
	}
	_, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending', last_error = $2, run_at = $3,
		    locked_at = NULL, locked_by = NULL
		WHERE id = $1
	`, j.ID, jobErr.Error(), time.Now().Add(backoff(j.Attempts)))
	return err
}

func (s *Store) RecoverStale(ctx context.Context, visibilityTimeout time.Duration) (int64, error) {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending', locked_at = NULL, locked_by = NULL
		WHERE status = 'running'
		  AND locked_at < NOW() - make_interval(secs => $1)
	`, visibilityTimeout.Seconds())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func backoff(attempt int) time.Duration {
	const base = 5 * time.Second
	const max = 10 * time.Minute
	d := base << min(attempt-1, 20)
	if d > max || d <= 0 {
		d = max
	}
	half := d / 2
	return half + time.Duration(rand.Int63n(int64(half)+1))
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

type Stat struct {
	Queue  string
	Status string
	Count  int64
}

func (s *Store) Stats(ctx context.Context) ([]Stat, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT queue, status, count(*)
		FROM jobs
		GROUP BY queue, status
		ORDER BY queue, status
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Stat
	for rows.Next() {
		var st Stat
		if err := rows.Scan(&st.Queue, &st.Status, &st.Count); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
	return out, rows.Err()
}

// Retry resets a job to pending so a worker will pick it up again.
func (s *Store) Retry(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending', attempts = 0, run_at = NOW(),
		    last_error = NULL, locked_at = NULL, locked_by = NULL
		WHERE id = $1 AND status IN ('dead', 'completed')
	`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("job %d not found or already pending/running", id)
	}
	return nil
}

// DeadJob is a row from the dead-letter queue.
type DeadJob struct {
	ID        int64
	Kind      string
	Attempts  int
	LastError string
}

// ListDead returns the most recent dead jobs, newest first.
func (s *Store) ListDead(ctx context.Context, limit int) ([]DeadJob, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, kind, attempts, COALESCE(last_error, '')
		FROM jobs
		WHERE status = 'dead'
		ORDER BY finished_at DESC NULLS LAST
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []DeadJob
	for rows.Next() {
		var d DeadJob
		if err := rows.Scan(&d.ID, &d.Kind, &d.Attempts, &d.LastError); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}