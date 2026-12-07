package queue

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"
)

type WorkerConfig struct {
	Queues         []string
	Concurrency    int
	PollInterval   time.Duration
	HandlerTimeout time.Duration
	WorkerID       string
	Metrics        *Metrics // optional; nil disables metrics
}

type Worker struct {
	store    *Store
	registry *Registry
	cfg      WorkerConfig
	metrics  *Metrics
}

func NewWorker(store *Store, registry *Registry, cfg WorkerConfig) *Worker {
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 4
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.HandlerTimeout == 0 {
		cfg.HandlerTimeout = 30 * time.Second
	}
	if len(cfg.Queues) == 0 {
		cfg.Queues = []string{"default"}
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = fmt.Sprintf("worker-%d", rand.Intn(10000))
	}
	return &Worker{store: store, registry: registry, cfg: cfg, metrics: cfg.Metrics}
}

func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := 0; i < w.cfg.Concurrency; i++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			w.loop(ctx, slot)
		}(i)
	}
	wg.Wait()
	slog.Info("worker stopped", "worker_id", w.cfg.WorkerID)
}

func (w *Worker) loop(ctx context.Context, slot int) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		queueName := w.cfg.Queues[slot%len(w.cfg.Queues)]
		job, err := w.store.Claim(ctx, queueName, w.cfg.WorkerID)

		if errors.Is(err, ErrEmpty) {
			w.sleep(ctx)
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Error("claim failed", "err", err)
			w.sleep(ctx)
			continue
		}

		if w.metrics != nil {
			w.metrics.Claimed.WithLabelValues(job.Queue).Inc()
		}
		w.execute(ctx, job)
	}
}

func (w *Worker) execute(ctx context.Context, job *Job) {
	log := slog.With("job_id", job.ID, "kind", job.Kind, "attempt", job.Attempts)
	log.Info("job started")

	if w.metrics != nil {
		w.metrics.Inflight.WithLabelValues(job.Queue).Inc()
		defer w.metrics.Inflight.WithLabelValues(job.Queue).Dec()
	}

	start := time.Now()

	handler, ok := w.registry.Lookup(job.Kind)
	if !ok {
		err := fmt.Errorf("no handler registered for kind %q", job.Kind)
		log.Error("job unhandled", "err", err)
		w.record(job, err, start)
		return
	}

	runCtx, cancel := context.WithTimeout(ctx, w.cfg.HandlerTimeout)
	defer cancel()

	err := handler(runCtx, job.Payload)
	w.record(job, err, start)
}

func (w *Worker) record(job *Job, jobErr error, start time.Time) {
	ctx := context.WithoutCancel(context.Background())

	if w.metrics != nil {
		w.metrics.Duration.WithLabelValues(job.Queue, job.Kind).Observe(time.Since(start).Seconds())
	}

	if jobErr == nil {
		if err := w.store.Complete(ctx, job.ID); err != nil {
			slog.Error("complete failed", "job_id", job.ID, "err", err)
			return
		}
		if w.metrics != nil {
			w.metrics.Done.WithLabelValues(job.Queue, job.Kind).Inc()
		}
		slog.Info("job completed", "job_id", job.ID, "kind", job.Kind)
		return
	}

	if err := w.store.Fail(ctx, job, jobErr); err != nil {
		slog.Error("fail-record failed", "job_id", job.ID, "err", err)
		return
	}

	if w.metrics != nil {
		dead := "false"
		if job.Attempts >= job.MaxAttempts {
			dead = "true"
		}
		w.metrics.Failed.WithLabelValues(job.Queue, job.Kind, dead).Inc()
	}

	slog.Warn("job failed", "job_id", job.ID, "kind", job.Kind,
		"attempt", job.Attempts, "max", job.MaxAttempts, "err", jobErr)
}

func (w *Worker) sleep(ctx context.Context) {
	d := time.Duration(rand.Int63n(int64(w.cfg.PollInterval)) + int64(w.cfg.PollInterval)/2)
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}