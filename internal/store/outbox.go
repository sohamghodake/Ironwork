package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Outbox row statuses.
const (
	OutboxPending    = "pending"
	OutboxDispatched = "dispatched"
	OutboxFailed     = "failed"
)

// OutboxEntry is one pending dispatch command joined with the job it places.
type OutboxEntry struct {
	ID       string
	Attempts int
	// AvailableAt is when the command became eligible for dispatch (its
	// creation, or the end of a retry backoff) — queue wait is measured from
	// here.
	AvailableAt time.Time
	Job         *Job
}

// OutboxStats summarizes the dispatch backlog.
type OutboxStats struct {
	Pending       uint64
	Dispatched    uint64
	Failed        uint64
	OldestPending time.Duration
}

// enqueueOutbox inserts a pending dispatch command for jobID that the relay
// may pick up once delay has elapsed. Runs inside the caller's transaction so
// the command commits atomically with the job change.
func enqueueOutbox(ctx context.Context, tx pgx.Tx, jobID string, delay time.Duration) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox (job_id, available_at) VALUES ($1::uuid, now() + $2::interval)`,
		jobID, delay)
	if err != nil {
		return fmt.Errorf("store: enqueue outbox: %w", err)
	}
	return nil
}

// CreateJobWithOutbox inserts a pending job, its dispatch command, and the
// first entry of its timeline in one transaction — the transactional-outbox
// write. Either all land or none do, so a committed job always has a
// dispatch command waiting for it.
func (s *Store) CreateJobWithOutbox(ctx context.Context, nj NewJob) (*Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	job, err := scanJob(tx.QueryRow(ctx,
		`INSERT INTO jobs (name, kind, payload, priority, max_attempts, timeout_ms)
		 VALUES ($1, $2, $3, $4, $5, $6) RETURNING `+jobColumns,
		nj.Name, nj.Kind, nj.Payload, nj.Priority, nj.MaxAttempts, nj.TimeoutMS))
	if err != nil {
		return nil, err
	}
	if err := enqueueOutbox(ctx, tx, job.ID, 0); err != nil {
		return nil, err
	}
	if err := addEvent(ctx, tx, Event{
		JobID: job.ID, Source: nj.Source, Kind: EventSubmitted,
		Message: fmt.Sprintf("accepted by leader %s: %s job, priority %d, up to %d attempts of %s",
			nj.Source, nj.Kind, nj.Priority, nj.MaxAttempts, time.Duration(nj.TimeoutMS)*time.Millisecond),
	}); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: commit: %w", err)
	}
	return job, nil
}

// ClaimOutbox returns up to limit dispatch commands that are pending and past
// their backoff, highest job priority first and oldest first within a
// priority, each joined with its job. The relay decides per entry whether to
// dispatch, reconcile, or fail based on the job's current status and attempts.
func (s *Store) ClaimOutbox(ctx context.Context, limit int) ([]*OutboxEntry, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT o.id, o.attempts, o.available_at,
		        j.id, j.name, j.kind, j.payload, j.status, COALESCE(j.assigned_worker_id, ''),
		        j.attempts, j.max_attempts, j.priority, j.timeout_ms, j.progress, COALESCE(j.error, ''),
		        NULL::jsonb, j.created_at, j.updated_at, j.started_at, j.finished_at
		 FROM outbox o JOIN jobs j ON j.id = o.job_id
		 WHERE o.status = $1 AND o.available_at <= now()
		 ORDER BY j.priority DESC, o.available_at ASC LIMIT $2`,
		OutboxPending, limit)
	if err != nil {
		return nil, fmt.Errorf("store: claim outbox: %w", err)
	}
	defer rows.Close()

	entries := []*OutboxEntry{}
	for rows.Next() {
		var e OutboxEntry
		var j Job
		if err := rows.Scan(&e.ID, &e.Attempts, &e.AvailableAt,
			&j.ID, &j.Name, &j.Kind, &j.Payload, &j.Status, &j.AssignedWorker,
			&j.Attempts, &j.MaxAttempts, &j.Priority, &j.TimeoutMS, &j.Progress, &j.Error,
			&j.Result, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt); err != nil {
			return nil, fmt.Errorf("store: scan outbox entry: %w", err)
		}
		e.Job = &j
		entries = append(entries, &e)
	}
	return entries, rows.Err()
}

// NextOutboxDue reports how long until the earliest delayed pending command
// (a retry serving its backoff) becomes claimable. It is measured on the
// database clock, the same clock available_at was written with, so host
// clock skew cannot make the relay wake early or late. ok is false when no
// command is waiting.
func (s *Store) NextOutboxDue(ctx context.Context) (time.Duration, bool, error) {
	var secs *float64
	err := s.pool.QueryRow(ctx,
		`SELECT EXTRACT(EPOCH FROM min(available_at) - now())::float8
		 FROM outbox WHERE status = $1 AND available_at > now()`,
		OutboxPending).Scan(&secs)
	if err != nil {
		return 0, false, fmt.Errorf("store: next outbox due: %w", err)
	}
	if secs == nil {
		return 0, false, nil
	}
	return time.Duration(*secs * float64(time.Second)), true, nil
}

// MarkOutboxDispatched records that the command was relayed to a worker.
func (s *Store) MarkOutboxDispatched(ctx context.Context, id string) error {
	return s.exec(ctx,
		`UPDATE outbox SET status = $2, dispatched_at = now() WHERE id = $1::uuid`,
		id, OutboxDispatched)
}

// RecordOutboxFailure bumps the attempt count and records the error, leaving
// the command pending for the next relay sweep.
func (s *Store) RecordOutboxFailure(ctx context.Context, id, errMsg string) error {
	return s.exec(ctx,
		`UPDATE outbox SET attempts = attempts + 1, last_error = $2 WHERE id = $1::uuid`,
		id, errMsg)
}

// MarkOutboxFailed abandons the command after its budgets are exhausted.
func (s *Store) MarkOutboxFailed(ctx context.Context, id, errMsg string) error {
	return s.exec(ctx,
		`UPDATE outbox SET status = $2, last_error = $3 WHERE id = $1::uuid`,
		id, OutboxFailed, errMsg)
}

// OutboxStats returns the current dispatch backlog.
func (s *Store) OutboxStats(ctx context.Context) (OutboxStats, error) {
	var st OutboxStats
	var oldestSeconds *float64
	err := s.pool.QueryRow(ctx,
		`SELECT
		   count(*) FILTER (WHERE status = 'pending'),
		   count(*) FILTER (WHERE status = 'dispatched'),
		   count(*) FILTER (WHERE status = 'failed'),
		   extract(epoch FROM now() - min(available_at) FILTER (WHERE status = 'pending' AND available_at <= now()))
		 FROM outbox`).Scan(&st.Pending, &st.Dispatched, &st.Failed, &oldestSeconds)
	if err != nil {
		return OutboxStats{}, fmt.Errorf("store: outbox stats: %w", err)
	}
	if oldestSeconds != nil {
		st.OldestPending = time.Duration(*oldestSeconds * float64(time.Second))
	}
	return st, nil
}
