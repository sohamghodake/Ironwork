// Package store is the jobs repository over Postgres (pgx). The scheduler
// creates and reads jobs; the worker owns every status transition after
// acceptance (scheduled -> running -> succeeded/failed, or back to pending
// for a retry).
//
// Transitions are guarded by the state they leave, and every write a worker
// makes about a running attempt is fenced by the attempt number: the row only
// changes if it is still running *that* attempt. A worker that was presumed
// dead (its job reclaimed and re-placed) or whose job was cancelled therefore
// cannot overwrite the job when it finally finishes — its write matches no
// row and it learns it was superseded (ErrConflict).
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound is returned when no job matches the given id.
var ErrNotFound = errors.New("job not found")

// ErrConflict is returned when the job exists but is no longer in the state
// the transition expects (already dispatched, cancelled, finished, or now
// running a newer attempt).
var ErrConflict = errors.New("job is not in the expected state")

// Job statuses as stored in the jobs.status column.
const (
	StatusPending   = "pending"
	StatusScheduled = "scheduled"
	StatusRunning   = "running"
	StatusSucceeded = "succeeded"
	StatusFailed    = "failed"
	StatusCancelled = "cancelled"
)

// Execution-policy defaults and bounds, shared by the scheduler's validation
// and the column defaults in migration 00005.
const (
	DefaultPriority    = 5
	MaxPriority        = 9
	DefaultMaxAttempts = 3
	MaxMaxAttempts     = 10
	DefaultTimeout     = 2 * time.Minute
	MinTimeout         = 100 * time.Millisecond
	MaxTimeout         = 5 * time.Minute
)

// Job mirrors one row of the jobs table.
type Job struct {
	ID             string
	Name           string
	Kind           string
	Payload        []byte
	Status         string
	AssignedWorker string
	Attempts       int
	MaxAttempts    int
	Priority       int
	TimeoutMS      int
	Progress       float32
	Error          string
	Result         []byte
	CreatedAt      time.Time
	UpdatedAt      time.Time
	StartedAt      *time.Time
	FinishedAt     *time.Time
}

// NewJob is a validated submission.
type NewJob struct {
	Name        string
	Kind        string
	Payload     []byte
	Priority    int
	MaxAttempts int
	TimeoutMS   int
	// Source is the scheduler instance recording the submission event.
	Source string
}

// Store executes job queries on a pgx pool.
type Store struct {
	pool *pgxpool.Pool
}

// New builds a store over pool.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

const jobColumns = `id, name, kind, payload, status, COALESCE(assigned_worker_id, ''),
	attempts, max_attempts, priority, timeout_ms, progress, COALESCE(error, ''),
	result, created_at, updated_at, started_at, finished_at`

// listColumns is jobColumns for listings: no result (it can be a rendered
// image) and no oversized payload (wordcount text can approach 1 MiB).
const listColumns = `id, name, kind,
	CASE WHEN octet_length(payload) <= 2048 THEN payload END,
	status, COALESCE(assigned_worker_id, ''),
	attempts, max_attempts, priority, timeout_ms, progress, COALESCE(error, ''),
	NULL::jsonb, created_at, updated_at, started_at, finished_at`

func scanJob(row pgx.Row) (*Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Name, &j.Kind, &j.Payload, &j.Status, &j.AssignedWorker,
		&j.Attempts, &j.MaxAttempts, &j.Priority, &j.TimeoutMS, &j.Progress, &j.Error,
		&j.Result, &j.CreatedAt, &j.UpdatedAt, &j.StartedAt, &j.FinishedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: scan job: %w", err)
	}
	return &j, nil
}

// GetJob fetches one job by id (must be a valid UUID).
func (s *Store) GetJob(ctx context.Context, id string) (*Job, error) {
	row := s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id = $1::uuid`, id)
	return scanJob(row)
}

// ListJobs returns the newest jobs, optionally filtered by status, without
// results and with large payloads elided.
func (s *Store) ListJobs(ctx context.Context, status string, limit int) ([]*Job, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT `+listColumns+` FROM jobs
		 WHERE ($1 = '' OR status = $1)
		 ORDER BY created_at DESC LIMIT $2`, status, limit)
	if err != nil {
		return nil, fmt.Errorf("store: list jobs: %w", err)
	}
	defer rows.Close()

	jobs := []*Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

// MarkScheduled records acceptance by a worker. Only a pending job can be
// accepted: a job cancelled (or already placed) since the relay read it is
// ErrConflict, and the worker refuses it.
func (s *Store) MarkScheduled(ctx context.Context, id, workerInstance string) error {
	return s.transition(ctx, id,
		`UPDATE jobs SET status = 'scheduled', assigned_worker_id = $2, progress = 0, updated_at = now()
		 WHERE id = $1::uuid AND status = 'pending' RETURNING attempts`, id, workerInstance)
}

// MarkRunning starts the next execution attempt and returns its number — the
// fencing token every later write about this attempt must present.
func (s *Store) MarkRunning(ctx context.Context, id, workerInstance string) (int, error) {
	var attempt int
	err := s.pool.QueryRow(ctx,
		`UPDATE jobs SET status = 'running', started_at = now(), attempts = attempts + 1,
		        progress = 0, updated_at = now()
		 WHERE id = $1::uuid AND status = 'scheduled' AND assigned_worker_id = $2
		 RETURNING attempts`, id, workerInstance).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, s.missingOrConflict(ctx, id)
	}
	if err != nil {
		return 0, fmt.Errorf("store: mark running: %w", err)
	}
	return attempt, nil
}

// ReportProgress records how far the attempt has got. It doubles as the
// attempt's lease check: ErrConflict means the attempt was superseded and the
// worker should stop it.
func (s *Store) ReportProgress(ctx context.Context, id string, attempt int, progress float32) error {
	return s.transition(ctx, id,
		`UPDATE jobs SET progress = $3, updated_at = now()
		 WHERE id = $1::uuid AND status = 'running' AND attempts = $2 RETURNING attempts`,
		id, attempt, progress)
}

// MarkFinished records the terminal outcome of an attempt (fenced). errMsg is
// stored only when non-empty; result (the handler's JSON output) likewise,
// and is cleared otherwise so a re-executed job never carries a stale result.
func (s *Store) MarkFinished(ctx context.Context, id string, attempt int, succeeded bool, errMsg string, result []byte) error {
	status := StatusSucceeded
	progress := float32(1)
	if !succeeded {
		status = StatusFailed
		progress = 0
	}
	return s.transition(ctx, id,
		`UPDATE jobs SET status = $3, error = NULLIF($4, ''), result = NULLIF($5::text, '')::jsonb,
		        progress = CASE WHEN $3 = 'succeeded' THEN $6 ELSE progress END,
		        finished_at = now(), updated_at = now()
		 WHERE id = $1::uuid AND status = 'running' AND attempts = $2 RETURNING attempts`,
		id, attempt, status, errMsg, string(result), progress)
}

// RetryJob returns a failed attempt's job to pending and enqueues its next
// dispatch command, invisible to the relay until backoff elapses — one
// transaction, fenced by attempt, so a retry is never lost and never doubled.
func (s *Store) RetryJob(ctx context.Context, id string, attempt int, errMsg string, backoff time.Duration) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx,
		`UPDATE jobs SET status = 'pending', assigned_worker_id = NULL, error = NULLIF($3, ''),
		        progress = 0, updated_at = now()
		 WHERE id = $1::uuid AND status = 'running' AND attempts = $2`, id, attempt, errMsg)
	if err != nil {
		return fmt.Errorf("store: retry job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.missingOrConflict(ctx, id)
	}
	if err := enqueueOutbox(ctx, tx, id, backoff); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: commit: %w", err)
	}
	return nil
}

// FailPending fails a job the relay is abandoning before it ever ran (or
// between attempts). Guarded so it cannot clobber a job a worker accepted in
// the meantime.
func (s *Store) FailPending(ctx context.Context, id, reason string) error {
	return s.transition(ctx, id,
		`UPDATE jobs SET status = 'failed', error = $2, finished_at = now(), updated_at = now()
		 WHERE id = $1::uuid AND status = 'pending' RETURNING attempts`, id, reason)
}

// CancelJob moves an unfinished job to cancelled and returns it as it was
// just before (so the caller knows which worker, if any, to interrupt).
// ErrConflict means the job had already finished.
func (s *Store) CancelJob(ctx context.Context, id string) (*Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	before, err := scanJob(tx.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id = $1::uuid FOR UPDATE`, id))
	if err != nil {
		return nil, err
	}
	if before.Status != StatusPending && before.Status != StatusScheduled && before.Status != StatusRunning {
		return nil, ErrConflict
	}
	if _, err := tx.Exec(ctx,
		`UPDATE jobs SET status = 'cancelled', error = 'cancelled', finished_at = now(), updated_at = now()
		 WHERE id = $1::uuid`, id); err != nil {
		return nil, fmt.Errorf("store: cancel job: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: commit: %w", err)
	}
	return before, nil
}

// ReclaimJobs returns a worker's in-flight jobs to pending (clearing the
// assignment), re-enqueues their dispatch commands and records why on each
// job's timeline — all in one transaction, so a crash mid-reclaim never loses
// the intent to re-place them. Used by the leader's reaper for workers whose
// heartbeats died, and by a worker at boot for attempts its previous
// incarnation left behind.
func (s *Store) ReclaimJobs(ctx context.Context, workerInstance, source, reason string) ([]*Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx,
		`UPDATE jobs SET status = 'pending', assigned_worker_id = NULL, progress = 0, updated_at = now()
		 WHERE assigned_worker_id = $1 AND status IN ('scheduled', 'running')
		 RETURNING `+jobColumns,
		workerInstance)
	if err != nil {
		return nil, fmt.Errorf("store: reclaim jobs: %w", err)
	}

	jobs := []*Job{}
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			rows.Close()
			return nil, err
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, j := range jobs {
		if err := enqueueOutbox(ctx, tx, j.ID, 0); err != nil {
			return nil, err
		}
		if err := addEvent(ctx, tx, Event{
			JobID: j.ID, Attempt: j.Attempts, Source: source, Kind: EventReclaimed,
			Message: fmt.Sprintf("%s (attempt %d on %s abandoned)", reason, j.Attempts, workerInstance),
		}); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("store: commit: %w", err)
	}
	return jobs, nil
}

// JobStats summarizes the job table.
type JobStats struct {
	ByStatus           map[string]uint64
	FinishedLastMinute uint64
	MeanRunMS          float64
}

// Stats counts jobs by status and measures recent throughput.
func (s *Store) Stats(ctx context.Context) (JobStats, error) {
	st := JobStats{ByStatus: map[string]uint64{}}
	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM jobs GROUP BY status`)
	if err != nil {
		return st, fmt.Errorf("store: stats: %w", err)
	}
	for rows.Next() {
		var status string
		var n uint64
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return st, fmt.Errorf("store: stats scan: %w", err)
		}
		st.ByStatus[status] = n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}

	var mean *float64
	err = s.pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE finished_at > now() - interval '60 seconds'),
		        avg(extract(epoch FROM finished_at - started_at) * 1000)
		          FILTER (WHERE status = 'succeeded' AND finished_at > now() - interval '5 minutes')
		 FROM jobs WHERE finished_at > now() - interval '5 minutes'`).Scan(&st.FinishedLastMinute, &mean)
	if err != nil {
		return st, fmt.Errorf("store: throughput: %w", err)
	}
	if mean != nil {
		st.MeanRunMS = *mean
	}
	return st, nil
}

// DeleteFinishedBefore removes terminal jobs that finished before cutoff,
// with their timelines and dispatch commands, and reports how many jobs went.
func (s *Store) DeleteFinishedBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx,
		`WITH gone AS (
		   DELETE FROM jobs
		   WHERE status IN ('succeeded', 'failed', 'cancelled') AND finished_at < $1
		   RETURNING id
		 ), ev AS (
		   DELETE FROM job_events WHERE job_id IN (SELECT id FROM gone)
		 ), ob AS (
		   DELETE FROM outbox WHERE job_id IN (SELECT id FROM gone)
		 )
		 SELECT count(*) FROM gone`, cutoff).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("store: delete finished: %w", err)
	}
	return n, nil
}

// transition runs a guarded single-row UPDATE ... RETURNING and maps "no row
// changed" onto ErrNotFound or ErrConflict.
func (s *Store) transition(ctx context.Context, id, sql string, args ...any) error {
	var ignored int
	err := s.pool.QueryRow(ctx, sql, args...).Scan(&ignored)
	if errors.Is(err, pgx.ErrNoRows) {
		return s.missingOrConflict(ctx, id)
	}
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	return nil
}

func (s *Store) missingOrConflict(ctx context.Context, id string) error {
	var exists bool
	if err := s.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1::uuid)`, id).Scan(&exists); err != nil {
		return fmt.Errorf("store: %w", err)
	}
	if !exists {
		return ErrNotFound
	}
	return ErrConflict
}

// exec runs a statement that must touch at least one row.
func (s *Store) exec(ctx context.Context, sql string, args ...any) error {
	tag, err := s.pool.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("store: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}
