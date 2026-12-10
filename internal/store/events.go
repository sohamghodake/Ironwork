package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// Event kinds on a job's timeline.
const (
	EventSubmitted  = "submitted"
	EventQueued     = "queued"
	EventDispatched = "dispatched"
	EventStarted    = "started"
	EventLog        = "log"
	EventRetry      = "retry"
	EventSucceeded  = "succeeded"
	EventFailed     = "failed"
	EventCancelled  = "cancelled"
	EventReclaimed  = "reclaimed"
	EventFenced     = "fenced"
)

// maxEventMessage bounds one timeline entry; handler logs are free text.
const maxEventMessage = 500

// maxEventsListed bounds one timeline read.
const maxEventsListed = 500

// Event is one entry on a job's timeline.
type Event struct {
	ID      int64
	JobID   string
	At      time.Time
	Attempt int
	Source  string
	Kind    string
	Message string
}

// execer is satisfied by both the pool and a transaction.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// AddEvent appends one entry to a job's timeline.
func (s *Store) AddEvent(ctx context.Context, e Event) error {
	return addEvent(ctx, s.pool, e)
}

// AddEvents appends several entries in one round trip, in order. An event's
// At is kept when set (workers batch their writes, so the time the event
// happened is not the time it is inserted) and defaults to now.
func (s *Store) AddEvents(ctx context.Context, events []Event) error {
	if len(events) == 0 {
		return nil
	}
	batch := make([][]any, 0, len(events))
	for _, e := range events {
		at := ""
		if !e.At.IsZero() {
			at = e.At.UTC().Format(time.RFC3339Nano)
		}
		batch = append(batch, []any{e.JobID, e.Attempt, e.Source, e.Kind, truncate(e.Message), at})
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO job_events (job_id, attempt, source, kind, message, at)
		 SELECT (r->>0)::uuid, (r->>1)::int, r->>2, r->>3, r->>4,
		        COALESCE(NULLIF(r->>5, '')::timestamptz, now())
		 FROM jsonb_array_elements($1::jsonb) WITH ORDINALITY AS t(r, ordinality) ORDER BY ordinality`, batch)
	if err != nil {
		return fmt.Errorf("store: add events: %w", err)
	}
	return nil
}

// ListEvents returns a job's timeline, oldest first.
func (s *Store) ListEvents(ctx context.Context, jobID string) ([]Event, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, job_id, at, attempt, source, kind, message FROM job_events
		 WHERE job_id = $1::uuid ORDER BY at, id LIMIT $2`, jobID, maxEventsListed)
	if err != nil {
		return nil, fmt.Errorf("store: list events: %w", err)
	}
	defer rows.Close()
	out := []Event{}
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.JobID, &e.At, &e.Attempt, &e.Source, &e.Kind, &e.Message); err != nil {
			return nil, fmt.Errorf("store: scan event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func addEvent(ctx context.Context, ex execer, e Event) error {
	var at *time.Time
	if !e.At.IsZero() {
		at = &e.At
	}
	_, err := ex.Exec(ctx,
		`INSERT INTO job_events (job_id, attempt, source, kind, message, at)
		 VALUES ($1::uuid, $2, $3, $4, $5, COALESCE($6, now()))`,
		e.JobID, e.Attempt, e.Source, e.Kind, truncate(e.Message), at)
	if err != nil {
		return fmt.Errorf("store: add event: %w", err)
	}
	return nil
}

func truncate(msg string) string {
	if len(msg) <= maxEventMessage {
		return msg
	}
	// Cut on a rune boundary.
	cut := maxEventMessage
	for cut > 0 && (msg[cut]&0xC0) == 0x80 {
		cut--
	}
	return msg[:cut] + "…"
}
