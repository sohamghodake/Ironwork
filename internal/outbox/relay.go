// Package outbox runs the leader-side dispatch relay: the sole consumer of
// the transactional outbox. It reads committed dispatch commands and hands
// the jobs to workers, giving at-least-once delivery that survives scheduler
// crashes and leader failover. SubmitJob, the crash reaper, worker retries
// and worker boot-time reclaim are the producers; nothing dispatches except
// through here.
//
// The outbox is also the job queue: commands drain highest priority first,
// oldest first within a priority, and a retry's command stays invisible until
// its backoff has elapsed. When every worker is full the relay stops the
// sweep — the rest of the queue would be refused the same way — and the jobs
// simply wait; backpressure never counts against a job's budget.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/rs/zerolog"

	"github.com/sohamghodake/ironwork/internal/dispatch"
	"github.com/sohamghodake/ironwork/internal/store"
)

const (
	// pollInterval is the fallback drain cadence; producers also wake the
	// relay directly so latency is normally sub-tick.
	pollInterval = 1 * time.Second
	// backlogRetry is the faster cadence while a backlog is waiting on
	// capacity: workers do not tell the leader when a slot frees, so the
	// relay re-offers sooner than a full tick to keep them busy.
	backlogRetry = 200 * time.Millisecond
	// minWake floors the wait for a delayed command coming due.
	minWake    = 10 * time.Millisecond
	drainBatch = 50
	// maxDispatchAttempts bounds how many times the relay re-offers a command
	// that workers keep refusing with an error (unreachable, internal) before
	// abandoning it. Backpressure (every worker full) is not counted.
	maxDispatchAttempts = 30
)

// Store is the slice of store.Store the relay needs.
type Store interface {
	ClaimOutbox(ctx context.Context, limit int) ([]*store.OutboxEntry, error)
	MarkOutboxDispatched(ctx context.Context, id string) error
	RecordOutboxFailure(ctx context.Context, id, errMsg string) error
	MarkOutboxFailed(ctx context.Context, id, errMsg string) error
	FailPending(ctx context.Context, id, reason string) error
	AddEvent(ctx context.Context, e store.Event) error
	NextOutboxDue(ctx context.Context) (time.Duration, bool, error)
}

// Dispatcher places a job on a worker.
type Dispatcher interface {
	Dispatch(ctx context.Context, job *store.Job) (string, error)
}

// Leadership gates the relay to the Raft leader.
type Leadership interface {
	IsLeader() bool
}

// PlacementLog replicates placement decisions to the consensus group.
type PlacementLog interface {
	ApplyPlacement(jobID, worker string) error
}

// Relay drains the outbox on the leader.
type Relay struct {
	store    Store
	disp     Dispatcher
	lead     Leadership
	plog     PlacementLog
	instance string
	wake     chan struct{}
	log      zerolog.Logger

	// queued remembers jobs already told "waiting for capacity", so the
	// timeline gets that line once per wait, not once per sweep. Touched
	// only by the Run goroutine.
	queued map[string]bool
}

// New builds a relay; instance names this scheduler on job timelines.
func New(st Store, disp Dispatcher, lead Leadership, plog PlacementLog, instance string, log zerolog.Logger) *Relay {
	return &Relay{
		store:    st,
		disp:     disp,
		lead:     lead,
		plog:     plog,
		instance: instance,
		wake:     make(chan struct{}, 1),
		log:      log,
		queued:   map[string]bool{},
	}
}

// Wake nudges the relay to drain now instead of waiting for the next tick.
// Non-blocking: a pending wake already covers this caller.
func (r *Relay) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Run drains the outbox on every tick or wake while this scheduler leads,
// until ctx is done.
func (r *Relay) Run(ctx context.Context) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	var retry <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-r.wake:
		case <-retry:
		}
		retry = nil
		if r.lead.IsLeader() {
			if wait := r.drain(ctx); wait > 0 {
				retry = time.After(wait)
			}
		} else if len(r.queued) > 0 {
			r.queued = map[string]bool{}
		}
	}
}

// drain processes one batch of eligible commands, stopping early once the
// cluster is out of capacity. It returns how soon to drain again: shortly
// after a capacity stall or a full batch; exactly when the next retry's
// backoff expires, if that is before the next tick; otherwise 0 (wait for
// the tick or a wake).
func (r *Relay) drain(ctx context.Context) time.Duration {
	entries, err := r.store.ClaimOutbox(ctx, drainBatch)
	if err != nil {
		r.log.Error().Err(err).Msg("claim outbox failed")
		return 0
	}
	for i, e := range entries {
		if r.handle(ctx, e) == errFull {
			r.markQueued(ctx, entries[i:])
			return backlogRetry
		}
	}
	if len(entries) == drainBatch {
		return backlogRetry
	}
	due, ok, err := r.store.NextOutboxDue(ctx)
	if err != nil {
		r.log.Warn().Err(err).Msg("next outbox due")
		return 0
	}
	if !ok || due >= pollInterval {
		return 0
	}
	return max(due, minWake)
}

// errFull reports that every worker is busy.
var errFull = errors.New("cluster full")

// handle dispatches, reconciles, or abandons one command. It returns errFull
// when the job could not be placed for lack of capacity.
func (r *Relay) handle(ctx context.Context, e *store.OutboxEntry) error {
	// Reconcile: the job already moved past pending (a worker accepted it, it
	// finished, or it was cancelled), so the command has nothing left to do.
	if e.Job.Status != store.StatusPending {
		if err := r.store.MarkOutboxDispatched(ctx, e.ID); err != nil {
			r.log.Error().Err(err).Str("outbox_id", e.ID).Msg("reconcile mark dispatched")
		}
		delete(r.queued, e.Job.ID)
		return nil
	}

	// Execution budget: a job whose attempts all ended in worker crashes is
	// failed rather than re-placed. (Handler failures never reach here with
	// the budget spent: the worker fails the job itself.)
	if e.Job.MaxAttempts > 0 && e.Job.Attempts >= e.Job.MaxAttempts {
		r.abandon(ctx, e, fmt.Sprintf("gave up after %d execution attempts", e.Job.Attempts))
		return nil
	}
	// Dispatch budget: a job workers keep refusing is eventually abandoned.
	if e.Attempts >= maxDispatchAttempts {
		r.abandon(ctx, e, fmt.Sprintf("undispatchable after %d attempts", e.Attempts))
		return nil
	}

	// Stamp the placement decision before the RPC: the worker may record
	// "started" before Dispatch returns, and the timeline should read in
	// causal order.
	decided := time.Now()
	worker, err := r.disp.Dispatch(ctx, e.Job)
	if errors.Is(err, dispatch.ErrNoCapacity) {
		return errFull
	}
	if err != nil {
		// Unreachable or refusing workers: leave the command pending and
		// record the attempt; the next sweep retries.
		if rerr := r.store.RecordOutboxFailure(ctx, e.ID, err.Error()); rerr != nil {
			r.log.Error().Err(rerr).Str("outbox_id", e.ID).Msg("record outbox failure")
		}
		r.log.Debug().Err(err).Str("job_id", e.Job.ID).Msg("dispatch deferred")
		return nil
	}

	if err := r.store.MarkOutboxDispatched(ctx, e.ID); err != nil {
		r.log.Error().Err(err).Str("outbox_id", e.ID).Msg("mark dispatched")
	}
	delete(r.queued, e.Job.ID)
	r.eventAt(ctx, e, e.Job.Attempts+1, decided, store.EventDispatched, fmt.Sprintf("placed on %s by leader %s after %s in queue (priority %d)",
		worker, r.instance, decided.Sub(e.AvailableAt).Round(10*time.Millisecond), e.Job.Priority))
	r.log.Info().Str("job_id", e.Job.ID).Str("worker", worker).Msg("job dispatched from outbox")
	if err := r.plog.ApplyPlacement(e.Job.ID, worker); err != nil {
		r.log.Warn().Err(err).Str("job_id", e.Job.ID).Msg("placement log apply failed")
	}
	return nil
}

// markQueued notes "waiting for capacity" on the timelines of pending jobs
// that have not been told yet.
func (r *Relay) markQueued(ctx context.Context, entries []*store.OutboxEntry) {
	for _, e := range entries {
		if e.Job.Status != store.StatusPending || r.queued[e.Job.ID] {
			continue
		}
		r.queued[e.Job.ID] = true
		r.eventAt(ctx, e, e.Job.Attempts+1, time.Time{}, store.EventQueued, "queued: every worker slot is busy (backpressure); waiting for capacity")
	}
}

// abandon fails both the command and its job.
func (r *Relay) abandon(ctx context.Context, e *store.OutboxEntry, reason string) {
	r.log.Warn().Str("job_id", e.Job.ID).Str("reason", reason).Msg("abandoning dispatch")
	delete(r.queued, e.Job.ID)
	if err := r.store.MarkOutboxFailed(ctx, e.ID, reason); err != nil {
		r.log.Error().Err(err).Str("outbox_id", e.ID).Msg("mark outbox failed")
	}
	if err := r.store.FailPending(ctx, e.Job.ID, reason); err != nil {
		r.log.Error().Err(err).Str("job_id", e.Job.ID).Msg("mark job failed")
		return
	}
	r.event(ctx, e, store.EventFailed, "abandoned by "+r.instance+": "+reason)
}

// event appends to the job's timeline under its latest attempt; best effort.
func (r *Relay) event(ctx context.Context, e *store.OutboxEntry, kind, msg string) {
	r.eventAt(ctx, e, e.Job.Attempts, time.Time{}, kind, msg)
}

// eventAt appends an event for a given attempt, stamped at (zero: now).
func (r *Relay) eventAt(ctx context.Context, e *store.OutboxEntry, attempt int, at time.Time, kind, msg string) {
	if err := r.store.AddEvent(ctx, store.Event{
		JobID: e.Job.ID, Attempt: attempt, At: at, Source: r.instance, Kind: kind, Message: msg,
	}); err != nil {
		r.log.Warn().Err(err).Str("job_id", e.Job.ID).Msg("record event")
	}
}
