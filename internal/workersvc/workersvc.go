// Package workersvc implements the worker's WorkerService: ExecuteJob accepts
// a dispatched job, records acceptance in Postgres, and executes it
// asynchronously under a fixed concurrency cap.
//
// One execution attempt runs like this:
//
//	scheduled ──MarkRunning──▶ running (attempt n — the fencing token)
//	    handler runs under the job's timeout; a flusher persists its progress
//	    and log lines every flushEvery, and each progress write is also a
//	    lease check: if the row is no longer running attempt n (cancelled, or
//	    reclaimed from this worker), the attempt is stopped
//	then exactly one of:
//	    success                        → succeeded + result
//	    retryable failure, n < max     → pending, re-enqueued after backoff
//	    permanent failure or n == max  → failed
//	    cancelled / superseded         → nothing: the job already moved on
//
// Every terminal write names attempt n, so a superseded attempt can never
// overwrite the job (store.ErrConflict) — it is recorded as "fenced" instead.
package workersvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/executor"
	"github.com/sohamghodake/ironwork/internal/metrics"
	"github.com/sohamghodake/ironwork/internal/store"
)

const (
	// dbTimeout bounds each status write. It is independent of the job's
	// own deadline so a timed-out job can still be recorded.
	dbTimeout = 10 * time.Second
	// defaultFlushEvery is how often a running attempt's progress and log
	// lines are persisted.
	defaultFlushEvery = 500 * time.Millisecond
	// leaseEvery is the longest a running attempt goes without a fenced
	// write, so a superseded attempt notices within this even if its
	// progress is not moving.
	leaseEvery = 2 * time.Second
	// maxLogLines caps the handler log lines one attempt may record.
	maxLogLines = 20
	// Retry backoff: base * 2^(attempt-1), capped, with ±20% jitter so a
	// burst of failures does not retry in lockstep.
	backoffBase = time.Second
	backoffCap  = 30 * time.Second
)

// Reasons an attempt's context is cancelled before its handler finishes.
var (
	errCancelled  = errors.New("job cancelled")
	errSuperseded = errors.New("attempt superseded")
)

// JobStore is the slice of store.Store the worker needs.
type JobStore interface {
	MarkScheduled(ctx context.Context, id, workerInstance string) error
	MarkRunning(ctx context.Context, id, workerInstance string) (int, error)
	ReportProgress(ctx context.Context, id string, attempt int, progress float32) error
	MarkFinished(ctx context.Context, id string, attempt int, succeeded bool, errMsg string, result []byte) error
	RetryJob(ctx context.Context, id string, attempt int, errMsg string, backoff time.Duration) error
	AddEvents(ctx context.Context, events []store.Event) error
}

// Reporter forwards terminal job outcomes to the statemanager's
// eventually-consistent statistics view. May be nil (reporting disabled).
type Reporter interface {
	ReportJobEvent(ctx context.Context, jobID, worker string, succeeded bool)
}

// Server implements WorkerService for a worker instance.
type Server struct {
	ironworkv1.UnimplementedWorkerServiceServer

	store     JobStore
	reporter  Reporter
	instance  string
	capacity  int32
	inflightN atomic.Int32
	inflight  sync.WaitGroup
	log       zerolog.Logger

	mu      sync.Mutex
	running map[string]context.CancelCauseFunc

	// partitionedUntil is a UnixNano deadline; while in the future the
	// worker simulates being cut off from the control plane.
	partitionedUntil atomic.Int64

	flushEvery time.Duration
	backoff    func(attempt int) time.Duration
}

// New builds a worker service executing at most capacity jobs concurrently.
// reporter may be nil.
func New(instance string, st JobStore, capacity int, reporter Reporter, log zerolog.Logger) *Server {
	if capacity < 1 {
		capacity = 1
	}
	return &Server{
		store:      st,
		reporter:   reporter,
		instance:   instance,
		capacity:   int32(capacity), //nolint:gosec // capacity is a small config value
		log:        log,
		running:    map[string]context.CancelCauseFunc{},
		flushEvery: defaultFlushEvery,
		backoff:    Backoff,
	}
}

// SetTiming overrides the flush cadence and retry backoff (tests).
func (s *Server) SetTiming(flushEvery time.Duration, backoff func(attempt int) time.Duration) {
	s.flushEvery = flushEvery
	s.backoff = backoff
}

// Backoff is the delay before retrying after failed attempt n (1-based):
// 1s, 2s, 4s, ... capped at 30s, each ±20%.
func Backoff(attempt int) time.Duration {
	d := float64(backoffBase) * math.Pow(2, float64(attempt-1))
	d = math.Min(d, float64(backoffCap))
	return time.Duration(d * (0.8 + 0.4*rand.Float64())) //nolint:gosec // jitter, not security
}

// Inflight reports jobs currently accepted and not yet finished; heartbeats
// carry it so schedulers can steer placement (backpressure).
func (s *Server) Inflight() int { return int(s.inflightN.Load()) }

// Capacity reports the concurrency cap.
func (s *Server) Capacity() int { return int(s.capacity) }

// Partition simulates a network partition from the control plane for d:
// heartbeats pause (see Partitioned) and new work is refused, while attempts
// already running carry on as zombies.
func (s *Server) Partition(d time.Duration) {
	s.partitionedUntil.Store(time.Now().Add(d).UnixNano())
	s.log.Warn().Dur("for", d).Msg("CHAOS: partitioned from the control plane")
}

// Partitioned reports whether a simulated partition is in effect.
func (s *Server) Partitioned() bool {
	return time.Now().UnixNano() < s.partitionedUntil.Load()
}

// ExecuteJob rejects at capacity (backpressure: the placer falls through to
// another worker), otherwise records acceptance synchronously (status ->
// scheduled), then executes in the background and acks.
func (s *Server) ExecuteJob(ctx context.Context, req *ironworkv1.ExecuteJobRequest) (*ironworkv1.ExecuteJobResponse, error) {
	if req.JobId == "" {
		return nil, status.Error(codes.InvalidArgument, "job_id is required")
	}
	if s.Partitioned() {
		return nil, status.Errorf(codes.Unavailable, "worker %s is partitioned", s.instance)
	}

	// Reserve a slot before touching the database; give it back on any
	// rejection path.
	for {
		cur := s.inflightN.Load()
		if cur >= s.capacity {
			return nil, status.Errorf(codes.ResourceExhausted, "worker %s at capacity (%d/%d)", s.instance, cur, s.capacity)
		}
		if s.inflightN.CompareAndSwap(cur, cur+1) {
			break
		}
	}

	if err := s.store.MarkScheduled(ctx, req.JobId, s.instance); err != nil {
		s.inflightN.Add(-1)
		switch {
		case errors.Is(err, store.ErrNotFound):
			return nil, status.Errorf(codes.NotFound, "job %s not found", req.JobId)
		case errors.Is(err, store.ErrConflict):
			return nil, status.Errorf(codes.FailedPrecondition, "job %s is no longer pending", req.JobId)
		default:
			return nil, status.Errorf(codes.Internal, "record acceptance: %v", err)
		}
	}

	// Register the attempt's cancel handle before it starts, so a cancel
	// request can never slip in between acceptance and execution.
	base, stop := context.WithCancelCause(context.Background())
	s.track(req.JobId, stop)

	s.inflight.Add(1)
	go s.run(base, stop, req)

	s.log.Info().Str("job_id", req.JobId).Str("name", req.Name).Msg("job accepted")
	return &ironworkv1.ExecuteJobResponse{WorkerInstance: s.instance}, nil
}

// CancelExecution interrupts the job's running attempt, if it is here.
func (s *Server) CancelExecution(_ context.Context, req *ironworkv1.CancelExecutionRequest) (*ironworkv1.CancelExecutionResponse, error) {
	s.mu.Lock()
	cancel, ok := s.running[req.JobId]
	s.mu.Unlock()
	if ok {
		cancel(errCancelled)
		s.log.Info().Str("job_id", req.JobId).Msg("attempt interrupted by cancel request")
	}
	return &ironworkv1.CancelExecutionResponse{Interrupted: ok}, nil
}

// run drives one execution attempt under base (detached from the RPC context
// because execution outlives the ExecuteJob call; stop cancels it).
func (s *Server) run(base context.Context, stop context.CancelCauseFunc, req *ironworkv1.ExecuteJobRequest) {
	defer s.inflight.Done()
	defer s.inflightN.Add(-1)
	jobID := req.JobId
	defer s.untrack(jobID)
	defer stop(nil)

	ctx, cancel := context.WithTimeout(context.Background(), dbTimeout)
	attempt, err := s.store.MarkRunning(ctx, jobID, s.instance)
	cancel()
	if err != nil {
		// ErrConflict: cancelled between acceptance and start.
		s.log.Warn().Err(err).Str("job_id", jobID).Msg("attempt not started")
		return
	}

	maxAttempts := int(req.MaxAttempts)
	if maxAttempts < 1 {
		maxAttempts = store.DefaultMaxAttempts
	}
	timeout := time.Duration(req.TimeoutMs) * time.Millisecond
	if timeout <= 0 {
		timeout = store.DefaultTimeout
	}

	rt := &attemptRuntime{jobID: jobID, source: s.instance, attempt: attempt}
	rt.event(store.EventStarted, "attempt %d/%d started on %s (timeout %s)", attempt, maxAttempts, s.instance, timeout)

	// The scheduler validated the payload at submission, so this only fails
	// for a job submitted by an older or foreign client — and re-running it
	// cannot help.
	task, parseErr := executor.Parse(req.Payload)
	kind := "invalid"
	if parseErr == nil {
		kind = task.Kind()
	} else {
		parseErr = executor.Permanent(parseErr)
	}

	// The attempt's context: cancelled by CancelExecution (errCancelled),
	// by a lost lease (errSuperseded), or by the job's own timeout.
	execCtx, stopTimeout := context.WithTimeout(base, timeout)
	defer stopTimeout()

	flushed := make(chan struct{})
	flushStop := make(chan struct{})
	go s.flush(rt, stop, flushStop, flushed)

	start := time.Now()
	var out any
	runErr := parseErr
	if parseErr == nil {
		out, runErr = task.Run(execCtx, rt)
	}
	elapsed := time.Since(start)
	cause := context.Cause(execCtx)

	close(flushStop)
	<-flushed

	var result []byte
	if runErr == nil {
		if result, err = json.Marshal(out); err != nil {
			runErr = executor.Permanent(fmt.Errorf("encode result: %w", err))
		}
	}

	outcome := s.settle(rt, attempt, maxAttempts, runErr, cause, result, elapsed)
	metrics.WorkerJobDuration.WithLabelValues(s.instance, kind, outcome).Observe(elapsed.Seconds())

	ctx, cancel = context.WithTimeout(context.Background(), dbTimeout)
	defer cancel()
	if err := s.store.AddEvents(ctx, rt.drain()); err != nil {
		s.log.Warn().Err(err).Str("job_id", jobID).Msg("record events")
	}
	if s.reporter != nil && (outcome == "succeeded" || outcome == "failed") {
		s.reporter.ReportJobEvent(ctx, jobID, s.instance, outcome == "succeeded")
	}

	evt := s.log.Info().Str("job_id", jobID).Str("type", kind).Int("attempt", attempt).
		Str("outcome", outcome).Dur("elapsed", elapsed)
	if runErr != nil {
		evt = evt.Str("error", runErr.Error())
	}
	evt.Msg("attempt finished")
}

// settle records the attempt's outcome and returns its metrics label:
// succeeded, failed, retried, cancelled, or fenced.
func (s *Server) settle(rt *attemptRuntime, attempt, maxAttempts int, runErr, cause error,
	result []byte, elapsed time.Duration) string {
	ctx, cancel := context.WithTimeout(context.Background(), dbTimeout)
	defer cancel()
	took := elapsed.Round(time.Millisecond)

	fenced := func(err error) string {
		if errors.Is(err, store.ErrConflict) {
			rt.event(store.EventFenced, "attempt %d's outcome discarded: the job moved on while it ran (fencing token %d is stale)", attempt, attempt)
			return "fenced"
		}
		s.log.Error().Err(err).Str("job_id", rt.jobID).Msg("record outcome")
		return "error"
	}

	switch {
	case runErr == nil:
		if err := s.store.MarkFinished(ctx, rt.jobID, attempt, true, "", result); err != nil {
			return fenced(err)
		}
		rt.event(store.EventSucceeded, "succeeded in %s on %s", took, s.instance)
		return "succeeded"

	case errors.Is(cause, errCancelled):
		rt.event(store.EventCancelled, "%s stopped attempt %d after %s", s.instance, attempt, took)
		return "cancelled"

	case errors.Is(cause, errSuperseded):
		rt.event(store.EventFenced, "attempt %d stopped after %s: its lease was lost (the job was reassigned or cancelled)", attempt, took)
		return "fenced"
	}

	msg := runErr.Error()
	if errors.Is(cause, context.DeadlineExceeded) {
		msg = fmt.Sprintf("timed out after %s", took)
	}
	if !executor.IsPermanent(runErr) && attempt < maxAttempts {
		backoff := s.backoff(attempt)
		if err := s.store.RetryJob(ctx, rt.jobID, attempt, msg, backoff); err != nil {
			return fenced(err)
		}
		rt.event(store.EventRetry, "attempt %d failed after %s: %s — retrying in %s (attempt %d/%d next)",
			attempt, took, msg, backoff.Round(100*time.Millisecond), attempt+1, maxAttempts)
		return "retried"
	}

	reason := "no attempts left"
	if executor.IsPermanent(runErr) {
		reason = "permanent error, not retried"
	}
	if err := s.store.MarkFinished(ctx, rt.jobID, attempt, false, msg, nil); err != nil {
		return fenced(err)
	}
	rt.event(store.EventFailed, "attempt %d/%d failed after %s: %s (%s)", attempt, maxAttempts, took, msg, reason)
	return "failed"
}

// flush persists the attempt's progress and log lines until stopCh closes,
// then writes whatever is left. A fenced progress write means the attempt
// was superseded: it cancels the attempt.
func (s *Server) flush(rt *attemptRuntime, cancel context.CancelCauseFunc, stopCh <-chan struct{}, done chan<- struct{}) {
	defer close(done)
	ticker := time.NewTicker(s.flushEvery)
	defer ticker.Stop()

	lastProgress := float32(-1)
	lastWrite := time.Now()
	write := func() {
		ctx, c := context.WithTimeout(context.Background(), dbTimeout)
		defer c()
		if err := s.store.AddEvents(ctx, rt.drain()); err != nil {
			s.log.Warn().Err(err).Str("job_id", rt.jobID).Msg("record events")
		}
		p := rt.progressValue()
		if p == lastProgress && time.Since(lastWrite) < leaseEvery {
			return
		}
		err := s.store.ReportProgress(ctx, rt.jobID, rt.attempt, p)
		switch {
		case err == nil:
			lastProgress, lastWrite = p, time.Now()
		case errors.Is(err, store.ErrConflict), errors.Is(err, store.ErrNotFound):
			cancel(errSuperseded)
		default:
			s.log.Warn().Err(err).Str("job_id", rt.jobID).Msg("report progress")
		}
	}

	for {
		select {
		case <-stopCh:
			ctx, c := context.WithTimeout(context.Background(), dbTimeout)
			if err := s.store.AddEvents(ctx, rt.drain()); err != nil {
				s.log.Warn().Err(err).Str("job_id", rt.jobID).Msg("record events")
			}
			c()
			return
		case <-ticker.C:
			write()
		}
	}
}

func (s *Server) track(jobID string, cancel context.CancelCauseFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.running[jobID] = cancel
}

func (s *Server) untrack(jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.running, jobID)
}

// Drain waits up to timeout for in-flight jobs to finish; call after the gRPC
// server has stopped accepting new work.
func (s *Server) Drain(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		s.inflight.Wait()
		close(done)
	}()
	select {
	case <-done:
		s.log.Info().Msg("all jobs drained")
	case <-time.After(timeout):
		s.log.Warn().Dur("timeout", timeout).Msg("drain timed out with jobs still running")
	}
}

// attemptRuntime is the executor.Runtime for one attempt: progress is a
// lock-free latest value; log lines queue as timeline events for the
// flusher.
type attemptRuntime struct {
	jobID   string
	source  string
	attempt int

	progress atomic.Uint32 // math.Float32bits

	mu      sync.Mutex
	pending []store.Event
	logged  int
}

func (r *attemptRuntime) Attempt() int { return r.attempt }

func (r *attemptRuntime) Progress(f float64) {
	f = math.Max(0, math.Min(1, f))
	r.progress.Store(math.Float32bits(float32(f)))
}

func (r *attemptRuntime) progressValue() float32 {
	return math.Float32frombits(r.progress.Load())
}

func (r *attemptRuntime) Logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logged++
	switch {
	case r.logged <= maxLogLines:
		r.appendLocked(store.EventLog, fmt.Sprintf(format, args...))
	case r.logged == maxLogLines+1:
		r.appendLocked(store.EventLog, fmt.Sprintf("(further log lines from attempt %d suppressed)", r.attempt))
	}
}

// event queues a lifecycle event (never subject to the log cap).
func (r *attemptRuntime) event(kind, format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.appendLocked(kind, fmt.Sprintf(format, args...))
}

func (r *attemptRuntime) appendLocked(kind, msg string) {
	r.pending = append(r.pending, store.Event{
		JobID: r.jobID, At: time.Now(), Attempt: r.attempt, Source: r.source, Kind: kind, Message: msg,
	})
}

func (r *attemptRuntime) drain() []store.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := r.pending
	r.pending = nil
	return out
}
