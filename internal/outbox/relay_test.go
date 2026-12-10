package outbox

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sohamghodake/ironwork/internal/dispatch"
	"github.com/sohamghodake/ironwork/internal/store"
)

type fakeStore struct {
	pending    []*store.OutboxEntry
	dispatched []string
	failures   map[string]string // outbox id -> last error
	abandoned  map[string]string // outbox id -> reason
	jobsFailed map[string]string // job id -> reason
	events     []store.Event
	// due/hasDue answer NextOutboxDue.
	due    time.Duration
	hasDue bool
}

func newFakeStore(entries ...*store.OutboxEntry) *fakeStore {
	return &fakeStore{
		pending:    entries,
		failures:   map[string]string{},
		abandoned:  map[string]string{},
		jobsFailed: map[string]string{},
	}
}

func (f *fakeStore) ClaimOutbox(context.Context, int) ([]*store.OutboxEntry, error) {
	return f.pending, nil
}
func (f *fakeStore) MarkOutboxDispatched(_ context.Context, id string) error {
	f.dispatched = append(f.dispatched, id)
	return nil
}
func (f *fakeStore) RecordOutboxFailure(_ context.Context, id, errMsg string) error {
	f.failures[id] = errMsg
	return nil
}
func (f *fakeStore) MarkOutboxFailed(_ context.Context, id, errMsg string) error {
	f.abandoned[id] = errMsg
	return nil
}
func (f *fakeStore) FailPending(_ context.Context, id, reason string) error {
	f.jobsFailed[id] = reason
	return nil
}
func (f *fakeStore) AddEvent(_ context.Context, e store.Event) error {
	f.events = append(f.events, e)
	return nil
}

func (f *fakeStore) NextOutboxDue(context.Context) (time.Duration, bool, error) {
	return f.due, f.hasDue, nil
}

func (f *fakeStore) kinds(jobID string) []string {
	out := []string{}
	for _, e := range f.events {
		if e.JobID == jobID {
			out = append(out, e.Kind)
		}
	}
	return out
}

type fakeDispatcher struct {
	worker string
	err    error
	placed []string
	calls  int
	// capacity, when > 0, accepts that many jobs then reports no capacity.
	capacity int
}

func (f *fakeDispatcher) Dispatch(_ context.Context, job *store.Job) (string, error) {
	f.calls++
	if f.err != nil {
		return "", f.err
	}
	if f.capacity > 0 && len(f.placed) >= f.capacity {
		return "", fmt.Errorf("every worker is full: %w", dispatch.ErrNoCapacity)
	}
	f.placed = append(f.placed, job.ID)
	return f.worker, nil
}

type fakeLog struct{ applied []string }

func (f *fakeLog) ApplyPlacement(jobID, worker string) error {
	f.applied = append(f.applied, jobID+"@"+worker)
	return nil
}

type leader bool

func (l leader) IsLeader() bool { return bool(l) }

func entry(id, jobID, status string, jobAttempts, dispatchAttempts int) *store.OutboxEntry {
	return &store.OutboxEntry{
		ID:       id,
		Attempts: dispatchAttempts,
		Job:      &store.Job{ID: jobID, Status: status, Attempts: jobAttempts, MaxAttempts: 3},
	}
}

func newRelay(st *fakeStore, disp *fakeDispatcher, plog *fakeLog) *Relay {
	return New(st, disp, leader(true), plog, "scheduler-1", zerolog.Nop())
}

func TestDrainReportsNoBacklogWhenCaughtUp(t *testing.T) {
	st := newFakeStore(entry("o-1", "j-1", store.StatusPending, 0, 0))
	r := newRelay(st, &fakeDispatcher{worker: "worker-1"}, &fakeLog{})
	assert.Zero(t, r.drain(context.Background()), "an emptied queue waits for the next wake or tick")

	// A retry serving its backoff: wake exactly when it comes due...
	st.due, st.hasDue = 300*time.Millisecond, true
	assert.Equal(t, 300*time.Millisecond, r.drain(context.Background()))
	// ...unless the regular tick gets there first.
	st.due = 5 * time.Second
	assert.Zero(t, r.drain(context.Background()))
}

func TestDispatchedEventNamesTheAttemptBeingPlaced(t *testing.T) {
	st := newFakeStore(entry("o-1", "j-1", store.StatusPending, 2, 0)) // two attempts already ran
	r := newRelay(st, &fakeDispatcher{worker: "worker-1"}, &fakeLog{})
	before := time.Now()
	r.drain(context.Background())
	require.Len(t, st.events, 1)
	assert.Equal(t, store.EventDispatched, st.events[0].Kind)
	assert.Equal(t, 3, st.events[0].Attempt)
	assert.False(t, st.events[0].At.Before(before), "stamped at the placement decision")
}

func TestDrainDispatchesPendingCommands(t *testing.T) {
	st := newFakeStore(
		entry("o-1", "j-1", store.StatusPending, 0, 0),
		entry("o-2", "j-2", store.StatusPending, 0, 0),
	)
	disp := &fakeDispatcher{worker: "worker-1"}
	plog := &fakeLog{}
	r := newRelay(st, disp, plog)

	r.drain(context.Background())

	assert.Equal(t, []string{"j-1", "j-2"}, disp.placed)
	assert.Equal(t, []string{"o-1", "o-2"}, st.dispatched)
	assert.Equal(t, []string{"j-1@worker-1", "j-2@worker-1"}, plog.applied)
	assert.Equal(t, []string{"dispatched"}, st.kinds("j-1"), "placement lands on the job's timeline")
}

func TestDrainDefersOnDispatchFailure(t *testing.T) {
	st := newFakeStore(entry("o-1", "j-1", store.StatusPending, 0, 0))
	disp := &fakeDispatcher{err: errors.New("all workers full")}
	r := newRelay(st, disp, &fakeLog{})

	r.drain(context.Background())

	assert.Empty(t, st.dispatched, "a deferred command stays pending")
	assert.Contains(t, st.failures["o-1"], "all workers full")
	assert.Empty(t, st.jobsFailed, "deferral is not failure")
}

func TestDrainReconcilesAlreadyDispatched(t *testing.T) {
	// The job already moved past pending — a worker accepted it — so the
	// command is closed out without a second dispatch.
	st := newFakeStore(entry("o-1", "j-1", store.StatusRunning, 1, 0))
	disp := &fakeDispatcher{worker: "worker-1"}
	r := newRelay(st, disp, &fakeLog{})

	r.drain(context.Background())

	assert.Empty(t, disp.placed, "a running job must not be re-dispatched")
	assert.Equal(t, []string{"o-1"}, st.dispatched)
}

func TestDrainAbandonsAfterExecutionBudget(t *testing.T) {
	st := newFakeStore(entry("o-1", "j-1", store.StatusPending, 3, 0))
	disp := &fakeDispatcher{worker: "worker-1"}
	r := newRelay(st, disp, &fakeLog{})

	r.drain(context.Background())

	assert.Empty(t, disp.placed)
	assert.Contains(t, st.abandoned["o-1"], "execution attempts")
	assert.Contains(t, st.jobsFailed["j-1"], "execution attempts")
	assert.Equal(t, []string{"failed"}, st.kinds("j-1"))
}

func TestExecutionBudgetIsPerJob(t *testing.T) {
	e := entry("o-1", "j-1", store.StatusPending, 3, 0)
	e.Job.MaxAttempts = 5 // this job allows more attempts than the default
	st := newFakeStore(e)
	disp := &fakeDispatcher{worker: "worker-1"}
	r := newRelay(st, disp, &fakeLog{})

	r.drain(context.Background())

	assert.Equal(t, []string{"j-1"}, disp.placed)
	assert.Empty(t, st.abandoned)
}

func TestNoCapacityStopsTheSweepWithoutSpendingBudget(t *testing.T) {
	st := newFakeStore(
		entry("o-1", "j-hi", store.StatusPending, 0, 0),
		entry("o-2", "j-mid", store.StatusPending, 0, 0),
		entry("o-3", "j-lo", store.StatusPending, 0, 0),
	)
	disp := &fakeDispatcher{worker: "worker-1", capacity: 1}
	r := newRelay(st, disp, &fakeLog{})

	assert.Equal(t, backlogRetry, r.drain(context.Background()), "a capacity stall asks for a quick re-drain")

	assert.Equal(t, []string{"j-hi"}, disp.placed, "the head of the queue gets the free slot")
	assert.Equal(t, 2, disp.calls, "the sweep stops at the first refusal for capacity")
	assert.Empty(t, st.failures, "backpressure does not count against the dispatch budget")
	assert.Equal(t, []string{"queued"}, st.kinds("j-mid"))
	assert.Equal(t, []string{"queued"}, st.kinds("j-lo"))

	// The next sweep does not repeat the "queued" line.
	st.pending = st.pending[1:]
	r.drain(context.Background())
	assert.Equal(t, []string{"queued"}, st.kinds("j-mid"))
}

func TestDrainAbandonsAfterDispatchBudget(t *testing.T) {
	st := newFakeStore(entry("o-1", "j-1", store.StatusPending, 0, maxDispatchAttempts))
	disp := &fakeDispatcher{worker: "worker-1"}
	r := newRelay(st, disp, &fakeLog{})

	r.drain(context.Background())

	assert.Empty(t, disp.placed)
	assert.Contains(t, st.abandoned["o-1"], "undispatchable")
	assert.Contains(t, st.jobsFailed["j-1"], "undispatchable")
}

func TestWakeIsNonBlocking(t *testing.T) {
	r := newRelay(newFakeStore(), &fakeDispatcher{}, &fakeLog{})
	// More wakes than the buffer must not block.
	for i := 0; i < 5; i++ {
		r.Wake()
	}
	require.Len(t, r.wake, 1, "coalesced to a single pending wake")
}
