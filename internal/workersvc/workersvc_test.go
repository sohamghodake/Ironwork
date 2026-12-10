package workersvc_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/store"
	"github.com/sohamghodake/ironwork/internal/workersvc"
)

// fakeJob is one row of the fake jobs table.
type fakeJob struct {
	status   string
	worker   string
	attempts int
	progress []float32
	errMsg   string
	result   []byte
	backoff  time.Duration
}

// fakeStore models the job state machine, including attempt fencing, and
// signals whenever an attempt settles (terminal or retry).
type fakeStore struct {
	mu        sync.Mutex
	jobs      map[string]*fakeJob
	events    []store.Event
	scheduled []string
	running   []string
	notFound  bool
	settles   map[string]int // attempts settled per job
	waited    map[string]int // settles already consumed by waitSettled
}

func newFakeStore() *fakeStore {
	return &fakeStore{jobs: map[string]*fakeJob{}, settles: map[string]int{}, waited: map[string]int{}}
}

func (f *fakeStore) job(id string) *fakeJob {
	j, ok := f.jobs[id]
	if !ok {
		j = &fakeJob{status: store.StatusPending}
		f.jobs[id] = j
	}
	return j
}

func (f *fakeStore) MarkScheduled(_ context.Context, id, worker string) error {
	if f.notFound {
		return store.ErrNotFound
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	j := f.job(id)
	if j.status != store.StatusPending {
		return store.ErrConflict
	}
	j.status, j.worker = store.StatusScheduled, worker
	f.scheduled = append(f.scheduled, id)
	return nil
}

func (f *fakeStore) MarkRunning(_ context.Context, id, worker string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j := f.job(id)
	if j.status != store.StatusScheduled || j.worker != worker {
		return 0, store.ErrConflict
	}
	j.status = store.StatusRunning
	j.attempts++
	f.running = append(f.running, id)
	return j.attempts, nil
}

func (f *fakeStore) fence(id string, attempt int) (*fakeJob, error) {
	j := f.job(id)
	if j.status != store.StatusRunning || j.attempts != attempt {
		return nil, store.ErrConflict
	}
	return j, nil
}

func (f *fakeStore) ReportProgress(_ context.Context, id string, attempt int, p float32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, err := f.fence(id, attempt)
	if err != nil {
		return err
	}
	j.progress = append(j.progress, p)
	return nil
}

func (f *fakeStore) MarkFinished(_ context.Context, id string, attempt int, ok bool, errMsg string, result []byte) error {
	f.mu.Lock()
	j, err := f.fence(id, attempt)
	if err != nil {
		f.mu.Unlock()
		return err
	}
	j.status, j.errMsg, j.result = store.StatusSucceeded, "", result
	if !ok {
		j.status, j.errMsg = store.StatusFailed, errMsg
	}
	f.settles[id]++
	f.mu.Unlock()
	return nil
}

func (f *fakeStore) RetryJob(_ context.Context, id string, attempt int, errMsg string, backoff time.Duration) error {
	f.mu.Lock()
	j, err := f.fence(id, attempt)
	if err != nil {
		f.mu.Unlock()
		return err
	}
	j.status, j.worker, j.errMsg, j.backoff = store.StatusPending, "", errMsg, backoff
	f.settles[id]++
	f.mu.Unlock()
	return nil
}

func (f *fakeStore) AddEvents(_ context.Context, events []store.Event) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, events...)
	return nil
}

// supersede moves a job out from under its running attempt, as a cancel or
// a reclaim would.
func (f *fakeStore) supersede(id, to string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.job(id).status = to
}

// waitSettled blocks until the job's current attempt settles and returns a
// copy of the row.
func (f *fakeStore) waitSettled(t *testing.T, id string) fakeJob {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		if f.settles[id] > f.waited[id] {
			f.waited[id]++
			j := *f.jobs[id]
			f.mu.Unlock()
			return j
		}
		f.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("job %s never settled", id)
	return fakeJob{}
}

func (f *fakeStore) snapshot(id string) fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	return *f.job(id)
}

// eventKinds lists the job's timeline kinds in order.
func (f *fakeStore) eventKinds(id string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []string{}
	for _, e := range f.events {
		if e.JobID == id {
			out = append(out, e.Kind)
		}
	}
	return out
}

func (f *fakeStore) eventText(id string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var b strings.Builder
	for _, e := range f.events {
		if e.JobID == id {
			b.WriteString(e.Kind + ": " + e.Message + "\n")
		}
	}
	return b.String()
}

func newServer(fs *fakeStore, capacity int, rep workersvc.Reporter) *workersvc.Server {
	svc := workersvc.New("worker-1", fs, capacity, rep, zerolog.Nop())
	svc.SetTiming(20*time.Millisecond, func(int) time.Duration { return 1500 * time.Millisecond })
	return svc
}

func execute(t *testing.T, svc *workersvc.Server, id, payload string, maxAttempts uint32) {
	t.Helper()
	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{
		JobId: id, Name: id, Payload: []byte(payload), MaxAttempts: maxAttempts,
	})
	require.NoError(t, err)
}

func TestExecuteJobSucceeds(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	resp, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{
		JobId: "job-1", Name: "sleep", Payload: []byte(`{"duration_ms":10}`),
	})
	require.NoError(t, err)
	assert.Equal(t, "worker-1", resp.WorkerInstance)

	j := fs.waitSettled(t, "job-1")
	assert.Equal(t, store.StatusSucceeded, j.status)
	assert.Equal(t, 1, j.attempts)
	assert.JSONEq(t, `{"slept_ms":10}`, string(j.result))
	svc.Drain(time.Second)
	assert.Equal(t, []string{"started", "succeeded"}, fs.eventKinds("job-1"))
}

func TestExecuteJobPersistsHandlerResult(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	execute(t, svc, "pow", `{"type":"hash","data":"ironwork","difficulty":8}`, 0)
	j := fs.waitSettled(t, "pow")
	require.Equal(t, store.StatusSucceeded, j.status)

	var res map[string]any
	require.NoError(t, json.Unmarshal(j.result, &res))
	assert.Equal(t, float64(8), res["difficulty"])
	assert.Contains(t, res, "nonce")
	svc.Drain(time.Second)
	assert.Contains(t, fs.eventText("pow"), "log: found nonce", "handler log lines reach the timeline")
}

func TestProgressIsPersistedWhileRunning(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 1, nil)

	execute(t, svc, "slow", `{"duration_ms":300}`, 0)
	j := fs.waitSettled(t, "slow")
	require.Equal(t, store.StatusSucceeded, j.status)
	require.NotEmpty(t, j.progress)
	for i := 1; i < len(j.progress); i++ {
		assert.GreaterOrEqual(t, j.progress[i], j.progress[i-1], "progress only moves forward")
	}
	assert.Greater(t, j.progress[len(j.progress)-1], float32(0.3))
}

func TestPermanentFailureIsNotRetried(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	// The scheduler rejects unknown types at submit; the worker must still
	// fail them safely, and at once — retrying cannot help.
	execute(t, svc, "job-4", `{"type":"teleport"}`, 3)
	j := fs.waitSettled(t, "job-4")
	assert.Equal(t, store.StatusFailed, j.status)
	assert.Contains(t, j.errMsg, `unknown type "teleport"`)
	assert.Nil(t, j.result, "failed jobs carry no result")
	svc.Drain(time.Second)
	assert.Contains(t, fs.eventText("job-4"), "permanent error, not retried")
}

func TestRetryableFailureRetriesUntilBudgetExhausted(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	for attempt := 1; attempt <= 2; attempt++ {
		execute(t, svc, "job-2", `{"duration_ms":5,"fail":true}`, 3)
		j := fs.waitSettled(t, "job-2")
		require.Equal(t, store.StatusPending, j.status, "attempt %d is re-enqueued", attempt)
		assert.Equal(t, 1500*time.Millisecond, j.backoff)
		assert.Contains(t, j.errMsg, "requested failure")
	}
	execute(t, svc, "job-2", `{"duration_ms":5,"fail":true}`, 3)
	j := fs.waitSettled(t, "job-2")
	assert.Equal(t, store.StatusFailed, j.status)
	assert.Equal(t, 3, j.attempts)

	svc.Drain(time.Second)
	assert.Equal(t, []string{"started", "retry", "started", "retry", "started", "failed"}, fs.eventKinds("job-2"))
	assert.Contains(t, fs.eventText("job-2"), "no attempts left")
}

func TestFlakyJobSucceedsOnRetry(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	execute(t, svc, "flaky", `{"duration_ms":5,"fail_attempts":1}`, 3)
	require.Equal(t, store.StatusPending, fs.waitSettled(t, "flaky").status)
	execute(t, svc, "flaky", `{"duration_ms":5,"fail_attempts":1}`, 3)
	j := fs.waitSettled(t, "flaky")
	assert.Equal(t, store.StatusSucceeded, j.status)
	assert.Equal(t, 2, j.attempts)
	assert.Empty(t, j.errMsg, "success clears the previous attempt's error")
}

func TestSingleAttemptJobFailsImmediately(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	execute(t, svc, "once", `{"duration_ms":5,"fail":true}`, 1)
	j := fs.waitSettled(t, "once")
	assert.Equal(t, store.StatusFailed, j.status)
	assert.Contains(t, j.errMsg, "requested failure")
}

func TestTimeoutFailsTheAttempt(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{
		JobId: "slowpoke", Payload: []byte(`{"duration_ms":5000}`), MaxAttempts: 1, TimeoutMs: 50,
	})
	require.NoError(t, err)
	j := fs.waitSettled(t, "slowpoke")
	assert.Equal(t, store.StatusFailed, j.status)
	assert.Contains(t, j.errMsg, "timed out after")
}

func TestCancelExecutionInterruptsTheAttempt(t *testing.T) {
	fs := newFakeStore()
	svc := workersvc.New("worker-1", fs, 1, nil, zerolog.Nop())
	// No lease checks during the run, so only the RPC can stop the attempt
	// (with them on, whichever notices first wins — both are correct).
	svc.SetTiming(time.Hour, workersvc.Backoff)

	execute(t, svc, "long", `{"duration_ms":30000}`, 3)
	require.Eventually(t, func() bool { return fs.snapshot("long").status == store.StatusRunning },
		time.Second, 5*time.Millisecond)

	// The scheduler commits "cancelled" first, then tells the worker.
	fs.supersede("long", store.StatusCancelled)
	resp, err := svc.CancelExecution(context.Background(), &ironworkv1.CancelExecutionRequest{JobId: "long"})
	require.NoError(t, err)
	assert.True(t, resp.Interrupted)

	require.Eventually(t, func() bool { return svc.Inflight() == 0 }, time.Second, 5*time.Millisecond,
		"the slot frees as soon as the attempt is interrupted")
	svc.Drain(time.Second)
	assert.Equal(t, store.StatusCancelled, fs.snapshot("long").status, "the worker never overwrites a cancel")
	assert.Contains(t, fs.eventKinds("long"), "cancelled")

	resp, err = svc.CancelExecution(context.Background(), &ironworkv1.CancelExecutionRequest{JobId: "ghost"})
	require.NoError(t, err)
	assert.False(t, resp.Interrupted)
}

func TestLostLeaseStopsAZombieAttempt(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 1, nil)

	execute(t, svc, "zombie", `{"duration_ms":30000}`, 3)
	require.Eventually(t, func() bool { return fs.snapshot("zombie").status == store.StatusRunning },
		time.Second, 5*time.Millisecond)

	// A scheduler presumed this worker dead and reclaimed the job; no cancel
	// RPC arrives. The next fenced progress write must stop the attempt.
	fs.supersede("zombie", store.StatusPending)
	require.Eventually(t, func() bool { return svc.Inflight() == 0 }, 2*time.Second, 5*time.Millisecond)
	svc.Drain(time.Second)

	assert.Equal(t, store.StatusPending, fs.snapshot("zombie").status, "the zombie never overwrote the reclaim")
	assert.Contains(t, fs.eventText("zombie"), "lease was lost")
}

func TestStaleOutcomeIsFenced(t *testing.T) {
	fs := newFakeStore()
	svc := workersvc.New("worker-1", fs, 1, nil, zerolog.Nop())
	svc.SetTiming(time.Hour, workersvc.Backoff) // no lease checks during the run

	execute(t, svc, "late", `{"duration_ms":150}`, 3)
	require.Eventually(t, func() bool { return fs.snapshot("late").status == store.StatusRunning },
		time.Second, 5*time.Millisecond)
	fs.supersede("late", store.StatusPending) // reclaimed while it ran
	svc.Drain(2 * time.Second)

	assert.Equal(t, store.StatusPending, fs.snapshot("late").status)
	assert.Nil(t, fs.snapshot("late").result)
	assert.Contains(t, fs.eventText("late"), "fencing token 1 is stale")
}

func TestExecuteJobInvalidPayloadFailsJob(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 2, nil)

	execute(t, svc, "job-3", `not json`, 0)
	j := fs.waitSettled(t, "job-3")
	assert.Equal(t, store.StatusFailed, j.status)
	assert.Contains(t, j.errMsg, "invalid payload")
}

func TestExecuteJobUnknownJobIsNotFound(t *testing.T) {
	fs := newFakeStore()
	fs.notFound = true
	svc := newServer(fs, 2, nil)

	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{JobId: "ghost"})
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Zero(t, svc.Inflight(), "the reserved slot is returned")
}

func TestExecuteJobNoLongerPendingIsRefused(t *testing.T) {
	fs := newFakeStore()
	fs.supersede("gone", store.StatusCancelled)
	svc := newServer(fs, 2, nil)

	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{JobId: "gone"})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Zero(t, svc.Inflight())
}

func TestExecuteJobRequiresJobID(t *testing.T) {
	svc := newServer(newFakeStore(), 2, nil)

	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPartitionedWorkerRefusesWork(t *testing.T) {
	svc := newServer(newFakeStore(), 2, nil)
	assert.False(t, svc.Partitioned())

	svc.Partition(time.Minute)
	assert.True(t, svc.Partitioned())
	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{JobId: "x"})
	assert.Equal(t, codes.Unavailable, status.Code(err))

	svc.Partition(0)
	assert.False(t, svc.Partitioned())
}

type fakeReporter struct {
	mu      sync.Mutex
	reports []string
}

func (f *fakeReporter) ReportJobEvent(_ context.Context, jobID, worker string, succeeded bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	outcome := "succeeded"
	if !succeeded {
		outcome = "failed"
	}
	f.reports = append(f.reports, jobID+":"+outcome+"@"+worker)
}

func TestTerminalOutcomesAreReported(t *testing.T) {
	fs := newFakeStore()
	rep := &fakeReporter{}
	svc := newServer(fs, 3, rep)

	execute(t, svc, "ok-job", `{"duration_ms":10}`, 0)
	execute(t, svc, "bad-job", `{"duration_ms":10,"fail":true}`, 1)
	execute(t, svc, "retry-job", `{"duration_ms":10,"fail":true}`, 2)

	fs.waitSettled(t, "ok-job")
	fs.waitSettled(t, "bad-job")
	fs.waitSettled(t, "retry-job")
	svc.Drain(5 * time.Second)

	rep.mu.Lock()
	defer rep.mu.Unlock()
	assert.ElementsMatch(t, []string{"ok-job:succeeded@worker-1", "bad-job:failed@worker-1"}, rep.reports,
		"a retry is not a terminal outcome")
}

func TestCapacityRejectsWithResourceExhausted(t *testing.T) {
	fs := newFakeStore()
	svc := newServer(fs, 1, nil) // single slot

	execute(t, svc, "q-1", `{"duration_ms":200}`, 0)
	assert.Equal(t, 1, svc.Inflight())

	// Second job while the first still runs: backpressure kicks in.
	_, err := svc.ExecuteJob(context.Background(), &ironworkv1.ExecuteJobRequest{
		JobId: "q-2", Payload: []byte(`{"duration_ms":200}`),
	})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.Equal(t, []string{"q-1"}, fs.scheduled, "rejected jobs must not be marked scheduled")

	// The slot frees once the first job finishes.
	assert.Equal(t, store.StatusSucceeded, fs.waitSettled(t, "q-1").status)
	svc.Drain(5 * time.Second)
	assert.Zero(t, svc.Inflight())

	execute(t, svc, "q-3", `{"duration_ms":10}`, 0)
	assert.Equal(t, store.StatusSucceeded, fs.waitSettled(t, "q-3").status)
}

func TestBackoffGrowsAndCaps(t *testing.T) {
	for attempt, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 10: 30 * time.Second} {
		got := workersvc.Backoff(attempt)
		assert.GreaterOrEqual(t, got, want*8/10, "attempt %d", attempt)
		assert.LessOrEqual(t, got, want*12/10, "attempt %d", attempt)
	}
}
