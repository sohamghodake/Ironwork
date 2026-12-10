package schedulersvc_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/schedulersvc"
	"github.com/sohamghodake/ironwork/internal/store"
)

const testJobID = "3f6f2be8-7c1e-4b3a-9f10-6a4a1c2d3e4f"

type fakeStore struct {
	jobs      map[string]*store.Job
	createErr error
	stats     store.OutboxStats
	jobStats  store.JobStats
	created   []store.NewJob
	events    []store.Event
}

func newFakeStore() *fakeStore { return &fakeStore{jobs: map[string]*store.Job{}} }

func (f *fakeStore) CreateJobWithOutbox(_ context.Context, nj store.NewJob) (*store.Job, error) {
	if f.createErr != nil {
		return nil, f.createErr
	}
	f.created = append(f.created, nj)
	j := &store.Job{ID: testJobID, Name: nj.Name, Kind: nj.Kind, Payload: nj.Payload,
		Priority: nj.Priority, MaxAttempts: nj.MaxAttempts, TimeoutMS: nj.TimeoutMS,
		Status: store.StatusPending, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	f.jobs[j.ID] = j
	return j, nil
}

func (f *fakeStore) CancelJob(_ context.Context, id string) (*store.Job, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	switch j.Status {
	case store.StatusPending, store.StatusScheduled, store.StatusRunning:
	default:
		return nil, store.ErrConflict
	}
	before := *j
	j.Status = store.StatusCancelled
	return &before, nil
}

func (f *fakeStore) ListEvents(_ context.Context, jobID string) ([]store.Event, error) {
	out := []store.Event{}
	for _, e := range f.events {
		if e.JobID == jobID {
			out = append(out, e)
		}
	}
	return out, nil
}

func (f *fakeStore) AddEvent(_ context.Context, e store.Event) error {
	f.events = append(f.events, e)
	return nil
}

func (f *fakeStore) Stats(context.Context) (store.JobStats, error) { return f.jobStats, nil }

func (f *fakeStore) GetJob(_ context.Context, id string) (*store.Job, error) {
	j, ok := f.jobs[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	return j, nil
}

func (f *fakeStore) ListJobs(_ context.Context, filter string, _ int) ([]*store.Job, error) {
	out := []*store.Job{}
	for _, j := range f.jobs {
		if filter == "" || j.Status == filter {
			out = append(out, j)
		}
	}
	return out, nil
}

func (f *fakeStore) OutboxStats(context.Context) (store.OutboxStats, error) {
	return f.stats, nil
}

type fakeLeadership struct {
	leader bool
	id     string
}

func (f fakeLeadership) IsLeader() bool   { return f.leader }
func (f fakeLeadership) LeaderID() string { return f.id }

type fakeWaker struct{ wakes int }

func (f *fakeWaker) Wake() { f.wakes++ }

type fakeCanceller struct {
	calls []string
	err   error
}

func (f *fakeCanceller) CancelExecution(_ context.Context, worker, jobID string) (bool, error) {
	f.calls = append(f.calls, jobID+"@"+worker)
	return f.err == nil, f.err
}

func newLeaderSvc(st *fakeStore, waker *fakeWaker) *schedulersvc.Server {
	return schedulersvc.New(st, fakeLeadership{leader: true, id: "scheduler-1"}, waker, &fakeCanceller{}, "scheduler-1", zerolog.Nop())
}

func TestSubmitJobEnqueuesAndWakes(t *testing.T) {
	st := newFakeStore()
	waker := &fakeWaker{}
	svc := newLeaderSvc(st, waker)

	resp, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{
		Name: "sleep", Payload: []byte(`{"duration_ms":100}`),
	})
	require.NoError(t, err)

	// The job is committed as pending; the relay places it asynchronously.
	assert.Equal(t, testJobID, resp.Job.Id)
	assert.Equal(t, ironworkv1.JobStatus_JOB_STATUS_PENDING, resp.Job.Status)
	assert.Empty(t, resp.Job.AssignedWorkerId)
	assert.Equal(t, []byte(`{"duration_ms":100}`), resp.Job.Payload)
	assert.Equal(t, 1, waker.wakes, "submit should wake the relay")

	// Defaults for an unset policy; the kind resolved from the payload.
	require.Len(t, st.created, 1)
	nj := st.created[0]
	assert.Equal(t, "sleep", nj.Kind)
	assert.Equal(t, 5, nj.Priority)
	assert.Equal(t, 3, nj.MaxAttempts)
	assert.Equal(t, 120000, nj.TimeoutMS)
	assert.Equal(t, "scheduler-1", nj.Source)
}

func TestSubmitJobHonoursExecutionPolicy(t *testing.T) {
	st := newFakeStore()
	svc := newLeaderSvc(st, &fakeWaker{})
	zero := uint32(0)

	resp, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{
		Name: "pow", Payload: []byte(`{"type":"hash","difficulty":10}`),
		Priority: &zero, MaxAttempts: 7, TimeoutMs: 5000,
	})
	require.NoError(t, err)
	assert.Equal(t, "hash", resp.Job.Kind)
	assert.Equal(t, uint32(0), resp.Job.Priority, "an explicit 0 is the lowest priority, not the default")
	assert.Equal(t, uint32(7), resp.Job.MaxAttempts)
	assert.Equal(t, uint32(5000), resp.Job.TimeoutMs)
}

func TestSubmitJobRejectsOutOfRangePolicy(t *testing.T) {
	st := newFakeStore()
	svc := newLeaderSvc(st, &fakeWaker{})
	ten := uint32(10)

	for name, req := range map[string]*ironworkv1.SubmitJobRequest{
		"priority":     {Name: "x", Priority: &ten},
		"max_attempts": {Name: "x", MaxAttempts: 11},
		"timeout_ms":   {Name: "x", TimeoutMs: 50},
		"timeout_max":  {Name: "x", TimeoutMs: 300001},
	} {
		_, err := svc.SubmitJob(context.Background(), req)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), name)
		assert.Contains(t, status.Convert(err).Message(), name[:len("timeout")], name)
	}
	assert.Empty(t, st.jobs)
}

func TestCancelJobInterruptsTheWorker(t *testing.T) {
	st := newFakeStore()
	canc := &fakeCanceller{}
	svc := schedulersvc.New(st, fakeLeadership{leader: true, id: "scheduler-1"}, &fakeWaker{}, canc, "scheduler-1", zerolog.Nop())
	st.jobs[testJobID] = &store.Job{ID: testJobID, Status: store.StatusRunning, AssignedWorker: "worker-2", Attempts: 1}

	resp, err := svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID, RequestedBy: "alice"})
	require.NoError(t, err)
	assert.Equal(t, ironworkv1.JobStatus_JOB_STATUS_CANCELLED, resp.Job.Status)
	assert.Equal(t, []string{testJobID + "@worker-2"}, canc.calls)
	require.Len(t, st.events, 1)
	assert.Equal(t, "cancelled by alice while running on worker-2", st.events[0].Message)

	// Cancelling again: the job already finished.
	_, err = svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID})
	assert.Equal(t, codes.Aborted, status.Code(err))
}

func TestCancelPendingJobNeedsNoWorker(t *testing.T) {
	st := newFakeStore()
	canc := &fakeCanceller{}
	svc := schedulersvc.New(st, fakeLeadership{leader: true}, &fakeWaker{}, canc, "scheduler-1", zerolog.Nop())
	st.jobs[testJobID] = &store.Job{ID: testJobID, Status: store.StatusPending}

	_, err := svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID})
	require.NoError(t, err)
	assert.Empty(t, canc.calls)
}

func TestCancelSurvivesUnreachableWorker(t *testing.T) {
	st := newFakeStore()
	canc := &fakeCanceller{err: errors.New("connection refused")}
	svc := schedulersvc.New(st, fakeLeadership{leader: true}, &fakeWaker{}, canc, "scheduler-1", zerolog.Nop())
	st.jobs[testJobID] = &store.Job{ID: testJobID, Status: store.StatusRunning, AssignedWorker: "worker-1"}

	resp, err := svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID})
	require.NoError(t, err, "the committed cancel is what counts")
	assert.Equal(t, ironworkv1.JobStatus_JOB_STATUS_CANCELLED, resp.Job.Status)
	require.Len(t, st.events, 2)
	assert.Contains(t, st.events[1].Message, "fenced off")
}

func TestCancelJobValidation(t *testing.T) {
	st := newFakeStore()
	follower := schedulersvc.New(st, fakeLeadership{leader: false, id: "scheduler-2"}, &fakeWaker{}, nil, "scheduler-3", zerolog.Nop())
	_, err := follower.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "followers route the caller to the leader")

	svc := newLeaderSvc(st, &fakeWaker{})
	_, err = svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: "nope"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = svc.CancelJob(context.Background(), &ironworkv1.CancelJobRequest{Id: testJobID})
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestListJobEventsAndStats(t *testing.T) {
	st := newFakeStore()
	st.events = []store.Event{
		{ID: 1, JobID: testJobID, Kind: "submitted", Source: "scheduler-1", At: time.Now()},
		{ID: 2, JobID: "other", Kind: "submitted"},
		{ID: 3, JobID: testJobID, Kind: "dispatched", Attempt: 0, At: time.Now()},
	}
	st.jobStats = store.JobStats{ByStatus: map[string]uint64{"running": 2, "succeeded": 40}, FinishedLastMinute: 9, MeanRunMS: 812}
	svc := newLeaderSvc(st, &fakeWaker{})

	ev, err := svc.ListJobEvents(context.Background(), &ironworkv1.ListJobEventsRequest{JobId: testJobID})
	require.NoError(t, err)
	require.Len(t, ev.Events, 2)
	assert.Equal(t, "submitted", ev.Events[0].Kind)
	assert.Equal(t, "dispatched", ev.Events[1].Kind)

	_, err = svc.ListJobEvents(context.Background(), &ironworkv1.ListJobEventsRequest{JobId: "x"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	stats, err := svc.GetJobStats(context.Background(), &ironworkv1.GetJobStatsRequest{})
	require.NoError(t, err)
	assert.Equal(t, uint64(2), stats.Running)
	assert.Equal(t, uint64(40), stats.Succeeded)
	assert.Equal(t, uint64(9), stats.FinishedLastMinute)
	assert.InDelta(t, 812, stats.MeanRunMs, 0.1)
}

func TestSubmitJobCreateErrorIsInternal(t *testing.T) {
	st := newFakeStore()
	st.createErr = errors.New("db down")
	waker := &fakeWaker{}
	svc := newLeaderSvc(st, waker)

	_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{Name: "sleep"})
	assert.Equal(t, codes.Internal, status.Code(err))
	assert.Zero(t, waker.wakes, "a failed enqueue must not wake the relay")
}

func TestSubmitJobValidatesName(t *testing.T) {
	svc := newLeaderSvc(newFakeStore(), &fakeWaker{})

	_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestSubmitJobRejectsInvalidPayload(t *testing.T) {
	st := newFakeStore()
	waker := &fakeWaker{}
	svc := newLeaderSvc(st, waker)

	for _, payload := range []string{`{"type":"teleport"}`, `{"type":"hash","difficulty":99}`, `not json`} {
		_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{Name: "bad", Payload: []byte(payload)})
		assert.Equal(t, codes.InvalidArgument, status.Code(err), payload)
		assert.Contains(t, status.Convert(err).Message(), "invalid payload", payload)
	}
	assert.Empty(t, st.jobs, "invalid payloads must not be persisted")
	assert.Zero(t, waker.wakes)
}

func TestSubmitJobFollowerRejectsFast(t *testing.T) {
	st := newFakeStore()
	waker := &fakeWaker{}
	svc := schedulersvc.New(st, fakeLeadership{leader: false, id: "scheduler-2"}, waker, nil, "scheduler-3", zerolog.Nop())

	_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{Name: "sleep"})

	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Contains(t, status.Convert(err).Message(), "scheduler-2")
	assert.Empty(t, st.jobs, "followers must not persist jobs")
	assert.Zero(t, waker.wakes)
}

func TestGetJob(t *testing.T) {
	st := newFakeStore()
	svc := newLeaderSvc(st, &fakeWaker{})
	_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{Name: "sleep"})
	require.NoError(t, err)

	resp, err := svc.GetJob(context.Background(), &ironworkv1.GetJobRequest{Id: testJobID})
	require.NoError(t, err)
	assert.Equal(t, "sleep", resp.Job.Name)

	_, err = svc.GetJob(context.Background(), &ironworkv1.GetJobRequest{Id: "00000000-0000-0000-0000-000000000000"})
	assert.Equal(t, codes.NotFound, status.Code(err))

	_, err = svc.GetJob(context.Background(), &ironworkv1.GetJobRequest{Id: "not-a-uuid"})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestListJobsFilters(t *testing.T) {
	st := newFakeStore()
	svc := newLeaderSvc(st, &fakeWaker{})
	_, err := svc.SubmitJob(context.Background(), &ironworkv1.SubmitJobRequest{Name: "sleep"})
	require.NoError(t, err)

	resp, err := svc.ListJobs(context.Background(), &ironworkv1.ListJobsRequest{
		StatusFilter: ironworkv1.JobStatus_JOB_STATUS_PENDING,
	})
	require.NoError(t, err)
	require.Len(t, resp.Jobs, 1)

	resp, err = svc.ListJobs(context.Background(), &ironworkv1.ListJobsRequest{
		StatusFilter: ironworkv1.JobStatus_JOB_STATUS_RUNNING,
	})
	require.NoError(t, err)
	assert.Empty(t, resp.Jobs)
}

func TestGetOutboxStats(t *testing.T) {
	st := newFakeStore()
	st.stats = store.OutboxStats{Pending: 3, Dispatched: 10, Failed: 1, OldestPending: 2 * time.Second}
	svc := newLeaderSvc(st, &fakeWaker{})

	resp, err := svc.GetOutboxStats(context.Background(), &ironworkv1.GetOutboxStatsRequest{})
	require.NoError(t, err)
	assert.Equal(t, uint64(3), resp.Pending)
	assert.Equal(t, uint64(10), resp.Dispatched)
	assert.Equal(t, uint64(1), resp.Failed)
	assert.InDelta(t, 2.0, resp.OldestPendingSeconds, 0.01)
}
