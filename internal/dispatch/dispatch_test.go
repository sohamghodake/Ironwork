package dispatch

import (
	"context"
	"errors"
	"testing"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/store"
)

type fakeClient struct {
	name      string
	err       error
	calls     int
	last      *ironworkv1.ExecuteJobRequest
	cancelled []string
}

func (f *fakeClient) CancelExecution(_ context.Context, in *ironworkv1.CancelExecutionRequest, _ ...grpc.CallOption) (*ironworkv1.CancelExecutionResponse, error) {
	f.cancelled = append(f.cancelled, in.JobId)
	return &ironworkv1.CancelExecutionResponse{Interrupted: true}, nil
}

func (f *fakeClient) ExecuteJob(_ context.Context, in *ironworkv1.ExecuteJobRequest, _ ...grpc.CallOption) (*ironworkv1.ExecuteJobResponse, error) {
	f.calls++
	f.last = in
	if f.err != nil {
		return nil, f.err
	}
	return &ironworkv1.ExecuteJobResponse{WorkerInstance: f.name}, nil
}

func testDispatcher(clients ...*fakeClient) *Dispatcher {
	d := &Dispatcher{log: zerolog.Nop(), byName: map[string]worker{}}
	for _, c := range clients {
		w := worker{name: c.name, client: c}
		d.workers = append(d.workers, w)
		d.byName[c.name] = w
	}
	return d
}

func TestDispatchRoundRobins(t *testing.T) {
	a := &fakeClient{name: "worker-1"}
	b := &fakeClient{name: "worker-2"}
	d := testDispatcher(a, b)
	job := &store.Job{ID: "j"}

	first, err := d.Dispatch(context.Background(), job)
	require.NoError(t, err)
	second, err := d.Dispatch(context.Background(), job)
	require.NoError(t, err)

	assert.NotEqual(t, first, second, "consecutive dispatches should hit different workers")
	assert.Equal(t, 1, a.calls)
	assert.Equal(t, 1, b.calls)
}

func TestDispatchFallsThroughOnError(t *testing.T) {
	bad := &fakeClient{name: "worker-1", err: errors.New("connection refused")}
	good := &fakeClient{name: "worker-2"}
	d := testDispatcher(bad, good)

	got, err := d.Dispatch(context.Background(), &store.Job{ID: "j"})
	require.NoError(t, err)
	assert.Equal(t, "worker-2", got)
}

func TestDispatchAllWorkersFailing(t *testing.T) {
	d := testDispatcher(
		&fakeClient{name: "worker-1", err: errors.New("refused")},
		&fakeClient{name: "worker-2", err: errors.New("refused")},
	)

	_, err := d.Dispatch(context.Background(), &store.Job{ID: "j"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no worker accepted")
	assert.NotErrorIs(t, err, ErrNoCapacity, "unreachable workers are a fault, not backpressure")
}

func TestDispatchAllWorkersFullIsNoCapacity(t *testing.T) {
	full := status.Error(codes.ResourceExhausted, "at capacity")
	d := testDispatcher(&fakeClient{name: "worker-1", err: full}, &fakeClient{name: "worker-2", err: full})

	_, err := d.Dispatch(context.Background(), &store.Job{ID: "j"})
	assert.ErrorIs(t, err, ErrNoCapacity)
}

func TestDispatchCarriesExecutionPolicy(t *testing.T) {
	c := &fakeClient{name: "worker-1"}
	d := testDispatcher(c)

	_, err := d.Dispatch(context.Background(), &store.Job{ID: "j", MaxAttempts: 4, TimeoutMS: 9000})
	require.NoError(t, err)
	assert.Equal(t, uint32(4), c.last.MaxAttempts)
	assert.Equal(t, uint32(9000), c.last.TimeoutMs)
}

func TestCancelExecutionTargetsTheNamedWorker(t *testing.T) {
	a := &fakeClient{name: "worker-1"}
	b := &fakeClient{name: "worker-2"}
	d := testDispatcher(a, b)

	ok, err := d.CancelExecution(context.Background(), "worker-2", "j-9")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, []string{"j-9"}, b.cancelled)
	assert.Empty(t, a.cancelled)

	_, err = d.CancelExecution(context.Background(), "worker-7", "j-9")
	assert.ErrorContains(t, err, "unknown worker")
}

func TestNewRequiresWorkers(t *testing.T) {
	_, err := New(nil, nil, nil, zerolog.Nop())
	assert.ErrorContains(t, err, "no workers configured")
}

func TestDispatchFollowsCandidateProvider(t *testing.T) {
	a := &fakeClient{name: "worker-1"}
	b := &fakeClient{name: "worker-2"}
	candidates := []string{"worker-2"} // registry says only worker-2 has headroom
	d := testDispatcher(a, b)
	d.candidates = func() []string { return candidates }

	got, err := d.Dispatch(context.Background(), &store.Job{ID: "j"})
	require.NoError(t, err)
	assert.Equal(t, "worker-2", got)
	assert.Zero(t, a.calls, "ineligible workers are never offered the job")

	// No candidates at all: backpressure surfaces as an immediate error.
	candidates = nil
	_, err = d.Dispatch(context.Background(), &store.Job{ID: "j2"})
	assert.ErrorContains(t, err, "no available workers")
	assert.ErrorIs(t, err, ErrNoCapacity)
}
