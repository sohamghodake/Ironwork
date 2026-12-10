package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sohamghodake/ironwork/internal/store"
)

func TestCreateJobWithOutbox(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("outboxed", `{"duration_ms":10}`))
	assert.Equal(t, store.StatusPending, job.Status)

	// The dispatch command lands atomically with the job.
	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, job.ID, entries[0].Job.ID)
	assert.Equal(t, "outboxed", entries[0].Job.Name)
	assert.Equal(t, store.StatusPending, entries[0].Job.Status)
	assert.Zero(t, entries[0].Attempts)

	stats, err := s.OutboxStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), stats.Pending)
	assert.Positive(t, stats.OldestPending)
}

func TestOutboxDispatchLifecycle(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("j", ""))
	id := mustClaimID(t, s, job.ID)

	require.NoError(t, s.MarkOutboxDispatched(ctx, id))

	// A dispatched command is no longer claimable.
	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, entries)

	stats, err := s.OutboxStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), stats.Pending)
	assert.Equal(t, uint64(1), stats.Dispatched)
	assert.Zero(t, stats.OldestPending)
}

func TestOutboxFailureThenAbandon(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("j", ""))
	id := mustClaimID(t, s, job.ID)

	require.NoError(t, s.RecordOutboxFailure(ctx, id, "no worker accepted"))
	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	require.Len(t, entries, 1, "a failed-but-not-abandoned command stays claimable")
	assert.Equal(t, 1, entries[0].Attempts)

	require.NoError(t, s.MarkOutboxFailed(ctx, id, "gave up"))
	entries, err = s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, entries)

	stats, err := s.OutboxStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), stats.Failed)
}

func TestReclaimJobsReEnqueuesOutbox(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	// A running job whose initial dispatch command was already consumed.
	job := create(t, s, spec("running", ""))
	require.NoError(t, s.MarkOutboxDispatched(ctx, mustClaimID(t, s, job.ID)))
	start(t, s, job.ID, "worker-1")

	reclaimed, err := s.ReclaimJobs(ctx, "worker-1", "worker-1", "worker restarted")
	require.NoError(t, err)
	require.Len(t, reclaimed, 1)

	// Reclaim re-enqueues a fresh dispatch command for the pending job.
	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, job.ID, entries[0].Job.ID)
	assert.Equal(t, store.StatusPending, entries[0].Job.Status)
}

func TestClaimOutboxDrainsHighestPriorityFirst(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	for _, p := range []struct {
		name     string
		priority int
	}{{"low", 1}, {"high", 9}, {"mid-1", 5}, {"mid-2", 5}} {
		nj := spec(p.name, "")
		nj.Priority = p.priority
		create(t, s, nj)
	}

	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	names := []string{}
	for _, e := range entries {
		names = append(names, e.Job.Name)
		assert.Equal(t, 3, e.Job.MaxAttempts, "policy travels with the claimed job")
		assert.False(t, e.AvailableAt.IsZero())
	}
	assert.Equal(t, []string{"high", "mid-1", "mid-2", "low"}, names, "priority, then FIFO")
}

// mustClaimID returns the pending outbox row id for jobID.
func mustClaimID(t *testing.T, s *store.Store, jobID string) string {
	t.Helper()
	entries, err := s.ClaimOutbox(context.Background(), 50)
	require.NoError(t, err)
	for _, e := range entries {
		if e.Job.ID == jobID {
			return e.ID
		}
	}
	t.Fatalf("no pending outbox row for job %s", jobID)
	return ""
}
