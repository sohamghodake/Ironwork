package store_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/sohamghodake/ironwork/internal/store"
	"github.com/sohamghodake/ironwork/migrations"
)

// newTestStore boots a migrated Postgres and returns a Store over it.
func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	if testing.Short() {
		t.Skip("requires docker")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	pgc, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("ironwork"),
		tcpostgres.WithUsername("ironwork"),
		tcpostgres.WithPassword("ironwork"),
		tcpostgres.BasicWaitStrategies(),
	)
	testcontainers.CleanupContainer(t, pgc)
	require.NoError(t, err)

	dsn, err := pgc.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	db, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	goose.SetBaseFS(migrations.FS)
	require.NoError(t, goose.SetDialect("postgres"))
	require.NoError(t, goose.Up(db, "."))
	require.NoError(t, db.Close())

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return store.New(pool)
}

// spec is a submission with the default execution policy.
func spec(name, payload string) store.NewJob {
	var p []byte
	if payload != "" {
		p = []byte(payload)
	}
	return store.NewJob{
		Name: name, Kind: "sleep", Payload: p, Source: "scheduler-1",
		Priority: store.DefaultPriority, MaxAttempts: store.DefaultMaxAttempts,
		TimeoutMS: int(store.DefaultTimeout.Milliseconds()),
	}
}

func create(t *testing.T, s *store.Store, nj store.NewJob) *store.Job {
	t.Helper()
	job, err := s.CreateJobWithOutbox(context.Background(), nj)
	require.NoError(t, err)
	return job
}

// start takes a fresh job through acceptance and returns its attempt.
func start(t *testing.T, s *store.Store, id, worker string) int {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, s.MarkScheduled(ctx, id, worker))
	attempt, err := s.MarkRunning(ctx, id, worker)
	require.NoError(t, err)
	return attempt
}

func TestJobLifecycle(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("sleepy", `{"duration_ms":100}`))
	assert.NotEmpty(t, job.ID)
	assert.Equal(t, store.StatusPending, job.Status)
	assert.Equal(t, "sleep", job.Kind)
	assert.Equal(t, 5, job.Priority)
	assert.Equal(t, 3, job.MaxAttempts)
	assert.Equal(t, 120000, job.TimeoutMS)
	assert.Zero(t, job.Attempts)
	assert.Nil(t, job.StartedAt)

	attempt := start(t, s, job.ID, "worker-1")
	assert.Equal(t, 1, attempt)
	require.NoError(t, s.ReportProgress(ctx, job.ID, attempt, 0.5))
	got, err := s.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.InDelta(t, 0.5, got.Progress, 0.001)

	require.NoError(t, s.MarkFinished(ctx, job.ID, attempt, true, "", []byte(`{"slept_ms": 100}`)))

	got, err = s.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusSucceeded, got.Status)
	assert.Equal(t, "worker-1", got.AssignedWorker)
	assert.Equal(t, 1, got.Attempts)
	assert.InDelta(t, 1.0, got.Progress, 0.001)
	assert.Empty(t, got.Error)
	assert.JSONEq(t, `{"slept_ms":100}`, string(got.Result), "handler result round-trips through jsonb")
	require.NotNil(t, got.StartedAt)
	require.NotNil(t, got.FinishedAt)
	assert.False(t, got.FinishedAt.Before(*got.StartedAt))
	assert.Equal(t, []byte(`{"duration_ms":100}`), got.Payload)
}

func TestMarkFinishedFailureStoresError(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("doomed", ""))
	attempt := start(t, s, job.ID, "worker-1")
	require.NoError(t, s.MarkFinished(ctx, job.ID, attempt, false, "job requested failure", nil))

	got, err := s.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusFailed, got.Status)
	assert.Equal(t, "job requested failure", got.Error)
	assert.Nil(t, got.Result)
}

func TestGetJobNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	const ghost = "00000000-0000-0000-0000-000000000000"

	_, err := s.GetJob(ctx, ghost)
	assert.ErrorIs(t, err, store.ErrNotFound)
	assert.ErrorIs(t, s.MarkScheduled(ctx, ghost, "worker-1"), store.ErrNotFound)
	_, err = s.MarkRunning(ctx, ghost, "worker-1")
	assert.ErrorIs(t, err, store.ErrNotFound)
	_, err = s.CancelJob(ctx, ghost)
	assert.ErrorIs(t, err, store.ErrNotFound)
}

func TestTransitionsAreGuardedAndFenced(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	job := create(t, s, spec("guarded", ""))

	require.NoError(t, s.MarkScheduled(ctx, job.ID, "worker-1"))
	assert.ErrorIs(t, s.MarkScheduled(ctx, job.ID, "worker-2"), store.ErrConflict, "only a pending job can be accepted")

	_, err := s.MarkRunning(ctx, job.ID, "worker-2")
	assert.ErrorIs(t, err, store.ErrConflict, "only the accepting worker may start it")
	attempt, err := s.MarkRunning(ctx, job.ID, "worker-1")
	require.NoError(t, err)

	stale := attempt + 1
	assert.ErrorIs(t, s.ReportProgress(ctx, job.ID, stale, 0.3), store.ErrConflict)
	assert.ErrorIs(t, s.MarkFinished(ctx, job.ID, stale, true, "", nil), store.ErrConflict)
	assert.ErrorIs(t, s.RetryJob(ctx, job.ID, stale, "x", 0), store.ErrConflict)
	assert.ErrorIs(t, s.FailPending(ctx, job.ID, "x"), store.ErrConflict, "the relay cannot fail a running job")

	require.NoError(t, s.MarkFinished(ctx, job.ID, attempt, true, "", nil))
	assert.ErrorIs(t, s.MarkFinished(ctx, job.ID, attempt, false, "late", nil), store.ErrConflict, "terminal is terminal")
}

func TestRetryJobRequeuesAfterBackoff(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("flaky", ""))
	require.NoError(t, s.MarkOutboxDispatched(ctx, mustClaimID(t, s, job.ID)))
	attempt := start(t, s, job.ID, "worker-1")

	require.NoError(t, s.RetryJob(ctx, job.ID, attempt, "transient", time.Hour))
	got, err := s.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusPending, got.Status)
	assert.Empty(t, got.AssignedWorker)
	assert.Equal(t, "transient", got.Error, "the last failure stays visible while it waits")
	assert.Equal(t, 1, got.Attempts)

	entries, err := s.ClaimOutbox(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, entries, "the retry is invisible until its backoff elapses")
	stats, err := s.OutboxStats(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), stats.Pending)
	assert.Zero(t, stats.OldestPending, "a command in backoff is not a stalled one")

	due, ok, err := s.NextOutboxDue(ctx)
	require.NoError(t, err)
	require.True(t, ok, "the relay learns when the retry comes due")
	assert.InDelta(t, time.Hour.Seconds(), due.Seconds(), 5)

	assert.ErrorIs(t, s.RetryJob(ctx, job.ID, attempt, "again", 0), store.ErrConflict, "a retry is never doubled")

	other := create(t, s, spec("flaky-now", ""))
	require.NoError(t, s.MarkOutboxDispatched(ctx, mustClaimID(t, s, other.ID)))
	a := start(t, s, other.ID, "worker-2")
	require.NoError(t, s.RetryJob(ctx, other.ID, a, "transient", 0))
	assert.NotEmpty(t, mustClaimID(t, s, other.ID), "zero backoff is claimable at once")
}

func TestCancelJob(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	pending := create(t, s, spec("queued", ""))
	before, err := s.CancelJob(ctx, pending.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusPending, before.Status)
	got, err := s.GetJob(ctx, pending.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusCancelled, got.Status)
	require.NotNil(t, got.FinishedAt)
	assert.ErrorIs(t, s.MarkScheduled(ctx, pending.ID, "worker-1"), store.ErrConflict, "a cancelled job is never accepted")
	_, err = s.CancelJob(ctx, pending.ID)
	assert.ErrorIs(t, err, store.ErrConflict)

	running := create(t, s, spec("busy", ""))
	attempt := start(t, s, running.ID, "worker-2")
	before, err = s.CancelJob(ctx, running.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusRunning, before.Status)
	assert.Equal(t, "worker-2", before.AssignedWorker, "the caller learns whom to interrupt")
	assert.ErrorIs(t, s.MarkFinished(ctx, running.ID, attempt, true, "", []byte(`{}`)), store.ErrConflict,
		"the interrupted attempt's late result is fenced off")
}

func TestReclaimJobs(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	running := create(t, s, spec("was-running", ""))
	attempt := start(t, s, running.ID, "worker-1")

	done := create(t, s, spec("already-done", ""))
	a := start(t, s, done.ID, "worker-1")
	require.NoError(t, s.MarkFinished(ctx, done.ID, a, true, "", nil))

	other := create(t, s, spec("other-worker", ""))
	require.NoError(t, s.MarkScheduled(ctx, other.ID, "worker-2"))

	reclaimed, err := s.ReclaimJobs(ctx, "worker-1", "scheduler-1", "worker-1 presumed dead")
	require.NoError(t, err)
	require.Len(t, reclaimed, 1, "only in-flight jobs of the dead worker reclaim")
	assert.Equal(t, running.ID, reclaimed[0].ID)
	assert.Equal(t, store.StatusPending, reclaimed[0].Status)
	assert.Empty(t, reclaimed[0].AssignedWorker)
	assert.Equal(t, 1, reclaimed[0].Attempts, "attempts survive reclaim")

	got, err := s.GetJob(ctx, done.ID)
	require.NoError(t, err)
	assert.Equal(t, store.StatusSucceeded, got.Status, "terminal jobs untouched")

	events, err := s.ListEvents(ctx, running.ID)
	require.NoError(t, err)
	last := events[len(events)-1]
	assert.Equal(t, store.EventReclaimed, last.Kind)
	assert.Contains(t, last.Message, "worker-1 presumed dead (attempt 1 on worker-1 abandoned)")

	// The job is re-placed elsewhere; the presumed-dead worker was only
	// partitioned and now reports in — every write it makes is fenced.
	second := start(t, s, running.ID, "worker-2")
	assert.Equal(t, 2, second)
	assert.ErrorIs(t, s.ReportProgress(ctx, running.ID, attempt, 0.9), store.ErrConflict)
	assert.ErrorIs(t, s.MarkFinished(ctx, running.ID, attempt, true, "", []byte(`{"zombie":true}`)), store.ErrConflict)
	require.NoError(t, s.MarkFinished(ctx, running.ID, second, true, "", []byte(`{"ok":true}`)))
	got, err = s.GetJob(ctx, running.ID)
	require.NoError(t, err)
	assert.JSONEq(t, `{"ok":true}`, string(got.Result))
}

func TestListJobsFilterAndOrder(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	first := create(t, s, spec("a", ""))
	big := spec("b", `{"type":"wordcount","text":"`+strings.Repeat("word ", 1000)+`"}`)
	big.Kind = "wordcount"
	second := create(t, s, big)
	require.NoError(t, s.MarkScheduled(ctx, first.ID, "worker-1"))

	all, err := s.ListJobs(ctx, "", 10)
	require.NoError(t, err)
	require.Len(t, all, 2)

	pending, err := s.ListJobs(ctx, store.StatusPending, 10)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	assert.Equal(t, second.ID, pending[0].ID)
	assert.Equal(t, "wordcount", pending[0].Kind)
	assert.Nil(t, pending[0].Payload, "listings elide large payloads")

	limited, err := s.ListJobs(ctx, "", 1)
	require.NoError(t, err)
	assert.Len(t, limited, 1)
}

func TestListJobsOmitsResults(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("r", `{"duration_ms":1}`))
	attempt := start(t, s, job.ID, "worker-1")
	require.NoError(t, s.MarkFinished(ctx, job.ID, attempt, true, "", []byte(`{"png":"data:..."}`)))

	listed, err := s.ListJobs(ctx, "", 10)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Nil(t, listed[0].Result, "results can be images; fetch them per job")
	assert.Equal(t, []byte(`{"duration_ms":1}`), listed[0].Payload, "small payloads are listed")
}

func TestEventsTimeline(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	job := create(t, s, spec("timeline", ""))
	past := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
	require.NoError(t, s.AddEvents(ctx, []store.Event{
		{JobID: job.ID, Attempt: 1, Source: "worker-1", Kind: store.EventStarted, Message: "go", At: past},
		{JobID: job.ID, Attempt: 1, Source: "worker-1", Kind: store.EventLog, Message: strings.Repeat("é", 400)},
	}))
	require.NoError(t, s.AddEvents(ctx, nil))

	events, err := s.ListEvents(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, events, 3)
	// Time order, not insertion order: workers buffer events and flush them
	// late, stamped when they happened.
	assert.Equal(t, store.EventStarted, events[0].Kind)
	assert.True(t, events[0].At.Equal(past), "a writer's timestamp is kept and sorts the timeline")
	assert.Equal(t, store.EventSubmitted, events[1].Kind, "submission is recorded with the job")
	assert.Contains(t, events[1].Message, "accepted by leader scheduler-1")
	assert.Equal(t, store.EventLog, events[2].Kind)
	assert.LessOrEqual(t, len(events[2].Message), 503, "long messages are truncated")
	assert.True(t, strings.HasSuffix(events[2].Message, "…"))
}

func TestStatsAndRetention(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()

	ok := create(t, s, spec("ok", ""))
	a := start(t, s, ok.ID, "worker-1")
	require.NoError(t, s.MarkFinished(ctx, ok.ID, a, true, "", nil))
	cancelled := create(t, s, spec("cancelled", ""))
	_, err := s.CancelJob(ctx, cancelled.ID)
	require.NoError(t, err)
	live := create(t, s, spec("live", ""))
	start(t, s, live.ID, "worker-2")
	create(t, s, spec("waiting", ""))

	st, err := s.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), st.ByStatus[store.StatusSucceeded])
	assert.Equal(t, uint64(1), st.ByStatus[store.StatusCancelled])
	assert.Equal(t, uint64(1), st.ByStatus[store.StatusRunning])
	assert.Equal(t, uint64(1), st.ByStatus[store.StatusPending])
	assert.Equal(t, uint64(2), st.FinishedLastMinute)

	n, err := s.DeleteFinishedBefore(ctx, time.Now().Add(-time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n, "nothing is old enough yet")

	n, err = s.DeleteFinishedBefore(ctx, time.Now().Add(time.Second))
	require.NoError(t, err)
	assert.Equal(t, int64(2), n, "only finished jobs go")
	_, err = s.GetJob(ctx, ok.ID)
	assert.ErrorIs(t, err, store.ErrNotFound)
	events, err := s.ListEvents(ctx, ok.ID)
	require.NoError(t, err)
	assert.Empty(t, events, "timelines go with their jobs")
	_, err = s.GetJob(ctx, live.ID)
	assert.NoError(t, err)
}
