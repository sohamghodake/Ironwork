// Package schedulersvc implements the scheduler's JobService. From Phase 6,
// SubmitJob persists the job and its dispatch command in one transaction (the
// transactional outbox) and wakes the leader's relay — it never dispatches
// inline. CancelJob commits the cancellation, then asks the worker running
// the job to stop. GetJob/ListJobs/ListJobEvents/GetJobStats serve the
// gateway's reads; GetOutboxStats reports the dispatch backlog. Raft
// leadership gates the writes (submit, cancel) from Phase 3 on.
package schedulersvc

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/executor"
	"github.com/sohamghodake/ironwork/internal/protoconv"
	"github.com/sohamghodake/ironwork/internal/store"
)

const (
	maxNameLength = 200
	defaultLimit  = 50
	maxLimit      = 200
)

// JobStore is the slice of store.Store the scheduler needs.
type JobStore interface {
	CreateJobWithOutbox(ctx context.Context, nj store.NewJob) (*store.Job, error)
	GetJob(ctx context.Context, id string) (*store.Job, error)
	ListJobs(ctx context.Context, status string, limit int) ([]*store.Job, error)
	CancelJob(ctx context.Context, id string) (*store.Job, error)
	ListEvents(ctx context.Context, jobID string) ([]store.Event, error)
	AddEvent(ctx context.Context, e store.Event) error
	Stats(ctx context.Context) (store.JobStats, error)
	OutboxStats(ctx context.Context) (store.OutboxStats, error)
}

// Canceller interrupts a job's running attempt on the worker executing it.
type Canceller interface {
	CancelExecution(ctx context.Context, worker, jobID string) (bool, error)
}

// Leadership reports this scheduler's role in the Raft consensus group.
type Leadership interface {
	IsLeader() bool
	LeaderID() string
}

// Waker nudges the outbox relay to dispatch a freshly enqueued command
// without waiting for its next tick.
type Waker interface {
	Wake()
}

// Server implements JobService for the scheduler.
type Server struct {
	ironworkv1.UnimplementedJobServiceServer

	store     JobStore
	lead      Leadership
	waker     Waker
	canceller Canceller
	instance  string
	log       zerolog.Logger
}

// New builds the scheduler's job service; instance names this scheduler on
// job timelines.
func New(st JobStore, lead Leadership, waker Waker, canceller Canceller, instance string, log zerolog.Logger) *Server {
	return &Server{store: st, lead: lead, waker: waker, canceller: canceller, instance: instance, log: log}
}

// SubmitJob persists the job and places it. Only the Raft leader accepts
// submissions; followers reject fast so the gateway can route onward. The
// payload is validated against the executor's typed contract here, at the
// edge, so a bad job is a 400 to the caller rather than a failure seconds
// later on a worker. The job resource and its dispatch command are committed
// together; the job returns as "pending" and the relay places it moments
// later.
func (s *Server) SubmitJob(ctx context.Context, req *ironworkv1.SubmitJobRequest) (*ironworkv1.SubmitJobResponse, error) {
	if !s.lead.IsLeader() {
		return nil, status.Errorf(codes.FailedPrecondition, "not leader (leader: %s)", s.lead.LeaderID())
	}
	if req.Name == "" || len(req.Name) > maxNameLength {
		return nil, status.Error(codes.InvalidArgument, "name is required (max 200 chars)")
	}
	task, err := executor.Parse(req.Payload)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	nj, err := policy(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	nj.Name, nj.Kind, nj.Payload, nj.Source = req.Name, task.Kind(), req.Payload, s.instance

	// One transaction: the job and its dispatch command land together, so the
	// intent to place the job is durable the instant SubmitJob returns — no
	// dual write, nothing to lose if the leader crashes before dispatching.
	job, err := s.store.CreateJobWithOutbox(ctx, nj)
	if err != nil {
		s.log.Error().Err(err).Msg("create job with outbox")
		return nil, status.Error(codes.Internal, "create job")
	}
	s.log.Info().Str("job_id", job.ID).Msg("job enqueued for dispatch")

	// Nudge the relay so placement happens now rather than on its next tick.
	s.waker.Wake()

	return &ironworkv1.SubmitJobResponse{Job: protoconv.JobToProto(job)}, nil
}

// policy resolves and bounds-checks the request's execution policy.
func policy(req *ironworkv1.SubmitJobRequest) (store.NewJob, error) {
	nj := store.NewJob{
		Priority:    store.DefaultPriority,
		MaxAttempts: store.DefaultMaxAttempts,
		TimeoutMS:   int(store.DefaultTimeout.Milliseconds()),
	}
	if req.Priority != nil {
		if *req.Priority > store.MaxPriority {
			return nj, fmt.Errorf("priority must be between 0 and %d", store.MaxPriority)
		}
		nj.Priority = int(*req.Priority)
	}
	if req.MaxAttempts != 0 {
		if req.MaxAttempts > store.MaxMaxAttempts {
			return nj, fmt.Errorf("max_attempts must be between 1 and %d", store.MaxMaxAttempts)
		}
		nj.MaxAttempts = int(req.MaxAttempts)
	}
	if req.TimeoutMs != 0 {
		d := time.Duration(req.TimeoutMs) * time.Millisecond
		if d < store.MinTimeout || d > store.MaxTimeout {
			return nj, fmt.Errorf("timeout_ms must be between %d and %d",
				store.MinTimeout.Milliseconds(), store.MaxTimeout.Milliseconds())
		}
		nj.TimeoutMS = int(req.TimeoutMs)
	}
	return nj, nil
}

// CancelJob commits the cancellation, then (best effort) interrupts the
// worker running the job. The commit is what matters: even if the worker is
// unreachable, its attempt is fenced off and stops at its next lease check.
func (s *Server) CancelJob(ctx context.Context, req *ironworkv1.CancelJobRequest) (*ironworkv1.CancelJobResponse, error) {
	if !s.lead.IsLeader() {
		return nil, status.Errorf(codes.FailedPrecondition, "not leader (leader: %s)", s.lead.LeaderID())
	}
	if _, err := uuid.Parse(req.Id); err != nil {
		return nil, status.Error(codes.InvalidArgument, "id must be a UUID")
	}

	before, err := s.store.CancelJob(ctx, req.Id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.Id)
	case errors.Is(err, store.ErrConflict):
		// Aborted, not FailedPrecondition: the gateway treats the latter as
		// "not leader, try another scheduler".
		return nil, status.Errorf(codes.Aborted, "job %s has already finished", req.Id)
	case err != nil:
		s.log.Error().Err(err).Str("job_id", req.Id).Msg("cancel job")
		return nil, status.Error(codes.Internal, "cancel job")
	}

	who := req.RequestedBy
	if who == "" {
		who = "an API caller"
	}
	where := ""
	if before.AssignedWorker != "" {
		where = " on " + before.AssignedWorker
	}
	s.event(ctx, req.Id, before.Attempts, store.EventCancelled,
		fmt.Sprintf("cancelled by %s while %s%s", who, before.Status, where))

	if before.AssignedWorker != "" && s.canceller != nil {
		if _, err := s.canceller.CancelExecution(ctx, before.AssignedWorker, req.Id); err != nil {
			s.log.Warn().Err(err).Str("job_id", req.Id).Msg("interrupt attempt")
			s.event(ctx, req.Id, before.Attempts, store.EventLog, fmt.Sprintf(
				"could not reach %s to interrupt the attempt; it is fenced off and stops at its next lease check",
				before.AssignedWorker))
		}
	}
	s.log.Info().Str("job_id", req.Id).Str("by", who).Str("was", before.Status).Msg("job cancelled")

	job, err := s.store.GetJob(ctx, req.Id)
	if err != nil {
		return nil, status.Error(codes.Internal, "reload job")
	}
	return &ironworkv1.CancelJobResponse{Job: protoconv.JobToProto(job)}, nil
}

// ListJobEvents returns the job's timeline.
func (s *Server) ListJobEvents(ctx context.Context, req *ironworkv1.ListJobEventsRequest) (*ironworkv1.ListJobEventsResponse, error) {
	if _, err := uuid.Parse(req.JobId); err != nil {
		return nil, status.Error(codes.InvalidArgument, "job_id must be a UUID")
	}
	events, err := s.store.ListEvents(ctx, req.JobId)
	if err != nil {
		s.log.Error().Err(err).Str("job_id", req.JobId).Msg("list events")
		return nil, status.Error(codes.Internal, "list events")
	}
	out := &ironworkv1.ListJobEventsResponse{Events: make([]*ironworkv1.JobEvent, 0, len(events))}
	for _, e := range events {
		out.Events = append(out.Events, protoconv.EventToProto(e))
	}
	return out, nil
}

// GetJobStats counts jobs by status and reports recent throughput.
func (s *Server) GetJobStats(ctx context.Context, _ *ironworkv1.GetJobStatsRequest) (*ironworkv1.GetJobStatsResponse, error) {
	st, err := s.store.Stats(ctx)
	if err != nil {
		s.log.Error().Err(err).Msg("job stats")
		return nil, status.Error(codes.Internal, "job stats")
	}
	return &ironworkv1.GetJobStatsResponse{
		Pending:            st.ByStatus[store.StatusPending],
		Scheduled:          st.ByStatus[store.StatusScheduled],
		Running:            st.ByStatus[store.StatusRunning],
		Succeeded:          st.ByStatus[store.StatusSucceeded],
		Failed:             st.ByStatus[store.StatusFailed],
		Cancelled:          st.ByStatus[store.StatusCancelled],
		FinishedLastMinute: st.FinishedLastMinute,
		MeanRunMs:          st.MeanRunMS,
	}, nil
}

func (s *Server) event(ctx context.Context, jobID string, attempt int, kind, msg string) {
	if err := s.store.AddEvent(ctx, store.Event{
		JobID: jobID, Attempt: attempt, Source: s.instance, Kind: kind, Message: msg,
	}); err != nil {
		s.log.Warn().Err(err).Str("job_id", jobID).Msg("record event")
	}
}

// GetOutboxStats reports the current dispatch backlog.
func (s *Server) GetOutboxStats(ctx context.Context, _ *ironworkv1.GetOutboxStatsRequest) (*ironworkv1.GetOutboxStatsResponse, error) {
	stats, err := s.store.OutboxStats(ctx)
	if err != nil {
		s.log.Error().Err(err).Msg("outbox stats")
		return nil, status.Error(codes.Internal, "outbox stats")
	}
	return &ironworkv1.GetOutboxStatsResponse{
		Pending:              stats.Pending,
		Dispatched:           stats.Dispatched,
		Failed:               stats.Failed,
		OldestPendingSeconds: stats.OldestPending.Seconds(),
	}, nil
}

// GetJob fetches one job by id.
func (s *Server) GetJob(ctx context.Context, req *ironworkv1.GetJobRequest) (*ironworkv1.GetJobResponse, error) {
	if _, err := uuid.Parse(req.Id); err != nil {
		return nil, status.Error(codes.InvalidArgument, "id must be a UUID")
	}
	job, err := s.store.GetJob(ctx, req.Id)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "job %s not found", req.Id)
	}
	if err != nil {
		s.log.Error().Err(err).Str("job_id", req.Id).Msg("get job")
		return nil, status.Error(codes.Internal, "get job")
	}
	return &ironworkv1.GetJobResponse{Job: protoconv.JobToProto(job)}, nil
}

// ListJobs returns the newest jobs, optionally filtered by status.
func (s *Server) ListJobs(ctx context.Context, req *ironworkv1.ListJobsRequest) (*ironworkv1.ListJobsResponse, error) {
	filter := protoconv.StatusFromProto(req.StatusFilter)
	limit := int(req.PageSize)
	if limit < 1 || limit > maxLimit {
		limit = defaultLimit
	}

	jobs, err := s.store.ListJobs(ctx, filter, limit)
	if err != nil {
		s.log.Error().Err(err).Msg("list jobs")
		return nil, status.Error(codes.Internal, "list jobs")
	}

	out := &ironworkv1.ListJobsResponse{Jobs: make([]*ironworkv1.Job, 0, len(jobs))}
	for _, j := range jobs {
		out.Jobs = append(out.Jobs, protoconv.JobToProto(j))
	}
	return out, nil
}
