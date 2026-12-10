// Package gatewayhttp serves the gateway's REST API and its web UIs. The
// gateway is a pure edge — no database, no placement. The job API translates
// REST to the scheduler's JobService over mTLS gRPC; cluster health is backed
// by the observer's ClusterCheck. Phase 8 adds execution policy, results,
// cancellation and timelines to the job API, the live console at /, fault
// injection behind guard rails (/chaos/*), and a self-serve public demo mode.
package gatewayhttp

import (
	"context"
	_ "embed"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/auth"
	"github.com/sohamghodake/ironwork/internal/crdtview"
	"github.com/sohamghodake/ironwork/internal/leaderclient"
	"github.com/sohamghodake/ironwork/internal/metrics"
	"github.com/sohamghodake/ironwork/internal/protoconv"
	"github.com/sohamghodake/ironwork/internal/store"
)

// dashboardHTML is the self-contained CRDT convergence dashboard.
//
//go:embed dashboard.html
var dashboardHTML []byte

// panelHTML is the Phase 7 instrument panel, kept at /panel.
//
//go:embed panel.html
var panelHTML []byte

// consoleHTML is the live demo console served at the gateway root.
//
//go:embed console.html
var consoleHTML []byte

// clusterCheckTimeout bounds the observer round trip; the observer's own
// per-target timeout is shorter, so a healthy observer always answers in time.
const clusterCheckTimeout = 10 * time.Second

// submitTimeout bounds POST /jobs: the scheduler may walk every worker with
// its own per-attempt timeout before answering.
const submitTimeout = 15 * time.Second

const readTimeout = 5 * time.Second

const (
	maxBodyBytes = 1 << 20
	defaultLimit = 50
	maxLimit     = 200
)

// RaftStatusProvider aggregates every scheduler's consensus view.
type RaftStatusProvider interface {
	RaftStatus(ctx context.Context) []leaderclient.NodeStatus
}

// CRDTView aggregates the statemanager replicas' CRDT state and proxies the
// partition/heal controls.
type CRDTView interface {
	Fetch(ctx context.Context) crdtview.View
	SetGossip(ctx context.Context, enabled bool) error
}

// Deps wires the router's collaborators.
type Deps struct {
	Health ironworkv1.HealthServiceClient
	Jobs   ironworkv1.JobServiceClient
	Raft   RaftStatusProvider
	CRDT   CRDTView
	// Auth verifies bearer JWTs on the job API and fault-injection controls.
	// nil disables authentication (unit tests only; the gateway binary
	// refuses to start without a verifier).
	Auth *auth.Verifier
	// Chaos injects faults into schedulers and workers; nil disables the
	// /chaos endpoints.
	Chaos ChaosInjector
	// UI configures what the console offers.
	UI UIConfig
	// Demo configures public self-serve mode; the zero value is off.
	Demo DemoConfig
	Log  zerolog.Logger

	// gate serializes fault injection (cooldown); set by NewRouter.
	gate *chaosGate
	// limits are the per-client rate limiters (demo mode only).
	limits *limiters
}

// jobJSON is the REST rendering of a job: Phase 1's shape plus the
// execution policy, live progress, and the result.
type jobJSON struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	Kind           string          `json:"type"`
	Status         string          `json:"status"`
	AssignedWorker string          `json:"assigned_worker,omitempty"`
	Attempts       uint32          `json:"attempts"`
	MaxAttempts    uint32          `json:"max_attempts"`
	Priority       uint32          `json:"priority"`
	TimeoutMS      uint32          `json:"timeout_ms"`
	Progress       float32         `json:"progress"`
	Error          string          `json:"error,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
	StartedAt      *time.Time      `json:"started_at,omitempty"`
	FinishedAt     *time.Time      `json:"finished_at,omitempty"`
	Payload        json.RawMessage `json:"payload,omitempty"`
	Result         json.RawMessage `json:"result,omitempty"`
}

func renderJob(j *ironworkv1.Job) jobJSON {
	out := jobJSON{
		ID:             j.Id,
		Name:           j.Name,
		Status:         protoconv.StatusFromProto(j.Status),
		Kind:           j.Kind,
		AssignedWorker: j.AssignedWorkerId,
		Attempts:       j.Attempts,
		MaxAttempts:    j.MaxAttempts,
		Priority:       j.Priority,
		TimeoutMS:      j.TimeoutMs,
		Progress:       j.Progress,
		Error:          j.Error,
		CreatedAt:      j.CreatedAt.AsTime(),
		UpdatedAt:      j.UpdatedAt.AsTime(),
	}
	if j.StartedAt != nil {
		t := j.StartedAt.AsTime()
		out.StartedAt = &t
	}
	if j.FinishedAt != nil {
		t := j.FinishedAt.AsTime()
		out.FinishedAt = &t
	}
	if json.Valid(j.Payload) {
		out.Payload = j.Payload
	}
	if json.Valid(j.Result) {
		out.Result = j.Result
	}
	return out
}

var validStatuses = map[string]bool{
	store.StatusPending: true, store.StatusScheduled: true, store.StatusRunning: true,
	store.StatusSucceeded: true, store.StatusFailed: true, store.StatusCancelled: true,
}

// NewRouter builds the gateway's HTTP handler.
func NewRouter(d Deps) http.Handler {
	r := chi.NewRouter()
	d.gate = &chaosGate{}
	if d.Demo.Enabled {
		d.limits = newLimiters()
	}

	// require guards a route with a JWT carrying the given scope.
	require := func(scope string) func(http.Handler) http.Handler {
		if d.Auth == nil {
			return func(next http.Handler) http.Handler { return next }
		}
		return d.Auth.Require(scope)
	}

	// RED metrics for every route, labelled by chi route pattern.
	r.Use(metrics.HTTPMiddleware)

	// Prometheus exposition for the gateway (gRPC-only services serve this on
	// their own metrics port).
	r.Handle("/metrics", metrics.Handler())

	// The live console — submit jobs, run scenarios, inject faults, watch
	// the cluster react — and the Phase 7 instrument panel.
	r.Get("/", serveHTML(consoleHTML))
	r.Get("/panel", serveHTML(panelHTML))
	r.Get("/api/config", d.handleConfig)
	r.With(d.limit(limitToken)).Post("/demo/token", d.handleDemoToken)

	// Liveness of the gateway process itself (compose healthcheck).
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})

	// Read-only cluster views are public (rate-limited in demo mode).
	read := d.limit(limitRead)
	r.With(read).Get("/health", d.handleHealth)
	r.With(read).Get("/raft", d.handleRaft)
	r.With(read).Get("/workers", d.handleWorkers)
	r.With(read).Get("/stats", d.handleStats)

	// CRDT convergence: dashboard, state feed, and partition controls.
	r.Get("/crdt", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(dashboardHTML)
	})
	r.With(read).Get("/crdt/state", d.handleCRDTState)
	r.With(require(auth.ScopeClusterAdmin)).Post("/crdt/partition", d.handleSetGossip(false))
	r.With(require(auth.ScopeClusterAdmin)).Post("/crdt/heal", d.handleSetGossip(true))

	r.With(read).Get("/outbox", d.handleOutbox)

	// Fault injection: crash a scheduler or worker, or partition a worker.
	// Admin scope, a cluster-wide cooldown, and checks that the cluster can
	// absorb the fault (quorum, a surviving worker).
	r.With(require(auth.ScopeClusterAdmin), d.limit(limitChaos)).Post("/chaos/crash", d.handleChaos(chaosCrash))
	r.With(require(auth.ScopeClusterAdmin), d.limit(limitChaos)).Post("/chaos/partition", d.handleChaos(chaosPartition))

	// The job API requires a bearer JWT: jobs:write to submit or cancel,
	// jobs:read to inspect. Health, metrics, and the read-only cluster views
	// stay public.
	r.Route("/jobs", func(r chi.Router) {
		write, read := d.limit(limitWrite), d.limit(limitRead)
		r.With(require(auth.ScopeJobsWrite), write).Post("/", d.handleCreateJob)
		r.With(require(auth.ScopeJobsRead), read).Get("/", d.handleListJobs)
		r.With(require(auth.ScopeJobsRead), read).Get("/{id}", d.handleGetJob)
		r.With(require(auth.ScopeJobsRead), read).Get("/{id}/events", d.handleJobEvents)
		r.With(require(auth.ScopeJobsWrite), write).Post("/{id}/cancel", d.handleCancelJob)
	})

	return r
}

// writeRPCError maps a JobService error onto the REST surface.
func (d Deps) writeRPCError(w http.ResponseWriter, err error) {
	st := status.Convert(err)
	switch st.Code() {
	case codes.InvalidArgument:
		writeError(w, http.StatusBadRequest, st.Message())
	case codes.NotFound:
		writeError(w, http.StatusNotFound, st.Message())
	case codes.Aborted:
		writeError(w, http.StatusConflict, st.Message())
	default:
		d.Log.Error().Err(err).Msg("scheduler call failed")
		writeError(w, http.StatusBadGateway, "scheduler unavailable: "+st.Message())
	}
}

func (d Deps) handleCreateJob(w http.ResponseWriter, req *http.Request) {
	var body struct {
		Name        string          `json:"name"`
		Payload     json.RawMessage `json:"payload"`
		Priority    *uint32         `json:"priority"`
		MaxAttempts uint32          `json:"max_attempts"`
		TimeoutMS   uint32          `json:"timeout_ms"`
	}
	req.Body = http.MaxBytesReader(w, req.Body, maxBodyBytes)
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}

	ctx, cancel := context.WithTimeout(req.Context(), submitTimeout)
	defer cancel()

	resp, err := d.Jobs.SubmitJob(ctx, &ironworkv1.SubmitJobRequest{
		Name:        body.Name,
		Payload:     body.Payload,
		Priority:    body.Priority,
		MaxAttempts: body.MaxAttempts,
		TimeoutMs:   body.TimeoutMS,
	})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}

	if c, ok := auth.FromContext(req.Context()); ok {
		d.Log.Info().Str("job_id", resp.Job.Id).Str("subject", c.Subject).Msg("job submitted")
	}
	w.Header().Set("Location", "/jobs/"+resp.Job.Id)
	writeJSON(w, http.StatusCreated, renderJob(resp.Job))
}

func (d Deps) handleGetJob(w http.ResponseWriter, req *http.Request) {
	id := chi.URLParam(req, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}

	ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
	defer cancel()

	resp, err := d.Jobs.GetJob(ctx, &ironworkv1.GetJobRequest{Id: id})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, renderJob(resp.Job))
}

// handleCancelJob cancels an unfinished job: 200 with the cancelled job, 409
// if it already finished.
func (d Deps) handleCancelJob(w http.ResponseWriter, req *http.Request) {
	id := chi.URLParam(req, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	who := ""
	if c, ok := auth.FromContext(req.Context()); ok {
		who = c.Subject
	}

	ctx, cancel := context.WithTimeout(req.Context(), submitTimeout)
	defer cancel()
	resp, err := d.Jobs.CancelJob(ctx, &ironworkv1.CancelJobRequest{Id: id, RequestedBy: who})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, renderJob(resp.Job))
}

// eventJSON is one timeline entry.
type eventJSON struct {
	At      time.Time `json:"at"`
	Attempt uint32    `json:"attempt"`
	Source  string    `json:"source"`
	Kind    string    `json:"kind"`
	Message string    `json:"message"`
}

// handleJobEvents returns the job's timeline, oldest first.
func (d Deps) handleJobEvents(w http.ResponseWriter, req *http.Request) {
	id := chi.URLParam(req, "id")
	if _, err := uuid.Parse(id); err != nil {
		writeError(w, http.StatusBadRequest, "id must be a UUID")
		return
	}
	ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
	defer cancel()
	resp, err := d.Jobs.ListJobEvents(ctx, &ironworkv1.ListJobEventsRequest{JobId: id})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}
	out := make([]eventJSON, 0, len(resp.Events))
	for _, e := range resp.Events {
		out = append(out, eventJSON{At: e.At.AsTime(), Attempt: e.Attempt, Source: e.Source, Kind: e.Kind, Message: e.Message})
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": out})
}

// handleStats reports job counts by status and recent throughput.
func (d Deps) handleStats(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
	defer cancel()
	resp, err := d.Jobs.GetJobStats(ctx, &ironworkv1.GetJobStatsRequest{})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pending":              resp.Pending,
		"scheduled":            resp.Scheduled,
		"running":              resp.Running,
		"succeeded":            resp.Succeeded,
		"failed":               resp.Failed,
		"cancelled":            resp.Cancelled,
		"finished_last_minute": resp.FinishedLastMinute,
		"mean_run_ms":          resp.MeanRunMs,
	})
}

func (d Deps) handleListJobs(w http.ResponseWriter, req *http.Request) {
	filter := req.URL.Query().Get("status")
	if filter != "" && !validStatuses[filter] {
		writeError(w, http.StatusBadRequest, "unknown status filter")
		return
	}

	limit := defaultLimit
	if raw := req.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, "limit must be an integer")
			return
		}
		limit = n
	}
	if limit < 1 || limit > maxLimit {
		limit = defaultLimit
	}

	ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
	defer cancel()

	resp, err := d.Jobs.ListJobs(ctx, &ironworkv1.ListJobsRequest{
		StatusFilter: protoconv.StatusToProto(filter),
		PageSize:     uint32(limit), //nolint:gosec // limit is bounded above
	})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}

	rendered := make([]jobJSON, 0, len(resp.Jobs))
	for _, j := range resp.Jobs {
		rendered = append(rendered, renderJob(j))
	}
	writeJSON(w, http.StatusOK, map[string]any{"jobs": rendered})
}

// handleRaft reports every scheduler's consensus view side by side — the
// live window into leader election and log replication. "leader" is the
// leader_id a majority of nodes agree on ("" mid-election).
func (d Deps) handleRaft(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), clusterCheckTimeout)
	defer cancel()

	nodes := d.Raft.RaftStatus(ctx)
	writeJSON(w, http.StatusOK, map[string]any{"leader": majorityLeader(nodes), "nodes": nodes})
}

// handleWorkers reports each scheduler's heartbeat view of the worker pool —
// liveness, capacity, and inflight load (the backpressure signal) side by
// side across all registries.
func (d Deps) handleWorkers(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), clusterCheckTimeout)
	defer cancel()

	type nodeWorkers struct {
		Name      string                    `json:"name"`
		Reachable bool                      `json:"reachable"`
		Error     string                    `json:"error,omitempty"`
		Workers   []leaderclient.WorkerView `json:"workers"`
	}
	nodes := d.Raft.RaftStatus(ctx)
	out := make([]nodeWorkers, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, nodeWorkers{Name: n.Name, Reachable: n.Reachable, Error: n.Error, Workers: n.Workers})
	}
	writeJSON(w, http.StatusOK, map[string]any{"nodes": out})
}

// handleOutbox reports the transactional dispatch backlog: commands committed
// but not yet relayed to a worker. A non-zero pending count with rising age
// means dispatch is stalled (no capacity, or no leader) while the intent
// survives durably.
func (d Deps) handleOutbox(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), readTimeout)
	defer cancel()

	resp, err := d.Jobs.GetOutboxStats(ctx, &ironworkv1.GetOutboxStatsRequest{})
	if err != nil {
		d.writeRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"pending":                resp.Pending,
		"dispatched":             resp.Dispatched,
		"failed":                 resp.Failed,
		"oldest_pending_seconds": resp.OldestPendingSeconds,
	})
}

// handleCRDTState feeds the dashboard: every replica's CRDT internals plus
// the computed convergence verdict.
func (d Deps) handleCRDTState(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), clusterCheckTimeout)
	defer cancel()
	writeJSON(w, http.StatusOK, d.CRDT.Fetch(ctx))
}

// handleSetGossip returns the partition (false) / heal (true) handler.
func (d Deps) handleSetGossip(enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), clusterCheckTimeout)
		defer cancel()
		if err := d.CRDT.SetGossip(ctx, enabled); err != nil {
			d.Log.Error().Err(err).Bool("enabled", enabled).Msg("set gossip failed")
			writeError(w, http.StatusBadGateway, err.Error())
			return
		}
		d.Log.Warn().Bool("gossip_enabled", enabled).Msg("partition control applied")
		writeJSON(w, http.StatusOK, map[string]bool{"gossip_enabled": enabled})
	}
}

// healthResponse is the JSON shape of GET /health.
type healthResponse struct {
	Status     string            `json:"status"`
	CheckedAt  time.Time         `json:"checked_at"`
	Components []componentHealth `json:"components,omitempty"`
	Error      string            `json:"error,omitempty"`
}

type componentHealth struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message,omitempty"`
}

// handleHealth reports aggregated cluster health: gateway -> observer ->
// every component + DB.
func (d Deps) handleHealth(w http.ResponseWriter, req *http.Request) {
	ctx, cancel := context.WithTimeout(req.Context(), clusterCheckTimeout)
	defer cancel()

	resp, err := d.Health.ClusterCheck(ctx, &ironworkv1.ClusterCheckRequest{})
	if err != nil {
		d.Log.Error().Err(err).Msg("observer cluster check failed")
		writeJSON(w, http.StatusBadGateway, healthResponse{
			Status:    "UNREACHABLE",
			CheckedAt: time.Now().UTC(),
			Error:     err.Error(),
		})
		return
	}

	body := healthResponse{
		Status:    statusString(resp.Status),
		CheckedAt: resp.CheckedAt.AsTime(),
	}
	for _, c := range resp.Components {
		body.Components = append(body.Components, componentHealth{
			Name:    c.Name,
			Status:  statusString(c.Status),
			Message: c.Message,
		})
	}

	code := http.StatusOK
	if resp.Status != ironworkv1.ServingStatus_SERVING_STATUS_SERVING {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, body)
}

func statusString(s ironworkv1.ServingStatus) string {
	switch s {
	case ironworkv1.ServingStatus_SERVING_STATUS_SERVING:
		return "SERVING"
	case ironworkv1.ServingStatus_SERVING_STATUS_NOT_SERVING:
		return "NOT_SERVING"
	default:
		return "UNKNOWN"
	}
}

func serveHTML(page []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		_, _ = w.Write(page)
	}
}

func writeJSON(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
