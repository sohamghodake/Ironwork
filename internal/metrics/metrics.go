// Package metrics exposes Prometheus instrumentation shared by every service:
// a gRPC server interceptor and HTTP middleware for the RED signals (request
// rate, errors, duration) plus domain gauges services update directly. All
// collectors register on the default registry, served by Handler.
package metrics

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

var (
	grpcRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ironwork_grpc_server_requests_total",
		Help: "gRPC requests handled, by service, method, and status code.",
	}, []string{"service", "method", "code"})

	grpcDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ironwork_grpc_server_request_duration_seconds",
		Help:    "gRPC server handler latency.",
		Buckets: prometheus.DefBuckets,
	}, []string{"service", "method"})

	httpRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "ironwork_http_requests_total",
		Help: "HTTP requests handled by the gateway, by method, route, and status.",
	}, []string{"method", "route", "code"})

	httpDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ironwork_http_request_duration_seconds",
		Help:    "Gateway HTTP handler latency.",
		Buckets: prometheus.DefBuckets,
	}, []string{"method", "route"})

	// RaftLeader is 1 on the current Raft leader, 0 on followers.
	RaftLeader = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_raft_is_leader",
		Help: "1 if this scheduler currently leads the Raft group, else 0.",
	}, []string{"instance"})

	// RaftTerm is the Raft term this node has observed.
	RaftTerm = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_raft_term",
		Help: "Current Raft term as seen by this scheduler.",
	}, []string{"instance"})

	// OutboxCommands is the dispatch backlog by state (pending/dispatched/failed).
	OutboxCommands = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_outbox_commands",
		Help: "Transactional-outbox dispatch commands by state.",
	}, []string{"state"})

	// WorkerInflight is the number of jobs a worker is currently executing.
	WorkerInflight = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_worker_inflight_jobs",
		Help: "Jobs currently executing on a worker.",
	}, []string{"instance"})

	// WorkerCapacity is a worker's concurrency cap.
	WorkerCapacity = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_worker_capacity",
		Help: "Maximum concurrent jobs a worker accepts.",
	}, []string{"instance"})

	// WorkerJobDuration is the wall-clock execution time of jobs on a worker
	// by payload type and outcome — the data-plane counterpart of the RED
	// signals, and the first place to look when one job type starves others.
	WorkerJobDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "ironwork_worker_job_duration_seconds",
		Help:    "Job execution time on a worker, by payload type and outcome.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 14), // 10ms .. ~82s
	}, []string{"instance", "type", "outcome"})

	// JobOutcomes counts terminal job outcomes as seen by a statemanager's
	// CRDT (labelled by the reporting replica so the value stays a monotonic
	// per-replica count).
	JobOutcomes = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "ironwork_job_outcomes",
		Help: "Terminal job outcomes tracked in the statemanager CRDT view.",
	}, []string{"replica", "status"})
)

// Handler serves the Prometheus exposition endpoint.
func Handler() http.Handler { return promhttp.Handler() }

// UnaryServerInterceptor records request count and latency for one service.
func UnaryServerInterceptor(service string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		start := time.Now()
		resp, err := handler(ctx, req)
		method := shortMethod(info.FullMethod)
		grpcRequests.WithLabelValues(service, method, status.Code(err).String()).Inc()
		grpcDuration.WithLabelValues(service, method).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

// HTTPMiddleware records request count and latency for the gateway, labelling
// by chi route pattern so cardinality stays bounded.
func HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rec, r)

		route := chi.RouteContext(r.Context()).RoutePattern()
		if route == "" {
			route = "unmatched"
		}
		httpRequests.WithLabelValues(r.Method, route, strconv.Itoa(rec.code)).Inc()
		httpDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
	})
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.code = code
	s.ResponseWriter.WriteHeader(code)
}

// shortMethod trims "/ironwork.v1.JobService/SubmitJob" to "JobService/SubmitJob".
func shortMethod(full string) string {
	full = strings.TrimPrefix(full, "/")
	if i := strings.LastIndex(full, "."); i >= 0 {
		return full[i+1:]
	}
	return full
}
