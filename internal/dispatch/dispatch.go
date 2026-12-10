// Package dispatch fans job executions out to workers over mTLS gRPC: it
// offers a job to the eligible workers in order (the heartbeat registry's
// candidates — live, non-full, most headroom first) and falls through to the
// next on rejection. It also forwards cancel requests to the worker running
// a job.
package dispatch

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/grpcx"
	"github.com/sohamghodake/ironwork/internal/store"
)

// perAttemptTimeout bounds one ExecuteJob ack; the worker executes async, so
// a healthy worker answers almost immediately.
const perAttemptTimeout = 3 * time.Second

// ErrNoCapacity means every eligible worker is full (or none is eligible):
// backpressure, not a fault. The job should wait in the queue, and the
// attempt does not count against its dispatch budget.
var ErrNoCapacity = errors.New("no worker capacity")

// executeClient is the slice of WorkerServiceClient dispatch needs.
type executeClient interface {
	ExecuteJob(ctx context.Context, in *ironworkv1.ExecuteJobRequest, opts ...grpc.CallOption) (*ironworkv1.ExecuteJobResponse, error)
	CancelExecution(ctx context.Context, in *ironworkv1.CancelExecutionRequest, opts ...grpc.CallOption) (*ironworkv1.CancelExecutionResponse, error)
}

type worker struct {
	name   string
	client executeClient
	close  func() error
}

// CandidateProvider names the workers currently eligible for placement, best
// candidate first (Phase 4: the heartbeat registry — live and non-full,
// most headroom first). A nil provider means every configured worker is
// eligible, tried round-robin.
type CandidateProvider func() []string

// Dispatcher places jobs on workers.
type Dispatcher struct {
	workers    []worker
	byName     map[string]worker
	candidates CandidateProvider
	next       atomic.Uint64
	log        zerolog.Logger
}

// New builds a dispatcher over the configured workers (instance name -> gRPC
// address) with the given client mTLS config.
func New(workers map[string]string, tlsCfg *tls.Config, candidates CandidateProvider, log zerolog.Logger) (*Dispatcher, error) {
	if len(workers) == 0 {
		return nil, fmt.Errorf("dispatch: no workers configured (IRONWORK_WORKERS)")
	}

	names := make([]string, 0, len(workers))
	for name := range workers {
		names = append(names, name)
	}
	sort.Strings(names)

	dialOpts := grpcx.DialOptions(tlsCfg)
	d := &Dispatcher{byName: map[string]worker{}, candidates: candidates, log: log}
	for _, name := range names {
		conn, err := grpc.NewClient(workers[name], dialOpts...)
		if err != nil {
			d.Close()
			return nil, fmt.Errorf("dispatch: client for %s: %w", name, err)
		}
		// Dial eagerly: otherwise the first dispatch after boot races the
		// connection handshake and can burn its whole attempt timeout.
		conn.Connect()
		w := worker{
			name:   name,
			client: ironworkv1.NewWorkerServiceClient(conn),
			close:  conn.Close,
		}
		d.workers = append(d.workers, w)
		d.byName[name] = w
	}
	return d, nil
}

// eligible returns the workers to offer the job to, in attempt order.
func (d *Dispatcher) eligible() []worker {
	if d.candidates == nil {
		start := d.next.Add(1) - 1
		out := make([]worker, len(d.workers))
		for i := range d.workers {
			out[i] = d.workers[(start+uint64(i))%uint64(len(d.workers))]
		}
		return out
	}
	out := []worker{}
	for _, name := range d.candidates() {
		if w, ok := d.byName[name]; ok {
			out = append(out, w)
		}
	}
	return out
}

// Dispatch offers the job to eligible workers in order and returns the
// instance name of the first that accepts. Rejections (including
// ResourceExhausted backpressure) fall through to the next candidate. When
// nothing accepted and every refusal was backpressure, the error wraps
// ErrNoCapacity.
func (d *Dispatcher) Dispatch(ctx context.Context, job *store.Job) (string, error) {
	workers := d.eligible()
	if len(workers) == 0 {
		return "", fmt.Errorf("dispatch: no available workers for job %s: %w", job.ID, ErrNoCapacity)
	}

	var lastErr error
	allFull := true
	for _, w := range workers {
		actx, cancel := context.WithTimeout(ctx, perAttemptTimeout)
		resp, err := w.client.ExecuteJob(actx, &ironworkv1.ExecuteJobRequest{
			JobId:       job.ID,
			Name:        job.Name,
			Payload:     job.Payload,
			MaxAttempts: uint32(job.MaxAttempts), //nolint:gosec // 1..10
			TimeoutMs:   uint32(job.TimeoutMS),   //nolint:gosec // bounded at submission
		})
		cancel()
		if err == nil {
			return resp.WorkerInstance, nil
		}
		lastErr = err
		if status.Code(err) == codes.ResourceExhausted {
			d.log.Debug().Str("worker", w.name).Str("job_id", job.ID).Msg("worker full")
			continue
		}
		allFull = false
		d.log.Warn().Err(err).Str("worker", w.name).Str("job_id", job.ID).Msg("worker rejected dispatch")
	}
	if allFull {
		return "", fmt.Errorf("dispatch: every worker is full for job %s: %w", job.ID, ErrNoCapacity)
	}
	return "", fmt.Errorf("dispatch: no worker accepted job %s: %w", job.ID, lastErr)
}

// CancelExecution asks the named worker to interrupt the job's running
// attempt and reports whether it was running there.
func (d *Dispatcher) CancelExecution(ctx context.Context, workerName, jobID string) (bool, error) {
	w, ok := d.byName[workerName]
	if !ok {
		return false, fmt.Errorf("dispatch: unknown worker %q", workerName)
	}
	cctx, cancel := context.WithTimeout(ctx, perAttemptTimeout)
	defer cancel()
	resp, err := w.client.CancelExecution(cctx, &ironworkv1.CancelExecutionRequest{JobId: jobID})
	if err != nil {
		return false, fmt.Errorf("dispatch: cancel on %s: %w", workerName, err)
	}
	return resp.Interrupted, nil
}

// Close tears down all worker connections.
func (d *Dispatcher) Close() {
	for _, w := range d.workers {
		if w.close != nil {
			_ = w.close()
		}
	}
}
