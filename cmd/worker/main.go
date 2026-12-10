// Command worker executes placed jobs under a hard concurrency cap
// (ExecuteJob rejects with ResourceExhausted at capacity — backpressure) and
// heartbeats its liveness and load to every scheduler so the leader can
// steer placement and detect crashes (Phase 4). It owns every job status
// transition in Postgres after acceptance, runs each payload's typed handler
// (internal/executor) with retries, timeouts, progress and cancellation, and
// persists the result on the job (Phase 8). On boot it re-enqueues any
// attempts its previous incarnation was running when it died.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"google.golang.org/grpc"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/app"
	"github.com/sohamghodake/ironwork/internal/chaos"
	"github.com/sohamghodake/ironwork/internal/executor"
	"github.com/sohamghodake/ironwork/internal/grpcx"
	"github.com/sohamghodake/ironwork/internal/healthsvc"
	"github.com/sohamghodake/ironwork/internal/heartbeat"
	"github.com/sohamghodake/ironwork/internal/metrics"
	"github.com/sohamghodake/ironwork/internal/statereport"
	"github.com/sohamghodake/ironwork/internal/store"
	"github.com/sohamghodake/ironwork/internal/tlsutil"
	"github.com/sohamghodake/ironwork/internal/workersvc"
)

const drainTimeout = 30 * time.Second

// orphanReason explains a boot-time reclaim on the job's timeline.
const orphanReason = "re-enqueued: %s restarted, so the attempt its previous incarnation was running is orphaned"

func main() {
	cfg, log := app.MustLoad("worker")
	defer app.InitTracing(cfg, log)()
	app.StartMetricsServer(cfg.MetricsAddr, log)

	serverTLS, err := tlsutil.Server(cfg.TLS)
	if err != nil {
		log.Fatal().Err(err).Msg("build server TLS")
	}
	clientTLS, err := tlsutil.Client(cfg.TLS)
	if err != nil {
		log.Fatal().Err(err).Msg("build client TLS")
	}

	pool, err := pgxpool.New(context.Background(), cfg.DBDSN)
	if err != nil {
		log.Fatal().Err(err).Msg("create db pool")
	}
	defer pool.Close()

	// Outcome reports feed this worker's designated statemanager replica.
	reporter, err := statereport.New(cfg.StatemanagerAddr, clientTLS, log)
	if err != nil {
		log.Fatal().Err(err).Msg("build statemanager reporter")
	}
	defer reporter.Close()

	executor.Configure(executor.Options{AllowPrivateNetworks: cfg.FetchAllowPrivate})

	st := store.New(pool)
	svc := workersvc.New(cfg.Instance, st, cfg.Capacity, reporter, log)

	// Instance names are unique and a fresh process runs nothing, so any job
	// still assigned to this name is left over from a previous incarnation
	// that crashed. Hand those back to the queue before serving: waiting for
	// the reaper would not work if we restart faster than the dead-TTL.
	reclaimOrphans(st, cfg.Instance, log)

	hb, err := heartbeat.New(heartbeat.Config{
		Instance:   cfg.Instance,
		Capacity:   svc.Capacity(),
		Inflight:   svc.Inflight,
		Paused:     svc.Partitioned,
		Schedulers: cfg.Schedulers,
		TLS:        clientTLS,
	}, log)
	if err != nil {
		log.Fatal().Err(err).Msg("build heartbeat loop")
	}
	defer hb.Close()
	hbCtx, hbCancel := context.WithCancel(context.Background())
	defer hbCancel()
	go hb.Run(hbCtx)

	srv := grpc.NewServer(grpcx.ServerOptions(serverTLS, cfg.Component)...)
	ironworkv1.RegisterWorkerServiceServer(srv, svc)
	ironworkv1.RegisterHealthServiceServer(srv, healthsvc.New(cfg.Component, cfg.Instance))
	ironworkv1.RegisterChaosServiceServer(srv, chaos.New(cfg.Instance, cfg.ChaosEnabled, svc.Partition, log))

	// Publish this worker's load for Prometheus.
	metrics.WorkerCapacity.WithLabelValues(cfg.Instance).Set(float64(svc.Capacity()))
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				metrics.WorkerInflight.WithLabelValues(cfg.Instance).Set(float64(svc.Inflight()))
			}
		}
	}()

	log.Info().Int("capacity", svc.Capacity()).Int("schedulers", len(cfg.Schedulers)).
		Bool("chaos", cfg.ChaosEnabled).Bool("fetch_allow_private", cfg.FetchAllowPrivate).Msg("worker starting")
	app.ServeGRPC(srv, cfg.GRPCAddr, log)

	// ServeGRPC returns after GracefulStop: no new RPCs, but accepted jobs may
	// still be executing.
	svc.Drain(drainTimeout)
}

// reclaimOrphans re-enqueues jobs a previous incarnation of this worker left
// scheduled or running, retrying while the database comes up.
func reclaimOrphans(st *store.Store, instance string, log zerolog.Logger) {
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		jobs, err := st.ReclaimJobs(ctx, instance, instance, fmt.Sprintf(orphanReason, instance))
		cancel()
		if err == nil {
			if len(jobs) > 0 {
				log.Warn().Int("jobs", len(jobs)).Msg("re-enqueued attempts orphaned by a previous crash")
			}
			return
		}
		if attempt == 10 || errors.Is(err, context.Canceled) {
			log.Error().Err(err).Msg("reclaim orphaned attempts (giving up; the reaper will cover them)")
			return
		}
		time.Sleep(time.Second)
	}
}
