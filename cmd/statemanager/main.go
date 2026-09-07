// Command statemanager runs one replica of the CRDT-backed statistics view:
// it ingests job outcome reports from its workers, push-pull gossips its
// state to peer replicas every second, and always converges with them — no
// consensus, no coordination, writable through partitions (Phase 5).
package main

import (
	"context"
	"time"

	"google.golang.org/grpc"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/app"
	"github.com/sohamghodake/ironwork/internal/grpcx"
	"github.com/sohamghodake/ironwork/internal/healthsvc"
	"github.com/sohamghodake/ironwork/internal/metrics"
	"github.com/sohamghodake/ironwork/internal/statesvc"
	"github.com/sohamghodake/ironwork/internal/tlsutil"
)

func main() {
	cfg, log := app.MustLoad("statemanager")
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

	svc := statesvc.New(cfg.Instance, log)

	gossipCtx, gossipCancel := context.WithCancel(context.Background())
	defer gossipCancel()
	go func() {
		if err := svc.RunGossip(gossipCtx, cfg.Statemanagers, clientTLS); err != nil {
			log.Fatal().Err(err).Msg("start gossip loop")
		}
	}()

	srv := grpc.NewServer(grpcx.ServerOptions(serverTLS, cfg.Component)...)
	ironworkv1.RegisterStateServiceServer(srv, svc)
	ironworkv1.RegisterHealthServiceServer(srv, healthsvc.New(cfg.Component, cfg.Instance))

	go sampleMetrics(gossipCtx, svc)

	log.Info().Int("peers", len(cfg.Statemanagers)-1).Msg("statemanager replica starting")
	app.ServeGRPC(srv, cfg.GRPCAddr, log)
}

// sampleMetrics publishes the CRDT's per-replica outcome shards so Prometheus
// can watch counts converge across replicas.
func sampleMetrics(ctx context.Context, svc *statesvc.Server) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			resp, err := svc.GetCRDTState(ctx, &ironworkv1.GetCRDTStateRequest{})
			if err != nil {
				continue
			}
			for status, counter := range resp.State.GetByStatus() {
				for replica, count := range counter.GetShards() {
					metrics.JobOutcomes.WithLabelValues(replica, status).Set(float64(count))
				}
			}
		}
	}
}
