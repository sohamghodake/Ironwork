// Package app wires configuration, logging, TLS, and process lifecycle for
// Ironwork server binaries.
package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/grpc"

	"github.com/sohamghodake/ironwork/internal/config"
	"github.com/sohamghodake/ironwork/internal/logging"
	"github.com/sohamghodake/ironwork/internal/metrics"
	"github.com/sohamghodake/ironwork/internal/tracing"
)

// MustLoad loads config for the component and builds its logger, exiting the
// process on error.
func MustLoad(component string) (*config.Config, zerolog.Logger) {
	cfg, err := config.Load(component)
	if err != nil {
		fallback := logging.New(component, component, "info")
		fallback.Fatal().Err(err).Msg("load config")
	}
	return cfg, logging.New(cfg.Component, cfg.Instance, cfg.LogLevel)
}

// InitTracing installs the global OpenTelemetry tracer provider for this
// component and returns a shutdown to defer. Tracing failures degrade to a
// no-op rather than stopping the service.
func InitTracing(cfg *config.Config, log zerolog.Logger) func() {
	shutdown, err := tracing.Init(context.Background(), cfg.Component, cfg.OTLPEndpoint, log)
	if err != nil {
		log.Error().Err(err).Msg("init tracing (continuing without traces)")
		return func() {}
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdown(ctx)
	}
}

// StartMetricsServer runs the Prometheus /metrics endpoint on addr in the
// background. gRPC-only services call this; the gateway serves /metrics on its
// own HTTP router instead.
func StartMetricsServer(addr string, log zerolog.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Info().Str("addr", addr).Msg("metrics server listening")
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error().Err(err).Msg("metrics server")
		}
	}()
}

// ServeGRPC listens on addr and serves srv until SIGINT/SIGTERM, then stops
// gracefully.
func ServeGRPC(srv *grpc.Server, addr string, log zerolog.Logger) {
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal().Err(err).Str("addr", addr).Msg("listen")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		log.Info().Msg("shutting down")
		srv.GracefulStop()
	}()

	log.Info().Str("addr", addr).Msg("gRPC server listening")
	if err := srv.Serve(lis); err != nil {
		log.Fatal().Err(err).Msg("serve")
	}
	log.Info().Msg("shutdown complete")
}
