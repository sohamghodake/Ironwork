// Package grpcx builds the gRPC server and client options shared across
// Ironwork: mutual TLS from the cluster CA, OpenTelemetry trace propagation
// (otelgrpc stats handlers), and — on the server — the Prometheus metrics
// interceptor. Routing every service through here keeps the observability and
// security wiring identical and in one place.
package grpcx

import (
	"crypto/tls"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"

	"github.com/sohamghodake/ironwork/internal/metrics"
)

// ServerOptions returns the gRPC server options for the named service:
// mTLS credentials, an OTEL stats handler (trace spans + context), and the
// Prometheus metrics interceptor.
func ServerOptions(tlsCfg *tls.Config, service string) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.Creds(credentials.NewTLS(tlsCfg)),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(metrics.UnaryServerInterceptor(service)),
	}
}

// DialOptions returns the gRPC client options: mTLS credentials plus the OTEL
// stats handler so outbound calls propagate trace context and join the
// caller's trace.
func DialOptions(tlsCfg *tls.Config) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	}
}
