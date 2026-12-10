// Package chaos serves ChaosService: on-demand fault injection for the live
// demo. Crash kills the process the way an OOM kill or power loss would (no
// graceful drain, no leadership hand-off); the container restart policy
// brings it back. Partition (workers only) cuts the worker off from the
// control plane for a while. Disabled unless IRONWORK_CHAOS_ENABLED=true.
package chaos

import (
	"context"
	"os"
	"time"

	"github.com/rs/zerolog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
)

const (
	// crashDelay lets the RPC reply leave before the process dies.
	crashDelay = 150 * time.Millisecond
	// crashExitCode is distinctive in `docker compose ps` / logs.
	crashExitCode = 3
	maxPartitionS = 60
	minPartitionS = 1
)

// Server implements ChaosService for one process.
type Server struct {
	ironworkv1.UnimplementedChaosServiceServer

	instance  string
	enabled   bool
	partition func(time.Duration)
	exit      func(code int)
	log       zerolog.Logger
}

// New builds the chaos server. partition is nil on processes that cannot be
// partitioned (schedulers).
func New(instance string, enabled bool, partition func(time.Duration), log zerolog.Logger) *Server {
	return &Server{instance: instance, enabled: enabled, partition: partition, exit: os.Exit, log: log}
}

// SetExit replaces os.Exit (tests).
func (s *Server) SetExit(exit func(int)) { s.exit = exit }

func (s *Server) check() error {
	if !s.enabled {
		return status.Error(codes.PermissionDenied, "chaos is disabled on "+s.instance+" (IRONWORK_CHAOS_ENABLED)")
	}
	return nil
}

// Crash terminates the process shortly after replying.
func (s *Server) Crash(_ context.Context, req *ironworkv1.CrashRequest) (*ironworkv1.CrashResponse, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	s.log.Warn().Str("reason", req.Reason).Msg("CHAOS: crashing now (no graceful shutdown)")
	go func() {
		time.Sleep(crashDelay)
		s.exit(crashExitCode)
	}()
	return &ironworkv1.CrashResponse{Instance: s.instance}, nil
}

// Partition isolates the worker from the control plane for the requested
// number of seconds.
func (s *Server) Partition(_ context.Context, req *ironworkv1.PartitionRequest) (*ironworkv1.PartitionResponse, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	if s.partition == nil {
		return nil, status.Error(codes.Unimplemented, s.instance+" cannot be partitioned (workers only)")
	}
	if req.Seconds < minPartitionS || req.Seconds > maxPartitionS {
		return nil, status.Errorf(codes.InvalidArgument, "seconds must be between %d and %d", minPartitionS, maxPartitionS)
	}
	s.log.Warn().Str("reason", req.Reason).Uint32("seconds", req.Seconds).Msg("CHAOS: partition requested")
	s.partition(time.Duration(req.Seconds) * time.Second)
	return &ironworkv1.PartitionResponse{Instance: s.instance, Seconds: req.Seconds}, nil
}
