package chaos_test

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/chaos"
)

func TestDisabledRefusesEverything(t *testing.T) {
	s := chaos.New("worker-1", false, func(time.Duration) {}, zerolog.Nop())
	s.SetExit(func(int) { t.Fatal("must not exit") })

	_, err := s.Crash(context.Background(), &ironworkv1.CrashRequest{})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
	_, err = s.Partition(context.Background(), &ironworkv1.PartitionRequest{Seconds: 5})
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestCrashExitsAfterReplying(t *testing.T) {
	s := chaos.New("scheduler-2", true, nil, zerolog.Nop())
	exited := make(chan int, 1)
	s.SetExit(func(code int) { exited <- code })

	resp, err := s.Crash(context.Background(), &ironworkv1.CrashRequest{Reason: "demo"})
	require.NoError(t, err)
	assert.Equal(t, "scheduler-2", resp.Instance)
	select {
	case code := <-exited:
		assert.Equal(t, 3, code)
	case <-time.After(2 * time.Second):
		t.Fatal("process never exited")
	}
}

func TestPartitionWorkersOnly(t *testing.T) {
	sched := chaos.New("scheduler-1", true, nil, zerolog.Nop())
	_, err := sched.Partition(context.Background(), &ironworkv1.PartitionRequest{Seconds: 5})
	assert.Equal(t, codes.Unimplemented, status.Code(err))

	var got time.Duration
	worker := chaos.New("worker-1", true, func(d time.Duration) { got = d }, zerolog.Nop())
	_, err = worker.Partition(context.Background(), &ironworkv1.PartitionRequest{Seconds: 0})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
	_, err = worker.Partition(context.Background(), &ironworkv1.PartitionRequest{Seconds: 61})
	assert.Equal(t, codes.InvalidArgument, status.Code(err))

	resp, err := worker.Partition(context.Background(), &ironworkv1.PartitionRequest{Seconds: 15})
	require.NoError(t, err)
	assert.Equal(t, uint32(15), resp.Seconds)
	assert.Equal(t, 15*time.Second, got)
}
