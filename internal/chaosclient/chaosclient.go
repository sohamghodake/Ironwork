// Package chaosclient is the gateway's handle on every scheduler's and
// worker's ChaosService, addressed by instance name.
package chaosclient

import (
	"context"
	"crypto/tls"
	"fmt"

	"google.golang.org/grpc"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/grpcx"
)

// Target kinds.
const (
	KindScheduler = "scheduler"
	KindWorker    = "worker"
)

type target struct {
	kind   string
	client ironworkv1.ChaosServiceClient
	close  func() error
}

// Client reaches ChaosService on named instances.
type Client struct {
	targets map[string]target
}

// New dials (lazily) every scheduler and worker; maps are instance name ->
// gRPC address.
func New(schedulers, workers map[string]string, tlsCfg *tls.Config) (*Client, error) {
	c := &Client{targets: map[string]target{}}
	opts := grpcx.DialOptions(tlsCfg)
	for kind, set := range map[string]map[string]string{KindScheduler: schedulers, KindWorker: workers} {
		for name, addr := range set {
			conn, err := grpc.NewClient(addr, opts...)
			if err != nil {
				c.Close()
				return nil, fmt.Errorf("chaosclient: client for %s: %w", name, err)
			}
			c.targets[name] = target{kind: kind, client: ironworkv1.NewChaosServiceClient(conn), close: conn.Close}
		}
	}
	return c, nil
}

// Kind reports whether name is a scheduler or a worker ("" if unknown).
func (c *Client) Kind(name string) string { return c.targets[name].kind }

// Crash asks the instance to die abruptly.
func (c *Client) Crash(ctx context.Context, name, reason string) error {
	t, ok := c.targets[name]
	if !ok {
		return fmt.Errorf("unknown instance %q", name)
	}
	_, err := t.client.Crash(ctx, &ironworkv1.CrashRequest{Reason: reason})
	return err
}

// Partition cuts the worker off from the control plane for seconds.
func (c *Client) Partition(ctx context.Context, name string, seconds uint32, reason string) error {
	t, ok := c.targets[name]
	if !ok {
		return fmt.Errorf("unknown instance %q", name)
	}
	_, err := t.client.Partition(ctx, &ironworkv1.PartitionRequest{Seconds: seconds, Reason: reason})
	return err
}

// Close tears down every connection.
func (c *Client) Close() {
	for _, t := range c.targets {
		if t.close != nil {
			_ = t.close()
		}
	}
}
