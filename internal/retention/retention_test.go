package retention_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"

	"github.com/sohamghodake/ironwork/internal/retention"
)

type fakeStore struct {
	mu      sync.Mutex
	cutoffs []time.Time
}

func (f *fakeStore) DeleteFinishedBefore(_ context.Context, cutoff time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cutoffs = append(f.cutoffs, cutoff)
	return 1, nil
}

func (f *fakeStore) calls() []time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]time.Time(nil), f.cutoffs...)
}

type leader bool

func (l leader) IsLeader() bool { return bool(l) }

func TestSweepDeletesOlderThanRetention(t *testing.T) {
	st := &fakeStore{}
	ctx, cancel := context.WithCancel(context.Background())
	go retention.Run(ctx, st, leader(true), time.Hour, 5*time.Millisecond, zerolog.Nop())
	assert.Eventually(t, func() bool { return len(st.calls()) >= 2 }, time.Second, time.Millisecond)
	cancel()

	cutoff := st.calls()[0]
	assert.WithinDuration(t, time.Now().Add(-time.Hour), cutoff, time.Second)
}

func TestSweepIsLeaderOnlyAndOptional(t *testing.T) {
	st := &fakeStore{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	go retention.Run(ctx, st, leader(false), time.Hour, 5*time.Millisecond, zerolog.Nop())
	retention.Run(ctx, st, leader(true), 0, 5*time.Millisecond, zerolog.Nop()) // disabled: returns at once
	<-ctx.Done()
	assert.Empty(t, st.calls())
}
