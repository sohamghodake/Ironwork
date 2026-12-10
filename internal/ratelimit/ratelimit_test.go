package ratelimit_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/sohamghodake/ironwork/internal/ratelimit"
)

func TestBurstThenRefill(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	l := ratelimit.New(1, 3) // 3 at once, then one per second
	l.SetClock(func() time.Time { return now })

	for i := 0; i < 3; i++ {
		ok, _ := l.Allow("1.2.3.4")
		assert.True(t, ok, "burst token %d", i)
	}
	ok, wait := l.Allow("1.2.3.4")
	assert.False(t, ok)
	assert.Equal(t, time.Second, wait)

	ok, _ = l.Allow("5.6.7.8")
	assert.True(t, ok, "keys are independent")

	now = now.Add(time.Second)
	ok, _ = l.Allow("1.2.3.4")
	assert.True(t, ok, "refilled")
}

func TestDeniedRequestsDoNotDrainTheBucket(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	l := ratelimit.New(0.5, 1)
	l.SetClock(func() time.Time { return now })

	ok, _ := l.Allow("k")
	assert.True(t, ok)
	for i := 0; i < 10; i++ {
		ok, _ = l.Allow("k") // hammering while empty must not push refill out
		assert.False(t, ok)
	}
	now = now.Add(2 * time.Second)
	ok, _ = l.Allow("k")
	assert.True(t, ok)
}
