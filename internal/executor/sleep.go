package executor

import (
	"context"
	"errors"
	"fmt"
	"time"
)

const (
	defaultSleep     = time.Second
	maxSleep         = 60 * time.Second
	maxFailAttempts  = 10
	sleepProgressTic = 100 * time.Millisecond
)

// sleepTask is the original Phase 1 stub: wait, then succeed or fail on
// request. It exercises the control plane without consuming CPU, which is
// what the resilience benchmarks want, and it is the failure-injection probe:
// fail makes every attempt fail (exhausting the retry budget), fail_attempts
// makes only the first N attempts fail — a flaky job that succeeds on retry.
type sleepTask struct {
	Type         string `json:"type,omitempty"`
	DurationMS   int    `json:"duration_ms"` // default 1000, max 60000
	Fail         bool   `json:"fail"`
	FailAttempts int    `json:"fail_attempts"` // 0..10
}

func parseSleep(raw []byte) (Task, error) {
	var t sleepTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.DurationMS < 0 {
		return nil, errors.New("duration_ms must be >= 0")
	}
	if time.Duration(t.DurationMS)*time.Millisecond > maxSleep {
		return nil, fmt.Errorf("duration_ms must be <= %d", maxSleep.Milliseconds())
	}
	if t.FailAttempts < 0 || t.FailAttempts > maxFailAttempts {
		return nil, fmt.Errorf("fail_attempts must be between 0 and %d", maxFailAttempts)
	}
	return &t, nil
}

func (*sleepTask) Kind() string { return KindSleep }

func (t *sleepTask) Run(ctx context.Context, rt Runtime) (any, error) {
	d := defaultSleep
	if t.DurationMS > 0 {
		d = time.Duration(t.DurationMS) * time.Millisecond
	}
	start := time.Now()
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	tick := time.NewTicker(sleepProgressTic)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
			rt.Progress(float64(time.Since(start)) / float64(d))
		case <-deadline.C:
			done = true
		}
	}
	if t.Fail {
		return nil, errors.New("job requested failure")
	}
	if rt.Attempt() <= t.FailAttempts {
		return nil, fmt.Errorf("simulated transient failure (attempt %d; the first %d attempts fail)",
			rt.Attempt(), t.FailAttempts)
	}
	rt.Progress(1)
	return map[string]int64{"slept_ms": d.Milliseconds()}, nil
}
