// Package executor defines Ironwork's job payload contract and runs typed
// jobs on a worker.
//
// A payload is a JSON object whose "type" field selects a handler; the other
// fields are that handler's parameters, decoded strictly (unknown fields are
// rejected so a typo fails at submission rather than silently defaulting).
// Parse validates a payload without doing any work, which lets the scheduler
// reject bad input with InvalidArgument in SubmitJob while the worker
// re-parses and runs the identical bytes later.
//
// Every Task honours context cancellation (a timeout, a cancel request, or a
// lost lease all arrive that way), reports progress and log lines through
// the Runtime the worker hands it, and returns a JSON-serialisable result
// that the worker persists on the job row. Errors are retryable unless
// wrapped with Permanent: the worker retries a transient failure (a timeout,
// an HTTP 503) with backoff but fails a deterministic one (an HTTP 404)
// immediately.
//
// Supported types: sleep (the original Phase 1 stub, and the default when
// "type" is absent so earlier clients keep working), hash (CPU-bound
// proof-of-work search), primes (CPU- and memory-bound sieve), wordcount
// (text analytics), http_fetch (I/O-bound download + digest), and
// mandelbrot (renders an image tile — the distributed-render demo).
package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Task is a parsed, runnable job.
type Task interface {
	// Kind is the payload type name, used as a metrics label and in logs.
	Kind() string
	// Run performs the work and returns a JSON-serialisable result. It must
	// return promptly once ctx is done.
	Run(ctx context.Context, rt Runtime) (any, error)
}

// Runtime is the worker-side environment a task runs in.
type Runtime interface {
	// Attempt is the 1-based execution attempt number.
	Attempt() int
	// Progress records the fraction of the work done, 0..1. It is cheap to
	// call often: the worker samples the latest value and persists it
	// periodically.
	Progress(fraction float64)
	// Logf appends a line to the job's timeline. The worker caps how many
	// lines one attempt may write, so call it for milestones, not per item.
	Logf(format string, args ...any)
}

// Payload type names.
const (
	KindSleep      = "sleep"
	KindHash       = "hash"
	KindPrimes     = "primes"
	KindWordCount  = "wordcount"
	KindHTTPFetch  = "http_fetch"
	KindMandelbrot = "mandelbrot"
)

var parsers = map[string]func(raw []byte) (Task, error){
	KindSleep:      parseSleep,
	KindHash:       parseHash,
	KindPrimes:     parsePrimes,
	KindWordCount:  parseWordCount,
	KindHTTPFetch:  parseHTTPFetch,
	KindMandelbrot: parseMandelbrot,
}

// Kinds lists the supported payload types, sorted.
func Kinds() []string {
	out := make([]string, 0, len(parsers))
	for k := range parsers {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Parse decodes and validates a job payload. An empty payload, or one without
// a "type", is a sleep task — the Phase 1 contract — so existing clients keep
// working. Error messages are safe to return to API callers.
func Parse(raw []byte) (Task, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte(`{}`)
	}
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, fmt.Errorf("invalid payload: %w", err)
	}
	kind := head.Type
	if kind == "" {
		kind = KindSleep
	}
	parse, ok := parsers[kind]
	if !ok {
		return nil, fmt.Errorf("invalid payload: unknown type %q (supported: %s)", kind, strings.Join(Kinds(), ", "))
	}
	task, err := parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid payload: %s: %w", kind, err)
	}
	return task, nil
}

// decodeStrict unmarshals raw into v, rejecting unknown fields so a mistyped
// parameter fails loudly instead of silently taking its default.
func decodeStrict(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

// permanentError marks a failure that retrying cannot fix.
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as not worth retrying: the worker fails the job at once
// instead of spending its remaining attempts. nil stays nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err: err}
}

// IsPermanent reports whether err (or anything it wraps) was marked Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// NopRuntime is a Runtime that discards progress and logs; attempt is what
// Attempt reports. For callers that run a task outside a worker (tests,
// tooling).
func NopRuntime(attempt int) Runtime { return nopRuntime(attempt) }

type nopRuntime int

func (n nopRuntime) Attempt() int      { return int(n) }
func (nopRuntime) Progress(float64)    {}
func (nopRuntime) Logf(string, ...any) {}
