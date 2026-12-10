package executor_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"image/png"
	"math/bits"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/sohamghodake/ironwork/internal/executor"
)

// httptest servers listen on loopback, which http_fetch refuses by default.
func TestMain(m *testing.M) {
	executor.Configure(executor.Options{AllowPrivateNetworks: true})
	os.Exit(m.Run())
}

// recorder is a Runtime that keeps what the task reported.
type recorder struct {
	mu       sync.Mutex
	attempt  int
	progress []float64
	logs     []string
}

func (r *recorder) Attempt() int {
	if r.attempt == 0 {
		return 1
	}
	return r.attempt
}

func (r *recorder) Progress(f float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.progress = append(r.progress, f)
}

func (r *recorder) Logf(format string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.logs = append(r.logs, fmt.Sprintf(format, args...))
}

func (r *recorder) last() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.progress) == 0 {
		return -1
	}
	return r.progress[len(r.progress)-1]
}

// roundTrip marshals a task result the way the worker persists it and decodes
// it back into a generic map for assertions.
func roundTrip(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	out := map[string]any{}
	require.NoError(t, json.Unmarshal(b, &out))
	return out
}

func run(t *testing.T, payload string) map[string]any {
	t.Helper()
	task, err := executor.Parse([]byte(payload))
	require.NoError(t, err)
	res, err := task.Run(context.Background(), executor.NopRuntime(1))
	require.NoError(t, err)
	return roundTrip(t, res)
}

func TestParseDefaultsToSleep(t *testing.T) {
	for _, raw := range []string{"", "{}", `{"duration_ms":10}`, `{"duration_ms":10,"fail":true}`} {
		task, err := executor.Parse([]byte(raw))
		require.NoError(t, err, raw)
		assert.Equal(t, executor.KindSleep, task.Kind(), raw)
	}
}

func TestParseRejectsBadPayloads(t *testing.T) {
	cases := map[string]string{
		`not json`:                                                  "invalid payload",
		`{} trailing`:                                               "invalid payload",
		`{"type":"teleport"}`:                                       `unknown type "teleport"`,
		`{"duration_ms":-1}`:                                        "duration_ms must be >= 0",
		`{"duration_ms":60001}`:                                     "duration_ms must be <=",
		`{"type":"sleep","durration_ms":5}`:                         `unknown field "durration_ms"`,
		`{"type":"hash","difficulty":29}`:                           "difficulty must be between",
		`{"type":"primes","limit":1}`:                               "limit must be between",
		`{"type":"wordcount"}`:                                      "text is required",
		`{"type":"wordcount","text":"a","top":51}`:                  "top must be between",
		`{"type":"http_fetch"}`:                                     "url is required",
		`{"type":"http_fetch","url":"ftp://x/y"}`:                   "http:// or https://",
		`{"type":"http_fetch","url":"localhost:8080"}`:              "http:// or https://",
		`{"type":"http_fetch","url":"http://x","timeout_ms":60001}`: "timeout_ms must be between",
		`{"fail_attempts":11}`:                                      "fail_attempts must be between",
		`{"type":"mandelbrot","x_min":1,"x_max":0}`:                 "x_min < x_max",
		`{"type":"mandelbrot","x_min":-9,"x_max":0}`:                "within [-4, 4]",
		`{"type":"mandelbrot","width":513}`:                         "width and height",
		`{"type":"mandelbrot","max_iter":5}`:                        "max_iter must be between",
	}
	for raw, want := range cases {
		_, err := executor.Parse([]byte(raw))
		require.Error(t, err, raw)
		assert.Contains(t, err.Error(), want, raw)
	}
}

func TestKindsAreSorted(t *testing.T) {
	assert.Equal(t, []string{"hash", "http_fetch", "mandelbrot", "primes", "sleep", "wordcount"}, executor.Kinds())
}

func TestSleepRunsAndHonoursFail(t *testing.T) {
	res := run(t, `{"duration_ms":10}`)
	assert.Equal(t, float64(10), res["slept_ms"])

	task, err := executor.Parse([]byte(`{"duration_ms":10,"fail":true}`))
	require.NoError(t, err)
	_, err = task.Run(context.Background(), executor.NopRuntime(1))
	assert.EqualError(t, err, "job requested failure")
	assert.False(t, executor.IsPermanent(err), "a requested failure is retryable")
}

func TestSleepFailAttemptsIsFlaky(t *testing.T) {
	task, err := executor.Parse([]byte(`{"duration_ms":1,"fail_attempts":2}`))
	require.NoError(t, err)
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := task.Run(context.Background(), executor.NopRuntime(attempt))
		require.Error(t, err, "attempt %d", attempt)
		assert.Contains(t, err.Error(), "simulated transient failure")
	}
	_, err = task.Run(context.Background(), executor.NopRuntime(3))
	assert.NoError(t, err, "the third attempt succeeds")
}

func TestSleepReportsProgress(t *testing.T) {
	task, err := executor.Parse([]byte(`{"duration_ms":350}`))
	require.NoError(t, err)
	rec := &recorder{}
	_, err = task.Run(context.Background(), rec)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, len(rec.progress), 3)
	assert.Equal(t, 1.0, rec.last())
}

func TestSleepStopsOnCancel(t *testing.T) {
	task, err := executor.Parse([]byte(`{"duration_ms":30000}`))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	start := time.Now()
	_, err = task.Run(ctx, executor.NopRuntime(1))
	assert.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(start), time.Second)
}

func leadingZeroBits(b []byte) int {
	n := 0
	for _, x := range b {
		if x != 0 {
			return n + bits.LeadingZeros8(x)
		}
		n += 8
	}
	return n
}

func TestHashFindsVerifiableNonce(t *testing.T) {
	task, err := executor.Parse([]byte(`{"type":"hash","data":"ironwork","difficulty":12}`))
	require.NoError(t, err)
	assert.Equal(t, executor.KindHash, task.Kind())

	rec := &recorder{}
	raw, err := task.Run(context.Background(), rec)
	require.NoError(t, err)
	res := roundTrip(t, raw)
	assert.Equal(t, 1.0, rec.last())
	require.Len(t, rec.logs, 2)
	assert.Contains(t, rec.logs[1], "found nonce")

	nonce := uint64(res["nonce"].(float64))
	assert.Equal(t, float64(nonce+1), res["iterations"])
	assert.Equal(t, float64(12), res["difficulty"])

	// The proof is checkable with one hash by anyone.
	sum := sha256.Sum256([]byte("ironwork:" + strconv.FormatUint(nonce, 10)))
	assert.Equal(t, hex.EncodeToString(sum[:]), res["hash"])
	assert.GreaterOrEqual(t, leadingZeroBits(sum[:]), 12)
}

func TestHashStopsOnCancel(t *testing.T) {
	task, err := executor.Parse([]byte(`{"type":"hash","data":"x","difficulty":28}`))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	rec := &recorder{}
	_, err = task.Run(ctx, rec)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.Greater(t, rec.last(), 0.0, "progress climbs while searching")
	assert.Less(t, rec.last(), 0.5)
}

func TestPrimesCountsCorrectly(t *testing.T) {
	res := run(t, `{"type":"primes","limit":100}`)
	assert.Equal(t, float64(25), res["count"])
	assert.Equal(t, float64(97), res["largest"])

	res = run(t, `{"type":"primes"}`) // default limit 1_000_000
	assert.Equal(t, float64(78498), res["count"])
	assert.Equal(t, float64(999983), res["largest"])
}

func TestWordCountRanksWords(t *testing.T) {
	res := run(t, `{"type":"wordcount","text":"The cat and the dog.\nThe end!","top":2}`)
	assert.Equal(t, float64(2), res["lines"])
	assert.Equal(t, float64(7), res["words"])
	assert.Equal(t, float64(29), res["chars"])
	assert.Equal(t, float64(5), res["unique"])

	top := res["top"].([]any)
	require.Len(t, top, 2)
	assert.Equal(t, map[string]any{"word": "the", "count": float64(3)}, top[0])
	assert.Equal(t, map[string]any{"word": "and", "count": float64(1)}, top[1], "ties break alphabetically")
}

func TestHTTPFetchDigestsBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "ironwork-worker", r.Header.Get("User-Agent"))
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("hello"))
	}))
	defer srv.Close()

	res := run(t, `{"type":"http_fetch","url":"`+srv.URL+`/doc"}`)
	assert.Equal(t, float64(200), res["status"])
	assert.Equal(t, float64(5), res["bytes"])
	assert.Equal(t, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824", res["sha256"])
	assert.Equal(t, "text/plain", res["content_type"])
	assert.Equal(t, false, res["truncated"])
}

func TestHTTPFetchTruncatesOversizedBody(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("a"), 2<<20))
	}))
	defer srv.Close()

	res := run(t, `{"type":"http_fetch","url":"`+srv.URL+`"}`)
	assert.Equal(t, float64(1<<20), res["bytes"])
	assert.Equal(t, true, res["truncated"])
}

func TestHTTPFetchNon2xxFailsJob(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	task, err := executor.Parse([]byte(`{"type":"http_fetch","url":"` + srv.URL + `"}`))
	require.NoError(t, err)
	_, err = task.Run(context.Background(), executor.NopRuntime(1))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HTTP 503")
	assert.False(t, executor.IsPermanent(err), "5xx is worth retrying")
}

func TestHTTPFetch4xxIsPermanent(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	defer srv.Close()

	task, err := executor.Parse([]byte(`{"type":"http_fetch","url":"` + srv.URL + `"}`))
	require.NoError(t, err)
	_, err = task.Run(context.Background(), executor.NopRuntime(1))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "HTTP 404")
	assert.True(t, executor.IsPermanent(err), "a 404 will not change on retry")
}

func TestHTTPFetchRefusesPrivateAddressesByDefault(t *testing.T) {
	executor.Configure(executor.Options{})
	t.Cleanup(func() { executor.Configure(executor.Options{AllowPrivateNetworks: true}) })

	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hits++ }))
	defer srv.Close()

	for _, target := range []string{srv.URL, "http://169.254.169.254/latest/meta-data/"} {
		task, err := executor.Parse([]byte(`{"type":"http_fetch","url":"` + target + `","timeout_ms":2000}`))
		require.NoError(t, err)
		_, err = task.Run(context.Background(), executor.NopRuntime(1))
		require.Error(t, err, target)
		assert.Contains(t, err.Error(), "not a public address", target)
		assert.True(t, executor.IsPermanent(err), target)
	}
	assert.Zero(t, hits, "the request never left the worker")
}

func TestMandelbrotRendersPNGTile(t *testing.T) {
	task, err := executor.Parse([]byte(`{"type":"mandelbrot","width":64,"height":48,"max_iter":200}`))
	require.NoError(t, err)
	assert.Equal(t, executor.KindMandelbrot, task.Kind())

	rec := &recorder{}
	raw, err := task.Run(context.Background(), rec)
	require.NoError(t, err)
	res := roundTrip(t, raw)
	assert.Equal(t, float64(64), res["width"])
	assert.Equal(t, float64(48), res["height"])
	assert.Greater(t, res["in_set_pixels"], float64(0), "the default view contains the set")
	assert.Equal(t, 1.0, rec.last())
	assert.Len(t, rec.progress, 48, "one progress report per row")

	uri := res["png"].(string)
	require.True(t, strings.HasPrefix(uri, "data:image/png;base64,"))
	pngBytes, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(uri, "data:image/png;base64,"))
	require.NoError(t, err)
	img, err := png.Decode(bytes.NewReader(pngBytes))
	require.NoError(t, err)
	assert.Equal(t, 64, img.Bounds().Dx())
	assert.Equal(t, 48, img.Bounds().Dy())
}

func TestMandelbrotTilesStitch(t *testing.T) {
	// The left half of a 2-pixel-wide render must equal a 1-pixel render of
	// the left half's region: color depends only on the pixel's own point.
	render := func(payload string) []byte {
		task, err := executor.Parse([]byte(payload))
		require.NoError(t, err)
		raw, err := task.Run(context.Background(), executor.NopRuntime(1))
		require.NoError(t, err)
		uri := roundTrip(t, raw)["png"].(string)
		b, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(uri, "data:image/png;base64,"))
		require.NoError(t, err)
		img, err := png.Decode(bytes.NewReader(b))
		require.NoError(t, err)
		r, g, bl, _ := img.At(0, 0).RGBA()
		return []byte{byte(r >> 8), byte(g >> 8), byte(bl >> 8)}
	}
	whole := render(`{"type":"mandelbrot","x_min":-0.8,"x_max":-0.7,"y_min":0.1,"y_max":0.15,"width":2,"height":1,"max_iter":300}`)
	tile := render(`{"type":"mandelbrot","x_min":-0.8,"x_max":-0.75,"y_min":0.1,"y_max":0.15,"width":1,"height":1,"max_iter":300}`)
	assert.Equal(t, whole, tile)
}

func TestMandelbrotStopsOnCancel(t *testing.T) {
	task, err := executor.Parse([]byte(`{"type":"mandelbrot","width":512,"height":512,"max_iter":20000,"x_min":-0.75,"x_max":-0.74,"y_min":0.1,"y_max":0.11}`))
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = task.Run(ctx, executor.NopRuntime(1))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(start), 2*time.Second)
}

func TestPermanentWrapping(t *testing.T) {
	assert.Nil(t, executor.Permanent(nil))
	base := fmt.Errorf("boom")
	err := fmt.Errorf("handler: %w", executor.Permanent(base))
	assert.True(t, executor.IsPermanent(err))
	assert.ErrorIs(t, err, base)
	assert.False(t, executor.IsPermanent(base))
}

func TestHTTPFetchHonoursTimeout(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done() // hang until the client gives up
	}))
	defer srv.Close()

	task, err := executor.Parse([]byte(`{"type":"http_fetch","url":"` + srv.URL + `","timeout_ms":50}`))
	require.NoError(t, err)
	_, err = task.Run(context.Background(), executor.NopRuntime(1))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}
