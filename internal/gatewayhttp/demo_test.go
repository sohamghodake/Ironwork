package gatewayhttp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	ironworkv1 "github.com/sohamghodake/ironwork/gen/ironwork/v1"
	"github.com/sohamghodake/ironwork/internal/auth"
	"github.com/sohamghodake/ironwork/internal/chaosclient"
	"github.com/sohamghodake/ironwork/internal/gatewayhttp"
	"github.com/sohamghodake/ironwork/internal/leaderclient"
)

func TestCreateJobPassesExecutionPolicy(t *testing.T) {
	job := protoJob(ironworkv1.JobStatus_JOB_STATUS_PENDING)
	job.Kind, job.Priority, job.MaxAttempts, job.TimeoutMs = "hash", 0, 5, 9000
	jobs := &fakeJobsClient{submitResp: &ironworkv1.SubmitJobResponse{Job: job}}
	h := newRouter(&fakeHealthClient{}, jobs)

	rec, body := doJSON(t, h, http.MethodPost, "/jobs",
		`{"name":"pow","payload":{"type":"hash"},"priority":0,"max_attempts":5,"timeout_ms":9000}`)
	require.Equal(t, http.StatusCreated, rec.Code)

	require.NotNil(t, jobs.lastSubmit.Priority, "an explicit priority 0 must reach the scheduler")
	assert.Equal(t, uint32(0), *jobs.lastSubmit.Priority)
	assert.Equal(t, uint32(5), jobs.lastSubmit.MaxAttempts)
	assert.Equal(t, uint32(9000), jobs.lastSubmit.TimeoutMs)
	assert.Equal(t, "hash", body["type"])
	assert.Equal(t, float64(5), body["max_attempts"])

	_, _ = doJSON(t, h, http.MethodPost, "/jobs", `{"name":"x"}`)
	assert.Nil(t, jobs.lastSubmit.Priority, "an omitted priority means the default")
}

func TestCancelEventsAndStatsRoutes(t *testing.T) {
	cancelled := protoJob(ironworkv1.JobStatus_JOB_STATUS_CANCELLED)
	jobs := &fakeJobsClient{
		cancelResp: &ironworkv1.CancelJobResponse{Job: cancelled},
		eventsResp: &ironworkv1.ListJobEventsResponse{Events: []*ironworkv1.JobEvent{
			{Id: 1, At: timestamppb.Now(), Source: "scheduler-1", Kind: "submitted", Message: "accepted"},
			{Id: 2, At: timestamppb.Now(), Attempt: 1, Source: "worker-2", Kind: "started", Message: "go"},
		}},
		statsResp: &ironworkv1.GetJobStatsResponse{Running: 3, Succeeded: 99, FinishedLastMinute: 12, MeanRunMs: 640},
	}
	h := newRouter(&fakeHealthClient{}, jobs)

	rec, body := doJSON(t, h, http.MethodPost, "/jobs/"+testJobID+"/cancel", "")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "cancelled", body["status"])
	assert.Equal(t, testJobID, jobs.lastCancel.Id)

	jobs.cancelErr = status.Error(codes.Aborted, "job has already finished")
	rec, _ = doJSON(t, h, http.MethodPost, "/jobs/"+testJobID+"/cancel", "")
	assert.Equal(t, http.StatusConflict, rec.Code)

	rec, _ = doJSON(t, h, http.MethodPost, "/jobs/nope/cancel", "")
	assert.Equal(t, http.StatusBadRequest, rec.Code)

	rec, body = doJSON(t, h, http.MethodGet, "/jobs/"+testJobID+"/events", "")
	require.Equal(t, http.StatusOK, rec.Code)
	events := body["events"].([]any)
	require.Len(t, events, 2)
	assert.Equal(t, "worker-2", events[1].(map[string]any)["source"])
	assert.Equal(t, float64(1), events[1].(map[string]any)["attempt"])

	rec, body = doJSON(t, h, http.MethodGet, "/stats", "")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, float64(3), body["running"])
	assert.Equal(t, float64(12), body["finished_last_minute"])
}

func TestCancelRecordsTheCaller(t *testing.T) {
	v, err := auth.NewVerifier(authSecret, "ironwork", "ironwork-api")
	require.NoError(t, err)
	jobs := &fakeJobsClient{cancelResp: &ironworkv1.CancelJobResponse{Job: protoJob(ironworkv1.JobStatus_JOB_STATUS_CANCELLED)}}
	h := gatewayhttp.NewRouter(gatewayhttp.Deps{Jobs: jobs, Auth: v, Log: zerolog.Nop()})

	assert.Equal(t, http.StatusOK, send(h, http.MethodPost, "/jobs/"+testJobID+"/cancel", bearer(t, auth.ScopeJobsWrite), ""))
	assert.Equal(t, "alice", jobs.lastCancel.RequestedBy)
}

// --- config and demo mode ---

func demoRouter(t *testing.T, raft *fakeRaft, chaos *fakeChaos) http.Handler {
	t.Helper()
	v, err := auth.NewVerifier(authSecret, "ironwork", "ironwork-api")
	require.NoError(t, err)
	deps := gatewayhttp.Deps{
		Jobs: &fakeJobsClient{listResp: &ironworkv1.ListJobsResponse{}},
		Raft: raft,
		Auth: v,
		UI:   gatewayhttp.UIConfig{ChaosEnabled: true, Links: map[string]string{"grafana": "/grafana/"}},
		Demo: gatewayhttp.DemoConfig{
			Enabled:    true,
			TrustProxy: true,
			IssueToken: func(sub string, scopes []string, ttl time.Duration) (string, error) {
				return auth.Issue(authSecret, "ironwork", "ironwork-api", sub, scopes, ttl, time.Now())
			},
		},
		Log: zerolog.Nop(),
	}
	if chaos != nil {
		deps.Chaos = chaos
	}
	return gatewayhttp.NewRouter(deps)
}

func TestConfigDescribesTheDeployment(t *testing.T) {
	h := demoRouter(t, &fakeRaft{}, &fakeChaos{})
	rec, body := doJSON(t, h, http.MethodGet, "/api/config", "")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, true, body["demo_mode"])
	assert.Equal(t, true, body["chaos_enabled"])
	assert.Equal(t, map[string]any{"grafana": "/grafana/"}, body["links"])
	assert.Contains(t, body["job_types"], "mandelbrot")

	h = newRouter(&fakeHealthClient{}, &fakeJobsClient{})
	_, body = doJSON(t, h, http.MethodGet, "/api/config", "")
	assert.Equal(t, false, body["demo_mode"])
	assert.Equal(t, false, body["chaos_enabled"], "no injector, no chaos controls")
}

func TestDemoTokenIsScopedAndUsable(t *testing.T) {
	h := demoRouter(t, &fakeRaft{}, nil)
	rec, body := doJSON(t, h, http.MethodPost, "/demo/token", "")
	require.Equal(t, http.StatusOK, rec.Code)
	tok := body["token"].(string)
	assert.True(t, strings.HasPrefix(body["subject"].(string), "visitor-"))

	v, err := auth.NewVerifier(authSecret, "ironwork", "ironwork-api")
	require.NoError(t, err)
	claims, err := v.Verify(tok)
	require.NoError(t, err)
	assert.True(t, claims.HasScope(auth.ScopeJobsWrite))
	assert.WithinDuration(t, time.Now().Add(2*time.Hour), claims.ExpiresAt.Time, time.Minute)

	assert.Equal(t, http.StatusOK, send(h, http.MethodGet, "/jobs", "Bearer "+tok, ""))
}

func TestDemoTokenIsOffOutsideDemoMode(t *testing.T) {
	h := newRouter(&fakeHealthClient{}, &fakeJobsClient{})
	rec, _ := doJSON(t, h, http.MethodPost, "/demo/token", "")
	assert.Equal(t, http.StatusNotFound, rec.Code)
}

func TestDemoModeRateLimitsByClientIP(t *testing.T) {
	h := demoRouter(t, &fakeRaft{}, nil)
	from := func(ip string) int {
		req := httptest.NewRequest(http.MethodPost, "/demo/token", nil)
		req.Header.Set("X-Forwarded-For", "203.0.113.9, "+ip) // the proxy appended the real peer
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code == http.StatusTooManyRequests {
			assert.NotEmpty(t, rec.Header().Get("Retry-After"))
		}
		return rec.Code
	}
	for i := 0; i < 5; i++ {
		require.Equal(t, http.StatusOK, from("198.51.100.7"), "burst %d", i)
	}
	assert.Equal(t, http.StatusTooManyRequests, from("198.51.100.7"))
	assert.Equal(t, http.StatusOK, from("198.51.100.8"), "another visitor is unaffected")
}

// --- chaos ---

type fakeChaos struct {
	crashed     []string
	partitioned []string
	err         error
}

func (f *fakeChaos) Kind(name string) string {
	switch {
	case strings.HasPrefix(name, "scheduler-"):
		return chaosclient.KindScheduler
	case strings.HasPrefix(name, "worker-"):
		return chaosclient.KindWorker
	}
	return ""
}

func (f *fakeChaos) Crash(_ context.Context, name, _ string) error {
	if f.err != nil {
		return f.err
	}
	f.crashed = append(f.crashed, name)
	return nil
}

func (f *fakeChaos) Partition(_ context.Context, name string, seconds uint32, _ string) error {
	if f.err != nil {
		return f.err
	}
	f.partitioned = append(f.partitioned, name)
	return nil
}

func healthyCluster() *fakeRaft {
	workers := []leaderclient.WorkerView{
		{Instance: "worker-1", Alive: true, Capacity: 2},
		{Instance: "worker-2", Alive: true, Capacity: 2},
	}
	return &fakeRaft{nodes: []leaderclient.NodeStatus{
		{Name: "scheduler-1", Reachable: true, State: "Follower", LeaderID: "scheduler-2", Workers: workers},
		{Name: "scheduler-2", Reachable: true, State: "Leader", LeaderID: "scheduler-2", Workers: workers},
		{Name: "scheduler-3", Reachable: true, State: "Follower", LeaderID: "scheduler-2", Workers: workers},
	}}
}

func chaosCall(t *testing.T, h http.Handler, path, body string) (int, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Authorization", bearer(t, auth.ScopeClusterAdmin))
	req.RemoteAddr = "192.0.2.1:5555"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	out := map[string]any{}
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestCrashLeaderResolvesTheLeader(t *testing.T) {
	ch := &fakeChaos{}
	h := demoRouter(t, healthyCluster(), ch)

	code, body := chaosCall(t, h, "/chaos/crash", `{"target":"leader"}`)
	require.Equal(t, http.StatusAccepted, code, body)
	assert.Equal(t, []string{"scheduler-2"}, ch.crashed)
	assert.Equal(t, "scheduler-2", body["target"])
	assert.Contains(t, body["message"], "new leader")
}

func TestChaosCooldownSpacesFaults(t *testing.T) {
	ch := &fakeChaos{}
	h := demoRouter(t, healthyCluster(), ch)

	code, _ := chaosCall(t, h, "/chaos/crash", `{"target":"worker-1"}`)
	require.Equal(t, http.StatusAccepted, code)
	code, body := chaosCall(t, h, "/chaos/partition", `{"target":"worker-2","seconds":10}`)
	assert.Equal(t, http.StatusTooManyRequests, code)
	assert.Contains(t, body["error"], "still recovering")
	assert.Empty(t, ch.partitioned)
}

func TestChaosRefusesToBreakQuorum(t *testing.T) {
	raft := healthyCluster()
	raft.nodes[2] = leaderclient.NodeStatus{Name: "scheduler-3", Reachable: false}
	ch := &fakeChaos{}
	h := demoRouter(t, raft, ch)

	code, body := chaosCall(t, h, "/chaos/crash", `{"target":"scheduler-1"}`)
	assert.Equal(t, http.StatusConflict, code)
	assert.Contains(t, body["error"], "quorum")
	assert.Empty(t, ch.crashed)
}

func TestChaosRefusesToKillTheLastWorker(t *testing.T) {
	raft := healthyCluster()
	for i := range raft.nodes {
		raft.nodes[i].Workers = []leaderclient.WorkerView{
			{Instance: "worker-1", Alive: true},
			{Instance: "worker-2", Alive: false},
		}
	}
	ch := &fakeChaos{}
	h := demoRouter(t, raft, ch)

	code, body := chaosCall(t, h, "/chaos/crash", `{"target":"worker-1"}`)
	assert.Equal(t, http.StatusConflict, code)
	assert.Contains(t, body["error"], "last live worker")

	code, body = chaosCall(t, h, "/chaos/partition", `{"target":"worker-2","seconds":10}`)
	assert.Equal(t, http.StatusConflict, code)
	assert.Contains(t, body["error"], "not live")
	assert.Empty(t, ch.crashed)
	assert.Empty(t, ch.partitioned)
}

func TestChaosValidatesTargetsAndBounds(t *testing.T) {
	ch := &fakeChaos{}
	h := demoRouter(t, healthyCluster(), ch)

	code, _ := chaosCall(t, h, "/chaos/crash", `{"target":"postgres-primary"}`)
	assert.Equal(t, http.StatusBadRequest, code)
	code, _ = chaosCall(t, h, "/chaos/partition", `{"target":"worker-1","seconds":0}`)
	assert.Equal(t, http.StatusBadRequest, code)
	code, body := chaosCall(t, h, "/chaos/partition", `{"target":"scheduler-1","seconds":5}`)
	assert.Equal(t, http.StatusConflict, code)
	assert.Contains(t, body["error"], "only workers")
}

func TestChaosDisabledServiceIsForbiddenAndFreesTheSlot(t *testing.T) {
	ch := &fakeChaos{err: status.Error(codes.PermissionDenied, "chaos is disabled on worker-1")}
	h := demoRouter(t, healthyCluster(), ch)

	code, _ := chaosCall(t, h, "/chaos/crash", `{"target":"worker-1"}`)
	assert.Equal(t, http.StatusForbidden, code)

	ch.err = nil
	code, _ = chaosCall(t, h, "/chaos/crash", `{"target":"worker-1"}`)
	assert.Equal(t, http.StatusAccepted, code, "a refused fault does not start the cooldown")
}

func TestChaosOffWithoutInjector(t *testing.T) {
	h := demoRouter(t, healthyCluster(), nil)
	code, _ := chaosCall(t, h, "/chaos/crash", `{"target":"worker-1"}`)
	assert.Equal(t, http.StatusForbidden, code)
}

func TestCheckDemoSecret(t *testing.T) {
	require.Error(t, gatewayhttp.CheckDemoSecret("ironwork-dev-only-secret-change-me-in-prod"), "the published dev fallback")
	require.Error(t, gatewayhttp.CheckDemoSecret("short"))
	require.NoError(t, gatewayhttp.CheckDemoSecret(strings.Repeat("ab", 32)))
}
