package gatewayhttp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/sohamghodake/ironwork/internal/auth"
	"github.com/sohamghodake/ironwork/internal/chaosclient"
	"github.com/sohamghodake/ironwork/internal/executor"
	"github.com/sohamghodake/ironwork/internal/leaderclient"
	"github.com/sohamghodake/ironwork/internal/ratelimit"
)

// ChaosInjector reaches ChaosService on named instances.
type ChaosInjector interface {
	// Kind reports chaosclient.KindScheduler, KindWorker, or "" (unknown).
	Kind(name string) string
	Crash(ctx context.Context, name, reason string) error
	Partition(ctx context.Context, name string, seconds uint32, reason string) error
}

// UIConfig is what the console needs to know about the deployment.
type UIConfig struct {
	// ChaosEnabled says the services run with ChaosService on, so the
	// console shows its fault-injection controls.
	ChaosEnabled bool
	// Links maps tool name (grafana, jaeger, prometheus) -> URL.
	Links map[string]string
}

// DemoConfig is the public self-serve mode.
type DemoConfig struct {
	Enabled bool
	// IssueToken mints a visitor token. Required when Enabled.
	IssueToken func(subject string, scopes []string, ttl time.Duration) (string, error)
	// TrustProxy takes the client IP from X-Forwarded-For.
	TrustProxy bool
}

const (
	// visitorTokenTTL bounds a demo visitor's token.
	visitorTokenTTL = 2 * time.Hour
	// chaosCooldown is the cluster-wide pause between injected faults, so
	// the cluster always gets to recover before the next one.
	chaosCooldown = 10 * time.Second
	// chaosTimeout bounds the guard checks plus the fault RPC.
	chaosTimeout = 5 * time.Second
	maxPartition = 60
)

// visitorScopes is what a demo visitor may do: run and inspect jobs, and
// inject faults (behind the guard rails).
var visitorScopes = []string{auth.ScopeJobsRead, auth.ScopeJobsWrite, auth.ScopeClusterAdmin}

type limitClass int

const (
	limitRead limitClass = iota
	limitWrite
	limitToken
	limitChaos
)

// limiters are the per-client-IP buckets used in demo mode.
type limiters struct {
	read, write, token, chaos *ratelimit.Limiter
}

func newLimiters() *limiters {
	return &limiters{
		read:  ratelimit.New(15, 60),    // polling dashboards
		write: ratelimit.New(2, 60),     // job submissions and cancels (a render is 36)
		token: ratelimit.New(1.0/60, 5), // visitor tokens
		chaos: ratelimit.New(1.0/20, 3), // injected faults
	}
}

func (l *limiters) of(c limitClass) *ratelimit.Limiter {
	switch c {
	case limitWrite:
		return l.write
	case limitToken:
		return l.token
	case limitChaos:
		return l.chaos
	default:
		return l.read
	}
}

// limit rate-limits a route by client IP in demo mode; a no-op otherwise.
func (d Deps) limit(class limitClass) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if d.limits == nil {
			return next
		}
		lim := d.limits.of(class)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if ok, wait := lim.Allow(clientIP(r, d.Demo.TrustProxy)); !ok {
				secs := max(1, int(math.Ceil(wait.Seconds())))
				w.Header().Set("Retry-After", strconv.Itoa(secs))
				writeError(w, http.StatusTooManyRequests,
					fmt.Sprintf("rate limited: this is a shared public demo, try again in %ds", secs))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// clientIP is the caller's address: the last X-Forwarded-For hop when a
// trusted proxy fronts the gateway (the proxy appends the address it saw),
// otherwise the TCP peer.
func clientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			parts := strings.Split(xff, ",")
			if ip := strings.TrimSpace(parts[len(parts)-1]); ip != "" {
				return ip
			}
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// minDemoSecretLen is the shortest JWT key accepted on a public deployment.
const minDemoSecretLen = 32

// CheckDemoSecret refuses JWT keys that are fine on a laptop but not on the
// internet: short ones, and the dev-only fallback from docker-compose.yml
// (anyone who has read the repo could mint tokens with it).
func CheckDemoSecret(secret string) error {
	const hint = "set IRONWORK_JWT_SECRET, e.g. to the output of `openssl rand -hex 32`"
	if strings.Contains(secret, "dev-only") {
		return fmt.Errorf("demo mode refuses the dev-only JWT secret: %s", hint)
	}
	if len(secret) < minDemoSecretLen {
		return fmt.Errorf("demo mode needs a JWT secret of at least %d bytes: %s", minDemoSecretLen, hint)
	}
	return nil
}

// handleConfig tells the console what this deployment offers.
func (d Deps) handleConfig(w http.ResponseWriter, _ *http.Request) {
	links := d.UI.Links
	if links == nil {
		links = map[string]string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"demo_mode":     d.Demo.Enabled,
		"chaos_enabled": d.UI.ChaosEnabled && d.Chaos != nil,
		"links":         links,
		"job_types":     executor.Kinds(),
	})
}

// handleDemoToken mints a short-lived visitor token (demo mode only).
func (d Deps) handleDemoToken(w http.ResponseWriter, r *http.Request) {
	if !d.Demo.Enabled || d.Demo.IssueToken == nil {
		writeError(w, http.StatusNotFound, "demo mode is off: mint a token with `make token`")
		return
	}
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		writeError(w, http.StatusInternalServerError, "entropy unavailable")
		return
	}
	subject := "visitor-" + hex.EncodeToString(b[:])
	tok, err := d.Demo.IssueToken(subject, visitorScopes, visitorTokenTTL)
	if err != nil {
		d.Log.Error().Err(err).Msg("issue visitor token")
		writeError(w, http.StatusInternalServerError, "could not issue token")
		return
	}
	d.Log.Info().Str("subject", subject).Str("ip", clientIP(r, d.Demo.TrustProxy)).Msg("visitor token issued")
	writeJSON(w, http.StatusOK, map[string]any{
		"token":      tok,
		"subject":    subject,
		"scopes":     visitorScopes,
		"expires_at": time.Now().Add(visitorTokenTTL).UTC(),
	})
}

type chaosAction string

const (
	chaosCrash     chaosAction = "crash"
	chaosPartition chaosAction = "partition"
)

// chaosGate enforces the cluster-wide cooldown between faults.
type chaosGate struct {
	mu   sync.Mutex
	last time.Time
}

// reserve claims the next fault slot, or reports how long until one opens.
func (g *chaosGate) reserve(now time.Time) (time.Duration, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if wait := chaosCooldown - now.Sub(g.last); !g.last.IsZero() && wait > 0 {
		return wait, false
	}
	g.last = now
	return 0, true
}

func (g *chaosGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.last = time.Time{}
}

// handleChaos injects a fault after checking the cluster can absorb it.
func (d Deps) handleChaos(action chaosAction) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if d.Chaos == nil || !d.UI.ChaosEnabled {
			writeError(w, http.StatusForbidden, "fault injection is disabled on this cluster (IRONWORK_CHAOS_ENABLED)")
			return
		}
		var body struct {
			Target  string `json:"target"`
			Seconds uint32 `json:"seconds"`
		}
		r.Body = http.MaxBytesReader(w, r.Body, 4096)
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
			return
		}
		if action == chaosPartition && (body.Seconds < 1 || body.Seconds > maxPartition) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("seconds must be between 1 and %d", maxPartition))
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), chaosTimeout)
		defer cancel()
		nodes := d.Raft.RaftStatus(ctx)

		target := body.Target
		if target == "leader" {
			if target = majorityLeader(nodes); target == "" {
				writeError(w, http.StatusConflict, "no Raft leader right now (an election is in progress) — try again in a moment")
				return
			}
		}
		kind := d.Chaos.Kind(target)
		if kind == "" {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("unknown target %q", body.Target))
			return
		}
		if err := chaosPrecheck(action, kind, target, nodes); err != nil {
			writeError(w, http.StatusConflict, err.Error())
			return
		}
		if wait, ok := d.gate.reserve(time.Now()); !ok {
			secs := int(wait.Seconds()) + 1
			w.Header().Set("Retry-After", strconv.Itoa(secs))
			writeError(w, http.StatusTooManyRequests,
				fmt.Sprintf("the cluster is still recovering from the last fault — next one allowed in %ds", secs))
			return
		}

		who := "an operator"
		if c, ok := auth.FromContext(r.Context()); ok {
			who = c.Subject
		}
		reason := "requested by " + who + " via the gateway"
		var err error
		var msg string
		switch action {
		case chaosCrash:
			err = d.Chaos.Crash(ctx, target, reason)
			msg = crashMessage(kind, target)
		case chaosPartition:
			err = d.Chaos.Partition(ctx, target, body.Seconds, reason)
			msg = fmt.Sprintf("%s is cut off from the control plane for %ds: heartbeats stop, so after ~8s the leader presumes it dead and re-places its jobs; its own attempts are fenced off when they next check their lease.", target, body.Seconds)
		}
		if err != nil {
			d.gate.release()
			code := http.StatusBadGateway
			if st := status.Code(err); st == codes.PermissionDenied {
				code = http.StatusForbidden
			} else if st == codes.InvalidArgument || st == codes.Unimplemented {
				code = http.StatusBadRequest
			}
			writeError(w, code, status.Convert(err).Message())
			return
		}
		d.Log.Warn().Str("action", string(action)).Str("target", target).Str("by", who).Msg("fault injected")
		writeJSON(w, http.StatusAccepted, map[string]any{
			"action": action, "target": target, "kind": kind, "message": msg,
		})
	}
}

func crashMessage(kind, target string) string {
	if kind == chaosclient.KindScheduler {
		return target + " was killed without a graceful shutdown. If it led, the survivors elect a new leader within ~2s and the gateway reroutes; Docker restarts it and it rejoins as a follower."
	}
	return target + " was killed mid-flight. Docker restarts it within seconds; on boot it hands its orphaned attempts back to the queue (if it stayed down, the leader's reaper would after 8s), and they finish elsewhere."
}

// chaosPrecheck refuses faults the cluster could not recover from by
// itself: losing Raft quorum, or losing the last live worker.
func chaosPrecheck(action chaosAction, kind, target string, nodes []leaderclient.NodeStatus) error {
	if kind == chaosclient.KindScheduler {
		if action != chaosCrash {
			return fmt.Errorf("only workers can be partitioned")
		}
		for _, n := range nodes {
			if !n.Reachable {
				return fmt.Errorf("refusing: %s is already down — crashing another scheduler would cost the Raft group its quorum; try again once all three are back", n.Name)
			}
		}
		if majorityLeader(nodes) == "" {
			return fmt.Errorf("refusing: an election is in progress — try again in a moment")
		}
		return nil
	}

	var view []leaderclient.WorkerView
	for _, n := range nodes {
		if n.Reachable && len(n.Workers) > 0 {
			view = n.Workers
			break
		}
	}
	targetAlive, othersAlive := false, 0
	for _, w := range view {
		switch {
		case w.Instance == target:
			targetAlive = w.Alive
		case w.Alive:
			othersAlive++
		}
	}
	if !targetAlive {
		return fmt.Errorf("refusing: %s is not live right now (already down or partitioned) — give it a few seconds", target)
	}
	if othersAlive == 0 {
		return fmt.Errorf("refusing: %s is the last live worker — nothing would be left to run jobs", target)
	}
	return nil
}

// majorityLeader is the leader id a majority of reachable schedulers agree
// on, or "".
func majorityLeader(nodes []leaderclient.NodeStatus) string {
	votes := map[string]int{}
	for _, n := range nodes {
		if n.Reachable && n.LeaderID != "" {
			votes[n.LeaderID]++
		}
	}
	for id, count := range votes {
		if count > len(nodes)/2 {
			return id
		}
	}
	return ""
}
