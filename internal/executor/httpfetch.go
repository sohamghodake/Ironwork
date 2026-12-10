package executor

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	defaultFetchTimeout = 10 * time.Second
	maxFetchTimeout     = 60 * time.Second
	maxFetchBody        = 1 << 20 // bytes digested; longer bodies are cut and flagged
	maxFetchRedirects   = 5
)

// Options configures process-wide executor behaviour.
type Options struct {
	// AllowPrivateNetworks lets http_fetch connect to loopback, private,
	// link-local and other non-public addresses. Off by default so a job
	// cannot be used to probe the cluster's own network (SSRF); the local
	// dev cluster turns it on so jobs can fetch from sibling services.
	AllowPrivateNetworks bool
}

// fetchClient is shared so connections are reused across jobs; Configure
// swaps it.
var fetchClient atomic.Pointer[http.Client]

func init() { Configure(Options{}) }

// Configure applies process-wide options. Call once at startup.
func Configure(o Options) {
	fetchClient.Store(newFetchClient(o.AllowPrivateNetworks))
}

// errBlockedAddress is returned (wrapped) when http_fetch refuses to dial.
var errBlockedAddress = errors.New("destination is not a public address")

// newFetchClient builds the http_fetch client. The address check runs in the
// dialer's Control hook — after DNS resolution, on the exact IP being
// connected to — so DNS rebinding and redirects to internal hosts are caught
// too, not just the literal URL.
func newFetchClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{
		Timeout: 5 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			if allowPrivate {
				return nil
			}
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return fmt.Errorf("%w: %s", errBlockedAddress, address)
			}
			if !isPublic(ap.Addr()) {
				return fmt.Errorf("%w: %s", errBlockedAddress, ap.Addr())
			}
			return nil
		},
	}
	return &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           dialer.DialContext,
			MaxIdleConns:          16,
			IdleConnTimeout:       30 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
		},
		CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) >= maxFetchRedirects {
				return fmt.Errorf("stopped after %d redirects", maxFetchRedirects)
			}
			return nil
		},
	}
}

// cgnat is the shared address space (RFC 6598), not covered by IsPrivate.
var cgnat = netip.MustParsePrefix("100.64.0.0/10")

func isPublic(a netip.Addr) bool {
	a = a.Unmap()
	return a.IsValid() && a.IsGlobalUnicast() && !a.IsPrivate() && !cgnat.Contains(a)
}

// httpFetchTask is the I/O-bound workload: GET a URL, stream the body through
// SHA-256 (never buffering it), and report status, size and digest. The slot
// it occupies waits on the network, not the CPU.
type httpFetchTask struct {
	Type      string `json:"type,omitempty"`
	URL       string `json:"url"`
	TimeoutMS int    `json:"timeout_ms"` // default 10000, max 60000
}

type httpFetchResult struct {
	URL         string `json:"url"`
	Status      int    `json:"status"`
	ContentType string `json:"content_type,omitempty"`
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	Truncated   bool   `json:"truncated"`
	ElapsedMS   int64  `json:"elapsed_ms"`
}

func parseHTTPFetch(raw []byte) (Task, error) {
	var t httpFetchTask
	if err := decodeStrict(raw, &t); err != nil {
		return nil, err
	}
	if t.URL == "" {
		return nil, errors.New("url is required")
	}
	u, err := url.Parse(t.URL)
	if err != nil {
		return nil, fmt.Errorf("url: %w", err)
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("url must be absolute http:// or https://")
	}
	if t.TimeoutMS < 0 || time.Duration(t.TimeoutMS)*time.Millisecond > maxFetchTimeout {
		return nil, fmt.Errorf("timeout_ms must be between 0 and %d", maxFetchTimeout.Milliseconds())
	}
	return &t, nil
}

func (*httpFetchTask) Kind() string { return KindHTTPFetch }

func (t *httpFetchTask) Run(ctx context.Context, rt Runtime) (any, error) {
	timeout := defaultFetchTimeout
	if t.TimeoutMS > 0 {
		timeout = time.Duration(t.TimeoutMS) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, t.URL, nil)
	if err != nil {
		return nil, Permanent(err)
	}
	req.Header.Set("User-Agent", "ironwork-worker")
	resp, err := fetchClient.Load().Do(req)
	if err != nil {
		if errors.Is(err, errBlockedAddress) {
			return nil, Permanent(err)
		}
		return nil, err // network trouble is worth retrying
	}
	defer func() { _ = resp.Body.Close() }()
	rt.Logf("HTTP %d from %s after %s", resp.StatusCode, t.URL, time.Since(start).Round(time.Millisecond))

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		err := fmt.Errorf("GET %s: HTTP %d", t.URL, resp.StatusCode)
		// 4xx is the request's fault and will not change on retry — except
		// timeouts and rate limiting, which are the server's way of saying
		// "later".
		if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
			resp.StatusCode != http.StatusRequestTimeout && resp.StatusCode != http.StatusTooManyRequests {
			return nil, Permanent(err)
		}
		return nil, err
	}

	h := sha256.New()
	expect := resp.ContentLength
	if expect <= 0 || expect > maxFetchBody {
		expect = maxFetchBody
	}
	body := &progressReader{r: io.LimitReader(resp.Body, maxFetchBody), total: expect, rt: rt}
	n, err := io.Copy(h, body)
	if err != nil {
		return nil, fmt.Errorf("read body: %w", err)
	}
	// One more byte tells whether the body exceeded the cap.
	var probe [1]byte
	m, _ := resp.Body.Read(probe[:])

	rt.Progress(1)
	return httpFetchResult{
		URL:         t.URL,
		Status:      resp.StatusCode,
		ContentType: resp.Header.Get("Content-Type"),
		Bytes:       n,
		SHA256:      hex.EncodeToString(h.Sum(nil)),
		Truncated:   m > 0,
		ElapsedMS:   time.Since(start).Milliseconds(),
	}, nil
}

// progressReader reports bytes read against the expected total.
type progressReader struct {
	r     io.Reader
	n     int64
	total int64
	rt    Runtime
}

func (p *progressReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	p.n += int64(n)
	p.rt.Progress(float64(p.n) / float64(p.total))
	return n, err
}
