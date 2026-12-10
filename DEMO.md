# Ironwork live demo

The gateway serves a **live console** at `/`: a page that drives the real
cluster. Visitors run guided scenarios, submit their own jobs, crash
schedulers and workers, and watch every job's timeline as it happens. This
guide covers what a visitor sees, and how to put it on the internet with one
command.

## A three-minute tour (for whoever opens the link)

1. **Distributed render.** One Mandelbrot image becomes 36 tile jobs. Tiles
   are outlined in the color of the worker rendering them, and the narrator
   reports the speedup and how many tiles each worker took. Click any tile to
   open its job.
2. **Crash a worker mid-render.** Run the render again and hit *crash* on a
   worker in the right-hand column. Its in-flight tiles go back on the queue
   (when the worker restarts it re-enqueues its own orphaned attempts) and
   finish elsewhere, marked `try 2`. The image still stitches seamlessly.
3. **Kill the Raft leader.** The survivors elect a new leader in about a
   second, and jobs submitted during the election are still accepted: the
   gateway retries until it finds the new leader.
4. **Network partition.** A worker is cut off for 20s and keeps computing. The
   leader presumes it dead after 8s and re-places its jobs. When the zombie
   attempts next write progress, their attempt number (the fencing token) is
   stale, so they are dropped. No job ever completes twice.
5. **Retries, priorities, timeouts, cancellation.** Each has a scenario. Open
   a job to see its timeline: who placed it, when each attempt started, why
   it failed, how long the backoff was, and who cancelled it.

Everything the page does goes through the public REST API. **+ New job**
shows the equivalent `curl` command.

## What is real

| Concern | How it works |
|---|---|
| Work | `mandelbrot` (renders PNG tiles), `hash` (SHA-256 proof of work), `primes` (sieve), `wordcount`, `http_fetch` (SSRF-guarded), `sleep` (deterministic test job) |
| Queue | Postgres transactional outbox, drained by the Raft leader by priority, then age |
| Retries | per-job `max_attempts`, exponential backoff with jitter (1s, 2s, 4s… capped at 30s) stored as the outbox row's `available_at`; permanent errors (bad input, HTTP 4xx, blocked address) fail at once |
| Timeouts | per-attempt `timeout_ms` (100ms–5m); an overrun is a retryable failure |
| Cancellation | the leader records it in Postgres, then interrupts the worker over gRPC; an unreachable worker loses the attempt at its next lease check |
| Fencing | every worker write is guarded by `status = 'running' AND attempts = n`; a superseded attempt's writes are rejected and the attempt stops |
| Failure detection | 2s heartbeats, 8s dead-TTL, leader-only reaper; a restarted worker hands back its own orphaned attempts at boot |
| Timelines | `job_events`: submitted, queued, dispatched, started, log, retry, succeeded, failed, cancelled, reclaimed, fenced |

## Guard rails for a public deployment

- **Self-serve tokens.** `POST /demo/token` mints a 2-hour visitor JWT
  (`jobs:read jobs:write cluster:admin`). The gateway refuses to start in demo
  mode with a short or dev-only secret.
- **Per-IP rate limits** on every route (reads 15/s, writes 2/s with a burst of
  60, tokens 1/min, faults 1 per 20s), keyed on the client IP that Caddy
  reports.
- **Fault injection that the cluster can always absorb:** a cluster-wide 10s
  cooldown between faults; scheduler crashes are refused unless all three are
  up and a leader exists (quorum is never at risk); a worker crash or
  partition is refused for the last live worker; partitions last 1–60s.
- **Bounded resources:** a CPU cap per worker container (`WORKER_CPUS`), so
  CPU-heavy jobs never starve Raft; finished jobs and their timelines are
  deleted after `JOB_RETENTION` (6h); container logs, Jaeger's in-memory
  traces and Prometheus retention are all capped.
- **Minimal surface:** only Caddy listens publicly (80/443). Postgres,
  Prometheus and the services' gRPC ports stay on the compose network.
  Grafana is read-only (anonymous Viewer, no login form, no basic auth).
  Jaeger is read-only by nature. `/metrics` is not exposed.
- **SSRF guard:** `http_fetch` refuses private, loopback, link-local
  (including `169.254.169.254`) and CGNAT addresses at dial time, so
  redirects and DNS rebinding cannot reach them either.

## Deploy it

You need a Linux VM with a public IP. Recommended: **4 vCPU / 8 GB RAM**. The
minimum is 2 vCPU / 4 GB, with `WORKER_CPUS=0.5`. It runs about 15
containers. Any VPS provider works, and so does an ARM machine (every image is
multi-arch).

1. **Open ports 80 and 443** (TCP; also UDP 443 for HTTP/3) in the provider's
   firewall.
2. **Point a hostname at the VM.** Use an A record on a domain you own. If you
   have no domain, use free wildcard DNS: for IP `203.0.113.10`, the name
   `203-0-113-10.sslip.io` already resolves to it.
3. **Install Docker** (Engine with the compose plugin, v2.24 or newer), plus
   `git`, `make` and `openssl`.
4. **Configure and start:**

   ```sh
   git clone https://github.com/sohamghodake/Ironwork.git ironwork && cd ironwork
   cp deploy/demo/.env.example deploy/demo/.env
   # edit deploy/demo/.env: set DEMO_SITE, and paste fresh values from
   #   openssl rand -hex 32   (IRONWORK_JWT_SECRET)
   #   openssl rand -hex 16   (GRAFANA_ADMIN_PASSWORD)
   make demo
   ```

   The first boot builds the images (a few minutes on a small VM). Caddy then
   obtains a Let's Encrypt certificate, and the console is live at
   `https://$DEMO_SITE/`. `make certs` runs as part of `make demo`. It uses
   `mkcert` when installed and falls back to `openssl`, so nothing else is
   needed on the server.

### Operating it

```sh
make demo-logs                     # follow all logs
make demo                          # after `git pull`: rebuild and roll forward
make demo-down                     # stop (data volumes are kept)
```

To start from an empty database, run `make demo-down`, then
`docker volume rm ironwork_pg-primary-data`, then `make demo`.

The demo overlay is [`docker-compose.demo.yml`](docker-compose.demo.yml)
layered on the dev [`docker-compose.yml`](docker-compose.yml). The proxy
config is [`deploy/demo/Caddyfile`](deploy/demo/Caddyfile).

## Running the console locally

```sh
make dev        # boot the cluster
make console    # prints http://localhost:8080/#token=… with an 8h admin token
```

The dev cluster runs with fault injection on and demo mode off. The console
reads the token from the URL fragment, stores it, and removes it from the
address bar. A link like `/#job=<id>` opens one job's timeline directly; the
job panel's **Copy link** button makes one.
