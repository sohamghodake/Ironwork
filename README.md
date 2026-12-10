# Ironwork

Distributed job scheduling and execution platform, built to demonstrate real
distributed-systems patterns end to end: Raft consensus, backpressure, CRDT
eventual consistency, transactional outbox, and full observability.

A **job** here is a unit of work placed and executed across worker nodes
(think Kubernetes scheduler or CI runner pool) — not cron time-scheduling.

> **Status: Phase 8 complete — real work, real scheduler semantics, and a
> live demo.** Workers execute typed jobs (Mandelbrot tiles, SHA-256 proof of
> work, prime sieves, word counts, SSRF-guarded HTTP fetches) under per-job
> **priority, retry budget with exponential backoff, and timeout**. Jobs can
> be **cancelled** mid-run, every step lands on a per-job **timeline**, and
> attempt numbers act as **fencing tokens** so a zombie worker can never
> finish a job twice. The gateway serves a **live console** at `/` with
> guided scenarios and fault injection (crash a scheduler or worker, partition
> a worker) behind guard rails, plus a one-command public HTTPS deployment.
> See [Job execution](#job-execution-phase-8) and [DEMO.md](DEMO.md).
> Earlier phases: observability (Prometheus, OpenTelemetry → Jaeger, Grafana),
> transactional outbox (`/outbox`), CRDT convergence (`/crdt`), Raft placement
> (`/raft`), backpressure + crash reassignment (`/workers`).

## Live console & public demo

```sh
make dev        # boot the cluster (3 schedulers, 3 workers, Postgres, observability)
make console    # prints http://localhost:8080/#token=… — open it
```

The console drives the real cluster through the REST API:

- **Scenarios with a narrator:** a 36-tile distributed render, retries with
  backoff, a priority queue, crashing a busy worker, a network partition with
  fencing, killing the Raft leader mid-traffic, cancellation, and timeouts.
- **Cluster controls:** each scheduler and worker has *crash* / *partition*
  buttons. The gateway refuses any fault that would cost the Raft quorum or
  the last live worker, and spaces faults 10s apart.
- **Live state:** Raft roles and terms, worker slots and heartbeats, the
  outbox queue, component health, and a jobs table with progress bars.
- **Job panel:** status, attempts, result (rendered PNGs, a `sha256sum`
  command that verifies a proof of work), and the full timeline. Shareable as
  `/#job=<id>`.

To put it on the internet, `make demo` layers
[`docker-compose.demo.yml`](docker-compose.demo.yml) on top. That adds Caddy
with automatic HTTPS, self-serve visitor tokens, per-IP rate limits, data
retention, CPU caps, and read-only Grafana/Jaeger under `/grafana` and
`/jaeger`. It needs a VM, a hostname and a three-line `.env`; see
**[DEMO.md](DEMO.md)**.

## Observability & UIs (Phase 7)

After `make dev`, everything below is live:

| URL | What |
|---|---|
| `localhost:8080/` | **Live console** — scenarios, fault injection, jobs, timelines (open via `make console`) |
| `localhost:8080/panel` | **Instrument panel** — compact mission control (consensus, workers, outbox, CRDT, health) |
| `localhost:8080/crdt` | CRDT convergence dashboard (Partition / Heal) |
| `localhost:3000` | **Grafana** — Ironwork Overview dashboard (anonymous admin) |
| `localhost:16686` | **Jaeger** — distributed traces across services |
| `localhost:9090` | **Prometheus** — raw metrics + query |

Metrics live on each service's `/metrics` (the gateway on `:8080/metrics`,
gRPC-only services on `:2112`); Prometheus scrapes all nine. Traces export via
OTLP to `jaeger:4317`; submit a job then open Jaeger and pick the `gateway`
service to see a trace hand off gateway → scheduler over mTLS gRPC. The shared
`internal/grpcx` helper wires mTLS + trace propagation + the metrics
interceptor into every gRPC server and client, so instrumentation is uniform.

## Measured results

Numbers measured against the running cluster (medians of repeated SIGKILL
trials). Reproducible via the harness in [`bench/`](bench/METRICS.md) — full
methodology and résumé-ready framing there.

| What | Result |
|---|---|
| Raft leader failover → job submission recovers | **1.8s** median (max 2.6s) |
| Requests kept during a failover | **98.8%** (gateway reroutes; 9 dropped / 732) |
| Worker-crash detection + job reassignment | **8.1s** median, **zero job loss** |
| CRDT reconvergence after partition heal | **0.22s** median, no lost updates |
| Outbox durability across a leader crash | **100%** (12/12 buffered jobs dispatched) |
| `POST /jobs` submission latency | **p50 3.9 ms · p99 8.7 ms** (n=200) |
| Test coverage | **59.6%** internal; core logic **80–100%** (CRDT 100%) |

> These are **control-plane resilience and latency** figures on a single-host
> compose cluster with `sleep` jobs (the CPU-free type) and 2 workers (the
> cluster has since grown to 3) — not
> raw throughput, which here would only time the sleep. `1.8s` failover and `8s`
> reassignment map directly to the tuned Raft election timeout and the 8s
> heartbeat dead-TTL.

## Quickstart

Prerequisites: Docker + Compose, Go 1.23+, [buf](https://buf.build),
[mkcert](https://github.com/FiloSottile/mkcert), golangci-lint, make.

```sh
make certs   # REQUIRED FIRST: all service-to-service gRPC is mutual TLS —
             # nothing connects without this material (mkcert, gitignored)
make dev     # build + boot the full cluster
curl -s localhost:8080/health

export TOKEN=$(make -s admin-token)   # bearer JWT for the job API (see Authentication)
```

Expected: HTTP 200 with every component `SERVING`:

```json
{
  "status": "SERVING",
  "checked_at": "…",
  "components": [
    {"name": "postgres-primary", "status": "SERVING"},
    {"name": "scheduler-1", "status": "SERVING"},
    {"name": "scheduler-2", "status": "SERVING"},
    {"name": "scheduler-3", "status": "SERVING"},
    {"name": "statemanager-1", "status": "SERVING"},
    {"name": "statemanager-2", "status": "SERVING"},
    {"name": "worker-1", "status": "SERVING"},
    {"name": "worker-2", "status": "SERVING"}
  ]
}
```

See the failure detection work: `docker compose stop worker-2` flips `/health`
to 503 with the failing component and reason; `docker compose start worker-2`
recovers it.

## Authentication

The REST gateway authenticates callers with **bearer JWTs** (HS256). Service-to-
service gRPC is separately secured with mutual TLS, so there are two layers:
JWT at the public edge, mTLS on every internal hop.

| Endpoint | Scope required |
|---|---|
| `POST /jobs` | `jobs:write` |
| `GET /jobs`, `GET /jobs/{id}` | `jobs:read` |
| `POST /crdt/partition`, `POST /crdt/heal` | `cluster:admin` |
| `/health`, `/metrics`, `/raft`, `/workers`, `/outbox`, `/crdt`, `/` | public (read-only views) |

Verification pins the algorithm to HS256 (so `alg: none` and algorithm-
confusion tokens are rejected) and requires a matching `iss` and `aud`, a
subject, and an unexpired `exp` (30s clock-skew leeway). A missing or invalid
token gets **401** with a `WWW-Authenticate: Bearer` challenge; a valid token
without the route's scope gets **403** `insufficient_scope`. The gateway logs
the token's subject on every submission, and **refuses to start** without a
secret of at least 32 bytes rather than serve an open API.

```sh
export TOKEN=$(make -s token)         # jobs:read jobs:write, valid 1h
export TOKEN=$(make -s admin-token)   # + cluster:admin (partition/heal)
make -s token SUB=alice SCOPE="jobs:read" TTL=15m   # custom claims

curl -s -X POST localhost:8080/jobs -d '{"name":"x"}'                 # 401
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"x"}'                                                   # 201
```

`make token` signs with `IRONWORK_JWT_SECRET`; compose and the Makefile share a
**dev-only** fallback so the demo works out of the box — export your own secret
for anything beyond local use. In production the tokens would come from an
identity provider holding the same key. The CRDT dashboard has a token field
for its Submit/Partition/Heal buttons (stored only in your browser).

## Job API (Phase 1)

```sh
# Submit: sleeps 3s on a worker, then succeeds
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"demo","payload":{"duration_ms":3000}}'
# → 201 {"id":"…","status":"scheduled","assigned_worker":"worker-1",…}

# Watch it run: pending → scheduled → running → succeeded
curl -s -H "Authorization: Bearer $TOKEN" localhost:8080/jobs/<id>

# List (filter: status=pending|scheduled|running|succeeded|failed)
curl -s -H "Authorization: Bearer $TOKEN" 'localhost:8080/jobs?status=running&limit=20'

# Ask for a failure to see the error path
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs -d '{"name":"doomed","payload":{"fail":true}}'
```

A payload without a `type` is a `sleep` job: `{"duration_ms": <0-60000>,
"fail": <bool>}`; an empty payload sleeps 1s and succeeds. The job types that
do real work are under [Job execution](#job-execution-phase-8). The flow:

```
POST /jobs
   └─ gateway (pure edge, no DB)
        └─ JobService.SubmitJob        (mTLS gRPC → whichever scheduler LEADS)
             │    followers reject FailedPrecondition; the gateway walks the
             │    set leader-first and caches whoever accepts
             └─ leader: BEGIN … INSERT job (pending) + INSERT outbox … COMMIT
                  └─ returns pending; wakes the relay          (Phase 6)
                       └─ relay (leader-only) drains the outbox:
                            ├─ WorkerService.ExecuteJob   (live, non-full worker)
                            │    └─ worker: UPDATE scheduled → ack
                            │         └─ async: running → typed handler → succeeded (+result) / failed
                            ├─ mark outbox row dispatched
                            └─ Raft log ← placement decision (replicates to 3 FSMs)
GET /jobs/{id}
   └─ gateway → JobService.GetJob → any scheduler reads Postgres
```

## Consensus (Phase 3)

Raft (hashicorp/raft) across scheduler-1/2/3: mTLS transport on :9444 under
the same cluster CA as service gRPC, durable boltdb log + snapshots in a
volume per instance. Postgres stays the store of record for jobs — the Raft
log carries *placement authority*: who leads, and the replicated history of
placement decisions.

**Watch an election live** (terminal 1):

```sh
watch -n1 "curl -s localhost:8080/raft | python3 -m json.tool"
```

Then (terminal 2) kill whoever `/raft` names as leader and submit jobs while
it happens:

```sh
docker compose stop scheduler-2       # if scheduler-2 is the leader
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs -d '{"name":"failover-proof"}'
docker compose start scheduler-2
```

What you'll see: the two survivors elect a new leader at term+1 within ~2s;
the POST succeeds (gateway logs `routing to new leader`); the restarted node
rejoins as a *follower* at the current term and its `applied_index` and
`recent_placements` converge with the others. Every node's
`recent_placements` list is identical — that's the replicated log applied on
all three FSMs. Raft state is durable: restart the whole cluster and the
term and placement history carry over.

## Backpressure & crash recovery (Phase 4)

Workers execute at most `IRONWORK_CAPACITY` jobs (2 in compose) and reject
overflow with `ResourceExhausted`; every 2s they heartbeat liveness and load
to **all** schedulers, so each registry stays warm across leader failovers.
The leader only offers jobs to live, non-full workers (most headroom first),
and a leader-only *reaper* sweep (2s) retries `pending` jobs and reclaims
in-flight jobs from workers whose heartbeats died (8s TTL) — bounded by 3
execution attempts and a 60s placement budget for never-executed jobs.

**See backpressure** — flood more work than the pool can hold:

```sh
for i in $(seq 9); do
  curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs -d '{"name":"flood","payload":{"duration_ms":6000}}' &
done; wait
curl -s localhost:8080/workers    # all 3 workers at 2/2, extras pending
# ...seconds later the queue drains as slots free up: all 9 succeeded
```

**See crash reassignment** — kill a worker mid-job:

```sh
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs -d '{"name":"victim","payload":{"duration_ms":30000}}'
docker compose kill worker-1      # SIGKILL, no graceful drain
watch -n1 "curl -s -H 'Authorization: Bearer $TOKEN' localhost:8080/jobs/<id>"
```

Timeline: ~8s of `running worker-1` (heartbeats aging), then the reaper logs
`worker presumed dead; reclaiming jobs` and the job reappears as
`running worker-2, attempts: 2`, finishing there. `GET /workers` shows
`worker-1: alive=false` until its heartbeats resume.

## CRDT convergence (Phase 5)

The two statemanager replicas keep an **eventually-consistent statistics view**
of job outcomes — Postgres stays the source of truth; the statemanager is the
coordination-free *view* that stays writable under partition and always merges.
It is built on two hand-rolled CRDTs (`internal/crdt`, zero deps):

- a **G-Counter** per status and per worker — each replica increments only its
  own shard, so concurrent writes never conflict and `Merge` is the pointwise
  maximum (`succeeded → {statemanager-1: 4, statemanager-2: 4}`, value 8);
- an **LWW map** of recent outcomes — newer timestamp wins, ties break on
  replica id so every replica agrees.

`Merge` is commutative, associative, and idempotent (proved as law tests in
`internal/crdt`), so replicas converge regardless of gossip order or
repetition. Each worker reports its outcomes to **its own** replica
(worker-1 → statemanager-1, worker-2 → statemanager-2), and the replicas
push-pull gossip every second.

**Run the whole demo from `localhost:8080/crdt`** (buttons: Submit 5 jobs,
Partition, Heal), or from the CLI:

```sh
curl -s localhost:8080/crdt/state        # both replicas identical → CONVERGED
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/crdt/partition   # gossip off on both replicas
for i in $(seq 6); do curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"split","payload":{"duration_ms":300}}' -o /dev/null; done
curl -s localhost:8080/crdt/state        # shards diverge → DIVERGED
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/crdt/heal        # gossip back on
curl -s localhost:8080/crdt/state        # one gossip round later → CONVERGED
```

What you'll see: while partitioned, statemanager-1 sees `{sm-1: 4, sm-2: 2}`
and statemanager-2 sees `{sm-1: 2, sm-2: 4}` — each advanced only its own
shard, neither can see the other. After heal, both snap to `{sm-1: 4, sm-2: 4}`
within one gossip round (pointwise-max merge), with **no increment lost** — the
CRDT total then equals the Postgres terminal count. Kill and restart a replica
and it rejoins empty, catching up to full state in a single push-pull exchange
(state transfer *is* a merge).

## Transactional outbox (Phase 6)

Dispatch never rides directly on the submit request. `SubmitJob` writes the
job **and** a dispatch command to the `outbox` table in **one transaction**
(`CreateJobWithOutbox`) and returns `pending`; a leader-only relay
(`internal/outbox`) reads pending commands and hands the jobs to workers,
marking each dispatched. This removes the dual-write hazard — there is no
window where a job is committed but its dispatch was lost, or dispatched but
not committed — and gives **at-least-once** delivery that survives a scheduler
crash (the relay reconciles a command whose job already moved past `pending`,
so re-delivery is safe). The crash reaper (Phase 4) now *produces* to the
outbox too: reclaiming a dead worker's jobs re-enqueues their commands in the
same transaction. Budgets: 3 execution attempts, 30 dispatch attempts.

**See the durability guarantee** — the intent to run a job outlives the
scheduler that accepted it:

```sh
docker compose stop worker-1 worker-2 worker-3 # nothing can dispatch
for i in $(seq 5); do curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"durable","payload":{"duration_ms":400}}' -o /dev/null; done
curl -s localhost:8080/outbox                  # {"pending":5, ...} — committed, undispatched

docker compose kill $(…leader from /raft…)     # SIGKILL the leader mid-backlog
docker compose start worker-1 worker-2 worker-3 # bring workers back
curl -s localhost:8080/outbox                  # the NEW leader's relay drains it to 0
curl -s -H "Authorization: Bearer $TOKEN" 'localhost:8080/jobs?limit=20'         # all five durable jobs succeeded
```

Every command committed before the crash is dispatched by a *different*
scheduler after it — `dispatched` climbs to the full count, `pending` returns
to 0, `failed` stays 0. Under normal load the relay is woken on submit, so
`pending` is usually 0 and dispatch latency is sub-tick.

## Job execution (Phase 8)

Workers run real work, not a timer. A payload's `type` selects the handler
(`internal/executor`), and every other field is validated **at submission**:
the scheduler rejects an unknown type, an unknown field or an out-of-range
parameter with `400`, instead of letting the job fail seconds later on a
worker. On success the handler's output is persisted on the job and returned
as `result` by `GET /jobs/{id}`. Every execution is timed into
`ironwork_worker_job_duration_seconds{type,outcome}`.

| `type` | Work | Parameters (default, max) | Result |
|---|---|---|---|
| `mandelbrot` | **CPU**: render a region of the Mandelbrot set to a PNG. Smooth coloring depends only on each pixel, so tiles rendered on different workers stitch seamlessly | `x_min…y_max` (whole set), `width`/`height` (128, 512), `max_iter` (500, 20000), `samples` (1, 4: supersampling) | `png` (data URI), `mean_iterations`, `in_set_pixels`, `elapsed_ms` |
| `hash` | **CPU**: proof of work. Finds the smallest nonce whose `sha256("<data>:<nonce>")` starts with *difficulty* zero bits; each extra bit doubles the work | `data`, `difficulty` (16, 28) | `nonce`, `hash`, `iterations`, `hashes_per_sec` |
| `primes` | **CPU + memory**: sieve of Eratosthenes up to `limit` | `limit` (1 000 000, 50 000 000) | `count`, `largest` |
| `wordcount` | **data processing**: count lines, words, chars and unique words, and rank the most frequent | `text`, `top` (5, 50) | `lines`, `words`, `chars`, `unique`, `top[]` |
| `http_fetch` | **I/O**: GET a public URL and stream the body through SHA-256 (first 1 MiB). Private, loopback, link-local and CGNAT addresses are refused at dial time, so redirects and DNS rebinding cannot reach them | `url`, `timeout_ms` (10000, 60000) | `status`, `bytes`, `sha256`, `content_type` |
| `sleep` (default) | wait, then succeed; the deterministic job the benchmarks use. `fail_attempts: n` fails the first *n* attempts, to exercise retries | `duration_ms` (1000, 60000), `fail`, `fail_attempts` (0, 10) | `slept_ms` |

### Execution policy

Each job carries its own policy, set at submission:

```sh
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs -d '{
  "name": "nightly-report",
  "payload": {"type": "hash", "data": "ironwork", "difficulty": 24},
  "priority": 8, "max_attempts": 4, "timeout_ms": 30000
}'
```

`priority` is 0–9 (default 5): the leader drains the outbox by priority, then
age. `max_attempts` is 1–10 (default 3), the retry budget. `timeout_ms` is
100ms–5m (default 2m), the deadline per attempt.

- **Retries.** A failed attempt is retried with exponential backoff (1s, 2s,
  4s… capped at 30s, with ±20% jitter) until the budget is spent. The delay
  is the outbox row's `available_at`, so the queue enforces it and a waiting
  retry survives crashes and failovers. The relay wakes exactly when the next
  backoff expires. **Permanent** errors (invalid input, HTTP 4xx, a blocked
  address) fail at once.
- **Timeouts.** Each attempt runs under its own deadline, and an overrun is a
  retryable failure.
- **Cancellation.** `POST /jobs/{id}/cancel` (409 if already finished). The
  leader records the cancellation in Postgres first, then interrupts the
  worker over gRPC. An unreachable worker loses the attempt at its next lease
  check.
- **Fencing.** The attempt number is a fencing token: every worker write
  (progress, result, retry) is guarded by
  `status = 'running' AND attempts = n`. A worker that was presumed dead,
  partitioned or superseded has its writes rejected, and stops the attempt
  within 2s (progress writes double as lease checks).
- **Crash recovery.** A restarted worker re-enqueues the attempts its previous
  incarnation was running before it accepts new work. If it stays down, the
  leader's reaper reclaims them after the 8s heartbeat dead-TTL.
- **Timelines.** `GET /jobs/{id}/events` lists who did what and when:
  `submitted`, `queued`, `dispatched`, `started`, `log`, `retry`,
  `succeeded`, `failed`, `cancelled`, `reclaimed`, `fenced`.

```sh
# A job that fails twice, then succeeds on attempt 3:
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"flaky","payload":{"type":"sleep","duration_ms":300,"fail_attempts":2},"max_attempts":4}'
curl -s -H "Authorization: Bearer $TOKEN" localhost:8080/jobs/<id>/events
# submitted → dispatched → started → retry ("retrying in 1s") → dispatched (1.0s later)
#   → started → retry ("retrying in 2.1s") → dispatched → started → succeeded

# Verify a proof of work yourself: same digest, leading hex zeros
printf 'ironwork:<nonce>' | sha256sum

# Validation happens at the edge, before anything is persisted:
curl -s -H "Authorization: Bearer $TOKEN" -X POST localhost:8080/jobs \
  -d '{"name":"bad","payload":{"type":"hash","difficulty":99}}'
# → 400 {"error":"invalid payload: hash: difficulty must be between 1 and 28 bits"}
```

Other endpoints: `GET /stats` (counts by status, throughput, mean run time),
`POST /chaos/crash` and `POST /chaos/partition` (`cluster:admin`; fault
injection behind guard rails, enabled with `IRONWORK_CHAOS_ENABLED`),
`GET /api/config` and `POST /demo/token` (the console's bootstrap; tokens
only in demo mode).

## How the health check flows

```
curl :8080/health
   └─ gateway (REST, chi)
        └─ observer  HealthService.ClusterCheck   (mTLS gRPC)
             ├─ scheduler-1/2/3  HealthService.Check   (mTLS gRPC)
             ├─ worker-1/2/3     HealthService.Check   (mTLS gRPC)
             ├─ statemanager     HealthService.Check   (mTLS gRPC)
             └─ postgres-primary ping (pgx)
```

Three schedulers boot to form the future Raft quorum shape, but Phase 0
deliberately wires no election. Postgres runs as a primary + streaming
replica pair; only the primary is required in Phase 0.

## Commands

| Command      | What it does                                                |
|--------------|-------------------------------------------------------------|
| `make certs` | Generate cluster CA + service cert (prerequisite)           |
| `make dev`   | Boot the full cluster via compose                            |
| `make console` | Print a URL that opens the live console with an 8h admin token |
| `make demo` / `demo-down` / `demo-logs` | Public HTTPS demo (Caddy, demo mode); see [DEMO.md](DEMO.md) |
| `make proto` | Regenerate `gen/` via buf **remote** plugins (no local protoc; needs network on first run) |
| `make build` | Compile all packages                                         |
| `make lint`  | golangci-lint                                                |
| `make test`  | All tests — the migration test runs real Postgres via testcontainers (needs Docker) |
| `make down`  | Stop cluster, drop volumes                                   |

The Postgres primary is published on host port **5433** (5432 is commonly
taken by other local stacks).

## Layout

```
proto/ironwork/v1/   contracts: JobService, WorkerService, StateService, HealthService
gen/                 committed buf codegen output — never hand-edit
cmd/                 gateway, scheduler, worker, statemanager, observer, migrate, token
internal/            auth (JWT), config, logging, tlsutil, raftnode, registry, reaper,
                     outbox (dispatch relay), executor (typed job handlers), crdt,
                     statesvc, chaos (fault injection), ratelimit, retention,
                     gatewayhttp (REST + the embedded console), observer logic
migrations/          goose SQL — partitioned jobs table + dispatch outbox
deploy/postgres/     primary replication init + replica bootstrap scripts
deploy/demo/         Caddyfile + .env.example for the public demo (DEMO.md)
.github/workflows/   CI: build, vet, race tests (with testcontainers), lint, compose checks
```

## Phase plan

| Phase | Milestone | Visible proof |
|-------|-----------|---------------|
| **0 ✅** | Cluster boots; contracts compile; migrations apply | `/health` aggregates every component |
| **1 ✅** | One job through REST → gRPC → worker → Postgres (no scheduler in the middle) | job status transitions via API |
| **2 ✅** | Scheduler service in the placement path (single instance) | placement in scheduler-1 logs |
| **3 ✅** | **Raft across 3 schedulers** — election + failover (the hard milestone) | `GET /raft`: leader re-elected on kill, placement log identical on all nodes |
| **4 ✅** | Worker backpressure + heartbeat crash detection & reassignment | kill worker mid-job → job finishes elsewhere, `attempts: 2`; `GET /workers` liveness |
| **5 ✅** | CRDT statemanager | `localhost:8080/crdt` dashboard: Partition → shards diverge, Heal → reconverge, no lost increments |
| **6 ✅** | Transactional outbox dispatch | kill leader mid-backlog → new leader's relay still dispatches every buffered job; `GET /outbox` |
| **7 ✅** | OTEL + Prometheus, frontend instrument panel | Prometheus scrapes 9 services; Jaeger shows cross-service traces; Grafana dashboard; live panel at `/` |
| **8 ✅** | Real job execution + scheduler semantics + live demo — typed payloads, results, priority, retries with backoff, timeouts, cancellation, timelines, fencing, fault injection, public deployment | the console at `/`: render 36 tiles across workers, crash one mid-render and watch its tiles finish elsewhere; `GET /jobs/{id}/events` tells each job's story |
| Later | Redis, then Kafka (replaces the outbox) | — |

Stack: Go 1.23 · gRPC + buf remote plugins · pgx v5 · goose v3 · chi ·
zerolog · viper · golang-jwt · Prometheus · OpenTelemetry + Jaeger · Grafana ·
hashicorp/raft · testify + testcontainers-go · golangci-lint.
