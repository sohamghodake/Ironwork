# Ironwork — measured metrics

Real numbers from the running system, for résumé/portfolio use. Every figure
below was **measured**, not estimated — the scripts that produce them live in
this directory (`bench/`) so the results are reproducible.

## Environment & methodology (read before quoting)

- **Where:** single host, Docker Compose — 15 containers (5 app services ×
  their replicas, Postgres primary+replica, Prometheus, Grafana, Jaeger).
- **Scale of the test cluster:** 3 schedulers (Raft), 2 workers (concurrency
  cap 2 each), 2 statemanager (CRDT) replicas. The compose cluster has since
  grown a third worker for the live demo; `durability.py` stops all three.
  Re-run the harness before quoting these numbers against the 3-worker
  cluster.
- **Since these runs:** retries now wait out an exponential backoff, and a
  worker that restarts re-enqueues its own orphaned attempts at boot. So a
  killed worker that Docker restarts hands its jobs back within seconds,
  instead of after the 8s heartbeat dead-TTL that `reassign.py` measures
  (that script's `docker compose kill` leaves the worker down, so it still
  exercises the reaper path).
- **Bench jobs use the `sleep` type** (they wait `duration_ms`; the CPU- and
  I/O-bound types — `hash`, `primes`, `wordcount`, `http_fetch` — exist but
  are not what these runs exercise). So these numbers are about **resilience,
  consistency, and latency of the control plane** — *not* raw compute
  throughput. Throughput claims are deliberately omitted because on this
  setup they'd measure the sleep timer and the 2-worker cap, not the system.
- **Trials:** each resilience metric is the median of N repeated trials
  (SIGKILL = `docker compose kill`, i.e. no graceful shutdown — worst case).

## Resilience (the headline numbers)

| Metric | Result | How measured |
|---|---|---|
| **Raft leader failover — API recovery** | **median 1.77s** (min 1.77s, max 2.63s), n=4 | SIGKILL the leader; time the gap in successful `POST /jobs` (`failover.py`) |
| **Requests kept during failover** | **98.8% succeed** (9 dropped / 732), n=4 | continuous submissions across the kill; the gateway's leader-router reroutes |
| **Worker-crash detection + job reassignment** | **median 8.1s** (min 7.9s, max 11.1s), n=3 | SIGKILL a worker mid-job; time until the job runs on another worker (`reassign.py`) |
| **Zero job loss on worker crash** | reassigned job runs with `attempts=2` | the reclaimed job re-executes, it is never dropped |
| **CRDT reconvergence after partition** | **median 0.22s** (max 0.69s), n=5 | partition → diverge → heal; time to identical replica state (`converge.py`) |
| **Outbox durability across leader crash** | **100%** (12/12 buffered jobs) | buffer jobs with workers down, SIGKILL leader, restart workers (`durability.py`) |

## Latency

| Metric | Result | How measured |
|---|---|---|
| **`POST /jobs` submission latency** | **p50 3.9ms · p90 4.9ms · p99 8.7ms** (n=200) | fresh-connection `curl` timing; includes the transactional-outbox commit |

## Scope / scale (static)

| Metric | Value |
|---|---|
| Go source (excl. tests & generated) | ~4,400 LOC |
| Test code | ~2,240 LOC, 86 test functions |
| Generated gRPC/proto code (committed) | ~4,000 LOC |
| Services | 6 binaries (gateway, scheduler, worker, statemanager, observer, migrate) |
| gRPC contracts | 4 services, 15 RPCs |
| Internal packages | ~24 |
| Distributed-systems patterns | 7 — Raft consensus, CRDTs, transactional outbox, backpressure, heartbeat failure-detection, leader-routing, mTLS |
| Observability | Prometheus (9 scrape targets), OpenTelemetry → Jaeger, Grafana dashboard, live instrument panel |
| Test coverage | **59.6%** across internal packages; **core logic 80–100%** (CRDT 100%, registry 95%, config 92%, gateway 90%, worker 82%, store 81%) |

## Résumé bullets (grounded in the numbers above)

- Built a distributed job-scheduling platform in **Go** (6 services, **gRPC over
  mutual TLS**, Postgres) implementing **Raft consensus, CRDTs, and a
  transactional outbox**; automatic **leader failover restores job submission in
  a median of 1.8s** while **98.8% of in-flight requests still succeed** via
  transparent leader-rerouting.
- Engineered **heartbeat-based crash detection** that reassigns a crashed
  worker's in-flight jobs in **~8s with zero job loss** (re-execution tracked
  via attempt counts and a leader-only reaper).
- Implemented eventually-consistent statistics replicas from **hand-rolled
  G-Counter and LWW CRDTs** (merge commutativity/associativity/idempotence
  unit-tested); **partitioned replicas reconverge in <1s (median 0.2s)** with
  no lost updates.
- Designed a **transactional-outbox** dispatch path for **at-least-once**
  delivery: **100% of committed jobs were dispatched despite a leader crash
  mid-backlog**, eliminating the dual-write hazard.
- Instrumented every service with **Prometheus metrics and OpenTelemetry
  distributed tracing (Jaeger)** plus Grafana dashboards and a custom live
  instrument panel; **p99 job-submission latency under 10ms**.
- Achieved **80–100% test coverage on core logic** (100% on CRDT primitives)
  using **testify + testcontainers** for real-Postgres integration tests.

## Reproduce

Cluster must be up (`make dev`). The job API requires a JWT: the scripts
mint an admin token via `make -s admin-token` automatically (or reuse
`IRONWORK_TOKEN` if set). From `bench/`:

```sh
python3 failover.py 4      # Raft failover recovery + dropped requests
python3 reassign.py 3      # worker-crash detection + reassignment time
python3 converge.py 5      # CRDT reconvergence after partition heal
python3 durability.py 12   # outbox durability across a leader crash
./scope.sh                 # static scope + coverage
```

Each SIGKILLs and restarts real containers and waits for the cluster to
restabilize between trials.
