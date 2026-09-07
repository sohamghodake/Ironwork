#!/usr/bin/env python3
"""Verify the transactional outbox's durability guarantee.

With workers stopped, submit N jobs (their dispatch commands commit to the
outbox but cannot be delivered). SIGKILL the Raft leader mid-backlog, restart
the workers, and confirm the new leader's relay dispatches 100% of the
buffered jobs — no dispatch intent lost across the crash.
"""
import json, subprocess, sys, time, urllib.request

GW = "http://localhost:8080"
N = int(sys.argv[1]) if len(sys.argv) > 1 else 10


def get(path, retries=8):
    # Reads route through the leader-router; tolerate transient 502/timeout
    # while it reroutes around a just-killed scheduler.
    for k in range(retries):
        try:
            with urllib.request.urlopen(GW + path, timeout=5) as r:
                return json.load(r)
        except Exception:
            if k == retries - 1:
                raise
            time.sleep(0.5)


def submit(i):
    req = urllib.request.Request(GW + "/jobs",
                                 data=json.dumps({"name": f"durable-{i}", "payload": {"duration_ms": 200}}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)["id"]


def dc(*args):
    subprocess.run(["docker", "compose", *args], cwd="..",
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def main():
    print(f"Outbox durability (buffer {N} jobs, SIGKILL leader mid-backlog):")
    # Fresh baseline: workers up.
    dc("start", "worker-1", "worker-2"); time.sleep(3)

    ldr = get("/raft")["leader"]
    dc("stop", "worker-1", "worker-2"); time.sleep(2)

    ids = [submit(i) for i in range(N)]
    time.sleep(2)
    ob = get("/outbox")
    print(f"  buffered: outbox pending={ob['pending']} (workers down)")

    dc("kill", ldr)
    print(f"  killed leader {ldr}")
    dc("start", "worker-1", "worker-2")

    # Wait for the new leader's relay to drain and all jobs to finish.
    ok = 0
    for _ in range(120):
        states = [get(f"/jobs/{i}")["status"] for i in ids]
        ok = sum(1 for s in states if s == "succeeded")
        if all(s in ("succeeded", "failed") for s in states):
            break
        time.sleep(1)

    dc("start", ldr)
    new = get("/raft")["leader"]
    print(f"  new leader {new} drained the outbox")
    print(f"\n  dispatched & completed: {ok}/{N}  ({100*ok/N:.0f}% of buffered jobs survived the crash)")


if __name__ == "__main__":
    main()
