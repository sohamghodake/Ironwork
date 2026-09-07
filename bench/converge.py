#!/usr/bin/env python3
"""Measure CRDT reconvergence time after a partition heals.

Partition the two statemanager replicas (gossip off), drive job load so each
replica's shard advances independently (divergence), then heal and time how
long until both replicas report identical CRDT state again.
"""
import json, subprocess, sys, time, urllib.request

GW = "http://localhost:8080"
TRIALS = int(sys.argv[1]) if len(sys.argv) > 1 else 5


def get(path):
    with urllib.request.urlopen(GW + path, timeout=5) as r:
        return json.load(r)


def post(path, body=b""):
    req = urllib.request.Request(GW + path, data=body, method="POST",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.read()


def submit(dur_ms=200):
    post("/jobs", json.dumps({"name": "conv", "payload": {"duration_ms": dur_ms}}).encode())


def converged():
    return get("/crdt/state").get("converged", False)


def wait_converged(deadline=20):
    t0 = time.monotonic()
    while time.monotonic() - t0 < deadline:
        if converged():
            return time.monotonic() - t0
        time.sleep(0.05)
    return None


def trial(n):
    # Start from a converged baseline.
    post("/crdt/heal")
    if wait_converged() is None:
        print(f"  trial {n}: no baseline convergence, skipping"); return None

    post("/crdt/partition")
    # Drive load so both replicas ingest independently, then let it finish.
    for _ in range(8):
        submit(200)
    time.sleep(4)  # jobs complete; both replicas' shards diverge

    d = get("/crdt/state")
    if d.get("converged"):
        print(f"  trial {n}: did not diverge (skip)"); post("/crdt/heal"); return None

    heal_t = time.monotonic()
    post("/crdt/heal")
    rec = wait_converged()
    if rec is None:
        print(f"  trial {n}: did not reconverge in time"); return None
    print(f"  trial {n}: diverged, healed -> reconverged in {rec:.2f}s")
    return rec


def main():
    print(f"CRDT reconvergence ({TRIALS} trials, partition -> diverge -> heal):")
    xs = []
    for i in range(1, TRIALS + 1):
        r = trial(i)
        if r is not None:
            xs.append(r)
        time.sleep(1)
    post("/crdt/heal")
    if xs:
        xs.sort()
        print(f"\n  reconvergence: median {xs[len(xs)//2]:.2f}s  min {min(xs):.2f}s  max {max(xs):.2f}s")


if __name__ == "__main__":
    main()
