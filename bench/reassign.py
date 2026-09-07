#!/usr/bin/env python3
"""Measure heartbeat-based worker-crash detection and job reassignment.

Submit a long job, wait until a worker is running it, SIGKILL that worker, and
time how long until the job is re-placed on a different worker. The reaper
presumes a worker dead after its heartbeats stop for the dead-TTL (8s), then
reclaims and re-enqueues its in-flight jobs.
"""
import json, subprocess, sys, time, urllib.request

GW = "http://localhost:8080"
TRIALS = int(sys.argv[1]) if len(sys.argv) > 1 else 3


def get(path):
    with urllib.request.urlopen(GW + path, timeout=5) as r:
        return json.load(r)


def submit(dur_ms):
    req = urllib.request.Request(GW + "/jobs",
                                 data=json.dumps({"name": "reassign", "payload": {"duration_ms": dur_ms}}).encode(),
                                 headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=5) as r:
        return json.load(r)["id"]


def workers_alive():
    try:
        d = get("/raft")
        node = next((n for n in d["nodes"] if n["reachable"] and n.get("workers")), None)
        return node and all(w["alive"] for w in node["workers"]) and len(node["workers"]) >= 2
    except Exception:
        return False


def wait_workers(deadline=40):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        if workers_alive():
            return True
        time.sleep(1)
    return False


def trial(n):
    if not wait_workers():
        print(f"  trial {n}: workers not ready, skipping"); return None
    jid = submit(30000)
    # Wait until a worker is running it.
    w0 = None
    for _ in range(100):
        j = get(f"/jobs/{jid}")
        if j["status"] == "running" and j.get("assigned_worker"):
            w0 = j["assigned_worker"]; break
        time.sleep(0.2)
    if not w0:
        print(f"  trial {n}: job never started, skipping"); return None

    kill_t = time.monotonic()
    subprocess.run(["docker", "compose", "kill", w0], cwd="..",
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # Wait until re-placed on a different worker (or finished there).
    reassign = None
    for _ in range(300):
        j = get(f"/jobs/{jid}")
        if j.get("assigned_worker") and j["assigned_worker"] != w0 and j["status"] in ("running", "succeeded"):
            reassign = time.monotonic() - kill_t
            attempts = j["attempts"]
            break
        time.sleep(0.2)

    subprocess.run(["docker", "compose", "start", w0], cwd="..",
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    if reassign is None:
        print(f"  trial {n}: not reassigned in time"); return None
    print(f"  trial {n}: killed {w0} mid-job -> re-placed in {reassign:.2f}s (attempts={attempts})")
    return reassign


def main():
    print(f"Worker crash detection + reassignment ({TRIALS} trials, SIGKILL a busy worker):")
    xs = []
    for i in range(1, TRIALS + 1):
        r = trial(i)
        if r:
            xs.append(r)
        wait_workers()
        time.sleep(3)
    if xs:
        xs.sort()
        print(f"\n  time to reassign: median {xs[len(xs)//2]:.2f}s  min {min(xs):.2f}s  max {max(xs):.2f}s")


if __name__ == "__main__":
    main()
