#!/usr/bin/env python3
"""Measure Raft leader-failover from the client's point of view.

A background loader fires POST /jobs continuously (each request blocks up to
5s). We SIGKILL the current leader and measure, from the raw samples:
  - dropped submissions vs total (the gateway's leader-router retries across
    schedulers, so drops should be near zero),
  - the recovery gap: the longest stretch with no successful submission after
    the kill (the election window the client actually experiences),
  - the worst single-request latency after the kill (a request that blocked
    in the router through the election).
"""
import json, subprocess, sys, threading, time, urllib.request

GW = "http://localhost:8080"
TRIALS = int(sys.argv[1]) if len(sys.argv) > 1 else 3


def post_job(timeout=5.0):
    req = urllib.request.Request(GW + "/jobs", data=b'{"name":"fo","payload":{"duration_ms":1}}',
                                 headers={"Content-Type": "application/json"}, method="POST")
    t0 = time.monotonic()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            r.read()
            return time.monotonic() - t0, True
    except Exception:
        return time.monotonic() - t0, False


def raft():
    with urllib.request.urlopen(GW + "/raft", timeout=5) as r:
        return json.load(r)


def wait_healthy(deadline=45):
    end = time.monotonic() + deadline
    while time.monotonic() < end:
        try:
            d = raft()
            if d.get("leader") and all(n["reachable"] for n in d["nodes"]):
                return True
        except Exception:
            pass
        time.sleep(0.5)
    return False


def trial(n):
    if not wait_healthy():
        print(f"  trial {n}: cluster not healthy, skipping"); return None
    ldr = raft()["leader"]

    samples, stop = [], threading.Event()

    def loader():
        while not stop.is_set():
            t = time.monotonic()
            dt, ok = post_job()
            samples.append((t, dt, ok))
            time.sleep(0.05)

    th = threading.Thread(target=loader); th.start()
    time.sleep(2.0)

    kill_t = time.monotonic()
    subprocess.run(["docker", "compose", "kill", ldr], cwd="..",
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(12.0)
    stop.set(); th.join()

    after = [(t - kill_t, dt, ok) for (t, dt, ok) in samples if t >= kill_t]
    total = len(after)
    drops = sum(1 for (_, _, ok) in after if not ok)
    succ_t = [t for (t, _, ok) in after if ok]
    # Recovery gap: longest stretch with no success, bounded by the kill and
    # the last success we saw.
    gap = 0.0
    prev = 0.0
    for t in succ_t:
        gap = max(gap, t - prev)
        prev = t
    worst_lat = max((dt for (_, dt, ok) in after if ok), default=0.0)

    subprocess.run(["docker", "compose", "start", ldr], cwd="..",
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    new = wait_healthy() and raft()["leader"]
    print(f"  trial {n}: killed {ldr} -> new leader {new} | "
          f"recovery gap {gap:.2f}s | worst req {worst_lat:.2f}s | "
          f"dropped {drops}/{total}")
    return gap, worst_lat, drops, total


def main():
    print(f"Raft failover ({TRIALS} trials, SIGKILL the leader):")
    gaps, worsts, dr, tot = [], [], 0, 0
    for i in range(1, TRIALS + 1):
        r = trial(i)
        if r:
            gaps.append(r[0]); worsts.append(r[1]); dr += r[2]; tot += r[3]
        time.sleep(3)
    if gaps:
        gaps.sort(); worsts.sort()
        print(f"\n  recovery gap: median {gaps[len(gaps)//2]:.2f}s  "
              f"min {min(gaps):.2f}s  max {max(gaps):.2f}s")
        print(f"  worst request during failover: median {worsts[len(worsts)//2]:.2f}s  max {max(worsts):.2f}s")
        print(f"  submissions dropped: {dr}/{tot}  "
              f"(success rate {100*(tot-dr)/tot:.1f}%)")


if __name__ == "__main__":
    main()
