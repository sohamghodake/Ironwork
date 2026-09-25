"""Shared helpers for the bench scripts: the gateway's REST API requires a
bearer JWT, so every request carries one. Set IRONWORK_TOKEN to reuse a token;
otherwise one is minted via `make -s admin-token` (needs Go and the same
IRONWORK_JWT_SECRET the gateway runs with)."""
import os, pathlib, subprocess, urllib.request

GW = os.environ.get("IRONWORK_GATEWAY", "http://localhost:8080")
REPO = pathlib.Path(__file__).resolve().parent.parent


def _token():
    tok = os.environ.get("IRONWORK_TOKEN", "").strip()
    if tok:
        return tok
    out = subprocess.run(["make", "-s", "admin-token"], cwd=REPO,
                         capture_output=True, text=True, check=True)
    return out.stdout.strip()


TOKEN = _token()


def request(path, data=None, method=None, timeout=5.0):
    """urlopen a gateway path with the bearer token attached."""
    headers = {"Authorization": "Bearer " + TOKEN}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(GW + path, data=data, headers=headers,
                                 method=method or ("POST" if data is not None else "GET"))
    return urllib.request.urlopen(req, timeout=timeout)
