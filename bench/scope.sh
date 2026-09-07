#!/usr/bin/env bash
# Static scope + coverage metrics. Run from the repo root or bench/.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== Source =="
printf "  app LOC (non-test, non-gen): "; find . -name '*.go' -not -name '*_test.go' -not -path './gen/*' | xargs wc -l | tail -1 | awk '{print $1}'
printf "  test LOC: "; find . -name '*_test.go' | xargs wc -l | tail -1 | awk '{print $1}'
printf "  test functions: "; grep -rh "^func Test" --include='*_test.go' . | wc -l
printf "  internal packages: "; ls -d internal/*/ | wc -l
printf "  gRPC RPCs: "; grep -rh "  rpc " proto/ironwork/v1/*.proto | wc -l

echo "== Coverage (internal packages) =="
go test -coverpkg=./internal/... -coverprofile=bench/cover_internal.out ./internal/... >/dev/null 2>&1
printf "  internal total: "; go tool cover -func=bench/cover_internal.out | tail -1 | awk '{print $NF}'
echo "  top-covered packages:"
go test -cover ./internal/... 2>&1 | grep coverage | sed 's|github.com/sohamghodake/ironwork/||' \
  | sort -t: -k2 -rn | head -6 | sed 's/^/    /'
