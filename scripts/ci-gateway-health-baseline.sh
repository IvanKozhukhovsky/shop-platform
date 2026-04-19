#!/usr/bin/env bash
# CI perf baseline: api-gateway /health only (no downstream services).
# Requires: hey (go install github.com/rakyll/hey@latest)
# Env: MIN_RPS (default 500) — fails if achieved RPS is below threshold.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

HEY_BIN="$(command -v hey || true)"
if [[ -z "${HEY_BIN}" ]]; then
  go install github.com/rakyll/hey@latest
  HEY_BIN="$(go env GOPATH)/bin/hey"
fi

export PORT=18080
export LOG_LEVEL=error
export GATEWAY_DISABLE_REQUEST_LOGGER=true
export OTEL_SDK_DISABLED=true
export RATE_LIMIT_RPS=100000
export JWT_SECRET=ci-baseline-secret
export AUTH_SERVICE_URL=http://127.0.0.1:1
export CATALOG_SERVICE_URL=http://127.0.0.1:1
export INVENTORY_SERVICE_URL=http://127.0.0.1:1
export ORDERS_SERVICE_URL=http://127.0.0.1:1
export PAYMENTS_SERVICE_URL=http://127.0.0.1:1
export NOTIFICATION_SERVICE_URL=http://127.0.0.1:1
export REPORTING_SERVICE_URL=http://127.0.0.1:1

mkdir -p bin
go build -o bin/api-gateway ./cmd/api-gateway

./bin/api-gateway &
PID=$!
trap 'kill "${PID}" 2>/dev/null || true' EXIT

for i in {1..30}; do
  if curl -sf "http://127.0.0.1:${PORT}/health" >/dev/null; then
    break
  fi
  sleep 0.2
done

OUT="$(mktemp)"
"${HEY_BIN}" -n 5000 -c 50 -m GET "http://127.0.0.1:${PORT}/health" | tee "${OUT}"

RPS_LINE=$(grep 'Requests/sec' "${OUT}" | head -1 || true)
RPS=$(echo "${RPS_LINE}" | awk '{print $2}')
MIN_RPS="${MIN_RPS:-500}"

if [[ -z "${RPS}" ]]; then
  echo "could not parse Requests/sec from hey output"
  exit 1
fi

awk -v rps="${RPS}" -v min="${MIN_RPS}" 'BEGIN {
  if (rps+0 < min+0) { print "baseline failed: RPS=" rps " < MIN_RPS=" min; exit 1 }
  print "baseline ok: RPS=" rps " (min " min ")"
}'
