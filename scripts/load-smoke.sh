#!/usr/bin/env bash
# Mixed smoke load against api-gateway (curl only).
set -euo pipefail

BASE="${SHOP_BASE_URL:-http://localhost:8080}"
REQS="${LOAD_SMOKE_REQUESTS:-200}"

fail=0
health_ok=0

echo "load-smoke: BASE=${BASE} sequential_health_requests=${REQS}"

for ((i = 0; i < REQS; i++)); do
  code=$(curl -sS -o /dev/null -w "%{http_code}" --max-time 5 "${BASE}/health" || echo "000")
  if [[ "${code}" == "200" ]]; then
    health_ok=$((health_ok + 1))
  else
    fail=$((fail + 1))
  fi
done

if [[ -n "${SHOP_JWT:-}" ]]; then
  echo "load-smoke: authenticated catalog + orders (best effort)"
  for ((i = 0; i < 20; i++)); do
    code=$(curl -sS -o /dev/null -w "%{http_code}" --max-time 10 \
      -H "Authorization: Bearer ${SHOP_JWT}" \
      "${BASE}/api/v1/products?page=1&page_size=5" || echo "000")
    [[ "${code}" == "200" ]] || fail=$((fail + 1))
  done
  for ((i = 0; i < 10; i++)); do
    code=$(curl -sS -o /dev/null -w "%{http_code}" --max-time 15 \
      -X POST \
      -H "Authorization: Bearer ${SHOP_JWT}" \
      -H "Content-Type: application/json" \
      -d '{"items":[{"product_id":"load-smoke","qty":1}]}' \
      "${BASE}/api/v1/orders" || echo "000")
    [[ "${code}" =~ ^(200|201|400|404|422|502)$ ]] || fail=$((fail + 1))
  done
else
  echo "load-smoke: SHOP_JWT unset — skipping authenticated calls"
fi

echo "load-smoke: health_200=${health_ok} failures=${fail}"
if [[ "${fail}" -gt 0 ]]; then
  exit 1
fi
