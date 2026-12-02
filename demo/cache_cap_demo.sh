#!/usr/bin/env bash
#
# Demonstrates the per-site schedule-cache cap (8 local days):
#   1. walk 12 historical local-day schedule queries for a dedicated UTC site;
#   2. show that only the newest 8 days (and their UTC segments) remain;
#   3. query an evicted day -> it is recomputed from the current window
#      (DST rules unchanged) and a claim with ?at= still works;
#   4. the dispatched task stays queryable even though cache days churn;
#   5. the site's REAL current local day is pinned against 9 future drill
#      dates (drills cannot crowd out the real today schedule).
#
# Every request uses explicit dates, so the demo is reproducible on a fresh
# stack (the documented flow is `docker compose up` on a fresh named volume,
# then run this script once; the original demo/demo.sh has the same
# one-run-per-volume nature because claims persist).  The script exits
# non-zero if any built-in check fails.
#
# Usage:
#   BASE_URL=http://localhost:8000 ./demo/cache_cap_demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
CODE="cache-cap-demo"

say() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
# Pretty-print a request's JSON response (non-JSON / empty bodies pass through).
show() {
  printf '\n\033[0;90m$ %s\033[0m\n' "$*"
  curl -sS "$@" | python3 -m json.tool 2>/dev/null || true
}
# Fetch a URL and evaluate a Python expression against the parsed JSON body.
# The expression is appended to `d` (e.g. "['segments'][0]['start_utc']").
field() {
  local url="$1" expr="$2"
  curl -sS "$url" | python3 -c \
    'import json,sys; d=json.load(sys.stdin); print(eval("d"+sys.argv[1]))' "$expr"
}
# Evaluate a python expression against a JSON body from stdin.
jeval() { python3 -c "import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))" "$1"; }

say "0. Health"
show "${BASE_URL}/health"

say "1. Create dedicated UTC site ${CODE} (window 02:00-03:00 local == UTC)"
# On a fresh volume this creates the site (201); against a reused volume the
# 409 body is ignored and the existing site id is resolved below.
curl -sS -X POST -H 'Content-Type: application/json' \
  "${BASE_URL}/sites" \
  -d '{"code":"'"${CODE}"'","name":"Cache cap demo vault","timezone":"UTC","window_start":"02:00","window_end":"03:00"}' \
  | python3 -m json.tool 2>/dev/null || true
SID="$(curl -sS "${BASE_URL}/sites" | jeval "[s for s in d if s['code']=='${CODE}'][0]['id']")"
echo "site id = ${SID}"

say "2. Materialize 12 historical local days 2026-01-01 .. 2026-01-12"
for d in $(seq 1 12); do
  date_s="2026-01-$(printf '%02d' "$d")"
  seg_n="$(field "${BASE_URL}/sites/${SID}/schedule?local_date=${date_s}" "['segments'].__len__()")"
  printf '  schedule %s -> %s UTC segment(s)\n' "$date_s" "$seg_n"
done

say "3. Cache inventory after the cap: exactly 8 days, newest 8 kept"
show "${BASE_URL}/sites/${SID}/cache"
CACHED="$(curl -sS "${BASE_URL}/sites/${SID}/cache" | jeval "d['cached_days']")"
DATES="$(curl -sS "${BASE_URL}/sites/${SID}/cache" | jeval "[x['local_date'] for x in d['days']]")"
echo "cached_days=${CACHED} retained=${DATES}"
[ "${CACHED}" = "8" ] || { echo "FAIL: expected 8 cached days, got ${CACHED}" >&2; exit 1; }
[ "${DATES}" = "['2026-01-05', '2026-01-06', '2026-01-07', '2026-01-08', '2026-01-09', '2026-01-10', '2026-01-11', '2026-01-12']" ] \
  || { echo "FAIL: unexpected retained date set" >&2; exit 1; }
echo "CHECK OK: 12 accessed days -> newest 8 retained; day rows and segments co-evicted."

say "4. Evicted day 2026-01-01 is recomputed by the schedule query (current window)"
show "${BASE_URL}/sites/${SID}/schedule?local_date=2026-01-01"
SEG_START="$(field "${BASE_URL}/sites/${SID}/schedule?local_date=2026-01-01" "['segments'][0]['start_utc']")"
[ "${SEG_START}" = "2026-01-01T02:00:00Z" ] || { echo "FAIL: recomputed segment ${SEG_START}" >&2; exit 1; }
echo "CHECK OK: evicted day recomputed as [2026-01-01T02:00:00Z, 2026-01-01T03:00:00Z)."

say "5. Claim with ?at= on the evicted day still works; same day dispatches once"
STATUS1="$(curl -sS -o /tmp/cache_demo_claim1.json -w '%{http_code}' -X POST \
  "${BASE_URL}/claims?at=2026-01-01T02:30:00Z")"
printf '\n\033[0;90m$ curl -X POST "%s/claims?at=2026-01-01T02:30:00Z" -> HTTP %s\033[0m\n' \
  "${BASE_URL}" "${STATUS1}"
python3 -m json.tool /tmp/cache_demo_claim1.json 2>/dev/null || cat /tmp/cache_demo_claim1.json
echo "first claim HTTP ${STATUS1}"
[ "${STATUS1}" = "200" ] || { echo "FAIL: first claim expected 200" >&2; exit 1; }
CODE_GOT="$(jeval "d['site_code']" < /tmp/cache_demo_claim1.json)"
[ "${CODE_GOT}" = "${CODE}" ] || { echo "FAIL: claimed ${CODE_GOT}" >&2; exit 1; }

STATUS2="$(curl -sS -o /tmp/cache_demo_claim2.json -w '%{http_code}' -X POST \
  "${BASE_URL}/claims?at=2026-01-01T02:31:00Z")"
echo "second claim same local day HTTP ${STATUS2} (expect 409)"
[ "${STATUS2}" = "409" ] || { echo "FAIL: duplicate claim should be 409" >&2; cat /tmp/cache_demo_claim2.json; exit 1; }
echo "CHECK OK: claim after eviction works and UNIQUE(site, local_date) still holds."

say "6. Dispatched task remains queryable by site + local date"
show "${BASE_URL}/dispatches?site_id=${SID}&local_date=2026-01-01"
DISP_N="$(curl -sS "${BASE_URL}/dispatches?site_id=${SID}&local_date=2026-01-01" \
  | jeval 'len(d)')"
[ "${DISP_N}" = "1" ] || { echo "FAIL: expected 1 dispatch, got ${DISP_N}" >&2; exit 1; }
echo "CHECK OK: dispatches table is untouched by cache eviction."

say "7. Real current local day is pinned against future drill dates"
TODAY="$(python3 -c 'from datetime import datetime, timezone; print(datetime.now(timezone.utc).date().isoformat())')"
echo "real UTC today (site is UTC, so real local today = ${TODAY})"
show "${BASE_URL}/sites/${SID}/schedule?local_date=${TODAY}" >/dev/null
for i in $(seq 1 9); do
  d="$(python3 -c "from datetime import date, timedelta; print((date.fromisoformat('${TODAY}')+timedelta(days=${i})).isoformat())")"
  curl -sS "${BASE_URL}/sites/${SID}/schedule?local_date=${d}" >/dev/null
  printf '  future drill date %s materialized\n' "$d"
done
FINAL="$(curl -sS "${BASE_URL}/sites/${SID}/cache")"
echo "$FINAL" | python3 -m json.tool
CACHED_F="$(printf '%s' "$FINAL" | jeval "d['cached_days']")"
HAS_TODAY="$(printf '%s' "$FINAL" | jeval "any(x['local_date']=='${TODAY}' for x in d['days'])")"
echo "cached_days=${CACHED_F} real_today_retained=${HAS_TODAY}"
[ "${CACHED_F}" = "8" ] || { echo "FAIL: cap breached: ${CACHED_F}" >&2; exit 1; }
[ "${HAS_TODAY}" = "True" ] || { echo "FAIL: real today ${TODAY} was evicted by drills" >&2; exit 1; }
echo "CHECK OK: the real current local day survived 9 future drill dates; cap still 8."

say "8. Overall cache stats + janitor status"
show "${BASE_URL}/cache/stats"

echo
echo "All cache-cap demo checks passed against ${BASE_URL}."
echo "Next: for an old-volume cleanup walkthrough run: BASE_URL=${BASE_URL} ./demo/cleanup_watch.sh"
