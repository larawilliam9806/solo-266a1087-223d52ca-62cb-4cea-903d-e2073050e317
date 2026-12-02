#!/usr/bin/env bash
#
# Poll GET /cache/stats until every site's retained local days are at or
# below the configured cap (default 8).  Prints each snapshot so the
# resumable background cleanup of an old volume is visible.
#
# Usage:
#   BASE_URL=http://localhost:8000 ./demo/cleanup_watch.sh
#   MAX_WAIT=60 BASE_URL=http://localhost:8000 ./demo/cleanup_watch.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
MAX_WAIT="${MAX_WAIT:-30}"

deadline=$((SECONDS + MAX_WAIT))
round=0
while true; do
  round=$((round + 1))
  body="$(curl -sS --max-time 10 "${BASE_URL}/cache/stats")"
  echo "---- cache/stats snapshot #${round} (elapsed ${SECONDS}s) ----"
  printf '%s\n' "$body" | python3 -m json.tool

  over="$(printf '%s' "$body" | python3 -c '
import json, sys
d = json.load(sys.stdin)
print(sum(1 for s in d["sites"] if s["over_limit"]))
')"
  deleted="$(printf '%s' "$body" | python3 -c '
import json, sys
print(json.load(sys.stdin).get("janitor", {}).get("days_deleted", 0))
')"
  echo "over_limit_sites=${over} janitor_days_deleted=${deleted}"

  if [ "${over}" = "0" ]; then
    cap="$(printf '%s' "$body" | python3 -c '
import json, sys
print(json.load(sys.stdin)["max_days_per_site"])
')"
    echo "OK: every site is within the ${cap}-local-day cap; cleanup settled."
    exit 0
  fi
  if [ "${SECONDS}" -ge "${deadline}" ]; then
    echo "ERROR: cache still over limit after ${MAX_WAIT}s" >&2
    exit 1
  fi
  sleep 0.5
done
