#!/usr/bin/env bash
# Clears state between runs: terminates running Workflows, clears the demo metrics and document bodies.
# Completed Workflows stay in Temporal until their Retention Period ends. For a full wipe: scripts/down.sh && scripts/up.sh
set -euo pipefail
URL="http://127.0.0.1:8470"
curl -sf -X POST "$URL/api/reset" >/dev/null || { echo "Dashboard not reachable at $URL. Is the demo up?"; exit 1; }
for _ in $(seq 1 300); do
  running=$(curl -sf "$URL/api/state" | python3 -c 'import json,sys; print(json.load(sys.stdin)["scene"]["running"])')
  [ "$running" = "False" ] && break
  sleep 1
done
curl -sf "$URL/api/state" | python3 -c 'import json,sys; print(json.load(sys.stdin)["scene"]["phase"])'
