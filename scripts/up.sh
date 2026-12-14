#!/usr/bin/env bash
# Starts the whole demo. TFDP_TARGET (environment or .env) picks the Temporal target:
#   local (default)  containers, schema, Namespaces, search attribute, .NET build, processes
#   cloud            Temporal Cloud (TFDP_CLOUD_* in .env); local PostgreSQL (demo metrics), Azurite and
#                    the Event Hubs emulator, .NET build, processes
# Safe to run again; it skips what is already running. A different target restarts the processes.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=env.sh
. scripts/env.sh
load_env
TARGET="$TFDP_TARGET"

say() { printf '\n== %s\n' "$*"; }
admin() { # temporal CLI from the admin-tools image, on the demo network
  docker run --rm --name "tfdp-admin-$$-$RANDOM" --network tfdp-net temporalio/admin-tools:1.31.2 \
    temporal --address tfdp-temporal:7233 "$@"
}

say "Target: $TARGET"
if [ "$TARGET" = cloud ]; then
  missing=""
  for v in TFDP_CLOUD_ADDRESS TFDP_CLOUD_NAMESPACE TFDP_CLOUD_API_KEY; do [ -n "${!v:-}" ] || missing="$missing $v"; done
  if [ -n "$missing" ]; then echo "TFDP_TARGET=cloud needs:$missing. Copy .env.example to .env and fill them in."; exit 1; fi
fi

say "Checking ports"
if ! docker ps --format '{{.Names}}' | grep -q '^tfdp-postgres$'; then
  ports="56432 5672 5300 10000 10001 10002"
  [ "$TARGET" = local ] && ports="$ports 37233 38233"
  busy=""
  for p in $ports; do
    lsof -nP -iTCP:"$p" -sTCP:LISTEN >/dev/null 2>&1 && busy="$busy $p"
  done
  if [ -n "$busy" ]; then echo "Ports already in use:$busy. Free them or change docker-compose.yml."; exit 1; fi
fi
if [ ! -f .run/dashboard.pid ] && lsof -nP -iTCP:8470 -sTCP:LISTEN >/dev/null 2>&1; then
  echo "Port 8470 (dashboard) is already in use."; exit 1
fi

if [ "$TARGET" = local ]; then
  say "Starting containers (PostgreSQL 16, Temporal Server 1.31.2, Temporal UI, Azurite, Event Hubs emulator)"
  docker compose up -d --wait postgres temporal ui azurite
else
  say "Starting containers (PostgreSQL 16 for the demo metrics, Azurite, Event Hubs emulator). Temporal runs on Temporal Cloud."
  docker compose up -d --wait postgres azurite
  if ! docker exec tfdp-postgres psql -U temporal -d postgres -tAc "select 1 from pg_database where datname = 'tfdp_app'" | grep -q 1; then
    docker exec tfdp-postgres createdb -U temporal tfdp_app
  fi
fi
docker compose up -d eventhubs
for i in $(seq 1 90); do
  docker logs tfdp-eventhubs 2>&1 | grep -q "Emulator Service is Successfully Up" && break
  [ "$i" = 90 ] && { echo "Event Hubs emulator did not start; see: docker logs tfdp-eventhubs"; exit 1; }
  sleep 2
done
echo "Event Hubs emulator is up"

if [ "$TARGET" = local ]; then
  say "Creating Namespaces and the TenantId search attribute"
  for i in $(seq 1 30); do admin operator cluster health >/dev/null 2>&1 && break; sleep 2; done
  ns_create() { # name retention
    if admin operator namespace describe -n "$1" >/dev/null 2>&1; then echo "Namespace $1 exists"
    else admin operator namespace create -n "$1" --retention "$2"; fi
  }
  ns_create documents-fifo 24h
  ns_create documents-fair 24h
  ns_create documents-retention 1h
  for ns in documents-fifo documents-fair documents-retention; do
    if admin operator search-attribute list -n "$ns" 2>/dev/null | grep -q TenantId; then echo "TenantId exists in $ns"
    else admin operator search-attribute create -n "$ns" --name TenantId --type Keyword; fi
  done
else
  say "Temporal Cloud: one Namespace, Task Queues tfdp-fifo, tfdp-fair and tfdp-storage"
  echo "The Namespace needs Fairness turned on and a Keyword Search Attribute named ${TFDP_TENANT_SEARCH_ATTRIBUTE:-tenantId}."
  echo "This script changes no Namespace setting."
fi

say "Building the .NET solution"
dotnet build TenantFairPipeline.sln -c Release -nologo -v quiet

mkdir -p .run
previous="$(cat .run/target 2>/dev/null || echo local)"   # processes started before .run/target existed ran locally
if [ "$previous" != "$TARGET" ]; then
  say "Switching from $previous to $TARGET: restarting the processes"
  TFDP_TARGET="$previous" scripts/proc.sh stop all
fi
echo "$TARGET" >.run/target

say "Starting Workers, the Event Hubs consumer and the dashboard"
for p in worker-fifo worker-fair worker-storage ingest dashboard; do scripts/proc.sh start "$p"; done
for i in $(seq 1 60); do curl -sf -o /dev/null http://127.0.0.1:8470/api/state && break; sleep 1; done
curl -sf -o /dev/null http://127.0.0.1:8470/api/state || { echo "Dashboard did not start; see .run/logs/dashboard.log"; exit 1; }
grep -h "Connected to" .run/logs/dashboard.log | tail -1 || true

if [ "$TARGET" = local ]; then
  cat <<MSG

Ready (local).
  Dashboard     http://127.0.0.1:8470
  Temporal UI   http://127.0.0.1:38233
  Temporal      127.0.0.1:37233 (Namespaces documents-fifo, documents-fair, documents-retention)
  Logs          .run/logs/
  Check         scripts/check.sh
  Stop          scripts/down.sh
MSG
else
  cat <<MSG

Ready (cloud).
  Dashboard     http://127.0.0.1:8470
  Temporal UI   https://cloud.temporal.io (the dashboard links to the Namespace)
  Temporal      Temporal Cloud, Task Queues tfdp-fifo, tfdp-fair, tfdp-storage
  Logs          .run/logs/
  Check         scripts/check.sh
  Back to local TFDP_TARGET=local scripts/up.sh
  Stop          scripts/down.sh
MSG
fi
