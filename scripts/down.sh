#!/usr/bin/env bash
# Stops the demo processes (SIGTERM) and removes the demo's containers, network and volume.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
scripts/proc.sh stop all || true
docker compose down -v --remove-orphans
rm -rf .run
echo "Stopped. Everything the demo created is removed."
