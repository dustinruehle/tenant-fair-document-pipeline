#!/usr/bin/env bash
# Runs all four scenes against the running demo and asserts the results. See scripts/check.py.
set -euo pipefail
exec python3 "$(cd "$(dirname "$0")" && pwd)/check.py" "$@"
