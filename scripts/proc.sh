#!/usr/bin/env bash
# Starts, stops and reports the demo's .NET processes. PID files and logs live in .run/.
# Usage: scripts/proc.sh start|stop|restart|status <name>|all
# Names: worker-fifo worker-fair worker-storage ingest dashboard
# stop sends SIGTERM and waits for a graceful exit (never SIGINT).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
RUN="$ROOT/.run"; mkdir -p "$RUN/logs"
# shellcheck source=env.sh
. "$ROOT/scripts/env.sh"
load_env running   # TFDP_TARGET and the Cloud settings, passed on to every process
BIN="bin/Release/net9.0"
ALL="worker-fifo worker-fair worker-storage ingest dashboard"

cmd_for() {
  case "$1" in
    worker-fifo)    echo "$ROOT/src/Pipeline.Worker/$BIN/Pipeline.Worker.dll --lane fifo" ;;
    worker-fair)    echo "$ROOT/src/Pipeline.Worker/$BIN/Pipeline.Worker.dll --lane fair" ;;
    worker-storage) echo "$ROOT/src/Pipeline.Worker/$BIN/Pipeline.Worker.dll --lane storage" ;;
    ingest)         echo "$ROOT/src/Pipeline.Ingest/$BIN/Pipeline.Ingest.dll" ;;
    dashboard)      echo "$ROOT/src/Pipeline.Dashboard/$BIN/Pipeline.Dashboard.dll --urls http://127.0.0.1:8470" ;;
    *) echo "unknown process: $1 (expected: $ALL)" >&2; exit 2 ;;
  esac
}

pid_of() { local f="$RUN/$1.pid"; [ -f "$f" ] && kill -0 "$(cat "$f")" 2>/dev/null && cat "$f" || true; }

start() {
  local name="$1" pid; pid="$(pid_of "$name")"
  if [ -n "$pid" ]; then echo "$name already running (pid $pid)"; return 0; fi
  # shellcheck disable=SC2046
  TFDP_ROOT="$ROOT" nohup dotnet $(cmd_for "$name") >>"$RUN/logs/$name.log" 2>&1 </dev/null &
  echo $! >"$RUN/$name.pid"
  echo "$name started (pid $!, target $TFDP_TARGET)"
}

stop() {
  local name="$1" pid; pid="$(pid_of "$name")"
  if [ -z "$pid" ]; then echo "$name not running"; rm -f "$RUN/$name.pid"; return 0; fi
  kill -TERM "$pid"
  for _ in $(seq 1 60); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  if kill -0 "$pid" 2>/dev/null; then echo "$name did not exit after 30 s; sending SIGKILL"; kill -KILL "$pid" || true; fi
  rm -f "$RUN/$name.pid"
  echo "$name stopped (was pid $pid)"
}

status() { local name="$1" pid; pid="$(pid_of "$name")"; [ -n "$pid" ] && echo "$name running (pid $pid)" || echo "$name stopped"; }

action="${1:-status}"; target="${2:-all}"
names="$target"; [ "$target" = "all" ] && names="$ALL"
for n in $names; do
  case "$action" in
    start) start "$n" ;;
    stop) stop "$n" ;;
    restart) stop "$n"; start "$n" ;;
    status) status "$n" ;;
    *) echo "usage: $0 start|stop|restart|status <name>|all"; exit 2 ;;
  esac
done
