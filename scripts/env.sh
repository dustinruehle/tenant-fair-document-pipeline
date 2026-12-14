#!/usr/bin/env bash
# Sourced by the other scripts. Loads .env without overriding variables already set in the environment,
# then settles TFDP_TARGET (local or cloud).
#   load_env            precedence: environment, then .env, then "local"            (up.sh)
#   load_env running    precedence: environment, then .run/target, then .env, then "local"  (proc.sh)
# .run/target holds the target the running processes were started with, so a single restart keeps it.

load_env() {
  local from_env="${TFDP_TARGET:-}" line key val
  if [ -f "$ROOT/.env" ]; then
    while IFS= read -r line || [ -n "$line" ]; do
      line="${line#export }"
      [[ "$line" =~ ^[A-Za-z_][A-Za-z0-9_]*= ]] || continue
      key="${line%%=*}"; val="${line#*=}"
      val="${val%\"}"; val="${val#\"}"; val="${val%\'}"; val="${val#\'}"
      [ -n "${!key+x}" ] || export "$key=$val"
    done <"$ROOT/.env"
  fi
  if [ "${1:-}" = running ] && [ -z "$from_env" ] && [ -f "$ROOT/.run/target" ]; then
    TFDP_TARGET="$(cat "$ROOT/.run/target")"
  fi
  export TFDP_TARGET="${TFDP_TARGET:-local}"
  case "$TFDP_TARGET" in
    local|cloud) ;;
    *) echo "TFDP_TARGET must be local or cloud, not '$TFDP_TARGET'" >&2; exit 2 ;;
  esac
}
