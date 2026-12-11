#!/usr/bin/env bash
# Stop the three nodes cleanly (fast shutdown). Run this at the end of each experiment
# so the next start does not have to recover from a crash.
set -euo pipefail
cd "$(dirname "$0")"
source ./env.sh

for n in sub1 sub2 publisher; do
  if "$PG_BIN/pg_ctl" -D "$LAB_ROOT/$n" status >/dev/null 2>&1; then
    "$PG_BIN/pg_ctl" -D "$LAB_ROOT/$n" -m fast -w -t 30 stop >/dev/null && echo "  $n stopped"
  else
    rm -f "$LAB_ROOT/$n/postmaster.pid"
    echo "  $n already down"
  fi
done
