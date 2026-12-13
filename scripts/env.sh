#!/usr/bin/env bash
# Shared environment for the CDC / zero-downtime lab.
#
#   LAB_ROOT   where the three data directories live   (default: ./run)
#   LAB_OUT    where CSV / log output is written       (default: ./results/<UTC date>)
#   PG_BIN     PostgreSQL 16.2 server binaries         (auto-detected from the pgserver wheel)
#
# Nothing here is specific to one machine: paths come from env vars, ports are fixed
# only so the experiment scripts can talk to each other.

set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"

: "${LAB_ROOT:=$REPO/run}"
: "${LAB_OUT:=$REPO/results/$(date -u +%F)}"
: "${LAB_PASS:=labpass}"

if [[ -z "${PG_BIN:-}" ]]; then
  PG_BIN="$(python3 - <<'PY' 2>/dev/null || true
import os, pgserver
print(os.path.join(os.path.dirname(pgserver.__file__), "pginstall", "bin"))
PY
)"
fi

if [[ -z "${PG_BIN:-}" || ! -x "$PG_BIN/postgres" ]]; then
  echo "PG_BIN not found. Install the wheel (python3 -m pip install pgserver) or export PG_BIN=/path/to/pg16/bin" >&2
  exit 1
fi

# setup_cluster.sh / exp_* 스크립트는 bare psql, createdb, pg_dump를 부른다.
# 시스템에 PostgreSQL이 없어도 돌아가도록 PG_BIN을 PATH 앞에 둔다.
export PATH="$PG_BIN:$PATH"

# Some containers have no passwd entry for the running uid, and initdb calls getpwuid().
# Point LAB_PRELOAD at a getpwuid shim (e.g. nss_wrapper's libpwnam.so) when that happens.
if [[ -n "${LAB_PRELOAD:-}" ]]; then
  export LD_PRELOAD="$LAB_PRELOAD"
fi

export PG_BIN LAB_ROOT LAB_OUT LAB_PASS
export PGHOST="$LAB_ROOT/sock"
export PGPASSWORD="$LAB_PASS"

export PORT_PUBLISHER="${PORT_PUBLISHER:-15432}"
export PORT_SUB1="${PORT_SUB1:-15433}"
export PORT_SUB2="${PORT_SUB2:-15434}"

export PGDATABASE=shop
export PGUSER=lab
