#!/usr/bin/env bash
# Start the three nodes if they are not already up (data dirs must exist).
set -euo pipefail
cd "$(dirname "$0")"
source ./env.sh

mkdir -p "$LAB_ROOT/sock" "$LAB_ROOT/logs"

start() { # $1 name, $2 port
  local dir="$LAB_ROOT/$1"
  if ! "$PG_BIN/pg_isready" -q -h 127.0.0.1 -p "$2"; then
    # A killed container run can leave a pid file behind whose pid is reused elsewhere.
    "$PG_BIN/pg_ctl" -D "$dir" status >/dev/null 2>&1 || rm -f "$dir/postmaster.pid"
    # setsid + direct postgres: the server must survive the shell that started it.
    setsid "$PG_BIN/postgres" -D "$dir" >> "$LAB_ROOT/logs/$1.log" 2>&1 < /dev/null &
    for _ in $(seq 1 60); do
      "$PG_BIN/pg_isready" -q -h 127.0.0.1 -p "$2" && break
      sleep 0.5
    done
  fi
  echo "  $1 :$2 $("$PG_BIN/pg_isready" -h 127.0.0.1 -p "$2" | tail -1)"
}

start publisher "$PORT_PUBLISHER"
start sub1 "$PORT_SUB1"
start sub2 "$PORT_SUB2"

psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop -tAc \
  "SELECT 'publisher wal_level=' || current_setting('wal_level') ||
          ' slots=' || (SELECT count(*) FROM pg_replication_slots) ||
          ' max_slot_wal_keep_size=' || current_setting('max_slot_wal_keep_size')"
