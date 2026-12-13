#!/usr/bin/env bash
# Build the lab: PostgreSQL 16.2 publisher + two logical-replication subscribers on one host.
#
#   ./scripts/setup_cluster.sh            # create + start + seed + subscribe
#   ./scripts/setup_cluster.sh --keep     # keep existing data dirs, just start them
#
# Ports: publisher 15432, subscriber A 15433, subscriber B 15434 (override in env.sh).
# Everything is localhost: the network is not the variable being measured here.

set -euo pipefail
cd "$(dirname "$0")"
source ./env.sh

KEEP=0
[[ "${1:-}" == "--keep" ]] && KEEP=1

mkdir -p "$LAB_ROOT" "$LAB_ROOT/sock" "$LAB_ROOT/logs" "$LAB_OUT/logs"

init_node() {  # $1 name, $2 port, $3 config
  local name=$1 port=$2 cfg=$3 dir="$LAB_ROOT/$1"
  if [[ -d "$dir/base" ]]; then
    echo "  initdb $name: exists"
  else
    local pw; pw=$(mktemp)
    printf '%s' "$LAB_PASS" > "$pw"
    "$PG_BIN/initdb" -D "$dir" -U postgres --auth-local=trust --auth-host=scram-sha-256 \
        --pwfile="$pw" --encoding=UTF8 --no-locale >/dev/null
    rm -f "$pw"
  fi
  cat > "$dir/lab.conf" <<EOF
port = $port
listen_addresses = '127.0.0.1'
unix_socket_directories = '$LAB_ROOT/sock'
shared_buffers = 256MB
max_connections = 200
log_min_duration_statement = 500
log_line_prefix = '%m [$name] '
$cfg
EOF
  grep -q "include_if_exists = 'lab.conf'" "$dir/postgresql.conf" || \
    echo "include_if_exists = 'lab.conf'" >> "$dir/postgresql.conf"
}

start_node() { # $1 name
  local dir="$LAB_ROOT/$1"
  if "$PG_BIN/pg_ctl" -D "$dir" status >/dev/null 2>&1; then
    echo "  $1 already running"
  else
    # setsid + direct postgres: the server must survive the shell that started it.
    setsid "$PG_BIN/postgres" -D "$dir" >> "$LAB_ROOT/logs/$1.log" 2>&1 < /dev/null &
    for _ in $(seq 1 60); do
      "$PG_BIN/pg_isready" -q -h 127.0.0.1 -p "$(grep -m1 '^port' "$dir/lab.conf" | tr -dc 0-9)" && break
      sleep 0.5
    done
    echo "  $1 started"
  fi
}

stop_node() { # $1 name
  "$PG_BIN/pg_ctl" -D "$LAB_ROOT/$1" -m fast -w -t 60 stop >/dev/null 2>&1 || true
}

if [[ $KEEP -eq 0 ]]; then
  echo "[1/6] stop + reset"
  for n in sub1 sub2 publisher; do stop_node "$n"; done
  rm -rf "$LAB_ROOT"/publisher "$LAB_ROOT"/sub1 "$LAB_ROOT"/sub2
fi

echo "[2/6] initdb (PostgreSQL $("$PG_BIN/postgres" --version | awk '{print $3}'))"
init_node publisher "$PORT_PUBLISHER" "
wal_level = logical
max_replication_slots = 20
max_wal_senders = 20
max_slot_wal_keep_size = -1
wal_sender_timeout = 30s
synchronous_commit = on
"
init_node sub1 "$PORT_SUB1" "
wal_level = replica
max_replication_slots = 10
max_worker_processes = 16
max_logical_replication_workers = 8
max_sync_workers_per_subscription = 2
"
init_node sub2 "$PORT_SUB2" "
wal_level = replica
max_replication_slots = 10
max_worker_processes = 16
max_logical_replication_workers = 8
max_sync_workers_per_subscription = 2
"

echo "[3/6] start"
for n in publisher sub1 sub2; do start_node "$n"; done

echo "[4/6] roles + schema on publisher"
psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d postgres -v ON_ERROR_STOP=1 -q <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'repl') THEN
    CREATE ROLE repl WITH LOGIN REPLICATION PASSWORD '$LAB_PASS';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lab') THEN
    CREATE ROLE lab WITH LOGIN PASSWORD '$LAB_PASS';
  END IF;
END
\$\$;
SQL

createdb -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres shop 2>/dev/null || true
psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop -v ON_ERROR_STOP=1 -q -f ./bootstrap.sql

echo "[5/6] seed 200k orders / 200k events"
psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop -v ON_ERROR_STOP=1 -q <<'SQL'
INSERT INTO shop.customers (email, name, region)
SELECT 'user' || g || '@example.test', 'user' || g,
       (ARRAY['seoul','suwon','busan','daegu','gwangju'])[1 + g % 5]
FROM generate_series(1, 5000) g;

INSERT INTO shop.orders (customer_id, status, amount, idempotency_key, payload)
SELECT 1 + (g % 5000), 'paid', (g % 90000) / 100.0, 'seed-' || g,
       repeat('o', 120)
FROM generate_series(1, 200000) g;

INSERT INTO shop.order_events (order_id, event_type, payload)
SELECT 1 + (g % 200000), 'seed_view', repeat('e', 120)
FROM generate_series(1, 200000) g;

ANALYZE;
SQL

echo "[6/6] subscriber schema + subscriptions"
for port in "$PORT_SUB1" "$PORT_SUB2"; do
  psql -h 127.0.0.1 -p "$port" -U postgres -d postgres -v ON_ERROR_STOP=1 -q <<SQL
DO \$\$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'repl') THEN
    CREATE ROLE repl WITH LOGIN REPLICATION PASSWORD '$LAB_PASS';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'lab') THEN
    CREATE ROLE lab WITH LOGIN PASSWORD '$LAB_PASS';
  END IF;
END
\$\$;
SQL
  createdb -h 127.0.0.1 -p "$port" -U postgres shop 2>/dev/null || true
  "$PG_BIN/pg_dump" -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop \
      --schema-only --no-publications --no-subscriptions \
    | psql -h 127.0.0.1 -p "$port" -U postgres -d shop -v ON_ERROR_STOP=1 -q
done

psql -h 127.0.0.1 -p "$PORT_SUB1" -U postgres -d shop -v ON_ERROR_STOP=1 -q <<SQL
CREATE SUBSCRIPTION sub1
  CONNECTION 'host=127.0.0.1 port=$PORT_PUBLISHER dbname=shop user=repl password=$LAB_PASS'
  PUBLICATION pub_shop
  WITH (copy_data = true, create_slot = true, slot_name = 'sub1_slot');
SQL

psql -h 127.0.0.1 -p "$PORT_SUB2" -U postgres -d shop -v ON_ERROR_STOP=1 -q <<SQL
CREATE SUBSCRIPTION sub2
  CONNECTION 'host=127.0.0.1 port=$PORT_PUBLISHER dbname=shop user=repl password=$LAB_PASS'
  PUBLICATION pub_shop
  WITH (copy_data = true, create_slot = true, slot_name = 'sub2_slot');
SQL

echo "waiting for initial copy ..."
for i in $(seq 1 120); do
  ready=$(psql -h 127.0.0.1 -p "$PORT_SUB1" -U postgres -d shop -tAc \
    "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate = 'r'")
  total=$(psql -h 127.0.0.1 -p "$PORT_SUB1" -U postgres -d shop -tAc \
    "SELECT count(*) FROM pg_subscription_rel")
  [[ "$ready" == "$total" && "$total" != "0" ]] && break
  sleep 1
done
for i in $(seq 1 120); do
  a=$(psql -h 127.0.0.1 -p "$PORT_SUB1" -U postgres -d shop -tAc "SELECT count(*) FROM shop.orders")
  b=$(psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop -tAc "SELECT count(*) FROM shop.orders")
  [[ "$a" == "$b" ]] && break
  sleep 1
done

psql -h 127.0.0.1 -p "$PORT_PUBLISHER" -U postgres -d shop -c \
  "SELECT slot_name, active, wal_status, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_insert_lsn(), confirmed_flush_lsn)) AS behind FROM pg_replication_slots;"
psql -h 127.0.0.1 -p "$PORT_SUB1" -U postgres -d shop -c \
  "SELECT (SELECT count(*) FROM shop.orders) AS orders, (SELECT count(*) FROM shop.order_events) AS events;"
echo "lab up: publisher :$PORT_PUBLISHER  sub1 :$PORT_SUB1  sub2 :$PORT_SUB2"
