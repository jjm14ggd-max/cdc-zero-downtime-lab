"""Reset the pair to 'publisher live, subscriber empty but current'.

Used after a cutover round (the subscription is dropped when the subscriber is promoted)
and before a benchmark run. It re-creates the subscriber schema from the publisher with
pg_dump --schema-only and then copies data through a fresh subscription, which is what
teams do when they re-seed a replica.
"""
from __future__ import annotations

import os
import subprocess
import sys
import time

import labcfg


def rebuild(timeout: float = 300) -> float:
    t0 = time.perf_counter()
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    pub.execute("ALTER SYSTEM RESET default_transaction_read_only")
    pub.execute("SELECT pg_reload_conf()")
    time.sleep(0.3)
    if sub.execute("SELECT 1 FROM pg_subscription WHERE subname = 'sub1'").fetchone():
        sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
        sub.execute("ALTER SUBSCRIPTION sub1 SET (slot_name = NONE)")
        sub.execute("DROP SUBSCRIPTION sub1")
    pub.execute("SELECT pg_drop_replication_slot('sub1_slot') WHERE EXISTS "
                "(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'sub1_slot')")
    sub.execute("DROP SCHEMA IF EXISTS shop CASCADE")
    dump = subprocess.run(
        ["pg_dump", "-h", "127.0.0.1", "-p", str(labcfg.PORT_P), "-U", "postgres", "-d", "shop",
         "--schema-only", "--no-publications", "--no-subscriptions"],
        capture_output=True, text=True, env={**os.environ, "PGPASSWORD": labcfg.PASS})
    if dump.returncode != 0:
        raise RuntimeError(dump.stderr)
    sub.execute(dump.stdout)
    sub.execute(
        f"CREATE SUBSCRIPTION sub1 CONNECTION 'host=127.0.0.1 port={labcfg.PORT_P} "
        f"dbname=shop user=repl password={labcfg.PASS}' PUBLICATION pub_shop "
        f"WITH (copy_data = true, create_slot = true, slot_name = 'sub1_slot')")
    while time.perf_counter() - t0 < timeout:
        notready = sub.execute(
            "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'").fetchone()[0]
        if notready == 0:
            break
        time.sleep(0.3)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    pub.close()
    sub.close()
    return time.perf_counter() - t0


if __name__ == "__main__":
    print(f"subscriber re-synced in {rebuild():.1f}s")
    sys.exit(0)
