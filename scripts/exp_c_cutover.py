"""Experiment C — planned cutover: freeze, drain, sync sequences, promote, re-point.

What is measured, per round (c_round_<name>.json, c_events_<name>.csv):
  freeze_ms      ALTER SYSTEM default_transaction_read_only=on + reload -> first rejected write
  drain_ms       until the slot has nothing left to send (all commits applied)
  seqsync_ms     copy the 6 sequence values from the old primary to the new one
  promote_ms     disable subscription / detach slot on the new primary
  first_write_ms re-point -> first successful commit from the app
  total_ms       freeze start -> first successful commit
  lost_keys      keys the app committed on the old primary that are missing on the new one
  dup_failures   insert failures on the new primary (sequence not synced => duplicate key)

Ablations show what each step is worth:
  --no-freeze     skip read-only + drain (promote while writes continue)
  --no-seq        skip the sequence sync
Round names: safe_r1.., nofreeze_r1, noseq_r1, naive_r1.
"""
from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
import threading
import time

import labcfg
from workload import AppClient

OUT = labcfg.OUT
SEQ_TABLES = ["customers", "orders", "order_events", "sessions", "outbox", "hb"]


def tnow() -> float:
    return time.perf_counter()


def events_csv(path, events):
    if not events:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["t_ms", "step", "detail"])
        w.writeheader()
        w.writerows(events)


class AppRunner(threading.Thread):
    """The service: one writer, retries forever with the same idempotency key."""

    def __init__(self, port: int, rate: float = 200.0):
        super().__init__(daemon=True)
        self.port = port
        self.rate = rate
        self.stop_flag = threading.Event()
        self.client: AppClient | None = None
        self.ok: list[tuple[str, float]] = []
        self.attempts = 0
        self.failures = 0
        self.dup_failures = 0
        self.last_error = ""
        self.repoint_at: float | None = None
        self.first_ok_after_repoint: float | None = None
        self.lock = threading.Lock()

    def repoint(self, port: int):
        self.port = port
        self.repoint_at = tnow()
        if self.client:
            self.client.close()
            self.client = None

    def run(self):
        interval = 1.0 / self.rate
        nxt = tnow()
        seq = 0
        run_id = f"{int(time.time() * 1000) % 100000000}"
        while not self.stop_flag.is_set():
            now = tnow()
            if now < nxt:
                time.sleep(min(nxt - now, 0.02))
                continue
            nxt = max(nxt + interval, now - 0.2)
            seq += 1
            key = f"cut-{run_id}-{seq}"
            deadline = tnow() + 10.0
            while not self.stop_flag.is_set() and tnow() < deadline:
                try:
                    if self.client is None or self.client.port != self.port:
                        if self.client:
                            self.client.close()
                        self.client = AppClient(self.port)
                    self.client.write(key)
                    t = tnow()
                    with self.lock:
                        self.ok.append((key, t))
                        if self.repoint_at and self.first_ok_after_repoint is None:
                            self.first_ok_after_repoint = t
                    break
                except Exception as e:
                    with self.lock:
                        self.attempts += 1
                        self.failures += 1
                        self.last_error = f"{type(e).__name__}: {str(e).splitlines()[0][:120]}"
                        if "duplicate key" in str(e):
                            self.dup_failures += 1
                    if self.client:
                        self.client.close()
                        self.client = None
                    time.sleep(0.01)


class OutboxRelay(threading.Thread):
    """Drains shop.outbox to an append-only sink, exactly once per idempotency key."""

    def __init__(self, port: int, sink_path: str):
        super().__init__(daemon=True)
        self.port = port
        self.sink_path = sink_path
        self.stop_flag = threading.Event()
        self.published: list[str] = []
        self.seen: set[str] = set()
        self.dups = 0
        self.lock = threading.Lock()
        self.conn = None

    def repoint(self, port: int):
        self.port = port
        if self.conn:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def run(self):
        backoff = 0.02
        while not self.stop_flag.is_set():
            try:
                if self.conn is None:
                    self.conn = labcfg.conn(self.port, user=labcfg.APP, app="relay")
                rows = self.conn.execute(
                    "WITH picked AS (SELECT id FROM shop.outbox WHERE processed_at IS NULL "
                    "  ORDER BY id LIMIT 50 FOR UPDATE SKIP LOCKED) "
                    "UPDATE shop.outbox o SET processed_at = now() FROM picked p "
                    "WHERE o.id = p.id RETURNING o.idempotency_key").fetchall()
                if rows:
                    with open(self.sink_path, "a", encoding="utf-8") as f:
                        for (k,) in rows:
                            with self.lock:
                                if k in self.seen:
                                    self.dups += 1
                                self.seen.add(k)
                                self.published.append(k)
                            f.write(k + "\n")
                    backoff = 0.02
                else:
                    time.sleep(0.05)
            except Exception:
                if self.conn:
                    try:
                        self.conn.close()
                    except Exception:
                        pass
                    self.conn = None
                time.sleep(max(backoff, 0.05))
                backoff = min(backoff * 2, 0.5)


def dump_schema() -> str:
    r = subprocess.run(
        ["pg_dump", "-h", "127.0.0.1", "-p", str(labcfg.PORT_P), "-U", "postgres", "-d", "shop",
         "--schema-only", "--no-publications", "--no-subscriptions"],
        capture_output=True, text=True, env={**os.environ, "PGPASSWORD": labcfg.PASS})
    if r.returncode != 0:
        raise RuntimeError(r.stderr)
    return r.stdout


def reset_round(pub, sub) -> float:
    """Put the pair back to 'publisher live, subscriber empty but current'."""
    t0 = tnow()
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
    sub.execute(dump_schema())
    sub.execute(
        f"CREATE SUBSCRIPTION sub1 CONNECTION 'host=127.0.0.1 port={labcfg.PORT_P} "
        f"dbname=shop user=repl password={labcfg.PASS}' PUBLICATION pub_shop "
        f"WITH (copy_data = true, create_slot = true, slot_name = 'sub1_slot')")
    while tnow() - t0 < 300:
        notready = sub.execute("SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'").fetchone()[0]
        if notready == 0:
            break
        time.sleep(0.3)
    c = labcfg.conn(labcfg.PORT_P)
    labcfg.wait_stream_idle(c, labcfg.SLOT1, timeout=120)
    c.close()
    return tnow() - t0


def baseline(pub) -> float:
    """Reset measured data to a known size so every round starts from the same shape."""
    t0 = tnow()
    pub.execute("ALTER SYSTEM RESET default_transaction_read_only")
    pub.execute("SELECT pg_reload_conf()")
    time.sleep(0.3)
    pub.execute("TRUNCATE shop.orders, shop.order_events, shop.sessions, shop.outbox, shop.hb "
                "RESTART IDENTITY")
    pub.execute(
        "INSERT INTO shop.orders (customer_id, status, amount, idempotency_key, payload) "
        "SELECT 1 + (g % 5000), 'paid', (g % 90000) / 100.0, 'seed-' || g, repeat('o', 120) "
        "FROM generate_series(1, 200000) g")
    pub.execute(
        "INSERT INTO shop.order_events (order_id, event_type, payload) "
        "SELECT 1 + (g % 200000), 'seed_view', repeat('e', 120) "
        "FROM generate_series(1, 200000) g")
    pub.execute("ANALYZE")
    return tnow() - t0


def sync_sequences(pub, sub) -> dict:
    vals = {}
    for t in SEQ_TABLES:
        row = pub.execute(f"SELECT last_value, is_called FROM shop.{t}_id_seq").fetchone()
        if not row:
            continue
        last, called = row
        sub.execute(f"SELECT setval('shop.{t}_id_seq', %s, %s)", (last, called))
        vals[t] = int(last)
    return vals


def verify(pub, sub, app: AppRunner, freeze_at: float | None,
           pub_count_before_promote: int, repoint_at: float | None) -> dict:
    q = ("SELECT count(*)::bigint, coalesce(md5(string_agg(idempotency_key, ',' "
         "ORDER BY idempotency_key)),'') FROM shop.orders")
    p_cnt, p_md5 = pub.execute(q).fetchone()
    s_cnt, s_md5 = sub.execute(q).fetchone()
    committed_before = [k for k, t in app.ok if freeze_at is None or t <= freeze_at]
    missing = 0
    if committed_before:
        chunk = 500
        for i in range(0, len(committed_before), chunk):
            part = committed_before[i:i + chunk]
            missing += sub.execute(
                "SELECT count(*) FROM (SELECT unnest(%s::text[]) AS k) x "
                "WHERE NOT EXISTS (SELECT 1 FROM shop.orders o WHERE o.idempotency_key = x.k)",
                (part,)).fetchone()[0]
    dup = sub.execute("SELECT count(*) FROM (SELECT idempotency_key FROM shop.orders "
                      "GROUP BY 1 HAVING count(*) > 1) d").fetchone()[0]
    seq_test = None
    try:
        row = sub.execute("INSERT INTO shop.orders (customer_id, status, amount, idempotency_key) "
                          "VALUES (1, 'seqtest', 1.0, %s) RETURNING id",
                          (f"seqtest-{time.time()}",)).fetchone()
        seq_test = int(row[0])
    except Exception as e:
        seq_test = f"FAILED: {type(e).__name__}"
    post = len([k for k, t in app.ok if repoint_at is not None and t > repoint_at])
    expected = (pub_count_before_promote or 0) + post
    return {"old_count": p_cnt, "new_count": s_cnt,
            "pub_count_before_promote": pub_count_before_promote,
            "post_cutover_writes": post,
            "expected_new_count": expected,
            "count_matches": s_cnt == expected,
            "old_md5": p_md5, "new_md5": s_md5,
            "app_keys_before_freeze": len(committed_before),
            "lost_keys": missing, "duplicate_keys": dup, "sequence_test_insert": seq_test}


def run_round(name: str, no_freeze: bool = False, no_seq: bool = False) -> dict:
    os.makedirs(OUT, exist_ok=True)
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    events: list[dict] = []
    t_round = tnow()

    def ev(step, detail=""):
        events.append({"t_ms": round((tnow() - t_round) * 1000, 1), "step": step, "detail": detail})

    rebuild_s = reset_round(pub, sub)
    ev("rebuild", f"subscriber re-synced in {rebuild_s:.1f}s")

    app = AppRunner(labcfg.PORT_P, rate=200)
    relay = OutboxRelay(labcfg.PORT_P, os.path.join(OUT, f"c_sink_{name}.jsonl"))
    app.start()
    relay.start()
    time.sleep(4)

    # 1. freeze
    t_freeze = None
    freeze_ms = None
    if not no_freeze:
        t0 = tnow()
        t_freeze = t0
        pub.execute("ALTER SYSTEM SET default_transaction_read_only = on")
        pub.execute("SELECT pg_reload_conf()")
        rejected = None
        while tnow() - t0 < 5:
            try:
                pub.execute("INSERT INTO shop.order_events (order_id, event_type, payload) "
                            "VALUES (1, 'freeze_probe', 'x')")
                time.sleep(0.005)
            except Exception:
                rejected = tnow()
                break
        freeze_ms = round(((rejected or tnow()) - t0) * 1000, 1) if rejected else None
        ev("freeze", f"read_only effect {freeze_ms} ms, rejected={rejected is not None}")

        # 2. drain: nothing left in the slot
        t1 = tnow()
        behind = None
        while tnow() - t1 < 60:
            behind = labcfg.slot_behind(pub, labcfg.SLOT1)
            if not behind:
                break
            time.sleep(0.01)
        drain_ms = round((tnow() - t1) * 1000, 1)
        ev("drain", f"{drain_ms} ms, behind={behind}")
    else:
        drain_ms = None
        ev("freeze", "skipped (ablation)")

    # how many rows the old primary had when it stopped taking writes
    pub_count_before_promote = int(pub.execute("SELECT count(*) FROM shop.orders").fetchone()[0])
    ev("pub_rows_at_promote", str(pub_count_before_promote))

    # 3. sequence sync
    t2 = tnow()
    if not no_seq:
        vals = sync_sequences(pub, sub)
        seqsync_ms = round((tnow() - t2) * 1000, 1)
        ev("sequences", f"{seqsync_ms} ms {vals}")
    else:
        seqsync_ms = None
        ev("sequences", "skipped (ablation)")

    # 4. promote the subscriber
    t3 = tnow()
    sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
    sub.execute("ALTER SUBSCRIPTION sub1 SET (slot_name = NONE)")
    sub.execute("DROP SUBSCRIPTION sub1")
    sub.execute("ALTER SYSTEM RESET default_transaction_read_only")
    sub.execute("SELECT pg_reload_conf()")
    promote_ms = round((tnow() - t3) * 1000, 1)
    ev("promote", f"{promote_ms} ms")

    # 5. re-point the app (and the outbox relay) to the new primary
    app.repoint(labcfg.PORT_S1)
    relay.repoint(labcfg.PORT_S1)
    t4 = tnow()
    while app.first_ok_after_repoint is None and tnow() - t4 < 10:
        time.sleep(0.01)
    first_write_ms = round((app.first_ok_after_repoint - t4) * 1000, 1) if app.first_ok_after_repoint else None
    ev("repoint", f"first write after {first_write_ms} ms")

    time.sleep(3)
    app.stop_flag.set()
    relay.stop_flag.set()
    app.join(timeout=5)
    relay.join(timeout=5)

    ver = verify(pub, sub, app, t_freeze, pub_count_before_promote, app.repoint_at)
    ev("verify", json.dumps(ver, ensure_ascii=False))

    # the old primary must stop retaining WAL for a slot that no longer has a consumer
    pub.execute("SELECT pg_drop_replication_slot('sub1_slot') WHERE EXISTS "
                "(SELECT 1 FROM pg_replication_slots WHERE slot_name = 'sub1_slot')")

    total_ms = round((tnow() - t_round) * 1000, 1)
    res = {
        "round": name, "mode": ("naive" if no_freeze and no_seq else
                                "no_freeze" if no_freeze else
                                "no_seq" if no_seq else "safe"),
        "rebuild_s": round(rebuild_s, 1),
        "freeze_ms": freeze_ms, "drain_ms": drain_ms, "seqsync_ms": seqsync_ms,
        "promote_ms": promote_ms, "first_write_ms": first_write_ms,
        "cutover_ms": round((app.first_ok_after_repoint - t_freeze) * 1000, 1)
        if (app.first_ok_after_repoint and t_freeze) else None,
        "app_commits": len(app.ok), "app_failures": app.failures,
        "dup_failures": app.dup_failures, "last_error": app.last_error,
        "outbox_published": len(relay.published), "outbox_dups": relay.dups,
        "verify": ver, "round_wall_s": round((tnow() - t_round) / 1.0, 1),
    }
    events_csv(os.path.join(OUT, f"c_events_{name}.csv"), events)
    with open(os.path.join(OUT, f"c_round_{name}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(json.dumps({k: v for k, v in res.items() if k != "verify"}, ensure_ascii=False), flush=True)
    pub.close()
    sub.close()
    return res


MODES = {
    "safe": {},
    "nofreeze": {"no_freeze": True},
    "noseq": {"no_seq": True},
    "naive": {"no_freeze": True, "no_seq": True},
}


def main():
    specs = sys.argv[1:] or ["safe_r1"]
    if os.environ.get("LAB_BASELINE") == "1":
        p = labcfg.conn(labcfg.PORT_P)
        print("baseline reset:", round(baseline(p), 2), "s", flush=True)
        p.close()
    for spec in specs:
        name, mode = spec.split(":")[:2]
        run_round(name, **MODES[mode])


if __name__ == "__main__":
    main()
