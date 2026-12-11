"""Experiment D1 — unplanned failover: the publisher dies, no freeze, no drain.

Planned cutover (experiment C) freezes the publisher first, so nothing is lost.
A real failure has no freeze: the publisher stops mid-write, the app keeps
retrying with the same idempotency keys, and whatever WAL had not reached the
subscriber yet is gone for good.

What is measured, per round (d1_round_<name>.json, d1_events_<name>.csv):
  crash_to_detect_ms   publisher stops -> operator notices (3 failed connects)
  detect_delay_s       configured wait before promoting (default 5 s, an
                       explicit assumption, not a measurement)
  promote_ms           disable subscription / detach slot on the new primary
  seqsync_ms           set sequences from max(id) on the subscriber — the
                       publisher is dead, so its sequence values are unreadable
  first_write_ms       re-point -> first successful commit from the app
  downtime_ms          crash -> first successful commit on the new primary
  lost_keys            keys the app committed on the old primary that never
                       arrived on the new one
  dup_failures         insert failures on the new primary after promotion

The key difference from experiment C is the sequence sync: C reads
last_value from the live publisher. Here the publisher is dead, so the only
safe source is max(id) on the subscriber. setval(max(id), true) makes the
next value max(id) + 1, which cannot collide with rows that did arrive.

Restore: the old publisher is left STOPPED and the new primary is sub1
(:15433). This script does not try to re-join them — that would be a second
experiment (replication back the other way). To rebuild the lab from
scratch, run: bash scripts/setup_cluster.sh

Run only in the lab: this script intentionally kills the publisher with
pg_ctl -m immediate stop.
"""
from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
import time

import labcfg
from exp_c_cutover import AppRunner, OutboxRelay, reset_round, SEQ_TABLES

OUT = labcfg.OUT


def pg_bin() -> str:
    if os.environ.get("PG_BIN"):
        return os.environ["PG_BIN"]
    import pgserver
    return os.path.join(os.path.dirname(pgserver.__file__), "pginstall", "bin")


def lab_dir(name: str) -> str:
    base = labcfg.LAB_ROOT or os.path.join(os.getcwd(), "run")
    return os.path.join(base, name)


def events_csv(path, events):
    if not events:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["t_ms", "step", "detail"])
        w.writeheader()
        w.writerows(events)


def crash_publisher() -> dict:
    """Stop the publisher like a power loss: immediate, no checkpoint."""
    ctl = os.path.join(pg_bin(), "pg_ctl")
    r = subprocess.run([ctl, "-D", lab_dir("publisher"), "-m", "immediate", "stop"],
                       capture_output=True, text=True, timeout=120)
    if r.returncode != 0:
        raise RuntimeError(f"pg_ctl stop failed: {r.stderr.strip()[:300]}")
    return {"pg_ctl_stdout": r.stdout.strip()[:200]}


def detect_crash(timeout: float = 30.0) -> dict:
    """Poll the publisher until 3 consecutive connects fail."""
    fails = 0
    first_fail = None
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        try:
            c = labcfg.conn(labcfg.PORT_P, connect_timeout=2)
            c.close()
            fails = 0
        except Exception:
            if first_fail is None:
                first_fail = time.perf_counter()
            fails += 1
            if fails >= 3:
                return {"detect_ms": round((time.perf_counter() - t0) * 1000, 1),
                        "first_fail_ms": round((first_fail - t0) * 1000, 1)}
        time.sleep(0.1)
    raise RuntimeError("publisher still reachable after crash — did pg_ctl stop fail?")


def sync_sequences_from_max(sub) -> dict:
    """setval from max(id) on the subscriber; the publisher is dead."""
    vals = {}
    for t in SEQ_TABLES:
        mx = int(sub.execute(f"SELECT coalesce(max(id), 0) FROM shop.{t}").fetchone()[0])
        if mx > 0:
            sub.execute(f"SELECT setval('shop.{t}_id_seq', %s, true)", (mx,))
        else:
            sub.execute(f"SELECT setval('shop.{t}_id_seq', 1, false)")
        vals[t] = mx
    return vals


def verify_failover(sub, app: AppRunner, crash_at: float,
                    pub_count_before: int, repoint_at: float | None) -> dict:
    q = ("SELECT count(*)::bigint, coalesce(md5(string_agg(idempotency_key, ',' "
         "ORDER BY idempotency_key)),'') FROM shop.orders")
    s_cnt, s_md5 = sub.execute(q).fetchone()
    committed_before = [k for k, t in app.ok if t <= crash_at]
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
    expected = (pub_count_before or 0) + post
    return {"old_count_before_crash": pub_count_before, "new_count": s_cnt,
            "post_failover_writes": post, "expected_new_count": expected,
            "count_matches": s_cnt == expected, "new_md5": s_md5,
            "app_keys_before_crash": len(committed_before),
            "lost_keys": missing, "duplicate_keys": dup,
            "sequence_test_insert": seq_test}


def run_round(name: str, detect_delay_s: float = 5.0) -> dict:
    os.makedirs(OUT, exist_ok=True)
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    events: list[dict] = []
    t_round = time.perf_counter()

    def ev(step, detail=""):
        events.append({"t_ms": round((time.perf_counter() - t_round) * 1000, 1),
                       "step": step, "detail": detail})

    rebuild_s = reset_round(pub, sub)
    ev("rebuild", f"subscriber re-synced in {rebuild_s:.1f}s")
    pub.close()

    app = AppRunner(labcfg.PORT_P, rate=200)
    relay = OutboxRelay(labcfg.PORT_P, os.path.join(OUT, f"d1_sink_{name}.jsonl"))
    app.start()
    relay.start()
    time.sleep(4)
    pub = labcfg.conn(labcfg.PORT_P)
    pub_count_before = int(pub.execute("SELECT count(*) FROM shop.orders").fetchone()[0])
    ev("steady", f"publisher rows before crash: {pub_count_before}")
    pub.close()

    # 1. crash — no freeze, no drain, no warning
    t_crash = time.perf_counter()
    crash_info = crash_publisher()
    ev("crash", f"pg_ctl -m immediate stop ({crash_info['pg_ctl_stdout'][:80]})")

    # 2. detect
    det = detect_crash()
    crash_to_detect_ms = round((time.perf_counter() - t_crash) * 1000, 1)
    ev("detect", f"crash->detect {crash_to_detect_ms} ms "
                 f"(first failed connect {det['first_fail_ms']} ms after detect start)")

    # 3. configured operator delay (assumption, reported as such)
    elapsed = time.perf_counter() - t_crash
    if detect_delay_s > elapsed:
        time.sleep(detect_delay_s - elapsed)
    ev("detect_delay", f"configured {detect_delay_s}s before promoting")

    # 4. promote the subscriber
    t3 = time.perf_counter()
    sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
    sub.execute("ALTER SUBSCRIPTION sub1 SET (slot_name = NONE)")
    sub.execute("DROP SUBSCRIPTION sub1")
    sub.execute("ALTER SYSTEM RESET default_transaction_read_only")
    sub.execute("SELECT pg_reload_conf()")
    promote_ms = round((time.perf_counter() - t3) * 1000, 1)
    ev("promote", f"{promote_ms} ms")

    # 5. sequence sync from max(id) — the publisher is dead, its sequences are gone
    t4 = time.perf_counter()
    vals = sync_sequences_from_max(sub)
    seqsync_ms = round((time.perf_counter() - t4) * 1000, 1)
    ev("sequences", f"{seqsync_ms} ms from max(id): {vals}")

    # 6. re-point the app (and the outbox relay) to the new primary
    app.repoint(labcfg.PORT_S1)
    relay.repoint(labcfg.PORT_S1)
    t5 = time.perf_counter()
    while app.first_ok_after_repoint is None and time.perf_counter() - t5 < 10:
        time.sleep(0.01)
    first_write_ms = (round((app.first_ok_after_repoint - t5) * 1000, 1)
                      if app.first_ok_after_repoint else None)
    ev("repoint", f"first write after {first_write_ms} ms")

    time.sleep(3)
    app.stop_flag.set()
    relay.stop_flag.set()
    app.join(timeout=5)
    relay.join(timeout=5)

    ver = verify_failover(sub, app, t_crash, pub_count_before, app.repoint_at)
    ev("verify", json.dumps(ver, ensure_ascii=False))
    downtime_ms = (round((app.first_ok_after_repoint - t_crash) * 1000, 1)
                   if app.first_ok_after_repoint else None)

    res = {
        "round": name, "mode": "failover",
        "rebuild_s": round(rebuild_s, 1),
        "detect_delay_s": detect_delay_s,
        "crash_to_detect_ms": crash_to_detect_ms,
        "promote_ms": promote_ms, "seqsync_ms": seqsync_ms,
        "first_write_ms": first_write_ms, "downtime_ms": downtime_ms,
        "app_commits": len(app.ok), "app_failures": app.failures,
        "dup_failures": app.dup_failures, "last_error": app.last_error,
        "outbox_published": len(relay.published), "outbox_dups": relay.dups,
        "verify": ver, "round_wall_s": round(time.perf_counter() - t_round, 1),
        "restore": "old publisher left STOPPED; new primary is sub1 (:15433). "
                   "Rebuild with: bash scripts/setup_cluster.sh",
    }
    events_csv(os.path.join(OUT, f"d1_events_{name}.csv"), events)
    with open(os.path.join(OUT, f"d1_round_{name}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(json.dumps({k: v for k, v in res.items() if k != "verify"}, ensure_ascii=False), flush=True)
    sub.close()
    return res


def main():
    specs = sys.argv[1:] or ["failover_r1"]
    delay = float(os.environ.get("LAB_FAILOVER_DETECT_S", "5.0"))
    for spec in specs:
        run_round(spec, detect_delay_s=delay)


if __name__ == "__main__":
    main()
