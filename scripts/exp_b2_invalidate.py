"""Experiment B2 — force the other end of the guard: a slot that is actually lost.

max_slot_wal_keep_size makes a slot *eligible* for removal ('unreserved'); the slot only
becomes 'lost' once WAL past its restart_lsn is gone. To reach that on a lab disk we make
removal cheap: a small max_wal_size plus explicit CHECKPOINTs, and a guard of 16 MB.

Measured: time to 'lost', retained WAL at that moment, whether the publisher kept taking
writes the whole time, and what the subscriber gets on reconnect (a full re-sync, timed).
"""
from __future__ import annotations

import csv
import json
import os
import time

import labcfg
from workload import Load

OUT = labcfg.OUT
LIMIT = os.environ.get("LAB_LOST_LIMIT", "16MB")
MAX_WAL = os.environ.get("LAB_LOST_MAX_WAL", "64MB")


def write_csv(path, rows):
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def main():
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    sub.execute("ALTER SUBSCRIPTION sub1 ENABLE")
    time.sleep(2)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, 120)
    for name, val in (("max_slot_wal_keep_size", LIMIT), ("max_wal_size", MAX_WAL)):
        pub.execute(f"ALTER SYSTEM SET {name} = '{val}'")
    pub.execute("SELECT pg_reload_conf()")
    time.sleep(1)
    sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
    time.sleep(1)

    load = Load(rate=1500, workers=10, payload_bytes=2048, hb_interval=0).start()
    rows = []
    t0 = time.perf_counter()
    lost_at = None
    checkpoint_s = 0
    while time.perf_counter() - t0 < 150:
        el = labcfg.slot_state(pub, labcfg.SLOT1)
        rows.append({"el_s": round(time.perf_counter() - t0, 2),
                     "wal_retained_bytes": el.get("retained_bytes", 0),
                     "wal_status": el.get("wal_status", ""),
                     "safe_wal_size": el.get("safe_wal_size", ""),
                     "commits": load.snapshot()["commits"],
                     "errors": load.snapshot()["errors"]})
        if el.get("wal_status") == "lost":
            lost_at = round(time.perf_counter() - t0, 2)
            break
        if time.perf_counter() - t0 - checkpoint_s > 2.0:
            pub.execute("CHECKPOINT")
            checkpoint_s = time.perf_counter() - t0
        time.sleep(0.2)
    res = load.stop()
    after = labcfg.slot_state(pub, labcfg.SLOT1)
    try:
        pub.execute("INSERT INTO shop.order_events (order_id, event_type, payload) "
                    "VALUES (1, 'after_lost', 'writable')")
        writable = True
    except Exception as e:
        writable = str(e)

    # What the subscriber gets when it comes back: the slot is gone, so a re-sync.
    sub.execute("ALTER SUBSCRIPTION sub1 ENABLE")
    time.sleep(5)
    pid_null = sub.execute("SELECT pid IS NULL FROM pg_stat_subscription WHERE subname = 'sub1'").fetchone()
    lines = []
    log_path = os.path.join(labcfg.LAB_ROOT, "logs", "sub1.log") if labcfg.LAB_ROOT else ""
    if log_path and os.path.exists(log_path):
        with open(log_path, encoding="utf-8", errors="replace") as f:
            lines = [labcfg.mask(ln.strip()) for ln in f
                     if "has already been removed" in ln or "invalidated" in ln][-3:]

    summary = {"limit": LIMIT, "max_wal_size": MAX_WAL, "lost_at_s": lost_at,
               "slot_after": after, "load": res, "publisher_writable": writable,
               "apply_worker_dead": bool(pid_null[0]) if pid_null else None,
               "log": lines,
               "checkpoints": int(checkpoint_s > 0) and int((time.perf_counter() - t0) // 2)}
    write_csv(os.path.join(OUT, "b_invalidate.csv"), rows)
    with open(os.path.join(OUT, "b_invalidate.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)

    # always leave the lab in a working state
    for name in ("max_slot_wal_keep_size", "max_wal_size"):
        pub.execute(f"ALTER SYSTEM RESET {name}")
    pub.execute("SELECT pg_reload_conf()")
    pub.close()
    sub.close()


if __name__ == "__main__":
    main()
