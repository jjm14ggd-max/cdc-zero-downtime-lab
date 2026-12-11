"""Experiment B — what a stopped subscriber costs the publisher, and what stops it.

One run, four measured phases (CSV: b_slot.csv, summary: b_summary.json):

  B1  subscriber disabled, no guard (max_slot_wal_keep_size = -1)
      -> how fast the publisher's retained WAL grows, and whether writes slow down
  B2  subscriber re-enabled before any limit -> catch-up cost of the backlog
  B3  guard on (max_slot_wal_keep_size = 64MB, max_wal_size = 128MB so removal
      actually happens), subscriber disabled again
      -> when the slot leaves 'reserved', how much WAL the publisher holds, and
         whether the publisher keeps serving writes
  B4  subscriber re-enabled after the guard fired -> resume or re-sync, and what it costs

The measured quantity is WAL *retained for the slot*
(pg_current_wal_insert_lsn - restart_lsn), not the size of pg_wal: pg_wal is a
recycled ring and keeps its high-water mark, so it hides retention until the ring
has to grow.
"""
from __future__ import annotations

import csv
import json
import os
import subprocess
import threading
import time

import labcfg
from workload import Load

OUT = labcfg.OUT
LIMIT = os.environ.get("LAB_SLOT_LIMIT", "64MB")
MAX_WAL = os.environ.get("LAB_MAX_WAL", "128MB")


class Monitor(threading.Thread):
    def __init__(self, load: Load | None, period: float = 0.2):
        super().__init__(daemon=True)
        self.load = load
        self.period = period
        self.stop_flag = threading.Event()
        self.phase = "idle"
        self.rows: list[dict] = []
        self.pub = labcfg.conn(labcfg.PORT_P)

    def run(self):
        t0 = time.perf_counter()
        while not self.stop_flag.is_set():
            try:
                s = labcfg.slot_state(self.pub, labcfg.SLOT1)
                snap = self.load.snapshot() if self.load else {"commits": 0, "errors": 0}
                self.rows.append({
                    "phase": self.phase,
                    "el_s": round(time.perf_counter() - t0, 2),
                    "wal_retained_bytes": s.get("retained_bytes", 0),
                    "slot_behind_bytes": s.get("behind_bytes", 0),
                    "slot_active": s.get("active", ""),
                    "wal_status": s.get("wal_status", ""),
                    "safe_wal_size": s.get("safe_wal_size", ""),
                    "pg_wal_bytes": labcfg.wal_dir_bytes(self.pub),
                    "commits": snap["commits"],
                    "errors": snap["errors"],
                })
            except Exception as e:
                print("monitor:", e, flush=True)
            time.sleep(self.period)

    def close(self):
        try:
            self.pub.close()
        except Exception:
            pass


def write_csv(path, rows):
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def set_param(name: str, value: str | None):
    c = labcfg.conn(labcfg.PORT_P)
    if value is None:
        c.execute(f"ALTER SYSTEM RESET {name}")
    else:
        c.execute(f"ALTER SYSTEM SET {name} = '{value}'")
    c.execute("SELECT pg_reload_conf()")
    time.sleep(0.7)
    c.close()


def sub_enable(on: bool):
    c = labcfg.conn(labcfg.PORT_S1)
    c.execute(f"ALTER SUBSCRIPTION sub1 {'ENABLE' if on else 'DISABLE'}")
    c.close()


def wait_caught_up(timeout=240):
    pub = labcfg.conn(labcfg.PORT_P)
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        s = labcfg.slot_state(pub, labcfg.SLOT1)
        if not s.get("behind_bytes"):
            break
        time.sleep(0.1)
    el = time.perf_counter() - t0
    pub.close()
    return el


def load_phase(load: Load, mon: Monitor, phase: str, seconds: float,
               stop_when_status_changes: bool = False) -> dict:
    mon.phase = phase
    t0 = time.perf_counter()
    load.start()
    change_at = None
    before = mon.rows[-1] if mon.rows else None
    while time.perf_counter() - t0 < seconds:
        tail = mon.rows[-1] if mon.rows else None
        if stop_when_status_changes and tail and before is not None:
            if tail["wal_status"] != before["wal_status"]:
                change_at = round(time.perf_counter() - t0, 2)
                break
        time.sleep(0.1)
    res = load.stop()
    res["phase"] = phase
    res["seconds"] = round(time.perf_counter() - t0, 2)
    res["status_change_at_s"] = change_at
    return res


def slot_now():
    c = labcfg.conn(labcfg.PORT_P)
    s = labcfg.slot_state(c, labcfg.SLOT1)
    c.close()
    return s


def main():
    os.makedirs(OUT, exist_ok=True)
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    summary: dict = {}

    set_param("max_slot_wal_keep_size", None)
    set_param("max_wal_size", None)
    sub_enable(True)
    summary["catchup_start_s"] = round(wait_caught_up(), 2)

    load = Load(rate=1500, workers=12, payload_bytes=2048, hb_interval=0)
    mon = Monitor(load)
    mon.start()
    time.sleep(0.5)

    # B1 — no guard
    sub_enable(False)
    time.sleep(0.5)
    r1 = load_phase(load, mon, "b1_unguarded", 30)
    s1 = slot_now()
    r1["retained_bytes_at_end"] = s1.get("retained_bytes")
    r1["growth_MBps"] = round((s1.get("retained_bytes") or 0) / 1e6 / max(r1["seconds"], 0.1), 2)
    summary["b1"] = r1

    # B2 — catch up while the data is still there
    backlog = s1.get("retained_bytes") or 0
    t0 = time.perf_counter()
    sub_enable(True)
    summary["b2_catchup_s"] = round(wait_caught_up(), 2)
    summary["b2_backlog_MB"] = round(backlog / 1e6, 1)
    summary["b2_drain_MBps"] = round(backlog / 1e6 / max(summary["b2_catchup_s"], 0.1), 1)

    # B3 — guard on, subscriber down again
    set_param("max_slot_wal_keep_size", LIMIT)
    set_param("max_wal_size", MAX_WAL)
    sub_enable(False)
    time.sleep(1)
    r3 = load_phase(load, mon, "b3_guarded", 75, stop_when_status_changes=True)
    s3 = slot_now()
    r3["slot_after"] = {k: v for k, v in s3.items()}
    summary["b3"] = r3
    summary["b3_limit"] = LIMIT
    summary["b3_max_wal_size"] = MAX_WAL

    # publisher still serving writes while the slot is past its limit?
    try:
        pub.execute("INSERT INTO shop.order_events (order_id, event_type, payload) "
                    "VALUES (1, 'after_limit', 'still writable')")
        summary["b3_publisher_writable"] = True
    except Exception as e:
        summary["b3_publisher_writable"] = False
        summary["b3_publisher_error"] = str(e)

    # B4 — resume or re-sync
    t0 = time.perf_counter()
    sub_enable(True)
    time.sleep(5)
    pid_null = sub.execute("SELECT pid IS NULL FROM pg_stat_subscription WHERE subname = 'sub1'").fetchone()
    log_path = os.path.join(labcfg.LAB_ROOT, "logs", "sub1.log") if labcfg.LAB_ROOT else ""
    lines = []
    if log_path and os.path.exists(log_path):
        with open(log_path, encoding="utf-8", errors="replace") as f:
            lines = [labcfg.mask(ln.strip()) for ln in f
                     if "has already been removed" in ln or "could not start WAL streaming" in ln][-3:]
    s4 = slot_now()
    summary["b4"] = {
        "apply_worker_dead": bool(pid_null[0]) if pid_null else None,
        "slot_after_resume": s4,
        "log": lines,
        "resumed": bool(not pid_null[0]) if pid_null else None,
    }

    # If it still resumes, let it drain; otherwise pay for a full re-sync.
    resynced = False
    if not summary["b4"]["resumed"]:
        t0 = time.perf_counter()
        try:
            sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
            sub.execute("ALTER SUBSCRIPTION sub1 SET (slot_name = NONE)")
            sub.execute("DROP SUBSCRIPTION sub1")
            pub.execute("SELECT pg_drop_replication_slot('sub1_slot') "
                        "WHERE EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'sub1_slot')")
            sub.execute("DROP SCHEMA shop CASCADE")
        except Exception as e:
            print("teardown:", e, flush=True)
        dump = subprocess.run(
            ["pg_dump", "-h", "127.0.0.1", "-p", str(labcfg.PORT_P), "-U", "postgres", "-d", "shop",
             "--schema-only", "--no-publications", "--no-subscriptions"],
            capture_output=True, text=True, env={**os.environ, "PGPASSWORD": labcfg.PASS})
        sub.execute(dump.stdout)
        sub.execute(
            f"CREATE SUBSCRIPTION sub1 CONNECTION 'host=127.0.0.1 port={labcfg.PORT_P} "
            f"dbname=shop user=repl password={labcfg.PASS}' PUBLICATION pub_shop "
            f"WITH (copy_data = true, create_slot = true, slot_name = 'sub1_slot')")
        while time.perf_counter() - t0 < 600:
            rel = sub.execute("SELECT count(*) FROM pg_subscription_rel WHERE srsubstate <> 'r'").fetchone()[0]
            if rel == 0:
                break
            time.sleep(0.5)
        summary["b4"]["resync_s"] = round(time.perf_counter() - t0, 2)
        summary["b4"]["resync_rows"] = int(labcfg.q1(sub, "SELECT count(*) FROM shop.order_events"))
        resynced = True
    else:
        summary["b4"]["drain_s"] = round(wait_caught_up(), 2)

    mon.stop_flag.set()
    mon.join(timeout=3)
    mon.close()
    write_csv(os.path.join(OUT, "b_slot.csv"), mon.rows)
    summary["resynced"] = resynced
    with open(os.path.join(OUT, "b_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)

    set_param("max_slot_wal_keep_size", None)
    set_param("max_wal_size", None)
    pub.close()
    sub.close()


if __name__ == "__main__":
    main()
