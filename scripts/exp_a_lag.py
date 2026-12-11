"""Experiment A — replication lag and apply throughput under a paced write load.

For each run: publish at a fixed rate, sample every 100 ms what the publisher has
written / what the slot still holds / what the subscriber has applied, and measure
end-to-end latency with heartbeat rows (commit -> visible on the subscriber).

Output (LAB_OUT):
    a_<run>.csv        one row per 100 ms sample
    a_hb_<run>.csv     one row per heartbeat: commit -> visible latency in ms
    a_runs.json        per-run summary produced at the end of the run
    logs/a_<run>.log   stdout of the run
"""
from __future__ import annotations

import csv
import json
import os
import sys
import threading
import time

import labcfg
from workload import Load

OUT = labcfg.OUT
WARMUP = 4.0

PROBE_SQL = [
    "ALTER TABLE shop.hb ADD COLUMN IF NOT EXISTS t_applied timestamptz",
    """CREATE OR REPLACE FUNCTION shop.hb_stamp() RETURNS trigger AS $$
       BEGIN NEW.t_applied := clock_timestamp(); RETURN NEW; END $$ LANGUAGE plpgsql""",
    "DROP TRIGGER IF EXISTS hb_stamp ON shop.hb",
    "CREATE TRIGGER hb_stamp BEFORE INSERT ON shop.hb "
    "FOR EACH ROW EXECUTE FUNCTION shop.hb_stamp()",
    # The apply worker runs with session_replication_role = replica, so a plain trigger
    # never fires on replicated rows. REPLICA marks it to run exactly there (and only there).
    "ALTER TABLE shop.hb ENABLE REPLICA TRIGGER hb_stamp",
]


def ensure_probe(c):
    """Timestamp the heartbeat row inside the apply worker.

    Without this, 'lag' would be measured when the sampler happens to read the row,
    which folds up to one sampling period into every number. The trigger runs in the
    apply worker's transaction, so t_applied - t_send is commit -> applied.
    """
    for sql in PROBE_SQL:
        c.execute(sql)


class Sampler(threading.Thread):
    def __init__(self, run: str, load: Load, seconds: float, hb_from: int, period: float = 0.1):
        super().__init__(daemon=True)
        self.run_name = run
        self.load = load
        self.seconds = seconds
        self.hb_from = hb_from
        self.period = period
        self.stop_flag = threading.Event()
        self.drained = threading.Event()
        self.commits_at_stop = None
        self.pub = labcfg.conn(labcfg.PORT_P)
        self.sub = labcfg.conn(labcfg.PORT_S1)
        self.rows: list[dict] = []
        self.hb_rows: list[dict] = []
        self.drain_s = None
        self.t0 = None

    def run(self):
        self.t0 = time.perf_counter()
        last_hb = self.hb_from
        while not self.stop_flag.is_set():
            el = time.perf_counter() - self.t0
            phase = "warmup" if el < WARMUP else "steady"
            if el > self.seconds:
                phase = "drain"
            try:
                snap = self.load.snapshot()
                s1 = labcfg.slot_state(self.pub, labcfg.SLOT1)
                s2 = labcfg.slot_state(self.pub, labcfg.SLOT2)
                ins = labcfg.sub_applied(self.sub, "order_events")
                hb = self.sub.execute(
                    "SELECT id, extract(epoch FROM (t_applied - t_send)) * 1000 "
                    "FROM shop.hb WHERE id > %s AND t_applied IS NOT NULL ORDER BY id",
                    (last_hb,)).fetchall()
                for hid, lag in hb:
                    self.hb_rows.append({"run": self.run_name, "hb_id": int(hid),
                                         "lag_ms": round(float(lag), 2), "phase": phase})
                    last_hb = max(last_hb, int(hid))
                lag_last = round(float(hb[-1][1]), 2) if hb else ""
                self.rows.append({
                    "run": self.run_name, "el_s": round(el, 2), "phase": phase,
                    "commits": snap["commits"],
                    "pub_events": snap["events"],
                    "slot1_bytes": s1.get("behind_bytes", ""),
                    "slot1_retained": s1.get("retained_bytes", ""),
                    "slot1_status": s1.get("wal_status", ""),
                    "slot2_bytes": s2.get("behind_bytes", ""),
                    "sub_ins": ins,
                    "sub_hb_max": last_hb, "hb_lag_ms": lag_last,
                })
                if phase == "drain" and s1.get("behind_bytes", 0) == 0:
                    if self.drain_s is None:
                        self.drain_s = round(el - self.seconds, 2)
                    if el > self.seconds + max(1.0, (self.drain_s or 0) + 1.0):
                        self.drained.set()
                        break
                if el > self.seconds + 60:
                    break
            except Exception as e:  # keep the sampler alive; a sample gap is not fatal
                sys.stderr.write(f"sample error: {e}\n")
            time.sleep(self.period)
        self.drained.set()

    def close(self):
        for c in (self.pub, self.sub):
            try:
                c.close()
            except Exception:
                pass


def write_csv(path: str, rows: list[dict]):
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def summarise(run: str, load_res: dict, sampler: Sampler, hb_rows: list[dict]) -> dict:
    scenario = run.split("_r")[0]
    steady = [r for r in sampler.rows if r["phase"] == "steady"]
    pub_events = (steady[-1]["pub_events"] - steady[0]["pub_events"]) if len(steady) > 1 else 0
    sub_first = steady[0]["sub_ins"] if steady else 0
    sub_last = steady[-1]["sub_ins"] if steady else 0
    span = (steady[-1]["el_s"] - steady[0]["el_s"]) if len(steady) > 1 else 0
    lag_steady = [r["hb_lag_ms"] for r in steady if r["hb_lag_ms"] != ""]
    s1 = [r["slot1_bytes"] for r in steady if r["slot1_bytes"] != ""]
    hb_steady = [r["lag_ms"] for r in hb_rows if r["phase"] == "steady"]
    hb_warm = [r["lag_ms"] for r in hb_rows if r["phase"] == "warmup"]
    return {
        "run": run,
        "scenario": scenario,
        "load": load_res,
        "pub_tps_steady": round((steady[-1]["commits"] - steady[0]["commits"]) / span, 1) if span else None,
        "sub_tps_steady": round((sub_last - sub_first) / span, 1) if span else None,
        "pub_events_steady": pub_events if span else None,
        "apply_ratio": round((sub_last - sub_first) / max(1, pub_events), 3) if span else None,
        "slot_behind_p50_bytes": labcfg.pct(s1, 50),
        "slot_behind_p95_bytes": labcfg.pct(s1, 95),
        "slot_behind_max_bytes": max(s1) if s1 else None,
        "hb_lag_p50_ms": labcfg.pct(hb_steady, 50),
        "hb_lag_p95_ms": labcfg.pct(hb_steady, 95),
        "hb_lag_max_ms": max(hb_steady) if hb_steady else None,
        "hb_lag_warmup_max_ms": max(hb_warm) if hb_warm else None,
        "drain_after_stop_s": sampler.drain_s,
        "samples": len(sampler.rows),
    }


def run_one(name: str, rate: float, workers: int, seconds: float, payload: int = 200,
            hb_interval: float = 0.1) -> dict:
    pub = labcfg.conn(labcfg.PORT_P)
    hb_from = int(labcfg.q1(pub, "SELECT coalesce(max(id), 0) FROM shop.hb"))
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=60)
    load = Load(rate=rate, workers=workers, payload_bytes=payload, hb_interval=hb_interval).start()
    sampler = Sampler(name, load, seconds, hb_from)
    sampler.start()
    time.sleep(seconds)
    t_stop = time.perf_counter()
    load_res = load.stop()
    sampler.drained.wait(timeout=70)
    sampler.stop_flag.set()
    sampler.join(timeout=5)
    load_res["wall_s"] = round(time.perf_counter() - t_stop, 2)
    write_csv(os.path.join(OUT, f"a_{name}.csv"), sampler.rows)
    write_csv(os.path.join(OUT, f"a_hb_{name}.csv"), sampler.hb_rows)
    res = summarise(name, load_res, sampler, sampler.hb_rows)
    sampler.close()
    pub.close()
    with open(os.path.join(OUT, f"a_run_{name}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


def run_burst(name: str, rows: int = 100_000, payload: int = 200) -> dict:
    """One transaction inserting N rows — how long until it is *visible* on the subscriber."""
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    base = int(labcfg.q1(sub, "SELECT coalesce(max(id),0) FROM shop.order_events"))
    gstat = ("SELECT coalesce(stream_txns,0), coalesce(stream_count,0), "
             "       coalesce(spill_txns,0), coalesce(spill_count,0) "
             "FROM pg_stat_replication_slots WHERE slot_name = %s")
    st0 = pub.execute(gstat, (labcfg.SLOT1,)).fetchone()
    t0 = time.perf_counter()
    samples = []

    state = {}

    def watch():
        first = None
        while time.perf_counter() - t0 < 180:
            el = time.perf_counter() - t0
            try:
                seen = int(labcfg.q1(sub, "SELECT coalesce(max(id),0) FROM shop.order_events")) - base
                s = labcfg.slot_state(pub, labcfg.SLOT1)
                if first is None and seen > 0:
                    first = round(el, 3)
                samples.append({"el_s": round(el, 3), "sub_rows": seen,
                                "slot_bytes": s.get("behind_bytes", 0)})
                if seen >= rows and s.get("behind_bytes", 0) == 0:
                    state["first"] = first
                    break
            except Exception:
                pass
            time.sleep(0.02)
        state.setdefault("first", first)

    th = threading.Thread(target=watch, daemon=True)
    th.start()
    pub.execute(
        "INSERT INTO shop.order_events (order_id, event_type, payload) "
        "SELECT 1 + (g %% 200000), 'burst', repeat('x', %s) FROM generate_series(1, %s) g",
        (payload, rows))
    write_s = time.perf_counter() - t0
    th.join(timeout=180)
    first_visible = state.get("first")
    drain_s = samples[-1]["el_s"] if samples else None
    st1 = pub.execute(gstat, (labcfg.SLOT1,)).fetchone()
    res = {"run": name, "rows": rows, "payload": payload,
           "insert_s": round(write_s, 2), "first_visible_s": first_visible,
           "drain_s": drain_s,
           "peak_slot_bytes": max((s.get("slot_bytes") or 0) for s in samples),
           "stream_txns": st1[0] - st0[0], "stream_count": st1[1] - st0[1],
           "spill_txns": st1[2] - st0[2], "spill_count": st1[3] - st0[3],
           "logical_decoding_work_mem": labcfg.q1(pub, "SHOW logical_decoding_work_mem")}
    write_csv(os.path.join(OUT, f"a_{name}.csv"), samples)
    with open(os.path.join(OUT, f"a_run_{name}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(json.dumps(res, ensure_ascii=False), flush=True)
    pub.close()
    sub.close()
    return res


def run_slow_tx(name: str, rows: int = 40_000, row_delay: float = 0.0005) -> dict:
    """A 20-second transaction: the case where 'all-or-nothing' decoding is visible.

    Rows are inserted one by one inside a single transaction, so the commit is far in
    the future while the subscriber waits. Streaming=off can show nothing until then.
    """
    pub = labcfg.conn(labcfg.PORT_P)
    sub = labcfg.conn(labcfg.PORT_S1)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    base = int(labcfg.q1(sub, "SELECT coalesce(max(id),0) FROM shop.order_events"))
    gstat = ("SELECT coalesce(stream_txns,0), coalesce(stream_count,0), "
             "       coalesce(spill_txns,0), coalesce(spill_count,0) "
             "FROM pg_stat_replication_slots WHERE slot_name = %s")
    st0 = pub.execute(gstat, (labcfg.SLOT1,)).fetchone()
    samples = []
    t0 = time.perf_counter()
    first = None

    def watch():
        nonlocal first
        while time.perf_counter() - t0 < 240:
            el = time.perf_counter() - t0
            try:
                seen = int(labcfg.q1(sub, "SELECT coalesce(max(id),0) FROM shop.order_events")) - base
                if first is None and seen > 0:
                    first = round(el, 2)
                samples.append({"el_s": round(el, 2), "sub_rows": seen,
                                "slot_bytes": labcfg.slot_state(pub, labcfg.SLOT1).get("behind_bytes", 0)})
                if seen >= rows:
                    break
            except Exception:
                pass
            time.sleep(0.02)

    th = threading.Thread(target=watch, daemon=True)
    th.start()
    txn = labcfg.conn(labcfg.PORT_P, user=labcfg.SUPER, autocommit=False)
    txn.execute("BEGIN")
    for i in range(rows):
        txn.execute("INSERT INTO shop.order_events (order_id, event_type, payload) "
                    "VALUES (%s, 'slowtx', 's')", (1 + i % 200000,))
        if row_delay and i % 50 == 0:
            time.sleep(row_delay * 50)
    pub_s = time.perf_counter() - t0
    txn.execute("COMMIT")
    commit_s = time.perf_counter() - t0
    txn.close()
    th.join(timeout=240)
    st1 = pub.execute(gstat, (labcfg.SLOT1,)).fetchone()
    res = {"run": name, "rows": rows,
           "txn_to_commit_s": round(commit_s, 2),
           "first_visible_s": first,
           "drain_s": samples[-1]["el_s"] if samples else None,
           "first_visible_after_commit_s": (round(first - commit_s, 2) if first else None),
           "stream_txns": st1[0] - st0[0], "stream_count": st1[1] - st0[1],
           "spill_txns": st1[2] - st0[2], "spill_count": st1[3] - st0[3],
           "logical_decoding_work_mem": labcfg.q1(pub, "SHOW logical_decoding_work_mem")}
    write_csv(os.path.join(OUT, f"a_{name}.csv"), samples)
    with open(os.path.join(OUT, f"a_run_{name}.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, indent=2, ensure_ascii=False)
    print(json.dumps(res, ensure_ascii=False), flush=True)
    pub.close()
    sub.close()
    return res


def set_decoding_mem(size: str):
    pub = labcfg.conn(labcfg.PORT_P)
    pub.execute(f"ALTER SYSTEM SET logical_decoding_work_mem = '{size}'")
    pub.execute("SELECT pg_reload_conf()")
    time.sleep(0.5)
    pub.close()


def set_streaming(on: bool):
    sub = labcfg.conn(labcfg.PORT_S1)
    sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
    sub.execute("ALTER SUBSCRIPTION sub1 SET (streaming = %s)" % ("on" if on else "off"))
    sub.execute("ALTER SUBSCRIPTION sub1 ENABLE")
    sub.close()
    pub = labcfg.conn(labcfg.PORT_P)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    pub.close()


def main():
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(os.path.join(OUT, "logs"), exist_ok=True)
    s1 = labcfg.conn(labcfg.PORT_S1)
    ensure_probe(s1)
    s1.close()
    runs = {
        "w2_200": (200, 2, 20),
        "w4_500": (500, 4, 20),
        "w8_1200": (1200, 8, 20),
        "w16_max": (0, 16, 20),
    }
    only = sys.argv[1].split(",") if len(sys.argv) > 1 else None
    reps = int(os.environ.get("LAB_REPS", "2"))
    for name, (rate, workers, secs) in runs.items():
        if only and name not in only:
            continue
        for rep in range(1, reps + 1):
            run_one(f"{name}_r{rep}", rate, workers, secs)
    if not only or "burst" in only:
        # A single 100k-row transaction (~10 MB of WAL): all-or-nothing unless the
        # transaction is big enough to be streamed out of logical_decoding_work_mem.
        run_burst("burst_off_100k", 100_000)
        set_streaming(True)
        run_burst("burst_on_100k", 100_000)
        set_decoding_mem("8MB")
        run_burst("burst_on_mem8_100k", 100_000)
        # A 20 s transaction: this is where all-or-nothing decoding actually hurts.
        set_streaming(False)
        set_decoding_mem("64MB")
        run_slow_tx("slowtx_off_40k", 40_000)
        set_streaming(True)
        set_decoding_mem("8MB")
        run_slow_tx("slowtx_on_40k", 40_000)
        set_decoding_mem("64MB")
        set_streaming(False)
    merged = {}
    for fn in sorted(os.listdir(OUT)):
        if fn.startswith("a_run_") and fn.endswith(".json"):
            with open(os.path.join(OUT, fn), encoding="utf-8") as f:
                d = json.load(f)
            merged[d["run"]] = d
    with open(os.path.join(OUT, "a_runs.json"), "w", encoding="utf-8") as f:
        json.dump(merged, f, indent=2, ensure_ascii=False)


if __name__ == "__main__":
    t0 = time.time()
    main()
    sys.stderr.write(f"exp_a done in {time.time() - t0:.1f}s\n")
