"""Experiment D2 — parallel apply: does max_parallel_apply_workers_per_subscription help?

Two questions, kept separate because PG 16 answers them differently:
  D2a  many small concurrent transactions (paced load, experiment A shape):
       parallel = 0 / 2 / 4 at 1,200 TPS. The leader apply worker already
       saturates near 1,000-1,100 tx/s in experiment A; parallel workers only
       help if the bottleneck is applying independent transactions, not one
       hot table. Expect little or no gain — that is a result, not a failure.
  D2b  one large transaction (100k rows, streaming = parallel):
       parallel workers stream a big transaction while it is still running.
       Compare against experiment A burst rows (streaming off / on); D2b
       adds only the streaming = parallel case, it does not re-measure A.

Mechanics (PG 16): parallel apply is capped by the subscriber GUC
max_parallel_apply_workers_per_subscription, changed with ALTER SYSTEM and
applied by restarting the subscriber (pg_ctl restart always applies it,
whatever the GUC context). Streaming mode is a subscription option
(streaming = off / on / parallel), changed with the subscription disabled.
Everything is restored at the end: parallel = 2, streaming = off,
logical_decoding_work_mem = 64MB, subscriber restarted, stream idle.

Output (LAB_OUT): d2_run_<name>.json (+ d2_<name>.csv / d2_hb_<name>.csv).
Run shapes reuse experiment A (exp_a.run_one / run_burst) and rename the
a_<name> outputs to d2_<name>, adding parallel_workers / streaming fields.
"""
from __future__ import annotations

import glob
import json
import os
import subprocess
import sys
import time

import labcfg
import exp_a_lag as exp_a

OUT = labcfg.OUT
DEFAULT_PARALLEL = 2


def pg_bin() -> str:
    if os.environ.get("PG_BIN"):
        return os.environ["PG_BIN"]
    import pgserver
    return os.path.join(os.path.dirname(pgserver.__file__), "pginstall", "bin")


def lab_dir(name: str) -> str:
    base = labcfg.LAB_ROOT or os.path.join(os.getcwd(), "run")
    return os.path.join(base, name)


def restart_sub1(timeout: float = 120.0):
    ctl = os.path.join(pg_bin(), "pg_ctl")
    # NB: never capture_output here. pg_ctl start leaves the new postmaster
    # holding pg_ctl's stdout/stderr open for its whole lifetime, so
    # communicate() would wait for EOF until the timeout even though pg_ctl
    # itself finished in under a second. Log to a file instead.
    log_path = os.path.join(OUT, "logs", "d2_restart_sub1.log")
    os.makedirs(os.path.dirname(log_path), exist_ok=True)
    with open(log_path, "ab") as lf:
        r = subprocess.run([ctl, "-D", lab_dir("sub1"), "-m", "fast", "restart", "-w", "-t", "60"],
                           stdout=lf, stderr=subprocess.STDOUT, timeout=180)
    if r.returncode != 0:
        raise RuntimeError(f"pg_ctl restart sub1 failed (see {log_path})")
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        try:
            c = labcfg.conn(labcfg.PORT_S1, connect_timeout=2)
            c.close()
            return
        except Exception:
            time.sleep(0.5)
    raise RuntimeError("sub1 did not come back after restart")


def set_parallel(n: int):
    sub = labcfg.conn(labcfg.PORT_S1)
    sub.execute(f"ALTER SYSTEM SET max_parallel_apply_workers_per_subscription = {int(n)}")
    sub.execute("SELECT pg_reload_conf()")
    sub.close()
    restart_sub1()
    sub = labcfg.conn(labcfg.PORT_S1)
    got = sub.execute("SHOW max_parallel_apply_workers_per_subscription").fetchone()[0]
    sub.close()
    if int(got) != int(n):
        raise RuntimeError(f"parallel workers not applied: want {n}, got {got}")
    return int(got)


def set_streaming_mode(mode: str):
    assert mode in ("off", "on", "parallel")
    sub = labcfg.conn(labcfg.PORT_S1)
    sub.execute("ALTER SUBSCRIPTION sub1 DISABLE")
    sub.execute(f"ALTER SUBSCRIPTION sub1 SET (streaming = '{mode}')")
    sub.execute("ALTER SUBSCRIPTION sub1 ENABLE")
    sub.close()
    pub = labcfg.conn(labcfg.PORT_P)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    pub.close()


def rename_outputs(name: str, extra: dict):
    """exp_a wrote a_<name>.*; move them to d2_<name>.* and tag the JSON."""
    for path in glob.glob(os.path.join(OUT, f"a_*{name}.*")):
        base = os.path.basename(path)
        if base.startswith("a_run_"):
            new_base = "d2_run_" + base[len("a_run_"):]
        elif base.startswith("a_hb_"):
            new_base = "d2_hb_" + base[len("a_hb_"):]
        elif base.startswith("a_"):
            new_base = "d2_" + base[len("a_"):]
        else:
            continue
        os.rename(path, os.path.join(OUT, new_base))
    jp = os.path.join(OUT, f"d2_run_{name}.json")
    if os.path.exists(jp):
        with open(jp, encoding="utf-8") as f:
            d = json.load(f)
        d.update(extra)
        with open(jp, "w", encoding="utf-8") as f:
            json.dump(d, f, indent=2, ensure_ascii=False)
        return d
    return None


def run_d2a(reps: int = 2):
    s1 = labcfg.conn(labcfg.PORT_S1)
    exp_a.ensure_probe(s1)
    s1.close()
    for parallel in (0, 2, 4):
        set_parallel(parallel)
        for rep in range(1, reps + 1):
            name = f"par{parallel}_w8_r{rep}"
            exp_a.run_one(name, rate=1200, workers=8, seconds=20)
            d = rename_outputs(name, {"parallel_workers": parallel, "streaming": "off",
                                      "experiment": "d2a_paced"})
            print(json.dumps(d, ensure_ascii=False), flush=True)


def run_d2b():
    set_parallel(2)
    set_streaming_mode("parallel")
    exp_a.set_decoding_mem("8MB")
    name = "burst_par_100k"
    exp_a.run_burst(name, 100_000)
    d = rename_outputs(name, {"parallel_workers": 2, "streaming": "parallel",
                              "experiment": "d2b_burst",
                              "logical_decoding_work_mem": "8MB"})
    print(json.dumps(d, ensure_ascii=False), flush=True)


def restore():
    try:
        set_streaming_mode("off")
    except Exception as e:
        print(f"restore streaming: {e}", flush=True)
    try:
        exp_a.set_decoding_mem("64MB")
    except Exception as e:
        print(f"restore decoding mem: {e}", flush=True)
    try:
        set_parallel(DEFAULT_PARALLEL)
    except Exception as e:
        print(f"restore parallel: {e}", flush=True)
    pub = labcfg.conn(labcfg.PORT_P)
    labcfg.wait_stream_idle(pub, labcfg.SLOT1, timeout=120)
    pub.close()


def main():
    os.makedirs(OUT, exist_ok=True)
    reps = int(os.environ.get("LAB_D2_REPS", "2"))
    only = sys.argv[1:] or ["d2a", "d2b"]
    try:
        if "d2a" in only:
            run_d2a(reps=reps)
        if "d2b" in only:
            run_d2b()
    finally:
        restore()


if __name__ == "__main__":
    main()
