"""Experiment E1 — can PostgreSQL 19 switch wal_level to logical without a restart?

On PostgreSQL 16.2, wal_level is a postmaster parameter: changing it needs a
server restart, which is a maintenance window. This script tests whether a
PostgreSQL 19 instance accepts the same change with only a reload — it does
not assume the answer either way.

What is measured, per round (e1_wal_level_<name>.json, e1_events_<name>.csv):
  version              server_version string; the run refuses to proceed unless
                       the major version is 19 (this experiment is about PG19)
  wal_before           wal_level setting + pending_restart before the change
  alter_ms             ALTER SYSTEM SET wal_level = 'logical' round trip
  reload_ms            SELECT pg_reload_conf() round trip
  wal_after            wal_level setting + pending_restart after reload, polled
                       for up to 30 s (E1_POLL_TIMEOUT_S)
  restart_observed     whether pg_postmaster_start_time() moved during the run
                       (a restart by anyone, including the operator, is recorded)
  slot_test            pg_create_logical_replication_slot('e1_test_slot',
                       'pgoutput') then drop it — the decisive check that
                       logical decoding really works, not just that the
                       setting row changed
  outcome              no_restart_change | restart_required | inconclusive
                       (inconclusive = the slot test failed for another reason;
                       the error is recorded, the run is not called a pass)
  restore_ms           ALTER SYSTEM back to the original wal_level + reload

The script NEVER restarts the server. If pending_restart is true after the
reload, the outcome is restart_required and the script stops there — the
operator decides whether a restart (and its downtime) is acceptable.

Safety: this script talks only to the dedicated PG19 instance given by
PG19_HOST / PG19_PORT (default 127.0.0.1:15440). It refuses to run against
ports 15432/15433/15434, which belong to the 16.2 lab, and it never touches
the 16.2 cluster, the shop schema, or any subscription.

Prerequisites (not bundled): the pgserver wheel ships PostgreSQL 16.2 only,
so the runner must provide PG19 binaries (an official PG19 build or image)
and start one instance first, e.g. with its own initdb on an empty data
directory. No company data, no production system, lab only.

Run:
  PG19_PORT=15440 python3 scripts/exp_e1_wal_level.py            # e1_r1
  PG19_PORT=15440 python3 scripts/exp_e1_wal_level.py e1_r2
"""
from __future__ import annotations

import csv
import json
import os
import sys
import time

import psycopg

HOST = os.environ.get("PG19_HOST", "127.0.0.1")
PORT = int(os.environ.get("PG19_PORT", "15440"))
DB = os.environ.get("PG19_DB", "postgres")
USER = os.environ.get("PG19_USER", "postgres")
PASS = os.environ.get("PG19_PASS", "")
OUT = os.environ.get("LAB_OUT", "results")
POLL_TIMEOUT_S = float(os.environ.get("E1_POLL_TIMEOUT_S", "30"))

# Ports of the 16.2 lab — never touch them from this experiment.
FORBIDDEN_PORTS = {15432, 15433, 15434}
SLOT_NAME = "e1_test_slot"


def mask(text: str) -> str:
    home = os.path.expanduser("~")
    if home and home not in ("/", ""):
        text = text.replace(home, "~")
    root = os.environ.get("LAB_ROOT", "")
    if root:
        text = text.replace(root, "$LAB_ROOT")
    return text


def conn():
    return psycopg.connect(host=HOST, port=PORT, dbname=DB, user=USER,
                           password=PASS, connect_timeout=5,
                           application_name="exp_e1", autocommit=True)


def q1(c, sql, params=None):
    return c.execute(sql, params).fetchone()[0]


def wal_setting(c) -> dict:
    row = c.execute(
        "SELECT setting, pending_restart, context, source "
        "FROM pg_settings WHERE name = 'wal_level'").fetchone()
    return {"setting": row[0], "pending_restart": bool(row[1]),
            "context": row[2], "source": row[3]}


def start_time(c) -> str:
    return str(q1(c, "SELECT pg_postmaster_start_time()"))


def events_csv(path, events):
    if not events:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["t_ms", "step", "detail"])
        w.writeheader()
        w.writerows(events)


def run_round(name: str) -> dict:
    if PORT in FORBIDDEN_PORTS:
        raise SystemExit(
            f"refusing to run against port {PORT}: it belongs to the 16.2 lab "
            "(set PG19_PORT to the dedicated PG19 instance, e.g. 15440)")
    today = time.strftime("%Y-%m-%d")
    outdir = os.path.join(OUT, today)
    os.makedirs(outdir, exist_ok=True)
    events: list[dict] = []
    t_round = time.perf_counter()

    def ev(step, detail=""):
        events.append({"t_ms": round((time.perf_counter() - t_round) * 1000, 1),
                       "step": step, "detail": mask(str(detail))})

    c = conn()
    try:
        version = str(q1(c, "SELECT version()"))
        major = version.split("PostgreSQL")[1].strip().split(".")[0]
        ev("version", version)
        if major != "19":
            raise SystemExit(
                f"server is PostgreSQL {major}, not 19 — this experiment is "
                "about PG19 only; refusing to record a non-19 result as E1")
        started_before = start_time(c)
        before = wal_setting(c)
        ev("wal_before", before)
        original = before["setting"]

        # 1. request the change
        t0 = time.perf_counter()
        c.execute("ALTER SYSTEM SET wal_level = 'logical'")
        alter_ms = round((time.perf_counter() - t0) * 1000, 1)
        ev("alter_system", f"wal_level='logical' in {alter_ms} ms")

        # 2. reload (no restart)
        t0 = time.perf_counter()
        c.execute("SELECT pg_reload_conf()")
        reload_ms = round((time.perf_counter() - t0) * 1000, 1)
        ev("reload", f"pg_reload_conf() in {reload_ms} ms")

        # 3. poll until the value settles or the timeout hits
        after = wal_setting(c)
        t_poll = time.perf_counter()
        while (after["setting"] != "logical" or after["pending_restart"]) \
                and time.perf_counter() - t_poll < POLL_TIMEOUT_S:
            time.sleep(0.2)
            after = wal_setting(c)
        ev("wal_after", after)

        # 4. did anything restart the server meanwhile?
        started_after = start_time(c)
        restart_observed = started_after != started_before
        ev("restart_check",
           f"restart_observed={restart_observed} "
           f"(start_time {started_before} -> {started_after})")

        # 5. decisive check: can logical decoding really start?
        slot_ok, slot_err = None, ""
        if after["setting"] == "logical" and not after["pending_restart"] \
                and not restart_observed:
            try:
                t0 = time.perf_counter()
                c.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')",
                          (SLOT_NAME,))
                slot_ms = round((time.perf_counter() - t0) * 1000, 1)
                c.execute("SELECT pg_drop_replication_slot(%s)", (SLOT_NAME,))
                slot_ok = True
                ev("slot_test", f"logical slot created+dropped in {slot_ms} ms")
            except Exception as e:  # noqa: BLE001 — the error text is the result
                slot_ok = False
                slot_err = f"{type(e).__name__}: {str(e)[:300]}"
                ev("slot_test", f"FAILED: {slot_err}")

        if after["setting"] == "logical" and not after["pending_restart"] \
                and not restart_observed and slot_ok:
            outcome = "no_restart_change"
        elif after["pending_restart"] or after["setting"] != "logical":
            outcome = "restart_required"
        else:
            outcome = "inconclusive"
        ev("outcome", outcome)

        # 6. restore the original value, reload, record
        # ALTER SYSTEM takes no bind parameters, so interpolate a value that
        # came from pg_settings and was validated against the known enum.
        if original not in ("minimal", "replica", "logical", "archive"):
            raise SystemExit(
                f"refusing to restore unexpected wal_level {original!r}")
        t0 = time.perf_counter()
        c.execute(f"ALTER SYSTEM SET wal_level = '{original}'")
        c.execute("SELECT pg_reload_conf()")
        restore_ms = round((time.perf_counter() - t0) * 1000, 1)
        restored = wal_setting(c)
        ev("restore", f"wal_level back to '{original}' in {restore_ms} ms; "
                      f"now {restored}")

        result = {
            "experiment": "E1",
            "round": name,
            "measured_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
            "server_version": version,
            "host_port": f"{HOST}:{PORT}",
            "wal_before": before,
            "alter_ms": alter_ms,
            "reload_ms": reload_ms,
            "wal_after": after,
            "restart_observed": restart_observed,
            "slot_test_ok": slot_ok,
            "slot_test_error": slot_err,
            "outcome": outcome,
            "restore_ms": restore_ms,
            "wal_restored": restored,
            "notes": [
                "No server restart was performed by this script.",
                "A 'restart_required' outcome is a valid result, not a failure:"
                " it means PG19 still needs a restart for this change.",
                "PG19 binaries are not bundled with this repo (pgserver ships"
                " 16.2); the runner provides them.",
            ],
        }
    finally:
        c.close()

    jpath = os.path.join(outdir, f"e1_wal_level_{name}.json")
    with open(jpath, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    events_csv(os.path.join(outdir, f"e1_events_{name}.csv"), events)
    print(mask(jpath))
    print(f"outcome: {result['outcome']} "
          f"(wal {before['setting']} -> {after['setting']}, "
          f"pending_restart={after['pending_restart']}, "
          f"slot_test_ok={slot_ok})")
    return result


if __name__ == "__main__":
    run_round(sys.argv[1] if len(sys.argv) > 1 else "e1_r1")
