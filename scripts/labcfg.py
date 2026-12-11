"""Shared connections and measurement helpers for the CDC lab."""
from __future__ import annotations

import os
import time
from contextlib import contextmanager

import psycopg

HOST = os.environ.get("LAB_HOST", "127.0.0.1")
PORT_P = int(os.environ.get("PORT_PUBLISHER", "15432"))
PORT_S1 = int(os.environ.get("PORT_SUB1", "15433"))
PORT_S2 = int(os.environ.get("PORT_SUB2", "15434"))
DB = os.environ.get("LAB_DB", "shop")
PASS = os.environ.get("LAB_PASS", "labpass")
SUPER = os.environ.get("LAB_SUPERUSER", "postgres")
APP = os.environ.get("LAB_APP_USER", "lab")
OUT = os.environ.get("LAB_OUT", "results")
LAB_ROOT = os.environ.get("LAB_ROOT", "")

SLOT1 = "sub1_slot"
SLOT2 = "sub2_slot"


def conn(port: int, user: str | None = None, autocommit: bool = True,
         connect_timeout: int = 5, app: str = "lab") -> psycopg.Connection:
    return psycopg.connect(host=HOST, port=port, dbname=DB, user=user or SUPER,
                           password=PASS, autocommit=autocommit,
                           connect_timeout=connect_timeout, application_name=app)


def q1(c: psycopg.Connection, sql: str, params=None):
    return c.execute(sql, params).fetchone()[0]


def wal_pos(c: psycopg.Connection) -> int:
    """Current WAL insert position as an absolute byte offset."""
    return int(q1(c, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::bigint"))


def slot_behind(c: psycopg.Connection, slot: str) -> int | None:
    row = c.execute(
        "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), confirmed_flush_lsn)::bigint, "
        "       active, wal_status "
        "FROM pg_replication_slots WHERE slot_name = %s", (slot,)).fetchone()
    if not row:
        return None
    return int(row[0]) if row[0] is not None else None


def slot_state(c: psycopg.Connection, slot: str) -> dict:
    row = c.execute(
        "SELECT active, wal_status, safe_wal_size, "
        "       pg_wal_lsn_diff(pg_current_wal_insert_lsn(), confirmed_flush_lsn)::bigint, "
        "       pg_wal_lsn_diff(pg_current_wal_insert_lsn(), restart_lsn)::bigint "
        "FROM pg_replication_slots WHERE slot_name = %s", (slot,)).fetchone()
    if not row:
        return {"exists": False}
    return {"exists": True, "active": row[0], "wal_status": row[1],
            "safe_wal_size": int(row[2]) if row[2] is not None else None,
            "behind_bytes": int(row[3]) if row[3] is not None else 0,
            "retained_bytes": int(row[4]) if row[4] is not None else 0}


def wal_dir_bytes(c: psycopg.Connection) -> int:
    return int(q1(c, "SELECT coalesce(sum(size),0)::bigint FROM pg_ls_waldir()"))


def sub_applied(c: psycopg.Connection, rel: str = "order_events") -> int:
    """Cumulative rows inserted by the apply worker into a subscriber table."""
    return int(q1(c, "SELECT coalesce(n_tup_ins,0)::bigint FROM pg_stat_user_tables "
                      "WHERE relid = ('shop.' || %s)::regclass", (rel,)))


def wait_stream_idle(pub: psycopg.Connection, slot: str, timeout: float = 60.0,
                     poll: float = 0.02) -> float:
    """Block until the slot has no WAL left to send. Returns elapsed seconds."""
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < timeout:
        behind = slot_behind(pub, slot)
        if behind is None or behind <= 0:
            return time.perf_counter() - t0
        time.sleep(poll)
    return time.perf_counter() - t0


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    k = max(0, min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1)))))
    return s[k]


def mask(text: str) -> str:
    """Strip machine-specific absolute paths from logs and CSVs."""
    if LAB_ROOT:
        text = text.replace(LAB_ROOT, "$LAB_ROOT")
    home = os.path.expanduser("~")
    if home and home not in ("/", ""):
        text = text.replace(home, "~")
    return text


@contextmanager
def timed():
    t0 = time.perf_counter()
    box = {}
    yield box
    box["ms"] = (time.perf_counter() - t0) * 1000.0


def iso_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z")
