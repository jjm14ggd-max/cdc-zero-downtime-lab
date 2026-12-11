"""Rate-paced DML generator with a heartbeat, used by every experiment.

The generator is deliberately boring: one connection per worker, one short
transaction per iteration, an 80/15/5 mix of append / insert+update / insert+delete.
That mix is what a normal OLTP service looks like on the write path, and it makes
UPDATE and DELETE part of the replication stream instead of only INSERTs.

Usage (standalone):
    python3 workload.py --port 15432 --rate 1000 --workers 4 --seconds 20

Every transaction records its wall time so the caller can report commit latency
percentiles. Commits are counted locally (not from pg_stat_database, which would
include the heartbeat and the sampler).
"""
from __future__ import annotations

import argparse
import base64
import os
import random
import threading
import time

import psycopg

import labcfg

PAYLOAD_CACHE: dict[int, str] = {}


def payload(n: int) -> str:
    """Incompressible payload.

    'p' * 2048 is compressed away by TOAST, which makes WAL numbers meaningless.
    Above 1 KB we hand out one of 64 random strings of the requested size.
    """
    if n < 1024:
        if n not in PAYLOAD_CACHE:
            PAYLOAD_CACHE[n] = "p" * n
        return PAYLOAD_CACHE[n]
    key = (n, random.randrange(64))
    if key not in PAYLOAD_CACHE:
        PAYLOAD_CACHE[key] = base64.b64encode(os.urandom((n * 3) // 4 + 1)).decode()[:n]
    return PAYLOAD_CACHE[key]


class Load:
    def __init__(self, port: int = labcfg.PORT_P, rate: float = 0.0, workers: int = 4,
                 payload_bytes: int = 200, hb_interval: float = 0.1,
                 user: str | None = labcfg.APP, keep_latency: bool = True):
        self.port = port
        self.rate = rate              # 0 = unpaced, as fast as this machine allows
        self.workers = workers
        self.payload_bytes = payload_bytes
        self.hb_interval = hb_interval
        self.user = user
        self.keep_latency = keep_latency
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self.commits = 0
        self.errors = 0
        self.events = 0
        self.orders = 0
        self.sessions = 0
        self.hb_beats = 0
        self.latencies: list[float] = []   # ms
        self.peak_tps = 0.0
        self._threads: list[threading.Thread] = []
        self._t0 = 0.0
        self._samples: list[tuple[float, int]] = []

    # -- internals ---------------------------------------------------------
    def _worker(self, wid: int):
        try:
            c = labcfg.conn(self.port, user=self.user, app=f"load{wid}")
        except Exception:
            with self._lock:
                self.errors += 1
            return
        per_worker = self.rate / self.workers if self.rate else 0.0
        next_at = time.monotonic()
        seq = 0
        while not self._stop.is_set():
            if per_worker:
                now = time.monotonic()
                if now < next_at:
                    time.sleep(min(next_at - now, 0.05))
                    continue
                # keep pacing honest; drop the debt if we fell far behind
                next_at = max(next_at + 1.0 / per_worker, now - 0.5)
            seq += 1
            key = f"live-{wid}-{seq}-{int(self._t0)}"
            t0 = time.perf_counter()
            try:
                r = seq % 20
                kind = "events" if r < 16 else ("orders" if r < 19 else "sessions")
                with c.transaction():
                    if r < 16:                      # 80 %: append-only event
                        c.execute(
                            "INSERT INTO shop.order_events (order_id, event_type, payload) "
                            "VALUES (%s, 'view', %s)",
                            (1 + seq % 200000, payload(self.payload_bytes)))
                    elif r < 19:                    # 15 %: insert + status update
                        row = c.execute(
                            "INSERT INTO shop.orders (customer_id, status, amount, "
                            "idempotency_key, payload) VALUES (%s, 'created', 100.0, %s, %s) "
                            "RETURNING id", (1 + seq % 5000, key, payload(self.payload_bytes))
                        ).fetchone()
                        c.execute("UPDATE shop.orders SET status = 'paid', updated_at = now() "
                                  "WHERE id = %s", (row[0],))
                    else:                           # 5 %: short-lived session row
                        row = c.execute(
                            "INSERT INTO shop.sessions (customer_id, state) "
                            "VALUES (%s, 'active') RETURNING id", (1 + seq % 5000,)).fetchone()
                        c.execute("DELETE FROM shop.sessions WHERE id = %s", (row[0],))
                dt_ms = (time.perf_counter() - t0) * 1000.0
                with self._lock:
                    self.commits += 1
                    if kind == "events":
                        self.events += 1
                    elif kind == "orders":
                        self.orders += 1
                    else:
                        self.sessions += 1
                    if self.keep_latency:
                        self.latencies.append(dt_ms)
            except Exception:
                with self._lock:
                    self.errors += 1
                try:
                    c.close()
                except Exception:
                    pass
                time.sleep(0.05)
                try:
                    c = labcfg.conn(self.port, user=self.user, app=f"load{wid}")
                except Exception:
                    time.sleep(0.2)
        try:
            c.close()
        except Exception:
            pass

    def _heartbeat(self):
        try:
            c = labcfg.conn(self.port, user=self.user, app="hb")
        except Exception:
            return
        while not self._stop.is_set():
            try:
                c.execute("INSERT INTO shop.hb (t_send, note) VALUES (clock_timestamp(), %s)",
                          (f"hb-{self._t0}",))
                with self._lock:
                    self.hb_beats += 1
            except Exception:
                with self._lock:
                    self.errors += 1
            time.sleep(self.hb_interval)
        try:
            c.close()
        except Exception:
            pass

    def _sampler(self):
        while not self._stop.is_set():
            with self._lock:
                self._samples.append((time.monotonic(), self.commits))
            time.sleep(0.25)

    # -- API ---------------------------------------------------------------
    def start(self):
        # a Load object can be started again for a second phase
        self._stop.clear()
        self.commits = self.errors = self.hb_beats = 0
        self.events = self.orders = self.sessions = 0
        self.latencies = []
        self._samples = []
        self._threads = []
        self._t0 = time.time()
        for wid in range(self.workers):
            t = threading.Thread(target=self._worker, args=(wid,), daemon=True)
            t.start()
            self._threads.append(t)
        if self.hb_interval > 0:
            threading.Thread(target=self._heartbeat, daemon=True).start()
        threading.Thread(target=self._sampler, daemon=True).start()
        return self

    def snapshot(self) -> dict:
        with self._lock:
            return {"commits": self.commits, "errors": self.errors, "hb": self.hb_beats,
                    "events": self.events, "orders": self.orders, "sessions": self.sessions}

    def stop(self) -> dict:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=5)
        elapsed = time.time() - self._t0
        snaps = self._samples
        tps_series = []
        for (ta, ca), (tb, cb) in zip(snaps, snaps[1:]):
            if tb - ta > 0:
                tps_series.append((cb - ca) / (tb - ta))
        with self._lock:
            lat = list(self.latencies)
        return {
            "elapsed_s": round(elapsed, 2),
            "commits": self.commits,
            "errors": self.errors,
            "hb": self.hb_beats,
            "tps_mean": round(self.commits / elapsed, 1) if elapsed else 0,
            "tps_peak": round(max(tps_series), 1) if tps_series else 0,
            "commit_ms_p50": round(labcfg.pct(lat, 50), 2) if lat else None,
            "commit_ms_p95": round(labcfg.pct(lat, 95), 2) if lat else None,
            "commit_ms_p99": round(labcfg.pct(lat, 99), 2) if lat else None,
            "commit_ms_max": round(max(lat), 2) if lat else None,
        }


class AppClient:
    """A single service connection that follows 'the current primary' and retries.

    This is the stand-in for the application: it holds one short-lived connection,
    writes orders + outbox rows in one transaction, and retries with the same
    idempotency key after a failure. Cutover is only finished when this returns.
    """

    def __init__(self, port: int, user: str = labcfg.APP):
        self.port = port
        self.user = user
        self.c: psycopg.Connection | None = None

    def _connect(self):
        self.c = labcfg.conn(self.port, user=self.user, app="app")

    def write(self, key: str) -> None:
        if self.c is None:
            self._connect()
        assert self.c is not None
        with self.c.transaction():
            row = self.c.execute(
                "INSERT INTO shop.orders (customer_id, status, amount, idempotency_key, payload)"
                " VALUES (%s, 'created', 100.0, %s, 'app') RETURNING id",
                (1 + hash(key) % 5000, key)).fetchone()
            self.c.execute(
                "INSERT INTO shop.outbox (aggregate_id, event_type, payload, idempotency_key)"
                " VALUES (%s, 'order.created', %s, %s)",
                (row[0], '{"source":"app"}', key))

    def close(self):
        if self.c is not None:
            try:
                self.c.close()
            except Exception:
                pass
            self.c = None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=labcfg.PORT_P)
    ap.add_argument("--rate", type=float, default=1000)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--seconds", type=float, default=10)
    ap.add_argument("--payload", type=int, default=200)
    a = ap.parse_args()
    load = Load(port=a.port, rate=a.rate, workers=a.workers, payload_bytes=a.payload).start()
    time.sleep(a.seconds)
    print(load.stop())


if __name__ == "__main__":
    main()
