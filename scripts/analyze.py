"""Turn the raw CSV/JSON of experiments A, B and C into one summary and one SVG figure.

    python3 analyze.py            # -> $LAB_OUT/summary.json, docs/cdc-lag-benchmark.svg

No third-party plotting library: the figure is written as plain SVG so it renders in
GitHub, in the blog, and in any browser without build steps.
"""
from __future__ import annotations

import csv
import glob
import json
import os
import statistics as st

import labcfg

OUT = labcfg.OUT
REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DOCS = os.path.join(REPO, "docs")

ACCENT = "#0d8b7c"
WARN = "#b45309"
INK = "#16202b"
SOFT = "#4a5768"
MUTED = "#7b8898"
LINE = "#dde4ef"
GRID = "#eef2f8"


def load(pattern):
    return [json.load(open(p, encoding="utf-8")) for p in sorted(glob.glob(os.path.join(OUT, pattern)))]


def med(xs, key):
    vals = [x[key] for x in xs if x.get(key) is not None]
    return round(st.median(vals), 1) if vals else None


def summarise_a():
    runs = load("a_run_*.json")
    by = {}
    for r in runs:
        scen = r.get("scenario") or r["run"].split("_r")[0]
        by.setdefault(scen, []).append(r)
    table = []
    for scen, rs in by.items():
        paced = [r for r in rs if "load" in r]
        if not paced:
            table.append({"scenario": scen, **{k: med(rs, k) for k in
                         ("insert_s", "first_visible_s", "drain_s", "peak_slot_bytes",
                          "stream_txns", "stream_count")},
                          "rows": rs[0].get("rows")})
            continue
        row = {
            "scenario": scen,
            "reps": len(paced),
            "target_tps": None,
            "pub_tps": med(paced, "pub_tps_steady"),
            "sub_apply_ratio": med(paced, "apply_ratio"),
            "commit_p50_ms": med([{"v": r["load"]["commit_ms_p50"]} for r in paced], "v"),
            "commit_p95_ms": med([{"v": r["load"]["commit_ms_p95"]} for r in paced], "v"),
            "hb_p50_ms": med(paced, "hb_lag_p50_ms"),
            "hb_p95_ms": med(paced, "hb_lag_p95_ms"),
            "hb_max_ms": med(paced, "hb_lag_max_ms"),
            "slot_p50_kb": round((med(paced, "slot_behind_p50_bytes") or 0) / 1024, 1),
            "slot_p95_kb": round((med(paced, "slot_behind_p95_bytes") or 0) / 1024, 1),
            "drain_s": med(paced, "drain_after_stop_s"),
        }
        table.append(row)
    order = {"w2_200": 0, "w4_500": 1, "w8_1200": 2, "w16_max": 3}
    table.sort(key=lambda r: order.get(r["scenario"], 9))
    return table


def summarise_b():
    out = {}
    p = os.path.join(OUT, "b_summary.json")
    if os.path.exists(p):
        b = json.load(open(p, encoding="utf-8"))
        out = {
            "b1_seconds": b["b1"]["seconds"],
            "b1_retained_MB": round((b["b1"].get("retained_bytes_at_end") or 0) / 1e6, 1),
            "b1_growth_MBps": b["b1"].get("growth_MBps"),
            "b1_tps": b["b1"].get("tps_mean"),
            "b1_errors": b["b1"].get("errors"),
            "b1_commit_p95_ms": b["b1"].get("commit_ms_p95"),
            "b2_catchup_s": b.get("b2_catchup_s"),
            "b2_backlog_MB": b.get("b2_backlog_MB"),
            "b2_drain_MBps": b.get("b2_drain_MBps"),
            "b3_limit": b.get("b3_limit"),
            "b3_status_change_s": b["b3"].get("status_change_at_s"),
            "b3_retained_MB": round((b["b3"]["slot_after"].get("retained_bytes") or 0) / 1e6, 1),
            "b3_slot_status": b["b3"]["slot_after"].get("wal_status"),
            "b3_safe_wal_size_MB": round((b["b3"]["slot_after"].get("safe_wal_size") or 0) / 1e6, 1),
            "b3_tps": b["b3"].get("tps_mean"),
            "b3_errors": b["b3"].get("errors"),
            "b3_publisher_writable": b.get("b3_publisher_writable"),
            "b4_resumed": b["b4"].get("resumed"),
            "b4_drain_s": b["b4"].get("drain_s"),
            "b4_resync_s": b["b4"].get("resync_s"),
        }
    p2 = os.path.join(OUT, "b_invalidate.json")
    if os.path.exists(p2):
        bi = json.load(open(p2, encoding="utf-8"))
        out.update({
            "lost_limit": bi["limit"],
            "lost_at_s": bi["lost_at_s"],
            "lost_slot_status": bi["slot_after"].get("wal_status"),
            "lost_publisher_writable": bi["publisher_writable"],
            "lost_tps": bi["load"].get("tps_mean"),
            "lost_errors": bi["load"].get("errors"),
            "lost_log": bi.get("log"),
            "lost_apply_worker_dead": bi.get("apply_worker_dead"),
        })
    return out


def summarise_c():
    rounds = load("c_round_*.json")
    rows = []
    for r in rounds:
        rows.append({
            "round": r["round"], "mode": r["mode"],
            "rebuild_s": r["rebuild_s"],
            "freeze_ms": r["freeze_ms"], "drain_ms": r["drain_ms"],
            "seqsync_ms": r["seqsync_ms"], "promote_ms": r["promote_ms"],
            "first_write_ms": r["first_write_ms"], "cutover_ms": r["cutover_ms"],
            "app_commits": r["app_commits"], "outbox_dups": r["outbox_dups"],
            "lost_keys": r["verify"]["lost_keys"], "dup_key_failures": r["dup_failures"],
            "count_matches": r["verify"]["count_matches"],
            "sequence_test": r["verify"]["sequence_test_insert"],
        })
    safe = [r for r in rows if r["mode"] == "safe" and r["cutover_ms"]]
    agg = {}
    if safe:
        for k in ("freeze_ms", "drain_ms", "seqsync_ms", "promote_ms", "first_write_ms", "cutover_ms"):
            agg[k] = {
                "p50": round(st.median([r[k] for r in safe if r[k] is not None]), 1),
                "min": round(min(r[k] for r in safe if r[k] is not None), 1),
                "max": round(max(r[k] for r in safe if r[k] is not None), 1),
            }
        agg["rounds"] = len(safe)
        agg["lost_keys_total"] = sum(r["lost_keys"] for r in safe)
        agg["outbox_dups_total"] = sum(r["outbox_dups"] for r in safe)
    return rows, agg


def summarise_d():
    """Experiment D summary; measured=False until D has actually been run."""
    d1 = load("d1_round_*.json")
    d2 = load("d2_run_*.json")
    out: dict = {"measured": bool(d1 or d2)}
    if not (d1 or d2):
        out["note"] = "아직 측정 안 함 — scripts/exp_d1_failover.py, scripts/exp_d2_parallel.py"
        out["d1_rounds"] = []
        out["d2_runs"] = []
        return out
    out["d1_rounds"] = [{
        "round": r["round"], "downtime_ms": r.get("downtime_ms"),
        "crash_to_detect_ms": r.get("crash_to_detect_ms"),
        "promote_ms": r.get("promote_ms"), "seqsync_ms": r.get("seqsync_ms"),
        "first_write_ms": r.get("first_write_ms"),
        "lost_keys": r.get("verify", {}).get("lost_keys"),
        "outbox_dups": r.get("outbox_dups"),
    } for r in d1]
    out["d2_runs"] = [{
        "run": r["run"], "experiment": r.get("experiment"),
        "parallel_workers": r.get("parallel_workers"),
        "streaming": r.get("streaming"),
        "pub_tps_steady": r.get("pub_tps_steady"),
        "apply_ratio": r.get("apply_ratio"),
        "hb_lag_p50_ms": r.get("hb_lag_p50_ms"),
        "hb_lag_p95_ms": r.get("hb_lag_p95_ms"),
        "first_visible_s": r.get("first_visible_s"),
    } for r in d2]
    return out


# --------------------------------------------------------------------------- SVG


class Scale:
    def __init__(self, d0, d1, r0, r1):
        self.d0, self.d1, self.r0, self.r1 = d0, d1, r0, r1

    def __call__(self, v):
        if self.d1 == self.d0:
            return self.r0
        return self.r0 + (v - self.d0) * (self.r1 - self.r0) / (self.d1 - self.d0)


def txt(x, y, s, size=11, fill=SOFT, anchor="start", weight="400", cls=""):
    return (f'<text x="{x:.1f}" y="{y:.1f}" font-size="{size}" fill="{fill}" '
            f'text-anchor="{anchor}" font-weight="{weight}" {cls}>{s}</text>')


def panel(x, y, w, h, title, sub=""):
    s = (f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="10" fill="#fff" '
         f'stroke="{LINE}" stroke-width="1.1"/>')
    s += txt(x + 16, y + 24, title, 13, INK, weight="600")
    if sub:
        s += txt(x + 16, y + 42, sub, 10.5, MUTED)
    return s


def axis_y(x0, x1, y0, y1, vals, label, fmt=lambda v: f"{v:g}", ticks=5):
    s = []
    for v in vals:
        y = Scale(min(vals), max(vals), y1, y0)(v)
        s.append(f'<line x1="{x0}" y1="{y:.1f}" x2="{x1}" y2="{y:.1f}" stroke="{GRID}"/>')
        s.append(txt(x0 - 8, y + 3.5, fmt(v), 10, MUTED, anchor="end"))
    s.append(txt(x0 - 8, y0 - 10, label, 10, MUTED, anchor="end"))
    return "".join(s)


def polylines(pts, color, width=2.0, dash=""):
    if not pts:
        return ""
    d = " ".join(f"{'M' if i == 0 else 'L'}{x:.1f},{y:.1f}" for i, (x, y) in enumerate(pts))
    return (f'<path d="{d}" fill="none" stroke="{color}" stroke-width="{width}" '
            f'stroke-linejoin="round" stroke-linecap="round" {dash}/>')


def dots(pts, color, r=3.4):
    return "".join(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{r}" fill="{color}"/>' for x, y in pts)


def figure(a_table, b, c_rows, c_agg):
    W, H = 1000, 720
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" '
           f'role="img" aria-labelledby="t d" font-family="Pretendard,-apple-system,'
           f'BlinkMacSystemFont,\'Apple SD Gothic Neo\',\'Noto Sans KR\',sans-serif">',
           '<title id="t">CDC 실측 요약 — 지연, 슬롯 적체, 컷오버</title>',
           '<desc id="d">PostgreSQL 16.2 논리 복제에서 처리량별 동기화 지연, 구독자 중단 시 '
           '슬롯 WAL 적체와 방어, 무중단 컷오버 단계별 소요 시간.</desc>',
           f'<rect width="{W}" height="{H}" fill="#f7f9fc"/>']

    # ---- panel A: lag vs throughput
    px, py, pw, ph = 16, 16, 468, 300
    out.append(panel(px, py, pw, ph, "A. 처리량 대비 동기화 지연",
                     "하트비트 커밋 → 구독자 적용 (ms), 20초 × 2회 중앙값"))
    ax0, ax1, ay0, ay1 = px + 56, px + pw - 20, py + 66, py + ph - 46
    pts = [r for r in a_table if r.get("pub_tps")]
    if pts:
        xs = [0] + [r["pub_tps"] for r in pts]
        xmax = max(xs) * 1.15
        ymax = max([r["hb_p95_ms"] or 0 for r in pts] + [50]) * 1.2
        sx = Scale(0, xmax, ax0, ax1)
        sy = Scale(0, ymax, ay1, ay0)
        out.append(axis_y(ax0, ax1, ay0, ay1, [0, ymax / 4, ymax / 2, 3 * ymax / 4, ymax],
                          "지연(ms)", lambda v: f"{v:.0f}"))
        prev_x = None
        for r in pts:
            x = sx(r["pub_tps"])
            out.append(f'<line x1="{x:.1f}" y1="{ay0}" x2="{x:.1f}" y2="{ay1}" stroke="{GRID}"/>')
            label = {"w2_200": "요청 200", "w4_500": "요청 500",
                     "w8_1200": "요청 1,200", "w16_max": "무제한"}.get(r["scenario"], r["scenario"])
            dy = 0 if (prev_x is None or x - prev_x > 58) else 18
            out.append(txt(x, ay1 + 16 + dy, f'{r["pub_tps"]:.0f} TPS', 10, MUTED, anchor="middle"))
            out.append(txt(x, ay1 + 30 + dy, label, 9, MUTED, anchor="middle"))
            prev_x = x
        p95 = [(sx(r["pub_tps"]), sy(r["hb_p95_ms"])) for r in pts if r["hb_p95_ms"]]
        p50 = [(sx(r["pub_tps"]), sy(r["hb_p50_ms"])) for r in pts if r["hb_p50_ms"]]
        out.append(polylines(p95, WARN))
        out.append(polylines(p50, ACCENT))
        out.append(dots(p95, WARN, 3.6))
        out.append(dots(p50, ACCENT, 3.6))
        out.append(txt(ax1, ay0 - 12, "TPS(게시자 실제)", 10, MUTED, anchor="end"))
        out.append(f'<line x1="{ax0}" y1="{ay0}" x2="{ax0}" y2="{ay1}" stroke="{LINE}"/>')
        out.append(f'<line x1="{ax0}" y1="{ay1}" x2="{ax1}" y2="{ay1}" stroke="{LINE}"/>')
        lx, ly = ax0 + 14, ay0 + 16
        out.append(f'<line x1="{lx}" y1="{ly}" x2="{lx + 18}" y2="{ly}" stroke="{ACCENT}" stroke-width="2"/>')
        out.append(txt(lx + 24, ly + 4, "p50", 10, SOFT))
        out.append(f'<line x1="{lx + 56}" y1="{ly}" x2="{lx + 74}" y2="{ly}" stroke="{WARN}" stroke-width="2"/>')
        out.append(txt(lx + 80, ly + 4, "p95", 10, SOFT))

    # ---- panel B: retained WAL
    px2, pw2 = 500, 484
    out.append(panel(px2, py, pw2, ph, "B. 구독자 중단 시 슬롯 WAL 적체",
                     "슬롯 때문에 게시자가 보관하는 WAL (MB)"))
    bx0, bx1, by0, by1 = px2 + 54, px2 + pw2 - 18, py + 66, py + ph - 46
    rows = []
    p = os.path.join(OUT, "b_slot.csv")
    if os.path.exists(p):
        rows = list(csv.DictReader(open(p, encoding="utf-8")))
    series = {}
    for r in rows:
        series.setdefault(r["phase"], []).append(
            (float(r["el_s"]), int(r["wal_retained_bytes"] or 0) / 1e6))
    inv = []
    p2 = os.path.join(OUT, "b_invalidate.csv")
    if os.path.exists(p2):
        for r in csv.DictReader(open(p2, encoding="utf-8")):
            inv.append((float(r["el_s"]), int(r["wal_retained_bytes"] or 0) / 1e6))
    allpts = [p for v in series.values() for p in v] + inv
    if allpts:
        xmax = max(p[0] for p in allpts) * 1.02
        ymax = max(p[1] for p in allpts) * 1.12
        sx = Scale(0, xmax, bx0, bx1)
        sy = Scale(0, ymax, by1, by0)
        tick_vals = [0, ymax / 4, ymax / 2, 3 * ymax / 4, ymax]
        out.append(axis_y(bx0, bx1, by0, by1, tick_vals, "WAL(MB)", lambda v: f"{v:.0f}"))
        for t in (0, xmax / 4, xmax / 2, 3 * xmax / 4, xmax):
            out.append(txt(sx(t), by1 + 16, f"{t:.0f}s", 10, MUTED, anchor="middle"))
        colors = {"b1_unguarded": WARN, "b3_guarded": ACCENT}
        labels = {"b1_unguarded": "가드 없음 (−1)", "b3_guarded": "가드 64MB"}
        for name, pts in series.items():
            if name not in colors:
                continue
            peak = max(range(len(pts)), key=lambda i: pts[i][1])
            pts = pts[:peak + 1]
            out.append(polylines([(sx(t), sy(v)) for t, v in pts], colors[name], 2.2))
            if pts:
                t_end, v_end = pts[-1]
                out.append(txt(sx(t_end) - 4, sy(v_end) - 8, labels[name], 10, colors[name],
                               anchor="end"))
        if inv:
            out.append(polylines([(sx(t), sy(v)) for t, v in inv], INK, 2.2, 'stroke-dasharray="4 3"'))
            out.append(txt(sx(inv[-1][0]) + 6, sy(inv[-1][1]) + 4, "가드 16MB · 슬롯 lost", 10, INK))
        out.append(f'<line x1="{bx0}" y1="{by0}" x2="{bx0}" y2="{by1}" stroke="{LINE}"/>')
        out.append(f'<line x1="{bx0}" y1="{by1}" x2="{bx1}" y2="{by1}" stroke="{LINE}"/>')

    # ---- panel C: cutover waterfall
    px3, py3, pw3, ph3 = 16, 332, 968, 372
    out.append(panel(px3, py3, pw3, ph3, "C. 무중단 컷오버 단계별 소요",
                     "5회 안전 컷오버 + 각 단계를 빼봤을 때 (ms, 앱 첫 쓰기까지)"))
    cx0, cx1, cy0, cy1 = px3 + 64, px3 + pw3 - 24, py3 + 78, py3 + ph3 - 58
    safe = [r for r in c_rows if r["mode"] == "safe" and r["cutover_ms"]]
    if safe:
        ymax = max(r["cutover_ms"] for r in safe) * 1.15
        sy = Scale(0, ymax, cy1, cy0)
        out.append(axis_y(cx0, cx1, cy0, cy1, [0, ymax / 4, ymax / 2, 3 * ymax / 4, ymax],
                          "ms", lambda v: f"{v:.0f}"))
        bw = min(64, (cx1 - cx0) / max(1, len(safe) * 1.8))
        parts = [("freeze_ms", "#9aa6b5", "읽기전용 전환"), ("drain_ms", ACCENT, "잔여 반영"),
                 ("seqsync_ms", "#7cc3b7", "시퀀스 동기화"),
                 ("promote_ms", "#3f5a75", "승격"), ("first_write_ms", WARN, "첫 쓰기")]
        for i, r in enumerate(safe):
            x = cx0 + (i + 0.5) * (cx1 - cx0) / len(safe) - bw / 2
            acc = 0.0
            for key, color, _ in parts:
                v = r.get(key) or 0
                y_top = sy(acc + v)
                y_bot = sy(acc)
                out.append(f'<rect x="{x:.1f}" y="{y_top:.1f}" width="{bw:.1f}" '
                           f'height="{max(0.6, y_bot - y_top):.1f}" fill="{color}"/>')
                acc += v
            out.append(txt(x + bw / 2, cy1 + 18, r["round"].replace("_", " "), 10, MUTED,
                           anchor="middle"))
            out.append(txt(x + bw / 2, sy(acc) - 6, f'{acc:.0f}', 10, INK, anchor="middle",
                           weight="600"))
        for j, (_, color, label) in enumerate(parts):
            lx = cx1 - 5 * 104 + j * 104
            ly = py3 + 26
            out.append(f'<rect x="{lx}" y="{ly - 9}" width="10" height="10" rx="2" fill="{color}"/>')
            out.append(txt(lx + 15, ly, label, 9.5, SOFT))
        note = ("단계를 빼면: 읽기전용·잔여반영 생략 5회 중 4~5행 유실·아웃박스 2회 중복, "
                "시퀀스 생략 시 첫 쓰기 10초 내 실패(중복키 671회)")
        out.append(txt(cx0, py3 + ph3 - 8, note, 10, WARN))
    out.append("</svg>")
    return "\n".join(out)


def main():
    os.makedirs(DOCS, exist_ok=True)
    a = summarise_a()
    b = summarise_b()
    c_rows, c_agg = summarise_c()
    summary = {"experiment_a": a, "experiment_b": b, "experiment_c": c_rows,
               "experiment_c_summary": c_agg, "experiment_d": summarise_d()}
    with open(os.path.join(OUT, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)
    svg = figure(a, b, c_rows, c_agg)
    with open(os.path.join(DOCS, "cdc-lag-benchmark.svg"), "w", encoding="utf-8") as f:
        f.write(svg)
    print(json.dumps(summary, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
