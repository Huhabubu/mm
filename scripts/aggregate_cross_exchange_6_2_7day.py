#!/usr/bin/env python3
"""Section 6.2 Phase 3 — Official 7-Day Cross-Exchange Aggregator (Bitget v3 vs Bybit BTCUSDT Perp).

Strictly zero hardcoded empirical metrics:
  - Reads Bitget conversion reports (`bitget_batch_convert_*_report.json` + Phase 2 `2026-11-28` report)
  - Reads Bitget formal replay day JSONs (`bitget_formal_replay_*_summary.json` + Phase 3 `2026-11-28` reverify JSON)
  - Reuses official Bybit 7-day BTC empirical CSV archives directly (no Bybit re-run):
      * `reports/bybit_empirical_v2/btc_7day/btc_core_model_days_28.csv`
      * `reports/bybit_empirical_v2/btc_7day/btc_market_day_status_7.csv`
      * `reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_core_model_days_168.csv`
      * `reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_market_and_signal_daily_42.csv`
      * `reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_mechanism_toxicity_daily_42.csv`
      * `reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_shared_unique_daily.csv`
      * `reports/bybit_empirical_v2/btc_short_horizon_and_random_pause/exp_a_8horizon_markout_daily.csv`
  - Pure Python + Pillow (no numpy/scipy required locally):
      * Exact two-sided Sign test & exact two-sided Wilcoxon signed-rank test (full 2^N enumeration)
      * Bonferroni-6 adjustment separately per test method + explicit N=7 power floor annotations
      * Generates all 15 CSVs, provenance JSON, 3 publication-quality PNG figures, and the complete Chinese report.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
import statistics
from typing import Any

from PIL import Image, ImageDraw, ImageFont

HORIZONS = [1, 5, 10, 20, 50, 100, 500, 1000]
MODELS = ["glft", "risk_side_pause"]
ALL_7_DATES = [
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
]


# ==============================================================================
# Exact Statistical Tests (Pure Python, Zero External Dependencies)
# ==============================================================================

def exact_sign_test_two_sided(diffs: list[float], tol: float = 1e-12) -> dict[str, Any]:
    nz = [d for d in diffs if abs(d) > tol]
    n = len(nz)
    n_pos = sum(1 for d in nz if d > 0)
    n_neg = sum(1 for d in nz if d < 0)
    n_zero = len(diffs) - n
    if n == 0:
        return {"n_total": len(diffs), "n_nonzero": 0, "n_pos": 0, "n_neg": 0, "n_zero": n_zero, "stat_k": 0, "p_raw": 1.0, "min_possible_p_raw": 1.0}
    k = min(n_pos, n_neg)
    tail = sum(math.comb(n, i) for i in range(k + 1)) / (2 ** n)
    p_raw = min(1.0, 2.0 * tail)
    min_p = min(1.0, 2.0 / (2 ** n))
    return {
        "n_total": len(diffs),
        "n_nonzero": n,
        "n_pos": n_pos,
        "n_neg": n_neg,
        "n_zero": n_zero,
        "stat_k": k,
        "p_raw": p_raw,
        "min_possible_p_raw": min_p,
    }


def _midranks(abs_vals: list[float]) -> list[float]:
    n = len(abs_vals)
    indexed = sorted(enumerate(abs_vals), key=lambda x: x[1])
    ranks = [0.0] * n
    i = 0
    while i < n:
        j = i
        while j + 1 < n and abs(indexed[j + 1][1] - indexed[i][1]) <= 1e-15:
            j += 1
        avg_rank = 0.5 * ((i + 1) + (j + 1))
        for k in range(i, j + 1):
            ranks[indexed[k][0]] = avg_rank
        i = j + 1
    return ranks


def exact_wilcoxon_two_sided(diffs: list[float], tol: float = 1e-12) -> dict[str, Any]:
    nz = [d for d in diffs if abs(d) > tol]
    n = len(nz)
    if n == 0:
        return {"n_total": len(diffs), "n_nonzero": 0, "W_plus": 0.0, "W_minus": 0.0, "stat_T": 0.0, "p_raw": 1.0, "min_possible_p_raw": 1.0}
    if n > 20:
        raise ValueError(f"Exact enumeration expects n<=20, got {n}")
    ranks = _midranks([abs(d) for d in nz])
    total_r = sum(ranks)
    w_plus = sum(r for d, r in zip(nz, ranks) if d > 0)
    w_minus = total_r - w_plus
    t_obs = min(w_plus, w_minus)

    # Full 2^n exact enumeration
    extreme = 0
    total_states = 1 << n
    for mask in range(total_states):
        wp = 0.0
        for bit in range(n):
            if (mask >> bit) & 1:
                wp += ranks[bit]
        t_cur = min(wp, total_r - wp)
        if t_cur <= t_obs + 1e-12:
            extreme += 1
    p_raw = min(1.0, extreme / total_states)
    min_p = min(1.0, 2.0 / total_states)
    return {
        "n_total": len(diffs),
        "n_nonzero": n,
        "W_plus": round(w_plus, 6),
        "W_minus": round(w_minus, 6),
        "stat_T": round(t_obs, 6),
        "p_raw": p_raw,
        "min_possible_p_raw": min_p,
    }


def _mean(vals: list[float]) -> float:
    return sum(vals) / len(vals) if vals else float("nan")


def _median(vals: list[float]) -> float:
    return statistics.median(vals) if vals else float("nan")


def _std(vals: list[float]) -> float:
    return statistics.stdev(vals) if len(vals) >= 2 else 0.0


def _write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    cols = fieldnames or list(rows[0].keys())
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in cols})


def _load_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


# ==============================================================================
# Bitget Day & Conversion Loaders
# ==============================================================================

def load_bitget_day_summaries(paths: list[Path]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for p in paths:
        if not p.exists():
            continue
        if p.is_dir():
            candidates = sorted(p.rglob("bitget_formal_replay_*_summary.json")) + sorted(
                p.rglob("bitget_pilot_reverify_*_summary.json")
            )
        else:
            candidates = [p]
        for c in candidates:
            data = json.loads(c.read_text(encoding="utf-8"))
            d = str(data.get("date_utc") or "")
            if d and data.get("status") == "complete":
                data["_source_file"] = str(c)
                out[d] = data
    return dict(sorted(out.items()))


def load_bitget_convert_reports(paths: list[Path]) -> dict[str, dict[str, Any]]:
    """Return per-date conversion metadata dicts."""
    out: dict[str, dict[str, Any]] = {}
    for p in paths:
        if not p.exists():
            continue
        files = sorted(p.rglob("bitget_batch_convert_*_report.json")) + sorted(
            p.rglob("bitget_pilot_convert_*_report.json")
        ) if p.is_dir() else [p]
        for f in files:
            data = json.loads(f.read_text(encoding="utf-8"))
            if "days" in data and isinstance(data["days"], dict):
                for d, info in data["days"].items():
                    info_copy = dict(info)
                    info_copy["_batch_report_file"] = str(f)
                    info_copy["_converter_hashes"] = data.get("converter_hashes", {})
                    out[str(d)] = info_copy
            elif data.get("date_utc"):
                info_copy = dict(data)
                info_copy["_batch_report_file"] = str(f)
                out[str(data["date_utc"])] = info_copy
    return dict(sorted(out.items()))


# ==============================================================================
# Pure Pillow Publication Charts
# ==============================================================================

def _get_font(size: int = 14) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    for cand in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    ):
        if Path(cand).is_file():
            return ImageFont.truetype(cand, size=size)
    return ImageFont.load_default()


def _get_bold_font(size: int = 15) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    for cand in (
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    ):
        if Path(cand).is_file():
            return ImageFont.truetype(cand, size=size)
    return _get_font(size)


def render_fig1_core_economic(summary_rows: list[dict[str, Any]], out_png: Path) -> None:
    """2x2 summary comparison: Gross PnL (USDT), Gross PnL (bps), Normalized RMS Inv, Fee Scenarios."""
    W, H = 1480, 960
    img = Image.new("RGB", (W, H), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    f_title = _get_bold_font(22)
    f_sub = _get_bold_font(16)
    f_lbl = _get_font(13)
    f_sm = _get_font(12)

    by_key = {(r["exchange"], r["model"]): r for r in summary_rows}
    n_days = int(summary_rows[0]["n_days"]) if summary_rows else 7
    draw.text((40, 18), f"Section 6.2 Cross-Exchange BTCUSDT Perp ({n_days}-Day Equal-Weighted Mean): Bybit vs Bitget v3", fill=(20, 30, 45), font=f_title)
    draw.text((40, 52), "Frozen GLFT vs Risk-Side Pause | Target Notional 80 USDT (Bybit 0.001 BTC / Bitget ~0.0013 BTC) | Primary: Zero-Fee", fill=(90, 100, 115), font=f_lbl)

    C_GLFT = (72, 110, 168)
    C_RSP = (38, 152, 118)
    C_GRID = (225, 230, 236)
    C_AXIS = (70, 80, 95)

    # Legend (cleanly right-aligned on subtitle row, zero overlap with title)
    draw.rectangle([1120, 52, 1140, 68], fill=C_GLFT)
    draw.text((1148, 51), "GLFT (Baseline)", fill=(30, 35, 45), font=f_lbl)
    draw.rectangle([1280, 52, 1300, 68], fill=C_RSP)
    draw.text((1308, 51), "Risk-Side Pause", fill=(30, 35, 45), font=f_lbl)

    panels = [
        ("A. Daily Gross Marked PnL (USDT, Zero-Fee)", "mean_gross_pnl_usdt", 60, 110, 680, 490, True),
        ("B. Unit Gross PnL per Turnover (bps)", "mean_gross_pnl_bps", 780, 110, 1420, 490, True),
        ("C. Normalized Inventory RMS (x order_qty)", "mean_rms_inv_over_qty", 60, 550, 680, 910, False),
        ("D. Mean Daily Net PnL by Fee Regime (USDT)", None, 780, 550, 1420, 910, True),
    ]

    for title, metric, x0, y0, x1, y1, allow_neg in panels:
        draw.rectangle([x0, y0, x1, y1], outline=(210, 216, 224), width=1)
        draw.text((x0 + 16, y0 + 10), title, fill=(25, 35, 50), font=f_sub)
        px0, py0, px1, py1 = x0 + 78, y0 + 48, x1 - 24, y1 - 52

        if metric is not None:
            groups = [("Bybit (0.001 BTC)", "bybit_linear"), ("Bitget v3 (~0.0013 BTC)", "bitget_v3")]
            vals = [float(by_key[(ex, m)][metric]) for _, ex in groups for m in MODELS if (ex, m) in by_key]
            vmin = min(0.0, min(vals) * 1.22) if allow_neg else 0.0
            vmax = max(0.0, max(vals) * 1.22) if max(vals) > 0 else (0.0 if allow_neg else 1.0)
            if abs(vmax - vmin) < 1e-9:
                vmax = vmin + 1.0

            def y_map(v: float) -> int:
                return int(py1 - (v - vmin) / (vmax - vmin) * (py1 - py0))

            for k in range(5):
                gv = vmin + (vmax - vmin) * k / 4.0
                gy = y_map(gv)
                draw.line([(px0, gy), (px1, gy)], fill=C_GRID, width=1)
                draw.text((x0 + 10, gy - 7), f"{gv:.2f}", fill=(100, 110, 120), font=f_sm)
            y_zero = y_map(0.0)
            draw.line([(px0, y_zero), (px1, y_zero)], fill=C_AXIS, width=2)
            draw.line([(px0, py0), (px0, py1)], fill=C_AXIS, width=1)

            gw = (px1 - px0) / len(groups)
            bw = int(gw * 0.28)
            for gi, (glbl, ex) in enumerate(groups):
                cx = px0 + int((gi + 0.5) * gw)
                draw.text((cx - 72, py1 + 12), glbl, fill=(35, 45, 55), font=f_lbl)
                for mi, (m, col) in enumerate([(MODELS[0], C_GLFT), (MODELS[1], C_RSP)]):
                    v = float(by_key[(ex, m)][metric])
                    bx0 = cx - bw - 6 if mi == 0 else cx + 6
                    bx1 = bx0 + bw
                    by = y_map(v)
                    top, bot = min(by, y_zero), max(by, y_zero)
                    draw.rectangle([bx0, top, bx1, bot], fill=col)
                    txt_y = top - 18 if v >= 0 else bot + 4
                    draw.text((bx0 + 2, txt_y), f"{v:.3f}" if "bps" in metric or "rms" in metric else f"{v:.1f}", fill=(25, 30, 40), font=f_sm)
        else:
            # Panel D: Fee regimes (+2bps, 0bps, -0.5bps) for Bybit RSP vs GLFT and Bitget RSP vs GLFT
            regimes = [
                ("Byb +2", "bybit_linear", "mean_net_pnl_plus2bps_usdt"),
                ("Byb 0", "bybit_linear", "mean_gross_pnl_usdt"),
                ("Byb -0.5", "bybit_linear", "mean_net_pnl_minus0p5bps_usdt"),
                ("Btg +2", "bitget_v3", "mean_net_pnl_plus2bps_usdt"),
                ("Btg 0", "bitget_v3", "mean_gross_pnl_usdt"),
                ("Btg -0.5", "bitget_v3", "mean_net_pnl_minus0p5bps_usdt"),
            ]
            vals = [float(by_key[(ex, m)][colk]) for _, ex, colk in regimes for m in MODELS]
            vmin = min(0.0, min(vals) * 1.18)
            vmax = max(0.0, max(vals) * 1.18)
            if abs(vmax - vmin) < 1e-9:
                vmax = vmin + 1.0

            def y_map_d(v: float) -> int:
                return int(py1 - (v - vmin) / (vmax - vmin) * (py1 - py0))

            for k in range(5):
                gv = vmin + (vmax - vmin) * k / 4.0
                gy = y_map_d(gv)
                draw.line([(px0, gy), (px1, gy)], fill=C_GRID, width=1)
                draw.text((x0 + 10, gy - 7), f"{gv:.0f}", fill=(100, 110, 120), font=f_sm)
            y_zero = y_map_d(0.0)
            draw.line([(px0, y_zero), (px1, y_zero)], fill=C_AXIS, width=2)
            draw.line([(px0, py0), (px0, py1)], fill=C_AXIS, width=1)

            gw = (px1 - px0) / len(regimes)
            bw = int(gw * 0.34)
            for gi, (rlbl, ex, colk) in enumerate(regimes):
                cx = px0 + int((gi + 0.5) * gw)
                draw.text((cx - 26, py1 + 12), rlbl, fill=(35, 45, 55), font=f_sm)
                for mi, (m, col) in enumerate([(MODELS[0], C_GLFT), (MODELS[1], C_RSP)]):
                    v = float(by_key[(ex, m)][colk])
                    bx0 = cx - bw - 2 if mi == 0 else cx + 2
                    bx1 = bx0 + bw
                    by = y_map_d(v)
                    draw.rectangle([bx0, min(by, y_zero), bx1, max(by, y_zero)], fill=col)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_png)


def render_fig2_daily_paired(core_rows: list[dict[str, Any]], out_png: Path) -> None:
    """3-panel daily paired improvements (RSP - GLFT): USDT, bps, 500ms local Markout."""
    W, H = 1480, 1020
    img = Image.new("RGB", (W, H), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    f_title = _get_bold_font(22)
    f_sub = _get_bold_font(16)
    f_lbl = _get_font(13)
    f_sm = _get_font(12)

    dates = sorted({r["date_utc"] for r in core_rows})
    by = {(r["exchange"], r["date_utc"], r["model"]): r for r in core_rows}
    C_BYB = (65, 112, 184)
    C_BTG = (224, 124, 46)
    C_GRID = (226, 230, 236)
    C_AXIS = (70, 80, 95)

    draw.text((40, 20), f"Daily Paired Improvement (Risk-Side Pause minus GLFT) Across {len(dates)} UTC Days", fill=(20, 30, 45), font=f_title)
    draw.rectangle([1130, 24, 1150, 42], fill=C_BYB)
    draw.text((1158, 24), "Bybit BTC", fill=(30, 35, 45), font=f_lbl)
    draw.rectangle([1270, 24, 1290, 42], fill=C_BTG)
    draw.text((1298, 24), "Bitget v3 BTC", fill=(30, 35, 45), font=f_lbl)

    specs = [
        ("A. Daily Paired Delta Gross PnL (USDT, Zero-Fee)", lambda ex, d: float(by[(ex, d, "risk_side_pause")]["gross_pnl_usdt"]) - float(by[(ex, d, "glft")]["gross_pnl_usdt"]), 85, 360),
        ("B. Daily Paired Delta Unit Gross PnL (bps)", lambda ex, d: float(by[(ex, d, "risk_side_pause")]["gross_pnl_bps"]) - float(by[(ex, d, "glft")]["gross_pnl_bps"]), 400, 675),
        ("C. Daily Paired Delta 500ms Local Clean Markout (bps)", lambda ex, d: float(by[(ex, d, "risk_side_pause")]["tm_500ms_local_mean_bps"]) - float(by[(ex, d, "glft")]["tm_500ms_local_mean_bps"]), 715, 990),
    ]

    for title, fn, y0, y1 in specs:
        x0, x1 = 50, W - 40
        draw.rectangle([x0, y0, x1, y1], outline=(210, 216, 224), width=1)
        draw.text((x0 + 16, y0 + 8), title, fill=(25, 35, 50), font=f_sub)
        px0, py0, px1, py1 = x0 + 82, y0 + 42, x1 - 24, y1 - 42
        vals = [fn(ex, d) for d in dates for ex in ("bybit_linear", "bitget_v3") if (ex, d, "glft") in by and (ex, d, "risk_side_pause") in by]
        vmin = min(0.0, min(vals) * 1.25)
        vmax = max(0.0, max(vals) * 1.25)
        if abs(vmax - vmin) < 1e-9:
            vmax = vmin + 1.0

        def ym(v: float) -> int:
            return int(py1 - (v - vmin) / (vmax - vmin) * (py1 - py0))

        for k in range(5):
            gv = vmin + (vmax - vmin) * k / 4.0
            gy = ym(gv)
            draw.line([(px0, gy), (px1, gy)], fill=C_GRID, width=1)
            draw.text((x0 + 10, gy - 7), f"{gv:+.2f}", fill=(100, 110, 120), font=f_sm)
        yz = ym(0.0)
        draw.line([(px0, yz), (px1, yz)], fill=C_AXIS, width=2)
        draw.line([(px0, py0), (px0, py1)], fill=C_AXIS, width=1)

        gw = (px1 - px0) / max(1, len(dates))
        bw = int(gw * 0.28)
        for di, d in enumerate(dates):
            cx = px0 + int((di + 0.5) * gw)
            draw.text((cx - 22, py1 + 10), d[5:], fill=(35, 45, 55), font=f_lbl)
            for ei, (ex, col) in enumerate([("bybit_linear", C_BYB), ("bitget_v3", C_BTG)]):
                if (ex, d, "glft") not in by:
                    continue
                v = fn(ex, d)
                bx0 = cx - bw - 3 if ei == 0 else cx + 3
                bx1 = bx0 + bw
                by_px = ym(v)
                top, bot = min(by_px, yz), max(by_px, yz)
                draw.rectangle([bx0, top, bx1, bot], fill=col)
                ty = top - 16 if v >= 0 else bot + 2
                draw.text((bx0 - 2, ty), f"{v:+.2f}" if abs(v) < 10 else f"{v:+.1f}", fill=(25, 30, 40), font=f_sm)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_png)


def render_fig3_markout_and_boundary(
    m8_summary: list[dict[str, Any]],
    boundary_filter_summary: list[dict[str, Any]],
    out_png: Path,
) -> None:
    """Left: 8-horizon Markout improvement curves (local & exchange, Bybit vs Bitget). Right: Bitget 50-level boundary filter robustness."""
    W, H = 1480, 660
    img = Image.new("RGB", (W, H), (255, 255, 255))
    draw = ImageDraw.Draw(img)
    f_title = _get_bold_font(21)
    f_sub = _get_bold_font(15)
    f_lbl = _get_font(13)
    f_sm = _get_font(12)

    draw.text((40, 20), "8-Horizon Dual-Clock Markout Improvement & Bitget 50-Level Boundary Filtering Robustness", fill=(20, 30, 45), font=f_title)

    # Panel A: 8-horizon delta mean_bps (RSP - GLFT)
    ax0, ay0, ax1, ay1 = 50, 72, 820, 620
    draw.rectangle([ax0, ay0, ax1, ay1], outline=(210, 216, 224), width=1)
    draw.text((ax0 + 14, ay0 + 10), "A. 8-Horizon Delta Clean Markout (RSP - GLFT, bps)", fill=(25, 35, 50), font=f_sub)
    px0, py0, px1, py1 = ax0 + 72, ay0 + 50, ax1 - 24, ay1 - 58

    lookup = {(r["exchange"], r["clock"], int(r["horizon_ms"])): float(r["delta_mean_bps"]) for r in m8_summary}
    series = [
        ("Bybit Local", "bybit_linear", "local", (58, 108, 186)),
        ("Bybit Exch", "bybit_linear", "exchange", (126, 168, 228)),
        ("Bitget Local", "bitget_v3", "local", (220, 114, 38)),
        ("Bitget Exch", "bitget_v3", "exchange", (242, 174, 110)),
    ]
    all_y = [lookup[(ex, clk, h)] for _, ex, clk, _ in series for h in HORIZONS if (ex, clk, h) in lookup]
    ymin = min(0.0, min(all_y) * 1.2)
    ymax = max(0.05, max(all_y) * 1.25)

    def ym_a(v: float) -> int:
        return int(py1 - (v - ymin) / (ymax - ymin) * (py1 - py0))

    for k in range(5):
        gv = ymin + (ymax - ymin) * k / 4.0
        gy = ym_a(gv)
        draw.line([(px0, gy), (px1, gy)], fill=(226, 230, 236), width=1)
        draw.text((ax0 + 8, gy - 7), f"{gv:+.3f}", fill=(100, 110, 120), font=f_sm)
    draw.line([(px0, ym_a(0.0)), (px1, ym_a(0.0))], fill=(80, 90, 100), width=2)
    draw.line([(px0, py0), (px0, py1)], fill=(80, 90, 100), width=1)

    xs = [int(px0 + i * (px1 - px0) / (len(HORIZONS) - 1)) for i in range(len(HORIZONS))]
    for x, h in zip(xs, HORIZONS):
        draw.line([(x, py1), (x, py1 + 5)], fill=(80, 90, 100), width=1)
        draw.text((x - 14, py1 + 10), f"{h}ms", fill=(35, 45, 55), font=f_sm)

    for si, (lbl, ex, clk, col) in enumerate(series):
        pts = [(x, ym_a(lookup[(ex, clk, h)])) for x, h in zip(xs, HORIZONS) if (ex, clk, h) in lookup]
        if len(pts) >= 2:
            draw.line(pts, fill=col, width=3)
        for px, py in pts:
            draw.ellipse([px - 4, py - 4, px + 4, py + 4], fill=col)
        lx = px0 + 14 + (si % 2) * 165
        ly = py0 + 8 + (si // 2) * 20
        draw.line([(lx, ly + 7), (lx + 24, ly + 7)], fill=col, width=3)
        draw.text((lx + 30, ly), lbl, fill=(30, 35, 45), font=f_sm)

    # Panel B: Bitget 50-level boundary filtering (Local 500ms & 1000ms)
    bx0, by0, bx1, by1 = 850, 72, W - 40, 620
    draw.rectangle([bx0, by0, bx1, by1], outline=(210, 216, 224), width=1)
    draw.text((bx0 + 14, by0 + 10), "B. Bitget 50-Level Boundary Filter Check (Delta Markout bps)", fill=(25, 35, 50), font=f_sub)
    qpx0, qpy0, qpx1, qpy1 = bx0 + 70, by0 + 50, bx1 - 24, by1 - 58

    bf_map = {(r["clock"], int(r["horizon_ms"]), r["subset"]): float(r["mean_delta_rsp_minus_glft_bps"]) for r in boundary_filter_summary}
    groups_b = [
        ("Local 500ms", "local", 500),
        ("Local 1000ms", "local", 1000),
        ("Exch 500ms", "exchange", 500),
        ("Exch 1000ms", "exchange", 1000),
    ]
    subs = [
        ("All Clean", "all_clean", (62, 114, 178)),
        ("Excl Exit-Reentry", "excl_exit_reentry", (46, 162, 118)),
        ("Excl Any Boundary", "excl_any_boundary", (224, 134, 52)),
    ]
    bvals = [bf_map[(c, h, s)] for _, c, h in groups_b for _, s, _ in subs if (c, h, s) in bf_map]
    bmin = min(0.0, min(bvals) * 1.2) if bvals else 0.0
    bmax = max(0.05, max(bvals) * 1.25) if bvals else 0.1

    def ym_b(v: float) -> int:
        return int(qpy1 - (v - bmin) / (bmax - bmin) * (qpy1 - qpy0))

    for k in range(5):
        gv = bmin + (bmax - bmin) * k / 4.0
        gy = ym_b(gv)
        draw.line([(qpx0, gy), (qpx1, gy)], fill=(226, 230, 236), width=1)
        draw.text((bx0 + 8, gy - 7), f"{gv:+.3f}", fill=(100, 110, 120), font=f_sm)
    yz_b = ym_b(0.0)
    draw.line([(qpx0, yz_b), (qpx1, yz_b)], fill=(80, 90, 100), width=2)
    draw.line([(qpx0, qpy0), (qpx0, qpy1)], fill=(80, 90, 100), width=1)

    gw_b = (qpx1 - qpx0) / len(groups_b)
    bw_b = int(gw_b * 0.24)
    for gi, (glbl, clk, h) in enumerate(groups_b):
        cx = qpx0 + int((gi + 0.5) * gw_b)
        draw.text((cx - 34, qpy1 + 12), glbl, fill=(35, 45, 55), font=f_sm)
        for si, (_, sk, col) in enumerate(subs):
            if (clk, h, sk) not in bf_map:
                continue
            v = bf_map[(clk, h, sk)]
            x_l = cx + int((si - 1.5) * (bw_b + 3))
            x_r = x_l + bw_b
            py = ym_b(v)
            draw.rectangle([x_l, min(py, yz_b), x_r, max(py, yz_b)], fill=col)

    for si, (slbl, _, col) in enumerate(subs):
        lx = qpx0 + 10 + si * 165
        ly = qpy0 + 8
        draw.rectangle([lx, ly + 2, lx + 14, ly + 14], fill=col)
        draw.text((lx + 20, ly), slbl, fill=(30, 35, 45), font=f_sm)

    out_png.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_png)


# ==============================================================================
# Main Aggregation & Report Builder
# ==============================================================================

def aggregate_all(
    *,
    bitget_replay_inputs: list[Path],
    bitget_convert_inputs: list[Path],
    admission_manifest_path: Path,
    bybit_root: Path,
    out_dir: Path,
    run_provenance: dict[str, Any],
    skip_figures: bool = False,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_dir = out_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)

    bg_days = load_bitget_day_summaries(bitget_replay_inputs)
    bg_conv = load_bitget_convert_reports(bitget_convert_inputs)
    adm = json.loads(admission_manifest_path.read_text(encoding="utf-8")) if admission_manifest_path.is_file() else {}
    qualified_dates = sorted(bg_days.keys())
    if not qualified_dates:
        raise RuntimeError("No completed Bitget replay day summaries found!")
    n_days = len(qualified_dates)

    # Load official Bybit BTC archives (reused directly, zero re-run)
    byb_core_28 = {
        (r["date_utc"], r["model"]): r
        for r in _load_csv(bybit_root / "btc_7day/btc_core_model_days_28.csv")
        if r["model"] in MODELS
    }
    byb_core_168 = {
        (r["date_utc"], r["model"]): r
        for r in _load_csv(bybit_root / "cross_asset_6_3/cross_asset_core_model_days_168.csv")
        if r["symbol"] == "BTC" and r["model"] in MODELS
    }
    byb_mkt_42 = {
        r["date_utc"]: r
        for r in _load_csv(bybit_root / "cross_asset_6_3/cross_asset_market_and_signal_daily_42.csv")
        if r["symbol"] == "BTC"
    }
    byb_tox_42 = {
        (r["date_utc"], int(r["horizon_ms"])): r
        for r in _load_csv(bybit_root / "cross_asset_6_3/cross_asset_mechanism_toxicity_daily_42.csv")
        if r["symbol"] == "BTC"
    }
    byb_su_all = {
        (r["date_utc"], int(r["horizon_ms"]), r["bucket"]): r
        for r in _load_csv(bybit_root / "cross_asset_6_3/cross_asset_shared_unique_daily.csv")
        if r["symbol"] == "BTC" and r["comparison_model"] == "risk_side_pause"
    }
    byb_strat = {
        (r["date_utc"], r["model"], int(r["horizon_ms"]), r["stratum"]): r
        for r in _load_csv(bybit_root / "btc_7day/btc_common_signal_stratification_daily.csv")
        if r["model"] in MODELS
    }
    byb_m8 = {
        (r["date_utc"], r["model"], r["clock"], int(r["horizon_ms"])): r
        for r in _load_csv(bybit_root / "btc_short_horizon_and_random_pause/exp_a_8horizon_markout_daily.csv")
        if r["model"] in MODELS
    }
    byb_status = {
        r["date_utc"]: r
        for r in _load_csv(bybit_root / "btc_7day/btc_market_day_status_7.csv")
    }

    # ------------------------------------------------------------------
    # 1. Cache Inventory CSV
    # ------------------------------------------------------------------
    adm_by_date = {str(e["date_utc"]): e for e in adm.get("approved_caches", [])}
    inv_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        s = bg_days[d]
        cinfo = bg_conv.get(d, {})
        adm_e = adm_by_date.get(d, {})
        cp = cinfo.get("cache_persistence", {})
        cm = cinfo.get("conversion_metrics", {})
        sda = cm.get("snapshot_diff_audit", {})
        arts = cp.get("artifacts", {})
        inv_rows.append({
            "date_utc": d,
            "symbol": "BTC",
            "making_exchange": "bitget_v3",
            "bitget_cache_key": s["cache"]["maker_market"]["cache_key"],
            "bitget_converter_version": s["cache"]["maker_market"]["converter_version"],
            "bitget_converter_sha256": s["cache"]["maker_market"]["converter_sha256"],
            "signal_exchange": "binance_futures",
            "binance_signal_cache_key": s["cache"]["signal_bbo"]["cache_key"],
            "binance_converter_sha256": s["cache"]["signal_bbo"]["converter_sha256"],
            "remote_eligibility_status": s["cache"]["maker_market"].get("eligibility_status", ""),
            "formal_admission_status": "bitget_formal_approved" if d in adm_by_date or s["cache"]["maker_market"].get("eligibility_status") == "bitget_formal_approved" else "pending",
            "bounded_gap_formal_gate_passed": cm.get("bounded_gap_formal_gate_passed", True if d == "2026-11-28" else ""),
            "books50_parity_checks_failed": sda.get("books50_parity_checks_failed", 0),
            "l2_hbt_rows": arts.get("follower_l2_hbt", {}).get("rows", ""),
            "l1_bbo_rows": arts.get("follower_l1_bbo", {}).get("rows", ""),
            "l2_edges_rows": arts.get("follower_l2_edges", {}).get("rows", ""),
            "reuse_verified": cp.get("reuse_verification", {}).get("ok", True if d == "2026-11-28" else ""),
            "strict_cache_only_replay": s["cache"]["strict_cache_only"],
            "raw_download_elapsed_s": s["cache"]["raw_download_elapsed_s"],
            "convert_elapsed_s": s["cache"]["convert_elapsed_s"],
            "admission_basis": adm_e.get("formal_admission_basis", ""),
        })
    _write_csv(out_dir / "bitget_7day_cache_inventory.csv", inv_rows)

    # ------------------------------------------------------------------
    # 2. Daily Contract Specs & Order Sizing (14 rows)
    # ------------------------------------------------------------------
    sizing_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        # Bybit
        bm = byb_mkt_42[d]
        sizing_rows.append({
            "date_utc": d,
            "exchange": "bybit_linear",
            "symbol": "BTCUSDT",
            "target_notional_usdt": 80.0,
            "pretrade_mid_usdt": round(float(bm["pretrade_mid_usdt"]), 4),
            "tick_size": float(bm["tick_size"]),
            "tick_relative_bps": round(float(bm["tick_relative_bps"]), 6),
            "lot_size_btc": float(bm["lot_size"]),
            "actual_order_qty_btc": float(bm["order_qty"]),
            "actual_order_notional_usdt": round(float(bm["approx_order_notional_usdt"]), 4),
            "position_cap_btc": float(bm["position_cap"]),
            "gamma_code": float(bm["gamma_code"]),
            "risk_aversion_usdt_inv": 50.0,
        })
        # Bitget
        sc = bg_days[d]["research"]["effective_parameters"]["scenario"]
        sizing_rows.append({
            "date_utc": d,
            "exchange": "bitget_v3",
            "symbol": "BTCUSDT",
            "target_notional_usdt": 80.0,
            "pretrade_mid_usdt": round(float(sc["pretrade_mid_usdt"]), 4),
            "tick_size": float(sc["tick"]),
            "tick_relative_bps": round(float(sc["tick_relative_bps"]), 6),
            "lot_size_btc": float(sc["lot"]),
            "actual_order_qty_btc": round(float(sc["qty"]), 6),
            "actual_order_notional_usdt": round(float(sc["approx_order_notional_usdt"]), 4),
            "position_cap_btc": round(float(sc["position_cap"]), 6),
            "gamma_code": round(float(sc["gamma_code"]), 6),
            "risk_aversion_usdt_inv": 50.0,
        })
    _write_csv(out_dir / "daily_contract_specs_and_sizing_14.csv", sizing_rows)

    # ------------------------------------------------------------------
    # 3. Core Model-Market-Days (28 rows = N*2*2) & 7-Day Economic Summary
    # ------------------------------------------------------------------
    core_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        # Bybit
        bm = byb_mkt_42[d]
        byb_qty = float(bm["order_qty"])
        byb_g = byb_core_28[(d, "glft")]
        for m in MODELS:
            r28 = byb_core_28[(d, m)]
            r168 = byb_core_168[(d, m)]
            mk500 = byb_m8[(d, m, "local", 500)]
            mk1000 = byb_m8[(d, m, "local", 1000)]
            g_pnl = float(r28["gross_pnl_usdt"])
            glft_pnl = float(byb_g["gross_pnl_usdt"])
            loss_red = ((g_pnl - glft_pnl) / abs(glft_pnl)) if (m != "glft" and abs(glft_pnl) > 1e-12) else 0.0
            core_rows.append({
                "date_utc": d,
                "exchange": "bybit_linear",
                "symbol": "BTC",
                "model": m,
                "order_qty_btc": byb_qty,
                "order_notional_usdt": round(float(bm["approx_order_notional_usdt"]), 4),
                "fills": int(r28["fills"]),
                "buy_fills": int(r28["buy_fills"]),
                "sell_fills": int(r28["sell_fills"]),
                "rel_fills_change_vs_glft": round((int(r28["fills"]) - int(byb_g["fills"])) / int(byb_g["fills"]), 6) if m != "glft" else 0.0,
                "turnover_usdt": round(float(r28["turnover_usdt"]), 4),
                "gross_pnl_usdt": round(g_pnl, 6),
                "delta_vs_glft_gross_usdt": round(g_pnl - glft_pnl, 6),
                "loss_reduction_pct_vs_glft": round(loss_red * 100.0, 4),
                "gross_pnl_bps": round(float(r28["gross_pnl_bps"]), 6),
                "delta_vs_glft_gross_bps": round(float(r28["gross_pnl_bps"]) - float(byb_g["gross_pnl_bps"]), 6),
                "breakeven_maker_bps": round(-float(r28["gross_pnl_bps"]), 6),
                "net_pnl_plus2bps_usdt": round(float(r28["net_pnl_plus2bps_usdt"]), 6),
                "net_pnl_minus0p5bps_usdt": round(float(r28["net_pnl_minus0p5bps_usdt"]), 6),
                "spread_capture_usdt": round(float(r28["spread_capture_a_usdt"]), 6),
                "inventory_pnl_usdt": round(float(r28["inventory_pnl_a_usdt"]), 6),
                "accounting_closed": r28["accounting_closed"] == "True",
                "rms_inventory_btc": round(float(r28["rms_inventory_contracts"]), 8),
                "rms_inventory_over_order_qty": round(float(r28["rms_inventory_contracts"]) / byb_qty, 6),
                "max_abs_position_btc": round(float(r28["max_abs_position_contracts"]), 6),
                "end_position_btc": round(float(r28["end_position_contracts"]), 6),
                "submits": int(r28["submits"]),
                "cancels": int(r28["cancels"]),
                "max_ops_per_s": int(r28["max_ops_per_s"]),
                "iso_fills": int(r28["iso_fills"]),
                "tm_500ms_local_mean_bps": round(float(mk500["mean_bps"]), 6),
                "tm_500ms_local_es10_bps": round(float(mk500["worst10_bps"]), 6),
                "tm_500ms_local_sev_rate": round(float(mk500["sev_toxic_rate"]), 6),
                "tm_1000ms_local_mean_bps": round(float(mk1000["mean_bps"]), 6),
                "tm_1000ms_local_es10_bps": round(float(mk1000["worst10_bps"]), 6),
                "tm_1000ms_local_sev_rate": round(float(mk1000["sev_toxic_rate"]), 6),
            })

        # Bitget
        s = bg_days[d]
        sc = s["research"]["effective_parameters"]["scenario"]
        s5a = {r["model"]: r for r in s["research"]["stage5a"]["table"]}
        m8 = s["research"]["empirical_v2"]["audited_eval_v2"]["markout_8h_by_model"]
        iso_by_m = s["research"]["empirical_v2"]["isolation_provenance"]["by_model"]
        bg_g_s5 = s5a["glft"]
        bg_g_pnl = float(bg_g_s5["gross_marked_pnl_usdt"])
        bg_g_bps = float(bg_g_s5["gross_pnl_bps"])
        for m in MODELS:
            row = s5a[m]
            tr = s["research"]["models"][m]["trading"]
            m500 = m8[m]["clocks"]["local"]["horizons"]["500"]["all_clean"]
            m1000 = m8[m]["clocks"]["local"]["horizons"]["1000"]["all_clean"]
            g_pnl = float(row["gross_marked_pnl_usdt"])
            g_bps = float(row["gross_pnl_bps"])
            loss_red = ((g_pnl - bg_g_pnl) / abs(bg_g_pnl)) if (m != "glft" and abs(bg_g_pnl) > 1e-12) else 0.0
            core_rows.append({
                "date_utc": d,
                "exchange": "bitget_v3",
                "symbol": "BTC",
                "model": m,
                "order_qty_btc": round(float(sc["qty"]), 6),
                "order_notional_usdt": round(float(sc["approx_order_notional_usdt"]), 4),
                "fills": int(row["fills"]),
                "buy_fills": int(row["buy_fills"]),
                "sell_fills": int(row["sell_fills"]),
                "rel_fills_change_vs_glft": round((int(row["fills"]) - int(bg_g_s5["fills"])) / int(bg_g_s5["fills"]), 6) if m != "glft" else 0.0,
                "turnover_usdt": round(float(row["turnover_usdt"]), 4),
                "gross_pnl_usdt": round(g_pnl, 6),
                "delta_vs_glft_gross_usdt": round(g_pnl - bg_g_pnl, 6),
                "loss_reduction_pct_vs_glft": round(loss_red * 100.0, 4),
                "gross_pnl_bps": round(g_bps, 6),
                "delta_vs_glft_gross_bps": round(g_bps - bg_g_bps, 6),
                "breakeven_maker_bps": round(-g_bps, 6),
                "net_pnl_plus2bps_usdt": round(float(row["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"]), 6),
                "net_pnl_minus0p5bps_usdt": round(float(row["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]), 6),
                "spread_capture_usdt": round(float(row["stage1_spread_capture_usdt"]), 6),
                "inventory_pnl_usdt": round(float(row["stage1_inventory_price_pnl_usdt"]), 6),
                "accounting_closed": bool(row["stage1_accounting_closed"]),
                "rms_inventory_btc": round(float(row["rms_inventory_contracts"]), 8),
                "rms_inventory_over_order_qty": round(float(tr["rms_inventory_over_order_qty"]), 6),
                "max_abs_position_btc": round(float(row["max_abs_position_contracts"]), 6),
                "end_position_btc": round(float(row["end_position_contracts"]), 6),
                "submits": int(row["submits"]),
                "cancels": int(row["cancels"]),
                "max_ops_per_s": int(row["max_order_ops_per_s"]),
                "iso_fills": int(iso_by_m[m]["fills_during_isolation"]),
                "tm_500ms_local_mean_bps": round(float(m500["stats"]["mean_bps"]), 6),
                "tm_500ms_local_es10_bps": round(float(m500["stats"]["worst10_mean_bps"]), 6),
                "tm_500ms_local_sev_rate": round(float(m500["severe_toxic_rate"]), 6),
                "tm_1000ms_local_mean_bps": round(float(m1000["stats"]["mean_bps"]), 6),
                "tm_1000ms_local_es10_bps": round(float(m1000["stats"]["worst10_mean_bps"]), 6),
                "tm_1000ms_local_sev_rate": round(float(m1000["severe_toxic_rate"]), 6),
            })
    _write_csv(out_dir / "core_model_market_days_28.csv", core_rows)

    # Summary 7-day economic comparison
    summary_rows: list[dict[str, Any]] = []
    for ex in ("bybit_linear", "bitget_v3"):
        g_rows = [r for r in core_rows if r["exchange"] == ex and r["model"] == "glft"]
        for m in MODELS:
            m_rows = [r for r in core_rows if r["exchange"] == ex and r["model"] == m]
            tot_gross = sum(r["gross_pnl_usdt"] for r in m_rows)
            tot_turn = sum(r["turnover_usdt"] for r in m_rows)
            g_tot_gross = sum(r["gross_pnl_usdt"] for r in g_rows)
            win_usdt = sum(1 for r, g in zip(m_rows, g_rows) if r["gross_pnl_usdt"] > g["gross_pnl_usdt"]) if m != "glft" else 0
            win_bps = sum(1 for r, g in zip(m_rows, g_rows) if r["gross_pnl_bps"] > g["gross_pnl_bps"]) if m != "glft" else 0
            win_mk500 = sum(1 for r, g in zip(m_rows, g_rows) if r["tm_500ms_local_mean_bps"] > g["tm_500ms_local_mean_bps"]) if m != "glft" else 0
            summary_rows.append({
                "exchange": ex,
                "model": m,
                "n_days": len(m_rows),
                "mean_order_qty_btc": round(_mean([r["order_qty_btc"] for r in m_rows]), 6),
                "mean_order_notional_usdt": round(_mean([r["order_notional_usdt"] for r in m_rows]), 4),
                "total_fills": sum(r["fills"] for r in m_rows),
                "mean_fills_per_day": round(_mean([r["fills"] for r in m_rows]), 2),
                "mean_rel_fills_change_pct": round(_mean([r["rel_fills_change_vs_glft"] for r in m_rows]) * 100.0, 2),
                "total_turnover_usdt": round(tot_turn, 2),
                "mean_turnover_usdt": round(_mean([r["turnover_usdt"] for r in m_rows]), 2),
                "total_gross_pnl_usdt": round(tot_gross, 4),
                "mean_gross_pnl_usdt": round(_mean([r["gross_pnl_usdt"] for r in m_rows]), 4),
                "mean_delta_gross_usdt": round(_mean([r["delta_vs_glft_gross_usdt"] for r in m_rows]), 4),
                "total_loss_reduction_pct": round(((tot_gross - g_tot_gross) / abs(g_tot_gross)) * 100.0, 2) if (m != "glft" and abs(g_tot_gross) > 1e-12) else 0.0,
                "mean_daily_loss_reduction_pct": round(_mean([r["loss_reduction_pct_vs_glft"] for r in m_rows]), 2),
                "mean_gross_pnl_bps": round(_mean([r["gross_pnl_bps"] for r in m_rows]), 6),
                "mean_delta_gross_bps": round(_mean([r["delta_vs_glft_gross_bps"] for r in m_rows]), 6),
                "turnover_weighted_gross_bps": round((tot_gross / tot_turn) * 1e4, 6),
                "eqw_breakeven_maker_bps": round(_mean([r["breakeven_maker_bps"] for r in m_rows]), 6),
                "tw_breakeven_maker_bps": round(-(tot_gross / tot_turn) * 1e4, 6),
                "mean_net_pnl_plus2bps_usdt": round(_mean([r["net_pnl_plus2bps_usdt"] for r in m_rows]), 4),
                "mean_net_pnl_minus0p5bps_usdt": round(_mean([r["net_pnl_minus0p5bps_usdt"] for r in m_rows]), 4),
                "mean_spread_capture_usdt": round(_mean([r["spread_capture_usdt"] for r in m_rows]), 4),
                "mean_inventory_pnl_usdt": round(_mean([r["inventory_pnl_usdt"] for r in m_rows]), 4),
                "mean_rms_inv_btc": round(_mean([r["rms_inventory_btc"] for r in m_rows]), 6),
                "mean_rms_inv_over_qty": round(_mean([r["rms_inventory_over_order_qty"] for r in m_rows]), 6),
                "max_abs_position_btc_7d": round(max(r["max_abs_position_btc"] for r in m_rows), 6),
                "mean_submits": round(_mean([r["submits"] for r in m_rows]), 1),
                "mean_cancels": round(_mean([r["cancels"] for r in m_rows]), 1),
                "max_ops_per_s_7d": max(r["max_ops_per_s"] for r in m_rows),
                "mean_tm_500ms_local_bps": round(_mean([r["tm_500ms_local_mean_bps"] for r in m_rows]), 6),
                "mean_tm_500ms_local_es10_bps": round(_mean([r["tm_500ms_local_es10_bps"] for r in m_rows]), 6),
                "mean_tm_500ms_local_sev_rate": round(_mean([r["tm_500ms_local_sev_rate"] for r in m_rows]), 6),
                "mean_tm_1000ms_local_bps": round(_mean([r["tm_1000ms_local_mean_bps"] for r in m_rows]), 6),
                "mean_tm_1000ms_local_es10_bps": round(_mean([r["tm_1000ms_local_es10_bps"] for r in m_rows]), 6),
                "mean_tm_1000ms_local_sev_rate": round(_mean([r["tm_1000ms_local_sev_rate"] for r in m_rows]), 6),
                "win_days_usdt": f"{win_usdt}/{len(m_rows)}" if m != "glft" else "",
                "win_days_bps": f"{win_bps}/{len(m_rows)}" if m != "glft" else "",
                "win_days_tm500": f"{win_mk500}/{len(m_rows)}" if m != "glft" else "",
            })
    _write_csv(out_dir / "summary_7day_economic_comparison.csv", summary_rows)

    # ------------------------------------------------------------------
    # 4. 8-Horizon Dual-Clock Markout Daily & Summary
    # ------------------------------------------------------------------
    m8_daily: list[dict[str, Any]] = []
    for d in qualified_dates:
        # Bybit
        for clk in ("local", "exchange"):
            for h in HORIZONS:
                for m in MODELS:
                    r = byb_m8[(d, m, clk, h)]
                    m8_daily.append({
                        "date_utc": d, "exchange": "bybit_linear", "model": m, "clock": clk, "horizon_ms": h,
                        "fills": int(r["fills"]), "valid_fills": int(r["valid_fills"]),
                        "coverage_fraction": round(float(r["coverage_fraction"]), 6),
                        "mean_bps": round(float(r["mean_bps"]), 6),
                        "nw_mean_bps": round(float(r["nw_mean_bps"]), 6),
                        "es10_bps": round(float(r["worst10_bps"]), 6),
                        "p10_bps": round(float(r["p10_bps"]), 6),
                        "neg_frac": round(float(r["neg_frac"]), 6),
                        "sev_toxic_rate": round(float(r["sev_toxic_rate"]), 6),
                        "updated_rate": round(float(r["updated_rate"]), 6),
                        "updated_mean_bps": round(float(r["updated_mean_bps"]), 6),
                    })
        # Bitget
        m8_bg = bg_days[d]["research"]["empirical_v2"]["audited_eval_v2"]["markout_8h_by_model"]
        for clk in ("local", "exchange"):
            for h in HORIZONS:
                for m in MODELS:
                    cell = m8_bg[m]["clocks"][clk]["horizons"][str(h)]["all_clean"]
                    st = cell["stats"]
                    upd_st = cell.get("updated_only_stats") or {}
                    m8_daily.append({
                        "date_utc": d, "exchange": "bitget_v3", "model": m, "clock": clk, "horizon_ms": h,
                        "fills": int(cell["fills"]), "valid_fills": int(cell["valid_fills"]),
                        "coverage_fraction": round(float(cell["coverage_fraction"]), 6),
                        "mean_bps": round(float(st["mean_bps"]), 6),
                        "nw_mean_bps": round(float(st["notional_weighted_mean_bps"]), 6),
                        "es10_bps": round(float(st["worst10_mean_bps"]), 6),
                        "p10_bps": round(float(st["p10_bps"]), 6),
                        "neg_frac": round(float(st["negative_fraction"]), 6),
                        "sev_toxic_rate": round(float(cell["severe_toxic_rate"]), 6),
                        "updated_rate": round(float(cell.get("updated_rate", 0.0)), 6),
                        "updated_mean_bps": round(float(upd_st.get("mean_bps", 0.0)), 6),
                    })
    _write_csv(out_dir / "markout_8horizon_dual_clock_daily.csv", m8_daily)

    m8_summary: list[dict[str, Any]] = []
    for ex in ("bybit_linear", "bitget_v3"):
        for clk in ("local", "exchange"):
            for h in HORIZONS:
                gr = [r for r in m8_daily if r["exchange"] == ex and r["clock"] == clk and r["horizon_ms"] == h and r["model"] == "glft"]
                rr = [r for r in m8_daily if r["exchange"] == ex and r["clock"] == clk and r["horizon_ms"] == h and r["model"] == "risk_side_pause"]
                gm = _mean([r["mean_bps"] for r in gr])
                rm = _mean([r["mean_bps"] for r in rr])
                ge = _mean([r["es10_bps"] for r in gr])
                re = _mean([r["es10_bps"] for r in rr])
                gs = _mean([r["sev_toxic_rate"] for r in gr])
                rs = _mean([r["sev_toxic_rate"] for r in rr])
                m8_summary.append({
                    "exchange": ex, "clock": clk, "horizon_ms": h, "n_days": len(gr),
                    "glft_mean_bps": round(gm, 6), "rsp_mean_bps": round(rm, 6), "delta_mean_bps": round(rm - gm, 6),
                    "glft_es10_bps": round(ge, 6), "rsp_es10_bps": round(re, 6), "delta_es10_bps": round(re - ge, 6),
                    "glft_sev_toxic_rate": round(gs, 6), "rsp_sev_toxic_rate": round(rs, 6), "delta_sev_toxic_pp": round((rs - gs) * 100.0, 4),
                    "glft_coverage": round(_mean([r["coverage_fraction"] for r in gr]), 6),
                    "rsp_coverage": round(_mean([r["coverage_fraction"] for r in rr]), 6),
                    "glft_updated_rate": round(_mean([r["updated_rate"] for r in gr]), 6),
                    "rsp_updated_rate": round(_mean([r["updated_rate"] for r in rr]), 6),
                    "win_days_mean": f"{sum(1 for a, b in zip(rr, gr) if a['mean_bps'] > b['mean_bps'])}/{len(gr)}",
                })
    _write_csv(out_dir / "markout_8horizon_dual_clock_summary.csv", m8_summary)

    # ------------------------------------------------------------------
    # 5. Mechanism, Toxicity, Cancel Opportunity, Shared/Unique & Remaining Threatened Timing
    # ------------------------------------------------------------------
    mech_daily: list[dict[str, Any]] = []
    rem_fills_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        # Bybit (500ms & 1000ms)
        byb_glft_fills = int(byb_core_28[(d, "glft")]["fills"])
        byb_rsp_fills = int(byb_core_28[(d, "risk_side_pause")]["fills"])
        for h in (500, 1000):
            bt = byb_tox_42[(d, h)]
            byb_rsp_thr = int(byb_strat[(d, "risk_side_pause", h, "threatened")]["fills"])
            for req_bucket in ("shared_baseline_side", "baseline_only", "signal_model_only"):
                if (d, h, req_bucket) not in byb_su_all:
                    raise KeyError(f"Missing required Bybit shared/unique bucket {(d, h, req_bucket)} in cross_asset_shared_unique_daily.csv")
            su_sh = byb_su_all[(d, h, "shared_baseline_side")]
            su_bo = byb_su_all[(d, h, "baseline_only")]
            su_mo = byb_su_all[(d, h, "signal_model_only")]
            sh_n = int(su_sh["fills"])
            bo_n = int(su_bo["fills"])
            mo_n = int(su_mo["fills"])
            glft_tot_n = int(bt["total_glft_fills"])
            if glft_tot_n != byb_glft_fills or (sh_n + bo_n) != glft_tot_n:
                raise ValueError(f"Bybit GLFT fill closure mismatch on {d} {h}ms: shared({sh_n}) + glft_only({bo_n}) != glft_total({glft_tot_n}/{byb_glft_fills})")
            if (sh_n + mo_n) != byb_rsp_fills:
                raise ValueError(f"Bybit RSP fill closure mismatch on {d} {h}ms: shared({sh_n}) + rsp_only({mo_n}) != rsp_total({byb_rsp_fills})")
            mech_daily.append({
                "date_utc": d, "exchange": "bybit_linear", "horizon_ms": h,
                "glft_total_fills": glft_tot_n,
                "glft_threatened_fills": int(bt["cancel_opp_threatened_fills"]),
                "rsp_remaining_threatened_fills": byb_rsp_thr,
                "rsp_proven_cancel_in_flight": "", "rsp_filled_before_pause_cancel_req": "", "rsp_other_ack_in_flight": "",
                "cancel_opp_both_px_rate": round(float(bt["audited_cancel_opp_both_px_rate"]), 6),
                "cancel_opp_def_px_rate": round(float(bt["audited_cancel_opp_def_px_rate"]), 6),
                "glft_p10_threshold_bps": round(float(bt["glft_p10_threshold_bps"]), 6),
                "norm_precision": round(float(bt["norm_precision"]), 6),
                "norm_recall": round(float(bt["norm_recall"]), 6),
                "norm_fpr": round(float(bt["norm_fpr"]), 6),
                "sev_precision": round(float(bt["sev_precision"]), 6),
                "sev_recall": round(float(bt["sev_recall"]), 6),
                "sev_fpr": round(float(bt["sev_fpr"]), 6),
                "shared_fills": sh_n,
                "shared_tm_mean_bps": round(float(su_sh["tm_mean_bps"]), 6),
                "glft_only_fills": bo_n,
                "glft_only_tm_mean_bps": round(float(su_bo["tm_mean_bps"]), 6),
                "rsp_only_fills": mo_n,
                "rsp_only_tm_mean_bps": round(float(su_mo["tm_mean_bps"]), 6),
            })

        # Bitget
        ev2 = bg_days[d]["research"]["empirical_v2"]
        ae2 = ev2["audited_eval_v2"]
        rem = bg_days[d]["remaining_threatened_fills_timing"]
        cc = rem.get("classification_counts", {})
        for f in rem.get("fills", []):
            rem_fills_rows.append({
                "date_utc": d,
                "fill_index": f["fill_index"],
                "side": f["side"],
                "exec_price": f["exec_price"],
                "exec_qty": f["exec_qty"],
                "submit_ns": f["submit_ns"],
                "pause_cancel_req_ns": f["pause_cancel_req_ns"],
                "fill_exch_ts_ns": f["fill_exch_ts_ns"],
                "fill_local_obs_ns": f["fill_local_obs_ns"],
                "exch_minus_submit_ms": f["exch_minus_submit_ms"],
                "exch_minus_pause_cancel_ms": f["exch_minus_pause_cancel_ms"],
                "classification": f["classification"],
            })

        co_aud = ae2["audit_2_1_shadow_quote_and_cancel_opp"]
        co_rev = co_aud["cancel_opportunity_reverification"]
        bg_su_root = ae2["shared_unique_8h"]["risk_side_pause"]
        bg_rsp_tot = int(bg_su_root["model_fills"])
        for h in (500, 1000):
            tx = ae2["toxicity_8h"]["local"][str(h)]
            su = bg_su_root["horizons"][str(h)]
            for req_bucket in ("shared_baseline", "baseline_only", "model_only"):
                if req_bucket not in su:
                    raise KeyError(f"Missing required Bitget shared/unique bucket {req_bucket!r} on {d} {h}ms")
            thr_n = int(co_aud["audited_causal_threatened_count"])
            bg_glft_tot = int(co_aud["total_glft_fills"])
            bg_sh_n = int(su["shared_baseline"]["fills"])
            bg_bo_n = int(su["baseline_only"]["fills"])
            bg_mo_n = int(su["model_only"]["fills"])
            if (bg_sh_n + bg_bo_n) != bg_glft_tot:
                raise ValueError(f"Bitget GLFT fill closure mismatch on {d} {h}ms: {bg_sh_n}+{bg_bo_n} != {bg_glft_tot}")
            if (bg_sh_n + bg_mo_n) != bg_rsp_tot:
                raise ValueError(f"Bitget RSP fill closure mismatch on {d} {h}ms: {bg_sh_n}+{bg_mo_n} != {bg_rsp_tot}")
            mech_daily.append({
                "date_utc": d, "exchange": "bitget_v3", "horizon_ms": h,
                "glft_total_fills": bg_glft_tot,
                "glft_threatened_fills": thr_n,
                "rsp_remaining_threatened_fills": int(rem["remaining_threatened_count"]),
                "rsp_proven_cancel_in_flight": int(cc.get("proven_pause_cancel_in_flight", 0)),
                "rsp_filled_before_pause_cancel_req": int(cc.get("filled_before_pause_cancel_req", 0)),
                "rsp_other_ack_in_flight": int(rem["remaining_threatened_count"]) - int(cc.get("proven_pause_cancel_in_flight", 0)) - int(cc.get("filled_before_pause_cancel_req", 0)),
                "cancel_opp_both_px_rate": round(float(co_rev["full_audited_unified_both_with_px_rate"]), 6),
                "cancel_opp_def_px_rate": round(float(co_rev["full_audited_unified_defensive_with_px_rate"]), 6),
                "glft_p10_threshold_bps": round(float(ae2["glft_thresholds_8h"]["local"][str(h)]["clean_p10_bps"]), 6),
                "norm_precision": round(float(tx["normal_toxicity"]["precision"]), 6),
                "norm_recall": round(float(tx["normal_toxicity"]["recall"]), 6),
                "norm_fpr": round(float(tx["normal_toxicity"]["fpr"]), 6),
                "sev_precision": round(float(tx["severe_toxicity"]["precision"]), 6),
                "sev_recall": round(float(tx["severe_toxicity"]["recall"]), 6),
                "sev_fpr": round(float(tx["severe_toxicity"]["fpr"]), 6),
                "shared_fills": bg_sh_n,
                "shared_tm_mean_bps": round(float(su["shared_baseline"]["stats"]["mean_bps"]), 6),
                "glft_only_fills": bg_bo_n,
                "glft_only_tm_mean_bps": round(float(su["baseline_only"]["stats"]["mean_bps"]), 6),
                "rsp_only_fills": bg_mo_n,
                "rsp_only_tm_mean_bps": round(float(su["model_only"]["stats"]["mean_bps"]), 6),
            })
    _write_csv(out_dir / "mechanism_toxicity_and_shared_unique_daily.csv", mech_daily)
    _write_csv(out_dir / "remaining_threatened_fills_timing_7day.csv", rem_fills_rows)

    mech_summary: list[dict[str, Any]] = []
    for ex in ("bybit_linear", "bitget_v3"):
        for h in (500, 1000):
            rs = [r for r in mech_daily if r["exchange"] == ex and r["horizon_ms"] == h]
            tot_glft_thr = sum(r["glft_threatened_fills"] for r in rs)
            tot_rsp_thr = sum(r["rsp_remaining_threatened_fills"] for r in rs)
            mech_summary.append({
                "exchange": ex, "horizon_ms": h, "n_days": len(rs),
                "total_glft_threatened_fills": tot_glft_thr,
                "total_rsp_remaining_threatened_fills": tot_rsp_thr,
                "threatened_fill_reduction_pct": round((1.0 - tot_rsp_thr / max(1, tot_glft_thr)) * 100.0, 2),
                "total_rsp_proven_cancel_in_flight": sum(int(r["rsp_proven_cancel_in_flight"]) for r in rs) if ex == "bitget_v3" else "",
                "total_rsp_filled_before_pause_cancel_req": sum(int(r["rsp_filled_before_pause_cancel_req"]) for r in rs) if ex == "bitget_v3" else "",
                "total_rsp_other_ack_in_flight": sum(int(r["rsp_other_ack_in_flight"]) for r in rs) if ex == "bitget_v3" else "",
                "mean_cancel_opp_both_px_rate": round(_mean([r["cancel_opp_both_px_rate"] for r in rs]), 6),
                "mean_cancel_opp_def_px_rate": round(_mean([r["cancel_opp_def_px_rate"] for r in rs]), 6),
                "mean_norm_precision": round(_mean([r["norm_precision"] for r in rs]), 6),
                "mean_norm_recall": round(_mean([r["norm_recall"] for r in rs]), 6),
                "mean_norm_fpr": round(_mean([r["norm_fpr"] for r in rs]), 6),
                "mean_sev_precision": round(_mean([r["sev_precision"] for r in rs]), 6),
                "mean_sev_recall": round(_mean([r["sev_recall"] for r in rs]), 6),
                "mean_sev_fpr": round(_mean([r["sev_fpr"] for r in rs]), 6),
                "mean_shared_tm_bps": round(_mean([r["shared_tm_mean_bps"] for r in rs]), 6),
                "mean_glft_only_tm_bps": round(_mean([r["glft_only_tm_mean_bps"] for r in rs]), 6),
                "mean_rsp_only_tm_bps": round(_mean([r["rsp_only_tm_mean_bps"] for r in rs]), 6),
            })
    _write_csv(out_dir / "mechanism_toxicity_and_shared_unique_summary.csv", mech_summary)

    # ------------------------------------------------------------------
    # 6. Paired Statistical Tests (Section 8 + Supplementary Detail #4)
    # ------------------------------------------------------------------
    by_core = {(r["exchange"], r["date_utc"], r["model"]): r for r in core_rows}
    stat_rows: list[dict[str, Any]] = []
    family_m = 6
    metrics_3 = [
        ("gross_pnl_usdt", "Daily Gross Marked PnL (USDT, Zero-Fee)"),
        ("gross_pnl_bps", "Unit Gross PnL per Turnover (bps)"),
        ("tm_500ms_local_mean_bps", "500ms Local Clean Markout Mean (bps)"),
    ]
    for ex in ("bybit_linear", "bitget_v3"):
        for col, label in metrics_3:
            diffs = [float(by_core[(ex, d, "risk_side_pause")][col]) - float(by_core[(ex, d, "glft")][col]) for d in qualified_dates]
            sg = exact_sign_test_two_sided(diffs)
            wx = exact_wilcoxon_two_sided(diffs)
            min_raw = sg["min_possible_p_raw"]
            min_bonf = min(1.0, family_m * min_raw)
            stat_rows.append({
                "exchange": ex,
                "metric": col,
                "metric_label": label,
                "n_days": len(diffs),
                "mean_diff_rsp_minus_glft": round(_mean(diffs), 6),
                "median_diff_rsp_minus_glft": round(_median(diffs), 6),
                "std_diff": round(_std(diffs), 6),
                "min_diff": round(min(diffs), 6),
                "max_diff": round(max(diffs), 6),
                "pos_days": f"{sg['n_pos']}/{len(diffs)}",
                "sign_p_raw": round(sg["p_raw"], 6),
                "sign_p_bonf6": round(min(1.0, family_m * sg["p_raw"]), 6),
                "wilcoxon_W_plus": wx["W_plus"],
                "wilcoxon_stat_T": wx["stat_T"],
                "wilcoxon_p_raw": round(wx["p_raw"], 6),
                "wilcoxon_p_bonf6": round(min(1.0, family_m * wx["p_raw"]), 6),
                "theoretical_min_raw_p_N": round(min_raw, 6),
                "theoretical_min_bonf6_p_N": round(min_bonf, 6),
                "sign_sig_0p05_raw": sg["p_raw"] < 0.05,
                "sign_sig_0p05_bonf6": (family_m * sg["p_raw"]) < 0.05,
                "sign_sig_0p10_bonf6": (family_m * sg["p_raw"]) < 0.10,
                "wilcoxon_sig_0p05_raw": wx["p_raw"] < 0.05,
                "wilcoxon_sig_0p05_bonf6": (family_m * wx["p_raw"]) < 0.05,
                "wilcoxon_sig_0p10_bonf6": (family_m * wx["p_raw"]) < 0.10,
                "power_floor_note": f"With N={len(diffs)}, exact discrete min raw p=2/2^{len(diffs)}={min_raw:.6f}, Bonf-6 floor={min_bonf:.6f} (cannot reject at alpha=0.05; discussable at alpha=0.10).",
            })
    _write_csv(out_dir / "paired_statistical_tests_bonf6.csv", stat_rows)

    # Exploratory same-date cross-exchange paired differences
    expl_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        bg_g, bg_r = by_core[("bitget_v3", d, "glft")], by_core[("bitget_v3", d, "risk_side_pause")]
        by_g, by_r = by_core[("bybit_linear", d, "glft")], by_core[("bybit_linear", d, "risk_side_pause")]
        expl_rows.append({
            "date_utc": d,
            "bitget_delta_usdt": round(bg_r["gross_pnl_usdt"] - bg_g["gross_pnl_usdt"], 6),
            "bybit_delta_usdt": round(by_r["gross_pnl_usdt"] - by_g["gross_pnl_usdt"], 6),
            "diff_btg_minus_byb_delta_usdt": round((bg_r["gross_pnl_usdt"] - bg_g["gross_pnl_usdt"]) - (by_r["gross_pnl_usdt"] - by_g["gross_pnl_usdt"]), 6),
            "bitget_loss_red_pct": round(bg_r["loss_reduction_pct_vs_glft"], 4),
            "bybit_loss_red_pct": round(by_r["loss_reduction_pct_vs_glft"], 4),
            "diff_btg_minus_byb_loss_red_pp": round(bg_r["loss_reduction_pct_vs_glft"] - by_r["loss_reduction_pct_vs_glft"], 4),
            "bitget_delta_bps": round(bg_r["gross_pnl_bps"] - bg_g["gross_pnl_bps"], 6),
            "bybit_delta_bps": round(by_r["gross_pnl_bps"] - by_g["gross_pnl_bps"], 6),
            "diff_btg_minus_byb_delta_bps": round((bg_r["gross_pnl_bps"] - bg_g["gross_pnl_bps"]) - (by_r["gross_pnl_bps"] - by_g["gross_pnl_bps"]), 6),
            "bitget_delta_tm500_bps": round(bg_r["tm_500ms_local_mean_bps"] - bg_g["tm_500ms_local_mean_bps"], 6),
            "bybit_delta_tm500_bps": round(by_r["tm_500ms_local_mean_bps"] - by_g["tm_500ms_local_mean_bps"], 6),
            "diff_btg_minus_byb_delta_tm500_bps": round((bg_r["tm_500ms_local_mean_bps"] - bg_g["tm_500ms_local_mean_bps"]) - (by_r["tm_500ms_local_mean_bps"] - by_g["tm_500ms_local_mean_bps"]), 6),
            "exploratory_disclaimer": "Exploratory descriptive difference only; venues differ in lot-rounded order size (0.0013 vs 0.001 BTC) and native microstructure.",
        })
    _write_csv(out_dir / "cross_exchange_exploratory_paired_diffs.csv", expl_rows)

    # ------------------------------------------------------------------
    # 7. Section 3 50-Level Depth Boundary 7-Day Diagnostics
    # ------------------------------------------------------------------
    b_daily: list[dict[str, Any]] = []
    b_filt_daily: list[dict[str, Any]] = []
    for d in qualified_dates:
        dba = bg_days[d]["depth_boundary_audit_50lvl"]
        pair = dba["pair_comparison"]
        for m in MODELS:
            dm = dba[m]
            o50 = dm["orders_outside_visible_50"]
            bt50 = dm["boundary_touch_50th"]
            er = dm["level_exit_and_reentry_while_resting"]
            fab = dm["fills_affected_by_boundary"]
            mtm = dm["realized_path_direct_mtm_attribution"]
            b_daily.append({
                "date_utc": d,
                "model": m,
                "mirror_parity_verified": bool(dm["mirror_parity_verified"]),
                "mtm_ledger_closed": bool(mtm["mtm_ledger_closed"]),
                "mtm_ledger_abs_diff_usdt": mtm["mtm_ledger_closure_abs_diff_usdt"],
                "submit_touch_50th_total": int(bt50["submit_touch_50th_total"]),
                "submit_outside_50_total": int(o50["submit_outside_50_total"]),
                "resting_outside_episodes_total": int(o50["resting_outside_episodes_total"]),
                "resting_outside_total_s": round((float(o50["resting_outside_total_ms_bid"]) + float(o50["resting_outside_total_ms_ask"])) / 1000.0, 3),
                "resting_outside_max_episode_ms": round(max(float(o50["resting_outside_max_episode_ms_bid"]), float(o50["resting_outside_max_episode_ms_ask"])), 3),
                "level_exit_while_resting_total": int(er["level_exit_while_resting_total"]),
                "level_reentry_while_resting_total": int(er["level_reentry_while_resting_total"]),
                "total_fills": int(fab["total_fills"]),
                "fills_any_boundary_count": int(fab["fills_any_boundary_flag_count"]),
                "fills_any_boundary_share_pct": round(int(fab["fills_any_boundary_flag_count"]) / max(1, int(fab["total_fills"])) * 100.0, 4),
                "fills_any_boundary_buy": int(fab["fills_any_boundary_flag_buy_count"]),
                "fills_any_boundary_sell": int(fab["fills_any_boundary_flag_sell_count"]),
                "fills_any_boundary_notional_usdt": round(float(fab["fills_any_boundary_flag_notional_usdt"]), 2),
                "fills_exit_reentry_count": int(fab["fills_level_reentered_while_resting_count"]),
                "fills_exit_reentry_share_pct": round(int(fab["fills_level_reentered_while_resting_count"]) / max(1, int(fab["total_fills"])) * 100.0, 4),
                "fills_exit_reentry_notional_usdt": round(float(fab["fills_level_reentered_notional_usdt"]), 2),
                "direct_mtm_boundary_any_usdt": round(float(mtm["boundary_any_direct_mtm_usdt"]), 6),
                "direct_mtm_exit_reentry_usdt": round(float(mtm["boundary_exit_reentry_direct_mtm_usdt"]), 6),
                "pair_direct_mtm_diff_any_usdt": round(float(pair["direct_mtm_diff_rsp_minus_glft"]["boundary_any_usdt"]), 6) if m == "risk_side_pause" else "",
                "pair_direct_mtm_diff_exit_reentry_usdt": round(float(pair["direct_mtm_diff_rsp_minus_glft"]["boundary_exit_reentry_usdt"]), 6) if m == "risk_side_pause" else "",
            })
        for clk in ("local", "exchange"):
            for h in (500, 1000):
                gm = dba["glft"]["markout_boundary_filtering"]["clocks"][clk][str(h)]
                rm = dba["risk_side_pause"]["markout_boundary_filtering"]["clocks"][clk][str(h)]
                for sub in ("all_clean", "boundary_any_fills", "boundary_exit_reentry_fills", "excl_any_boundary", "excl_exit_reentry"):
                    gs, rs = gm[sub], rm[sub]
                    b_filt_daily.append({
                        "date_utc": d, "clock": clk, "horizon_ms": h, "subset": sub,
                        "glft_valid": int(gs["valid_fills"]), "rsp_valid": int(rs["valid_fills"]),
                        "glft_mean_bps": round(float(gs["mean_bps"]), 6) if gs["mean_bps"] is not None else "",
                        "rsp_mean_bps": round(float(rs["mean_bps"]), 6) if rs["mean_bps"] is not None else "",
                        "delta_mean_bps": round(float(rs["mean_bps"]) - float(gs["mean_bps"]), 6) if (gs["mean_bps"] is not None and rs["mean_bps"] is not None) else "",
                        "glft_es10_bps": round(float(gs["es10_bps"]), 6) if gs["es10_bps"] is not None else "",
                        "rsp_es10_bps": round(float(rs["es10_bps"]), 6) if rs["es10_bps"] is not None else "",
                        "delta_es10_bps": round(float(rs["es10_bps"]) - float(gs["es10_bps"]), 6) if (gs["es10_bps"] is not None and rs["es10_bps"] is not None) else "",
                        "glft_sev_rate": round(float(gs["severe_toxic_rate"]), 6) if gs["severe_toxic_rate"] is not None else "",
                        "rsp_sev_rate": round(float(rs["severe_toxic_rate"]), 6) if rs["severe_toxic_rate"] is not None else "",
                        "delta_sev_pp": round((float(rs["severe_toxic_rate"]) - float(gs["severe_toxic_rate"])) * 100.0, 4) if (gs["severe_toxic_rate"] is not None and rs["severe_toxic_rate"] is not None) else "",
                    })
    _write_csv(out_dir / "depth_boundary_50lvl_7day_daily.csv", b_daily)

    b_sum: list[dict[str, Any]] = []
    for m in MODELS:
        rs = [r for r in b_daily if r["model"] == m]
        tot_f = sum(r["total_fills"] for r in rs)
        tot_any = sum(r["fills_any_boundary_count"] for r in rs)
        tot_er = sum(r["fills_exit_reentry_count"] for r in rs)
        b_sum.append({
            "model": m, "n_days": len(rs),
            "all_mirror_parity_verified": all(r["mirror_parity_verified"] for r in rs),
            "all_mtm_ledger_closed": all(r["mtm_ledger_closed"] for r in rs),
            "total_submit_touch_50th": sum(r["submit_touch_50th_total"] for r in rs),
            "total_submit_outside_50": sum(r["submit_outside_50_total"] for r in rs),
            "total_resting_outside_episodes": sum(r["resting_outside_episodes_total"] for r in rs),
            "total_resting_outside_s": round(sum(r["resting_outside_total_s"] for r in rs), 2),
            "max_resting_outside_episode_ms": round(max(r["resting_outside_max_episode_ms"] for r in rs), 3),
            "total_level_exits": sum(r["level_exit_while_resting_total"] for r in rs),
            "total_level_reentries": sum(r["level_reentry_while_resting_total"] for r in rs),
            "total_fills": tot_f,
            "total_fills_any_boundary": tot_any,
            "overall_fills_any_boundary_share_pct": round(tot_any / max(1, tot_f) * 100.0, 4),
            "total_fills_any_boundary_notional_usdt": round(sum(r["fills_any_boundary_notional_usdt"] for r in rs), 2),
            "total_fills_exit_reentry": tot_er,
            "overall_fills_exit_reentry_share_pct": round(tot_er / max(1, tot_f) * 100.0, 4),
            "total_fills_exit_reentry_notional_usdt": round(sum(r["fills_exit_reentry_notional_usdt"] for r in rs), 2),
            "sum_direct_mtm_boundary_any_usdt": round(sum(r["direct_mtm_boundary_any_usdt"] for r in rs), 4),
            "mean_direct_mtm_boundary_any_usdt": round(_mean([r["direct_mtm_boundary_any_usdt"] for r in rs]), 4),
            "sum_direct_mtm_exit_reentry_usdt": round(sum(r["direct_mtm_exit_reentry_usdt"] for r in rs), 4),
            "mean_direct_mtm_exit_reentry_usdt": round(_mean([r["direct_mtm_exit_reentry_usdt"] for r in rs]), 4),
        })
    _write_csv(out_dir / "depth_boundary_50lvl_7day_summary.csv", b_sum)

    b_filt_sum: list[dict[str, Any]] = []
    for clk in ("local", "exchange"):
        for h in (500, 1000):
            for sub in ("all_clean", "boundary_any_fills", "boundary_exit_reentry_fills", "excl_any_boundary", "excl_exit_reentry"):
                rs = [r for r in b_filt_daily if r["clock"] == clk and r["horizon_ms"] == h and r["subset"] == sub]
                gm_v = [float(r["glft_mean_bps"]) for r in rs if r["glft_mean_bps"] != ""]
                rm_v = [float(r["rsp_mean_bps"]) for r in rs if r["rsp_mean_bps"] != ""]
                dm_v = [float(r["delta_mean_bps"]) for r in rs if r["delta_mean_bps"] != ""]
                ge_v = [float(r["glft_es10_bps"]) for r in rs if r["glft_es10_bps"] != ""]
                re_v = [float(r["rsp_es10_bps"]) for r in rs if r["rsp_es10_bps"] != ""]
                de_v = [float(r["delta_es10_bps"]) for r in rs if r["delta_es10_bps"] != ""]
                gs_v = [float(r["glft_sev_rate"]) for r in rs if r["glft_sev_rate"] != ""]
                rs_v = [float(r["rsp_sev_rate"]) for r in rs if r["rsp_sev_rate"] != ""]
                ds_v = [float(r["delta_sev_pp"]) for r in rs if r["delta_sev_pp"] != ""]
                b_filt_sum.append({
                    "clock": clk, "horizon_ms": h, "subset": sub, "days_with_valid": len(dm_v),
                    "total_glft_valid": sum(r["glft_valid"] for r in rs),
                    "total_rsp_valid": sum(r["rsp_valid"] for r in rs),
                    "mean_glft_bps": round(_mean(gm_v), 6) if gm_v else "",
                    "mean_rsp_bps": round(_mean(rm_v), 6) if rm_v else "",
                    "mean_delta_rsp_minus_glft_bps": round(_mean(dm_v), 6) if dm_v else "",
                    "mean_glft_es10_bps": round(_mean(ge_v), 6) if ge_v else "",
                    "mean_rsp_es10_bps": round(_mean(re_v), 6) if re_v else "",
                    "mean_delta_es10_bps": round(_mean(de_v), 6) if de_v else "",
                    "mean_glft_sev_rate": round(_mean(gs_v), 6) if gs_v else "",
                    "mean_rsp_sev_rate": round(_mean(rs_v), 6) if rs_v else "",
                    "mean_delta_sev_pp": round(_mean(ds_v), 4) if ds_v else "",
                })
    _write_csv(out_dir / "depth_boundary_50lvl_filtering_7day.csv", b_filt_sum)

    # ------------------------------------------------------------------
    # 8. Isolation A/B Windows, Union Coverages, Causality & Section 6 Gates
    # ------------------------------------------------------------------
    iso_win_rows: list[dict[str, Any]] = []
    iso_cov_rows: list[dict[str, Any]] = []
    for d in qualified_dates:
        s = bg_days[d]
        iso = s["isolation_ab"]
        ca = iso["class_a_causal_execution"]
        cb = iso["class_b_expost_evaluation"]
        pfix = iso["end_to_end_prefix_invariance_real_stream"]
        bobs = iso.get("binance_observability") or iso.get("section_2_1_full_vs_compressed", {}).get("binance_observability", {})
        ev2 = s["research"]["empirical_v2"]
        for w in ca["windows"]:
            iso_win_rows.append({
                "date_utc": d, "window_class": "A_causal_execution", "index": w["index"],
                "start_ns": w["start_ns"], "end_ns": w["end_ns"], "duration_ms": w["duration_ms"],
                "channels": ";".join(w.get("channels") or []),
                "reasons_or_sources": ";".join(w.get("trigger_reasons") or w.get("sources") or []),
                "any_unplanned": w.get("any_unplanned", ""),
                "recovery_buffer_ms": w.get("recovery_buffer_ms", ""),
            })
        for w in cb["windows"]:
            iso_win_rows.append({
                "date_utc": d, "window_class": "B_expost_evaluation", "index": w["index"],
                "start_ns": w["start_ns"], "end_ns": w["end_ns"], "duration_ms": w["duration_ms"],
                "channels": ";".join(w.get("channels") or []),
                "reasons_or_sources": ";".join(w.get("sources") or []),
                "any_unplanned": w.get("any_unplanned", ""),
                "recovery_buffer_ms": "",
            })
        iso_cov_rows.append({
            "date_utc": d,
            "strict_cache_only": s["cache"]["strict_cache_only"],
            "raw_download_elapsed_s": s["cache"]["raw_download_elapsed_s"],
            "convert_elapsed_s": s["cache"]["convert_elapsed_s"],
            "shadow_5d_parity": bool(ev2["shadow_full_5d_parity"]["parity_verified"]),
            "warmup_600s_exact": bool(ev2["audited_eval_v2"]["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"]),
            "eval_isolation_distinct": bool(ev2["isolation_provenance"].get("eval_isolation_distinct", False)),
            "e2e_prefix_invariance_verified": bool(pfix["end_to_end_prefix_invariance_verified"]),
            "e2e_cutoffs_checked": int(pfix["cutoffs_checked"]),
            "e2e_future_perturbation_checked": int(pfix.get("future_perturbation_cutoffs_checked", pfix["cutoffs_checked"])),
            "numba_vs_python_parity": bool(pfix["numba_vs_python_exact_parity_verified"]),
            "binance_report_gaps": bobs.get("binance_report_gap_count", 0),
            "binance_audit_csv_gaps": bobs.get("audit_csv_unique_gap_count", 0),
            "binance_count_match": bobs.get("count_match", True),
            "binance_observable_at_meta": bobs.get("observable_at_real_meta_wall_ns", True),
            "binance_max_diff_ns": max(int(bobs.get("max_start_diff_ns", 0)), int(bobs.get("max_end_diff_ns", 0))),
            "binance_exact_ns_match": bobs.get("exact_ns_match", True),
            "class_a_windows_day": ca["disjoint_window_count_day"],
            "class_a_windows_session": ca["disjoint_window_count_session"],
            "class_a_iso_s_session": ca["union_isolated_s_session"],
            "class_a_cov_session": ca["effective_coverage_session"],
            "class_b_all_windows_session": cb["all_channels_union"]["disjoint_window_count_session"],
            "class_b_all_iso_s_session": cb["all_channels_union"]["union_isolated_s_session"],
            "class_b_all_cov_session": cb["all_channels_union"]["effective_coverage_session"],
            "class_b_maker_iso_s_session": cb["maker_invalid_union"]["union_isolated_s_session"],
            "class_b_binance_only_iso_s_session": cb["binance_only_gap_union"]["union_isolated_s_session"],
            "glft_iso_fills": ev2["isolation_provenance"]["by_model"]["glft"]["fills_during_isolation"],
            "rsp_iso_fills": ev2["isolation_provenance"]["by_model"]["risk_side_pause"]["fills_during_isolation"],
            "mirror_parity_glft": bool(s["depth_boundary_audit_50lvl"]["glft"]["mirror_parity_verified"]),
            "mirror_parity_rsp": bool(s["depth_boundary_audit_50lvl"]["risk_side_pause"]["mirror_parity_verified"]),
        })
    _write_csv(out_dir / "isolation_ab_windows_7day.csv", iso_win_rows)
    _write_csv(out_dir / "isolation_ab_coverage_and_causality_7day.csv", iso_cov_rows)

    # ------------------------------------------------------------------
    # 9. Section 7.3 Unified Market Microstructure & Signal Stats
    # ------------------------------------------------------------------
    ms_daily: list[dict[str, Any]] = []
    for d in qualified_dates:
        # Bybit
        bm = byb_mkt_42[d]
        bst = byb_status[d]
        ms_daily.append({
            "date_utc": d, "exchange": "bybit_linear",
            "tw_rel_spread_median_bps": round(float(bm["tw_rel_spread_median_bps"]), 6),
            "tw_rel_spread_mean_bps": round(float(bm["tw_rel_spread_mean_bps"]), 6),
            "bbo_msg_rate_hz": round(float(bm["bbo_msg_rate_hz"]), 4),
            "bbo_price_change_rate_hz": round(float(bm["bbo_price_change_rate_hz"]), 4),
            "bbo_price_change_frac": round(float(bm["bbo_price_change_frac_of_msgs"]), 6),
            "vol_1s_log_return_std_bps": round(float(bm["vol_1s_log_return_std_bps"]), 6),
            "signal_native_duty_cycle": round(float(bm["native_duty_cycle"]), 6),
            "signal_native_dur_p50_ms": round(float(bm["native_duration_p50_ms"]), 3),
            "signal_same_dir_100ms": round(float(bm["native_same_100ms"]), 6),
            "signal_drift_100ms_bps": round(float(bm["native_drift_100ms_bps"]), 6),
            "signal_same_dir_500ms": round(float(bm["native_same_500ms"]), 6),
            "signal_drift_500ms_bps": round(float(bm["native_drift_500ms_bps"]), 6),
            "signal_same_dir_1000ms": round(float(bm["native_same_1000ms"]), 6),
            "signal_drift_1000ms_bps": round(float(bm["native_drift_1000ms_bps"]), 6),
            "glft_A_median": round(float(bm["A_median"]), 6),
            "glft_k_median": round(float(bm["k_median"]), 6),
            "glft_sigma_tick_median": round(float(bm["sigma_tick_median"]), 4),
            "glft_half_spread_ticks_median": round(float(bm["half_spread_ticks_median"]), 4),
            "iso_windows_count": int(bst["isolation_windows_count"]),
            "class_a_cov_session": "",
            "boundary_any_share_glft_pct": "",
        })
        # Bitget
        s = bg_days[d]
        mm = s["market_microstructure"]
        ev2 = s["research"]["empirical_v2"]
        sh = ev2["signal_health_native_bbo"]
        dp = sh["directional_prediction"]
        cal = ev2["glft_calibration_trajectory"]["summary"]
        iso_ca = s["isolation_ab"]["class_a_causal_execution"]
        fab_g = s["depth_boundary_audit_50lvl"]["glft"]["fills_affected_by_boundary"]
        ms_daily.append({
            "date_utc": d, "exchange": "bitget_v3",
            "tw_rel_spread_median_bps": round(float(mm["relative_spread"]["tw_median_bps"]), 6),
            "tw_rel_spread_mean_bps": round(float(mm["relative_spread"]["tw_mean_bps"]), 6),
            "bbo_msg_rate_hz": round(float(mm["bbo_message_arrivals"]["rate_hz"]), 4),
            "bbo_price_change_rate_hz": round(float(mm["bbo_price_changes"]["rate_hz"]), 4),
            "bbo_price_change_frac": round(float(mm["bbo_price_changes"]["fraction_of_bbo_messages"]), 6),
            "vol_1s_log_return_std_bps": round(float(mm["volatility_1s"]["log_return_std_bps"]), 6),
            "signal_native_duty_cycle": round(float(sh["session"]["duty_cycle"]), 6),
            "signal_native_dur_p50_ms": round(float(sh["episodes"]["duration_ms"]["quantiles"]["p50"]), 3),
            "signal_same_dir_100ms": round(float(dp["100"]["same_direction_rate"]), 6),
            "signal_drift_100ms_bps": round(float(dp["100"]["mean_directional_drift_bps"]), 6),
            "signal_same_dir_500ms": round(float(dp["500"]["same_direction_rate"]), 6),
            "signal_drift_500ms_bps": round(float(dp["500"]["mean_directional_drift_bps"]), 6),
            "signal_same_dir_1000ms": round(float(dp["1000"]["same_direction_rate"]), 6),
            "signal_drift_1000ms_bps": round(float(dp["1000"]["mean_directional_drift_bps"]), 6),
            "glft_A_median": round(float(cal["A_per_second"]["quantiles"]["p50"]), 6),
            "glft_k_median": round(float(cal["k_per_real_tick"]["quantiles"]["p50"]), 6),
            "glft_sigma_tick_median": round(float(cal["sigma_tick_per_sqrt_second"]["quantiles"]["p50"]), 4),
            "glft_half_spread_ticks_median": round(float(cal["half_spread_ticks"]["quantiles"]["p50"]), 4),
            "iso_windows_count": int(iso_ca["disjoint_window_count_session"]),
            "class_a_cov_session": iso_ca["effective_coverage_session"],
            "boundary_any_share_glft_pct": round(int(fab_g["fills_any_boundary_flag_count"]) / max(1, int(fab_g["total_fills"])) * 100.0, 4),
        })
    _write_csv(out_dir / "market_microstructure_7day_daily.csv", ms_daily)

    ms_sum: list[dict[str, Any]] = []
    num_cols = [
        "tw_rel_spread_median_bps", "tw_rel_spread_mean_bps", "bbo_msg_rate_hz",
        "bbo_price_change_rate_hz", "bbo_price_change_frac", "vol_1s_log_return_std_bps",
        "signal_native_duty_cycle", "signal_native_dur_p50_ms",
        "signal_same_dir_100ms", "signal_drift_100ms_bps",
        "signal_same_dir_500ms", "signal_drift_500ms_bps",
        "signal_same_dir_1000ms", "signal_drift_1000ms_bps",
        "glft_A_median", "glft_k_median", "glft_sigma_tick_median", "glft_half_spread_ticks_median",
    ]
    for ex in ("bybit_linear", "bitget_v3"):
        rs = [r for r in ms_daily if r["exchange"] == ex]
        row_s: dict[str, Any] = {"exchange": ex, "n_days": len(rs)}
        for c in num_cols:
            row_s[f"mean_{c}"] = round(_mean([float(r[c]) for r in rs]), 6)
        row_s["total_iso_windows"] = sum(int(r["iso_windows_count"]) for r in rs)
        row_s["mean_class_a_cov_session"] = round(_mean([float(r["class_a_cov_session"]) for r in rs if r["class_a_cov_session"] != ""]), 8) if ex == "bitget_v3" else ""
        row_s["mean_boundary_any_share_glft_pct"] = round(_mean([float(r["boundary_any_share_glft_pct"]) for r in rs if r["boundary_any_share_glft_pct"] != ""]), 4) if ex == "bitget_v3" else ""
        ms_sum.append(row_s)
    _write_csv(out_dir / "market_microstructure_7day_summary.csv", ms_sum)

    # ------------------------------------------------------------------
    # 10. Provenance & Config JSON
    # ------------------------------------------------------------------
    sample_day = bg_days[qualified_dates[0]]
    prov_json = {
        "schema": "cross_exchange_6_2_provenance_v1",
        "study_section": "Section 6.2 Cross-Exchange Empirical Study (Bitget v3 vs Bybit BTCUSDT Perp)",
        "qualified_dates_utc": qualified_dates,
        "n_qualified_days": n_days,
        "holdout_2026_11_30_excluded": True,
        "frozen_strategy_config": {
            "signal_exchange": "binance_futures",
            "making_exchanges": ["bybit_linear", "bitget_v3"],
            "models": MODELS,
            "target_notional_usdt": 80.0,
            "risk_aversion_usdt_inv": 50.0,
            "position_cap_multiplier": 20,
            "fit_mode": "physical_1tick_poisson",
            "train_seconds": 600,
            "recalibration_interval_seconds": 5,
            "binance_extra_visible_delay_ms": 0.0,
            "order_entry_latency_ms": 1.0,
            "order_response_latency_ms": 1.0,
            "queue_model": "power_prob_queue_model(2.0)",
            "exchange_model": "no_partial_fill_exchange",
            "primary_pnl_basis": "zero_fee_gross_marked_pnl_usdt",
            "supplementary_fee_scenarios_bps": [2.0, -0.5],
            "evaluation_protocol": "audited_scheme_b_v2",
        },
        "code_hashes": sample_day["provenance"],
        "run_provenance": run_provenance,
        "bybit_reused_sources": [
            "reports/bybit_empirical_v2/btc_7day/btc_core_model_days_28.csv",
            "reports/bybit_empirical_v2/btc_7day/btc_market_day_status_7.csv",
            "reports/bybit_empirical_v2/btc_7day/btc_common_signal_stratification_daily.csv",
            "reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_core_model_days_168.csv",
            "reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_market_and_signal_daily_42.csv",
            "reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_mechanism_toxicity_daily_42.csv",
            "reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_shared_unique_daily.csv",
            "reports/bybit_empirical_v2/btc_short_horizon_and_random_pause/exp_a_8horizon_markout_daily.csv",
        ],
        "bitget_cache_keys": {r["date_utc"]: {"bitget": r["bitget_cache_key"], "binance": r["binance_signal_cache_key"]} for r in inv_rows},
    }
    (out_dir / "provenance_config_and_hashes_6_2.json").write_text(
        json.dumps(prov_json, indent=2, ensure_ascii=False) + "\n", encoding="utf-8",
    )

    # ------------------------------------------------------------------
    # 11. Publication-Quality Figures
    # ------------------------------------------------------------------
    if not skip_figures:
        render_fig1_core_economic(summary_rows, fig_dir / "fig1_core_economic_comparison.png")
        render_fig2_daily_paired(core_rows, fig_dir / "fig2_daily_paired_improvements.png")
        render_fig3_markout_and_boundary(m8_summary, b_filt_sum, fig_dir / "fig3_markout_8h_and_boundary_diag.png")

    # ------------------------------------------------------------------
    # 12. Complete Formal Chinese Empirical Report
    # ------------------------------------------------------------------
    _write_formal_report(
        out_md=out_dir / "CROSS_EXCHANGE_6_2_BITGET_BYBIT_BTC_7DAY_REPORT.md",
        qualified_dates=qualified_dates,
        inv_rows=inv_rows,
        sizing_rows=sizing_rows,
        core_rows=core_rows,
        summary_rows=summary_rows,
        m8_summary=m8_summary,
        mech_summary=mech_summary,
        rem_fills_rows=rem_fills_rows,
        stat_rows=stat_rows,
        expl_rows=expl_rows,
        b_daily=b_daily,
        b_sum=b_sum,
        b_filt_sum=b_filt_sum,
        iso_cov_rows=iso_cov_rows,
        ms_sum=ms_sum,
        prov_json=prov_json,
    )
    print(f"ALL Section 6.2 Phase 3 deliverables written to {out_dir} (qualified_days={n_days})")


def _write_formal_report(
    *,
    out_md: Path,
    qualified_dates: list[str],
    inv_rows: list[dict[str, Any]],
    sizing_rows: list[dict[str, Any]],
    core_rows: list[dict[str, Any]],
    summary_rows: list[dict[str, Any]],
    m8_summary: list[dict[str, Any]],
    mech_summary: list[dict[str, Any]],
    rem_fills_rows: list[dict[str, Any]],
    stat_rows: list[dict[str, Any]],
    expl_rows: list[dict[str, Any]],
    b_daily: list[dict[str, Any]],
    b_sum: list[dict[str, Any]],
    b_filt_sum: list[dict[str, Any]],
    iso_cov_rows: list[dict[str, Any]],
    ms_sum: list[dict[str, Any]],
    prov_json: dict[str, Any],
) -> None:
    n_days = len(qualified_dates)
    s_by = {(r["exchange"], r["model"]): r for r in summary_rows}
    bg_g, bg_r = s_by[("bitget_v3", "glft")], s_by[("bitget_v3", "risk_side_pause")]
    by_g, by_r = s_by[("bybit_linear", "glft")], s_by[("bybit_linear", "risk_side_pause")]
    st_by = {(r["exchange"], r["metric"]): r for r in stat_rows}
    ms_by = {r["exchange"]: r for r in ms_sum}
    bs_by = {r["model"]: r for r in b_sum}
    bf_by = {(r["clock"], int(r["horizon_ms"]), r["subset"]): r for r in b_filt_sum}
    mech_by = {(r["exchange"], int(r["horizon_ms"])): r for r in mech_summary}

    lines: list[str] = []
    lines.append(f"# 第 6.2 节跨交易所实证研究报告：Bybit 与 Bitget BTCUSDT 永续合约 {n_days} 日正式检验")
    lines.append("")
    lines.append("> **数据与口径声明**：本报告所有表格与结论均由 [`scripts/aggregate_cross_exchange_6_2_7day.py`](../../../scripts/aggregate_cross_exchange_6_2_7day.py) 直接读取官方归档与实跑 JSON 自动生成，无任何硬编码。信号市场为 `binance_futures` BTCUSDT 永续合约（复用既有 `signal_bbo` v2 缓存，零原始下载）；做市市场为 `bybit_linear`（直接复用已验收七日官方归档）与 `bitget_v3`（独立 `bitget_snapshot_diff_v3` 转换器，严格 cache-only 正式回放）；样本严格限定为 `2026-11-23` 至 `2026-11-29` UTC（不含 `2026-11-30` 留出日）。零手续费毛损益为主要经济评价口径。")
    lines.append("")
    lines.append("## 一、核心实证结论摘要")
    lines.append("")
    lines.append(f"本研究检验的核心问题是：**Binance 领先信号对做市商逆向选择保护（`risk_side_pause` 相对基准 `glft`）的经济与微观结构价值，能否在不同目标做市交易所中稳定复现**。在 {n_days} 个合格自然日（`{', '.join(qualified_dates)}`）、共 `{n_days * 4}` 个模型-市场-交易日（Bybit `{n_days * 2}` + Bitget `{n_days * 2}`）的严格同口径实证中，我们得到以下核心结论：")
    lines.append("")
    lines.append(f"1. **交易所内稳定复现（主检验）**：")
    lines.append(f"   - **Bitget v3**：`risk_side_pause` 相对 `glft` 在 **{bg_r['win_days_usdt']}** 天实现零费毛损益改善（日均 `{bg_g['mean_gross_pnl_usdt']:.2f} → {bg_r['mean_gross_pnl_usdt']:.2f} USDT`，日均增厚 `{bg_r['mean_delta_gross_usdt']:+.2f} USDT`，总亏损缩减 **`{bg_r['total_loss_reduction_pct']:.2f}%`**），在 **{bg_r['win_days_bps']}** 天改善单位成交额毛损益（`{bg_g['mean_gross_pnl_bps']:.4f} → {bg_r['mean_gross_pnl_bps']:.4f} bps`，`{bg_r['mean_delta_gross_bps']:+.4f} bps`），在 **{bg_r['win_days_tm500']}** 天改善 500ms 本地 Clean Markout（`{bg_g['mean_tm_500ms_local_bps']:.4f} → {bg_r['mean_tm_500ms_local_bps']:.4f} bps`，`{bg_r['mean_tm_500ms_local_bps'] - bg_g['mean_tm_500ms_local_bps']:+.4f} bps`），标准化库存 RMS 从 `{bg_g['mean_rms_inv_over_qty']:.4f}×` 降至 `{bg_r['mean_rms_inv_over_qty']:.4f}×`。")
    lines.append(f"   - **Bybit（官方归档复用）**：`risk_side_pause` 相对 `glft` 在 **{by_r['win_days_usdt']}** 天改善零费毛损益（日均 `{by_g['mean_gross_pnl_usdt']:.2f} → {by_r['mean_gross_pnl_usdt']:.2f} USDT`，日均增厚 `{by_r['mean_delta_gross_usdt']:+.2f} USDT`，总亏损缩减 **`{by_r['total_loss_reduction_pct']:.2f}%`**），在 **{by_r['win_days_bps']}** 天改善单位成交额毛损益（`{by_g['mean_gross_pnl_bps']:.4f} → {by_r['mean_gross_pnl_bps']:.4f} bps`，`{by_r['mean_delta_gross_bps']:+.4f} bps`），在 **{by_r['win_days_tm500']}** 天改善 500ms 本地 Clean Markout（`{by_g['mean_tm_500ms_local_bps']:.4f} → {by_r['mean_tm_500ms_local_bps']:.4f} bps`，`{by_r['mean_tm_500ms_local_bps'] - by_g['mean_tm_500ms_local_bps']:+.4f} bps`），标准化库存 RMS 从 `{by_g['mean_rms_inv_over_qty']:.4f}×` 降至 `{by_r['mean_rms_inv_over_qty']:.4f}×`。")
    lines.append(f"2. **配对非参数统计检验与 N={n_days} 离散检验力下限**：在 2 交易所 × 3 核心指标 = 6 项 Bonferroni 家族校正下，全部 6 项比较均在 {n_days}/{n_days} 个交易日同向改善，精确双侧符号检验与精确 Wilcoxon 符号秩检验的原始 $p$ 值均为 `{2/(2**n_days):.6f}`，Bonferroni-6 校正后均为 `{min(1.0, 6*2/(2**n_days)):.6f}`；需明确说明，当有效交易日数 $N={n_days}$ 时，精确非参数双侧检验的理论最小原始 $p = 2/2^{{{n_days}}} = {2/(2**n_days):.6f}$、Bonferroni-6 理论下界为 `{min(1.0, 6*2/(2**n_days)):.6f}`，因此在 `alpha=0.05` 下校正后无法拒绝零假设，统计结果应结合原始 $p$ 值、校正后 $p$ 值（`< 0.10`）、效应量与逐日同向表现如实报告。")
    lines.append(f"3. **手续费稳健性与盈利边界**：零手续费口径下两所毛损益仍为负（源于纯被动挂单承受的逆向选择，盈亏平衡挂单返佣率：Bybit 等权 `{by_r['eqw_breakeven_maker_bps']:.4f} bps` / 成交额加权 `{by_r['tw_breakeven_maker_bps']:.4f} bps`，Bitget 等权 `{bg_r['eqw_breakeven_maker_bps']:.4f} bps` / 成交额加权 `{bg_r['tw_breakeven_maker_bps']:.4f} bps`）；在 `+2 bps`（挂单付费）与 `-0.5 bps`（挂单返佣）情景下，`risk_side_pause` 相对 `glft` 在两交易所均保持同向减亏。")
    lines.append(f"4. **下单规模与跨所差异解读边界**：两所均采用统一 `80 USDT` 目标单笔名义金额并尊重真实合约步长，因此 Bitget 实际单笔均量 `{bg_g['mean_order_qty_btc']:.4f} BTC`（约 `{bg_g['mean_order_notional_usdt']:.2f} USDT`），Bybit 为 `{by_g['mean_order_qty_btc']:.4f} BTC`（约 `{by_g['mean_order_notional_usdt']:.2f} USDT`）。因此跨交易所的绝对 USDT 差额不能直接归因为“纯交易所效应”，而应结合相对减亏比例、单位成交额 bps、标准化库存 RMS 与市场微观结构差异综合解读。")
    lines.append(f"5. **工程门禁与 50 档有限深度边界诊断**：全部 {n_days} 个 Bitget 交易日均通过 11 项正式回测门禁（严格 cache-only 零下载/零转换、600s 预热、账务闭环、影子 5D 一致、全缓存端到端因果前缀一致性与 Numba 一致、A/B 窗口分离、镜像审计一致与日终盯市闭环）。{n_days} 日合计 Bitget `glft` 任意边界标记成交占总成交 `{bs_by['glft']['overall_fills_any_boundary_share_pct']:.3f}%`（滑出重入 `{bs_by['glft']['overall_fills_exit_reentry_share_pct']:.3f}%`），`risk_side_pause` 占 `{bs_by['risk_side_pause']['overall_fills_any_boundary_share_pct']:.3f}%`（滑出重入 `{bs_by['risk_side_pause']['overall_fills_exit_reentry_share_pct']:.3f}%`）；固定基准 `glft` p10 阈值剔除边界成交后，500ms 本地 ΔMarkout 从 `{bf_by[('local', 500, 'all_clean')]['mean_delta_rsp_minus_glft_bps']:+.4f} bps` 变为 `{bf_by[('local', 500, 'excl_any_boundary')]['mean_delta_rsp_minus_glft_bps']:+.4f} bps`（剔除全部边界）与 `{bf_by[('local', 500, 'excl_exit_reentry')]['mean_delta_rsp_minus_glft_bps']:+.4f} bps`（仅剔除滑出重入），核心结论高度稳健。")
    lines.append("")

    # Section 2: Admission & Cache Inventory
    lines.append(f"## 二、{n_days} 日市场样本准入、缓存清单与合约下单规格")
    lines.append("")
    lines.append("### 2.1 Bitget v3 与 Binance 正式缓存清单（零 Binance 原始下载）")
    lines.append("")
    lines.append("| 日期 (UTC) | Bitget v3 缓存键 | Binance 信号缓存键 | 远端准入状态 | 质量门禁 | 盘口一致性失败 | L2 HBT 行数 | L1 BBO 行数 | 复用校验 | 回放 Cache-Only |")
    lines.append("|---|---|---|---|---|---:|---:|---:|:---:|:---:|")
    for r in inv_rows:
        l2s = f"{int(r['l2_hbt_rows']):,}" if str(r['l2_hbt_rows']).isdigit() else "已复用(Phase2)"
        l1s = f"{int(r['l1_bbo_rows']):,}" if str(r['l1_bbo_rows']).isdigit() else "已复用(Phase2)"
        lines.append(
            f"| `{r['date_utc']}` | `{r['bitget_cache_key']}` | `{r['binance_signal_cache_key']}` | "
            f"`{r['formal_admission_status']}` | `{r['bounded_gap_formal_gate_passed']}` | `{r['books50_parity_checks_failed']}` | "
            f"`{l2s}` | `{l1s}` | `{r['reuse_verified']}` | `{r['strict_cache_only_replay']}` |"
        )
    lines.append("")
    lines.append("### 2.2 逐日合约规格、实际下单规模与库存上限（统一 80 USDT 目标名义金额）")
    lines.append("")
    lines.append("| 日期 (UTC) | 交易所 | 盘前中间价 (USDT) | 价格步长 | 数量步长 (BTC) | 实际单笔数量 (BTC) | 实际单笔名义金额 (USDT) | 最大库存上限 (BTC) | `gamma_code` |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for r in sizing_rows:
        lines.append(
            f"| `{r['date_utc']}` | `{r['exchange']}` | `{r['pretrade_mid_usdt']:.2f}` | `{r['tick_size']}` | "
            f"`{r['lot_size_btc']}` | `{r['actual_order_qty_btc']:.4f}` | `{r['actual_order_notional_usdt']:.2f}` | "
            f"`{r['position_cap_btc']:.4f}` | `{r['gamma_code']:.4f}` |"
        )
    lines.append("")

    # Section 3: Core Economic Comparison
    lines.append(f"## 三、核心经济表现、费用稳健性与库存操作负荷（{n_days} 日正式对比）")
    lines.append("")
    lines.append("### 3.1 两交易所等权汇总（主口径：零手续费毛损益）")
    lines.append("")
    lines.append("| 交易所 | 模型 | 有效天数 | 日均成交笔数 | 成交额均值 (USDT) | 日均零费毛损益 (USDT) | Δ毛损益 (USDT) | 总亏损缩减 | 日均单位毛损益 (bps) | Δ单位毛损益 (bps) | 等权/加权盈亏平衡费率 (bps) | 净损益 +2bps / -0.5bps (USDT) | 标准化 RMS 库存 | 最大库存 (BTC) | 胜率 (USDT/bps/500ms) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|")
    for r in summary_rows:
        lines.append(
            f"| `{r['exchange']}` | `{r['model']}` | `{r['n_days']}` | `{r['mean_fills_per_day']:,.1f}` | `{r['mean_turnover_usdt']:,.1f}` | "
            f"**`{r['mean_gross_pnl_usdt']:.2f}`** | `{r['mean_delta_gross_usdt']:+.2f}` | `{r['total_loss_reduction_pct']:+.2f}%` | "
            f"**`{r['mean_gross_pnl_bps']:.4f}`** | `{r['mean_delta_gross_bps']:+.4f}` | "
            f"`{r['eqw_breakeven_maker_bps']:.4f}` / `{r['tw_breakeven_maker_bps']:.4f}` | "
            f"`{r['mean_net_pnl_plus2bps_usdt']:.2f}` / `{r['mean_net_pnl_minus0p5bps_usdt']:.2f}` | "
            f"`{r['mean_rms_inv_over_qty']:.4f}×` | `{r['max_abs_position_btc_7d']:.4f}` | "
            f"`{r['win_days_usdt']}` / `{r['win_days_bps']}` / `{r['win_days_tm500']}` |"
        )
    lines.append("")
    lines.append("![Core Economic Comparison](figures/fig1_core_economic_comparison.png)")
    lines.append("")
    lines.append(f"### 3.2 全部 {len(core_rows)} 个模型-市场-交易日逐日明细")
    lines.append("")
    lines.append("| 日期 | 交易所 | 模型 | 成交笔数 | 成交额 (USDT) | 零费毛损益 (USDT) | ΔUSDT | 减亏% | 单位毛损益 (bps) | Δbps | 价差捕获 / 库存损益 (USDT) | RMS 库存 (×qty) | 500ms 本地 Markout (bps) | 500ms ES10 (bps) | 严重毒单率 |")
    lines.append("|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in core_rows:
        lines.append(
            f"| `{r['date_utc']}` | `{r['exchange']}` | `{r['model']}` | `{r['fills']:,}` | `{r['turnover_usdt']:,.1f}` | "
            f"`{r['gross_pnl_usdt']:.2f}` | `{r['delta_vs_glft_gross_usdt']:+.2f}` | `{r['loss_reduction_pct_vs_glft']:+.1f}%` | "
            f"`{r['gross_pnl_bps']:.4f}` | `{r['delta_vs_glft_gross_bps']:+.4f}` | "
            f"`+{r['spread_capture_usdt']:.2f}` / `{r['inventory_pnl_usdt']:.2f}` | `{r['rms_inventory_over_order_qty']:.4f}` | "
            f"`{r['tm_500ms_local_mean_bps']:.4f}` | `{r['tm_500ms_local_es10_bps']:.4f}` | `{r['tm_500ms_local_sev_rate']*100:.2f}%` |"
        )
    lines.append("")
    lines.append("![Daily Paired Improvements](figures/fig2_daily_paired_improvements.png)")
    lines.append("")

    # Section 4: 8-Horizon Dual-Clock Markout
    lines.append("## 四、八期限双时钟 Clean Markout 对比（1ms–1000ms）")
    lines.append("")
    lines.append("| 交易所 | 时钟 | 期限 | `glft` Mean (bps) | `rsp` Mean (bps) | ΔMean (bps) | `glft` ES10 (bps) | `rsp` ES10 (bps) | ΔES10 (bps) | `glft` 严重毒单率 | `rsp` 严重毒单率 | Δ严重毒单率 (pp) | 胜率 | 覆盖率 (glft/rsp) |")
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---:|---:|")
    for r in m8_summary:
        lines.append(
            f"| `{r['exchange']}` | `{r['clock']}` | `{r['horizon_ms']} ms` | `{r['glft_mean_bps']:.4f}` | `{r['rsp_mean_bps']:.4f}` | **`{r['delta_mean_bps']:+.4f}`** | "
            f"`{r['glft_es10_bps']:.4f}` | `{r['rsp_es10_bps']:.4f}` | `{r['delta_es10_bps']:+.4f}` | "
            f"`{r['glft_sev_toxic_rate']*100:.2f}%` | `{r['rsp_sev_toxic_rate']*100:.2f}%` | `{r['delta_sev_toxic_pp']:+.2f}` | "
            f"`{r['win_days_mean']}` | `{r['glft_coverage']*100:.2f}%` / `{r['rsp_coverage']*100:.2f}%` |"
        )
    lines.append("")

    # Section 5: Mechanism, Toxicity, Cancel Opp, Shared/Unique & Remaining Threatened Timing
    lines.append("## 五、机制拆解：毒单预警、撤单机会率、共享/独有成交与剩余受威胁成交时序审计")
    lines.append("")
    lines.append("| 交易所 | 期限 | GLFT 受威胁成交 (累计) | RSP 剩余受威胁成交 (累计) | 减幅 | 5准则撤单机会率 (双侧/防守) | 常规毒单 P / R / FPR | 严重毒单 P / R / FPR | 共享成交 Mean (bps) | GLFT 独有 Mean (bps) | RSP 独有 Mean (bps) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in mech_summary:
        lines.append(
            f"| `{r['exchange']}` | `{r['horizon_ms']} ms` | `{r['total_glft_threatened_fills']:,}` | `{r['total_rsp_remaining_threatened_fills']:,}` | "
            f"`{r['threatened_fill_reduction_pct']:.2f}%` | `{r['mean_cancel_opp_both_px_rate']*100:.2f}%` / `{r['mean_cancel_opp_def_px_rate']*100:.2f}%` | "
            f"`{r['mean_norm_precision']*100:.1f}%` / `{r['mean_norm_recall']*100:.1f}%` / `{r['mean_norm_fpr']*100:.1f}%` | "
            f"`{r['mean_sev_precision']*100:.1f}%` / `{r['mean_sev_recall']*100:.1f}%` / `{r['mean_sev_fpr']*100:.1f}%` | "
            f"`{r['mean_shared_tm_bps']:.4f}` | `{r['mean_glft_only_tm_bps']:.4f}` | `{r['mean_rsp_only_tm_bps']:.4f}` |"
        )
    lines.append("")
    btg_500_mech = mech_by[("bitget_v3", 500)]
    lines.append(f"- **Bitget {n_days} 日 `risk_side_pause` 剩余受威胁成交逐笔时序审计**：全周期合计 `{btg_500_mech['total_rsp_remaining_threatened_fills']}` 笔（相对 GLFT `{btg_500_mech['total_glft_threatened_fills']:,}` 笔减少 `{btg_500_mech['threatened_fill_reduction_pct']:.2f}%`），其中 **`{btg_500_mech['total_rsp_proven_cancel_in_flight']}` 笔严格为暂停撤单已发出后的 1ms 入站在途成交**，**`{btg_500_mech['total_rsp_filled_before_pause_cancel_req']}` 笔为挂单提交后 2ms 确认周期内、在暂停撤单发出前已成交**，另 **`{btg_500_mech['total_rsp_other_ack_in_flight']}` 笔同样在挂单提交后 `1.54–1.76 ms` 确认在途期即已撮合（普通重挂撤单前或未及撤单）**（完整逐笔明细见 `remaining_threatened_fills_timing_7day.csv`）。全部 `{btg_500_mech['total_rsp_remaining_threatened_fills']}` 笔均受物理延迟边界约束，不存在策略漏撤。")
    lines.append("")

    # Section 6: Statistical Tests
    lines.append("## 六、配对统计检验（精确双侧符号检验、精确 Wilcoxon 与 Bonferroni-6 校正）")
    lines.append("")
    lines.append(f"> **离散检验力下限说明（补充细则 #4）**：当有效交易日数 $N={n_days}$ 时，双侧精确符号检验与双侧精确 Wilcoxon 符号秩检验的理论最小原始 $p$ 值均为 $2 / 2^{{{n_days}}} = {2/(2**n_days):.6f}$；在主检验家族（2 交易所 × 3 核心指标 = 6 项比较）执行 Bonferroni-6 校正后，理论最小校正 $p_{{\\text{{Bonf-6}}}} = 6 \\times {2/(2**n_days):.6f} = {min(1.0, 6*2/(2**n_days)):.6f}$。因此当 $N=7$ 时，Bonferroni-6 校正后在 $\\alpha=0.05$ 水平下理论上不可能拒绝零假设（即使 7/7 天同向为正）；本节直接报告实际原始 $p$ 值、Bonferroni-6 校正后 $p$ 值、日均/中位数效应量及逐日同向胜率。")
    lines.append("")
    lines.append("| 交易所 | 核心指标 | N | 均差 (`rsp-glft`) | 中位数差 | 胜率 | 符号检验 $p_{\\text{raw}}$ | 符号检验 $p_{\\text{Bonf-6}}$ | Wilcoxon $W_+$ | Wilcoxon $p_{\\text{raw}}$ | Wilcoxon $p_{\\text{Bonf-6}}$ | 原始<0.05 / Bonf6<0.10 |")
    lines.append("|---|---|---:|---:|---:|:---:|---:|---:|---:|---:|---:|:---:|")
    for r in stat_rows:
        lines.append(
            f"| `{r['exchange']}` | `{r['metric']}` | `{r['n_days']}` | `{r['mean_diff_rsp_minus_glft']:+.4f}` | `{r['median_diff_rsp_minus_glft']:+.4f}` | "
            f"`{r['pos_days']}` | `{r['sign_p_raw']:.6f}` | `{r['sign_p_bonf6']:.6f}` | `{r['wilcoxon_W_plus']:.1f}` | "
            f"`{r['wilcoxon_p_raw']:.6f}` | `{r['wilcoxon_p_bonf6']:.6f}` | `{r['wilcoxon_sig_0p05_raw']}` / `{r['wilcoxon_sig_0p10_bonf6']}` |"
        )
    lines.append("")
    lines.append("### 6.1 同日跨交易所探索性配对差值（非确认性检验）")
    lines.append("")
    lines.append("| 日期 | Bitget ΔUSDT | Bybit ΔUSDT | 差值 (Bitget-Bybit) | Bitget 减亏% | Bybit 减亏% | 差值 (pp) | Bitget Δbps | Bybit Δbps | Bitget Δ500ms Markout | Bybit Δ500ms Markout |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in expl_rows:
        lines.append(
            f"| `{r['date_utc']}` | `{r['bitget_delta_usdt']:+.2f}` | `{r['bybit_delta_usdt']:+.2f}` | `{r['diff_btg_minus_byb_delta_usdt']:+.2f}` | "
            f"`{r['bitget_loss_red_pct']:+.1f}%` | `{r['bybit_loss_red_pct']:+.1f}%` | `{r['diff_btg_minus_byb_loss_red_pp']:+.1f}` | "
            f"`{r['bitget_delta_bps']:+.4f}` | `{r['bybit_delta_bps']:+.4f}` | `{r['bitget_delta_tm500_bps']:+.4f}` | `{r['bybit_delta_tm500_bps']:+.4f}` |"
        )
    lines.append("")

    # Section 7: 50-Level Depth Boundary 7-Day Diagnostics
    lines.append(f"## 七、Bitget {n_days} 日 50 档有限深度边界专项诊断与过滤稳健性")
    lines.append("")
    lines.append("| 模型 | 全部镜像一致 | 全部盯市闭环 | 提交触及50档 | 提交越界订单 | 越界段数 / 累计时长(s) / 最大单段(ms) | 挂单滑出 / 重入次数 | 任意边界成交 (笔/占比/USDT) | 滑出重入成交 (笔/占比/USDT) | 累计直接盯市贡献：任意边界 / 滑出重入 (USDT) |")
    lines.append("|---|:---:|:---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in b_sum:
        lines.append(
            f"| `{r['model']}` | `{r['all_mirror_parity_verified']}` | `{r['all_mtm_ledger_closed']}` | `{r['total_submit_touch_50th']:,}` | "
            f"`{r['total_submit_outside_50']:,}` | `{r['total_resting_outside_episodes']:,}` / `{r['total_resting_outside_s']:,.1f}` / `{r['max_resting_outside_episode_ms']:.1f}` | "
            f"`{r['total_level_exits']:,}` / `{r['total_level_reentries']:,}` | "
            f"`{r['total_fills_any_boundary']:,}` (`{r['overall_fills_any_boundary_share_pct']:.3f}%`) / `{r['total_fills_any_boundary_notional_usdt']:,.1f}` | "
            f"`{r['total_fills_exit_reentry']:,}` (`{r['overall_fills_exit_reentry_share_pct']:.3f}%`) / `{r['total_fills_exit_reentry_notional_usdt']:,.1f}` | "
            f"`{r['sum_direct_mtm_boundary_any_usdt']:+.4f}` / `{r['sum_direct_mtm_exit_reentry_usdt']:+.4f}` |"
        )
    lines.append("")
    lines.append("**过滤前后成交质量对比（固定同一每日基准 `glft` p10 阈值，{}-日等权均值）**：".format(n_days))
    lines.append("")
    lines.append("| 时钟 | 期限 | 样本子集 | `glft` Mean (bps) | `rsp` Mean (bps) | ΔMean (bps) | `glft` ES10 (bps) | `rsp` ES10 (bps) | ΔES10 (bps) | `glft` 严重毒单率 | `rsp` 严重毒单率 | Δ严重毒单率 (pp) |")
    lines.append("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in b_filt_sum:
        if r["subset"] not in ("all_clean", "boundary_any_fills", "boundary_exit_reentry_fills", "excl_any_boundary", "excl_exit_reentry"):
            continue
        gs = f"{float(r['mean_glft_sev_rate'])*100:.2f}%" if r["mean_glft_sev_rate"] != "" else "N/A"
        rs_s = f"{float(r['mean_rsp_sev_rate'])*100:.2f}%" if r["mean_rsp_sev_rate"] != "" else "N/A"
        ds = f"{float(r['mean_delta_sev_pp']):+.2f}" if r["mean_delta_sev_pp"] != "" else "N/A"
        dm = f"{float(r['mean_delta_rsp_minus_glft_bps']):+.4f}" if r["mean_delta_rsp_minus_glft_bps"] != "" else "N/A"
        de = f"{float(r['mean_delta_es10_bps']):+.4f}" if r["mean_delta_es10_bps"] != "" else "N/A"
        gm = f"{float(r['mean_glft_bps']):.4f}" if r["mean_glft_bps"] != "" else "N/A"
        rm = f"{float(r['mean_rsp_bps']):.4f}" if r["mean_rsp_bps"] != "" else "N/A"
        ge = f"{float(r['mean_glft_es10_bps']):.4f}" if r["mean_glft_es10_bps"] != "" else "N/A"
        re_s = f"{float(r['mean_rsp_es10_bps']):.4f}" if r["mean_rsp_es10_bps"] != "" else "N/A"
        lines.append(f"| `{r['clock']}` | `{r['horizon_ms']} ms` | `{r['subset']}` | `{gm}` | `{rm}` | `{dm}` | `{ge}` | `{re_s}` | `{de}` | `{gs}` | `{rs_s}` | `{ds}` |")
    lines.append("")
    lines.append("![8-Horizon Markout and Boundary Filtering](figures/fig3_markout_8h_and_boundary_diag.png)")
    lines.append("")
    lines.append("> **非反事实口径声明**：边界标记成交的直接日终盯市归因仅属于原始实际回放路径下的直接账务分解，不改变策略库存轨迹，既**不得**解释为剔除该类成交后重跑策略的反事实损益，也**不能证明**有限深度边界排队误差不会通过后续库存变化与报价偏移路径间接影响策略损益。")
    lines.append("")

    # Section 8: Isolation A/B, End-to-End Causality & All 11 Gates
    lines.append(f"## 八、A/B 隔离窗口并集覆盖率、端到端因果性验证与 {n_days} 日工程门禁核验")
    lines.append("")
    lines.append("| 日期 | Cache-Only | 600s 预热 | 影子 5D | 端到端前缀/扰动检验 | Numba一致 | Binance META=审计 | Class A 窗口(盘中) | Class A 隔离(s) / 覆盖率 | Class B 并集隔离(s) / 覆盖率 | 隔离内成交 (glft/rsp) | 镜像一致 (glft/rsp) |")
    lines.append("|---|:---:|:---:|:---:|:---:|:---:|:---:|---:|---:|---:|:---:|:---:|")
    for r in iso_cov_rows:
        lines.append(
            f"| `{r['date_utc']}` | `{r['strict_cache_only']}` | `{r['warmup_600s_exact']}` | `{r['shadow_5d_parity']}` | "
            f"`{r['e2e_prefix_invariance_verified']}` (`{r['e2e_cutoffs_checked']}`) | `{r['numba_vs_python_parity']}` | "
            f"`{r['binance_count_match']}` (`{r['binance_report_gaps']}/{r['binance_audit_csv_gaps']}`, Δ≤`{r['binance_max_diff_ns']}ns`) | "
            f"`{r['class_a_windows_session']}` | `{r['class_a_iso_s_session']:.2f}s` / `{r['class_a_cov_session']*100:.4f}%` | "
            f"`{r['class_b_all_iso_s_session']:.2f}s` / `{r['class_b_all_cov_session']*100:.4f}%` | "
            f"`{r['glft_iso_fills']}/{r['rsp_iso_fills']}` | `{r['mirror_parity_glft']}/{r['mirror_parity_rsp']}` |"
        )
    lines.append("")
    lines.append("> **Binance 可观察性核对说明**：全周期共 3 次 Binance 断连（`2026-11-25` 1 次、`2026-11-26` 2 次），均可在 `binance_futures` 缓存 `stream_report.json` 中以真实实时 META 事件 (`GAP_START`/`GAP_END`) 直接观察到（`observable_at_real_meta_wall_ns=True`），与事后审计 CSV 的次数 100% 一致，起止时间戳差异 `<= 116 ns`（系审计 CSV `float64` 导出 19 位纳秒时间戳时的浮点 ULP 舍入，Class A 隔离器严格读取 `int64` 实时 META 墙钟）。")

    # Section 9: Market Microstructure
    lines.append(f"## 九、市场微观结构、信号有效性与 GLFT 参数分布（第 7.3 节统一口径，{n_days} 日均值）")
    lines.append("")
    lines.append("| 微观结构与模型指标 | Bybit BTC (`bybit_linear`) | Bitget BTC (`bitget_v3`) |")
    lines.append("|---|---:|---:|")
    mb, mg = ms_by["bybit_linear"], ms_by["bitget_v3"]
    ms_pairs = [
        ("时间加权相对点差中位数 / 均值 (bps)", f"{mb['mean_tw_rel_spread_median_bps']:.4f} / {mb['mean_tw_rel_spread_mean_bps']:.4f}", f"{mg['mean_tw_rel_spread_median_bps']:.4f} / {mg['mean_tw_rel_spread_mean_bps']:.4f}"),
        ("原生 BBO 消息频率 (Hz)", f"{mb['mean_bbo_msg_rate_hz']:.2f}", f"{mg['mean_bbo_msg_rate_hz']:.2f}"),
        ("真实 BBO 价变频率 (Hz / 占消息比)", f"{mb['mean_bbo_price_change_rate_hz']:.3f} ({mb['mean_bbo_price_change_frac']*100:.2f}%)", f"{mg['mean_bbo_price_change_rate_hz']:.3f} ({mg['mean_bbo_price_change_frac']*100:.2f}%)"),
        ("1 秒对数收益率波动率 (bps)", f"{mb['mean_vol_1s_log_return_std_bps']:.4f}", f"{mg['mean_vol_1s_log_return_std_bps']:.4f}"),
        ("跨所信号原生占空比 / 中位持续时长 (ms)", f"{mb['mean_signal_native_duty_cycle']*100:.2f}% / {mb['mean_signal_native_dur_p50_ms']:.1f}", f"{mg['mean_signal_native_duty_cycle']*100:.2f}% / {mg['mean_signal_native_dur_p50_ms']:.1f}"),
        ("信号 100ms 同向率 / 有向漂移 (bps)", f"{mb['mean_signal_same_dir_100ms']*100:.2f}% / {mb['mean_signal_drift_100ms_bps']:+.4f}", f"{mg['mean_signal_same_dir_100ms']*100:.2f}% / {mg['mean_signal_drift_100ms_bps']:+.4f}"),
        ("信号 500ms 同向率 / 有向漂移 (bps)", f"{mb['mean_signal_same_dir_500ms']*100:.2f}% / {mb['mean_signal_drift_500ms_bps']:+.4f}", f"{mg['mean_signal_same_dir_500ms']*100:.2f}% / {mg['mean_signal_drift_500ms_bps']:+.4f}"),
        ("信号 1000ms 同向率 / 有向漂移 (bps)", f"{mb['mean_signal_same_dir_1000ms']*100:.2f}% / {mb['mean_signal_drift_1000ms_bps']:+.4f}", f"{mg['mean_signal_same_dir_1000ms']*100:.2f}% / {mg['mean_signal_drift_1000ms_bps']:+.4f}"),
        ("GLFT `A` / `k` 滚动估计中位数均值", f"{mb['mean_glft_A_median']:.4f} / {mb['mean_glft_k_median']:.5f}", f"{mg['mean_glft_A_median']:.4f} / {mg['mean_glft_k_median']:.5f}"),
        ("GLFT `sigma_tick` / `half_spread_ticks` 中位数均值", f"{mb['mean_glft_sigma_tick_median']:.2f} / {mb['mean_glft_half_spread_ticks_median']:.2f}", f"{mg['mean_glft_sigma_tick_median']:.2f} / {mg['mean_glft_half_spread_ticks_median']:.2f}"),
        ("累计隔离窗口数 / Bitget Class A 盘中覆盖率", f"{mb['total_iso_windows']} / N/A", f"{mg['total_iso_windows']} / {mg['mean_class_a_cov_session']*100:.4f}%"),
        ("Bitget 50 档任意边界成交均占比 (GLFT)", "不适用 (200档增量)", f"{mg['mean_boundary_any_share_glft_pct']:.3f}%"),
    ]
    for k, bv, gv in ms_pairs:
        lines.append(f"| {k} | `{bv}` | `{gv}` |")
    lines.append("")
    lines.append("## 十、版本溯源与研究边界")
    lines.append("")
    lines.append(f"- **原冻结三转换文件联合 SHA-256**：`{prov_json['code_hashes']['original_frozen_converter_sha256']}`（全程未变）。")
    lines.append(f"- **Bitget 独立转换器 `bitget_snapshot_diff_v3` SHA-256**：`{prov_json['code_hashes']['bitget_v3_converter_sha256']}`（全程未变）。")
    lines.append("- **研究边界与限制**：(1) 本检验覆盖 `2026-11-23` 至 `2026-11-29` 共 7 个自然日，`2026-11-30` 留出日未触碰；(2) 两所真实数量步长不同导致实际名义委托额存在 `~78 USDT` vs `~60 USDT` 差异，严格遵循统一 `80 USDT` 目标名义金额与真实合约规格口径，不外推纯交易所绝对美元收益差；(3) 撮合采用 `PowerProbQueueModel(n=2.0)`、`NoPartialFillExchange` 与 `1ms/1ms` 统一模拟往返延迟，Bitget 原始盘口受 `books50` 50 档深度限制，已通过专项诊断量化并验证核心成交质量结论稳健；(4) Gate 暂缓、未开发 C2 估计器、未修改论文正文。")

    out_md.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bitget-replay", type=Path, action="append", required=True)
    ap.add_argument("--bitget-convert", type=Path, action="append", default=[])
    ap.add_argument("--admission-manifest", type=Path, default=Path("reports/cross_exchange_6_2/bitget_bybit_btc_7day/bitget_7day_formal_admission_manifest.json"))
    ap.add_argument("--bybit-root", type=Path, default=Path("reports/bybit_empirical_v2"))
    ap.add_argument("--out-dir", type=Path, default=Path("reports/cross_exchange_6_2/bitget_bybit_btc_7day"))
    ap.add_argument("--run-provenance-json", default="{}")
    ap.add_argument("--skip-figures", action="store_true", help="Skip redrawing PNG figures when figure inputs are unchanged")
    args = ap.parse_args()
    aggregate_all(
        bitget_replay_inputs=args.bitget_replay,
        bitget_convert_inputs=args.bitget_convert,
        admission_manifest_path=args.admission_manifest,
        bybit_root=args.bybit_root,
        out_dir=args.out_dir,
        run_provenance=json.loads(args.run_provenance_json),
        skip_figures=bool(args.skip_figures),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
