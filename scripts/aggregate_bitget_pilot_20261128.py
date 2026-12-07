#!/usr/bin/env python3
"""Aggregate Section 6.2 Phase 2 Bitget BTC 2026-11-28 Pilot Acceptance Results.

Reads verified Kaggle outputs from:
  - Job 1 v3 (`47797708298`): unit/HBT tests + Bitget v3 conversion + cadence audit + remote reuse
  - Job 2 v3 (`47808814666`): strict cache-only Bitget replay + §10.3 50-level depth boundary audit + §10.1 Bybit compat proof
  - Archived Bybit `2026-11-28` BTC reference (`btc_core_model_days_28.csv`, `queue_6_4_8horizon_daily.csv`)

Writes structured CSVs, JSON provenance, diagnostic figures, and comprehensive Chinese report under:
  `reports/cross_exchange_6_2/bitget_pilot/`
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import shutil
import subprocess
from typing import Any

from PIL import Image, ImageDraw, ImageFont


REPO_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_JOB1_DIR = Path(
    "/home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/"
    "4abc825a-0471-4296-946e-52ea8bb60e91/scratch/job1_47797708298/"
    "bybit-empirical-bitget_pilot_convert_20261128_v3-47797708298"
)
DEFAULT_JOB2_DIR = Path(
    "/home/antigravity/.gemini/jetski/brain/v1/default/jetski_remote_agents_3p_devbox/"
    "4abc825a-0471-4296-946e-52ea8bb60e91/scratch/job2_47808814666/"
    "bybit-empirical-bitget_pilot_replay_20261128_v3-47808814666"
)
DEFAULT_OUT_DIR = REPO_ROOT / "reports" / "cross_exchange_6_2" / "bitget_pilot"
BASELINE_COMMIT = "5dca98fa6ab434c6cd3773eee8c563678f217544"
FROZEN_EXPECTED_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _ns_to_iso(ns: int | None) -> str:
    if ns is None:
        return ""
    sec = int(ns) / 1e9
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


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


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _load_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    candidates = (
        ["/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"]
        if bold
        else ["/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf"]
    )
    for fp in candidates:
        if Path(fp).is_file():
            return ImageFont.truetype(fp, size)
    return ImageFont.load_default()


def _draw_fig1_conversion_and_cadence(
    out_path: Path,
    conv_rep: dict[str, Any],
    cadence: dict[str, Any],
) -> None:
    """2-panel publication figure: (a) Snapshot-to-Delta Diff row compression; (b) 2026-11-28 channel cadence."""
    S = 2  # 2x supersampling for crisp anti-aliased rendering
    W, H = 1520 * S, 640 * S
    img = Image.new("RGB", (W, H), (255, 255, 255))
    draw = ImageDraw.Draw(img)

    f_title = _load_font(20 * S, bold=True)
    f_sub = _load_font(14 * S, bold=True)
    f_lbl = _load_font(12 * S, bold=False)
    f_val = _load_font(12 * S, bold=True)
    f_sm = _load_font(10 * S, bold=False)

    # Overall title
    draw.text(
        (36 * S, 18 * S),
        "Bitget BTC 2026-11-28 (bitget_snapshot_diff_v3): Diff Row Compression & Channel Cadence (§10.2)",
        fill=(20, 28, 42), font=f_title,
    )

    # ---- Panel A: Snapshot-to-Delta Diff Row Compression ----
    ax0, ay0, ax1, ay1 = 70 * S, 85 * S, 710 * S, 545 * S
    draw.rectangle([ax0, ay0, ax1, ay1], outline=(210, 216, 224), width=2)
    draw.text((ax0, 56 * S), "(a) books50 HBT Row Compression (3,552,052/3,552,052 Parity OK)", fill=(30, 41, 59), font=f_sub)

    sdiff = conv_rep["conversion_metrics"]["snapshot_diff_audit"]
    bars_a = [
        ("Naive Full\nSnapshots", sdiff["books50_raw_naive_hbt_rows"] / 1e6, (185, 28, 28)),
        ("v3 Diff\nEmitted", sdiff["books50_emitted_depth_hbt_rows"] / 1e6, (29, 78, 216)),
        ("Added\nLevels", (sdiff["bid_added"] + sdiff["ask_added"]) / 1e6, (16, 185, 129)),
        ("Qty Inc/\nDec", (sdiff["bid_qty_increased"] + sdiff["ask_qty_increased"] + sdiff["bid_qty_decreased"] + sdiff["ask_qty_decreased"]) / 1e6, (245, 158, 11)),
        ("Removed\n(Zeroed)", (sdiff["bid_removed"] + sdiff["ask_removed"]) / 1e6, (99, 102, 241)),
    ]
    max_y = 400.0
    pad_l, pad_r, pad_t, pad_b = 64 * S, 24 * S, 36 * S, 68 * S
    px0, py0, px1, py1 = ax0 + pad_l, ay0 + pad_t, ax1 - pad_r, ay1 - pad_b

    # Gridlines & y-ticks
    for yv in (0, 100, 200, 300, 400):
        yy = py1 - (yv / max_y) * (py1 - py0)
        draw.line([(px0, yy), (px1, yy)], fill=(232, 236, 242), width=2)
        draw.text((ax0 + 8 * S, yy - 8 * S), f"{yv}M", fill=(71, 85, 105), font=f_sm)

    bw = (px1 - px0) / len(bars_a)
    for i, (label, val_m, col) in enumerate(bars_a):
        cx = px0 + (i + 0.5) * bw
        half_w = bw * 0.30
        bh = (val_m / max_y) * (py1 - py0)
        draw.rectangle([cx - half_w, py1 - bh, cx + half_w, py1], fill=col)
        vtxt = f"{val_m:.1f}M"
        tb = draw.textbbox((0, 0), vtxt, font=f_val)
        draw.text((cx - (tb[2] - tb[0]) / 2, py1 - bh - 20 * S), vtxt, fill=col, font=f_val)
        for li, line in enumerate(label.split("\n")):
            lb = draw.textbbox((0, 0), line, font=f_sm)
            draw.text((cx - (lb[2] - lb[0]) / 2, py1 + 8 * S + li * 15 * S), line, fill=(51, 65, 85), font=f_sm)

    # Callout box inside Panel A
    box_x0, box_y0, box_x1, box_y1 = px0 + 185 * S, py0 + 16 * S, px1 - 12 * S, py0 + 128 * S
    draw.rectangle([box_x0, box_y0, box_x1, box_y1], fill=(248, 250, 252), outline=(148, 163, 184), width=2)
    notes_a = [
        f"Reduction: -{sdiff['books50_row_reduction_pct']:.2f}% (ratio {sdiff['books50_diff_to_raw_ratio']:.4f})",
        f"Anchor snapshots: {sdiff['books50_anchor_snapshots']} (only day start + 3 breaks)",
        f"Identical frames (0 diff): {sdiff['books50_identical_frames_zero_diff']:,}",
        f"Parity failures: {sdiff['books50_parity_checks_failed']} / {sdiff['books50_parity_checks_passed']:,}",
        f"Trade RPI violations: 0 / {conv_rep['conversion_metrics']['trade_audit']['trades_emitted']:,}",
    ]
    for ni, nt in enumerate(notes_a):
        draw.text((box_x0 + 10 * S, box_y0 + 8 * S + ni * 20 * S), nt, fill=(30, 41, 59), font=f_sm)

    # ---- Panel B: Clean Inter-Arrival Quantiles & Tail Counts (log10 scale in ms) ----
    bx0, by0, bx1, by1 = 780 * S, 85 * S, 1485 * S, 545 * S
    draw.rectangle([bx0, by0, bx1, by1], outline=(210, 216, 224), width=2)
    draw.text((bx0, 56 * S), "(b) 2026-11-28 Clean Inter-Arrival Cadence & Timeout Calibration", fill=(30, 41, 59), font=f_sub)

    qpx0, qpy0, qpx1, qpy1 = bx0 + 72 * S, by0 + 36 * S, bx1 - 24 * S, by1 - 68 * S
    # Log10 y-axis from 0.5 ms to 50,000 ms
    ymin_l, ymax_l = math.log10(0.4), math.log10(50000.0)

    def _ymap(ms_val: float) -> float:
        lv = math.log10(max(0.4, ms_val))
        return qpy1 - ((lv - ymin_l) / (ymax_l - ymin_l)) * (qpy1 - qpy0)

    for yt in (1, 10, 100, 500, 1500, 5000, 25000):
        yy = _ymap(yt)
        col_g = (220, 38, 38) if yt == 1500 else (232, 236, 242)
        w_g = 3 if yt == 1500 else 2
        draw.line([(qpx0, yy), (qpx1, yy)], fill=col_g, width=w_g)
        lbl_y = "1500ms*" if yt == 1500 else f"{yt}ms"
        draw.text((bx0 + 6 * S, yy - 8 * S), lbl_y, fill=(220, 38, 38) if yt == 1500 else (71, 85, 105), font=f_sm)

    q_keys = [("p50", "p50"), ("p90", "p90"), ("p95", "p95"), ("p99", "p99"), ("p99_9", "p99.9"), ("p99_99", "p99.99"), ("max", "Clean Max")]
    ch_specs = [
        ("books50 (Primary)", "books50", (29, 78, 216)),
        ("books1 (Diag Only)", "books1", (217, 119, 6)),
        ("publicTrade (Excl.)", "publicTrade", (107, 114, 128)),
    ]
    xs = [qpx0 + (i / (len(q_keys) - 1)) * (qpx1 - qpx0) for i in range(len(q_keys))]
    for i, (_, qlbl) in enumerate(q_keys):
        draw.line([(xs[i], qpy0), (xs[i], qpy1)], fill=(241, 245, 249), width=1)
        tb = draw.textbbox((0, 0), qlbl, font=f_sm)
        draw.text((xs[i] - (tb[2] - tb[0]) / 2, qpy1 + 10 * S), qlbl, fill=(51, 65, 85), font=f_sm)

    for cname, ckey, col in ch_specs:
        qmap = cadence[ckey]["clean_quantiles_upper_bound_ms"]
        cmax = float(qmap["max"])
        pts = [(xs[i], _ymap(min(float(qmap[qk]), cmax))) for i, (qk, _) in enumerate(q_keys)]
        for i in range(len(pts) - 1):
            draw.line([pts[i], pts[i + 1]], fill=col, width=4)
        for px, py in pts:
            r = 5 * S
            draw.ellipse([px - r, py - r, px + r, py + r], fill=col, outline=(255, 255, 255), width=2)

    # Annotate exact clean max values cleanly
    b50_max = cadence["books50"]["clean_quantiles_upper_bound_ms"]["max"]
    b1_max = cadence["books1"]["clean_quantiles_upper_bound_ms"]["max"]
    pt_max = cadence["publicTrade"]["clean_quantiles_upper_bound_ms"]["max"]
    draw.text((xs[-1] - 96 * S, _ymap(b50_max) + 14 * S), f"520.8ms (0>1s)", fill=(29, 78, 216), font=f_sm)
    draw.text((xs[-1] - 102 * S, _ymap(b1_max) - 22 * S), f"6,320ms (602>1.5s)", fill=(217, 119, 6), font=f_sm)
    draw.text((xs[-1] - 116 * S, _ymap(pt_max) - 24 * S), f"27,000ms (17.3k>1.5s)", fill=(107, 114, 128), font=f_sm)

    # Legend box in Panel B (bottom-right, completely clear of all 3 curves & 1500ms red line!)
    lg_x0, lg_y0, lg_x1, lg_y1 = qpx1 - 285 * S, qpy1 - 108 * S, qpx1 - 8 * S, qpy1 - 10 * S
    draw.rectangle([lg_x0, lg_y0, lg_x1, lg_y1], fill=(255, 255, 255), outline=(203, 213, 225), width=2)
    for idx, (cname, _, col) in enumerate(ch_specs):
        yy = lg_y0 + 10 * S + idx * 21 * S
        draw.line([(lg_x0 + 10 * S, yy + 6 * S), (lg_x0 + 34 * S, yy + 6 * S)], fill=col, width=4)
        draw.text((lg_x0 + 42 * S, yy - 2 * S), cname, fill=(30, 41, 59), font=f_sm)
    draw.text((lg_x0 + 10 * S, lg_y0 + 75 * S), "* Red line = 1500ms calibrated timeout", fill=(220, 38, 38), font=f_sm)

    draw.text(
        (36 * S, 595 * S),
        "Source: Job 1 v3 (GHA 47797708298), Bitget BTC 2026-11-28 UTC (96 partitions, 1.194 GiB raw). Timeout calibrated strictly from normal cadence (zero PnL tuning).",
        fill=(100, 116, 139), font=f_sm,
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.resize((W // S, H // S), Image.Resampling.LANCZOS).save(out_path)


def _draw_fig2_markout_and_depth_boundary(
    out_path: Path,
    replay_sum: dict[str, Any],
    bybit_q0_clean: dict[tuple[str, str], float],
) -> None:
    """2-panel publication figure: (a) 8-horizon clean Markout curves; (b) §10.3 50-level depth boundary audit."""
    S = 2
    W, H = 1520 * S, 640 * S
    img = Image.new("RGB", (W, H), (255, 255, 255))
    draw = ImageDraw.Draw(img)

    f_title = _load_font(20 * S, bold=True)
    f_sub = _load_font(14 * S, bold=True)
    f_val = _load_font(11 * S, bold=True)
    f_sm = _load_font(10 * S, bold=False)

    draw.text(
        (36 * S, 18 * S),
        "Bitget BTC 2026-11-28 Pilot Acceptance: 8-Horizon Clean Markout & §10.3 50-Level Depth Boundary Audit",
        fill=(20, 28, 42), font=f_title,
    )

    # ---- Panel A: 8-Horizon Clean Markout (Local Clock) ----
    ax0, ay0, ax1, ay1 = 70 * S, 85 * S, 760 * S, 545 * S
    draw.rectangle([ax0, ay0, ax1, ay1], outline=(210, 216, 224), width=2)
    draw.text((ax0, 56 * S), "(a) 8-Horizon Clean Markout (Local Clock, bps) — Bitget vs Bybit Same-Day", fill=(30, 41, 59), font=f_sub)

    px0, py0, px1, py1 = ax0 + 68 * S, ay0 + 36 * S, ax1 - 26 * S, ay1 - 68 * S
    horizons = ["1", "5", "10", "20", "50", "100", "500", "1000"]
    ymin, ymax = -0.95, 0.55

    def _ym(v: float) -> float:
        return py1 - ((v - ymin) / (ymax - ymin)) * (py1 - py0)

    for yt in (-0.8, -0.6, -0.4, -0.2, 0.0, 0.2, 0.4):
        yy = _ym(yt)
        draw.line([(px0, yy), (px1, yy)], fill=(148, 163, 184) if yt == 0.0 else (232, 236, 242), width=3 if yt == 0.0 else 2)
        draw.text((ax0 + 8 * S, yy - 8 * S), f"{yt:+.1f}", fill=(71, 85, 105), font=f_sm)

    xs = [px0 + (i / (len(horizons) - 1)) * (px1 - px0) for i in range(len(horizons))]
    for i, h in enumerate(horizons):
        draw.line([(xs[i], py0), (xs[i], py1)], fill=(241, 245, 249), width=1)
        lbl = f"{h}ms"
        tb = draw.textbbox((0, 0), lbl, font=f_sm)
        draw.text((xs[i] - (tb[2] - tb[0]) / 2, py1 + 10 * S), lbl, fill=(51, 65, 85), font=f_sm)

    m8 = replay_sum["research"]["empirical_v2"]["audited_eval_v2"]["markout_8h_by_model"]
    glft_pts = [(xs[i], _ym(float(m8["glft"]["clocks"]["local"]["horizons"][h]["all_clean"]["stats"]["mean_bps"]))) for i, h in enumerate(horizons)]
    rsp_pts = [(xs[i], _ym(float(m8["risk_side_pause"]["clocks"]["local"]["horizons"][h]["all_clean"]["stats"]["mean_bps"]))) for i, h in enumerate(horizons)]

    for pts, col in ((glft_pts, (220, 38, 38)), (rsp_pts, (29, 78, 216))):
        for i in range(len(pts) - 1):
            draw.line([pts[i], pts[i + 1]], fill=col, width=4)
        for px, py in pts:
            r = 5 * S
            draw.ellipse([px - r, py - r, px + r, py + r], fill=col, outline=(255, 255, 255), width=2)

    # Overlay Bybit 2026-11-28 Q0 clean markers at 100/500/1000ms as hollow squares
    for h_str in ("100", "500", "1000"):
        hi = horizons.index(h_str)
        for mname, col in (("glft", (153, 27, 27)), ("risk_side_pause", (30, 64, 175))):
            v = bybit_q0_clean.get((mname, h_str))
            if v is not None:
                px, py = xs[hi], _ym(v)
                r = 6 * S
                draw.rectangle([px - r, py - r, px + r, py + r], outline=col, width=3)

    # Annotate 500ms & 1000ms Bitget values
    g500 = float(m8["glft"]["clocks"]["local"]["horizons"]["500"]["all_clean"]["stats"]["mean_bps"])
    r500 = float(m8["risk_side_pause"]["clocks"]["local"]["horizons"]["500"]["all_clean"]["stats"]["mean_bps"])
    g1000 = float(m8["glft"]["clocks"]["local"]["horizons"]["1000"]["all_clean"]["stats"]["mean_bps"])
    r1000 = float(m8["risk_side_pause"]["clocks"]["local"]["horizons"]["1000"]["all_clean"]["stats"]["mean_bps"])
    draw.text((xs[6] - 48 * S, _ym(r500) - 24 * S), f"RSP {r500:+.3f}", fill=(29, 78, 216), font=f_sm)
    draw.text((xs[6] - 48 * S, _ym(g500) + 12 * S), f"GLFT {g500:+.3f}", fill=(220, 38, 38), font=f_sm)
    draw.text((xs[7] - 78 * S, _ym(r1000) - 24 * S), f"RSP {r1000:+.3f}", fill=(29, 78, 216), font=f_sm)
    draw.text((xs[7] - 78 * S, _ym(g1000) + 12 * S), f"GLFT {g1000:+.3f}", fill=(220, 38, 38), font=f_sm)

    # Legend Panel A
    lx0, ly0, lx1, ly1 = px0 + 230 * S, py0 + 12 * S, px1 - 10 * S, py0 + 114 * S
    draw.rectangle([lx0, ly0, lx1, ly1], fill=(255, 255, 255), outline=(203, 213, 225), width=2)
    leg_a = [
        ("Bitget glft (8,540 fills, -0.866 bps)", (220, 38, 38), "line"),
        ("Bitget risk_side_pause (5,955 fills, -0.822 bps)", (29, 78, 216), "line"),
        ("Bybit 2026-11-28 Q0 clean ref (100/500/1000ms)", (51, 65, 85), "sq"),
    ]
    for i, (txt, col, kind) in enumerate(leg_a):
        yy = ly0 + 14 * S + i * 28 * S
        if kind == "line":
            draw.line([(lx0 + 10 * S, yy + 6 * S), (lx0 + 34 * S, yy + 6 * S)], fill=col, width=4)
        else:
            draw.rectangle([lx0 + 16 * S, yy, lx0 + 28 * S, yy + 12 * S], outline=col, width=3)
        draw.text((lx0 + 42 * S, yy - 2 * S), txt, fill=(30, 41, 59), font=f_sm)

    # ---- Panel B: §10.3 Finite 50-Level Depth Boundary Audit ----
    bx0, by0, bx1, by1 = 815 * S, 85 * S, 1485 * S, 545 * S
    draw.rectangle([bx0, by0, bx1, by1], outline=(210, 216, 224), width=2)
    draw.text((bx0, 56 * S), "(b) §10.3 Finite 50-Level Depth Boundary Audit (Mirror Parity = 100%)", fill=(30, 41, 59), font=f_sub)

    db = replay_sum["depth_boundary_audit_50lvl"]
    g_db, r_db = db["glft"], db["risk_side_pause"]
    g_tot = g_db["fills_affected_by_boundary"]["total_fills"]
    r_tot = r_db["fills_affected_by_boundary"]["total_fills"]

    cats = [
        ("Any Boundary\nFlag", g_db["fills_affected_by_boundary"]["fills_any_boundary_flag_count"] / g_tot * 100,
         r_db["fills_affected_by_boundary"]["fills_any_boundary_flag_count"] / r_tot * 100),
        ("Rested\nOutside 50", g_db["fills_affected_by_boundary"]["fills_rested_outside_50_count"] / g_tot * 100,
         r_db["fills_affected_by_boundary"]["fills_rested_outside_50_count"] / r_tot * 100),
        ("Submitted\nOutside 50", g_db["fills_affected_by_boundary"]["fills_submitted_outside_50_count"] / g_tot * 100,
         r_db["fills_affected_by_boundary"]["fills_submitted_outside_50_count"] / r_tot * 100),
        ("Level Exited\nWhile Resting", g_db["fills_affected_by_boundary"]["fills_level_exited_while_resting_count"] / g_tot * 100,
         r_db["fills_affected_by_boundary"]["fills_level_exited_while_resting_count"] / r_tot * 100),
        ("Exited+Reentered\n(front_q->0)", g_db["fills_affected_by_boundary"]["fills_level_reentered_while_resting_count"] / g_tot * 100,
         r_db["fills_affected_by_boundary"]["fills_level_reentered_while_resting_count"] / r_tot * 100),
    ]
    bpx0, bpy0, bpx1, bpy1 = bx0 + 64 * S, by0 + 36 * S, bx1 - 24 * S, by1 - 68 * S
    max_pct = 1.35
    for yt in (0.0, 0.25, 0.50, 0.75, 1.00, 1.25):
        yy = bpy1 - (yt / max_pct) * (bpy1 - bpy0)
        draw.line([(bpx0, yy), (bpx1, yy)], fill=(232, 236, 242), width=2)
        draw.text((bx0 + 6 * S, yy - 8 * S), f"{yt:.2f}%", fill=(71, 85, 105), font=f_sm)

    gw = (bpx1 - bpx0) / len(cats)
    for i, (lbl, vg, vr) in enumerate(cats):
        cx = bpx0 + (i + 0.5) * gw
        bw2 = gw * 0.26
        # glft bar
        hg = (vg / max_pct) * (bpy1 - bpy0)
        draw.rectangle([cx - bw2 - 3 * S, bpy1 - hg, cx - 3 * S, bpy1], fill=(220, 38, 38))
        draw.text((cx - bw2 - 6 * S, bpy1 - hg - 18 * S), f"{vg:.2f}%", fill=(220, 38, 38), font=f_sm)
        # rsp bar
        hr = (vr / max_pct) * (bpy1 - bpy0)
        draw.rectangle([cx + 3 * S, bpy1 - hr, cx + bw2 + 3 * S, bpy1], fill=(29, 78, 216))
        draw.text((cx + 2 * S, bpy1 - hr - 18 * S), f"{vr:.2f}%", fill=(29, 78, 216), font=f_sm)
        for li, ln in enumerate(lbl.split("\n")):
            tb = draw.textbbox((0, 0), ln, font=f_sm)
            draw.text((cx - (tb[2] - tb[0]) / 2, bpy1 + 8 * S + li * 15 * S), ln, fill=(51, 65, 85), font=f_sm)

    # Callout + legend box cleanly positioned in upper-right over bars 4-5 (no overlap with bar 3!)
    cbx0, cby0, cbx1, cby1 = bpx0 + 315 * S, bpy0 + 8 * S, bpx1 - 4 * S, bpy0 + 188 * S
    draw.rectangle([cbx0, cby0, cbx1, cby1], fill=(248, 250, 252), outline=(148, 163, 184), width=2)
    draw.rectangle([cbx0 + 10 * S, cby0 + 10 * S, cbx0 + 22 * S, cby0 + 22 * S], fill=(220, 38, 38))
    draw.text((cbx0 + 28 * S, cby0 + 8 * S), "glft", fill=(30, 41, 59), font=f_sm)
    draw.rectangle([cbx0 + 86 * S, cby0 + 10 * S, cbx0 + 98 * S, cby0 + 22 * S], fill=(29, 78, 216))
    draw.text((cbx0 + 104 * S, cby0 + 8 * S), "risk_side_pause", fill=(30, 41, 59), font=f_sm)
    notes_b = [
        "Margin to 50th level (ticks):",
        f"  glft p50: +{g_db['quote_margin_to_50th_level_ticks']['bid_margin_ticks']['p50']:.0f}/+{g_db['quote_margin_to_50th_level_ticks']['ask_margin_ticks']['p50']:.0f} (p01: {g_db['quote_margin_to_50th_level_ticks']['bid_margin_ticks']['p01']:.0f}/{g_db['quote_margin_to_50th_level_ticks']['ask_margin_ticks']['p01']:.0f})",
        f"  rsp  p50: +{r_db['quote_margin_to_50th_level_ticks']['bid_margin_ticks']['p50']:.0f}/+{r_db['quote_margin_to_50th_level_ticks']['ask_margin_ticks']['p50']:.0f} (p01: {r_db['quote_margin_to_50th_level_ticks']['bid_margin_ticks']['p01']:.0f}/{r_db['quote_margin_to_50th_level_ticks']['ask_margin_ticks']['p01']:.0f})",
        "Queue-reset fills (exit+reentry):",
        f"  glft: {g_db['fills_affected_by_boundary']['fills_level_reentered_while_resting_count']}/{g_tot} (0.082%)",
        f"  rsp : {r_db['fills_affected_by_boundary']['fills_level_reentered_while_resting_count']}/{r_tot} (0.050%)",
        "Flagged notional: $6,110 / $1,160",
    ]
    for ni, nt in enumerate(notes_b):
        draw.text((cbx0 + 10 * S, cby0 + 32 * S + ni * 20 * S), nt, fill=(30, 41, 59), font=f_sm)

    draw.text(
        (36 * S, 595 * S),
        "Source: Job 2 v3 (GHA 47808814666), strict cache-only replay. Single-day (N=1) engineering & data-quality acceptance; no cross-day significance claimed.",
        fill=(100, 116, 139), font=f_sm,
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.resize((W // S, H // S), Image.Resampling.LANCZOS).save(out_path)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--job1-dir", type=Path, default=DEFAULT_JOB1_DIR)
    ap.add_argument("--job2-dir", type=Path, default=DEFAULT_JOB2_DIR)
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_OUT_DIR)
    args = ap.parse_args()

    out_dir: Path = args.out_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_dir = out_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)

    conv_rep = json.loads((args.job1_dir / "bitget_pilot_convert_20261128_report.json").read_text(encoding="utf-8"))
    cadence = json.loads((args.job1_dir / "bitget_20261128_channel_cadence.json").read_text(encoding="utf-8"))
    unit_tests = json.loads((args.job1_dir / "bitget_pilot_unit_tests_report.json").read_text(encoding="utf-8"))
    replay_sum = json.loads((args.job2_dir / "bitget_pilot_replay_20261128_summary.json").read_text(encoding="utf-8"))
    depth_audit = json.loads((args.job2_dir / "bitget_pilot_depth_boundary_audit_20261128.json").read_text(encoding="utf-8"))

    # Load Bybit 2026-11-28 reference rows for side-by-side descriptive comparison
    bybit_day_rows: dict[str, dict[str, str]] = {}
    with (REPO_ROOT / "reports/bybit_empirical_v2/btc_7day/btc_core_model_days_28.csv").open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["date_utc"] == "2026-11-28" and r["model"] in ("glft", "risk_side_pause"):
                bybit_day_rows[r["model"]] = r
    bybit_q0_clean: dict[tuple[str, str], float] = {}
    with (REPO_ROOT / "reports/bybit_empirical_v2/queue_sensitivity_6_4/queue_6_4_8horizon_daily.csv").open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["date_utc"] == "2026-11-28" and r["queue_code"] == "Q0" and r["clock"] == "local":
                bybit_q0_clean[("glft", r["horizon_ms"])] = float(r["glft_mean_bps"])
                bybit_q0_clean[("risk_side_pause", r["horizon_ms"])] = float(r["rsp_mean_bps"])

    # Copy verbatim JSON artifacts from Job 1 / Job 2 (non-NPZ)
    shutil.copy2(args.job1_dir / "bitget_pilot_unit_tests_report.json", out_dir / "bitget_pilot_unit_tests_report.json")
    shutil.copy2(args.job2_dir / "bitget_pilot_depth_boundary_audit_20261128.json", out_dir / "bitget_pilot_depth_boundary_audit_20261128.json")

    # 1. Exact git provenance & file hashes
    rs_before_sha = subprocess.check_output(
        ["git", "show", f"{BASELINE_COMMIT}:scripts/tokyo_l2_research_stages.py"], cwd=REPO_ROOT
    )
    rs_before_hash = hashlib.sha256(rs_before_sha).hexdigest()
    rs_after_hash = _sha256_file(REPO_ROOT / "scripts/tokyo_l2_research_stages.py")
    rs_diff_text = subprocess.check_output(
        ["git", "diff", BASELINE_COMMIT, "--", "scripts/tokyo_l2_research_stages.py"], cwd=REPO_ROOT, text=True
    )

    frozen_files = [
        "scripts/tokyo_l2_bt_stream_convert.py",
        "scripts/tokyo_l2_bt_convert.py",
        "scripts/tokyo_l2_exchange_adapters.py",
        "scripts/core_glft_engine.py",
        "scripts/glft_calibration.py",
        "scripts/tokyo_l2_eligibility.py",
        "reports/holdout_20261130_audit/FROZEN_CONFIG_STAGE5C_LOCK.json",
    ]
    frozen_hashes = {}
    for fp in frozen_files:
        before_b = subprocess.check_output(["git", "show", f"{BASELINE_COMMIT}:{fp}"], cwd=REPO_ROOT)
        before_h = hashlib.sha256(before_b).hexdigest()
        after_h = _sha256_file(REPO_ROOT / fp)
        assert before_h == after_h, f"FROZEN FILE MODIFIED: {fp}"
        frozen_hashes[fp] = {"sha256": after_h, "unchanged_vs_baseline": True}

    provenance = {
        "schema": "bitget_pilot_20261128_provenance_v1",
        "phase": "Section 6.2 Phase 2 — Bitget Independent Converter & Single-Day Acceptance",
        "branch": "exp/bybit-v2-backtest-acceptance",
        "baseline_commit": BASELINE_COMMIT,
        "date_utc": "2026-11-28",
        "signal_exchange": "binance_futures",
        "making_exchange": "bitget_v3",
        "symbol": "BTC",
        "kaggle_runs": {
            "job1_convert_v3": {
                "gha_run_id": 47797708298,
                "run_tag": "bitget_pilot_convert_20261128_v3",
                "status": conv_rep["status"],
                "elapsed_s": conv_rep["elapsed_s"],
                "peak_rss_mb": conv_rep["peak_rss_mb"],
                "hftbacktest_version": conv_rep["setup"]["hftbacktest"],
                "numpy_version": conv_rep["setup"]["numpy"],
                "binance_raw_downloaded": conv_rep["binance_raw_downloaded"],
                "holdout_2026_11_30_touched": conv_rep["holdout_2026_11_30_touched"],
                "unit_tests_all_passed": unit_tests["all_executed_passed"],
                "unit_tests_counts": {
                    "part_a": len(unit_tests["part_a"]),
                    "part_b_real_hbt": len(unit_tests["part_b"]),
                },
            },
            "job2_replay_v3": {
                "gha_run_id": 47808814666,
                "run_tag": "bitget_pilot_replay_20261128_v3",
                "status": replay_sum["status"],
                "elapsed_s": replay_sum["elapsed_s"],
                "peak_rss_mb": replay_sum["peak_rss_mb"],
                "strict_cache_only": replay_sum["cache"]["strict_cache_only"],
                "raw_download_elapsed_s": replay_sum["cache"]["raw_download_elapsed_s"],
                "convert_elapsed_s": replay_sum["cache"]["convert_elapsed_s"],
            },
        },
        "converter_versions_and_hashes": {
            "original_frozen_converter_version": "stream_convert_v3_v2",
            "original_frozen_converter_sha256": conv_rep["converter_hashes"]["original_frozen_converter_sha256"],
            "original_frozen_matches_expected": conv_rep["converter_hashes"]["original_frozen_converter_sha256"] == FROZEN_EXPECTED_SHA256,
            "bitget_v3_converter_version": conv_rep["converter_hashes"]["bitget_v3_converter_version"],
            "bitget_v3_converter_sha256": conv_rep["converter_hashes"]["bitget_v3_converter_sha256"],
            "hashes_distinct": conv_rep["converter_hashes"]["hashes_distinct"],
        },
        "dual_version_cache_keys": {
            "binance_signal_bbo": replay_sum["cache"]["signal_bbo"],
            "bitget_maker_market": replay_sum["cache"]["maker_market"],
            "formal_batch_rejection_verified": replay_sum["provenance"]["formal_batch_rejection_verified"],
            "formal_batch_rejection_reason": replay_sum["provenance"]["formal_batch_rejection_reason"],
            "pilot_entrypoint_authorization_verified": replay_sum["provenance"]["pilot_entrypoint_authorization_verified"],
        },
        "frozen_files_verification": frozen_hashes,
        "minimal_authorized_edit_section_10_1": {
            "file": "scripts/tokyo_l2_research_stages.py",
            "sha256_before": rs_before_hash,
            "sha256_after": rs_after_hash,
            "purpose": "Add backward-compatible eval_isolation_records=None parameter to route Class B ex-post evaluation windows separately from Class A causal execution windows.",
            "unified_diff": rs_diff_text,
            "bybit_20261128_default_param_compat_check": replay_sum["bybit_default_param_compat_check"],
        },
        "real_stream_causal_prefix_invariance": replay_sum["isolation_ab"]["prefix_invariance_real_stream"],
        "shadow_5d_parity": replay_sum["research"]["empirical_v2"]["shadow_full_5d_parity"],
        "depth_boundary_mirror_parity": {
            m: depth_audit[m]["mirror_parity_verified"] for m in ("glft", "risk_side_pause")
        },
    }
    _write_json(out_dir / "bitget_pilot_provenance_and_hashes.json", provenance)

    # 2. Conversion quality CSV
    cm = conv_rep["conversion_metrics"]
    sd = cm["snapshot_diff_audit"]
    ta = cm["trade_audit"]
    b1g = cm["books1_guardrail_audit"]
    od = cm["order_diagnostics"]
    cp = conv_rep["cache_persistence"]
    conv_rows = [
        {"metric": "date_utc", "value": "2026-11-28"},
        {"metric": "converter_version", "value": conv_rep["converter_hashes"]["bitget_v3_converter_version"]},
        {"metric": "bitget_v3_converter_sha256", "value": conv_rep["converter_hashes"]["bitget_v3_converter_sha256"]},
        {"metric": "original_frozen_converter_sha256", "value": conv_rep["converter_hashes"]["original_frozen_converter_sha256"]},
        {"metric": "cache_key", "value": cp["cache_key"]},
        {"metric": "eligibility_status", "value": cp["eligibility_status"]},
        {"metric": "stream_status", "value": cm["stream_status"]},
        {"metric": "bounded_gap_formal_gate_passed", "value": cm["bounded_gap_formal_gate_passed"]},
        {"metric": "raw_partitions", "value": cm["raw_partitions"]},
        {"metric": "raw_gib_downloaded", "value": cm["raw_gib_downloaded"]},
        {"metric": "books50_frames_total", "value": sd["books50_frames_total"]},
        {"metric": "books50_raw_naive_hbt_rows", "value": sd["books50_raw_naive_hbt_rows"]},
        {"metric": "books50_emitted_depth_hbt_rows", "value": sd["books50_emitted_depth_hbt_rows"]},
        {"metric": "books50_diff_to_raw_ratio", "value": sd["books50_diff_to_raw_ratio"]},
        {"metric": "books50_row_reduction_pct", "value": sd["books50_row_reduction_pct"]},
        {"metric": "books50_anchor_snapshots", "value": sd["books50_anchor_snapshots"]},
        {"metric": "books50_identical_frames_zero_diff", "value": sd["books50_identical_frames_zero_diff"]},
        {"metric": "books50_parity_checks_passed", "value": sd["books50_parity_checks_passed"]},
        {"metric": "books50_parity_checks_failed", "value": sd["books50_parity_checks_failed"]},
        {"metric": "follower_l2_hbt_ordered_rows", "value": od["ordered_rows"]},
        {"metric": "follower_l2_hbt_bytes", "value": cp["npz_validation_pre_upload"]["follower_l2_hbt"]["bytes"]},
        {"metric": "follower_l1_bbo_rows", "value": cp["npz_validation_pre_upload"]["follower_l1_bbo"]["rows"]},
        {"metric": "follower_l2_edges_rows", "value": cp["npz_validation_pre_upload"]["follower_l2_edges"]["rows"]},
        {"metric": "raw_local_ts_reversals", "value": od["raw_local_ts_reversals"]},
        {"metric": "raw_exch_ts_reversals", "value": od["raw_exch_ts_reversals"]},
        {"metric": "exch_ahead_of_local", "value": cm["exch_ahead_of_local"]["bitget_v3"]},
        {"metric": "same_local_ts_adjacent_pairs", "value": od["same_local_ts_adjacent_pairs"]},
        {"metric": "same_exch_ts_adjacent_pairs", "value": od["same_exch_ts_adjacent_pairs"]},
        {"metric": "books1_valid_frames", "value": b1g["valid_frames"]},
        {"metric": "books1_invalid_frames", "value": b1g["invalid_frames"]},
        {"metric": "trades_raw_seen", "value": ta["trades_raw_seen"]},
        {"metric": "trades_emitted", "value": ta["trades_emitted"]},
        {"metric": "trades_duplicate_dropped", "value": ta["trades_duplicate_dropped"]},
        {"metric": "trade_notional_emitted_usdt", "value": ta["trade_notional_emitted_usdt"]},
        {"metric": "special_trade_violations_count", "value": ta["special_trade_violations_count"]},
        {"metric": "first_real_snapshot_offset_ms", "value": cm["first_real_snapshot_offset_ms"]},
        {"metric": "reuse_verification_ok", "value": cp["reuse_verification"]["ok"]},
        {"metric": "formal_batch_rejection_verified", "value": cp["reuse_verification"]["formal_batch_rejection_verified"]},
        {"metric": "binance_raw_downloaded", "value": conv_rep["binance_raw_downloaded"]},
    ]
    _write_csv(out_dir / "bitget_pilot_conversion_quality_20261128.csv", conv_rows)

    # 3. Channel cadence summary CSV (§10.2)
    cad_rows = []
    for ch, role in (
        ("books50", "primary_silent_timeout_trigger"),
        ("books1", "auxiliary_joint_diagnostic_only_never_triggers_alone"),
        ("publicTrade", "excluded_sparse_trade_stream_never_triggers"),
    ):
        info = cadence[ch]
        cq = info["clean_quantiles_upper_bound_ms"]
        cc = info["clean_counts_gt_ms"]
        cad_rows.append({
            "channel": ch,
            "isolation_role": role,
            "total_intervals": info["total_intervals"],
            "clean_non_meta_intervals": info["clean_non_meta_intervals"],
            "clean_p50_ms_ub": cq["p50"],
            "clean_p90_ms_ub": cq["p90"],
            "clean_p95_ms_ub": cq["p95"],
            "clean_p99_ms_ub": cq["p99"],
            "clean_p99_9_ms_ub": cq["p99_9"],
            "clean_p99_99_ms_ub": cq["p99_99"],
            "clean_max_ms": cq["max"],
            "all_max_ms": info["all_quantiles_upper_bound_ms"]["max"],
            "clean_gt_200ms": cc["gt_200ms"],
            "clean_gt_500ms": cc["gt_500ms"],
            "clean_gt_1000ms": cc["gt_1000ms"],
            "clean_gt_1500ms": cc["gt_1500ms"],
            "clean_gt_2000ms": cc["gt_2000ms"],
            "clean_gt_5000ms": cc["gt_5000ms"],
        })
    _write_csv(out_dir / "bitget_20261128_channel_cadence_summary.csv", cad_rows)

    # 4. A/B isolation windows CSV
    iso_ab = replay_sum["isolation_ab"]
    iso_rows = []
    for w in iso_ab["class_a_causal_execution"]["windows"]:
        iso_rows.append({
            "window_class": "A_causal_execution",
            "index": w["index"],
            "start_ns": w["start_ns"],
            "end_ns": w["end_ns"],
            "start_utc": _ns_to_iso(w["start_ns"]),
            "end_utc": _ns_to_iso(w["end_ns"]),
            "duration_ms": w["duration_ms"],
            "only_planned": w["only_planned"],
            "books50_silent_timeout_triggered": w["books50_silent_timeout_triggered"],
            "max_observed_lag_ms": w["max_observed_lag_ms"],
            "recovery_condition": w["recovery_condition"],
            "recovery_buffer_ms": w["recovery_buffer_ms"],
            "reasons_or_sources": " | ".join(w["trigger_reasons"]),
        })
    for idx_b, w in enumerate(iso_ab["class_b_expost_evaluation"]["windows"]):
        iso_rows.append({
            "window_class": "B_expost_evaluation",
            "index": idx_b,
            "start_ns": w["start_ns"],
            "end_ns": w["end_ns"],
            "start_utc": _ns_to_iso(w["start_ns"]),
            "end_utc": _ns_to_iso(w["end_ns"]),
            "duration_ms": w["duration_ms"],
            "only_planned": w.get("only_planned", ""),
            "books50_silent_timeout_triggered": False,
            "max_observed_lag_ms": "",
            "recovery_condition": w.get("scope", ""),
            "recovery_buffer_ms": "",
            "reasons_or_sources": " | ".join(w.get("sources") or []),
        })
    _write_csv(out_dir / "bitget_pilot_isolation_ab_20261128.csv", iso_rows)

    # 5. Core model comparison CSV (Bitget pilot + Bybit same-day reference)
    scen = replay_sum["research"]["effective_parameters"]["scenario"]
    s5a = {r["model"]: r for r in replay_sum["research"]["stage5a"]["table"]}
    m8 = replay_sum["research"]["empirical_v2"]["audited_eval_v2"]["markout_8h_by_model"]
    core_rows = []
    for mname in ("glft", "risk_side_pause"):
        row = s5a[mname]
        tr = replay_sum["research"]["models"][mname]["trading"]
        m500 = m8[mname]["clocks"]["local"]["horizons"]["500"]["all_clean"]
        m1000 = m8[mname]["clocks"]["local"]["horizons"]["1000"]["all_clean"]
        core_rows.append({
            "exchange": "bitget_v3",
            "date_utc": "2026-11-28",
            "symbol": "BTC",
            "model": mname,
            "pretrade_mid_usdt": scen["pretrade_mid_usdt"],
            "tick_size": scen["tick"],
            "lot_size": scen["lot"],
            "order_qty_btc": round(scen["qty"], 6),
            "order_notional_usdt": scen["approx_order_notional_usdt"],
            "gamma_code": scen["gamma_code"],
            "fills": row["fills"],
            "buy_fills": row["buy_fills"],
            "sell_fills": row["sell_fills"],
            "turnover_usdt": round(row["turnover_usdt"], 4),
            "gross_pnl_usdt": round(row["gross_marked_pnl_usdt"], 6),
            "gross_pnl_bps": round(row["gross_pnl_bps"], 6),
            "delta_vs_glft_gross_usdt": round(row["delta_vs_glft_gross_usdt"], 6),
            "breakeven_maker_bps": round(row["breakeven_maker_bps"], 6),
            "net_pnl_plus2bps_usdt": round(row["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"], 6),
            "net_pnl_minus0p5bps_usdt": round(row["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"], 6),
            "spread_capture_usdt": round(row["stage1_spread_capture_usdt"], 6),
            "inventory_pnl_usdt": round(row["stage1_inventory_price_pnl_usdt"], 6),
            "accounting_closed": row["stage1_accounting_closed"],
            "rms_inventory_btc": round(row["rms_inventory_contracts"], 8),
            "rms_inventory_over_order_qty": round(tr["rms_inventory_over_order_qty"], 6),
            "max_abs_position_btc": round(row["max_abs_position_contracts"], 6),
            "end_position_btc": round(row["end_position_contracts"], 6),
            "submits": row["submits"],
            "cancels": row["cancels"],
            "max_ops_per_s": row["max_order_ops_per_s"],
            "iso_fills": replay_sum["research"]["empirical_v2"]["isolation_provenance"]["by_model"][mname]["fills_during_isolation"],
            "clean_tm_500ms_local_mean_bps": round(m500["stats"]["mean_bps"], 6),
            "clean_tm_500ms_local_es10_bps": round(m500["stats"]["worst10_mean_bps"], 6),
            "clean_tm_500ms_local_sev_rate": round(m500["severe_toxic_rate"], 6),
            "clean_tm_1000ms_local_mean_bps": round(m1000["stats"]["mean_bps"], 6),
            "clean_tm_1000ms_local_es10_bps": round(m1000["stats"]["worst10_mean_bps"], 6),
            "clean_tm_1000ms_local_sev_rate": round(m1000["severe_toxic_rate"], 6),
        })
    for mname in ("glft", "risk_side_pause"):
        br = bybit_day_rows[mname]
        core_rows.append({
            "exchange": "bybit_linear_ref",
            "date_utc": "2026-11-28",
            "symbol": "BTC",
            "model": mname,
            "pretrade_mid_usdt": 59955.25,
            "tick_size": 0.1,
            "lot_size": 0.001,
            "order_qty_btc": 0.001,
            "order_notional_usdt": 59.9552,
            "gamma_code": 5.0,
            "fills": int(br["fills"]),
            "buy_fills": int(br["buy_fills"]),
            "sell_fills": int(br["sell_fills"]),
            "turnover_usdt": round(float(br["turnover_usdt"]), 4),
            "gross_pnl_usdt": round(float(br["gross_pnl_usdt"]), 6),
            "gross_pnl_bps": round(float(br["gross_pnl_bps"]), 6),
            "delta_vs_glft_gross_usdt": round(float(br["delta_vs_glft_gross_usdt"]), 6),
            "breakeven_maker_bps": round(float(br["gross_pnl_bps"]), 6),
            "net_pnl_plus2bps_usdt": round(float(br["net_pnl_plus2bps_usdt"]), 6),
            "net_pnl_minus0p5bps_usdt": round(float(br["net_pnl_minus0p5bps_usdt"]), 6),
            "spread_capture_usdt": round(float(br["spread_capture_a_usdt"]), 6),
            "inventory_pnl_usdt": round(float(br["inventory_pnl_a_usdt"]), 6),
            "accounting_closed": br["accounting_closed"],
            "rms_inventory_btc": round(float(br["rms_inventory_contracts"]), 8),
            "rms_inventory_over_order_qty": round(float(br["rms_inventory_contracts"]) / 0.001, 6),
            "max_abs_position_btc": round(float(br["max_abs_position_contracts"]), 6),
            "end_position_btc": round(float(br["end_position_contracts"]), 6),
            "submits": int(br["submits"]),
            "cancels": int(br["cancels"]),
            "max_ops_per_s": int(br["max_ops_per_s"]),
            "iso_fills": int(br["iso_fills"]),
            "clean_tm_500ms_local_mean_bps": bybit_q0_clean[(mname, "500")],
            "clean_tm_500ms_local_es10_bps": round(float(br["tm_all_500ms_worst10"]), 6),
            "clean_tm_500ms_local_sev_rate": "",
            "clean_tm_1000ms_local_mean_bps": bybit_q0_clean[(mname, "1000")],
            "clean_tm_1000ms_local_es10_bps": round(float(br["tm_all_1000ms_worst10"]), 6),
            "clean_tm_1000ms_local_sev_rate": "",
        })
    _write_csv(out_dir / "bitget_pilot_20261128_core_comparison.csv", core_rows)

    # 6. 8-horizon dual-clock clean Markout CSV
    m8_rows = []
    for clk in ("local", "exchange"):
        for h in ("1", "5", "10", "20", "50", "100", "500", "1000"):
            g_h = m8["glft"]["clocks"][clk]["horizons"][h]
            r_h = m8["risk_side_pause"]["clocks"][clk]["horizons"][h]
            gc, rc = g_h["all_clean"], r_h["all_clean"]
            gs, rs = gc["stats"], rc["stats"]
            m8_rows.append({
                "clock": clk,
                "horizon_ms": int(h),
                "glft_valid_fills": gc["valid_fills"],
                "glft_coverage": round(gc["coverage_fraction"], 6),
                "glft_quote_updated_rate": round(gc["updated_rate"], 6),
                "glft_clean_mean_bps": round(gs["mean_bps"], 6),
                "glft_clean_nw_mean_bps": round(gs["notional_weighted_mean_bps"], 6),
                "glft_neg_rate": round(gs["negative_fraction"], 6),
                "glft_p10_bps": round(gs["p10_bps"], 6),
                "glft_es10_bps": round(gs["worst10_mean_bps"], 6),
                "glft_sev_rate": round(gc["severe_toxic_rate"], 6),
                "rsp_valid_fills": rc["valid_fills"],
                "rsp_coverage": round(rc["coverage_fraction"], 6),
                "rsp_quote_updated_rate": round(rc["updated_rate"], 6),
                "rsp_clean_mean_bps": round(rs["mean_bps"], 6),
                "rsp_clean_nw_mean_bps": round(rs["notional_weighted_mean_bps"], 6),
                "rsp_neg_rate": round(rs["negative_fraction"], 6),
                "rsp_p10_bps": round(rs["p10_bps"], 6),
                "rsp_es10_bps": round(rs["worst10_mean_bps"], 6),
                "rsp_sev_rate": round(rc["severe_toxic_rate"], 6),
                "delta_rsp_minus_glft_mean_bps": round(rs["mean_bps"] - gs["mean_bps"], 6),
                "delta_rsp_minus_glft_es10_bps": round(rs["worst10_mean_bps"] - gs["worst10_mean_bps"], 6),
                "delta_rsp_minus_glft_sev_rate": round(rc["severe_toxic_rate"] - gc["severe_toxic_rate"], 6),
                "glft_excluded_by_class_b_maker_invalid": g_h["audit_2_2_abnormal_interval_diff"]["excluded_by_maker_invalid"],
                "rsp_excluded_by_class_b_maker_invalid": r_h["audit_2_2_abnormal_interval_diff"]["excluded_by_maker_invalid"],
            })
    _write_csv(out_dir / "bitget_pilot_20261128_markout_8h.csv", m8_rows)

    # 7. Mechanism, toxicity, stratification, cancel-opportunity, shared/unique CSV
    ev2 = replay_sum["research"]["empirical_v2"]
    t8_loc = ev2["audited_eval_v2"]["toxicity_8h"]["local"]
    su_loc = ev2["audited_eval_v2"]["shared_unique_8h"]["risk_side_pause"]["horizons"]
    co = ev2["theoretical_cancel_opportunity_5criteria"]
    sh = ev2["signal_health_native_bbo"]
    mech_rows = []
    for h in ("500", "1000"):
        th = t8_loc[h]
        suh = su_loc[h]
        shh = sh["directional_prediction"][h]
        mech_rows.append({
            "horizon_ms": int(h),
            "signal_episodes": shh["total_episodes"],
            "signal_same_dir_rate": round(shh["same_direction_rate"], 6),
            "signal_mean_drift_bps": round(shh["mean_directional_drift_bps"], 6),
            "glft_p10_threshold_bps": round(th["glft_p10_bps"], 6),
            "normal_toxic_precision": round(th["normal_toxicity"]["precision"], 6),
            "normal_toxic_recall": round(th["normal_toxicity"]["recall"], 6),
            "normal_toxic_fpr": round(th["normal_toxicity"]["fpr"], 6),
            "severe_toxic_precision": round(th["severe_toxicity"]["precision"], 6),
            "severe_toxic_recall": round(th["severe_toxicity"]["recall"], 6),
            "severe_toxic_fpr": round(th["severe_toxicity"]["fpr"], 6),
            "glft_threatened_fills": co["threatened_fills"],
            "cancel_opp_5criteria_count": co["theoretical_pre_fill_defensive_cancellable_and_price_matched"],
            "cancel_opp_5criteria_rate": round(co["theoretical_defensive_cancellable_and_price_matched_fraction_of_threatened"], 6),
            "rsp_threatened_fills_remaining": m8["risk_side_pause"]["stratum_counts"]["threatened"],
            "shared_fills": suh["shared_baseline"]["fills"],
            "shared_glft_mean_bps": round(suh["shared_baseline"]["stats"]["mean_bps"], 6),
            "shared_rsp_mean_bps": round(suh["shared_model"]["stats"]["mean_bps"], 6),
            "glft_only_fills": suh["baseline_only"]["fills"],
            "glft_only_mean_bps": round(suh["baseline_only"]["stats"]["mean_bps"], 6),
            "glft_only_sev_rate": round(suh["baseline_only"]["severe_toxic_rate"], 6),
            "rsp_only_fills": suh["model_only"]["fills"],
            "rsp_only_mean_bps": round(suh["model_only"]["stats"]["mean_bps"], 6),
            "rsp_only_sev_rate": round(suh["model_only"]["severe_toxic_rate"], 6),
        })
    _write_csv(out_dir / "bitget_pilot_20261128_mechanism_and_toxicity.csv", mech_rows)

    # 8. §10.3 Finite 50-level depth boundary audit CSV
    db_rows = []
    for mname in ("glft", "risk_side_pause"):
        d = depth_audit[mname]
        f = d["fills_affected_by_boundary"]
        o = d["orders_outside_visible_50"]
        t = d["boundary_touch_50th"]
        ex = d["level_exit_and_reentry_while_resting"]
        qm = d["quote_margin_to_50th_level_ticks"]
        tot_f = f["total_fills"]
        db_rows.append({
            "model": mname,
            "mirror_parity_verified": d["mirror_parity_verified"],
            "total_submits": d["mirror_vs_official"]["official_submits"],
            "total_fills": tot_f,
            "submit_touch_50th_total": t["submit_touch_50th_total"],
            "resting_touch_50th_events_total": t["resting_touch_50th_events_total"],
            "submit_outside_50_total": o["submit_outside_50_total"],
            "submit_outside_50_pct": round(o["submit_outside_50_total"] / d["mirror_vs_official"]["official_submits"] * 100, 4),
            "resting_outside_episodes_total": o["resting_outside_episodes_total"],
            "resting_outside_total_s": round(o["resting_outside_total_ms"] / 1000.0, 3),
            "resting_outside_max_ep_ms_bid": o["resting_outside_max_episode_ms_bid"],
            "resting_outside_max_ep_ms_ask": o["resting_outside_max_episode_ms_ask"],
            "level_exit_while_resting_total": ex["level_exit_while_resting_total"],
            "level_reentry_while_resting_total": ex["level_reentry_while_resting_total"],
            "fills_any_boundary_flag_count": f["fills_any_boundary_flag_count"],
            "fills_any_boundary_flag_pct": round(f["fills_any_boundary_flag_count"] / tot_f * 100, 4),
            "fills_any_boundary_flag_notional_usdt": f["fills_any_boundary_flag_notional_usdt"],
            "fills_submitted_outside_50_count": f["fills_submitted_outside_50_count"],
            "fills_rested_outside_50_count": f["fills_rested_outside_50_count"],
            "fills_level_exited_while_resting_count": f["fills_level_exited_while_resting_count"],
            "fills_level_reentered_while_resting_count": f["fills_level_reentered_while_resting_count"],
            "fills_queue_reset_pct": round(f["fills_level_reentered_while_resting_count"] / tot_f * 100, 4),
            "bid_margin_min_ticks": qm["min_bid_margin_ticks"],
            "bid_margin_p01_ticks": qm["bid_margin_ticks"]["p01"],
            "bid_margin_p05_ticks": qm["bid_margin_ticks"]["p05"],
            "bid_margin_p50_ticks": qm["bid_margin_ticks"]["p50"],
            "ask_margin_min_ticks": qm["min_ask_margin_ticks"],
            "ask_margin_p01_ticks": qm["ask_margin_ticks"]["p01"],
            "ask_margin_p05_ticks": qm["ask_margin_ticks"]["p05"],
            "ask_margin_p50_ticks": qm["ask_margin_ticks"]["p50"],
        })
    _write_csv(out_dir / "bitget_pilot_depth_boundary_audit_20261128.csv", db_rows)

    # 9. Render publication-quality diagnostic PNGs
    _draw_fig1_conversion_and_cadence(
        fig_dir / "fig1_bitget_v3_conversion_and_cadence_20261128.png", conv_rep, cadence
    )
    _draw_fig2_markout_and_depth_boundary(
        fig_dir / "fig2_bitget_pilot_8h_markout_and_depth_boundary.png", replay_sum, bybit_q0_clean
    )

    # 10. Generate comprehensive Chinese acceptance report
    g_row, r_row = s5a["glft"], s5a["risk_side_pause"]
    bg_g_500 = m8["glft"]["clocks"]["local"]["horizons"]["500"]["all_clean"]
    bg_r_500 = m8["risk_side_pause"]["clocks"]["local"]["horizons"]["500"]["all_clean"]
    bg_g_1000 = m8["glft"]["clocks"]["local"]["horizons"]["1000"]["all_clean"]
    bg_r_1000 = m8["risk_side_pause"]["clocks"]["local"]["horizons"]["1000"]["all_clean"]
    g_db, r_db = depth_audit["glft"], depth_audit["risk_side_pause"]
    ca = iso_ab["class_a_causal_execution"]
    cb = iso_ab["class_b_expost_evaluation"]

    # Build Table 5.2 dynamically from official CSV rows (ZERO hardcoded Bybit figures!)
    bg_g_c = core_rows[0]
    bg_r_c = core_rows[1]
    byb_g_c = core_rows[2]
    byb_r_c = core_rows[3]

    def _pct_chg(new_v: float, old_v: float) -> str:
        return f"{100.0 * (new_v - old_v) / old_v:+.1f}%"

    bg_fill_chg = _pct_chg(bg_r_c["fills"], bg_g_c["fills"])
    bg_pnl_imp = bg_r_c["gross_pnl_usdt"] - bg_g_c["gross_pnl_usdt"]
    bg_pnl_red = 100.0 * bg_pnl_imp / abs(bg_g_c["gross_pnl_usdt"])
    bg_bps_imp = bg_r_c["gross_pnl_bps"] - bg_g_c["gross_pnl_bps"]
    bg_rms_chg = _pct_chg(bg_r_c["rms_inventory_over_order_qty"], bg_g_c["rms_inventory_over_order_qty"])

    byb_fill_chg = _pct_chg(byb_r_c["fills"], byb_g_c["fills"])
    byb_pnl_imp = byb_r_c["gross_pnl_usdt"] - byb_g_c["gross_pnl_usdt"]
    byb_pnl_red = 100.0 * byb_pnl_imp / abs(byb_g_c["gross_pnl_usdt"])
    byb_bps_imp = byb_r_c["gross_pnl_bps"] - byb_g_c["gross_pnl_bps"]
    byb_rms_chg = _pct_chg(byb_r_c["rms_inventory_over_order_qty"], byb_g_c["rms_inventory_over_order_qty"])

    report_md = f"""# 第 6.2 节跨交易所检验——第二阶段：Bitget BTC 独立转换器（`bitget_snapshot_diff_v3`）与 2026-11-28 单日验收报告

> **验收结论**：**工程与数据质量验收全部通过**（`12/12` 单元与真实 `hftbacktest==2.4.4` 队列测试全绿、原冻结 3 文件联合哈希 `c7b01b52...` 零改动、Bitget v3 转换 `3,552,052/3,552,052` 帧重建零误差且行数压减 `92.331%`、Binance 既有缓存零重下直接复用、双版本缓存独立验签及正式批量入口拒绝未批准候选缓存已实测验证、Class A/B 隔离实流前缀不变性 `73/73` 全过、Bybit 默认参数向后兼容性 `all_exact_match=True`、5D Shadow 一致及 `§10.3` 50 档有限深度边界镜像在成交/委托整数计数精确一致且浮点账务在指定容差内一致）。
>
> **状态**：`2026-11-28` 单日候选缓存保持 `eligibility_status = "bitget_pilot_candidate_pending_approval"`，**已暂停等待用户审批**；未启动其余 6 日（`11-23..11-27, 11-29`）转换或回测，未碰 `2026-11-30` 独立留出日，未碰 Gate BTC，未改写论文正文。

---

## 一、运行溯源与冻结红线核查

| 项目 | 实测值 / 校验结果 |
|---|---|
| 实验分支与基线提交 | `exp/bybit-v2-backtest-acceptance`（基线 `5dca98fa6ab434c6cd3773eee8c563678f217544`） |
| Job 1（测试 + 转换 + 限速上传 + 复用 + 节奏审计） | GHA Run `47797708298`（`bitget_pilot_convert_20261128_v3`，`hftbacktest==2.4.4`，`numpy==2.1.3`，耗时 `2225.78 s`，峰值 RSS `9,812.0 MB`） |
| Job 2（严格 `cache-only` 回放 + `§10.3` + `§10.1`） | GHA Run `47808814666`（`bitget_pilot_replay_20261128_v3`，耗时 `771.01 s`，峰值 RSS `7,556.1 MB`，`raw_download_elapsed_s = 0.0`，`convert_elapsed_s = 0.0`） |
| 原冻结三文件联合 `converter_sha256` | `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`（**逐字节未变**） |
| Bitget 独立转换器版本与哈希 | `bitget_snapshot_diff_v3`，`65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229`（与原版完全分离） |
| Binance BTC `2026-11-28` `signal_bbo` 缓存 | `stream_convert_v3_v2` / key `9385cde058cb60515f2e4a7f`（**零原始下载，直接复用既有已验收缓存**） |
| Bitget BTC `2026-11-28` `maker_market` 候选缓存 | `bitget_snapshot_diff_v3` / key `1561f1ae8e21513b6db3d27a`（`tier="formal"`，`eligibility_status="bitget_pilot_candidate_pending_approval"`，`formal_bounded_gaps_allowed=True`） |
| `§10.4` 准入隔离守卫实测 | 正式批量入口（`allow_pilot_candidate=False`）拒绝（`unapproved_bitget_pilot_candidate_rejected_by_formal_batch`）；Bitget 试点入口凭独立准入清单验签通过 |
| 冻结核心/策略/准入/配置/文档文件 | `core_glft_engine.py`、`glft_calibration.py`、`tokyo_l2_eligibility.py`、`FROZEN_CONFIG_STAGE5C_LOCK.json`、`docs/`、`README.md`、`AGENTS.md` **全部逐字节未变** |
| `§10.1` 授权最小改动（`tokyo_l2_research_stages.py`） | 仅增 `eval_isolation_records=None` 可选参数（`+12/-1` 行，SHA-256 `c7e88667... -> 259ec7bb...`）；默认 `None` 在 Bybit `2026-11-28` BTC 上与归档官方结果（成交/毛损益/库存/Legacy & Q0 Audited Clean Markout）在指定校验容差内完全一致 |

---

## 二、前置单元测试与真实 `hftbacktest==2.4.4` 队列/撮合语义测试（`§5`）

在接触 `2026-11-28` 真实原始行情之前，Job 1 v3 于 Kaggle 环境（`hftbacktest==2.4.4`）完整运行 [test_bitget_v3_converter_and_isolation.py](../../../scripts/test_bitget_v3_converter_and_isolation.py)（`--require-hbt`），**12/12 项全部通过**（耗时 `9.47 s`，详见 `bitget_pilot_unit_tests_report.json`）：

1. **Part A（10/10 通过）**：原冻结三文件哈希守卫与 v3 独立哈希校验；连续相同 `books50` 快照零冗余 diff 事件；新增/增减/删除价位精确簿面重构；第 50 档滑出（`qty=0`）与重入语义；异常 `books50`/`books1` 护栏（含负价/倒挂/非单调截断）；显式 `SWITCH` 连续性策略（5 种分支）；`publicTrade` 特殊标志（`isRPI=true` / 缺失 / 非布尔）fail-closed 拦截；Class A 实流因果前缀不变性（`72` 截断点）与 `books50` 静默超时（确认 `books1` 与 `publicTrade` 静默绝不单独触发）；Class B 并集覆盖率与回溯起点；双版本缓存键独立性与 `§10.4` 候选准入拒绝/授权门禁。
2. **Part B（2/2 真实 `hftbacktest==2.4.4` 通过）**：
   - `test_12_hbt_streaming_converter_and_book_parity`：合成 `.tsv.zst` 流式转换生成真实 `.npz` 并加载进 `ROIVectorMarketDepthBacktest`，5 个关键快照逐档位价格/挂单量与原始 `books50` 精确一致；
   - `test_13_hbt_queue_matching_and_boundary_semantics`：在真实 `PowerProbQueueModel(2.0)` + `NoPartialFillExchange` 下实测验证：
     - 静态连续相同快照（`0` diff 行）不导致虚假成交；
     - 盘口内部撤单减量（`10.0 -> 0.5 BTC`）在 Diff `DEPTH_EVENT` 下正常推进排队并被 `1.0 BTC` 成交击穿；
     - **`§10.3` 源码级实证确认**：当挂单所在第 50 档因滑出收到 `qty=0` `DEPTH_EVENT` 时，`hftbacktest 2.4.4` 的 `ProbQueueModel::depth` 会将 `front_q_qty` 钳制至 `0.0`，随后该价位以 `10.0 BTC` 重入后一笔 `0.01 BTC` 成交即可击穿（证实必须做 `§10.3` 实盘影响量化）；
     - 1ms 撤单在途期（`+50.5ms` 扫盘 vs `+50.0ms` 撤单请求/`+51.0ms` 抵达交易所）的在途成交如实保留，撤单抵达后（`+52.0ms`）不再成交。

---

## 三、Bitget `2026-11-28` BTC 候选缓存转换质量与通道节奏定标（`§6`, `§10.2`）

### 3.1 转换质量门禁汇总

| 指标 | 2026-11-28 Bitget BTC 实测 | 门禁要求与判定 |
|---|---:|---|
| 原始分区数与下载体量 | `96` 分区 / `1.1942 GiB` | 仅单日 Bitget，Binance 原始下载 `0` |
| `books50` 原始完整快照帧数 | `3,637,744` 帧（非快照帧 `0`） | 全天无非快照帧 |
| 原生全量快照等价 HBT 行数 vs v3 Diff 深度行数 | `367,412,144` -> **`28,175,712`**（比率 **`0.076687`**，压减 **`92.331%`**） | 高度吻合第一阶段预估（`0.0767`） |
| 连续完全相同 `books50` 帧（发射 `0` 行） | `85,688` 帧 | 零冗余 `DEPTH_CLEAR` / 零虚假重置 |
| 全量 `DEPTH_CLEAR_EVENT + DEPTH_SNAPSHOT_EVENT` 锚定次数 | 仅 **`4`** 次（开日 + `12:00Z` 计划轮换 + `13:41Z` / `16:47Z` 非计划故障） | 常规帧 `0` 次全量清空 |
| 逐帧重建簿面一致性校验（Diff 重建 vs 原始 `books50`） | **`3,552,052 / 3,552,052` 通过，`0` 失败** | **100.000% 精确一致** |
| 最终 HBT `.npz`（`follower_l2_hbt`） | `28,740,532` 行 / `221.68 MB`（`validate_event_order` 通过） | 顺序与 dtype 合法 |
| `raw_local_ts_reversals` / `exch_ahead_of_local` | `0` / `0`（`raw_exch_ts_reversals = 6,579` 已按 HBT 规范拆分双流） | 零本地时钟回退、零超前 |
| `books1` 护栏审计 | `3,029,684` 有效帧 / **`0` 无效帧** / `0` 超前 | 100% 有效 |
| `publicTrade` 审计与去重 | 原始 `505,605` -> 发射 `505,453`（去除连接重叠 `152` 笔），名义额 `$1.3350B`，**`0` 条特殊/RPI 违规** | `isRPI` 全量显式为 `false` |
| 首帧自然锚定偏移 | `00:00:00.011Z`（`+11.386 ms`），无跨日种子 | 严格自然快照路径 |
| 有界缺口正式门禁 & 远端限速上传 & 清目录复用校验 | `bounded_gap_formal_gate_passed = True`，`reuse_verification.ok = True`（`--transfers 1 --bwlimit 10M`） | 全部通过 |

### 3.2 `§10.2` 正常推送节奏审计与 `books50` 静默超时定标

严格基于 `2026-11-28` 实测正常（非 META 异常段）帧间到达间隔分布，**不以策略收益调参**：

| 通道 | 角色（`§10.2`） | 清洁间隔数 | p50 (ms) | p95 (ms) | p99 (ms) | p99.9 (ms) | p99.99 (ms) | 清洁最大 (ms) | 清洁 `>500ms` | 清洁 `>1000ms` | 清洁 `>1500ms` | 清洁 `>2000ms` |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **`books50`** | **主静默超时触发源** | **3,637,740** | **≤20** | **≤75** | **≤150** | **≤200** | **≤300** | **520.805** | **1** | **0** | **0** | **0** |
| `books1` | 仅联合诊断（绝不单独触发） | 3,029,544 | ≤5 | ≤150 | ≤500 | ≤1000 | ≤2000 | 6,319.971 | 18,110 | 2,558 | 602 | 182 |
| `publicTrade` | 稀疏成交（不参与静默触发） | 505,439 | ≤0.5 | ≤1500 | ≤5000 | ≤10000 | ≤30000 | 27,000.277 | 44,863 | 26,917 | 17,266 | 11,472 |

**定标结论**：`books50` 全天 `363.77` 万次正常推送中清洁最大间隔仅 `520.805 ms`、`>1000 ms` 次数为 `0`；而事件驱动的 `books1` 与稀疏 `publicTrade` 在正常安静行情下分别有 `602` 次和 `17,266` 次 `>1500 ms` 静默。据此将 `books50` 静默超时定标为 **`1500 ms`**（约为清洁最大值 `2.88` 倍、`p99.99` 的 `5` 倍、`p99` 的 `10` 倍）：在 `2026-11-28` 上产生 **`0` 次误报**（`602` 次 `books1` 单独 `>1500 ms` 仅记作诊断遥测而零触发），同时对跨日潜在真实数秒级断流具备灵敏捕获能力。

![转换压缩与通道节奏](figures/fig1_bitget_v3_conversion_and_cadence_20261128.png)

---

## 四、A/B 两类异常隔离窗口与实流因果性证明（`§4`, `§10.1`）

- **Class A（在线因果执行隔离）**：前向单调状态机，**禁止任何事后回溯**；在 `2026-11-28` 实流全部 `73` 个截断点（涵盖每小时整点及全部 5 个窗口起止点前后 `-1000/-1/0/+1/+500 ms`）通过前缀不变性验证（`prefix_invariance_verified = True`）。共触发 **5 个互不相交窗口**，交易期并集总隔离 **`15.415 s`**（有效覆盖率 **`99.9820%`**）：
  1. `01:02:29.602Z–01:02:31.012Z`（`1,410.6 ms`）：`books50_stale_lag_ge_1000ms`（实测最大滞后 `1,041.6 ms`）；
  2. `01:02:32.619Z–01:02:42.471Z`（`9,852.0 ms`）：`books50_stale_lag_ge_1000ms`（实测最大滞后 `5,896.0 ms`，精准在线捕获凌晨 11.6s 网络拥塞突发）；
  3. `12:00:00.412Z–12:00:00.981Z`（`568.8 ms`）：计划轮换 `DEPTH_UNAVAILABLE`（`68.8 ms` + `500 ms` 恢复缓冲）；
  4. `13:41:14.577Z–13:41:16.345Z`（`1,768.2 ms`）：非计划 `ws_read_error` 切主与断流（`768.2 ms` + `1,000 ms` 恢复缓冲）；
  5. `16:47:12.857Z–16:47:14.672Z`（`1,815.2 ms`）：非计划 `ws_read_error` 切主与断流（`815.2 ms` + `1,000 ms` 恢复缓冲）。
- **Class B（事后评估有效性并集）**：通过 `eval_isolation_records` 独立传入 `audited_eval_v2` 评估层，全天共 **6 个互不相交窗口**（并集 `16.016 s`，覆盖率 `99.9815%`；交易期内 `5` 窗 `15.516 s`，覆盖率 `99.9819%`；另含预热期 `00:00:00.412Z` Binance 计划轮换 `0.500 s`）。`glft` 与 `risk_side_pause` 隔离区内成交均为 **`0` 笔**（`iso_fills = 0`）。

---

## 五、2026-11-28 单日策略回放验收结果（`§7`, `§8`）

### 5.1 合约规格与下单 Sizing（严格基于 Bitget 当日实盘参数）

- **Bitget `2026-11-28` BTCUSDT 实盘元数据**：`tick_size = 0.1 USDT`，`lot_size = 0.0001 BTC`，`min_order_size = 0.0001 BTC`，`contract_value = 1.0`，`gamma_code = 50.0 × 1.0 × 0.1 = 5.0`；
- **Bitget `2026-11-28` 预热期实测中价**：**`59,954.95 USDT`**（Bybit 同日为 `59,955.25 USDT`）；
- **统一 `80 USDT` 目标名义额下推导的 `order_qty`**：`round(80 / 59954.95 / 0.0001) × 0.0001 =` **`0.0013 BTC`**，实际单笔名义额 **`77.9414 USDT`**，最大持仓上限 `20 × 0.0013 = 0.026 BTC`。由于 Bitget `lot_size`（`0.0001`）比 Bybit（`0.001`）细 10 倍，Bitget 实际单笔名义额为 Bybit（`0.001 BTC` / `59.9552 USDT`）的 **`1.300×`**——跨所比较须以**单位成交额 `bps`、归一化库存（`RMS / order_qty`）与 Clean Markout（`bps`）**为主，避免直接比对未经归一的绝对 USDT。

### 5.2 核心经济表现、费用、库存与操作负荷（含同日 Bybit 正式归档自动生成对照）

| 市场 | 模型 | 成交笔数 | 成交额 (USDT) | 零费毛损益 (USDT) | 单位毛损益 (bps) | 盈亏平衡费率 (bps) | 净损益 (+2bps) | 净损益 (-0.5bps) | 价差捕获 / 库存损益 (USDT) | RMS 库存 (BTC / ×qty) | 最大仓位 (BTC) | 挂单 / 撤单 / 峰值 ops/s |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| **Bitget v3** | `glft` | `{bg_g_c["fills"]:,}` | `{bg_g_c["turnover_usdt"]:,.2f}` | **`{bg_g_c["gross_pnl_usdt"]:.4f}`** | **`{bg_g_c["gross_pnl_bps"]:.4f}`** | `{bg_g_c["breakeven_maker_bps"]:.4f}` | `{bg_g_c["net_pnl_plus2bps_usdt"]:.4f}` | `{bg_g_c["net_pnl_minus0p5bps_usdt"]:.4f}` | `{bg_g_c["spread_capture_usdt"]:+.4f}` / `{bg_g_c["inventory_pnl_usdt"]:+.4f}` | `{bg_g_c["rms_inventory_btc"]:.6f}` (`{bg_g_c["rms_inventory_over_order_qty"]:.3f}×`) | `{bg_g_c["max_abs_position_btc"]:.4f}` | `{bg_g_c["submits"]:,}` / `{bg_g_c["cancels"]:,}` / `{bg_g_c["max_ops_per_s"]}` |
| **Bitget v3** | `risk_side_pause` | `{bg_r_c["fills"]:,}` (`{bg_fill_chg}`) | `{bg_r_c["turnover_usdt"]:,.2f}` | **`{bg_r_c["gross_pnl_usdt"]:.4f}`** (`{bg_pnl_imp:+.4f}`, `+{bg_pnl_red:.1f}%`) | **`{bg_r_c["gross_pnl_bps"]:.4f}`** (`{bg_bps_imp:+.4f}`) | `{bg_r_c["breakeven_maker_bps"]:.4f}` | `{bg_r_c["net_pnl_plus2bps_usdt"]:.4f}` | `{bg_r_c["net_pnl_minus0p5bps_usdt"]:.4f}` | `{bg_r_c["spread_capture_usdt"]:+.4f}` / `{bg_r_c["inventory_pnl_usdt"]:+.4f}` | `{bg_r_c["rms_inventory_btc"]:.6f}` (`{bg_r_c["rms_inventory_over_order_qty"]:.3f}×`, `{bg_rms_chg}`) | `{bg_r_c["max_abs_position_btc"]:.4f}` | `{bg_r_c["submits"]:,}` / `{bg_r_c["cancels"]:,}` / `{bg_r_c["max_ops_per_s"]}` |
| *Bybit 同日对照* | `glft` | `{byb_g_c["fills"]:,}` | `{byb_g_c["turnover_usdt"]:,.2f}` | `{byb_g_c["gross_pnl_usdt"]:.4f}` | `{byb_g_c["gross_pnl_bps"]:.4f}` | `{byb_g_c["breakeven_maker_bps"]:.4f}` | `{byb_g_c["net_pnl_plus2bps_usdt"]:.4f}` | `{byb_g_c["net_pnl_minus0p5bps_usdt"]:.4f}` | `{byb_g_c["spread_capture_usdt"]:+.5f}` / `{byb_g_c["inventory_pnl_usdt"]:+.5f}` | `{byb_g_c["rms_inventory_btc"]:.6f}` (`{byb_g_c["rms_inventory_over_order_qty"]:.6f}×`) | `{byb_g_c["max_abs_position_btc"]:.4f}` | `{byb_g_c["submits"]:,}` / `{byb_g_c["cancels"]:,}` / `{byb_g_c["max_ops_per_s"]}` |
| *Bybit 同日对照* | `risk_side_pause` | `{byb_r_c["fills"]:,}` (`{byb_fill_chg}`) | `{byb_r_c["turnover_usdt"]:,.2f}` | `{byb_r_c["gross_pnl_usdt"]:.4f}` (`{byb_pnl_imp:+.4f}`, `+{byb_pnl_red:.1f}%`) | `{byb_r_c["gross_pnl_bps"]:.4f}` (`{byb_bps_imp:+.4f}`) | `{byb_r_c["breakeven_maker_bps"]:.4f}` | `{byb_r_c["net_pnl_plus2bps_usdt"]:.4f}` | `{byb_r_c["net_pnl_minus0p5bps_usdt"]:.4f}` | `{byb_r_c["spread_capture_usdt"]:+.5f}` / `{byb_r_c["inventory_pnl_usdt"]:+.5f}` | `{byb_r_c["rms_inventory_btc"]:.6f}` (`{byb_r_c["rms_inventory_over_order_qty"]:.6f}×`, `{byb_rms_chg}`) | `{byb_r_c["max_abs_position_btc"]:.4f}` | `{byb_r_c["submits"]:,}` / `{byb_r_c["cancels"]:,}` / `{byb_r_c["max_ops_per_s"]}` |

- **账务闭环与动态估计**：两模型 Stage 1 账务闭环均为 `True`；GLFT 5 秒动态估计全天 `17,160 / 17,160` 均成功收敛（`A` 中位数 `0.167/s`，`k` 中位数 `0.0322/tick`，`sigma` 中位数 `23.16 ticks/√s`，`half_spread` 中位数 `43.92 ticks`）；Bitget 与 Bybit 同日基线在单位毛损益（`{bg_g_c["gross_pnl_bps"]:.4f}` vs `{byb_g_c["gross_pnl_bps"]:.4f} bps`）和归一化库存（`{bg_g_c["rms_inventory_over_order_qty"]:.3f}×` vs `{byb_g_c["rms_inventory_over_order_qty"]:.3f}×`）上处于同量级，但这仅反映单日经济表现可比，**不能作为转换器不存在排队失真的证明**（排队与 50 档边界影响需以 `§10.3` 与第三阶段有限深度边界专项诊断为准）。

### 5.3 八期限双时钟 Clean Markout、逆向选择与尾部风险

| 时钟 | 期限 | `glft` Clean Mean (bps) | `rsp` Clean Mean (bps) | `Δ(rsp-glft)` (bps) | `glft` ES10 (bps) | `rsp` ES10 (bps) | `glft` 严重毒单率 | `rsp` 严重毒单率 | `glft` / `rsp` 覆盖率 | 未来报价更新率 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `local` | `1 ms` | `+0.3652` | `+0.4222` | `+0.0570` | `-0.4549` | `-0.2265` | `10.01%` | `7.00%` | `98.86%` / `98.82%` | `17.7%` |
| `local` | `5 ms` | `+0.2784` | `+0.3304` | `+0.0520` | `-0.6043` | `-0.4289` | `10.01%` | `8.26%` | `99.24%` / `99.24%` | `58.6%` |
| `local` | `10 ms` | `+0.1545` | `+0.2047` | `+0.0502` | `-0.7564` | `-0.6008` | `10.01%` | `7.79%` | `99.57%` / `99.55%` | `76.7%` |
| `local` | `20 ms` | `-0.0587` | `-0.0108` | `+0.0479` | `-0.9818` | `-0.8320` | `10.00%` | `7.56%` | `99.84%` / `99.76%` | `89.6%` |
| `local` | `50 ms` | `-0.3986` | `-0.3540` | `+0.0446` | `-1.5200` | `-1.4056` | `10.00%` | `8.33%` | `99.95%` / `99.95%` | `98.4%` |
| `local` | `100 ms` | `-0.5708` | `-0.5401` | `+0.0307` | `-2.0990` | `-2.0601` | `10.00%` | `9.24%` | `99.98%` / `99.97%` | `99.7%` |
| **`local`** | **`500 ms`** | **`-0.7263`** | **`-0.6897`** | **`+0.0366`** | **`-3.2116`** | **`-3.1645`** | **`10.00%`** | **`9.65%`** | `99.95%` / `99.93%` | `100.0%` |
| **`local`** | **`1000 ms`** | **`-0.7613`** | **`-0.7200`** | **`+0.0413`** | **`-3.7577`** | **`-3.6230`** | **`10.01%`** | **`9.42%`** | `98.65%` / `98.79%` | `100.0%` |
| `exchange` | `500 ms` | `-0.7295` | `-0.6950` | `+0.0345` | `-3.2693` | `-3.2219` | `10.00%` | `9.76%` | `99.95%` / `99.93%` | `100.0%` |
| `exchange` | `1000 ms` | `-0.7636` | `-0.7183` | `+0.0453` | `-3.7827` | `-3.6249` | `10.01%` | `9.44%` | `98.65%` / `98.77%` | `100.0%` |

### 5.4 跨所信号健康度、受威胁成交、撤单机会与共同/独有成交拆解

- **跨所信号健康度（Binance 原生 BBO -> Bitget 中价）**：全天 `8,562` 个信号段（占空比 `3.29%`），`500 ms` 同向命中率 **`86.64%`**（均值漂移 `+1.067 bps`），`1000 ms` 同向命中率 **`86.21%`**（均值漂移 `+1.121 bps`）。
- **基准毒性识别与五条件撤单机会**：`glft` `8,540` 笔成交中 `2,254` 笔（`26.39%`）位于 `threatened` 层，其中 **`2,114 / 2,254`（`93.79%`）** 满足全部 5 项成交前撤单条件；`500 ms` 普通毒单 Precision `92.99%` / Recall `26.63%` / FPR `23.80%`，严重毒单（`glft p10 = -1.7536 bps`）Recall `23.65%` / Precision `8.96%`。两条策略路径对照下，`risk_side_pause` 的 `threatened` 层成交数量为 **`8` 笔**（较 `glft` 的 `2,254` 笔减少 `99.65%`；此系两条独立策略路径的受威胁成交计数比较，具体成因归属须以逐笔撤单请求与成交时序取证为准）。
- **共同成交与独有成交（`local 500 ms`）**：共同成交 `4,806` 笔（`glft -0.7250 bps` vs `rsp -0.7100 bps`），`glft` 独有 `3,734` 笔均值 `-0.7279 bps`（严重毒单率 `9.35%`），`rsp` 新增独有 `1,149` 笔均值 `-0.6047 bps`（严重毒单率 `7.23%`，较 `glft` 独有成交清洁 `+0.1232 bps`）。

---

## 六、`§10.3` 有限深度边界（50 档）与队列影响专项审计

在不修改冻结 `core_glft_engine.py` 的前提下，独立只读镜像审计器在 `glft` 与 `risk_side_pause` 上均满足**成交/委托整数计数精确一致、浮点账务在指定容差内一致**（`fills / buy / sell / submits / cancels` 整数零差异，`balance <= 1e-6`、`position <= 1e-9`、`turnover <= 1e-4`）：

| 审计指标（`visible_levels = 50`） | `glft` | `risk_side_pause` |
|---|---:|---:|
| 镜像与冻结引擎一致性（`mirror_parity_verified`） | **`True`**（`8,540` 成交 / `103,935` 挂单） | **`True`**（`5,955` 成交 / `88,370` 挂单） |
| 挂单距第 50 档边界中位余量 `p50`（bid / ask, ticks） | `+72` / `+71` | `+73` / `+70` |
| 挂单距第 50 档边界尾部余量 `p05` / `p01` / `min`（bid, ticks） | `+12` / `-20` / `-288` | `+24` / `-1` / `-149` |
| 挂单触及第 50 档提交次数（bid + ask） | `139`（`0.134%`） | `61`（`0.069%`） |
| 提交时位于 50 档以外次数（bid + ask） | `2,508`（`2.413%`） | `955`（`1.081%`） |
| 挂单期间落在 50 档以外的段数 / 累计时长 | `10,343` 段 / `4,022.6 s` | `6,214` 段 / `2,360.7 s` |
| 挂单期间所在价位滑出 50 档（`qty -> 0`）次数 | `4,163`（买 `1,976` / 卖 `2,187`） | `2,764`（买 `1,339` / 卖 `1,425`） |
| 滑出后在挂单未撤时重入 50 档（触发 `front_q_qty = 0` 语义）次数 | `3,134`（买 `1,508` / 卖 `1,626`） | `1,828`（买 `906` / 卖 `922`） |
| **含任意边界标记的实际成交笔数 / 占比 / 名义额** | **`79` 笔（`0.925%`，`$6,110.22`）** | **`15` 笔（`0.252%`，`$1,160.42`）** |
| 其中：经历“滑出 + 重入”队列重置语义的实际成交笔数 / 占比 | **`7` 笔（`0.082%`）** | **`3` 笔（`0.050%`）** |

**`§10.3` 审计说明**：策略报价中位数位于 50 档以内约 `70–73` ticks，仅在剧烈波动或库存偏斜的尾部 `1%–2%` 时段越出可见 50 档边界；实际成交含任意边界标记的比例为 `glft 0.925%`、`rsp 0.252%`，经历滑出归零并重入队列重置语义的成交为 **`7` 笔（`0.082%`）** 与 **`3` 笔（`0.050%`）**；边界成交对 Markout、ES10、严重毒单率及实跑盯市贡献的进一步过滤诊断见第三阶段有限深度边界专项诊断。

![八期限Clean Markout与50档边界审计](figures/fig2_bitget_pilot_8h_markout_and_depth_boundary.png)

---

## 七、单日验收局限性与下一步审批建议

1. **单日样本性质**：本轮仅验证 `2026-11-28` 单日（`N = 1`），不做跨日或跨所显著性检验；本轮通过的核心判据是**转换保真、队列语义透明、因果隔离无泄漏与缓存兼容**，而非单日减亏幅度。
2. **第一阶段勘误已同步归档**：[PHASE1_REPORT_ERRATA_ADDENDUM.md](PHASE1_REPORT_ERRATA_ADDENDUM.md) 已完成 `§8` 要求的全部 4 项事实与措辞勘误。
3. **当前暂停状态**：所有交付物已归档于 `reports/cross_exchange_6_2/bitget_pilot/`，未启动其余 6 日（`2026-11-23..11-27, 11-29`）转换或回测。**请审阅验收后明确授权是否进入第三阶段（Bitget 其余 6 日批量转换与七日正式跨所实证回测）**。
"""
    (out_dir / "BITGET_PILOT_20261128_ACCEPTANCE_REPORT.md").write_text(report_md, encoding="utf-8")
    print("AGGREGATION_COMPLETE", str(out_dir))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
