#!/usr/bin/env python3
"""Aggregate Section 5.4 BTC Direction-Information Control outputs into Paper Table 5-4, CSVs, figures, and report.

Strictly consumes real Kaggle execution summaries (`days/<date>_BTC_dir_controls_summary.json`)
and archived Run 47111165444 BTC reference (`btc_batch1_reference_47111165444.json`).
Never fabricates or manually edits statistics; never cherry-picks a single random seed;
never treats 10 random seeds or tick-level fills as independent trading days.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from typing import Any

import numpy as np

ALL_DATES = (
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
)
RANDOM_SEEDS = tuple(range(10))
PRIMARY_MODELS = (
    "glft",
    "both_1p0",
    "reverse_direction",
    "symmetric_widen",
    "both_side_pause",
)


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    cols: list[str] = []
    seen: set[str] = set()
    for r in rows:
        for k in r.keys():
            if k not in seen:
                seen.add(k)
                cols.append(k)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def _mean(xs: list[float | None]) -> float | None:
    v = [float(x) for x in xs if x is not None and math.isfinite(float(x))]
    return float(np.mean(v)) if v else None


def _fmt(v: float | None, nd: int = 3) -> str:
    if v is None or not math.isfinite(float(v)):
        return "N/A"
    return f"{float(v):.{nd}f}"


def _pct(v: float | None, nd: int = 2) -> str:
    if v is None or not math.isfinite(float(v)):
        return "N/A"
    return f"{100.0 * float(v):.{nd}f}%"


def _extract_dir_model_row(
    *,
    date_utc: str,
    model_label: str,
    m: dict[str, Any],
    glft_ref: dict[str, Any],
    both_ref: dict[str, Any],
) -> dict[str, Any]:
    tr = m["trading"]
    s1 = m["stage1"]
    mt_all = m["markout_and_toxicity"]["all"]["horizons"]
    mt_thr = m["markout_and_toxicity"]["threatened"]["horizons"]
    g_gross = float(glft_ref["gross_marked_pnl_usdt"])
    g_fills = int(glft_ref["fills"])
    b_gross = float(both_ref["gross_marked_pnl_usdt"])
    gross = float(tr["gross_marked_pnl_usdt"])
    fills = int(tr["engine_fills"])
    return {
        "date_utc": date_utc,
        "model": model_label,
        "fills": fills,
        "buy_fills": int(tr["buy_fills"]),
        "sell_fills": int(tr["sell_fills"]),
        "fill_change_vs_glft_pct": ((fills - g_fills) / g_fills) if g_fills > 0 else None,
        "turnover_usdt": float(tr["trading_value_usdt"]),
        "gross_pnl_usdt": gross,
        "delta_vs_glft_gross_usdt": gross - g_gross,
        "delta_vs_both1p0_gross_usdt": gross - b_gross,
        "gross_pnl_bps": tr["gross_pnl_per_turnover_bps"],
        "delta_vs_glft_bps": (
            (float(tr["gross_pnl_per_turnover_bps"]) - float(glft_ref["gross_pnl_per_turnover_bps"]))
            if (tr["gross_pnl_per_turnover_bps"] is not None and glft_ref["gross_pnl_per_turnover_bps"] is not None)
            else None
        ),
        "net_plus2bps_usdt": float(tr["net_marked_pnl_usdt_2bps"]),
        "net_minus0p5bps_usdt": float(tr["net_marked_pnl_usdt_minus0p5bps"]),
        "spread_capture_a_usdt": float(s1["spread_capture_a_usdt"]),
        "inventory_pnl_a_usdt": float(s1["inventory_pnl_a_usdt"]),
        "residual_a_usdt": float(s1["residual_a_usdt"]),
        "accounting_closed": bool(s1["accounting_closed"]),
        "rms_inventory": float(tr["rms_inventory_contracts"]),
        "max_abs_position": float(tr["max_abs_position_contracts"]),
        "end_position": float(tr["end_position_contracts"]),
        "submissions": int(m["submissions"]),
        "cancel_requests": int(m["cancel_requests"]),
        "max_ops_per_sec": int(m["max_ops_per_sec"]),
        "tm_100ms_mean": mt_all["100"]["mean_bps"],
        "tm_500ms_mean": mt_all["500"]["mean_bps"],
        "tm_500ms_nw_mean": mt_all["500"]["notional_weighted_mean_bps"],
        "tm_500ms_neg_frac": mt_all["500"]["negative_fraction"],
        "tm_500ms_p10": mt_all["500"]["p10_bps"],
        "tm_500ms_worst10": mt_all["500"]["worst10_mean_bps"],
        "tm_500ms_valid": mt_all["500"]["valid_count"],
        "tm_500ms_cov": mt_all["500"]["coverage_fraction"],
        "tm_500ms_norm_toxic_rate": mt_all["500"]["normal_toxic_rate"],
        "tm_500ms_sev_toxic_rate": mt_all["500"]["severe_toxic_rate"],
        "tm_1000ms_mean": mt_all["1000"]["mean_bps"],
        "tm_1000ms_p10": mt_all["1000"]["p10_bps"],
        "tm_1000ms_worst10": mt_all["1000"]["worst10_mean_bps"],
        "tm_1000ms_sev_toxic_rate": mt_all["1000"]["severe_toxic_rate"],
        "thr_fills": m["markout_and_toxicity"]["threatened"]["fills"],
        "thr_tm_500ms_mean": mt_thr["500"]["mean_bps"],
        "thr_tm_500ms_p10": mt_thr["500"]["p10_bps"],
        "thr_tm_500ms_worst10": mt_thr["500"]["worst10_mean_bps"],
        "thr_tm_500ms_sev_toxic_rate": mt_thr["500"]["severe_toxic_rate"],
        "thr_tm_1000ms_mean": mt_thr["1000"]["mean_bps"],
    }


def _extract_glft_ref_row(
    *,
    date_utc: str,
    glft_ref: dict[str, Any],
    both_ref: dict[str, Any],
    btc_strat_row_500: dict[str, str] | None,
    btc_strat_row_1000: dict[str, str] | None,
    sev_thr_day: dict[str, Any],
) -> dict[str, Any]:
    g_gross = float(glft_ref["gross_marked_pnl_usdt"])
    b_gross = float(both_ref["gross_marked_pnl_usdt"])
    tm5 = glft_ref["total_markout_all"]["500"]
    tm1 = glft_ref["total_markout_all"]["100"]
    tm10 = glft_ref["total_markout_all"]["1000"]
    return {
        "date_utc": date_utc,
        "model": "glft",
        "fills": int(glft_ref["fills"]),
        "buy_fills": int(glft_ref["buy_fills"]),
        "sell_fills": int(glft_ref["sell_fills"]),
        "fill_change_vs_glft_pct": 0.0,
        "turnover_usdt": float(glft_ref["turnover_usdt"]),
        "gross_pnl_usdt": g_gross,
        "delta_vs_glft_gross_usdt": 0.0,
        "delta_vs_both1p0_gross_usdt": g_gross - b_gross,
        "gross_pnl_bps": glft_ref["gross_pnl_per_turnover_bps"],
        "delta_vs_glft_bps": 0.0,
        "net_plus2bps_usdt": float(glft_ref["net_marked_pnl_usdt_2bps"]),
        "net_minus0p5bps_usdt": float(glft_ref["net_marked_pnl_usdt_minus0p5bps"]),
        "spread_capture_a_usdt": float(glft_ref["spread_capture_a_usdt"]),
        "inventory_pnl_a_usdt": float(glft_ref["inventory_pnl_a_usdt"]),
        "residual_a_usdt": float(glft_ref["residual_a_usdt"]),
        "accounting_closed": True,
        "rms_inventory": float(glft_ref["rms_inventory_contracts"]),
        "max_abs_position": float(glft_ref["max_abs_position_contracts"]),
        "end_position": float(glft_ref["end_position_contracts"]),
        "submissions": int(glft_ref["submissions"]),
        "cancel_requests": int(glft_ref["cancel_requests"]),
        "max_ops_per_sec": int(glft_ref["max_ops_per_sec"]),
        "tm_100ms_mean": tm1["mean_bps"],
        "tm_500ms_mean": tm5["mean_bps"],
        "tm_500ms_nw_mean": tm5["notional_weighted_mean_bps"],
        "tm_500ms_neg_frac": tm5["negative_fraction"],
        "tm_500ms_p10": tm5["p10_bps"],
        "tm_500ms_worst10": tm5["worst10_mean_bps"],
        "tm_500ms_valid": tm5["valid_count"],
        "tm_500ms_cov": tm5["coverage_fraction"],
        "tm_500ms_norm_toxic_rate": tm5["negative_fraction"],
        "tm_500ms_sev_toxic_rate": sev_thr_day["500"]["glft_severe_toxic_rate"],
        "tm_1000ms_mean": tm10["mean_bps"],
        "tm_1000ms_p10": tm10["p10_bps"],
        "tm_1000ms_worst10": tm10["worst10_mean_bps"],
        "tm_1000ms_sev_toxic_rate": sev_thr_day["1000"]["glft_severe_toxic_rate"],
        "thr_fills": int(btc_strat_row_500["fills"]) if btc_strat_row_500 else None,
        "thr_tm_500ms_mean": float(btc_strat_row_500["tm_mean_bps"]) if (btc_strat_row_500 and btc_strat_row_500.get("tm_mean_bps")) else None,
        "thr_tm_500ms_p10": float(btc_strat_row_500["tm_p10_bps"]) if (btc_strat_row_500 and btc_strat_row_500.get("tm_p10_bps")) else None,
        "thr_tm_500ms_worst10": float(btc_strat_row_500["tm_worst10_bps"]) if (btc_strat_row_500 and btc_strat_row_500.get("tm_worst10_bps")) else None,
        "thr_tm_500ms_sev_toxic_rate": float(btc_strat_row_500["severe_toxic_frac"]) if (btc_strat_row_500 and btc_strat_row_500.get("severe_toxic_frac")) else None,
        "thr_tm_1000ms_mean": float(btc_strat_row_1000["tm_mean_bps"]) if (btc_strat_row_1000 and btc_strat_row_1000.get("tm_mean_bps")) else None,
    }


def _generate_figures(
    *,
    dates: list[str],
    by_day_model: dict[tuple[str, str], dict[str, Any]],
    seed_7day: list[dict[str, Any]],
    table54_map: dict[str, dict[str, Any]],
    fig_dir: Path,
) -> dict[str, str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig_dir.mkdir(parents=True, exist_ok=True)
    x = np.arange(len(dates))
    short_dates = [d[5:] for d in dates]

    # Fig 5-4a: Daily paired differences vs glft across all 7 dates
    fig, axes = plt.subplots(3, 1, figsize=(12.5, 10.2), sharex=True)
    series_specs = [
        ("both_1p0", "Real direction (both_1p0)", "#1f77b4", "-o", 2.0),
        ("reverse_direction", "Reverse direction", "#d62728", "--s", 1.8),
        ("symmetric_widen", "Symmetric widen (directionless)", "#2ca02c", "-^", 1.8),
        ("both_side_pause", "Both-side pause (directionless)", "#9467bd", "-d", 1.8),
    ]
    panels = [
        (axes[0], "delta_vs_glft_gross_usdt", "Δ Zero-Fee Gross PnL vs glft (USDT)"),
        (axes[1], "delta_vs_glft_bps", "Δ Gross PnL / Turnover vs glft (bps)"),
        (axes[2], "tm_500ms_mean", "Δ Total Markout 500ms vs glft (bps)"),
    ]
    for ax, col, ylabel in panels:
        # Random 10-seed band (min..max + mean)
        r_means, r_mins, r_maxs = [], [], []
        for dt in dates:
            g_tm5 = float(by_day_model[(dt, "glft")]["tm_500ms_mean"])
            vals = []
            for s in RANDOM_SEEDS:
                row = by_day_model.get((dt, f"random_direction_seed_{s}"))
                if row is not None and row[col] is not None:
                    v = float(row[col]) - (g_tm5 if col == "tm_500ms_mean" else 0.0)
                    vals.append(v)
            r_means.append(float(np.mean(vals)) if vals else np.nan)
            r_mins.append(float(np.min(vals)) if vals else np.nan)
            r_maxs.append(float(np.max(vals)) if vals else np.nan)
        ax.fill_between(x, r_mins, r_maxs, color="#ff7f0e", alpha=0.22, label="Random direction (10 seeds min–max)")
        ax.plot(x, r_means, color="#ff7f0e", linestyle=":", marker="x", linewidth=1.7, label="Random direction (10-seed mean)")

        for mkey, lbl, color, fmt, lw in series_specs:
            ys = []
            for dt in dates:
                g_tm5 = float(by_day_model[(dt, "glft")]["tm_500ms_mean"])
                row = by_day_model.get((dt, mkey))
                if row is not None and row[col] is not None:
                    v = float(row[col]) - (g_tm5 if col == "tm_500ms_mean" else 0.0)
                    ys.append(v)
                else:
                    ys.append(np.nan)
            ax.plot(x, ys, fmt, color=color, linewidth=lw, label=lbl, markersize=5.5)

        ax.axhline(0.0, color="#34495e", linewidth=1.0, linestyle="-")
        ax.set_ylabel(ylabel, fontsize=9.5)
        ax.grid(alpha=0.25)
    axes[0].legend(fontsize=8.5, ncol=3, loc="best")
    axes[-1].set_xticks(x)
    axes[-1].set_xticklabels(short_dates)
    axes[-1].set_xlabel("UTC Date (2026)")
    fig.suptitle("Fig 5-4A: BTC Daily Paired Differences vs Baseline GLFT (Direction Controls, 2026-11-23..29)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p_a = fig_dir / "fig5_4a_daily_paired_diffs.png"
    fig.savefig(p_a, dpi=160)
    plt.close(fig)

    # Fig 5-4B: Position of real direction (`both_1p0`) in the 10-seed random distribution
    fig, axes = plt.subplots(2, 2, figsize=(13.5, 8.2))
    metric_specs = [
        (axes[0, 0], "mean_gross_pnl_usdt", "7-Day Mean Zero-Fee Gross PnL (USDT)"),
        (axes[0, 1], "mean_gross_pnl_bps", "7-Day Mean Gross PnL / Turnover (bps)"),
        (axes[1, 0], "mean_tm_500ms_bps", "7-Day Mean Total Markout 500ms (bps)"),
        (axes[1, 1], "mean_tm_500ms_worst10_bps", "7-Day Mean 500ms Worst10 Markout (bps)"),
    ]
    ref_lines = [
        ("glft", "glft (baseline)", "#2c3e50", "--"),
        ("both_1p0", "both_1p0 (real dir)", "#1f77b4", "-"),
        ("reverse_direction", "reverse_direction", "#d62728", "-."),
        ("symmetric_widen", "symmetric_widen", "#2ca02c", ":"),
        ("both_side_pause", "both_side_pause", "#9467bd", ":"),
    ]
    for ax, col, title in metric_specs:
        s_vals = [float(r[col]) for r in seed_7day if r[col] is not None]
        s_ids = [int(r["seed"]) for r in seed_7day if r[col] is not None]
        ax.scatter(s_vals, s_ids, color="#ff7f0e", s=55, zorder=4, label="Random seeds (0..9)")
        if s_vals:
            ax.axvspan(min(s_vals), max(s_vals), color="#ff7f0e", alpha=0.14)
            ax.axvline(float(np.mean(s_vals)), color="#ff7f0e", linestyle="--", linewidth=1.3, label=f"Random mean ({np.mean(s_vals):.3f})")
        for mkey, lbl, col_hex, ls in ref_lines:
            v = table54_map.get(mkey, {}).get(col)
            if v is not None:
                ax.axvline(float(v), color=col_hex, linestyle=ls, linewidth=2.0, label=f"{lbl} ({float(v):.3f})")
        ax.set_yticks(list(RANDOM_SEEDS))
        ax.set_yticklabels([f"seed {s}" for s in RANDOM_SEEDS], fontsize=8)
        ax.set_title(title, fontsize=10, fontweight="bold")
        ax.grid(alpha=0.25)
        ax.legend(fontsize=7.5, loc="best")
    fig.suptitle("Fig 5-4B: Position of Real Direction (`both_1p0`) vs 10-Seed Random Distribution & Controls (BTC 7d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p_b = fig_dir / "fig5_4b_real_vs_random_distribution.png"
    fig.savefig(p_b, dpi=160)
    plt.close(fig)

    return {"fig5_4a": p_a.name, "fig5_4b": p_b.name}


def aggregate_direction_controls(
    *,
    input_dirs: list[Path],
    btc_archive_dir: Path,
    out_dir: Path,
    run_ids: list[str],
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    ref_doc = json.loads((btc_archive_dir / "btc_batch1_reference_47111165444.json").read_text(encoding="utf-8"))
    thr_doc = json.loads((btc_archive_dir / "btc_glft_daily_severe_thresholds.json").read_text(encoding="utf-8"))

    # Load glft threatened-side stratification from Run 47111165444 archive
    glft_strat_500: dict[str, dict[str, str]] = {}
    glft_strat_1000: dict[str, dict[str, str]] = {}
    strat_csv = btc_archive_dir / "btc_common_signal_stratification_daily.csv"
    if strat_csv.is_file():
        with strat_csv.open("r", encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                if r["model"] == "glft" and r["stratum"] == "threatened":
                    if str(r["horizon_ms"]) == "500":
                        glft_strat_500[r["date_utc"]] = r
                    elif str(r["horizon_ms"]) == "1000":
                        glft_strat_1000[r["date_utc"]] = r

    # Load day summaries
    day_docs: dict[str, dict[str, Any]] = {}
    for d in input_dirs:
        p = Path(d)
        for sp in sorted(list(p.glob("*_BTC_dir_controls_summary.json")) + list((p / "days").glob("*_BTC_dir_controls_summary.json"))):
            doc = json.loads(sp.read_text(encoding="utf-8"))
            if doc.get("schema") == "btc_direction_controls_v1_day":
                day_docs[str(doc["date_utc"])] = doc

    dates_loaded = [dt for dt in ALL_DATES if dt in day_docs]
    if not dates_loaded:
        raise RuntimeError("No btc_direction_controls_v1_day summaries found")

    seq_rows: list[dict[str, Any]] = []
    cons_rows: list[dict[str, Any]] = []
    daily_rows: list[dict[str, Any]] = []
    by_day_model: dict[tuple[str, str], dict[str, Any]] = {}

    for dt in dates_loaded:
        doc = day_docs[dt]
        fs = doc["frozen_signal_summary"]
        cv = doc["consistency_verification"]
        ch = cv["checks"]
        seq_rows.append({
            "date_utc": dt,
            "sequence_sha256": fs["sequence_sha256"],
            "total_transitions": fs["total_transitions"],
            "activate_events": fs["event_kind_counts"]["activate"],
            "update_events": fs["event_kind_counts"]["update"],
            "dir_flip_events": fs["event_kind_counts"]["direction_flip_new_episode"],
            "deactivate_events": fs["event_kind_counts"]["deactivate"],
            "total_continuous_episodes": fs["episodes"]["total_continuous_episodes"],
            "positive_episodes": fs["episodes"]["positive_episodes"],
            "negative_episodes": fs["episodes"]["negative_episodes"],
            "ep_duration_p50_ms": fs["episodes"]["duration_ms"]["p50"],
            "ep_duration_mean_ms": fs["episodes"]["duration_ms"]["mean"],
            "ep_max_abs_shift_p50_ticks": fs["episodes"]["max_abs_shift_ticks"]["p50"],
            "active_s": fs["durations_seconds"]["active_s"],
            "evaluable_s": fs["durations_seconds"]["evaluable_s"],
            "isolated_s": fs["durations_seconds"]["isolated_s"],
            "stale_s": fs["durations_seconds"]["stale_or_invalid_s"],
            "duty_cycle": fs["durations_seconds"]["duty_cycle_over_evaluable"],
            "expire_250ms_deactivations": fs["explicit_timer_stats"]["expire_250ms_deactivations"],
            "grid_5s_state_changes": fs["explicit_timer_stats"]["grid_5s_state_changes"],
        })
        cons_rows.append({
            "date_utc": dt,
            "status": doc["status"],
            "consistency_verified": cv["consistency_verified"],
            "controls_blocked": doc["controls_blocked"],
            "live_matches_run_47111165444": ch.get("live_matches_run_47111165444"),
            "dim1_signal_timestamps_exact": ch["dim1_signal_timestamps_exact"],
            "dim2_signal_direction_magnitude_exact": ch["dim2_signal_direction_magnitude_exact"],
            "dim3_order_ops_exact": ch["dim3_order_ops_exact"],
            "dim4_fills_multiset_exact": ch["dim4_fills_multiset_exact"],
            "dim5_inventory_cash_trajectory_exact": ch["dim5_inventory_cash_trajectory_exact"],
            "dim6_final_equity_ledger_exact": ch["dim6_final_equity_ledger_exact"],
            "dim7_isolation_recovery_exact": ch["dim7_isolation_recovery_exact"],
            "live_ops": ch["order_ops_details"]["live_ops"],
            "frozen_ops": ch["order_ops_details"]["frozen_ops"],
            "live_fills": ch["fills_details"]["live_fills"],
            "frozen_fills": ch["fills_details"]["frozen_fills"],
            "max_abs_pos_diff": ch["trajectory_details"].get("max_abs_position_diff"),
            "max_abs_bal_diff": ch["trajectory_details"].get("max_abs_balance_diff"),
            "first_diff": json.dumps(cv["first_diff"], ensure_ascii=False) if cv["first_diff"] else "",
        })

        glft_ref = ref_doc["models_by_date"][dt]["glft"]
        both_ref = ref_doc["models_by_date"][dt]["both_1p0"]
        sev_day = thr_doc["thresholds_by_date"][dt]

        g_row = _extract_glft_ref_row(
            date_utc=dt, glft_ref=glft_ref, both_ref=both_ref,
            btc_strat_row_500=glft_strat_500.get(dt),
            btc_strat_row_1000=glft_strat_1000.get(dt),
            sev_thr_day=sev_day,
        )
        daily_rows.append(g_row)
        by_day_model[(dt, "glft")] = g_row

        models = doc["models"]
        # Use frozen both_1p0 (verified identical to live & Run 47111165444) as canonical both_1p0
        b_row = _extract_dir_model_row(
            date_utc=dt, model_label="both_1p0", m=models["both_1p0_frozen"],
            glft_ref=glft_ref, both_ref=both_ref,
        )
        daily_rows.append(b_row)
        by_day_model[(dt, "both_1p0")] = b_row

        if not doc["controls_blocked"]:
            for mkey in ("reverse_direction", "symmetric_widen", "both_side_pause") + tuple(f"random_direction_seed_{s}" for s in RANDOM_SEEDS):
                if mkey in models:
                    r = _extract_dir_model_row(
                        date_utc=dt, model_label=mkey, m=models[mkey],
                        glft_ref=glft_ref, both_ref=both_ref,
                    )
                    daily_rows.append(r)
                    by_day_model[(dt, mkey)] = r

    _write_csv(out_dir / "frozen_public_signal_summary_7day.csv", seq_rows)
    _write_csv(out_dir / "consistency_verification_7day.csv", cons_rows)
    _write_csv(out_dir / "direction_controls_daily_all.csv", daily_rows)

    # Summarize each of the 10 random seeds across the 7 days
    def _agg_model_7d(mkey: str) -> dict[str, Any]:
        rows = [by_day_model[(dt, mkey)] for dt in dates_loaded if (dt, mkey) in by_day_model]
        imp_glft = sum(1 for r in rows if float(r["delta_vs_glft_gross_usdt"]) > 0)
        wor_glft = sum(1 for r in rows if float(r["delta_vs_glft_gross_usdt"]) < 0)
        imp_both = sum(1 for r in rows if float(r["delta_vs_both1p0_gross_usdt"]) > 0)
        wor_both = sum(1 for r in rows if float(r["delta_vs_both1p0_gross_usdt"]) < 0)
        return {
            "model": mkey,
            "days": len(rows),
            "mean_gross_pnl_usdt": _mean([r["gross_pnl_usdt"] for r in rows]),
            "mean_delta_vs_glft_gross_usdt": _mean([r["delta_vs_glft_gross_usdt"] for r in rows]),
            "mean_delta_vs_both1p0_gross_usdt": _mean([r["delta_vs_both1p0_gross_usdt"] for r in rows]),
            "mean_gross_pnl_bps": _mean([r["gross_pnl_bps"] for r in rows]),
            "mean_delta_vs_glft_bps": _mean([r["delta_vs_glft_bps"] for r in rows]),
            "mean_net_plus2bps_usdt": _mean([r["net_plus2bps_usdt"] for r in rows]),
            "mean_net_minus0p5bps_usdt": _mean([r["net_minus0p5bps_usdt"] for r in rows]),
            "mean_fills": _mean([r["fills"] for r in rows]),
            "mean_fill_change_vs_glft_pct": _mean([r["fill_change_vs_glft_pct"] for r in rows]),
            "mean_turnover_usdt": _mean([r["turnover_usdt"] for r in rows]),
            "mean_spread_capture_a_usdt": _mean([r["spread_capture_a_usdt"] for r in rows]),
            "mean_inventory_pnl_a_usdt": _mean([r["inventory_pnl_a_usdt"] for r in rows]),
            "mean_rms_inventory": _mean([r["rms_inventory"] for r in rows]),
            "mean_max_abs_position": _mean([r["max_abs_position"] for r in rows]),
            "mean_submissions": _mean([r["submissions"] for r in rows]),
            "mean_cancel_requests": _mean([r["cancel_requests"] for r in rows]),
            "max_ops_per_sec_max": max((int(r["max_ops_per_sec"]) for r in rows), default=None),
            "mean_tm_100ms_bps": _mean([r["tm_100ms_mean"] for r in rows]),
            "mean_tm_500ms_bps": _mean([r["tm_500ms_mean"] for r in rows]),
            "mean_tm_500ms_nw_bps": _mean([r["tm_500ms_nw_mean"] for r in rows]),
            "mean_tm_500ms_neg_frac": _mean([r["tm_500ms_neg_frac"] for r in rows]),
            "mean_tm_500ms_p10_bps": _mean([r["tm_500ms_p10"] for r in rows]),
            "mean_tm_500ms_worst10_bps": _mean([r["tm_500ms_worst10"] for r in rows]),
            "mean_tm_500ms_sev_toxic_rate": _mean([r["tm_500ms_sev_toxic_rate"] for r in rows]),
            "mean_tm_1000ms_bps": _mean([r["tm_1000ms_mean"] for r in rows]),
            "mean_tm_1000ms_worst10_bps": _mean([r["tm_1000ms_worst10"] for r in rows]),
            "mean_thr_fills": _mean([r["thr_fills"] for r in rows]),
            "mean_thr_tm_500ms_bps": _mean([r["thr_tm_500ms_mean"] for r in rows]),
            "mean_thr_tm_500ms_worst10_bps": _mean([r["thr_tm_500ms_worst10"] for r in rows]),
            "mean_thr_tm_500ms_sev_toxic_rate": _mean([r["thr_tm_500ms_sev_toxic_rate"] for r in rows]),
            "improved_days_vs_glft": imp_glft,
            "worsened_days_vs_glft": wor_glft,
            "improved_days_vs_both1p0": imp_both,
            "worsened_days_vs_both1p0": wor_both,
        }

    seed_7day = []
    for s in RANDOM_SEEDS:
        rec = _agg_model_7d(f"random_direction_seed_{s}")
        rec["seed"] = s
        seed_7day.append(rec)
    _write_csv(out_dir / "random_seeds_10_summary.csv", seed_7day)

    # Cross-seed distribution stats (for all numeric keys)
    dist_metrics = [
        "mean_gross_pnl_usdt", "mean_delta_vs_glft_gross_usdt", "mean_delta_vs_both1p0_gross_usdt",
        "mean_gross_pnl_bps", "mean_delta_vs_glft_bps",
        "mean_net_plus2bps_usdt", "mean_net_minus0p5bps_usdt",
        "mean_fills", "mean_fill_change_vs_glft_pct", "mean_turnover_usdt",
        "mean_rms_inventory", "mean_submissions", "mean_cancel_requests",
        "mean_tm_100ms_bps", "mean_tm_500ms_bps", "mean_tm_500ms_nw_bps",
        "mean_tm_500ms_neg_frac", "mean_tm_500ms_p10_bps", "mean_tm_500ms_worst10_bps",
        "mean_tm_500ms_sev_toxic_rate", "mean_tm_1000ms_bps", "mean_tm_1000ms_worst10_bps",
        "mean_thr_fills", "mean_thr_tm_500ms_bps", "mean_thr_tm_500ms_worst10_bps", "mean_thr_tm_500ms_sev_toxic_rate",
    ]
    rand_dist: dict[str, Any] = {"n_seeds": len(seed_7day), "seeds": list(RANDOM_SEEDS), "metrics": {}}
    rand_mean_row: dict[str, Any] = {"model": "random_direction_10seed_mean", "days": len(dates_loaded)}
    rand_med_row: dict[str, Any] = {"model": "random_direction_10seed_median", "days": len(dates_loaded)}
    for k in dist_metrics:
        vs = [float(r[k]) for r in seed_7day if r.get(k) is not None]
        if vs:
            arr = np.asarray(vs, dtype=np.float64)
            rand_dist["metrics"][k] = {
                "mean": float(np.mean(arr)),
                "median": float(np.median(arr)),
                "std": float(np.std(arr, ddof=1)) if len(arr) > 1 else 0.0,
                "min": float(np.min(arr)),
                "p10": float(np.quantile(arr, 0.10)),
                "p25": float(np.quantile(arr, 0.25)),
                "p75": float(np.quantile(arr, 0.75)),
                "p90": float(np.quantile(arr, 0.90)),
                "max": float(np.max(arr)),
            }
            rand_mean_row[k] = float(np.mean(arr))
            rand_med_row[k] = float(np.median(arr))
        else:
            rand_dist["metrics"][k] = None
            rand_mean_row[k] = None
            rand_med_row[k] = None
    rand_mean_row["max_ops_per_sec_max"] = max((int(r["max_ops_per_sec_max"]) for r in seed_7day if r["max_ops_per_sec_max"] is not None), default=None)
    rand_med_row["max_ops_per_sec_max"] = rand_mean_row["max_ops_per_sec_max"]

    table54_rows = [
        _agg_model_7d("glft"),
        _agg_model_7d("both_1p0"),
        _agg_model_7d("reverse_direction"),
        rand_mean_row,
        rand_med_row,
        _agg_model_7d("symmetric_widen"),
        _agg_model_7d("both_side_pause"),
    ]
    _write_csv(out_dir / "table_5_4_paper_summary.csv", table54_rows)
    table54_map = {r["model"]: r for r in table54_rows}

    # Count how many of the 10 random seeds both_1p0 beats on key metrics
    b_row_7d = table54_map["both_1p0"]
    beats_random: dict[str, int] = {}
    for k in ("mean_gross_pnl_usdt", "mean_gross_pnl_bps", "mean_tm_500ms_bps", "mean_tm_500ms_worst10_bps"):
        bv = b_row_7d.get(k)
        beats_random[k] = sum(1 for r in seed_7day if r.get(k) is not None and bv is not None and float(bv) > float(r[k]))
    rand_dist["both_1p0_beats_n_of_10_seeds"] = beats_random

    (out_dir / "random_seeds_distribution.json").write_text(
        json.dumps(rand_dist, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    (out_dir / "frozen_public_signal_digest_7day.json").write_text(
        json.dumps({
            "symbol": "BTC",
            "dates_utc": dates_loaded,
            "run_ids": run_ids,
            "days": {dt: day_docs[dt]["frozen_signal_summary"] for dt in dates_loaded},
        }, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )

    figs = _generate_figures(
        dates=dates_loaded,
        by_day_model=by_day_model,
        seed_7day=seed_7day,
        table54_map=table54_map,
        fig_dir=out_dir / "figures",
    )

    # Objective Markdown report answering all 4 Section 8 questions
    all_cons_ok = all(bool(r["consistency_verified"]) for r in cons_rows)
    md: list[str] = []
    md.append("# BTC 方向信息对照实验实证报告（论文第 5.4 节，表 5-4）")
    md.append("")
    md.append(f"> **样本**：Binance BTCUSDT → Bybit BTCUSDT，{len(dates_loaded)} 个完整 UTC 交易日（`{dates_loaded[0]}` 至 `{dates_loaded[-1]}`）")
    md.append(f"> **运行来源**：基准 `glft` / `both_1p0` 来自 Run `47111165444`；本轮公共信号冻结与方向对照来自 Run `{', '.join(run_ids)}`；严格 cache-only（零原始下载/重转换）；`2026-11-30` 未触碰。")
    md.append("")
    md.append("## 1. 公共信号冻结与强制七维一致性验收（第 3–4 节）")
    md.append(f"- 强制一致性通过：**{sum(1 for r in cons_rows if r['consistency_verified'])} / {len(cons_rows)}**（全部通过：`{all_cons_ok}`）。")
    md.append("")
    md.append("| 日期 | 序列 SHA-256 (前12位) | 连续事件数 | 激活占比 | 250ms过期停用 | 5s网格变化 | 实跑==Run4711 | 7维一致性 | 挂撤单总数 | 成交笔数 |")
    md.append("|---|---|---:|---:|---:|---:|---|---|---:|---:|")
    for srow, crow in zip(seq_rows, cons_rows):
        md.append(
            f"| {srow['date_utc']} | `{srow['sequence_sha256'][:12]}` | {srow['total_continuous_episodes']} | "
            f"{_pct(srow['duty_cycle'], 3)} | {srow['expire_250ms_deactivations']} | {srow['grid_5s_state_changes']} | "
            f"{crow['live_matches_run_47111165444']} | {crow['consistency_verified']} | {crow['live_ops']} | {crow['live_fills']} |"
        )
    md.append("")
    md.append("## 2. 论文表 5-4：方向信息对照七日等权汇总（零手续费主口径）")
    md.append("")
    md.append("| 模型 | 日均毛损益 (USDT) | Δ vs glft (USDT) | Δ vs both_1p0 (USDT) | 单位毛损益 (bps) | 日均成交笔数 | 成交变化 | TM 500ms (bps) | 500ms Worst10 | 严重毒单率 (500ms) | 受威胁侧 TM 500ms | RMS 库存 | `max_ops/s` | `-0.5bps` 净损益 |")
    md.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in table54_rows:
        md.append(
            f"| `{r['model']}` | {_fmt(r['mean_gross_pnl_usdt'], 2)} | {_fmt(r['mean_delta_vs_glft_gross_usdt'], 2)} | "
            f"{_fmt(r['mean_delta_vs_both1p0_gross_usdt'], 2)} | {_fmt(r['mean_gross_pnl_bps'], 3)} | "
            f"{_fmt(r['mean_fills'], 1)} | {_pct(r['mean_fill_change_vs_glft_pct'], 1)} | "
            f"{_fmt(r['mean_tm_500ms_bps'], 3)} | {_fmt(r['mean_tm_500ms_worst10_bps'], 3)} | "
            f"{_pct(r['mean_tm_500ms_sev_toxic_rate'], 2)} | {_fmt(r['mean_thr_tm_500ms_bps'], 3)} | "
            f"{_fmt(r['mean_rms_inventory'], 4)} | {r['max_ops_per_sec_max']} | {_fmt(r['mean_net_minus0p5bps_usdt'], 2)} |"
        )
    md.append("")
    md.append("## 3. 随机方向 10 个预锁种子（0–9）完整分布")
    md.append("")
    md.append("| 种子 | 日均毛损益 (USDT) | Δ vs glft (USDT) | 单位毛损益 (bps) | 日均成交笔数 | TM 500ms (bps) | 500ms Worst10 | 严重毒单率 (500ms) | 受威胁侧 TM 500ms |")
    md.append("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in seed_7day:
        md.append(
            f"| {r['seed']} | {_fmt(r['mean_gross_pnl_usdt'], 2)} | {_fmt(r['mean_delta_vs_glft_gross_usdt'], 2)} | "
            f"{_fmt(r['mean_gross_pnl_bps'], 3)} | {_fmt(r['mean_fills'], 1)} | "
            f"{_fmt(r['mean_tm_500ms_bps'], 3)} | {_fmt(r['mean_tm_500ms_worst10_bps'], 3)} | "
            f"{_pct(r['mean_tm_500ms_sev_toxic_rate'], 2)} | {_fmt(r['mean_thr_tm_500ms_bps'], 3)} |"
        )
    md.append("")
    md.append(f"- `both_1p0` 优于 10 个随机种子的个数：毛损益 **{beats_random['mean_gross_pnl_usdt']}/10**，单位成交额毛损益 **{beats_random['mean_gross_pnl_bps']}/10**，500ms TM **{beats_random['mean_tm_500ms_bps']}/10**，500ms Worst10 **{beats_random['mean_tm_500ms_worst10_bps']}/10**。")
    md.append("")
    md.append("## 4. 对第 8 节四个核心研究问题的客观核对（数据摘要）")
    rev = table54_map["reverse_direction"]
    rm = table54_map["random_direction_10seed_mean"]
    sw = table54_map["symmetric_widen"]
    bp_m = table54_map["both_side_pause"]
    gl = table54_map["glft"]
    md.append(
        f"1. **真实方向 vs 反向**：`both_1p0` 毛损益 `{_fmt(b_row_7d['mean_gross_pnl_usdt'], 2)}` USDT（`{_fmt(b_row_7d['mean_gross_pnl_bps'], 3)}` bps，TM500 `{_fmt(b_row_7d['mean_tm_500ms_bps'], 3)}` bps）vs `reverse_direction` `{_fmt(rev['mean_gross_pnl_usdt'], 2)}` USDT（`{_fmt(rev['mean_gross_pnl_bps'], 3)}` bps，TM500 `{_fmt(rev['mean_tm_500ms_bps'], 3)}` bps）。"
    )
    md.append(
        f"2. **真实方向 vs 随机方向（10 种子）**：随机 10 种子均值 `{_fmt(rm['mean_gross_pnl_usdt'], 2)}` USDT（`{_fmt(rm['mean_gross_pnl_bps'], 3)}` bps，TM500 `{_fmt(rm['mean_tm_500ms_bps'], 3)}` bps），`both_1p0` 在毛损益/单位损益/TM500/Worst10 上分别优于 `{beats_random['mean_gross_pnl_usdt']}/10`、`{beats_random['mean_gross_pnl_bps']}/10`、`{beats_random['mean_tm_500ms_bps']}/10`、`{beats_random['mean_tm_500ms_worst10_bps']}/10` 个随机种子。"
    )
    md.append(
        f"3. **无方向对称外移 & 双边暂停**：`symmetric_widen` `{_fmt(sw['mean_gross_pnl_usdt'], 2)}` USDT（`{_fmt(sw['mean_gross_pnl_bps'], 3)}` bps，成交 `{_pct(sw['mean_fill_change_vs_glft_pct'], 1)}`，TM500 `{_fmt(sw['mean_tm_500ms_bps'], 3)}` bps）；`both_side_pause` `{_fmt(bp_m['mean_gross_pnl_usdt'], 2)}` USDT（`{_fmt(bp_m['mean_gross_pnl_bps'], 3)}` bps，成交 `{_pct(bp_m['mean_fill_change_vs_glft_pct'], 1)}`，TM500 `{_fmt(bp_m['mean_tm_500ms_bps'], 3)}` bps）。"
    )
    md.append(
        f"4. **单位成交额损益、成交质量与左尾风险**：相对 `glft`（`{_fmt(gl['mean_gross_pnl_bps'], 3)}` bps，TM500 `{_fmt(gl['mean_tm_500ms_bps'], 3)}` bps，Worst10 `{_fmt(gl['mean_tm_500ms_worst10_bps'], 3)}` bps），各对照组的增量差异见表 5-4 及图 5-4A/5-4B；七日样本有限，不将逐笔成交或 10 个随机种子当作独立交易日。"
    )
    md.append("")
    md.append(f"## 5. 图件索引")
    md.append(f"- `figures/{figs['fig5_4a']}`：各模型 7 日配对差异图（相对 `glft`）。")
    md.append(f"- `figures/{figs['fig5_4b']}`：真实方向在 10 个随机种子分布中的位置图。")
    (out_dir / "BTC_DIRECTION_CONTROLS_REPORT.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    return {
        "dates_loaded": len(dates_loaded),
        "all_consistency_verified": all_cons_ok,
        "figures": figs,
        "both_1p0_beats_random_10": beats_random,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-dirs", nargs="+", type=Path, required=True)
    ap.add_argument("--btc-archive-dir", type=Path, default=Path("reports/bybit_empirical_v2/btc_7day"))
    ap.add_argument("--out-dir", type=Path, default=Path("reports/bybit_empirical_v2/btc_direction_controls_5_4"))
    ap.add_argument("--run-ids", nargs="+", default=["pending"])
    args = ap.parse_args()
    res = aggregate_direction_controls(
        input_dirs=args.input_dirs,
        btc_archive_dir=args.btc_archive_dir,
        out_dir=args.out_dir,
        run_ids=args.run_ids,
    )
    print("AGGREGATE_5_4_DONE", json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
