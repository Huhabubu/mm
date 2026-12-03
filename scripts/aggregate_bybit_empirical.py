#!/usr/bin/env python3
"""Aggregate 42 market-day Bybit empirical outputs into Paper Sections 5.1/5.2/5.3/5.5 tables & figures.

Strictly reads real Kaggle execution outputs (`days/<date>_<symbol>_summary.json` and
`days/<date>_<symbol>_curves.npz`). Never fabricates or manually edits statistics.
Reports positive, negative, and insignificant outcomes transparently.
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
ALL_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")
CORE_MODELS = ("glft", "both_1p0", "defensive_1p0", "risk_side_pause")
SIGNAL_MODELS = ("both_1p0", "defensive_1p0", "risk_side_pause")
HORIZONS = ("100", "500", "1000")
SIGNAL_STRATA = ("all", "threatened", "opposite", "inactive", "signal_unevaluable")


def _mean_valid(vals: list[float | None]) -> tuple[float | None, int]:
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return (float(np.mean(xs)) if xs else None), len(xs)


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames: list[str] = []
    seen: set[str] = set()
    for r in rows:
        for k in r.keys():
            if k not in seen:
                seen.add(k)
                fieldnames.append(k)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def _load_day_summaries(input_dirs: list[Path]) -> tuple[dict[tuple[str, str], dict[str, Any]], dict[tuple[str, str], Path]]:
    summaries: dict[tuple[str, str], dict[str, Any]] = {}
    curve_paths: dict[tuple[str, str], Path] = {}
    for d in input_dirs:
        p = Path(d)
        candidates = list(p.glob("*_summary.json")) + list((p / "days").glob("*_summary.json"))
        for sp in sorted(candidates):
            doc = json.loads(sp.read_text(encoding="utf-8"))
            if doc.get("schema") != "bybit_empirical_v2_day_summary":
                continue
            key = (str(doc["date_utc"]), str(doc["symbol"]).upper())
            summaries[key] = doc
            cp = sp.with_name(sp.name.replace("_summary.json", "_curves.npz"))
            if cp.is_file():
                curve_paths[key] = cp
    return summaries, curve_paths


def _fmt(val: float | None, nd: int = 4) -> str:
    if val is None or not math.isfinite(val):
        return "N/A"
    return f"{val:.{nd}f}"


def _pct(val: float | None, nd: int = 2) -> str:
    if val is None or not math.isfinite(val):
        return "N/A"
    return f"{100.0 * val:.{nd}f}%"


def generate_figures(
    summaries: dict[tuple[str, str], dict[str, Any]],
    curve_paths: dict[tuple[str, str], Path],
    fig_dir: Path,
    symbol_summary_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig_dir.mkdir(parents=True, exist_ok=True)
    meta: dict[str, Any] = {}

    # ---- Figure 3-1: Abnormal spread z = G / sigma distribution across 6 symbols ----
    fig, axes = plt.subplots(2, 3, figsize=(14, 7.5), sharey=False)
    for ax, sym in zip(axes.flat, ALL_SYMBOLS):
        edges = None
        acc_w = None
        tot_w = 0.0
        for dt in ALL_DATES:
            doc = summaries.get((dt, sym))
            if not doc:
                continue
            hist = doc["research"]["empirical_v2"]["signal_health_native_bbo"]["abnormal_spread_distribution_100ms"]["fig31_z_histogram"]
            if edges is None:
                edges = np.asarray(hist["edges"], dtype=np.float64)
                acc_w = np.zeros(len(edges) - 1, dtype=np.float64)
            acc_w += np.asarray(hist["bin_weights"], dtype=np.float64)
            tot_w += float(np.sum(hist["bin_weights"]) + hist["below_min_weight"] + hist["above_max_weight"])
        if edges is not None and tot_w > 0:
            centers = 0.5 * (edges[:-1] + edges[1:])
            widths = np.diff(edges)
            dens = (acc_w / tot_w) / widths
            ax.bar(centers, dens, width=widths * 0.92, color="#3b7ea1", alpha=0.82, edgecolor="#1d3f54", linewidth=0.5)
            ax.axvline(-1.645, color="#c0392b", linestyle="--", linewidth=1.2, label="±1.645σ trigger")
            ax.axvline(1.645, color="#c0392b", linestyle="--", linewidth=1.2)
            ax.axvline(-1.0, color="#7f8c8d", linestyle=":", linewidth=1.0, label="±1.0σ anchor")
            ax.axvline(1.0, color="#7f8c8d", linestyle=":", linewidth=1.0)
            ax.set_xlim(-5.5, 5.5)
        ax.set_title(f"{sym} (7d combined)", fontsize=10, fontweight="bold")
        ax.set_xlabel("Standardized abnormal spread z = G / s_D")
        ax.set_ylabel("Time-weighted density")
        ax.grid(alpha=0.25)
    axes[0, 0].legend(fontsize=8, loc="upper right")
    fig.suptitle("Fig 3-1: Binance–Bybit Standardized Abnormal Spread Distribution (Native BBO, 100ms Grid)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p31 = fig_dir / "fig3_1_abnormal_spread_distribution.png"
    fig.savefig(p31, dpi=160)
    plt.close(fig)
    meta["fig3_1"] = str(p31)

    # ---- Figure 5-1: Typical Days Cumulative Zero-Fee Gross PnL & Inventory (BTC Best + Worst delta day) ----
    # Transparent pre-specified rule: select on BTC (highest liquidity benchmark) the day with
    # (a) highest `both_1p0 - glft` zero-fee gross PnL delta (positive case) AND
    # (b) lowest `both_1p0 - glft` zero-fee gross PnL delta (negative / weakest case).
    btc_deltas: list[tuple[float, str]] = []
    for dt in ALL_DATES:
        doc = summaries.get((dt, "BTC"))
        if not doc or (dt, "BTC") not in curve_paths:
            continue
        s5a = {r["model"]: r for r in doc["research"]["stage5a"]["table"]}
        if "both_1p0" in s5a and "glft" in s5a:
            delta = float(s5a["both_1p0"]["gross_marked_pnl_usdt"]) - float(s5a["glft"]["gross_marked_pnl_usdt"])
            btc_deltas.append((delta, dt))
    btc_deltas.sort()
    if len(btc_deltas) >= 2:
        worst_delta, worst_dt = btc_deltas[0]
        best_delta, best_dt = btc_deltas[-1]
        selected_typical = [
            ("Positive / Best Δ Day (BTC)", best_dt, "BTC", best_delta),
            ("Negative / Worst Δ Day (BTC)", worst_dt, "BTC", worst_delta),
        ]
        meta["typical_days_selection_rule"] = (
            "Explicit symmetric selection on BTC: (1) day with maximum (both_1p0 - glft) zero-fee gross PnL delta "
            f"[{best_dt}, Δ={best_delta:+.4f} USDT] and (2) day with minimum (both_1p0 - glft) zero-fee gross PnL delta "
            f"[{worst_dt}, Δ={worst_delta:+.4f} USDT], displaying both favorable and unfavorable outcomes."
        )
        colors = {"glft": "#2c3e50", "both_1p0": "#1f77b4", "defensive_1p0": "#2ca02c", "risk_side_pause": "#d62728"}
        fig, axes = plt.subplots(2, 2, figsize=(14, 8), sharex="col")
        for col_idx, (label, dt, sym, dlt) in enumerate(selected_typical):
            with np.load(curve_paths[(dt, sym)], allow_pickle=False) as zc:
                ax_pnl = axes[0, col_idx]
                ax_inv = axes[1, col_idx]
                for m in CORE_MODELS:
                    tk = f"curve_{m}_t_s"
                    pk = f"curve_{m}_gross_pnl_usdt"
                    ik = f"curve_{m}_pos_contracts"
                    if tk in zc:
                        t_hr = zc[tk] / 3600.0
                        ax_pnl.plot(t_hr, zc[pk], label=m, color=colors[m], linewidth=1.25, alpha=0.9)
                        ax_inv.plot(t_hr, zc[ik], label=m, color=colors[m], linewidth=0.95, alpha=0.82)
                ax_pnl.axhline(0.0, color="#95a5a6", linewidth=0.8, linestyle="--")
                ax_pnl.set_title(f"{label}: {dt} (Δ both_1p0−glft = {dlt:+.3f} USDT)", fontsize=10, fontweight="bold")
                ax_pnl.set_ylabel("Cumulative Zero-Fee Gross PnL (USDT)")
                ax_pnl.grid(alpha=0.25)
                ax_pnl.legend(fontsize=8, loc="best")
                ax_inv.axhline(0.0, color="#95a5a6", linewidth=0.8, linestyle="--")
                ax_inv.set_xlabel("UTC Hour")
                ax_inv.set_ylabel("Inventory (contracts)")
                ax_inv.grid(alpha=0.25)
        fig.suptitle("Fig 5-1: Typical Days Cumulative Zero-Fee Gross PnL & Inventory Trajectories (Best vs Worst Δ Day)", fontsize=12, fontweight="bold")
        fig.tight_layout(rect=[0, 0, 1, 0.96])
        p51 = fig_dir / "fig5_1_typical_days_pnl_inventory.png"
        fig.savefig(p51, dpi=160)
        plt.close(fig)
        meta["fig5_1"] = str(p51)

    # ---- Figure 5-2: Total Markout Distribution & Left-Tail Zoom (500ms & 1000ms, pooled across BTC 7d) ----
    fig, axes = plt.subplots(2, 2, figsize=(14, 8))
    colors = {"glft": "#2c3e50", "both_1p0": "#1f77b4", "defensive_1p0": "#2ca02c", "risk_side_pause": "#d62728"}
    for row_idx, h in enumerate(("500", "1000")):
        pooled: dict[str, np.ndarray] = {}
        for m in CORE_MODELS:
            chunks = []
            for dt in ALL_DATES:
                cp = curve_paths.get((dt, "BTC"))
                if cp is None:
                    continue
                with np.load(cp, allow_pickle=False) as zc:
                    tm = zc[f"fills_{m}_tm_{h}ms"]
                    fr = zc[f"fills_{m}_fresh_{h}ms"]
                    ok = fr & np.isfinite(tm)
                    if ok.any():
                        chunks.append(tm[ok].astype(np.float64))
            pooled[m] = np.concatenate(chunks) if chunks else np.empty(0)
        if len(pooled["glft"]) > 0:
            p01 = float(np.quantile(pooled["glft"], 0.01))
            p10 = float(np.quantile(pooled["glft"], 0.10))
            p99 = float(np.quantile(pooled["glft"], 0.99))
            bins_full = np.linspace(p01, p99, 80)
            bins_tail = np.linspace(p01, min(0.0, p10 + 1.0), 50)
            ax_full = axes[row_idx, 0]
            ax_tail = axes[row_idx, 1]
            for m in CORE_MODELS:
                if len(pooled[m]):
                    ax_full.hist(pooled[m], bins=bins_full, density=True, histtype="step", linewidth=1.5, color=colors[m], label=f"{m} (mean={np.mean(pooled[m]):+.2f})")
                    tail_vals = pooled[m][pooled[m] <= bins_tail[-1]]
                    if len(tail_vals):
                        ax_tail.hist(tail_vals, bins=bins_tail, density=True, histtype="step", linewidth=1.5, color=colors[m], label=f"{m} (p10={np.quantile(pooled[m], 0.10):+.2f})")
            ax_full.axvline(0.0, color="#7f8c8d", linestyle="--", linewidth=0.9)
            ax_full.axvline(p10, color="#c0392b", linestyle=":", linewidth=1.0, label=f"glft p10={p10:.2f}")
            ax_full.set_title(f"BTC 7d Total Markout ({h}ms) — Full Body (p01..p99)", fontsize=10, fontweight="bold")
            ax_full.set_xlabel("Total Markout (bps)")
            ax_full.set_ylabel("Density")
            ax_full.grid(alpha=0.25)
            ax_full.legend(fontsize=8)
            ax_tail.axvline(p10, color="#c0392b", linestyle=":", linewidth=1.0, label=f"glft p10={p10:.2f}")
            ax_tail.set_title(f"BTC 7d Total Markout ({h}ms) — Left Tail Zoom", fontsize=10, fontweight="bold")
            ax_tail.set_xlabel("Total Markout (bps)")
            ax_tail.set_ylabel("Conditional Tail Density")
            ax_tail.grid(alpha=0.25)
            ax_tail.legend(fontsize=8)
    fig.suptitle("Fig 5-2: Execution-Price Total Markout Distribution & Left-Tail Comparison (BTC, 2026-11-23..29)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p52 = fig_dir / "fig5_2_markout_distribution_and_left_tail.png"
    fig.savefig(p52, dpi=160)
    plt.close(fig)
    meta["fig5_2"] = str(p52)

    # ---- Figure 5-3: Cross-Symbol Δ Gross PnL (bps/turnover) & Δ Total Markout 500ms (bps) ----
    by_sm = {(r["symbol"], r["model"]): r for r in symbol_summary_rows}
    x = np.arange(len(ALL_SYMBOLS))
    w = 0.25
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 5.2))
    m_colors = {"both_1p0": "#1f77b4", "defensive_1p0": "#2ca02c", "risk_side_pause": "#d62728"}
    for idx, m in enumerate(SIGNAL_MODELS):
        d_pnl_bps = []
        d_mo500 = []
        for sym in ALL_SYMBOLS:
            rm = by_sm.get((sym, m), {})
            rg = by_sm.get((sym, "glft"), {})
            v1 = (rm.get("mean_gross_pnl_bps") - rg.get("mean_gross_pnl_bps")) if (rm.get("mean_gross_pnl_bps") is not None and rg.get("mean_gross_pnl_bps") is not None) else 0.0
            v2 = (rm.get("mean_total_markout_500ms_bps") - rg.get("mean_total_markout_500ms_bps")) if (rm.get("mean_total_markout_500ms_bps") is not None and rg.get("mean_total_markout_500ms_bps") is not None) else 0.0
            d_pnl_bps.append(v1)
            d_mo500.append(v2)
        ax1.bar(x + (idx - 1) * w, d_pnl_bps, width=w, label=m, color=m_colors[m], alpha=0.88)
        ax2.bar(x + (idx - 1) * w, d_mo500, width=w, label=m, color=m_colors[m], alpha=0.88)
    for ax, title, yl in (
        (ax1, "Δ Gross PnL per Turnover vs glft (bps, 7d equal-weighted)", "Δ Gross PnL / Turnover (bps)"),
        (ax2, "Δ Total Markout 500ms vs glft (bps, 7d equal-weighted)", "Δ Total Markout 500ms (bps)"),
    ):
        ax.axhline(0.0, color="#34495e", linewidth=1.0)
        ax.set_xticks(x)
        ax.set_xticklabels(ALL_SYMBOLS)
        ax.set_title(title, fontsize=10, fontweight="bold")
        ax.set_ylabel(yl)
        ax.grid(axis="y", alpha=0.25)
        ax.legend(fontsize=8)
    fig.suptitle("Fig 5-3: Cross-Symbol Comparison of Signal Strategies vs Baseline GLFT (Bybit Linear, 2026-11-23..29)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    p53 = fig_dir / "fig5_3_cross_symbol_delta_gross_and_markout.png"
    fig.savefig(p53, dpi=160)
    plt.close(fig)
    meta["fig5_3"] = str(p53)

    return meta


def aggregate_all(input_dirs: list[Path], out_dir: Path) -> dict[str, Any]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summaries, curve_paths = _load_day_summaries(input_dirs)

    # 1. Build flat daily tables
    status_rows: list[dict[str, Any]] = []
    model_day_rows: list[dict[str, Any]] = []
    signal_daily_rows: list[dict[str, Any]] = []
    params_daily_rows: list[dict[str, Any]] = []
    tox_daily_rows: list[dict[str, Any]] = []
    strat_daily_rows: list[dict[str, Any]] = []
    su_daily_rows: list[dict[str, Any]] = []
    audit_daily_rows: list[dict[str, Any]] = []

    for sym in ALL_SYMBOLS:
        for dt in ALL_DATES:
            doc = summaries.get((dt, sym))
            if doc is None:
                status_rows.append({"date_utc": dt, "symbol": sym, "status": "missing"})
                continue
            res = doc["research"]
            emp = res["empirical_v2"]
            sh = emp["signal_health_native_bbo"]
            s5a_map = {r["model"]: r for r in res["stage5a"]["table"]}
            s1_map = res["stage1"]["models"]
            s2_map = res["stage2"]["models"]
            scen = res["effective_parameters"]["scenario"]
            iso_prov = emp["isolation_provenance"]
            iso_cats = [r["isolation_category"] for r in iso_prov["intervals"]]
            par5 = emp["shadow_full_5d_parity"]

            status_rows.append({
                "date_utc": dt,
                "symbol": sym,
                "status": doc["status"],
                "elapsed_s": doc["elapsed_s"],
                "peak_rss_mb": doc["peak_rss_mb"],
                "signal_cache_key": doc["cache"]["signal_cache_key"],
                "maker_cache_key": doc["cache"]["maker_cache_key"],
                "cross_day_seed_sha256": doc["cache"].get("cross_day_seed_sha256") or "",
                "strict_cache_only": doc["cache"].get("strict_cache_only"),
                "accounting_all_closed": all(bool(m.get("accounting_closed")) for m in s1_map.values()),
                "causality_all_passed": all(all(m["causality_checks"].values()) for m in res["models"].values()),
                "shadow_5d_parity_verified": par5["parity_verified"],
                "mechanism_blocked": emp["mechanism_analysis_blocked"],
                "isolation_windows_count": len(iso_prov["intervals"]),
                "isolation_categories": ";".join(iso_cats),
                "four_model_isolation_identical": iso_prov["shared_four_model_isolation_windows_identical"],
                "any_isolation_fill": res["isolation_summary"]["any_model_affected_by_isolation_fill"],
            })

            # Signal health daily row
            sp_bps = sh["abnormal_spread_distribution_100ms"]["gap_bps"]
            sp_z = sh["abnormal_spread_distribution_100ms"]["z_score"]
            dur = sh["episodes"]["duration_ms"]
            sh_row: dict[str, Any] = {
                "date_utc": dt,
                "symbol": sym,
                "evaluable_seconds": sh["session"]["evaluable_seconds"],
                "evaluable_coverage": sh["session"]["evaluable_coverage_fraction"],
                "isolated_seconds": sh["session"]["isolated_seconds"],
                "active_seconds": sh["session"]["active_seconds"],
                "duty_cycle": sh["session"]["duty_cycle"],
                "total_activations": sh["episodes"]["total_activations"],
                "positive_activations": sh["episodes"]["positive_activations"],
                "negative_activations": sh["episodes"]["negative_activations"],
                "duration_mean_ms": dur.get("mean"),
                "duration_p50_ms": (dur.get("quantiles") or {}).get("p50"),
                "duration_p90_ms": (dur.get("quantiles") or {}).get("p90"),
                "gap_bps_mean": sp_bps.get("mean"),
                "gap_bps_std": sp_bps.get("std"),
                "gap_bps_p05": (sp_bps.get("quantiles") or {}).get("p05"),
                "gap_bps_p50": (sp_bps.get("quantiles") or {}).get("p50"),
                "gap_bps_p95": (sp_bps.get("quantiles") or {}).get("p95"),
                "z_std": sp_z.get("std"),
                "z_p05": (sp_z.get("quantiles") or {}).get("p05"),
                "z_p95": (sp_z.get("quantiles") or {}).get("p95"),
                "ties_blocked": sh["filter_counters"]["same_timestamp_ties_blocked"],
            }
            for h in HORIZONS:
                dp = sh["directional_prediction"][h]
                sh_row[f"valid_{h}ms"] = dp["valid_count"]
                sh_row[f"cov_{h}ms"] = dp["coverage_fraction"]
                sh_row[f"same_{h}ms"] = dp["same_direction_rate"]
                sh_row[f"unch_{h}ms"] = dp["unchanged_rate"]
                sh_row[f"opp_{h}ms"] = dp["opposite_direction_rate"]
                sh_row[f"drift_{h}ms_bps"] = dp["mean_directional_drift_bps"]
                sh_row[f"upd_rate_{h}ms"] = dp["future_quote_updated_rate"]
                sh_row[f"same_upd_{h}ms"] = dp["same_direction_rate_given_quote_updated"]
                sh_row[f"drift_upd_{h}ms_bps"] = dp["mean_directional_drift_bps_given_quote_updated"]
            signal_daily_rows.append(sh_row)

            # GLFT params & sizing daily row
            cal_sum = emp["glft_calibration_trajectory"]["summary"]
            params_daily_rows.append({
                "date_utc": dt,
                "symbol": sym,
                "pretrade_mid_usdt": scen["pretrade_mid_usdt"],
                "tick_size": scen["tick"],
                "tick_relative_bps": scen["tick_relative_bps"],
                "lot_size": scen["lot"],
                "min_order_size": scen["min_order_size"],
                "contract_value": scen["ctval"],
                "order_qty": scen["qty"],
                "approx_order_notional_usdt": scen["approx_order_notional_usdt"],
                "position_cap": scen["position_cap"],
                "gamma_code": scen["gamma_code"],
                "cal_updates": emp["glft_calibration_trajectory"]["count"],
                "A_median": (cal_sum.get("A_per_second", {}).get("quantiles") or {}).get("p50"),
                "k_median": (cal_sum.get("k_per_real_tick", {}).get("quantiles") or {}).get("p50"),
                "sigma_median": (cal_sum.get("sigma_tick_per_sqrt_second", {}).get("quantiles") or {}).get("p50"),
                "half_spread_ticks_median": (cal_sum.get("half_spread_ticks", {}).get("quantiles") or {}).get("p50"),
                "skew_ticks_median": (cal_sum.get("skew_ticks_per_contract", {}).get("quantiles") or {}).get("p50"),
            })

            # Audit & 5D shadow parity daily row
            c5 = emp["theoretical_cancel_opportunity_5criteria"]
            audit_daily_rows.append({
                "date_utc": dt,
                "symbol": sym,
                "shadow_5d_parity_verified": par5["parity_verified"],
                "fills_multiset_exact": par5["checks"]["fills_multiset_exact"],
                "order_behavior_exact": par5["checks"]["order_behavior_exact"],
                "inventory_cash_trajectory_exact": par5["checks"]["inventory_cash_trajectory_exact"],
                "final_ledger_exact": par5["checks"]["final_ledger_exact"],
                "common_signal_classification_exact": par5["checks"]["common_signal_classification_exact"],
                "common_signal_mismatches": par5["checks"]["common_signal_details"].get("mismatches"),
                "isolation_windows_count": len(iso_prov["intervals"]),
                "isolation_total_ms": round(sum(r["duration_ms"] for r in iso_prov["intervals"]), 3),
                "isolation_categories": ";".join(iso_cats),
                "four_model_isolation_windows_identical": iso_prov["shared_four_model_isolation_windows_identical"],
                "four_model_intervals_entered_identical": iso_prov["shared_four_model_intervals_entered_identical"],
                "any_isolation_fill": res["isolation_summary"]["any_model_affected_by_isolation_fill"],
                "cancel_opp_threatened": c5.get("threatened_fills"),
                "cancel_opp_cancellable": c5.get("theoretical_pre_fill_cancellable"),
                "cancel_opp_cancellable_and_px_matched": c5.get("theoretical_pre_fill_cancellable_and_price_matched"),
                "cancel_opp_rate": c5.get("theoretical_cancellable_fraction_of_threatened"),
            })

            # 168 Core model-day rows
            for m in CORE_MODELS:
                r5a = s5a_map[m]
                r1 = s1_map[m]
                q2 = s2_map[m]["groups"]
                mobj = res["models"][m]
                fees = r5a["fee_scenarios"]
                mrow: dict[str, Any] = {
                    "date_utc": dt,
                    "symbol": sym,
                    "model": m,
                    "fills": r5a["fills"],
                    "buy_fills": r5a["buy_fills"],
                    "sell_fills": r5a["sell_fills"],
                    "turnover_usdt": r5a["turnover_usdt"],
                    "gross_pnl_usdt": r5a["gross_marked_pnl_usdt"],
                    "gross_pnl_bps": r5a["gross_pnl_bps"],
                    "delta_vs_glft_gross_usdt": r5a.get("delta_vs_glft_gross_usdt"),
                    "delta_vs_glft_fills": r5a.get("delta_vs_glft_fills"),
                    "net_pnl_plus2bps_usdt": fees["maker_plus2p0bps"]["net_pnl_usdt"],
                    "net_pnl_minus0p5bps_usdt": fees["maker_minus0p5bps"]["net_pnl_usdt"],
                    "spread_capture_a_usdt": r1["spread_capture_usdt"],
                    "inventory_pnl_a_usdt": r1["inventory_price_pnl_usdt"],
                    "residual_a_usdt": r1["accounting_residual_a_usdt"],
                    "spread_capture_b_usdt": r1["next_sample_capture_usdt"],
                    "inventory_pnl_b_usdt": r1["next_sample_inventory_pnl_usdt"],
                    "residual_b_usdt": r1["accounting_residual_b_usdt"],
                    "accounting_closed": r1["accounting_closed"],
                    "rms_inventory_contracts": r5a["rms_inventory_contracts"],
                    "pos_std_contracts": r5a["position_std_contracts"],
                    "mean_abs_inventory_contracts": r5a["mean_abs_inventory_contracts"],
                    "max_abs_position_contracts": r5a["max_abs_position_contracts"],
                    "end_position_contracts": r5a["end_position_contracts"],
                    "submits": r5a["submits"],
                    "cancels": r5a["cancels"],
                    "max_ops_per_s": r5a["max_order_ops_per_s"],
                    "iso_fills": mobj["isolation_audit"]["fills_during_isolation_verified"],
                }
                for grp in ("all", "buy", "sell"):
                    for h in HORIZONS:
                        hm = q2[grp]["horizons"][h]
                        tm = hm.get("total_markout") or {}
                        mrow[f"tm_{grp}_{h}ms_mean"] = tm.get("mean_bps")
                        mrow[f"tm_{grp}_{h}ms_nw_mean"] = tm.get("notional_weighted_mean_bps")
                        mrow[f"tm_{grp}_{h}ms_neg_frac"] = tm.get("negative_fraction")
                        mrow[f"tm_{grp}_{h}ms_p10"] = tm.get("p10_bps")
                        mrow[f"tm_{grp}_{h}ms_worst10"] = tm.get("worst10_mean_bps")
                        if grp == "all":
                            mrow[f"tm_all_{h}ms_valid"] = hm.get("total_fresh_count")
                            mrow[f"tm_all_{h}ms_cov"] = hm.get("total_fresh_fraction")
                model_day_rows.append(mrow)

            # Section 5.4 Common signal stratification daily rows
            cs = emp["common_signal_stratification"]["models"]
            for m in CORE_MODELS:
                for h in HORIZONS:
                    for st in SIGNAL_STRATA:
                        blk = cs[m]["horizons"][h][st]
                        tm = blk.get("total_markout") or {}
                        strat_daily_rows.append({
                            "date_utc": dt,
                            "symbol": sym,
                            "model": m,
                            "horizon_ms": int(h),
                            "stratum": st,
                            "fills": blk["fills"],
                            "fill_share": blk.get("fill_share"),
                            "notional_usdt": blk["notional_usdt"],
                            "valid_fills": blk["valid_fills"],
                            "coverage": blk["coverage_fraction"],
                            "tm_mean_bps": tm.get("mean_bps"),
                            "tm_nw_mean_bps": tm.get("notional_weighted_mean_bps"),
                            "tm_neg_frac": tm.get("negative_fraction"),
                            "tm_p10_bps": tm.get("p10_bps"),
                            "tm_worst10_bps": tm.get("worst10_mean_bps"),
                            "normal_toxic_frac": blk["normal_toxic_fraction"],
                            "severe_toxic_frac": blk["severe_toxic_fraction"],
                        })

            # Section 6.2 & 6.3 Toxicity daily rows (if mechanism not blocked)
            if not emp["mechanism_analysis_blocked"]:
                td = emp["toxicity_diagnostics"]["horizons"]
                for h in HORIZONS:
                    th = td[h]
                    nt = th.get("normal_toxicity") or {}
                    sv = th.get("severe_toxicity") or {}
                    tp = th.get("threatened_but_positive") or {}
                    tp_tm = tp.get("total_markout") or {}
                    tox_daily_rows.append({
                        "date_utc": dt,
                        "symbol": sym,
                        "horizon_ms": int(h),
                        "total_glft_fills": th["total_glft_fills"],
                        "evaluated_fills": th["evaluated_fills"],
                        "coverage": th["coverage_fraction"],
                        "excl_missing_quote": th["excluded_missing_future_quote"],
                        "excl_signal_uneval": th["excluded_signal_unevaluable"],
                        "glft_p10_threshold_bps": th["glft_p10_threshold_bps"],
                        "norm_tp": nt.get("tp"), "norm_fp": nt.get("fp"), "norm_fn": nt.get("fn"), "norm_tn": nt.get("tn"),
                        "norm_toxic_frac": nt.get("toxic_fraction"),
                        "norm_precision": nt.get("precision"), "norm_recall": nt.get("recall"),
                        "norm_miss_rate": nt.get("miss_rate"), "norm_fpr": nt.get("fpr"),
                        "norm_false_alarm": nt.get("false_alarm_rate"),
                        "norm_toxic_mean_bps": nt.get("toxic_mean_total_markout_bps"),
                        "sev_tp": sv.get("tp"), "sev_fp": sv.get("fp"), "sev_fn": sv.get("fn"), "sev_tn": sv.get("tn"),
                        "sev_toxic_frac": sv.get("toxic_fraction"),
                        "sev_precision": sv.get("precision"), "sev_recall": sv.get("recall"),
                        "sev_miss_rate": sv.get("miss_rate"), "sev_fpr": sv.get("fpr"),
                        "sev_false_alarm": sv.get("false_alarm_rate"),
                        "sev_toxic_mean_bps": sv.get("toxic_mean_total_markout_bps"),
                        "threatened_pos_count": tp.get("count"),
                        "threatened_pos_frac_warned": tp.get("fraction_of_warned"),
                        "threatened_pos_frac_eval": tp.get("fraction_of_evaluated"),
                        "threatened_pos_mean_bps": tp_tm.get("mean_bps"),
                    })

                # Section 6.5 Shared & unique fills daily rows
                su = emp["shared_and_unique_fills"]["vs_models"]
                for m in SIGNAL_MODELS:
                    if m not in su:
                        continue
                    sm = su[m]
                    for h in HORIZONS:
                        hh = sm["horizons"][h]
                        for bucket in ("shared_baseline_side", "baseline_only", "signal_model_only"):
                            blk = hh[bucket]
                            tm = blk.get("total_markout") or {}
                            su_daily_rows.append({
                                "date_utc": dt,
                                "symbol": sym,
                                "comparison_model": m,
                                "horizon_ms": int(h),
                                "bucket": bucket,
                                "fills": blk["fills"],
                                "notional_usdt": blk["notional_usdt"],
                                "valid_fills": blk["valid_fills"],
                                "tm_mean_bps": tm.get("mean_bps"),
                                "tm_nw_mean_bps": tm.get("notional_weighted_mean_bps"),
                                "tm_p10_bps": tm.get("p10_bps"),
                                "tm_worst10_bps": tm.get("worst10_mean_bps"),
                                "normal_toxic_frac": blk["normal_toxic_fraction"],
                                "severe_toxic_frac": blk["severe_toxic_fraction"],
                                "positive_markout_frac": blk["positive_markout_fraction"],
                                "threatened_fills": sm["signal_distribution"][bucket].get("threatened"),
                                "opposite_fills": sm["signal_distribution"][bucket].get("opposite"),
                                "inactive_fills": sm["signal_distribution"][bucket].get("inactive"),
                                "cancellable_fills": sm["signal_distribution"][bucket].get("threatened_theoretical_cancellable"),
                            })

    # 2. Per-symbol 7-day equal-weighted summaries + Sensitivity subsamples (Section 7.1, 7.2, 7.3)
    subsets = [
        ("all_7_days", set(ALL_DATES)),
        ("excl_1125", set(ALL_DATES) - {"2026-11-25"}),
        ("excl_1125_1126", set(ALL_DATES) - {"2026-11-25", "2026-11-26"}),
    ]
    symbol_summary_rows: list[dict[str, Any]] = []
    sensitivity_rows: list[dict[str, Any]] = []
    signal_by_symbol_rows: list[dict[str, Any]] = []
    tox_by_symbol_rows: list[dict[str, Any]] = []
    strat_by_symbol_rows: list[dict[str, Any]] = []
    su_by_symbol_rows: list[dict[str, Any]] = []

    for sub_name, allowed_dates in subsets:
        for sym in ALL_SYMBOLS:
            for m in CORE_MODELS:
                sub = [r for r in model_day_rows if r["symbol"] == sym and r["model"] == m and r["date_utc"] in allowed_dates]
                if not sub:
                    continue
                deltas = [r["delta_vs_glft_gross_usdt"] for r in sub if r["delta_vs_glft_gross_usdt"] is not None]
                row = {
                    "subsample": sub_name,
                    "symbol": sym,
                    "model": m,
                    "days": len(sub),
                    "mean_gross_pnl_usdt": _mean_valid([r["gross_pnl_usdt"] for r in sub])[0],
                    "mean_delta_vs_glft_gross_usdt": _mean_valid(deltas)[0],
                    "mean_gross_pnl_bps": _mean_valid([r["gross_pnl_bps"] for r in sub])[0],
                    "mean_net_plus2bps_usdt": _mean_valid([r["net_pnl_plus2bps_usdt"] for r in sub])[0],
                    "mean_net_minus0p5bps_usdt": _mean_valid([r["net_pnl_minus0p5bps_usdt"] for r in sub])[0],
                    "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                    "mean_turnover_usdt": _mean_valid([r["turnover_usdt"] for r in sub])[0],
                    "mean_total_markout_100ms_bps": _mean_valid([r["tm_all_100ms_mean"] for r in sub])[0],
                    "mean_total_markout_500ms_bps": _mean_valid([r["tm_all_500ms_mean"] for r in sub])[0],
                    "mean_total_markout_1000ms_bps": _mean_valid([r["tm_all_1000ms_mean"] for r in sub])[0],
                    "mean_tm_500ms_p10_bps": _mean_valid([r["tm_all_500ms_p10"] for r in sub])[0],
                    "mean_tm_500ms_worst10_bps": _mean_valid([r["tm_all_500ms_worst10"] for r in sub])[0],
                    "mean_tm_1000ms_p10_bps": _mean_valid([r["tm_all_1000ms_p10"] for r in sub])[0],
                    "mean_tm_1000ms_worst10_bps": _mean_valid([r["tm_all_1000ms_worst10"] for r in sub])[0],
                    "mean_rms_inventory": _mean_valid([r["rms_inventory_contracts"] for r in sub])[0],
                    "mean_submits": _mean_valid([r["submits"] for r in sub])[0],
                    "mean_cancels": _mean_valid([r["cancels"] for r in sub])[0],
                    "max_ops_per_s_max": max(int(r["max_ops_per_s"]) for r in sub),
                    "improved_days_vs_glft": sum(1 for d in deltas if d > 0) if m != "glft" else 0,
                    "worsened_days_vs_glft": sum(1 for d in deltas if d < 0) if m != "glft" else 0,
                }
                sensitivity_rows.append(row)
                if sub_name == "all_7_days":
                    symbol_summary_rows.append(row)

    # Signal health by symbol (7d equal-weighted)
    for sym in list(ALL_SYMBOLS) + ["ALL_6_SYMBOLS"]:
        sub = signal_daily_rows if sym == "ALL_6_SYMBOLS" else [r for r in signal_daily_rows if r["symbol"] == sym]
        if not sub:
            continue
        r_out: dict[str, Any] = {
            "symbol": sym,
            "market_days": len(sub),
            "mean_activations_per_day": _mean_valid([r["total_activations"] for r in sub])[0],
            "mean_pos_activations": _mean_valid([r["positive_activations"] for r in sub])[0],
            "mean_neg_activations": _mean_valid([r["negative_activations"] for r in sub])[0],
            "mean_duty_cycle": _mean_valid([r["duty_cycle"] for r in sub])[0],
            "mean_duration_p50_ms": _mean_valid([r["duration_p50_ms"] for r in sub])[0],
            "mean_evaluable_coverage": _mean_valid([r["evaluable_coverage"] for r in sub])[0],
            "mean_gap_bps_std": _mean_valid([r["gap_bps_std"] for r in sub])[0],
        }
        for h in HORIZONS:
            r_out[f"same_{h}ms"] = _mean_valid([r[f"same_{h}ms"] for r in sub])[0]
            r_out[f"unch_{h}ms"] = _mean_valid([r[f"unch_{h}ms"] for r in sub])[0]
            r_out[f"opp_{h}ms"] = _mean_valid([r[f"opp_{h}ms"] for r in sub])[0]
            r_out[f"drift_{h}ms_bps"] = _mean_valid([r[f"drift_{h}ms_bps"] for r in sub])[0]
            r_out[f"cov_{h}ms"] = _mean_valid([r[f"cov_{h}ms"] for r in sub])[0]
            r_out[f"upd_rate_{h}ms"] = _mean_valid([r[f"upd_rate_{h}ms"] for r in sub])[0]
        signal_by_symbol_rows.append(r_out)

    # Toxicity by symbol & horizon (day equal-weighted over computable days!)
    for sym in list(ALL_SYMBOLS) + ["ALL_6_SYMBOLS"]:
        for h in (100, 500, 1000):
            sub = [r for r in tox_daily_rows if r["horizon_ms"] == h and (sym == "ALL_6_SYMBOLS" or r["symbol"] == sym)]
            if not sub:
                continue
            r_out = {"symbol": sym, "horizon_ms": h, "market_days": len(sub)}
            for col in (
                "glft_p10_threshold_bps", "coverage",
                "norm_toxic_frac", "norm_precision", "norm_recall", "norm_miss_rate", "norm_fpr", "norm_false_alarm",
                "sev_toxic_frac", "sev_precision", "sev_recall", "sev_miss_rate", "sev_fpr", "sev_false_alarm",
                "threatened_pos_frac_warned", "threatened_pos_mean_bps",
            ):
                mval, nval = _mean_valid([r[col] for r in sub])
                r_out[col] = mval
                if col in ("norm_precision", "norm_recall", "sev_precision", "sev_recall"):
                    r_out[f"{col}_valid_days"] = nval
            tox_by_symbol_rows.append(r_out)

    # Common signal stratification by symbol (500ms & 1000ms)
    for sym in list(ALL_SYMBOLS) + ["ALL_6_SYMBOLS"]:
        for m in CORE_MODELS:
            for h in (500, 1000):
                for st in SIGNAL_STRATA:
                    sub = [
                        r for r in strat_daily_rows
                        if r["model"] == m and r["horizon_ms"] == h and r["stratum"] == st
                        and (sym == "ALL_6_SYMBOLS" or r["symbol"] == sym)
                    ]
                    if not sub:
                        continue
                    strat_by_symbol_rows.append({
                        "symbol": sym, "model": m, "horizon_ms": h, "stratum": st, "market_days": len(sub),
                        "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                        "mean_fill_share": _mean_valid([r["fill_share"] for r in sub])[0],
                        "mean_tm_bps": _mean_valid([r["tm_mean_bps"] for r in sub])[0],
                        "mean_tm_p10_bps": _mean_valid([r["tm_p10_bps"] for r in sub])[0],
                        "mean_tm_worst10_bps": _mean_valid([r["tm_worst10_bps"] for r in sub])[0],
                        "mean_normal_toxic_frac": _mean_valid([r["normal_toxic_frac"] for r in sub])[0],
                        "mean_severe_toxic_frac": _mean_valid([r["severe_toxic_frac"] for r in sub])[0],
                    })

    # Shared & unique fills by symbol (500ms & 1000ms)
    for sym in list(ALL_SYMBOLS) + ["ALL_6_SYMBOLS"]:
        for m in SIGNAL_MODELS:
            for h in (500, 1000):
                for bkt in ("shared_baseline_side", "baseline_only", "signal_model_only"):
                    sub = [
                        r for r in su_daily_rows
                        if r["comparison_model"] == m and r["horizon_ms"] == h and r["bucket"] == bkt
                        and (sym == "ALL_6_SYMBOLS" or r["symbol"] == sym)
                    ]
                    if not sub:
                        continue
                    su_by_symbol_rows.append({
                        "symbol": sym, "comparison_model": m, "horizon_ms": h, "bucket": bkt, "market_days": len(sub),
                        "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                        "mean_tm_bps": _mean_valid([r["tm_mean_bps"] for r in sub])[0],
                        "mean_tm_p10_bps": _mean_valid([r["tm_p10_bps"] for r in sub])[0],
                        "mean_normal_toxic_frac": _mean_valid([r["normal_toxic_frac"] for r in sub])[0],
                        "mean_severe_toxic_frac": _mean_valid([r["severe_toxic_frac"] for r in sub])[0],
                        "mean_positive_markout_frac": _mean_valid([r["positive_markout_frac"] for r in sub])[0],
                        "mean_threatened_fills": _mean_valid([r["threatened_fills"] for r in sub])[0],
                    })

    # Write all CSV artifacts
    _write_csv(out_dir / "market_day_status_42.csv", status_rows)
    _write_csv(out_dir / "core_model_days_168.csv", model_day_rows)
    _write_csv(out_dir / "signal_health_daily_42.csv", signal_daily_rows)
    _write_csv(out_dir / "signal_health_by_symbol.csv", signal_by_symbol_rows)
    _write_csv(out_dir / "glft_params_and_sizing_42.csv", params_daily_rows)
    _write_csv(out_dir / "toxicity_diagnostics_daily_42.csv", tox_daily_rows)
    _write_csv(out_dir / "toxicity_by_symbol.csv", tox_by_symbol_rows)
    _write_csv(out_dir / "common_signal_stratification_daily.csv", strat_daily_rows)
    _write_csv(out_dir / "common_signal_stratification_by_symbol.csv", strat_by_symbol_rows)
    _write_csv(out_dir / "shared_and_unique_fills_daily.csv", su_daily_rows)
    _write_csv(out_dir / "shared_and_unique_fills_by_symbol.csv", su_by_symbol_rows)
    _write_csv(out_dir / "audit_and_shadow_parity_42.csv", audit_daily_rows)
    _write_csv(out_dir / "symbol_7day_summary.csv", symbol_summary_rows)
    _write_csv(out_dir / "sensitivity_subsamples.csv", sensitivity_rows)

    fig_meta = generate_figures(summaries, curve_paths, out_dir / "figures", symbol_summary_rows)

    # Render concise, zero-hand-typed Markdown empirical report covering Paper 5.1, 5.2, 5.3, 5.5
    md_lines: list[str] = [
        "# Bybit 优先实验组：信号有效性检验与核心模型批量回测实证报告",
        "",
        "> 全部统计数值由 42 个市场日 Kaggle 实跑产物（`days/*_summary.json`、`*_curves.npz`）自动计算汇总，未经任何手工改写。严格使用已验收 84 份解耦 v2 缓存（cache-only，零原始行情下载/重转换）；`2026-11-30` 留出集未触碰；未开展 5.4 方向对照或参数寻优。",
        "",
        "## 1. 执行完整性与审计检查（Section 9.1 & 9.9）",
        f"- 已汇总市场日数：**{len(summaries)} / 42**（核心模型日 **{len(model_day_rows)} / 168**，影子回放 **{len(audit_daily_rows)} / 42**）。",
        f"- 会计闭合通过：**{sum(1 for r in status_rows if r.get('accounting_all_closed'))} / {len(summaries)}**；因果检查通过：**{sum(1 for r in status_rows if r.get('causality_all_passed'))} / {len(summaries)}**；五维影子一致性通过：**{sum(1 for r in status_rows if r.get('shadow_5d_parity_verified'))} / {len(summaries)}**；四模型共享一致异常隔离：**{sum(1 for r in status_rows if r.get('four_model_isolation_identical'))} / {len(summaries)}**。",
        "",
        "## 2. 轻量原生 BBO 信号体检汇总（论文 5.1 节，表 5-1）",
        "",
        "| 币种 | 日数 | 日均激活次数 | 激活时间占比 | 500ms 同向率 | 500ms 无变化 | 500ms 反向率 | 500ms 均值漂移 (bps) | 1000ms 同向率 | 1000ms 均值漂移 (bps) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for r in signal_by_symbol_rows:
        md_lines.append(
            f"| `{r['symbol']}` | {r['market_days']} | {_fmt(r['mean_activations_per_day'], 1)} "
            f"| {_pct(r['mean_duty_cycle'], 3)} | {_pct(r['same_500ms'])} | {_pct(r['unch_500ms'])} "
            f"| {_pct(r['opp_500ms'])} | {_fmt(r['drift_500ms_bps'], 3)} "
            f"| {_pct(r['same_1000ms'])} | {_fmt(r['drift_1000ms_bps'], 3)} |"
        )
    md_lines.extend([
        "",
        "## 3. 四核心模型逐币种七日等权汇总（论文 5.2 & 5.5 节）",
        "",
        "| 币种 | 模型 | 日数 | 日均毛损益 (USDT) | Δ vs glft (USDT) | 单位成交额毛损益 (bps) | 日均成交笔数 | TM 500ms (bps) | TM 1000ms (bps) | 500ms Worst10 (bps) | RMS 库存 | 改善/恶化日数 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|",
    ])
    for r in symbol_summary_rows:
        imp_str = "-" if r["model"] == "glft" else f"{r['improved_days_vs_glft']} / {r['worsened_days_vs_glft']}"
        md_lines.append(
            f"| `{r['symbol']}` | `{r['model']}` | {r['days']} | {_fmt(r['mean_gross_pnl_usdt'], 3)} "
            f"| {_fmt(r['mean_delta_vs_glft_gross_usdt'], 3)} | {_fmt(r['mean_gross_pnl_bps'], 3)} "
            f"| {_fmt(r['mean_fills'], 1)} | {_fmt(r['mean_total_markout_500ms_bps'], 3)} "
            f"| {_fmt(r['mean_total_markout_1000ms_bps'], 3)} | {_fmt(r['mean_tm_500ms_worst10_bps'], 3)} "
            f"| {_fmt(r['mean_rms_inventory'], 3)} | {imp_str} |"
        )
    md_lines.extend([
        "",
        "## 4. 基准 GLFT 毒性成交识别能力（论文 5.3 节，500ms 主期限，按日等权）",
        "",
        "| 币种 | 日均 glft p10 (bps) | 普通毒单占比 | 普通 Precision | 普通 Recall | 普通 FPR | 严重毒单占比 | 严重 Precision | 严重 Recall | 受威胁但正 Markout 占预警比 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for r in tox_by_symbol_rows:
        if r["horizon_ms"] != 500:
            continue
        md_lines.append(
            f"| `{r['symbol']}` | {_fmt(r['glft_p10_threshold_bps'], 3)} | {_pct(r['norm_toxic_frac'])} "
            f"| {_pct(r['norm_precision'])} | {_pct(r['norm_recall'])} | {_pct(r['norm_fpr'])} "
            f"| {_pct(r['sev_toxic_frac'])} | {_pct(r['sev_precision'])} | {_pct(r['sev_recall'])} "
            f"| {_pct(r['threatened_pos_frac_warned'])} |"
        )
    md_lines.extend([
        "",
        "## 5. 异常样本敏感性对照（Section 7.3：全 7 日 vs 剔除 11-25 vs 剔除 11-25 & 11-26）",
        "",
        "| 子样本 | 币种 | 模型 | 日数 | 日均毛损益 (USDT) | Δ vs glft (USDT) | 单位成交额毛损益 (bps) | TM 500ms (bps) |",
        "|---|---|---|---:|---:|---:|---:|---:|",
    ])
    for r in sensitivity_rows:
        if r["model"] in ("glft", "both_1p0", "defensive_1p0", "risk_side_pause"):
            md_lines.append(
                f"| `{r['subsample']}` | `{r['symbol']}` | `{r['model']}` | {r['days']} "
                f"| {_fmt(r['mean_gross_pnl_usdt'], 3)} | {_fmt(r['mean_delta_vs_glft_gross_usdt'], 3)} "
                f"| {_fmt(r['mean_gross_pnl_bps'], 3)} | {_fmt(r['mean_total_markout_500ms_bps'], 3)} |"
            )
    md_lines.extend([
        "",
        "## 6. 图表与典型日选择规则",
        f"- 典型日选择规则：{fig_meta.get('typical_days_selection_rule', 'N/A')}",
        "- 图表输出目录：`figures/`（含 `fig3_1_abnormal_spread_distribution.png`、`fig5_1_typical_days_pnl_inventory.png`、`fig5_2_markout_distribution_and_left_tail.png`、`fig5_3_cross_symbol_delta_gross_and_markout.png`）。",
        "",
    ])
    (out_dir / "EMPIRICAL_FINAL_REPORT.md").write_text("\n".join(md_lines), encoding="utf-8")

    summary_json = {
        "market_days_loaded": len(summaries),
        "core_model_days": len(model_day_rows),
        "figures": fig_meta,
        "all_accounting_closed": all(bool(r.get("accounting_all_closed")) for r in status_rows if r.get("status") == "complete"),
        "all_causality_passed": all(bool(r.get("causality_all_passed")) for r in status_rows if r.get("status") == "complete"),
        "all_shadow_5d_parity_verified": all(bool(r.get("shadow_5d_parity_verified")) for r in status_rows if r.get("status") == "complete"),
        "all_four_model_isolation_identical": all(bool(r.get("four_model_isolation_identical")) for r in status_rows if r.get("status") == "complete"),
    }
    (out_dir / "aggregation_summary.json").write_text(
        json.dumps(summary_json, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    return summary_json


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-dirs", nargs="+", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    args = ap.parse_args(argv)
    res = aggregate_all(args.input_dirs, args.out_dir)
    print("AGGREGATE_DONE", json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
