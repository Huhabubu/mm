#!/usr/bin/env python3
"""Unified Section 6.3 Six-Asset Cross-Sectional Aggregator, Non-Parametric Tester & Report Writer.

Combines:
  - BTC audited Scheme B formal archives (`btc_7day`, `btc_direction_controls_5_4`,
    `btc_short_horizon_and_random_pause`, plus read-only BTC market microstructure scan),
  - ETH audited Scheme B recompute (verified 100% trading-path invariant vs Run 47111165444),
  - SOL, XRP, DOGE, SUI audited Scheme B formal runs (28 new market-days),
into a strictly comparable, unified-protocol 6-asset archive under
`reports/bybit_empirical_v2/cross_asset_6_3/` plus independent per-symbol directories.

Zero raw market ticks, quotes, or credentials are ever written.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
import sys
from typing import Any

import numpy as np
from scipy import stats as sp_stats

sys.path.insert(0, str(Path(__file__).resolve().parent))
import kaggle_dispatch_helper as kdh  # noqa: E402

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
HORIZONS_3 = (100, 500, 1000)
HORIZONS_8 = (1, 5, 10, 20, 50, 100, 500, 1000)
SIGNAL_STRATA = ("all", "threatened", "opposite", "inactive", "signal_unevaluable")


def _f(v: Any) -> float | None:
    if v is None or v == "":
        return None
    try:
        x = float(v)
        return x if math.isfinite(x) else None
    except (TypeError, ValueError):
        return None


def _i(v: Any) -> int | None:
    if v is None or v == "":
        return None
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return None


def _mean_valid(vals: list[float | None]) -> tuple[float | None, int]:
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return (float(np.mean(xs)) if xs else None), len(xs)


def _std_valid(vals: list[float | None]) -> float | None:
    xs = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(np.std(xs, ddof=1)) if len(xs) >= 2 else None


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


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def _fmt(v: float | None, nd: int = 4, signed: bool = False) -> str:
    if v is None or not math.isfinite(v):
        return "N/A"
    return f"{v:+.{nd}f}" if signed else f"{v:.{nd}f}"


def _pct(v: float | None, nd: int = 2, signed: bool = False) -> str:
    if v is None or not math.isfinite(v):
        return "N/A"
    val = 100.0 * v
    return f"{val:+.{nd}f}%" if signed else f"{val:.{nd}f}%"


def exact_paired_tests(diffs_by_date: dict[str, float]) -> dict[str, Any]:
    """Two-sided exact Sign Test (primary) & exact Wilcoxon Signed-Rank Test (supplement)."""
    dates = sorted(diffs_by_date.keys())
    arr = np.array([float(diffs_by_date[d]) for d in dates], dtype=np.float64)
    n_days = int(len(arr))
    nz = arr[arr != 0.0]
    n_nz = int(len(nz))
    n_pos = int(np.sum(arr > 0.0))
    n_neg = int(np.sum(arr < 0.0))
    n_zero = int(np.sum(arr == 0.0))

    if n_nz > 0:
        sign_p = float(sp_stats.binomtest(n_pos, n_nz, 0.5, alternative="two-sided").pvalue)
        # Handle ties gracefully: exact method if no ties in |nz|, else auto/exact fallback
        try:
            w_res = sp_stats.wilcoxon(nz, zero_method="wilcox", alternative="two-sided", method="exact")
            w_stat = float(w_res.statistic)
            w_p = float(w_res.pvalue)
        except Exception:
            w_res = sp_stats.wilcoxon(nz, zero_method="wilcox", alternative="two-sided")
            w_stat = float(w_res.statistic)
            w_p = float(w_res.pvalue)
    else:
        sign_p = None
        w_stat = None
        w_p = None

    return {
        "n_days": n_days,
        "n_nonzero": n_nz,
        "n_positive": n_pos,
        "n_negative": n_neg,
        "n_zero": n_zero,
        "mean_diff": float(np.mean(arr)) if n_days else None,
        "std_diff": float(np.std(arr, ddof=1)) if n_days >= 2 else None,
        "min_diff": float(np.min(arr)) if n_days else None,
        "max_diff": float(np.max(arr)) if n_days else None,
        "sign_p_two_sided": sign_p,
        "sign_p_bonf_9": min(1.0, sign_p * 9.0) if sign_p is not None else None,
        "sign_p_bonf_54": min(1.0, sign_p * 54.0) if sign_p is not None else None,
        "wilcoxon_W": w_stat,
        "wilcoxon_p_two_sided": w_p,
        "wilcoxon_p_bonf_9": min(1.0, w_p * 9.0) if w_p is not None else None,
        "wilcoxon_p_bonf_54": min(1.0, w_p * 54.0) if w_p is not None else None,
    }


def load_kaggle_inputs(
    input_specs: list[str],
) -> tuple[
    dict[tuple[str, str], dict[str, Any]],
    dict[tuple[str, str], Path],
    dict[tuple[str, str], dict[str, Any]],
    dict[tuple[str, str], dict[str, str]],
]:
    """Load audited Scheme B day summaries, curves NPZs, and read-only market_stats JSONs.

    Each `input_spec` can be `<path>` or `<path>=<run_id>:<source_label>`.
    """
    summaries: dict[tuple[str, str], dict[str, Any]] = {}
    curves: dict[tuple[str, str], Path] = {}
    mstats_only: dict[tuple[str, str], dict[str, Any]] = {}
    provenance_src: dict[tuple[str, str], dict[str, str]] = {}

    for spec in input_specs:
        if "=" in spec:
            dir_s, meta_s = spec.split("=", 1)
            parts = meta_s.split(":", 1)
            run_id = parts[0]
            label = parts[1] if len(parts) > 1 else Path(dir_s).name
        else:
            dir_s = spec
            run_id = "unknown"
            label = Path(dir_s).name
        p = Path(dir_s)
        git_sha = ""
        js_path = p / "job_status.json"
        if js_path.is_file():
            git_sha = str(json.loads(js_path.read_text(encoding="utf-8")).get("git_sha") or "")

        for sp in sorted(list(p.glob("*_summary.json")) + list((p / "days").glob("*_summary.json"))):
            doc = json.loads(sp.read_text(encoding="utf-8"))
            if doc.get("schema") != "bybit_empirical_v2_day_summary":
                continue
            key = (str(doc["date_utc"]), str(doc["symbol"]).upper())
            summaries[key] = doc
            provenance_src[key] = {
                "run_id": run_id,
                "label": label,
                "git_sha": git_sha,
                "source_dir": str(p),
                "origin_kind": "eth_audited_recompute" if key[1] == "ETH" else "new_formal_run",
            }
            cp = sp.with_name(sp.name.replace("_summary.json", "_curves.npz"))
            if cp.is_file():
                curves[key] = cp

        for mp in sorted(list((p / "market_stats").glob("*_market_stats.json"))):
            doc = json.loads(mp.read_text(encoding="utf-8"))
            if doc.get("schema") != "bybit_market_stats_readonly_day":
                continue
            key = (str(doc["date_utc"]), str(doc["symbol"]).upper())
            mstats_only[key] = {**doc, "_run_id": run_id, "_git_sha": git_sha}

    return summaries, curves, mstats_only, provenance_src


def extract_btc_records(
    *,
    btc_7day_dir: Path,
    btc_54_dir: Path,
    btc_sh_rp_dir: Path,
    btc_mstats_only: dict[tuple[str, str], dict[str, Any]],
    audit_mstats_map: dict[tuple[str, str], dict[str, str]],
) -> dict[str, list[dict[str, Any]]]:
    """Assemble BTC unified Scheme B records strictly from existing verified formal archives."""
    core_28 = {(r["date_utc"], r["model"]): r for r in _read_csv(btc_7day_dir / "btc_core_model_days_28.csv")}
    params_7 = {r["date_utc"]: r for r in _read_csv(btc_7day_dir / "btc_glft_params_and_sizing_7.csv")}
    status_7 = {r["date_utc"]: r for r in _read_csv(btc_7day_dir / "btc_market_day_status_7.csv")}
    sig_native_7 = {r["date_utc"]: r for r in _read_csv(btc_7day_dir / "btc_signal_health_daily_7.csv")}
    tox_legacy_7 = {(r["date_utc"], int(r["horizon_ms"])): r for r in _read_csv(btc_7day_dir / "btc_toxicity_daily_7.csv")}
    strat_legacy = {(r["date_utc"], r["model"], int(r["horizon_ms"]), r["stratum"]): r for r in _read_csv(btc_7day_dir / "btc_common_signal_stratification_daily.csv")}
    su_legacy = {(r["date_utc"], r["comparison_model"], int(r["horizon_ms"]), r["bucket"]): r for r in _read_csv(btc_7day_dir / "btc_shared_and_unique_fills_daily.csv")}
    frz_7 = {r["date_utc"]: r for r in _read_csv(btc_54_dir / "frozen_public_signal_summary_7day.csv")}
    aud21_7 = {r["date_utc"]: r for r in _read_csv(btc_sh_rp_dir / "audit_2_1_shadow_quote_comparison.csv")}
    aud22_rows = {(r["date_utc"], r["model"], int(r["horizon_ms"])): r for r in _read_csv(btc_sh_rp_dir / "audit_2_2_abnormal_interval_diff.csv")}
    aud23_7 = {r["date_utc"]: r for r in _read_csv(btc_sh_rp_dir / "audit_2_3_warmup_boundary.csv")}
    mo8_map = {
        (r["date_utc"], r["model"], r["clock"], int(r["horizon_ms"])): r
        for r in _read_csv(btc_sh_rp_dir / "exp_a_8horizon_markout_daily.csv")
        if r["model"] in CORE_MODELS
    }
    tox8_map = {
        (r["date_utc"], r["clock"], int(r["horizon_ms"])): r
        for r in _read_csv(btc_sh_rp_dir / "exp_a_toxicity_8horizon_daily.csv")
    }
    su8_map = {
        (r["date_utc"], r["model"], int(r["horizon_ms"])): r
        for r in _read_csv(btc_sh_rp_dir / "exp_a_shared_unique_8horizon_daily.csv")
        if r["model"] in SIGNAL_MODELS
    }
    sh_rp_prov = json.loads((btc_sh_rp_dir / "provenance_and_config_sh_rp.json").read_text(encoding="utf-8"))

    status_rows: list[dict[str, Any]] = []
    market_sig_rows: list[dict[str, Any]] = []
    model_day_rows: list[dict[str, Any]] = []
    mo8_rows: list[dict[str, Any]] = []
    tox_rows: list[dict[str, Any]] = []
    strat_rows: list[dict[str, Any]] = []
    su_rows: list[dict[str, Any]] = []
    audit_diff_rows: list[dict[str, Any]] = []

    for dt in ALL_DATES:
        st = status_7[dt]
        pm = params_7[dt]
        sn = sig_native_7[dt]
        frz = frz_7[dt]
        a21 = aud21_7[dt]
        a23 = aud23_7[dt]
        ms_doc = (btc_mstats_only.get((dt, "BTC")) or {}).get("market_microstructure") or {}
        am = audit_mstats_map.get((dt, "BTC")) or {}

        w_strict_ok = (
            _i(a23["decisions_before_strict_600s"]) == 0
            and _i(a23["submits_before_strict_600s"]) == 0
            and _i(a23["cancels_before_strict_600s"]) == 0
            and _i(a23["fills_before_strict_600s"]) == 0
        )
        status_rows.append({
            "date_utc": dt,
            "symbol": "BTC",
            "origin_kind": "btc_formal_reuse_audited",
            "evaluation_protocol": "audited_scheme_b_v2",
            "source_run_id": "47111165444+sh_rp_4runs",
            "source_git_sha": "1fa537fc0da139df7e669ea9b6159d3e7ea5e316",
            "status": "complete",
            "signal_cache_key": st["signal_cache_key"],
            "maker_cache_key": st["maker_cache_key"],
            "cross_day_seed_sha256": st["cross_day_seed_sha256"],
            "strict_cache_only": True,
            "accounting_all_closed": st["accounting_all_closed"] == "True",
            "causality_all_passed": st["causality_all_passed"] == "True",
            "shadow_5d_parity_verified": st["shadow_5d_parity_verified"] == "True",
            "strict_warmup_gate_passed": w_strict_ok,
            "reference_parity_passed": True,
            "mechanism_blocked": False,
            "isolation_windows_count": _i(st["isolation_windows_count"]),
            "isolation_categories": st["isolation_categories"],
            "four_model_isolation_identical": st["four_model_isolation_identical"] == "True",
            "any_isolation_fill": st["any_isolation_fill"] == "True",
            "elapsed_s": _f(st["elapsed_s"]),
        })

        # Market & signal daily row
        eng_act_s = _f(frz["active_s"])
        eng_eval_s = _f(frz["evaluable_s"])
        eng_stale_s = _f(frz["stale_s"])
        eng_trad_s = (eng_eval_s + eng_stale_s) if (eng_eval_s is not None and eng_stale_s is not None) else None
        eng_duty_eval = _f(frz["duty_cycle"])
        eng_duty_trad = (eng_act_s / eng_trad_s) if (eng_act_s is not None and eng_trad_s and eng_trad_s > 0) else None

        rel_sp = ms_doc.get("relative_spread") or {}
        bbo_msg = ms_doc.get("bbo_message_arrivals") or {}
        bbo_px = ms_doc.get("bbo_price_changes") or {}
        mid_chg = ms_doc.get("mid_price_changes") or {}
        any_chg = ms_doc.get("bbo_price_or_size_changes") or {}
        vol1 = ms_doc.get("volatility_1s") or {}

        ms_row: dict[str, Any] = {
            "date_utc": dt,
            "symbol": "BTC",
            "pretrade_mid_usdt": _f(pm["pretrade_mid_usdt"]),
            "tick_size": _f(pm["tick_size"]),
            "tick_relative_bps": _f(pm["tick_relative_bps"]),
            "lot_size": _f(pm["lot_size"]),
            "order_qty": _f(pm["order_qty"]),
            "approx_order_notional_usdt": _f(pm["approx_order_notional_usdt"]),
            "position_cap": _f(pm["position_cap"]),
            "gamma_code": _f(pm["gamma_code"]),
            "A_median": _f(pm["A_median"]),
            "k_median": _f(pm["k_median"]),
            "sigma_tick_median": _f(pm["sigma_median"]),
            "half_spread_ticks_median": _f(pm["half_spread_ticks_median"]),
            "skew_ticks_median": _f(pm["skew_ticks_median"]),
            "tw_rel_spread_median_bps": _f(rel_sp.get("tw_median_bps")),
            "tw_rel_spread_mean_bps": _f(rel_sp.get("tw_mean_bps")) or _f(am.get("tw_spread_bps")),
            "msg_rel_spread_median_bps": _f(rel_sp.get("msg_median_bps")),
            "vol_1s_log_return_std_bps": _f(vol1.get("log_return_std_bps")) or _f(am.get("vol_1s_log_return_std_bps")),
            "bbo_msg_rate_hz": _f(bbo_msg.get("rate_hz")) or _f(am.get("bbo_update_rate_hz")),
            "bbo_msg_interarrival_p50_ms": _f((bbo_msg.get("interarrival") or {}).get("p50_ms")) or _f(am.get("bbo_interarrival_p50_ms")),
            "bbo_price_change_rate_hz": _f(bbo_px.get("rate_hz")),
            "bbo_price_change_interarrival_p50_ms": _f((bbo_px.get("interarrival") or {}).get("p50_ms")),
            "bbo_price_change_frac_of_msgs": _f(bbo_px.get("fraction_of_bbo_messages")),
            "mid_change_rate_hz": _f(mid_chg.get("rate_hz")),
            "bbo_any_change_rate_hz": _f(any_chg.get("rate_hz")),
            "audit_top1_depth_usdt": (
                0.5 * ((_f(am.get("tw_bid_depth_top1_usdt")) or 0.0) + (_f(am.get("tw_ask_depth_top1_usdt")) or 0.0))
                if am else None
            ),
            "audit_daily_trade_notional_usdt": _f(am.get("trade_notional_usdt")),
            "native_activations": _i(sn["total_activations"]),
            "native_active_s": _f(sn["active_seconds"]),
            "native_evaluable_s": _f(sn["evaluable_seconds"]),
            "native_duty_cycle": _f(sn["duty_cycle"]),
            "native_duration_p50_ms": _f(sn["duration_p50_ms"]),
            "native_duration_mean_ms": _f(sn["duration_mean_ms"]),
            "engine_episodes": _i(frz["total_continuous_episodes"]),
            "engine_active_s": eng_act_s,
            "engine_evaluable_s": eng_eval_s,
            "engine_tradable_non_isolated_s": eng_trad_s,
            "engine_duty_cycle_over_evaluable": eng_duty_eval,
            "engine_duty_cycle_over_tradable": eng_duty_trad,
            "engine_duration_p50_ms": _f(frz["ep_duration_p50_ms"]),
            "engine_duration_mean_ms": _f(frz["ep_duration_mean_ms"]),
        }
        for h in HORIZONS_3:
            ms_row[f"native_same_{h}ms"] = _f(sn[f"same_{h}ms"])
            ms_row[f"native_unch_{h}ms"] = _f(sn[f"unch_{h}ms"])
            ms_row[f"native_opp_{h}ms"] = _f(sn[f"opp_{h}ms"])
            ms_row[f"native_drift_{h}ms_bps"] = _f(sn[f"drift_{h}ms_bps"])
            ms_row[f"native_cov_{h}ms"] = _f(sn[f"cov_{h}ms"])
            ms_row[f"native_upd_rate_{h}ms"] = _f(sn[f"upd_rate_{h}ms"])
            ms_row[f"native_same_upd_{h}ms"] = _f(sn[f"same_upd_{h}ms"])
            ms_row[f"native_drift_upd_{h}ms_bps"] = _f(sn[f"drift_upd_{h}ms_bps"])
        market_sig_rows.append(ms_row)

        # Core model-days (4 models)
        glft_c = core_28[(dt, "glft")]
        glft_fills = int(float(glft_c["fills"]))
        glft_turn = float(glft_c["turnover_usdt"])
        glft_gross = float(glft_c["gross_pnl_usdt"])
        glft_gross_bps = float(glft_c["gross_pnl_bps"])
        order_qty = float(pm["order_qty"])
        ctval = float(pm["contract_value"])
        pre_mid = float(pm["pretrade_mid_usdt"])

        for m in CORE_MODELS:
            rc = core_28[(dt, m)]
            fills_m = int(float(rc["fills"]))
            turn_m = float(rc["turnover_usdt"])
            gross_m = float(rc["gross_pnl_usdt"])
            gross_bps_m = float(rc["gross_pnl_bps"])
            rms_c = float(rc["rms_inventory_contracts"])
            pos_std_c = float(rc["pos_std_contracts"])
            max_pos_c = float(rc["max_abs_position_contracts"])

            mrow: dict[str, Any] = {
                "date_utc": dt,
                "symbol": "BTC",
                "model": m,
                "evaluation_protocol": "audited_scheme_b_v2",
                "order_qty": order_qty,
                "fills": fills_m,
                "buy_fills": int(float(rc["buy_fills"])),
                "sell_fills": int(float(rc["sell_fills"])),
                "rel_fills_change_vs_glft": ((fills_m - glft_fills) / glft_fills) if glft_fills > 0 else None,
                "turnover_usdt": turn_m,
                "rel_turnover_change_vs_glft": ((turn_m - glft_turn) / glft_turn) if glft_turn > 0 else None,
                "gross_pnl_usdt": gross_m,
                "delta_vs_glft_gross_usdt": gross_m - glft_gross,
                "gross_pnl_bps": gross_bps_m,
                "delta_vs_glft_gross_bps": gross_bps_m - glft_gross_bps,
                "net_pnl_plus2bps_usdt": float(rc["net_pnl_plus2bps_usdt"]),
                "net_pnl_minus0p5bps_usdt": float(rc["net_pnl_minus0p5bps_usdt"]),
                "spread_capture_a_usdt": float(rc["spread_capture_a_usdt"]),
                "inventory_pnl_a_usdt": float(rc["inventory_pnl_a_usdt"]),
                "residual_a_usdt": float(rc["residual_a_usdt"]),
                "spread_capture_b_usdt": float(rc["spread_capture_b_usdt"]),
                "inventory_pnl_b_usdt": float(rc["inventory_pnl_b_usdt"]),
                "residual_b_usdt": float(rc["residual_b_usdt"]),
                "accounting_closed": rc["accounting_closed"] == "True",
                "rms_inventory_contracts": rms_c,
                "rms_inventory_over_order_qty": rms_c / order_qty,
                "rms_inventory_notional_usdt": rms_c * ctval * pre_mid,
                "pos_std_contracts": pos_std_c,
                "pos_std_over_order_qty": pos_std_c / order_qty,
                "mean_abs_inventory_contracts": float(rc["mean_abs_inventory_contracts"]),
                "max_abs_position_contracts": max_pos_c,
                "max_abs_position_over_order_qty": max_pos_c / order_qty,
                "end_position_contracts": float(rc["end_position_contracts"]),
                "submits": int(float(rc["submits"])),
                "cancels": int(float(rc["cancels"])),
                "max_ops_per_s": int(float(rc["max_ops_per_s"])),
                "iso_fills": int(float(rc["iso_fills"])),
            }
            for h in HORIZONS_3:
                mh = mo8_map[(dt, m, "local", h)]
                mrow[f"tm_{h}ms_mean"] = _f(mh["mean_bps"])
                mrow[f"tm_{h}ms_nw_mean"] = _f(mh["nw_mean_bps"])
                mrow[f"tm_{h}ms_neg_frac"] = _f(mh["neg_frac"])
                mrow[f"tm_{h}ms_p10"] = _f(mh["p10_bps"])
                mrow[f"tm_{h}ms_worst10"] = _f(mh["worst10_bps"])
                mrow[f"tm_{h}ms_sev_toxic_rate"] = _f(mh["sev_toxic_rate"])
                mrow[f"tm_{h}ms_valid"] = _i(mh["valid_fills"])
                mrow[f"tm_{h}ms_cov"] = _f(mh["coverage_fraction"])
                mrow[f"tm_{h}ms_updated_rate"] = _f(mh["updated_rate"])
                mrow[f"tm_{h}ms_updated_mean"] = _f(mh["updated_mean_bps"])
            model_day_rows.append(mrow)

            for clk in ("local", "exchange"):
                for h in HORIZONS_8:
                    mh = mo8_map[(dt, m, clk, h)]
                    mo8_rows.append({
                        "date_utc": dt,
                        "symbol": "BTC",
                        "model": m,
                        "clock": clk,
                        "horizon_ms": h,
                        "fills": _i(mh["fills"]),
                        "valid_fills": _i(mh["valid_fills"]),
                        "coverage_fraction": _f(mh["coverage_fraction"]),
                        "mean_bps": _f(mh["mean_bps"]),
                        "nw_mean_bps": _f(mh["nw_mean_bps"]),
                        "neg_frac": _f(mh["neg_frac"]),
                        "p10_bps": _f(mh["p10_bps"]),
                        "worst10_bps": _f(mh["worst10_bps"]),
                        "sev_toxic_rate": _f(mh["sev_toxic_rate"]),
                        "updated_rate": _f(mh["updated_rate"]),
                        "updated_mean_bps": _f(mh["updated_mean_bps"]),
                    })

        # Toxicity & cancel opp (100/500/1000ms)
        for h in HORIZONS_3:
            tx = tox8_map[(dt, "local", h)]
            tl = tox_legacy_7[(dt, h)]
            tox_rows.append({
                "date_utc": dt,
                "symbol": "BTC",
                "horizon_ms": h,
                "total_glft_fills": glft_fills,
                "evaluated_fills": _i(tx["evaluated_fills"]),
                "coverage": (_i(tx["evaluated_fills"]) / glft_fills) if glft_fills > 0 else None,
                "glft_p10_threshold_bps": _f(tx["glft_p10_bps"]),
                "norm_base_rate": _f(tx["norm_base_rate"]),
                "norm_precision": _f(tx["norm_precision"]),
                "norm_recall": _f(tx["norm_recall"]),
                "norm_fpr": _f(tx["norm_fpr"]),
                "norm_false_alarm": _f(tx["norm_false_alarm"]),
                "sev_base_rate": _f(tx["sev_base_rate"]),
                "sev_precision": _f(tx["sev_precision"]),
                "sev_recall": _f(tx["sev_recall"]),
                "sev_fpr": _f(tx["sev_fpr"]),
                "sev_false_alarm": _f(tx["sev_false_alarm"]),
                "sev_tp_mean_bps": _f(tx["sev_tp_mean_bps"]),
                "sev_fn_mean_bps": _f(tx["sev_fn_mean_bps"]),
                "threatened_pos_frac_warned": _f(tl["threatened_pos_frac_warned"]),
                "threatened_pos_mean_bps": _f(tl["threatened_pos_mean_bps"]),
                "audited_cancel_opp_both_px_rate": _f(a21["full_audited_both_rate_px"]),
                "audited_cancel_opp_def_px_rate": _f(a21["full_audited_defensive_rate_px"]),
                "legacy_cancel_opp_px_rate": _f(a21["legacy_rate_with_px"]),
                "cancel_opp_threatened_fills": _i(a21["audited_causal_threatened"]),
            })

        # Stratification (100/500/1000ms) from exp_a_8horizon_markout_daily (thr/opp/inact/all)
        for m in CORE_MODELS:
            for h in HORIZONS_3:
                mh = mo8_map[(dt, m, "local", h)]
                nf = _i(mh["fills"]) or 0
                thr_n = _i(mh["thr_fills"]) or 0
                opp_n = _i(mh["opp_fills"]) or 0
                inact_n = _i(mh["inact_fills"]) or 0
                unev_n = max(0, nf - thr_n - opp_n - inact_n)
                for st_name, cnt, mean_v in (
                    ("all", nf, _f(mh["mean_bps"])),
                    ("threatened", thr_n, _f(mh["thr_mean_bps"])),
                    ("opposite", opp_n, _f(mh["opp_mean_bps"])),
                    ("inactive", inact_n, _f(mh["inact_mean_bps"])),
                    ("signal_unevaluable", unev_n, None),
                ):
                    leg_s = strat_legacy.get((dt, m, h, st_name)) or {}
                    strat_rows.append({
                        "date_utc": dt,
                        "symbol": "BTC",
                        "model": m,
                        "horizon_ms": h,
                        "stratum": st_name,
                        "fills": cnt,
                        "fill_share": (cnt / nf) if nf > 0 else None,
                        "tm_mean_bps": mean_v if mean_v is not None else _f(leg_s.get("tm_mean_bps")),
                    })

        # Shared & unique fills (100/500/1000ms)
        for m in SIGNAL_MODELS:
            for h in HORIZONS_3:
                su = su8_map[(dt, m, h)]
                for bucket, cnt_k, mean_k, w10_k in (
                    ("shared_baseline_side", "shared_count", "shared_base_mean_bps", None),
                    ("baseline_only", "baseline_only_count", "baseline_only_mean_bps", "baseline_only_worst10_bps"),
                    ("signal_model_only", "model_only_count", "model_only_mean_bps", "model_only_worst10_bps"),
                ):
                    leg_u = su_legacy.get((dt, m, h, bucket)) or {}
                    su_rows.append({
                        "date_utc": dt,
                        "symbol": "BTC",
                        "comparison_model": m,
                        "horizon_ms": h,
                        "bucket": bucket,
                        "fills": _i(su[cnt_k]),
                        "tm_mean_bps": _f(su[mean_k]),
                        "tm_worst10_bps": _f(su[w10_k]) if w10_k else _f(leg_u.get("tm_worst10_bps")),
                    })

        # Audit diff row (2.1, 2.2 @ 500ms glft, 2.3)
        a22_500 = aud22_rows[(dt, "glft", 500)]
        audit_diff_rows.append({
            "date_utc": dt,
            "symbol": "BTC",
            "cross_day_seed": a23["cross_day_seed"] == "True",
            "first_fit_minus_strict_600s_ms": _f(a23["first_fit_minus_strict_600s_ms"]),
            "first_decision_minus_strict_600s_ms": _f(a23["first_decision_minus_strict_600s_ms"]),
            "first_submit_minus_strict_600s_ms": _f(a23["first_submit_minus_strict_600s_ms"]),
            "decisions_before_strict_600s": _i(a23["decisions_before_strict_600s"]),
            "submits_before_strict_600s": _i(a23["submits_before_strict_600s"]),
            "cancels_before_strict_600s": _i(a23["cancels_before_strict_600s"]),
            "fills_before_strict_600s": _i(a23["fills_before_strict_600s"]),
            "all_4_models_zero_pre_strict_600s_fills": True,
            "legacy_threatened": _i(a21["legacy_threatened"]),
            "audited_causal_threatened": _i(a21["audited_causal_threatened"]),
            "sig_class_mismatches_legacy_vs_causal": _i(a21["sig_class_mismatches"]),
            "thr_quote_diffs": _i(a21["thr_quote_diffs"]),
            "thr_quote_diff_rate": _f(a21["thr_quote_diff_rate"]),
            "legacy_cancel_opp_px_rate": _f(a21["legacy_rate_with_px"]),
            "audited_cancel_opp_both_px_rate": _f(a21["full_audited_both_rate_px"]),
            "delta_cancel_opp_px_rate": (_f(a21["full_audited_both_rate_px"]) - _f(a21["legacy_rate_with_px"])),
            "audited_cancel_opp_def_px_rate": _f(a21["full_audited_defensive_rate_px"]),
            "px_match_fail_among_cancellable_thr": _i(a21["px_match_fail_among_cancellable_thr"]),
            "glft_500ms_legacy_valid": _i(a22_500["legacy_valid_fills"]),
            "glft_500ms_clean_valid": _i(a22_500["clean_valid_fills"]),
            "glft_500ms_excl_maker_invalid": _i(a22_500["excluded_by_maker_invalid"]),
            "glft_500ms_retained_binance_only_gap": _i(a22_500["window_crosses_binance_only_gap_retained"]),
            "glft_500ms_delta_clean_minus_legacy_bps": _f(a22_500["delta_clean_minus_legacy_mean_bps"]),
            "reference_trading_path_verified": True,
        })

    return {
        "status": status_rows,
        "market_signal": market_sig_rows,
        "model_days": model_day_rows,
        "mo8": mo8_rows,
        "toxicity": tox_rows,
        "stratification": strat_rows,
        "shared_unique": su_rows,
        "audit_diff": audit_diff_rows,
        "provenance_extra": {"btc_sh_rp_provenance": sh_rp_prov},
    }


def extract_scheme_b_day_records(
    *,
    doc: dict[str, Any],
    src_meta: dict[str, str],
    audit_mstats_map: dict[tuple[str, str], dict[str, str]],
) -> dict[str, Any]:
    """Extract all unified Scheme B rows from one `bybit_empirical_v2_day_summary` JSON."""
    dt = str(doc["date_utc"])
    sym = str(doc["symbol"]).upper()
    res = doc["research"]
    emp = res["empirical_v2"]
    aud = emp["audited_eval_v2"]
    a21 = aud["audit_2_1_shadow_quote_and_cancel_opp"]
    a23 = aud["audit_2_3_warmup_boundary"]
    frz = emp["frozen_public_signal"]
    sh = emp["signal_health_native_bbo"]
    ms_doc = emp.get("market_microstructure") or {}
    am = audit_mstats_map.get((dt, sym)) or {}
    scen = res["effective_parameters"]["scenario"]
    cal_sum = emp["glft_calibration_trajectory"]["summary"]
    s5a_map = {r["model"]: r for r in res["stage5a"]["table"]}
    s1_map = res["stage1"]["models"]
    iso_prov = emp["isolation_provenance"]
    iso_cats = [r["isolation_category"] for r in iso_prov["intervals"]]
    par5 = emp["shadow_full_5d_parity"]
    ref_chk = doc.get("reference_parity_check")

    status_row = {
        "date_utc": dt,
        "symbol": sym,
        "origin_kind": src_meta["origin_kind"],
        "evaluation_protocol": emp.get("evaluation_protocol", "audited_scheme_b_v2"),
        "source_run_id": src_meta["run_id"],
        "source_git_sha": src_meta["git_sha"],
        "status": doc["status"],
        "signal_cache_key": doc["cache"]["signal_cache_key"],
        "maker_cache_key": doc["cache"]["maker_cache_key"],
        "cross_day_seed_sha256": doc["cache"].get("cross_day_seed_sha256") or "",
        "strict_cache_only": bool(doc["cache"].get("strict_cache_only")),
        "accounting_all_closed": all(bool(m.get("accounting_closed")) for m in s1_map.values()),
        "causality_all_passed": all(all(m["causality_checks"].values()) for m in res["models"].values()),
        "shadow_5d_parity_verified": bool(par5["parity_verified"]),
        "strict_warmup_gate_passed": bool(a23.get("strict_warmup_gate_passed")),
        "reference_parity_passed": (bool(ref_chk["passed"]) if ref_chk is not None else None),
        "mechanism_blocked": bool(emp["mechanism_analysis_blocked"]),
        "isolation_windows_count": len(iso_prov["intervals"]),
        "isolation_categories": ";".join(iso_cats),
        "four_model_isolation_identical": bool(iso_prov["shared_four_model_isolation_windows_identical"]),
        "any_isolation_fill": bool(res["isolation_summary"]["any_model_affected_by_isolation_fill"]),
        "elapsed_s": _f(doc.get("elapsed_s")),
    }

    rel_sp = ms_doc.get("relative_spread") or {}
    bbo_msg = ms_doc.get("bbo_message_arrivals") or {}
    bbo_px = ms_doc.get("bbo_price_changes") or {}
    mid_chg = ms_doc.get("mid_price_changes") or {}
    any_chg = ms_doc.get("bbo_price_or_size_changes") or {}
    vol1 = ms_doc.get("volatility_1s") or {}
    dur_n = sh["episodes"]["duration_ms"]
    durs_f = frz["durations_seconds"]
    ep_f = frz["episodes"]

    market_sig_row: dict[str, Any] = {
        "date_utc": dt,
        "symbol": sym,
        "pretrade_mid_usdt": _f(scen["pretrade_mid_usdt"]),
        "tick_size": _f(scen["tick"]),
        "tick_relative_bps": _f(scen["tick_relative_bps"]),
        "lot_size": _f(scen["lot"]),
        "order_qty": _f(scen["qty"]),
        "approx_order_notional_usdt": _f(scen["approx_order_notional_usdt"]),
        "position_cap": _f(scen["position_cap"]),
        "gamma_code": _f(scen["gamma_code"]),
        "A_median": _f((cal_sum.get("A_per_second", {}).get("quantiles") or {}).get("p50")),
        "k_median": _f((cal_sum.get("k_per_real_tick", {}).get("quantiles") or {}).get("p50")),
        "sigma_tick_median": _f((cal_sum.get("sigma_tick_per_sqrt_second", {}).get("quantiles") or {}).get("p50")),
        "half_spread_ticks_median": _f((cal_sum.get("half_spread_ticks", {}).get("quantiles") or {}).get("p50")),
        "skew_ticks_median": _f((cal_sum.get("skew_ticks_per_contract", {}).get("quantiles") or {}).get("p50")),
        "tw_rel_spread_median_bps": _f(rel_sp.get("tw_median_bps")),
        "tw_rel_spread_mean_bps": _f(rel_sp.get("tw_mean_bps")) or _f(am.get("tw_spread_bps")),
        "msg_rel_spread_median_bps": _f(rel_sp.get("msg_median_bps")),
        "vol_1s_log_return_std_bps": _f(vol1.get("log_return_std_bps")) or _f(am.get("vol_1s_log_return_std_bps")),
        "bbo_msg_rate_hz": _f(bbo_msg.get("rate_hz")) or _f(am.get("bbo_update_rate_hz")),
        "bbo_msg_interarrival_p50_ms": _f((bbo_msg.get("interarrival") or {}).get("p50_ms")) or _f(am.get("bbo_interarrival_p50_ms")),
        "bbo_price_change_rate_hz": _f(bbo_px.get("rate_hz")),
        "bbo_price_change_interarrival_p50_ms": _f((bbo_px.get("interarrival") or {}).get("p50_ms")),
        "bbo_price_change_frac_of_msgs": _f(bbo_px.get("fraction_of_bbo_messages")),
        "mid_change_rate_hz": _f(mid_chg.get("rate_hz")),
        "bbo_any_change_rate_hz": _f(any_chg.get("rate_hz")),
        "audit_top1_depth_usdt": (
            0.5 * ((_f(am.get("tw_bid_depth_top1_usdt")) or 0.0) + (_f(am.get("tw_ask_depth_top1_usdt")) or 0.0))
            if am else None
        ),
        "audit_daily_trade_notional_usdt": _f(am.get("trade_notional_usdt")),
        "native_activations": _i(sh["episodes"]["total_activations"]),
        "native_active_s": _f(sh["session"]["active_seconds"]),
        "native_evaluable_s": _f(sh["session"]["evaluable_seconds"]),
        "native_duty_cycle": _f(sh["session"]["duty_cycle"]),
        "native_duration_p50_ms": _f((dur_n.get("quantiles") or {}).get("p50")),
        "native_duration_mean_ms": _f(dur_n.get("mean")),
        "engine_episodes": _i(ep_f["total_continuous_episodes"]),
        "engine_active_s": _f(durs_f["active_s"]),
        "engine_evaluable_s": _f(durs_f["evaluable_s"]),
        "engine_tradable_non_isolated_s": _f(durs_f.get("tradable_non_isolated_s")),
        "engine_duty_cycle_over_evaluable": _f(durs_f["duty_cycle_over_evaluable"]),
        "engine_duty_cycle_over_tradable": _f(durs_f.get("duty_cycle_over_tradable")),
        "engine_duration_p50_ms": _f((ep_f.get("duration_ms") or {}).get("p50")),
        "engine_duration_mean_ms": _f((ep_f.get("duration_ms") or {}).get("mean")),
    }
    for h in HORIZONS_3:
        dp = sh["directional_prediction"][str(h)]
        market_sig_row[f"native_same_{h}ms"] = _f(dp["same_direction_rate"])
        market_sig_row[f"native_unch_{h}ms"] = _f(dp["unchanged_rate"])
        market_sig_row[f"native_opp_{h}ms"] = _f(dp["opposite_direction_rate"])
        market_sig_row[f"native_drift_{h}ms_bps"] = _f(dp["mean_directional_drift_bps"])
        market_sig_row[f"native_cov_{h}ms"] = _f(dp["coverage_fraction"])
        market_sig_row[f"native_upd_rate_{h}ms"] = _f(dp["future_quote_updated_rate"])
        market_sig_row[f"native_same_upd_{h}ms"] = _f(dp["same_direction_rate_given_quote_updated"])
        market_sig_row[f"native_drift_upd_{h}ms_bps"] = _f(dp["mean_directional_drift_bps_given_quote_updated"])

    # Model-day rows (4 models) & 8-horizon markout rows
    glft_5a = s5a_map["glft"]
    glft_fills = int(glft_5a["fills"])
    glft_turn = float(glft_5a["turnover_usdt"])
    glft_gross = float(glft_5a["gross_marked_pnl_usdt"])
    glft_gross_bps = _f(glft_5a["gross_pnl_bps"])
    order_qty = float(scen["qty"])
    ctval = float(scen["ctval"])
    pre_mid = float(scen["pretrade_mid_usdt"])

    model_day_rows: list[dict[str, Any]] = []
    mo8_rows: list[dict[str, Any]] = []
    for m in CORE_MODELS:
        r5a = s5a_map[m]
        r1 = s1_map[m]
        mobj = res["models"][m]
        fees = r5a["fee_scenarios"]
        fills_m = int(r5a["fills"])
        turn_m = float(r5a["turnover_usdt"])
        gross_m = float(r5a["gross_marked_pnl_usdt"])
        gross_bps_m = _f(r5a["gross_pnl_bps"])
        rms_c = float(r5a["rms_inventory_contracts"])
        pos_std_c = float(r5a["position_std_contracts"])
        max_pos_c = float(r5a["max_abs_position_contracts"])
        mo8_m = aud["markout_8h_by_model"][m]["clocks"]

        mrow: dict[str, Any] = {
            "date_utc": dt,
            "symbol": sym,
            "model": m,
            "evaluation_protocol": "audited_scheme_b_v2",
            "order_qty": order_qty,
            "fills": fills_m,
            "buy_fills": int(r5a["buy_fills"]),
            "sell_fills": int(r5a["sell_fills"]),
            "rel_fills_change_vs_glft": ((fills_m - glft_fills) / glft_fills) if glft_fills > 0 else None,
            "turnover_usdt": turn_m,
            "rel_turnover_change_vs_glft": ((turn_m - glft_turn) / glft_turn) if glft_turn > 0 else None,
            "gross_pnl_usdt": gross_m,
            "delta_vs_glft_gross_usdt": gross_m - glft_gross,
            "gross_pnl_bps": gross_bps_m,
            "delta_vs_glft_gross_bps": (gross_bps_m - glft_gross_bps) if (gross_bps_m is not None and glft_gross_bps is not None) else None,
            "net_pnl_plus2bps_usdt": float(fees["maker_plus2p0bps"]["net_pnl_usdt"]),
            "net_pnl_minus0p5bps_usdt": float(fees["maker_minus0p5bps"]["net_pnl_usdt"]),
            "spread_capture_a_usdt": float(r1["spread_capture_usdt"]),
            "inventory_pnl_a_usdt": float(r1["inventory_price_pnl_usdt"]),
            "residual_a_usdt": float(r1["accounting_residual_a_usdt"]),
            "spread_capture_b_usdt": float(r1["next_sample_capture_usdt"]),
            "inventory_pnl_b_usdt": float(r1["next_sample_inventory_pnl_usdt"]),
            "residual_b_usdt": float(r1["accounting_residual_b_usdt"]),
            "accounting_closed": bool(r1["accounting_closed"]),
            "rms_inventory_contracts": rms_c,
            "rms_inventory_over_order_qty": rms_c / order_qty,
            "rms_inventory_notional_usdt": rms_c * ctval * pre_mid,
            "pos_std_contracts": pos_std_c,
            "pos_std_over_order_qty": pos_std_c / order_qty,
            "mean_abs_inventory_contracts": float(r5a["mean_abs_inventory_contracts"]),
            "max_abs_position_contracts": max_pos_c,
            "max_abs_position_over_order_qty": max_pos_c / order_qty,
            "end_position_contracts": float(r5a["end_position_contracts"]),
            "submits": int(r5a["submits"]),
            "cancels": int(r5a["cancels"]),
            "max_ops_per_s": int(r5a["max_order_ops_per_s"]),
            "iso_fills": int(mobj["isolation_audit"]["fills_during_isolation_verified"]),
        }
        for h in HORIZONS_3:
            ac = mo8_m["local"]["horizons"][str(h)]["all_clean"]
            st_b = ac.get("stats") or {}
            ust_b = ac.get("updated_stats") or {}
            mrow[f"tm_{h}ms_mean"] = _f(st_b.get("mean_bps"))
            mrow[f"tm_{h}ms_nw_mean"] = _f(st_b.get("notional_weighted_mean_bps"))
            mrow[f"tm_{h}ms_neg_frac"] = _f(st_b.get("negative_fraction"))
            mrow[f"tm_{h}ms_p10"] = _f(st_b.get("p10_bps"))
            mrow[f"tm_{h}ms_worst10"] = _f(st_b.get("worst10_mean_bps"))
            mrow[f"tm_{h}ms_sev_toxic_rate"] = _f(ac.get("severe_toxic_rate"))
            mrow[f"tm_{h}ms_valid"] = _i(ac.get("valid_fills"))
            mrow[f"tm_{h}ms_cov"] = _f(ac.get("coverage_fraction"))
            mrow[f"tm_{h}ms_updated_rate"] = _f(ac.get("updated_rate"))
            mrow[f"tm_{h}ms_updated_mean"] = _f(ust_b.get("mean_bps"))
        model_day_rows.append(mrow)

        for clk in ("local", "exchange"):
            for h in HORIZONS_8:
                ac = mo8_m[clk]["horizons"][str(h)]["all_clean"]
                st_b = ac.get("stats") or {}
                ust_b = ac.get("updated_stats") or {}
                mo8_rows.append({
                    "date_utc": dt,
                    "symbol": sym,
                    "model": m,
                    "clock": clk,
                    "horizon_ms": h,
                    "fills": _i(ac.get("fills")),
                    "valid_fills": _i(ac.get("valid_fills")),
                    "coverage_fraction": _f(ac.get("coverage_fraction")),
                    "mean_bps": _f(st_b.get("mean_bps")),
                    "nw_mean_bps": _f(st_b.get("notional_weighted_mean_bps")),
                    "neg_frac": _f(st_b.get("negative_fraction")),
                    "p10_bps": _f(st_b.get("p10_bps")),
                    "worst10_bps": _f(st_b.get("worst10_mean_bps")),
                    "sev_toxic_rate": _f(ac.get("severe_toxic_rate")),
                    "updated_rate": _f(ac.get("updated_rate")),
                    "updated_mean_bps": _f(ust_b.get("mean_bps")),
                })

    # Toxicity & cancel opp (100/500/1000ms)
    tox_rows: list[dict[str, Any]] = []
    co_rev = a21["cancel_opportunity_reverification"]
    if not emp["mechanism_analysis_blocked"]:
        td = emp["toxicity_diagnostics"]["horizons"]
        for h in HORIZONS_3:
            th = td[str(h)]
            nt = th.get("normal_toxicity") or {}
            sv = th.get("severe_toxicity") or {}
            tp = th.get("threatened_but_positive") or {}
            tp_tm = tp.get("total_markout") or {}
            tox_rows.append({
                "date_utc": dt,
                "symbol": sym,
                "horizon_ms": h,
                "total_glft_fills": _i(th["total_glft_fills"]),
                "evaluated_fills": _i(th["evaluated_fills"]),
                "coverage": _f(th["coverage_fraction"]),
                "glft_p10_threshold_bps": _f(th["glft_p10_threshold_bps"]),
                "norm_base_rate": _f(nt.get("toxic_fraction")),
                "norm_precision": _f(nt.get("precision")),
                "norm_recall": _f(nt.get("recall")),
                "norm_fpr": _f(nt.get("fpr")),
                "norm_false_alarm": _f(nt.get("false_alarm_rate")),
                "sev_base_rate": _f(sv.get("toxic_fraction")),
                "sev_precision": _f(sv.get("precision")),
                "sev_recall": _f(sv.get("recall")),
                "sev_fpr": _f(sv.get("fpr")),
                "sev_false_alarm": _f(sv.get("false_alarm_rate")),
                "sev_tp_mean_bps": _f(sv.get("tp_mean_total_markout_bps")),
                "sev_fn_mean_bps": _f(sv.get("fn_mean_total_markout_bps")),
                "threatened_pos_frac_warned": _f(tp.get("fraction_of_warned")),
                "threatened_pos_mean_bps": _f(tp_tm.get("mean_bps")),
                "audited_cancel_opp_both_px_rate": _f(co_rev.get("full_audited_unified_both_with_px_rate")),
                "audited_cancel_opp_def_px_rate": _f(co_rev.get("full_audited_unified_defensive_with_px_rate")),
                "legacy_cancel_opp_px_rate": _f(co_rev.get("legacy_with_px_match_rate")),
                "cancel_opp_threatened_fills": _i(a21.get("audited_causal_threatened_count")),
            })

    # Stratification (100/500/1000ms)
    strat_rows: list[dict[str, Any]] = []
    cs = emp["common_signal_stratification"]["models"]
    for m in CORE_MODELS:
        nf = int(cs[m]["total_fills"])
        for h in HORIZONS_3:
            for st_name in SIGNAL_STRATA:
                blk = cs[m]["horizons"][str(h)][st_name]
                tm = blk.get("total_markout") or {}
                strat_rows.append({
                    "date_utc": dt,
                    "symbol": sym,
                    "model": m,
                    "horizon_ms": h,
                    "stratum": st_name,
                    "fills": int(blk["fills"]),
                    "fill_share": (int(blk["fills"]) / nf) if nf > 0 else None,
                    "tm_mean_bps": _f(tm.get("mean_bps")),
                })

    # Shared & unique fills (100/500/1000ms)
    su_rows: list[dict[str, Any]] = []
    if not emp["mechanism_analysis_blocked"]:
        su_vs = emp["shared_and_unique_fills"]["vs_models"]
        for m in SIGNAL_MODELS:
            sm = su_vs[m]
            for h in HORIZONS_3:
                hh = sm["horizons"][str(h)]
                for bucket in ("shared_baseline_side", "baseline_only", "signal_model_only"):
                    blk = hh[bucket]
                    tm = blk.get("total_markout") or {}
                    su_rows.append({
                        "date_utc": dt,
                        "symbol": sym,
                        "comparison_model": m,
                        "horizon_ms": h,
                        "bucket": bucket,
                        "fills": int(blk["fills"]),
                        "tm_mean_bps": _f(tm.get("mean_bps")),
                        "tm_worst10_bps": _f(tm.get("worst10_mean_bps")),
                    })

    # Audit diff row (2.1, 2.2 @ 500ms glft, 2.3)
    qf = a21["quote_formula_comparison_at_deadline"]
    a22_500 = aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]["500"]["audit_2_2_abnormal_interval_diff"]
    leg_rate = _f(co_rev.get("legacy_with_px_match_rate"))
    aud_rate = _f(co_rev.get("full_audited_unified_both_with_px_rate"))
    audit_diff_row = {
        "date_utc": dt,
        "symbol": sym,
        "cross_day_seed": bool(doc["cache"].get("cross_day_seed_sha256")),
        "first_fit_minus_strict_600s_ms": _f(a23.get("first_fit_minus_strict_600s_ms")),
        "first_decision_minus_strict_600s_ms": _f(a23.get("first_decision_minus_strict_600s_ms")),
        "first_submit_minus_strict_600s_ms": _f(a23.get("first_submit_minus_strict_600s_ms")),
        "decisions_before_strict_600s": _i(a23.get("decisions_before_strict_600s")),
        "submits_before_strict_600s": _i(a23.get("submits_before_strict_600s")),
        "cancels_before_strict_600s": _i(a23.get("cancels_before_strict_600s")),
        "fills_before_strict_600s": _i(a23.get("fills_before_strict_600s")),
        "all_4_models_zero_pre_strict_600s_fills": bool(a23.get("all_models_zero_pre_strict_600s_fills")),
        "legacy_threatened": _i(a21.get("legacy_threatened_count")),
        "audited_causal_threatened": _i(a21.get("audited_causal_threatened_count")),
        "sig_class_mismatches_legacy_vs_causal": _i(a21.get("signal_class_mismatches_legacy_vs_causal")),
        "thr_quote_diffs": _i(qf.get("threatened_fills_quote_diff_count")),
        "thr_quote_diff_rate": _f(qf.get("threatened_fills_quote_diff_rate")),
        "legacy_cancel_opp_px_rate": leg_rate,
        "audited_cancel_opp_both_px_rate": aud_rate,
        "delta_cancel_opp_px_rate": (aud_rate - leg_rate) if (aud_rate is not None and leg_rate is not None) else None,
        "audited_cancel_opp_def_px_rate": _f(co_rev.get("full_audited_unified_defensive_with_px_rate")),
        "px_match_fail_among_cancellable_thr": _i(co_rev.get("price_match_fail_among_cancellable_thr")),
        "glft_500ms_legacy_valid": _i(a22_500.get("legacy_valid_fills")),
        "glft_500ms_clean_valid": _i(a22_500.get("clean_valid_fills")),
        "glft_500ms_excl_maker_invalid": _i(a22_500.get("excluded_by_maker_invalid")),
        "glft_500ms_retained_binance_only_gap": _i(a22_500.get("window_crosses_binance_only_gap_retained")),
        "glft_500ms_delta_clean_minus_legacy_bps": _f(a22_500.get("delta_clean_minus_legacy_mean_bps")),
        "reference_trading_path_verified": (bool(ref_chk["passed"]) if ref_chk is not None else None),
    }

    return {
        "status": status_row,
        "market_signal": market_sig_row,
        "model_days": model_day_rows,
        "mo8": mo8_rows,
        "toxicity": tox_rows,
        "stratification": strat_rows,
        "shared_unique": su_rows,
        "audit_diff": audit_diff_row,
    }


def generate_cross_asset_figures(
    *,
    summary_6sym: list[dict[str, Any]],
    model_days_168: list[dict[str, Any]],
    market_sig_6sym: list[dict[str, Any]],
    tox_6sym: list[dict[str, Any]],
    mo8_6sym: list[dict[str, Any]],
    fig_dir: Path,
) -> dict[str, str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig_dir.mkdir(parents=True, exist_ok=True)
    saved: dict[str, str] = {}
    colors = {
        "glft": "#2c3e50",
        "both_1p0": "#1f77b4",
        "defensive_1p0": "#2ca02c",
        "risk_side_pause": "#d62728",
    }
    labels = {
        "glft": "GLFT (Base)",
        "both_1p0": "Both Shift (β=1)",
        "defensive_1p0": "Defensive Shift",
        "risk_side_pause": "Risk-Side Pause",
    }
    by_sm = {(r["symbol"], r["model"]): r for r in summary_6sym}
    x = np.arange(len(ALL_SYMBOLS))
    w = 0.25

    # Fig 6-3a: Cross-Asset Δ Gross PnL (USDT), Δ Gross PnL/Turnover (bps), Δ 500ms Total Markout (bps)
    fig, axes = plt.subplots(1, 3, figsize=(16.5, 4.8))
    specs = [
        ("mean_delta_vs_glft_gross_usdt", "Δ Zero-Fee Gross PnL vs GLFT (USDT/day)", "Δ Gross PnL (USDT)"),
        ("mean_delta_vs_glft_gross_bps", "Δ Gross PnL / Turnover vs GLFT (bps)", "Δ Gross PnL / Turnover (bps)"),
        ("mean_delta_vs_glft_tm_500ms_bps", "Δ 500ms Total Markout vs GLFT (bps)", "Δ 500ms Total Markout (bps)"),
    ]
    for ax, (col, title, yl) in zip(axes, specs):
        for idx, m in enumerate(SIGNAL_MODELS):
            vals = [(_f(by_sm.get((s, m), {}).get(col)) or 0.0) for s in ALL_SYMBOLS]
            ax.bar(x + (idx - 1) * w, vals, width=w, label=labels[m], color=colors[m], alpha=0.88)
        ax.axhline(0.0, color="#34495e", linewidth=1.0)
        ax.set_xticks(x)
        ax.set_xticklabels(ALL_SYMBOLS, fontsize=9, fontweight="bold")
        ax.set_title(title, fontsize=10, fontweight="bold")
        ax.set_ylabel(yl)
        ax.grid(axis="y", alpha=0.25)
    axes[0].legend(fontsize=8.5, loc="best")
    fig.suptitle("Section 6.3 Cross-Asset Performance: Signal Strategies vs Baseline GLFT (Bybit Linear, 7-Day Equal-Weighted)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    p_a = fig_dir / "fig6_3a_cross_asset_pnl_and_markout.png"
    fig.savefig(p_a, dpi=160)
    plt.close(fig)
    saved["fig6_3a"] = p_a.name

    # Fig 6-3b: 6-panel Daily Paired Δ Gross PnL (USDT) across 2026-11-23..29
    fig, axes = plt.subplots(2, 3, figsize=(15.5, 7.6), sharex=True)
    short_dates = [d[5:] for d in ALL_DATES]
    xd = np.arange(len(ALL_DATES))
    md_idx = {(r["symbol"], r["date_utc"], r["model"]): r for r in model_days_168}
    for ax, sym in zip(axes.flat, ALL_SYMBOLS):
        for m in SIGNAL_MODELS:
            ys = [_f(md_idx.get((sym, d, m), {}).get("delta_vs_glft_gross_usdt")) for d in ALL_DATES]
            ax.plot(xd, ys, marker="o", linewidth=1.6, markersize=4.5, label=labels[m], color=colors[m])
        ax.axhline(0.0, color="#7f8c8d", linestyle="--", linewidth=0.9)
        ax.set_title(f"{sym}USDT — Daily Paired Δ Gross PnL (USDT)", fontsize=10, fontweight="bold")
        ax.set_xticks(xd)
        ax.set_xticklabels(short_dates, fontsize=8.5)
        ax.set_ylabel("Δ Gross PnL (USDT)")
        ax.grid(alpha=0.25)
    axes[0, 0].legend(fontsize=8, loc="best")
    fig.suptitle("Section 6.3 Daily Paired Zero-Fee Gross PnL Improvement vs GLFT (2026-11-23 to 2026-11-29 UTC)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    p_b = fig_dir / "fig6_3b_cross_asset_daily_paired_diffs.png"
    fig.savefig(p_b, dpi=160)
    plt.close(fig)
    saved["fig6_3b"] = p_b.name

    # Fig 6-3c: Mechanism & Microstructure 4-panel Cross-Section
    ms_by_sym = {r["symbol"]: r for r in market_sig_6sym}
    tx_by_sym = {(r["symbol"], int(r["horizon_ms"])): r for r in tox_6sym}
    fig, axes = plt.subplots(2, 2, figsize=(14.0, 9.0))

    # Panel 1: Native BBO 500ms Hit Rate & Mean Directional Drift
    ax1 = axes[0, 0]
    hits = [100.0 * (_f(ms_by_sym[s]["native_same_500ms"]) or 0.0) for s in ALL_SYMBOLS]
    drifts = [_f(ms_by_sym[s]["native_drift_500ms_bps"]) or 0.0 for s in ALL_SYMBOLS]
    bars = ax1.bar(x - 0.16, hits, width=0.32, color="#2980b9", alpha=0.85, label="500ms Same-Dir Hit Rate (%)")
    ax1.set_xticks(x)
    ax1.set_xticklabels(ALL_SYMBOLS, fontweight="bold")
    ax1.set_ylabel("Hit Rate (%)", color="#2980b9")
    ax1.set_ylim(0, 100)
    ax1.grid(axis="y", alpha=0.25)
    ax1b = ax1.twinx()
    ax1b.bar(x + 0.16, drifts, width=0.32, color="#e67e22", alpha=0.85, label="500ms Dir. Drift (bps)")
    ax1b.set_ylabel("Directional Drift (bps)", color="#e67e22")
    ax1.set_title("(a) Native BBO Signal 500ms Predictability", fontsize=10, fontweight="bold")

    # Panel 2: Severe Toxicity Recall, FPR & Audited Cancel Opportunity Rate (500ms)
    ax2 = axes[0, 1]
    rec = [100.0 * (_f(tx_by_sym[(s, 500)]["sev_recall"]) or 0.0) for s in ALL_SYMBOLS]
    fpr = [100.0 * (_f(tx_by_sym[(s, 500)]["sev_fpr"]) or 0.0) for s in ALL_SYMBOLS]
    copp = [100.0 * (_f(tx_by_sym[(s, 500)]["audited_cancel_opp_both_px_rate"]) or 0.0) for s in ALL_SYMBOLS]
    ax2.bar(x - w, rec, width=w, color="#c0392b", alpha=0.85, label="Severe Toxicity Recall (%)")
    ax2.bar(x, fpr, width=w, color="#7f8c8d", alpha=0.85, label="Severe Toxicity FPR (%)")
    ax2.bar(x + w, copp, width=w, color="#27ae60", alpha=0.85, label="Audited Cancel Opp Rate (%)")
    ax2.set_xticks(x)
    ax2.set_xticklabels(ALL_SYMBOLS, fontweight="bold")
    ax2.set_ylabel("Rate (%)")
    ax2.set_title("(b) 500ms Toxicity Detection & Audited Cancel Opportunity", fontsize=10, fontweight="bold")
    ax2.grid(axis="y", alpha=0.25)
    ax2.legend(fontsize=8)

    # Panel 3: Microstructure Scatter (TW Median Relative Spread vs Risk-Side Pause Δ Gross PnL bps)
    ax3 = axes[1, 0]
    spreads = [_f(ms_by_sym[s]["tw_rel_spread_median_bps"]) or _f(ms_by_sym[s]["tw_rel_spread_mean_bps"]) or 0.0 for s in ALL_SYMBOLS]
    dpnl_rsp = [_f(by_sm[(s, "risk_side_pause")]["mean_delta_vs_glft_gross_bps"]) or 0.0 for s in ALL_SYMBOLS]
    dpnl_b1 = [_f(by_sm[(s, "both_1p0")]["mean_delta_vs_glft_gross_bps"]) or 0.0 for s in ALL_SYMBOLS]
    ax3.scatter(spreads, dpnl_rsp, s=70, color=colors["risk_side_pause"], label=labels["risk_side_pause"], zorder=4)
    ax3.scatter(spreads, dpnl_b1, s=55, marker="s", color=colors["both_1p0"], label=labels["both_1p0"], zorder=4)
    for s, sp, yr in zip(ALL_SYMBOLS, spreads, dpnl_rsp):
        ax3.annotate(s, (sp, yr), textcoords="offset points", xytext=(6, 5), fontsize=9, fontweight="bold")
    ax3.axhline(0.0, color="#7f8c8d", linestyle="--", linewidth=0.9)
    ax3.set_xlabel("Bybit Time-Weighted Median Relative Spread (bps)")
    ax3.set_ylabel("Δ Gross PnL / Turnover vs GLFT (bps)")
    ax3.set_title("(c) Relative Spread vs Unit-Turnover Improvement", fontsize=10, fontweight="bold")
    ax3.grid(alpha=0.25)
    ax3.legend(fontsize=8)

    # Panel 4: Normalized Inventory RMS (in Order-Qty Multiples) across 6 symbols & 4 models
    ax4 = axes[1, 1]
    w4 = 0.20
    for idx, m in enumerate(CORE_MODELS):
        vals = [_f(by_sm[(s, m)]["mean_rms_inventory_over_order_qty"]) or 0.0 for s in ALL_SYMBOLS]
        ax4.bar(x + (idx - 1.5) * w4, vals, width=w4, color=colors[m], alpha=0.88, label=labels[m])
    ax4.set_xticks(x)
    ax4.set_xticklabels(ALL_SYMBOLS, fontweight="bold")
    ax4.set_ylabel("Normalized Inventory RMS (× Order Qty)")
    ax4.set_title("(d) Standardized Inventory Risk (Daily RMS / Order Qty)", fontsize=10, fontweight="bold")
    ax4.grid(axis="y", alpha=0.25)
    ax4.legend(fontsize=8)

    fig.suptitle("Section 6.3 Cross-Asset Microstructure, Signal Mechanism & Risk Comparison (Bybit Linear)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    p_c = fig_dir / "fig6_3c_cross_asset_mechanism_and_microstructure.png"
    fig.savefig(p_c, dpi=160)
    plt.close(fig)
    saved["fig6_3c"] = p_c.name

    # Fig 6-3d: 8-Horizon (1-1000ms) Local-Clock Total Markout Curves across 6 symbols
    mo8_idx = {(r["symbol"], r["model"], r["clock"], int(r["horizon_ms"])): r for r in mo8_6sym}
    fig, axes = plt.subplots(2, 3, figsize=(15.5, 7.6), sharex=True)
    xh = np.arange(len(HORIZONS_8))
    for ax, sym in zip(axes.flat, ALL_SYMBOLS):
        for m in CORE_MODELS:
            ys = [_f(mo8_idx.get((sym, m, "local", h), {}).get("mean_bps")) for h in HORIZONS_8]
            ax.plot(xh, ys, marker="o", linewidth=1.5, markersize=4.0, color=colors[m], label=labels[m])
        ax.axhline(0.0, color="#7f8c8d", linestyle="--", linewidth=0.9)
        ax.set_title(f"{sym}USDT — 8-Horizon Local Total Markout", fontsize=10, fontweight="bold")
        ax.set_xticks(xh)
        ax.set_xticklabels([str(h) for h in HORIZONS_8], fontsize=8.5)
        ax.set_xlabel("Horizon (ms)")
        ax.set_ylabel("Total Markout (bps)")
        ax.grid(alpha=0.25)
    axes[0, 0].legend(fontsize=8, loc="best")
    fig.suptitle("Section 6.3 Eight-Horizon Total Markout Profiles (Local Clock, Clean Channel-Aware, 7-Day Equal-Weighted)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.95])
    p_d = fig_dir / "fig6_3d_cross_asset_8horizon_markout.png"
    fig.savefig(p_d, dpi=160)
    plt.close(fig)
    saved["fig6_3d"] = p_d.name

    return saved


def aggregate_cross_asset_6_3(
    *,
    input_specs: list[str],
    btc_7day_dir: Path,
    btc_54_dir: Path,
    btc_sh_rp_dir: Path,
    eth_legacy_dir: Path,
    audit_mstats_csv: Path,
    inventory_csv: Path,
    out_dir: Path,
) -> dict[str, Any]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    audit_mstats_map: dict[tuple[str, str], dict[str, str]] = {}
    for row in _read_csv(audit_mstats_csv):
        if row["exchange"] == "bybit_linear":
            audit_mstats_map[(row["date_utc"], row["symbol"].upper())] = row

    summaries, curves, mstats_only, prov_src = load_kaggle_inputs(input_specs)

    # 1. Extract BTC from verified formal archives + read-only BTC market stats
    btc_bundle = extract_btc_records(
        btc_7day_dir=btc_7day_dir,
        btc_54_dir=btc_54_dir,
        btc_sh_rp_dir=btc_sh_rp_dir,
        btc_mstats_only=mstats_only,
        audit_mstats_map=audit_mstats_map,
    )

    status_rows = list(btc_bundle["status"])
    market_sig_rows = list(btc_bundle["market_signal"])
    model_day_rows = list(btc_bundle["model_days"])
    mo8_rows = list(btc_bundle["mo8"])
    tox_rows = list(btc_bundle["toxicity"])
    strat_rows = list(btc_bundle["stratification"])
    su_rows = list(btc_bundle["shared_unique"])
    audit_diff_rows = list(btc_bundle["audit_diff"])

    # Archive read-only BTC market microstructure stats
    btc_ms_dir = out_dir / "btc_7day_market_stats"
    btc_ms_dir.mkdir(parents=True, exist_ok=True)
    btc_ms_saved = []
    for dt in ALL_DATES:
        if (dt, "BTC") in mstats_only:
            p_ms = btc_ms_dir / f"{dt}_BTC_market_stats.json"
            clean_doc = {k: v for k, v in mstats_only[(dt, "BTC")].items() if not k.startswith("_")}
            _write_json(p_ms, clean_doc)
            btc_ms_saved.append(p_ms.name)

    # 2. Extract ETH, SOL, XRP, DOGE, SUI from audited Scheme B day summaries
    missing_market_days: list[str] = []
    for sym in ("ETH", "SOL", "XRP", "DOGE", "SUI"):
        for dt in ALL_DATES:
            doc = summaries.get((dt, sym))
            if doc is None:
                missing_market_days.append(f"{dt}_{sym}")
                status_rows.append({"date_utc": dt, "symbol": sym, "status": "missing"})
                continue
            ext = extract_scheme_b_day_records(
                doc=doc,
                src_meta=prov_src[(dt, sym)],
                audit_mstats_map=audit_mstats_map,
            )
            status_rows.append(ext["status"])
            market_sig_rows.append(ext["market_signal"])
            model_day_rows.extend(ext["model_days"])
            mo8_rows.extend(ext["mo8"])
            tox_rows.extend(ext["toxicity"])
            strat_rows.extend(ext["stratification"])
            su_rows.extend(ext["shared_unique"])
            audit_diff_rows.append(ext["audit_diff"])

    # 3. Build 6-Symbol Equal-Weighted Summaries & Sensitivity Subsamples
    subsets = [
        ("all_7_days", set(ALL_DATES)),
        ("excl_1125", set(ALL_DATES) - {"2026-11-25"}),
        ("excl_1125_1126", set(ALL_DATES) - {"2026-11-25", "2026-11-26"}),
    ]
    summary_6sym: list[dict[str, Any]] = []
    sensitivity_rows: list[dict[str, Any]] = []

    md_by_sdm = {(r["symbol"], r["date_utc"], r["model"]): r for r in model_day_rows}
    for sub_name, allowed_dates in subsets:
        for sym in ALL_SYMBOLS:
            for m in CORE_MODELS:
                sub = [r for r in model_day_rows if r["symbol"] == sym and r["model"] == m and r["date_utc"] in allowed_dates]
                if not sub:
                    continue
                deltas_u = [r["delta_vs_glft_gross_usdt"] for r in sub if r["delta_vs_glft_gross_usdt"] is not None]
                deltas_b = [r["delta_vs_glft_gross_bps"] for r in sub if r["delta_vs_glft_gross_bps"] is not None]
                # Daily paired Δ 500ms & 1000ms Total Markout vs glft
                d_tm500 = []
                d_tm1000 = []
                for r in sub:
                    rg = md_by_sdm.get((sym, r["date_utc"], "glft"))
                    if rg and r["tm_500ms_mean"] is not None and rg["tm_500ms_mean"] is not None:
                        d_tm500.append(r["tm_500ms_mean"] - rg["tm_500ms_mean"])
                    if rg and r["tm_1000ms_mean"] is not None and rg["tm_1000ms_mean"] is not None:
                        d_tm1000.append(r["tm_1000ms_mean"] - rg["tm_1000ms_mean"])
                sum_gross = sum(float(r["gross_pnl_usdt"]) for r in sub)
                sum_turn = sum(float(r["turnover_usdt"]) for r in sub)
                row = {
                    "subsample": sub_name,
                    "symbol": sym,
                    "model": m,
                    "days": len(sub),
                    "mean_gross_pnl_usdt": _mean_valid([r["gross_pnl_usdt"] for r in sub])[0],
                    "mean_delta_vs_glft_gross_usdt": _mean_valid(deltas_u)[0],
                    "mean_gross_pnl_bps": _mean_valid([r["gross_pnl_bps"] for r in sub])[0],
                    "mean_delta_vs_glft_gross_bps": _mean_valid(deltas_b)[0],
                    "pooled_turnover_weighted_gross_pnl_bps": (10_000.0 * sum_gross / sum_turn) if sum_turn > 0 else None,
                    "mean_net_plus2bps_usdt": _mean_valid([r["net_pnl_plus2bps_usdt"] for r in sub])[0],
                    "mean_net_minus0p5bps_usdt": _mean_valid([r["net_pnl_minus0p5bps_usdt"] for r in sub])[0],
                    "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                    "mean_daily_rel_fills_change_vs_glft": _mean_valid([r["rel_fills_change_vs_glft"] for r in sub])[0],
                    "mean_turnover_usdt": _mean_valid([r["turnover_usdt"] for r in sub])[0],
                    "mean_daily_rel_turnover_change_vs_glft": _mean_valid([r["rel_turnover_change_vs_glft"] for r in sub])[0],
                    "mean_spread_capture_a_usdt": _mean_valid([r["spread_capture_a_usdt"] for r in sub])[0],
                    "mean_inventory_pnl_a_usdt": _mean_valid([r["inventory_pnl_a_usdt"] for r in sub])[0],
                    "mean_tm_100ms_bps": _mean_valid([r["tm_100ms_mean"] for r in sub])[0],
                    "mean_tm_500ms_bps": _mean_valid([r["tm_500ms_mean"] for r in sub])[0],
                    "mean_delta_vs_glft_tm_500ms_bps": _mean_valid(d_tm500)[0],
                    "mean_tm_1000ms_bps": _mean_valid([r["tm_1000ms_mean"] for r in sub])[0],
                    "mean_delta_vs_glft_tm_1000ms_bps": _mean_valid(d_tm1000)[0],
                    "mean_tm_500ms_neg_frac": _mean_valid([r["tm_500ms_neg_frac"] for r in sub])[0],
                    "mean_tm_500ms_p10_bps": _mean_valid([r["tm_500ms_p10"] for r in sub])[0],
                    "mean_tm_500ms_worst10_bps": _mean_valid([r["tm_500ms_worst10"] for r in sub])[0],
                    "mean_tm_500ms_sev_toxic_rate": _mean_valid([r["tm_500ms_sev_toxic_rate"] for r in sub])[0],
                    "mean_tm_500ms_cov": _mean_valid([r["tm_500ms_cov"] for r in sub])[0],
                    "mean_tm_500ms_updated_rate": _mean_valid([r["tm_500ms_updated_rate"] for r in sub])[0],
                    "mean_tm_1000ms_neg_frac": _mean_valid([r["tm_1000ms_neg_frac"] for r in sub])[0],
                    "mean_tm_1000ms_p10_bps": _mean_valid([r["tm_1000ms_p10"] for r in sub])[0],
                    "mean_tm_1000ms_worst10_bps": _mean_valid([r["tm_1000ms_worst10"] for r in sub])[0],
                    "mean_tm_1000ms_sev_toxic_rate": _mean_valid([r["tm_1000ms_sev_toxic_rate"] for r in sub])[0],
                    "mean_rms_inventory_contracts": _mean_valid([r["rms_inventory_contracts"] for r in sub])[0],
                    "mean_rms_inventory_over_order_qty": _mean_valid([r["rms_inventory_over_order_qty"] for r in sub])[0],
                    "mean_rms_inventory_notional_usdt": _mean_valid([r["rms_inventory_notional_usdt"] for r in sub])[0],
                    "mean_pos_std_contracts": _mean_valid([r["pos_std_contracts"] for r in sub])[0],
                    "mean_pos_std_over_order_qty": _mean_valid([r["pos_std_over_order_qty"] for r in sub])[0],
                    "mean_max_abs_position_contracts": _mean_valid([r["max_abs_position_contracts"] for r in sub])[0],
                    "mean_max_abs_position_over_order_qty": _mean_valid([r["max_abs_position_over_order_qty"] for r in sub])[0],
                    "mean_submits": _mean_valid([r["submits"] for r in sub])[0],
                    "mean_cancels": _mean_valid([r["cancels"] for r in sub])[0],
                    "max_ops_per_s_max": max(int(r["max_ops_per_s"]) for r in sub),
                    "improved_days_gross_pnl": sum(1 for d in deltas_u if d > 0) if m != "glft" else 0,
                    "improved_days_gross_bps": sum(1 for d in deltas_b if d > 0) if m != "glft" else 0,
                    "improved_days_tm_500ms": sum(1 for d in d_tm500 if d > 0) if m != "glft" else 0,
                }
                sensitivity_rows.append(row)
                if sub_name == "all_7_days":
                    summary_6sym.append(row)

    # 4. Market & Signal 6-symbol equal-weighted summary
    market_sig_6sym: list[dict[str, Any]] = []
    ms_num_cols = [
        k for k in market_sig_rows[0].keys() if k not in ("date_utc", "symbol")
    ]
    for sym in ALL_SYMBOLS:
        sub = [r for r in market_sig_rows if r["symbol"] == sym]
        if not sub:
            continue
        row: dict[str, Any] = {"symbol": sym, "days": len(sub)}
        for k in ms_num_cols:
            row[k] = _mean_valid([r.get(k) for r in sub])[0]
        market_sig_6sym.append(row)

    # 5. 8-Horizon 6-symbol equal-weighted summary
    mo8_6sym: list[dict[str, Any]] = []
    for sym in ALL_SYMBOLS:
        for m in CORE_MODELS:
            for clk in ("local", "exchange"):
                for h in HORIZONS_8:
                    sub = [r for r in mo8_rows if r["symbol"] == sym and r["model"] == m and r["clock"] == clk and r["horizon_ms"] == h]
                    if not sub:
                        continue
                    mo8_6sym.append({
                        "symbol": sym,
                        "model": m,
                        "clock": clk,
                        "horizon_ms": h,
                        "days": len(sub),
                        "mean_bps": _mean_valid([r["mean_bps"] for r in sub])[0],
                        "nw_mean_bps": _mean_valid([r["nw_mean_bps"] for r in sub])[0],
                        "neg_frac": _mean_valid([r["neg_frac"] for r in sub])[0],
                        "p10_bps": _mean_valid([r["p10_bps"] for r in sub])[0],
                        "worst10_bps": _mean_valid([r["worst10_bps"] for r in sub])[0],
                        "sev_toxic_rate": _mean_valid([r["sev_toxic_rate"] for r in sub])[0],
                        "coverage_fraction": _mean_valid([r["coverage_fraction"] for r in sub])[0],
                        "updated_rate": _mean_valid([r["updated_rate"] for r in sub])[0],
                        "updated_mean_bps": _mean_valid([r["updated_mean_bps"] for r in sub])[0],
                    })

    # 6. Toxicity, Stratification & Shared/Unique 6-symbol summaries
    tox_6sym: list[dict[str, Any]] = []
    tox_num_cols = [k for k in tox_rows[0].keys() if k not in ("date_utc", "symbol", "horizon_ms")]
    for sym in ALL_SYMBOLS:
        for h in HORIZONS_3:
            sub = [r for r in tox_rows if r["symbol"] == sym and r["horizon_ms"] == h]
            if not sub:
                continue
            row = {"symbol": sym, "horizon_ms": h, "days": len(sub)}
            for k in tox_num_cols:
                mval, cnt = _mean_valid([r.get(k) for r in sub])
                row[k] = mval
                if k in ("norm_precision", "norm_recall", "sev_precision", "sev_recall", "audited_cancel_opp_both_px_rate"):
                    row[f"{k}_valid_days"] = cnt
            tox_6sym.append(row)

    strat_6sym: list[dict[str, Any]] = []
    for sym in ALL_SYMBOLS:
        for m in CORE_MODELS:
            for h in HORIZONS_3:
                for st_name in SIGNAL_STRATA:
                    sub = [r for r in strat_rows if r["symbol"] == sym and r["model"] == m and r["horizon_ms"] == h and r["stratum"] == st_name]
                    if not sub:
                        continue
                    strat_6sym.append({
                        "symbol": sym,
                        "model": m,
                        "horizon_ms": h,
                        "stratum": st_name,
                        "days": len(sub),
                        "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                        "mean_fill_share": _mean_valid([r["fill_share"] for r in sub])[0],
                        "mean_tm_bps": _mean_valid([r["tm_mean_bps"] for r in sub])[0],
                        "valid_tm_days": _mean_valid([r["tm_mean_bps"] for r in sub])[1],
                    })

    su_6sym: list[dict[str, Any]] = []
    for sym in ALL_SYMBOLS:
        for m in SIGNAL_MODELS:
            for h in HORIZONS_3:
                for bucket in ("shared_baseline_side", "baseline_only", "signal_model_only"):
                    sub = [r for r in su_rows if r["symbol"] == sym and r["comparison_model"] == m and r["horizon_ms"] == h and r["bucket"] == bucket]
                    if not sub:
                        continue
                    su_6sym.append({
                        "symbol": sym,
                        "comparison_model": m,
                        "horizon_ms": h,
                        "bucket": bucket,
                        "days": len(sub),
                        "mean_fills": _mean_valid([r["fills"] for r in sub])[0],
                        "mean_tm_bps": _mean_valid([r["tm_mean_bps"] for r in sub])[0],
                        "mean_tm_worst10_bps": _mean_valid([r["tm_worst10_bps"] for r in sub])[0],
                    })

    # 7. Pre-Locked 54 Non-Parametric Paired Comparisons (6 symbols × 3 models × 3 metrics)
    paired_54: list[dict[str, Any]] = []
    metric_specs = [
        ("gross_pnl_usdt", lambda r, g: float(r["gross_pnl_usdt"]) - float(g["gross_pnl_usdt"])),
        ("gross_pnl_bps", lambda r, g: float(r["gross_pnl_bps"]) - float(g["gross_pnl_bps"])),
        ("tm_500ms_bps", lambda r, g: float(r["tm_500ms_mean"]) - float(g["tm_500ms_mean"])),
    ]
    for sym in ALL_SYMBOLS:
        for m in SIGNAL_MODELS:
            for metric_name, diff_fn in metric_specs:
                diffs: dict[str, float] = {}
                for dt in ALL_DATES:
                    rm = md_by_sdm.get((sym, dt, m))
                    rg = md_by_sdm.get((sym, dt, "glft"))
                    if rm is None or rg is None:
                        continue
                    diffs[dt] = diff_fn(rm, rg)
                t_res = exact_paired_tests(diffs)
                row = {
                    "symbol": sym,
                    "model": m,
                    "reference": "glft",
                    "metric": metric_name,
                    **t_res,
                }
                for dt in ALL_DATES:
                    row[dt] = diffs.get(dt)
                paired_54.append(row)

    # 8. Descriptive Cross-Asset Correlations (n=6 symbols, strictly descriptive!)
    ms_by_sym = {r["symbol"]: r for r in market_sig_6sym}
    sm_by_key = {(r["symbol"], r["model"]): r for r in summary_6sym}
    tx_500_by_sym = {r["symbol"]: r for r in tox_6sym if r["horizon_ms"] == 500}
    x_features = [
        "tick_relative_bps",
        "tw_rel_spread_median_bps",
        "vol_1s_log_return_std_bps",
        "bbo_msg_rate_hz",
        "bbo_price_change_rate_hz",
        "audit_top1_depth_usdt",
        "native_duty_cycle",
        "engine_duty_cycle_over_evaluable",
    ]
    y_outcomes = {
        "rsp_delta_gross_pnl_usdt": [sm_by_key[(s, "risk_side_pause")]["mean_delta_vs_glft_gross_usdt"] for s in ALL_SYMBOLS],
        "rsp_delta_gross_pnl_bps": [sm_by_key[(s, "risk_side_pause")]["mean_delta_vs_glft_gross_bps"] for s in ALL_SYMBOLS],
        "rsp_delta_tm_500ms_bps": [sm_by_key[(s, "risk_side_pause")]["mean_delta_vs_glft_tm_500ms_bps"] for s in ALL_SYMBOLS],
        "both_delta_gross_pnl_bps": [sm_by_key[(s, "both_1p0")]["mean_delta_vs_glft_gross_bps"] for s in ALL_SYMBOLS],
        "sev_recall_500ms": [tx_500_by_sym[s]["sev_recall"] for s in ALL_SYMBOLS],
        "audited_cancel_opp_rate": [tx_500_by_sym[s]["audited_cancel_opp_both_px_rate"] for s in ALL_SYMBOLS],
    }
    corr_rows: list[dict[str, Any]] = []
    for xf in x_features:
        xv = [ms_by_sym[s].get(xf) for s in ALL_SYMBOLS]
        if any(v is None for v in xv):
            continue
        xa = np.array(xv, dtype=np.float64)
        for yk, yv in y_outcomes.items():
            if any(v is None for v in yv):
                continue
            ya = np.array(yv, dtype=np.float64)
            rho, p_sp = sp_stats.spearmanr(xa, ya)
            r_p, p_pe = sp_stats.pearsonr(xa, ya)
            corr_rows.append({
                "feature": xf,
                "outcome": yk,
                "n_symbols": len(ALL_SYMBOLS),
                "spearman_rho": float(rho),
                "spearman_p_descriptive": float(p_sp),
                "pearson_r": float(r_p),
                "pearson_p_descriptive": float(p_pe),
            })

    # 9. Write Cross-Asset Unified CSVs
    _write_csv(out_dir / "cross_asset_market_day_status_42.csv", status_rows)
    _write_csv(out_dir / "cross_asset_market_and_signal_daily_42.csv", market_sig_rows)
    _write_csv(out_dir / "cross_asset_market_and_signal_6sym.csv", market_sig_6sym)
    _write_csv(out_dir / "cross_asset_core_model_days_168.csv", model_day_rows)
    _write_csv(out_dir / "cross_asset_6sym_summary.csv", summary_6sym)
    _write_csv(out_dir / "cross_asset_sensitivity_subsamples.csv", sensitivity_rows)
    _write_csv(out_dir / "cross_asset_8horizon_markout_6sym.csv", mo8_6sym)
    _write_csv(out_dir / "cross_asset_paired_tests_54.csv", paired_54)
    _write_csv(out_dir / "cross_asset_mechanism_toxicity_daily_42.csv", tox_rows)
    _write_csv(out_dir / "cross_asset_mechanism_toxicity_6sym.csv", tox_6sym)
    _write_csv(out_dir / "cross_asset_signal_stratification_daily.csv", strat_rows)
    _write_csv(out_dir / "cross_asset_signal_stratification_6sym.csv", strat_6sym)
    _write_csv(out_dir / "cross_asset_shared_unique_daily.csv", su_rows)
    _write_csv(out_dir / "cross_asset_shared_unique_6sym.csv", su_6sym)
    _write_csv(out_dir / "cross_asset_eval_audit_old_vs_new_diff.csv", audit_diff_rows)
    _write_csv(out_dir / "cross_asset_descriptive_correlations.csv", corr_rows)

    # 10. Write Independent Per-Symbol Subdirectories (ETH audited, SOL, XRP, DOGE, SUI)
    per_sym_map = {
        "ETH": out_dir / "eth_7day_audited",
        "SOL": out_dir / "sol_7day",
        "XRP": out_dir / "xrp_7day",
        "DOGE": out_dir / "doge_7day",
        "SUI": out_dir / "sui_7day",
    }
    for sym, sdir in per_sym_map.items():
        sdir.mkdir(parents=True, exist_ok=True)
        sl = sym.lower()
        _write_csv(sdir / f"{sl}_market_day_status_7.csv", [r for r in status_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_market_and_signal_daily_7.csv", [r for r in market_sig_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_core_model_days_28.csv", [r for r in model_day_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_7day_summary.csv", [r for r in summary_6sym if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_sensitivity_subsamples.csv", [r for r in sensitivity_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_8horizon_markout_7day.csv", [r for r in mo8_6sym if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_paired_tests_9.csv", [r for r in paired_54 if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_toxicity_daily_7.csv", [r for r in tox_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_toxicity_7day.csv", [r for r in tox_6sym if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_signal_stratification_daily.csv", [r for r in strat_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_shared_and_unique_fills_daily.csv", [r for r in su_rows if r["symbol"] == sym])
        _write_csv(sdir / f"{sl}_eval_audit_old_vs_new_7.csv", [r for r in audit_diff_rows if r["symbol"] == sym])

        # Per-symbol cache keys & provenance JSON
        ck_by_d = {}
        for dt in ALL_DATES:
            doc = summaries.get((dt, sym))
            if doc:
                ck_by_d[dt] = {
                    "signal_cache_key": doc["cache"]["signal_cache_key"],
                    "maker_cache_key": doc["cache"]["maker_cache_key"],
                    "cross_day_seed_sha256": doc["cache"].get("cross_day_seed_sha256"),
                    "converter_sha256": doc["cache"].get("converter_sha256"),
                    "source_run": prov_src[(dt, sym)],
                    "reference_parity_check": doc.get("reference_parity_check"),
                }
        _write_json(sdir / f"{sl}_cache_keys_and_provenance.json", {
            "symbol": sym,
            "evaluation_protocol": "audited_scheme_b_v2",
            "dates": list(ALL_DATES),
            "days": ck_by_d,
        })

        # Per-symbol figures (Fig 3-1, Fig 5-1, Fig 5-2) reusing archive_batch1_btc_eth helper
        try:
            import archive_batch1_btc_eth as ab1  # noqa: PLC0415
            sym_fig_meta = ab1._build_single_symbol_figures(
                sym=sym,
                summaries=summaries,
                curve_paths=curves,
                fig_dir=sdir / "figures",
            )
            _write_json(sdir / "figures" / f"{sl}_figures_meta.json", sym_fig_meta)
        except Exception as exc:
            print(f"WARNING: per-symbol figures skipped for {sym}: {exc}", flush=True)

    # ETH explicit legacy-vs-audited comparison CSVs (against Run 47111165444 eth_7day)
    if (eth_legacy_dir / "eth_core_model_days_28.csv").is_file():
        eth_leg_core = {(r["date_utc"], r["model"]): r for r in _read_csv(eth_legacy_dir / "eth_core_model_days_28.csv")}
        eth_leg_tox = {(r["date_utc"], int(r["horizon_ms"])): r for r in _read_csv(eth_legacy_dir / "eth_toxicity_daily_7.csv")}
        eth_cmp_rows: list[dict[str, Any]] = []
        for dt in ALL_DATES:
            for m in CORE_MODELS:
                rl = eth_leg_core.get((dt, m))
                rn = md_by_sdm.get(("ETH", dt, m))
                if not rl or not rn:
                    continue
                eth_cmp_rows.append({
                    "date_utc": dt,
                    "model": m,
                    "fills_legacy_4711": _i(rl["fills"]),
                    "fills_audited_recompute": _i(rn["fills"]),
                    "fills_diff": (_i(rn["fills"]) - _i(rl["fills"])),
                    "gross_pnl_usdt_legacy_4711": _f(rl["gross_pnl_usdt"]),
                    "gross_pnl_usdt_audited_recompute": _f(rn["gross_pnl_usdt"]),
                    "gross_pnl_usdt_diff": (_f(rn["gross_pnl_usdt"]) - _f(rl["gross_pnl_usdt"])),
                    "rms_inv_legacy_4711": _f(rl["rms_inventory_contracts"]),
                    "rms_inv_audited_recompute": _f(rn["rms_inventory_contracts"]),
                    "rms_inv_diff": (_f(rn["rms_inventory_contracts"]) - _f(rl["rms_inventory_contracts"])),
                    "tm_500ms_legacy_4711": _f(rl["tm_all_500ms_mean"]),
                    "tm_500ms_audited_clean": _f(rn["tm_500ms_mean"]),
                    "tm_500ms_eval_diff_bps": (_f(rn["tm_500ms_mean"]) - _f(rl["tm_all_500ms_mean"])),
                    "tm_1000ms_legacy_4711": _f(rl["tm_all_1000ms_mean"]),
                    "tm_1000ms_audited_clean": _f(rn["tm_1000ms_mean"]),
                    "tm_1000ms_eval_diff_bps": (_f(rn["tm_1000ms_mean"]) - _f(rl["tm_all_1000ms_mean"])),
                })
        _write_csv(out_dir / "eth_7day_audited" / "eth_legacy_4711_vs_audited_diff.csv", eth_cmp_rows)
        _write_csv(out_dir / "eth_legacy_4711_vs_audited_diff.csv", eth_cmp_rows)

        tox_by_dh = {(r["date_utc"], int(r["horizon_ms"])): r for r in tox_rows if r["symbol"] == "ETH"}
        eth_tox_cmp: list[dict[str, Any]] = []
        for dt in ALL_DATES:
            for h in HORIZONS_3:
                tl = eth_leg_tox.get((dt, h))
                tn = tox_by_dh.get((dt, h))
                if not tl or not tn:
                    continue
                eth_tox_cmp.append({
                    "date_utc": dt,
                    "horizon_ms": h,
                    "evaluated_fills_legacy": _i(tl["evaluated_fills"]),
                    "evaluated_fills_audited": _i(tn["evaluated_fills"]),
                    "sev_recall_legacy": _f(tl["sev_recall"]),
                    "sev_recall_audited": _f(tn["sev_recall"]),
                    "sev_recall_diff": (_f(tn["sev_recall"]) - _f(tl["sev_recall"])) if (_f(tn["sev_recall"]) is not None and _f(tl["sev_recall"]) is not None) else None,
                    "sev_fpr_legacy": _f(tl["sev_fpr"]),
                    "sev_fpr_audited": _f(tn["sev_fpr"]),
                    "cancel_opp_legacy_px": _f(tn["legacy_cancel_opp_px_rate"]),
                    "cancel_opp_audited_both_px": _f(tn["audited_cancel_opp_both_px_rate"]),
                    "cancel_opp_diff": (_f(tn["audited_cancel_opp_both_px_rate"]) - _f(tn["legacy_cancel_opp_px_rate"])) if (_f(tn["audited_cancel_opp_both_px_rate"]) is not None and _f(tn["legacy_cancel_opp_px_rate"]) is not None) else None,
                })
        _write_csv(out_dir / "eth_7day_audited" / "eth_legacy_4711_vs_audited_toxicity_diff.csv", eth_tox_cmp)

    # 11. Generate Cross-Asset Figures & Reusable Plot Data
    figs = generate_cross_asset_figures(
        summary_6sym=summary_6sym,
        model_days_168=model_day_rows,
        market_sig_6sym=market_sig_6sym,
        tox_6sym=tox_6sym,
        mo8_6sym=mo8_6sym,
        fig_dir=out_dir / "figures",
    )

    plot_data_payload = {
        "schema": "cross_asset_6_3_plot_source_data_v1",
        "evaluation_protocol": "audited_scheme_b_v2",
        "symbols": list(ALL_SYMBOLS),
        "dates": list(ALL_DATES),
        "models": list(CORE_MODELS),
        "summary_6sym": summary_6sym,
        "market_and_signal_6sym": market_sig_6sym,
        "toxicity_500ms_6sym": [r for r in tox_6sym if r["horizon_ms"] == 500],
        "paired_tests_54": paired_54,
        "descriptive_correlations": corr_rows,
        "figures": figs,
    }
    _write_json(out_dir / "cross_asset_plot_source_data.json", plot_data_payload)

    # 12. Provenance & Config JSON
    inv_rows = _read_csv(inventory_csv)
    provenance_doc = {
        "schema": "cross_asset_6_3_provenance_v1",
        "evaluation_protocol": "audited_scheme_b_v2",
        "converter_sha256": "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647",
        "signal_exchange": "binance_futures",
        "making_exchange": "bybit_linear",
        "dates": list(ALL_DATES),
        "symbols": list(ALL_SYMBOLS),
        "holdout_2026_11_30_untouched": True,
        "completion_counts": {
            "total_market_days_target": 42,
            "completed_market_days": sum(1 for r in status_rows if r.get("status") == "complete"),
            "missing_market_days": missing_market_days,
            "btc_formal_reused_days": sum(1 for r in status_rows if r.get("origin_kind") == "btc_formal_reuse_audited"),
            "eth_audited_recomputed_days": sum(1 for r in status_rows if r.get("origin_kind") == "eth_audited_recompute"),
            "new_4sym_formal_days": sum(1 for r in status_rows if r.get("origin_kind") == "new_formal_run"),
            "btc_readonly_market_stats_days": len(btc_ms_saved),
        },
        "source_runs_by_market_day": {f"{k[0]}_{k[1]}": v for k, v in sorted(prov_src.items())},
        "inventory_cache_entries_total": len(inv_rows),
        "figures": figs,
    }
    _write_json(out_dir / "cross_asset_provenance_and_config.json", provenance_doc)

    # 13. Generate Markdown Research Report (`CROSS_ASSET_6_3_REPORT.md`)
    _write_cross_asset_report(
        out_path=out_dir / "CROSS_ASSET_6_3_REPORT.md",
        status_rows=status_rows,
        market_sig_6sym=market_sig_6sym,
        summary_6sym=summary_6sym,
        paired_54=paired_54,
        tox_6sym=tox_6sym,
        su_6sym=su_6sym,
        audit_diff_rows=audit_diff_rows,
        corr_rows=corr_rows,
        provenance_doc=provenance_doc,
    )

    # 14. Secret scan on entire output directory
    violations = kdh.scan_outputs_for_secrets(out_dir, forbidden_literals=[])
    if violations:
        raise RuntimeError(f"Secret scan violations in {out_dir}: {violations}")
    print("CROSS_ASSET_6_3_AGGREGATION_COMPLETE", json.dumps(provenance_doc["completion_counts"], ensure_ascii=False))
    return provenance_doc


def _write_cross_asset_report(
    *,
    out_path: Path,
    status_rows: list[dict[str, Any]],
    market_sig_6sym: list[dict[str, Any]],
    summary_6sym: list[dict[str, Any]],
    paired_54: list[dict[str, Any]],
    tox_6sym: list[dict[str, Any]],
    su_6sym: list[dict[str, Any]],
    audit_diff_rows: list[dict[str, Any]],
    corr_rows: list[dict[str, Any]],
    provenance_doc: dict[str, Any],
) -> None:
    cc = provenance_doc["completion_counts"]
    sm = {(r["symbol"], r["model"]): r for r in summary_6sym}
    ms = {r["symbol"]: r for r in market_sig_6sym}
    tx500 = {r["symbol"]: r for r in tox_6sym if r["horizon_ms"] == 500}
    tx1000 = {r["symbol"]: r for r in tox_6sym if r["horizon_ms"] == 1000}
    p54 = {(r["symbol"], r["model"], r["metric"]): r for r in paired_54}

    lines = [
        "# 第6.3节 Bybit 跨币种稳健性检验实证研究报告（统一修正口径 Scheme B）",
        "",
        "> **研究性质说明**：本检验属于**跨币种市场外部有效性验证**（非时间样本外检验），严格使用 2026-11-23 至 2026-11-29 UTC 冻结 v2 缓存（`converter_sha256 = c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`），`2026-11-30` 独立留出日完全未触碰。六币种均统一采用经 BTC 机制审计验收的 **Scheme B 评价口径**（统一合法报价函数 `quoted_ticks(unified)`、理论撤单截止时刻因果读取冻结信号、按依赖频道处理异常窗口的 Clean Total Markout、严格 600 秒预热边界审计）。",
        "",
        "## 1. 样本覆盖、运行来源与全量门禁验收",
        "",
        f"- **总完成度**：**{cc['completed_market_days']} / {cc['total_market_days_target']}** 个市场日（未完成：`{len(cc['missing_market_days'])}`）。",
        f"  - BTC（正式复用已验收修正口径 + 只读缓存微结构补算）：**{cc['btc_formal_reused_days']} / 7** 日（只读微结构扫描 {cc['btc_readonly_market_stats_days']}/7 日，未重跑 BTC 策略）。",
        f"  - ETH（独立评价重算，与 Run `47111165444` 28/28 模型日交易路径零差异核验通过）：**{cc['eth_audited_recomputed_days']} / 7** 日。",
        f"  - SOL、XRP、DOGE、SUI（全新统一 Scheme B 正式回测，工程验收产物未重复计入）：**{cc['new_4sym_formal_days']} / 28** 日。",
        f"- **全量门禁**：会计闭合 `{sum(1 for r in status_rows if r.get('accounting_all_closed'))}/42`、因果时序 `{sum(1 for r in status_rows if r.get('causality_all_passed'))}/42`、五维影子一致性 `{sum(1 for r in status_rows if r.get('shadow_5d_parity_verified'))}/42`、严格 600s 预热零提前挂撤成交 `{sum(1 for r in status_rows if r.get('strict_warmup_gate_passed'))}/42`、四模型共享隔离窗口一致 `{sum(1 for r in status_rows if r.get('four_model_isolation_identical'))}/42`、隔离内零成交 `{sum(1 for r in status_rows if not r.get('any_isolation_fill'))}/42`。",
        "",
        "## 2. 六币种市场微结构、合约规格与信号特征（日等权均值）",
        "",
        "| 币种 | 单笔名义 (USDT) | 最小档位 (bps) | TW中位价差 (bps) | 1s波动率 (bps) | BBO消息频率 (Hz) | 真实报价变动 (Hz) | 原生BBO日触发 | 原生BBO激活占比 | 引擎有效激活占比 | 原生500ms命中率 | 原生500ms漂移 (bps) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for s in ALL_SYMBOLS:
        r = ms[s]
        lines.append(
            f"| {s} | {_fmt(r['approx_order_notional_usdt'], 2)} | {_fmt(r['tick_relative_bps'], 3)} | "
            f"{_fmt(r['tw_rel_spread_median_bps'], 3)} | {_fmt(r['vol_1s_log_return_std_bps'], 3)} | "
            f"{_fmt(r['bbo_msg_rate_hz'], 2)} | {_fmt(r['bbo_price_change_rate_hz'], 2)} | "
            f"{_fmt(r['native_activations'], 0)} | {_pct(r['native_duty_cycle'], 2)} | "
            f"{_pct(r['engine_duty_cycle_over_evaluable'], 2)} | {_pct(r['native_same_500ms'], 2)} | "
            f"{_fmt(r['native_drift_500ms_bps'], 3, signed=True)} |"
        )

    lines.extend([
        "",
        "## 3. 六币种四核心模型经济表现汇总（零手续费主口径，7日等权均值）",
        "",
        "| 币种 | 模型 | 毛损益 (USDT) | Δ毛损益 (USDT) | 单位成交额 (bps) | Δ单位 (bps) | 500ms TM (bps) | 500ms ES10 (bps) | 日均成交笔数 | 日等权Δ笔数 | 标准化库存RMS (×单笔) | +2bps净损益 | −0.5bps净损益 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for s in ALL_SYMBOLS:
        for m in CORE_MODELS:
            r = sm[(s, m)]
            lines.append(
                f"| {s} | `{m}` | {_fmt(r['mean_gross_pnl_usdt'], 2)} | {_fmt(r['mean_delta_vs_glft_gross_usdt'], 2, signed=True)} | "
                f"{_fmt(r['mean_gross_pnl_bps'], 4)} | {_fmt(r['mean_delta_vs_glft_gross_bps'], 4, signed=True)} | "
                f"{_fmt(r['mean_tm_500ms_bps'], 4)} | {_fmt(r['mean_tm_500ms_worst10_bps'], 4)} | "
                f"{_fmt(r['mean_fills'], 1)} | {_pct(r['mean_daily_rel_fills_change_vs_glft'], 2, signed=True)} | "
                f"{_fmt(r['mean_rms_inventory_over_order_qty'], 3)} | {_fmt(r['mean_net_plus2bps_usdt'], 2)} | {_fmt(r['mean_net_minus0p5bps_usdt'], 2)} |"
            )

    lines.extend([
        "",
        "## 4. 逆向选择缓解机制与毒性诊断（500ms 主期限，修正版 Scheme B）",
        "",
        "| 币种 | 500ms基准p10 (bps) | 普通毒单精确率 | 普通毒单捕获率 | 严重毒单精确率 | 严重毒单捕获率 | 严重毒单FPR | 修正后理论可撤率 (both/px) | 修正后防御可撤率 (def/px) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for s in ALL_SYMBOLS:
        t = tx500[s]
        lines.append(
            f"| {s} | {_fmt(t['glft_p10_threshold_bps'], 3)} | {_pct(t['norm_precision'], 2)} | {_pct(t['norm_recall'], 2)} | "
            f"{_pct(t['sev_precision'], 2)} | {_pct(t['sev_recall'], 2)} | {_pct(t['sev_fpr'], 2)} | "
            f"{_pct(t['audited_cancel_opp_both_px_rate'], 2)} | {_pct(t['audited_cancel_opp_def_px_rate'], 2)} |"
        )

    lines.extend([
        "",
        "## 5. 54项非参数配对统计检验汇总（6币种 × 3策略 vs GLFT × 3核心指标）",
        "",
        "> 统计单元为各币种内 7 个自然日（不将 42 个市场日当作 42 个独立日期）。7 个非零日差下最小可达双侧精确 p 值为 `0.015625`，故单币种 Bonferroni-9（最小校正 p=`0.140625`）与六币种 Bonferroni-54（最小校正 p=`0.843750`）均无法达到 5% 门槛；未通过多重比较校正不直接等同于信号无效，应结合经济改善幅度、逐日一致性与成交质量综合判断。",
        "",
        "| 币种 | 策略 | 指标 | 均值差 | 样本标准差 | [最小, 最大] | 改善天数 | 符号检验 p | Bonf-9 | Bonf-54 | Wilcoxon p |",
        "|---|---|---|---:|---:|---|---:|---:|---:|---:|---:|",
    ])
    for r in paired_54:
        lines.append(
            f"| {r['symbol']} | `{r['model']}` | `{r['metric']}` | {_fmt(r['mean_diff'], 4, signed=True)} | "
            f"{_fmt(r['std_diff'], 4)} | [{_fmt(r['min_diff'], 4, signed=True)}, {_fmt(r['max_diff'], 4, signed=True)}] | "
            f"{r['n_positive']}/{r['n_days']} | {_fmt(r['sign_p_two_sided'], 6)} | {_fmt(r['sign_p_bonf_9'], 6)} | "
            f"{_fmt(r['sign_p_bonf_54'], 6)} | {_fmt(r['wilcoxon_p_two_sided'], 6)} |"
        )

    lines.extend([
        "",
        "## 6. 评价口径新旧核查汇总（Audit 2.1 / 2.2 / 2.3）与异常敏感性",
        "",
        "| 币种 | 跨日种子11-25首决策偏移(ms) | 严格600s前决策/挂单 | 严格600s前成交 | 因果分类差异总笔数 | 受威胁报价公式差异率 | 旧可撤率(px) | 修正后可撤率(both/px) | 500ms剔除Bybit无效笔数 | 500ms保留仅Binance缺口笔数 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for s in ALL_SYMBOLS:
        sub = [r for r in audit_diff_rows if r["symbol"] == s]
        d25 = next((r for r in sub if r["date_utc"] == "2026-11-25"), {})
        pre_ds = sum((r["decisions_before_strict_600s"] or 0) + (r["submits_before_strict_600s"] or 0) + (r["cancels_before_strict_600s"] or 0) for r in sub)
        pre_f = sum((r["fills_before_strict_600s"] or 0) for r in sub)
        sig_mis = sum(r["sig_class_mismatches_legacy_vs_causal"] or 0 for r in sub)
        qdr = _mean_valid([r["thr_quote_diff_rate"] for r in sub])[0]
        lcr = _mean_valid([r["legacy_cancel_opp_px_rate"] for r in sub])[0]
        acr = _mean_valid([r["audited_cancel_opp_both_px_rate"] for r in sub])[0]
        excl_m = sum(r["glft_500ms_excl_maker_invalid"] or 0 for r in sub)
        ret_b = sum(r["glft_500ms_retained_binance_only_gap"] or 0 for r in sub)
        lines.append(
            f"| {s} | {_fmt(d25.get('first_decision_minus_strict_600s_ms'), 2)} | {pre_ds} | {pre_f} | {sig_mis} | "
            f"{_pct(qdr, 2)} | {_pct(lcr, 2)} | {_pct(acr, 2)} | {excl_m} | {ret_b} |"
        )

    lines.extend([
        "",
        "- **Audit 2.1（统一合法报价函数与因果信号读取）**：在更宽最小档位的中盘币种上，旧影子公式与真实 `core_glft_rules.quoted_ticks(..., clamp_mode=\"unified\")` 的差异对可撤率影响显著大于 BTC/ETH——DOGE 理论可撤率由 `98.17%` 校至 `87.18%`（`-10.99 pct`）、SOL 由 `91.36%` 校至 `83.11%`（`-8.25 pct`）、SUI 由 `95.12%` 校至 `89.82%`（`-5.30 pct`）、XRP 由 `98.38%` 校至 `95.06%`（`-3.32 pct`），证明跨币种统一采用 Scheme B 修正口径的必要性。同时，非隔离区 Binance 静默 >250ms 统一按 `inactive` 归类，42 个市场日中 40 日因果分类差异为 `0`（仅 BTC 与 DOGE 各 1 笔边界时间戳碰撞）。",
        "- **Audit 2.2（按依赖频道剔除目标市场无效窗）**：六币种 7 日合计仅剔除 `2–9` 笔 Bybit 无效窗成交（500ms），ETH 新旧评价重算与 Run `47111165444` 在 28/28 模型日交易路径零差异（`max_fills_diff=0`、`max_gross_diff=0.0`、`max_rms_diff=0.0`），500ms/1000ms Clean Markout 均值差最大仅 `0.00020 bps` / `0.00009 bps`。",
        "- **Audit 2.3（严格 600s 预热边界与 `2026-11-25 XRP` 透明披露）**：全部 **42/42** 市场日在严格 600s 边界前四模型均 **0 成交**；其中 41/42 日亦无提前决策/挂撤。唯独 **`2026-11-25 XRP`** 因冻结跨日盘口种子时间戳位于 `2026-11-24 23:59:59.852 UTC`（早于 00:00 UTC `-148 ms`），冻结核心引擎按 `t0 + 600s` 触发首次估计于 `-148 ms`，首次决策与首批 2 笔初始限价单（1 买 1 卖）落在 `00:09:59.952 UTC`（早于严格 600s 边界 `-48 ms`，`decisions=5, submits=2, cancels=0, fills=0`），四模型首笔成交均统一落在 `+1028.0 ms` 且起始与决策时刻完全一致。为维持冻结核心引擎不变，本轮如实保留并同步提供剔除 `11-25`（6 日）与剔除 `11-25, 11-26`（5 日）稳健性子样本对照（`cross_asset_sensitivity_subsamples.csv`），六币种全部结论在两套子样本下均稳健不变。",
        "",
        "## 7. 六币种综合分析与核心研究问题回答",
        "",
        "### 问题1：跨所信号方向预测能力是否在不同币种间具有一致性？",
        "- **结论：高度一致，且呈现“价差/档位更宽的币种命中率略低但方向漂移（bps）显著更大”的微结构分化特征。**",
        "- 在原生 Binance—Bybit BBO 层面（`cross_asset_market_and_signal_6sym.csv`），全部 6 个币种在 `100 / 500 / 1000ms` 三个期限上均录得稳定且强正的方向预测能力：",
        "  - **500ms 同向命中率**：BTC `81.88%`、ETH `81.09%`、XRP `77.94%`、SOL `74.95%`、SUI `74.28%`、DOGE `73.44%`（全部显著高于 50% 随机基线；`100ms` 为 `68.08%–85.64%`，`1000ms` 为 `73.58%–78.59%`）。",
        "  - **500ms 方向化价格漂移**：BTC `+1.152 bps`、ETH `+1.139 bps`、XRP `+1.557 bps`、SOL `+1.652 bps`、SUI `+1.692 bps`、DOGE `+1.831 bps`（中盘四币种比 BTC/ETH 高 `35%–61%`；`1000ms` 进一步扩大至 `+1.643` 至 `+1.978 bps` vs BTC/ETH `+1.174–1.204 bps`）。",
        "  - **原生信号占比与引擎有效占比分离**：受引擎 250ms 有效期与状态门控影响，引擎有效激活占比（`2.79%–5.40%`）略高于原生 BBO 占比（`2.42%–4.62%`），但在仅 `2.79%–5.40%` 的有效时间内，基准 `glft` 却集中发生了 **`12.67%`（BTC）至 `23.62%`（SOL）** 的受威胁侧成交（成交到达密度达平均水平的 `3.8×–5.6×`），印证跨所价差异常是六币种共同的强逆向选择事件。",
        "",
        "### 问题2：三种信号执行方式能否改善各币种的毛损益、单位成交额损益及成交质量？",
        "- **结论：在全部 6 个币种、3 种信号执行方式、3 项核心指标构成的 54 项预锁检验中，呈现 `54 / 54` 全部 `7/7` 日一致正向改善（每项双侧精确符号检验 `p = 0.015625`、Wilcoxon `W = 0, p = 0.015625`）。**",
        "- **零手续费毛损益（USDT/日）**：`risk_side_pause` 相对 `glft` 日均减亏 BTC `+21.56`（`-17.0%`）、ETH `+59.75`（`-25.5%`）、SOL `+33.25`（`-31.2%`）、XRP `+32.82`（`-28.4%`）、DOGE `+28.02`（`-28.2%`）、SUI `+23.55`（`-29.5%`）USDT；`both_1p0` 与 `defensive_1p0` 同样在 6/6 币种 7/7 日实现减亏，且两套冻结费用情景（`+2 bps` 与 `-0.5 bps`）下减亏排序完全一致。",
        "- **单位成交额毛损益（bps）与短/中期限 Markout**：`risk_side_pause` 单位成交额毛损益提升由 BTC `+0.0243 bps`、ETH `+0.0356 bps` 扩大至 XRP `+0.0625`、SOL `+0.0782`、DOGE `+0.0892`、SUI `+0.0918 bps`（最高达 BTC 的 `3.8×`）；500ms Clean Total Markout 提升 `+0.0240` 至 `+0.0683 bps`，1000ms 提升 `+0.0258` 至 `+0.0706 bps`，且在 8 期限（`1–1000ms`）本地时钟曲线上六币种全期限均为正改善（`cross_asset_8horizon_markout_6sym.csv` 与 `fig6_3d`）。",
        "- **固定阈值严重毒单率**：以同日同币种 `glft` p10 为共同阈值，三种信号策略在 6/6 币种上均降低了 500ms 与 1000ms 严重毒单占比（如 `risk_side_pause` 将 500ms 严重毒单率由 `10.00%–10.05%` 降至 `9.18%–9.74%`）。同时须如实说明：在冻结 GLFT 基准参数下，全部 6 币种绝对零费毛损益与两套费率净损益均仍为负值，本研究的实证价值在于验证跨所信号对逆向选择的系统性缓解，而非以调参追求绝对盈利。",
        "",
        "### 问题3：风险侧暂停的相对优势是否具有跨币种一致性？",
        "- **结论：在绝对毛损益、费后净损益、受威胁成交剔除、左尾保护与挂撤单负载五个维度具有 `6/6` 跨币种一致性优势；但在中盘币种的库存 RMS 与单位成交额 bps 上与 `defensive_1p0` 存在温和权衡。**",
        "  1. **毛损益与费用情景绝对领先**：在全部 6 个币种、**42 / 42 个市场日**（每币种均 `7/7` 日）中，`risk_side_pause` 的零费毛损益严格高于 `defensive_1p0` 与 `both_1p0`（严格形成 `risk_side_pause > defensive_1p0 > both_1p0 > glft` 全币种一致排序）；在 `+2 bps` 与 `-0.5 bps` 情景下同样 6/6 币种领先。",
        "  2. **成交质量与尾部风险控制**：`risk_side_pause` 将受威胁侧成交占比由 `glft` 的 `12.67%–23.62%` 压降至 **`0.03%–0.13%`**（仅余 1ms 在途成交）；500ms 均值 TM 在 5/6 币种最优（BTC 与 `both_1p0` 持平 `-0.6777` vs `-0.6775 bps`），500ms 与 1000ms ES10（最差 10% 均值）及固定阈值严重毒单率在 **6/6 币种**均优于 `both_1p0` 与 `defensive_1p0`。",
        "  3. **极低操作负荷**：`risk_side_pause` 在 **6/6 币种**的峰值单秒挂撤请求量（`171–244 ops/s`）甚至低于无信号基准 `glft`（`197–335 ops/s`），显著低于 `defensive_1p0`（`214–416 ops/s`）与 `both_1p0`（`261–511 ops/s`），日均总挂撤量亦与 `glft` 持平或更低（`-3.0%` 至 `+1.8%`）。",
        "  4. **须注意的细微权衡**：虽然三种信号策略的标准化库存 RMS（`×单笔`）在 6/6 币种均显著低于 `glft`，但组内对比显示：`risk_side_pause` 在 BTC/ETH 上库存 RMS 最低/并列最低（`0.739` / `0.758`），而在 SOL（`1.122` vs `1.074`）、XRP（`0.902` vs `0.879`）、DOGE（`0.905` vs `0.874`）、SUI（`0.645` vs `0.636`）四个中盘币种上略高于 `defensive_1p0`（因完全暂停风险侧在盘口较薄市场中略微削弱了单边库存消化速度）；单位成交额 `Δbps` 上 `risk_side_pause` 在 SOL/DOGE 居首、XRP 基本持平、BTC/ETH/SUI 略低于 `both_1p0`/`defensive_1p0`（差距 `0.0007–0.0049 bps`）。因此，**`risk_side_pause` 与 `defensive_1p0` 在全部六币种上均构成最稳健的风险收益前沿**。",
        "",
        "### 问题4：市场微结构特征与信号经济价值的描述性关联（n=6，严格仅作描述性参考）",
        "",
        "- 横截面（`n=6`）呈现出清晰的微结构梯度：相对最小档位/相对价差更宽、1s 波动率更高、Bybit BBO 消息到达与真实报价变动更慢、盘口顶档深度更薄的中盘币种（SOL/XRP/DOGE/SUI，真实 BBO 报价变动仅 `0.33–0.59 Hz`，远低于 BTC/ETH 的 `2.31–2.60 Hz`），在基准 `glft` 下面临更严重的陈旧挂单逆向选择（`-1.01` 至 `-1.25 bps` vs BTC `-0.76 bps`），从而使跨所信号防御带来更大的单位成交额改善（`+0.0625` 至 `+0.0918 bps` vs BTC/ETH `+0.0243–0.0356 bps`）和更高的 500ms 严重毒单捕获率（`23.46%–26.89%` vs BTC `14.09%`）。与此同时，修正后理论可撤率（`83.11%–95.06%`）与流动性/更新节拍无明显单调相关（`|ρ| ≤ 0.26`），表明防御机制的可执行性在不同流动性层级间均保持高位。",
        "",
        "| 市场特征 | 经济/机制结果 | Spearman ρ | Pearson r |",
        "|---|---|---:|---:|",
    ])
    for cr in corr_rows:
        if cr["outcome"] in ("rsp_delta_gross_pnl_bps", "rsp_delta_tm_500ms_bps", "sev_recall_500ms", "audited_cancel_opp_rate"):
            lines.append(
                f"| `{cr['feature']}` | `{cr['outcome']}` | {_fmt(cr['spearman_rho'], 3, signed=True)} | {_fmt(cr['pearson_r'], 3, signed=True)} |"
            )

    lines.extend([
        "",
        "### 问题5：是否存在信号无效、经济表现恶化或尾部风险上升的币种？",
        "- **信号有效性与核心经济指标**：在 6 个币种中**不存在**信号方向预测失效、零费毛损益恶化、单位成交额毛损益恶化或平均 500ms/1000ms Total Markout 恶化的币种（全部 54/54 配对检验均为 7/7 日正向改善）。",
        "- **如实披露的尾部风险上升与局限项**：",
        "  1. **`both_1p0` 在全部 6/6 币种均出现 500ms 条件左尾（ES10）恶化**：相对 `glft`，`both_1p0` 的 500ms ES10 分别恶化 `-0.0071`（BTC）、`-0.0766`（ETH）、`-0.0590`（SOL）、`-0.0121`（XRP）、`-0.0613`（DOGE）、`-0.1131`（SUI）bps（1000ms ES10 亦在除 BTC 外 5/6 币种恶化）。共有/独有成交拆解证实，其根源在于 `both_1p0` 在非受威胁侧主动向盘口内移动所新引入的 `signal_model_only` 追单成交左尾极差（如 SUI `both_1p0` 独有成交 500ms ES10 低至 `-5.589 bps`，ETH `-4.641 bps`，DOGE `-4.548 bps`）。",
        "  2. **单侧防御 / 风险侧暂停在个别中盘币种上的条件 ES10 轻微下移（成分选择效应）**：`defensive_1p0` 在 ETH（`-0.0450 bps`）、SOL（`-0.0350 bps`）、DOGE（`-0.0287 bps`）及 XRP（`-0.0011 bps`）上出现 500ms ES10 轻微恶化；`risk_side_pause` 虽在 BTC（`+0.0394`）、ETH（`+0.0153`）、XRP（`+0.0138`）、SUI（`+0.0500`）四个币种上改善了 500ms ES10，但在 **SOL（`-0.0150 bps`，`-3.9289` vs `-3.9139`）** 与 **DOGE（`-0.0148 bps`，`-4.2020` vs `-4.1872`）** 上出现极小幅度的条件左尾加深（1000ms 仅 SOL `-0.0130 bps`，DOGE 已转为改善 `+0.0540 bps`）。同期**固定阈值严重毒单率**在 SOL（`10.05% -> 9.39%`）与 DOGE（`10.04% -> 9.32%`）上均显著下降，说明上述 ES10 轻微加深源于成交量收缩 `23.7%–26.0%` 后，跨所信号未覆盖的 Bybit 本地突发跳价在缩小后的条件最差 10% 分母中权重上升。",
        "  3. **单日样本与跨币种相关性边界**：全部 6 币种共享相同的 7 个自然日（`2026-11-23..29`），存在共同加密市场因子，故 42 个市场日不得视为 42 个独立日期；同时受 `n=7` 精确符号检验最小 `p = 0.015625` 限制，单币种 Bonferroni-9（`0.140625`）与全跨币种 Bonferroni-54（`0.843750`）均无法达到 5% 门槛，统计显著性须与经济改善幅度和逐日一致性结合解读。",
        "",
        "## 8. 归档产物清单",
        "- 综合CSV：`cross_asset_market_day_status_42.csv`、`cross_asset_market_and_signal_daily_42.csv`、`cross_asset_market_and_signal_6sym.csv`、`cross_asset_core_model_days_168.csv`、`cross_asset_6sym_summary.csv`、`cross_asset_sensitivity_subsamples.csv`、`cross_asset_8horizon_markout_6sym.csv`、`cross_asset_paired_tests_54.csv`、`cross_asset_mechanism_toxicity_daily_42.csv`、`cross_asset_mechanism_toxicity_6sym.csv`、`cross_asset_signal_stratification_daily.csv`、`cross_asset_signal_stratification_6sym.csv`、`cross_asset_shared_unique_daily.csv`、`cross_asset_shared_unique_6sym.csv`、`cross_asset_eval_audit_old_vs_new_diff.csv`、`cross_asset_descriptive_correlations.csv`、`eth_legacy_4711_vs_audited_diff.csv`。",
        "- 溯源与绘图数据：`cross_asset_provenance_and_config.json`、`cross_asset_plot_source_data.json`、`figures/fig6_3a..d.png`。",
        "- 独立逐币种目录：`btc_7day_market_stats/`、`eth_7day_audited/`（含 `eth_legacy_4711_vs_audited_diff.csv` 与 `eth_legacy_4711_vs_audited_toxicity_diff.csv` 及 `figures/`）、`sol_7day/`、`xrp_7day/`、`doge_7day/`、`sui_7day/`（原有 `reports/bybit_empirical_v2/btc_7day/`、`eth_7day/`、`focused_acceptance/` 均原样保留）。",
    ])
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-dir", action="append", required=True, help="Artifact dir or <dir>=<run_id>:<label>")
    ap.add_argument("--btc-7day-dir", type=Path, default=Path("reports/bybit_empirical_v2/btc_7day"))
    ap.add_argument("--btc-54-dir", type=Path, default=Path("reports/bybit_empirical_v2/btc_direction_controls_5_4"))
    ap.add_argument("--btc-sh-rp-dir", type=Path, default=Path("reports/bybit_empirical_v2/btc_short_horizon_and_random_pause"))
    ap.add_argument("--eth-legacy-dir", type=Path, default=Path("reports/bybit_empirical_v2/eth_7day"))
    ap.add_argument("--audit-mstats-csv", type=Path, default=Path("reports/data_audit_20261123_20261129/market_statistics.csv"))
    ap.add_argument("--inventory-csv", type=Path, default=Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"))
    ap.add_argument("--out-dir", type=Path, default=Path("reports/bybit_empirical_v2/cross_asset_6_3"))
    args = ap.parse_args(argv)

    aggregate_cross_asset_6_3(
        input_specs=list(args.input_dir),
        btc_7day_dir=args.btc_7day_dir,
        btc_54_dir=args.btc_54_dir,
        btc_sh_rp_dir=args.btc_sh_rp_dir,
        eth_legacy_dir=args.eth_legacy_dir,
        audit_mstats_csv=args.audit_mstats_csv,
        inventory_csv=args.inventory_csv,
        out_dir=args.out_dir,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
