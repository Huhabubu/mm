#!/usr/bin/env python3
"""Aggregate Section 6.4 Latency Sensitivity Results (BTC, 2026-11-23..29, Scheme B).

Reads verified per-(date, scenario_id) summary JSONs from downloaded GitHub Actions
artifacts, validates completeness (7 days x 12 unique scenarios = 84 scenario-days)
and all audit gates, and emits:
  - Daily & 7-day equal-weighted CSVs for Experiment A (Binance extra signal delay)
    and Experiment B (Bybit symmetric order entry/response latency)
  - 8-horizon dual-clock Markout sensitivity CSV
  - Signal health & directional prediction vs extra delay CSV
  - Provenance & config JSON
  - Publication-grade latency response curves (Fig 6.4A, Fig 6.4B, Fig 6.4C)
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

BTC_DATES_7D = (
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
)
EXP_A_IDS = ("sig0_ord1", "sig1_ord1", "sig3_ord1", "sig5_ord1", "sig10_ord1", "sig20_ord1", "sig50_ord1")
EXP_B_IDS = ("sig0_ord1", "sig0_ord2", "sig0_ord3", "sig0_ord5", "sig0_ord10", "sig0_ord20")
ALL_12_IDS = tuple(dict.fromkeys(EXP_A_IDS + EXP_B_IDS))
HORIZONS_8 = ("1", "5", "10", "20", "50", "100", "500", "1000")


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def _load_all_summaries(input_dirs: list[Path]) -> dict[tuple[str, str], tuple[dict[str, Any], Path]]:
    found: dict[tuple[str, str], tuple[dict[str, Any], Path]] = {}
    for root in input_dirs:
        for p in sorted(root.rglob("*_BTC_sig*_ord*_summary.json")):
            doc = json.loads(p.read_text(encoding="utf-8"))
            if doc.get("status") != "complete":
                continue
            dt = str(doc["date_utc"])
            sid = str(doc["latency_scenario"]["scenario_id"])
            key = (dt, sid)
            if key not in found:
                found[key] = (doc, p)
    return found


def _extract_day_row(doc: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]], dict[str, Any]]:
    dt = doc["date_utc"]
    sc = doc["latency_scenario"]
    sid = sc["scenario_id"]
    sig_ms = int(sc["sig_extra_ms"])
    ord_ms = int(sc["ord_lat_ms"])
    res = doc["research"]
    emp = res["empirical_v2"]
    aud = emp["audited_eval_v2"]
    eff = res["effective_parameters"]
    scen = eff["scenario"]
    order_qty = float(scen["qty"])
    pre_mid = float(scen["pretrade_mid_usdt"])

    s5a = {r["model"]: r for r in res["stage5a"]["table"]}
    s1 = res["stage1"]["models"]
    g5, r5 = s5a["glft"], s5a["risk_side_pause"]
    g1, r1 = s1["glft"], s1["risk_side_pause"]

    m8_g_loc = aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]
    m8_r_loc = aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["local"]["horizons"]
    m8_g_exc = aud["markout_8h_by_model"]["glft"]["clocks"]["exchange"]["horizons"]
    m8_r_exc = aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["exchange"]["horizons"]

    # Signal stratification & shared/unique
    cs_g = emp["common_signal_stratification"]["models"]["glft"]
    cs_r = emp["common_signal_stratification"]["models"]["risk_side_pause"]
    su = emp["shared_and_unique_fills"]["vs_models"]["risk_side_pause"]
    a21 = aud["audit_2_1_shadow_quote_and_cancel_opp"]
    c_rev = a21["cancel_opportunity_reverification"]
    w_aud = aud["audit_2_3_warmup_boundary"]
    tx500 = emp["toxicity_diagnostics"]["horizons"]["500"]
    tx1000 = emp["toxicity_diagnostics"]["horizons"]["1000"]

    g_fills = int(g5["fills"])
    r_fills = int(r5["fills"])
    g_turn = float(g5["turnover_usdt"])
    r_turn = float(r5["turnover_usdt"])
    g_gross = float(g5["gross_marked_pnl_usdt"])
    r_gross = float(r5["gross_marked_pnl_usdt"])
    g_gbps = float(g5["gross_pnl_bps"])
    r_gbps = float(r5["gross_pnl_bps"])

    g_thr = int(cs_g["stratum_counts"]["threatened"])
    r_thr = int(cs_r["stratum_counts"]["threatened"])
    g_thr_share = g_thr / g_fills if g_fills > 0 else float("nan")
    r_thr_share = r_thr / r_fills if r_fills > 0 else float("nan")

    avoided_thr = int(su["horizons"]["500"]["baseline_only_threatened"]["fills"])
    avoided_thr_can = int(su["horizons"]["500"]["baseline_only_threatened_cancellable"]["fills"])
    avoided_thr_rate = avoided_thr / g_thr if g_thr > 0 else float("nan")
    theo_can_cnt = int(c_rev["full_audited_unified_both_with_px_count"])
    theo_can_rate = float(c_rev["full_audited_unified_both_with_px_rate"]) if c_rev.get("full_audited_unified_both_with_px_rate") is not None else float("nan")

    g_rms = float(g5["rms_inventory_contracts"])
    r_rms = float(r5["rms_inventory_contracts"])
    g_ops = int(g5["submits"]) + int(g5["cancels"])
    r_ops = int(r5["submits"]) + int(r5["cancels"])

    def _st(hmap, h_str):
        ac = hmap[h_str]["all_clean"]
        st = ac["stats"]
        return (
            float(st["mean_bps"]),
            float(st["negative_fraction"]),
            float(st["p10_bps"]),
            float(st["worst10_mean_bps"]),
            float(ac["severe_toxic_rate"]),
            float(ac["coverage_fraction"]),
            float(ac["updated_rate"]),
        )

    g100 = _st(m8_g_loc, "100")
    r100 = _st(m8_r_loc, "100")
    g500 = _st(m8_g_loc, "500")
    r500 = _st(m8_r_loc, "500")
    g1000 = _st(m8_g_loc, "1000")
    r1000 = _st(m8_r_loc, "1000")

    sh = emp["signal_health_native_bbo"]
    frz = emp["frozen_public_signal"]

    day_row: dict[str, Any] = {
        "date_utc": dt,
        "symbol": "BTC",
        "scenario_id": sid,
        "exp_group": sc["exp_group"],
        "sig_extra_ms": sig_ms,
        "ord_lat_ms": ord_ms,
        "glft_fills": g_fills,
        "rsp_fills": r_fills,
        "delta_fills": r_fills - g_fills,
        "rel_fills_pct": round((r_fills / g_fills - 1.0) * 100.0, 4),
        "glft_turnover_usdt": round(g_turn, 4),
        "rsp_turnover_usdt": round(r_turn, 4),
        "rel_turnover_pct": round((r_turn / g_turn - 1.0) * 100.0, 4),
        "glft_gross_pnl_usdt": round(g_gross, 6),
        "rsp_gross_pnl_usdt": round(r_gross, 6),
        "delta_gross_pnl_usdt": round(r_gross - g_gross, 6),
        "gross_loss_reduction_pct": round(((r_gross - g_gross) / abs(g_gross)) * 100.0, 4),
        "glft_gross_pnl_bps": round(g_gbps, 6),
        "rsp_gross_pnl_bps": round(r_gbps, 6),
        "delta_gross_pnl_bps": round(r_gbps - g_gbps, 6),
        "glft_net_plus2bps_usdt": round(float(g5["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"]), 6),
        "rsp_net_plus2bps_usdt": round(float(r5["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"]), 6),
        "delta_net_plus2bps_usdt": round(
            float(r5["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"])
            - float(g5["fee_scenarios"]["maker_plus2p0bps"]["net_pnl_usdt"]), 6
        ),
        "glft_net_minus0p5bps_usdt": round(float(g5["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]), 6),
        "rsp_net_minus0p5bps_usdt": round(float(r5["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]), 6),
        "delta_net_minus0p5bps_usdt": round(
            float(r5["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"])
            - float(g5["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]), 6
        ),
        "glft_tm_100ms_bps": round(g100[0], 6),
        "rsp_tm_100ms_bps": round(r100[0], 6),
        "delta_tm_100ms_bps": round(r100[0] - g100[0], 6),
        "glft_tm_500ms_bps": round(g500[0], 6),
        "rsp_tm_500ms_bps": round(r500[0], 6),
        "delta_tm_500ms_bps": round(r500[0] - g500[0], 6),
        "glft_tm_500ms_neg_rate": round(g500[1], 6),
        "rsp_tm_500ms_neg_rate": round(r500[1], 6),
        "delta_tm_500ms_neg_rate": round(r500[1] - g500[1], 6),
        "glft_tm_500ms_es10_bps": round(g500[3], 6),
        "rsp_tm_500ms_es10_bps": round(r500[3], 6),
        "delta_tm_500ms_es10_bps": round(r500[3] - g500[3], 6),
        "glft_tm_500ms_sev_rate": round(g500[4], 6),
        "rsp_tm_500ms_sev_rate": round(r500[4], 6),
        "delta_tm_500ms_sev_rate": round(r500[4] - g500[4], 6),
        "glft_tm_1000ms_bps": round(g1000[0], 6),
        "rsp_tm_1000ms_bps": round(r1000[0], 6),
        "delta_tm_1000ms_bps": round(r1000[0] - g1000[0], 6),
        "glft_tm_1000ms_neg_rate": round(g1000[1], 6),
        "rsp_tm_1000ms_neg_rate": round(r1000[1], 6),
        "delta_tm_1000ms_neg_rate": round(r1000[1] - g1000[1], 6),
        "glft_tm_1000ms_es10_bps": round(g1000[3], 6),
        "rsp_tm_1000ms_es10_bps": round(r1000[3], 6),
        "delta_tm_1000ms_es10_bps": round(r1000[3] - g1000[3], 6),
        "glft_tm_1000ms_sev_rate": round(g1000[4], 6),
        "rsp_tm_1000ms_sev_rate": round(r1000[4], 6),
        "delta_tm_1000ms_sev_rate": round(r1000[4] - g1000[4], 6),
        "glft_threatened_fills": g_thr,
        "glft_threatened_share": round(g_thr_share, 6),
        "rsp_threatened_fills": r_thr,
        "rsp_threatened_share": round(r_thr_share, 6),
        "delta_threatened_fills": r_thr - g_thr,
        "theo_cancel_opp_count": theo_can_cnt,
        "theo_cancel_opp_rate": round(theo_can_rate, 6),
        "avoided_threatened_fills": avoided_thr,
        "avoided_threatened_cancellable_fills": avoided_thr_can,
        "avoided_threatened_rate": round(avoided_thr_rate, 6),
        "avoided_threatened_500ms_bps": round(float(su["horizons"]["500"]["baseline_only_threatened"]["total_markout"]["mean_bps"]), 6) if avoided_thr > 0 else "",
        "tx_500ms_norm_precision": round(float(tx500["normal_toxicity"]["precision"]), 6) if tx500["normal_toxicity"].get("precision") is not None else "",
        "tx_500ms_norm_recall": round(float(tx500["normal_toxicity"]["recall"]), 6) if tx500["normal_toxicity"].get("recall") is not None else "",
        "tx_500ms_sev_precision": round(float(tx500["severe_toxicity"]["precision"]), 6) if tx500["severe_toxicity"].get("precision") is not None else "",
        "tx_500ms_sev_recall": round(float(tx500["severe_toxicity"]["recall"]), 6) if tx500["severe_toxicity"].get("recall") is not None else "",
        "tx_1000ms_sev_recall": round(float(tx1000["severe_toxicity"]["recall"]), 6) if tx1000["severe_toxicity"].get("recall") is not None else "",
        "glft_rms_contracts": round(g_rms, 8),
        "rsp_rms_contracts": round(r_rms, 8),
        "glft_rms_x_qty": round(g_rms / order_qty, 6),
        "rsp_rms_x_qty": round(r_rms / order_qty, 6),
        "rms_ratio_rsp_over_glft": round(r_rms / g_rms, 6),
        "glft_max_abs_x_qty": round(float(g5["max_abs_position_contracts"]) / order_qty, 4),
        "rsp_max_abs_x_qty": round(float(r5["max_abs_position_contracts"]) / order_qty, 4),
        "glft_submits": int(g5["submits"]),
        "glft_cancels": int(g5["cancels"]),
        "glft_total_ops": g_ops,
        "rsp_submits": int(r5["submits"]),
        "rsp_cancels": int(r5["cancels"]),
        "rsp_total_ops": r_ops,
        "rel_total_ops_pct": round((r_ops / g_ops - 1.0) * 100.0, 4),
        "glft_max_ops_per_s": int(g5["max_order_ops_per_s"]),
        "rsp_max_ops_per_s": int(r5["max_order_ops_per_s"]),
        "accounting_closed": bool(g1["accounting_closed"] and r1["accounting_closed"]),
        "shadow_5d_parity": bool(emp["shadow_full_5d_parity"]["parity_verified"]),
        "strict_warmup_ok": bool(w_aud["strict_warmup_gate_passed"]),
        "iso_fills_total": int(emp["isolation_provenance"]["by_model"]["glft"]["fills_during_isolation"]) + int(emp["isolation_provenance"]["by_model"]["risk_side_pause"]["fills_during_isolation"]),
        "glft_drift_vs_0ms_fills": (
            int((((doc.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft") or {}).get("fills", {}).get("diff", 0))
            if doc.get("glft_vs_0ms_drift_audit") is not None else (0 if sid == "sig0_ord1" else "")
        ),
        "glft_drift_vs_0ms_gross_usdt": (
            round(float((((doc.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft") or {}).get("gross_marked_pnl_usdt", {}).get("diff", 0.0)), 6)
            if doc.get("glft_vs_0ms_drift_audit") is not None else (0.0 if sid == "sig0_ord1" else "")
        ),
        "delta_gross_vs_glft0ms_usdt": (
            round(
                r_gross - (g_gross - float((((doc.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft") or {}).get("gross_marked_pnl_usdt", {}).get("diff", 0.0))),
                6,
            )
            if doc.get("glft_vs_0ms_drift_audit") is not None else (round(r_gross - g_gross, 6) if sid == "sig0_ord1" else "")
        ),
        "signal_sequence_sha256": frz["sequence_sha256"],
    }

    # 8-horizon rows (both clocks)
    h8_rows: list[dict[str, Any]] = []
    for clk, gm, rm in (("local", m8_g_loc, m8_r_loc), ("exchange", m8_g_exc, m8_r_exc)):
        for h in HORIZONS_8:
            gs = _st(gm, h)
            rs = _st(rm, h)
            h8_rows.append({
                "date_utc": dt,
                "scenario_id": sid,
                "exp_group": sc["exp_group"],
                "sig_extra_ms": sig_ms,
                "ord_lat_ms": ord_ms,
                "clock": clk,
                "horizon_ms": int(h),
                "glft_mean_bps": round(gs[0], 6),
                "rsp_mean_bps": round(rs[0], 6),
                "delta_mean_bps": round(rs[0] - gs[0], 6),
                "glft_neg_rate": round(gs[1], 6),
                "rsp_neg_rate": round(rs[1], 6),
                "delta_neg_rate": round(rs[1] - gs[1], 6),
                "glft_es10_bps": round(gs[3], 6),
                "rsp_es10_bps": round(rs[3], 6),
                "delta_es10_bps": round(rs[3] - gs[3], 6),
                "glft_sev_rate": round(gs[4], 6),
                "rsp_sev_rate": round(rs[4], 6),
                "delta_sev_rate": round(rs[4] - gs[4], 6),
                "glft_cov": round(gs[5], 6),
                "rsp_cov": round(rs[5], 6),
                "glft_upd_rate": round(gs[6], 6),
            })

    # Signal health row
    dp = sh["directional_prediction"]
    sig_row: dict[str, Any] = {
        "date_utc": dt,
        "scenario_id": sid,
        "sig_extra_ms": sig_ms,
        "ord_lat_ms": ord_ms,
        "native_activations": int(sh["episodes"]["total_activations"]),
        "native_active_s": round(float(sh["session"]["active_seconds"]), 3),
        "native_duty_cycle": round(float(sh["session"]["duty_cycle"]), 6),
        "native_dur_p50_ms": round(float(sh["episodes"]["duration_ms"]["quantiles"]["p50"]), 4),
        "native_dur_mean_ms": round(float(sh["episodes"]["duration_ms"]["mean"]), 4),
        "native_dur_p90_ms": round(float(sh["episodes"]["duration_ms"]["quantiles"]["p90"]), 4),
        "engine_activations": int(frz["engine_filter_counters"]["binance_origin_activations"]),
        "engine_episodes": int(frz["episodes"]["total_continuous_episodes"]),
        "engine_active_s": round(float(frz["durations_seconds"]["active_s"]), 3),
        "engine_duty_cycle_evaluable": round(float(frz["durations_seconds"]["duty_cycle_over_evaluable"]), 6),
        "engine_dur_p50_ms": round(float(frz["episodes"]["duration_ms"]["p50"]), 4),
        "engine_dur_mean_ms": round(float(frz["episodes"]["duration_ms"]["mean"]), 4),
        "pred_100ms_cov": round(float(dp["100"]["coverage_fraction"]), 6),
        "pred_100ms_hit_rate": round(float(dp["100"]["same_direction_rate"]), 6),
        "pred_100ms_opp_rate": round(float(dp["100"]["opposite_direction_rate"]), 6),
        "pred_100ms_drift_bps": round(float(dp["100"]["mean_directional_drift_bps"]), 6),
        "pred_500ms_cov": round(float(dp["500"]["coverage_fraction"]), 6),
        "pred_500ms_hit_rate": round(float(dp["500"]["same_direction_rate"]), 6),
        "pred_500ms_opp_rate": round(float(dp["500"]["opposite_direction_rate"]), 6),
        "pred_500ms_drift_bps": round(float(dp["500"]["mean_directional_drift_bps"]), 6),
        "pred_1000ms_cov": round(float(dp["1000"]["coverage_fraction"]), 6),
        "pred_1000ms_hit_rate": round(float(dp["1000"]["same_direction_rate"]), 6),
        "pred_1000ms_opp_rate": round(float(dp["1000"]["opposite_direction_rate"]), 6),
        "pred_1000ms_drift_bps": round(float(dp["1000"]["mean_directional_drift_bps"]), 6),
        "signal_sequence_sha256": frz["sequence_sha256"],
    }
    return day_row, h8_rows, sig_row


def _summarize_group(daily_rows: list[dict[str, Any]], ordered_sids: tuple[str, ...]) -> list[dict[str, Any]]:
    by_sid: dict[str, list[dict[str, Any]]] = {sid: [] for sid in ordered_sids}
    for r in daily_rows:
        if r["scenario_id"] in by_sid:
            by_sid[r["scenario_id"]].append(r)

    num_cols = [
        "glft_fills", "rsp_fills", "delta_fills", "rel_fills_pct",
        "glft_turnover_usdt", "rsp_turnover_usdt", "rel_turnover_pct",
        "glft_gross_pnl_usdt", "rsp_gross_pnl_usdt", "delta_gross_pnl_usdt", "gross_loss_reduction_pct",
        "glft_gross_pnl_bps", "rsp_gross_pnl_bps", "delta_gross_pnl_bps",
        "glft_net_plus2bps_usdt", "rsp_net_plus2bps_usdt", "delta_net_plus2bps_usdt",
        "glft_net_minus0p5bps_usdt", "rsp_net_minus0p5bps_usdt", "delta_net_minus0p5bps_usdt",
        "glft_tm_100ms_bps", "rsp_tm_100ms_bps", "delta_tm_100ms_bps",
        "glft_tm_500ms_bps", "rsp_tm_500ms_bps", "delta_tm_500ms_bps",
        "glft_tm_500ms_neg_rate", "rsp_tm_500ms_neg_rate", "delta_tm_500ms_neg_rate",
        "glft_tm_500ms_es10_bps", "rsp_tm_500ms_es10_bps", "delta_tm_500ms_es10_bps",
        "glft_tm_500ms_sev_rate", "rsp_tm_500ms_sev_rate", "delta_tm_500ms_sev_rate",
        "glft_tm_1000ms_bps", "rsp_tm_1000ms_bps", "delta_tm_1000ms_bps",
        "glft_tm_1000ms_neg_rate", "rsp_tm_1000ms_neg_rate", "delta_tm_1000ms_neg_rate",
        "glft_tm_1000ms_es10_bps", "rsp_tm_1000ms_es10_bps", "delta_tm_1000ms_es10_bps",
        "glft_tm_1000ms_sev_rate", "rsp_tm_1000ms_sev_rate", "delta_tm_1000ms_sev_rate",
        "glft_threatened_fills", "glft_threatened_share", "rsp_threatened_fills", "rsp_threatened_share",
        "theo_cancel_opp_count", "theo_cancel_opp_rate",
        "avoided_threatened_fills", "avoided_threatened_cancellable_fills", "avoided_threatened_rate",
        "avoided_threatened_500ms_bps", "tx_500ms_norm_precision", "tx_500ms_norm_recall",
        "tx_500ms_sev_precision", "tx_500ms_sev_recall", "tx_1000ms_sev_recall",
        "glft_rms_x_qty", "rsp_rms_x_qty", "rms_ratio_rsp_over_glft",
        "glft_max_abs_x_qty", "rsp_max_abs_x_qty",
        "glft_total_ops", "rsp_total_ops", "rel_total_ops_pct",
        "glft_max_ops_per_s", "rsp_max_ops_per_s",
        "glft_drift_vs_0ms_fills", "glft_drift_vs_0ms_gross_usdt", "delta_gross_vs_glft0ms_usdt",
    ]
    out: list[dict[str, Any]] = []
    for sid in ordered_sids:
        rows = sorted(by_sid[sid], key=lambda x: x["date_utc"])
        assert len(rows) == 7, f"Expected 7 days for {sid}, got {len(rows)}"
        rec: dict[str, Any] = {
            "scenario_id": sid,
            "sig_extra_ms": rows[0]["sig_extra_ms"],
            "ord_lat_ms": rows[0]["ord_lat_ms"],
            "n_days": len(rows),
            "days_delta_gross_pos": sum(1 for r in rows if float(r["delta_gross_pnl_usdt"]) > 0),
            "days_delta_bps_pos": sum(1 for r in rows if float(r["delta_gross_pnl_bps"]) > 0),
            "days_delta_tm500_pos": sum(1 for r in rows if float(r["delta_tm_500ms_bps"]) > 0),
            "days_delta_tm1000_pos": sum(1 for r in rows if float(r["delta_tm_1000ms_bps"]) > 0),
        }
        for c in num_cols:
            vals = [float(r[c]) for r in rows if r[c] not in ("", None) and math.isfinite(float(r[c]))]
            rec[f"{c}_mean"] = round(float(np.mean(vals)), 6) if vals else ""
            if c in (
                "delta_gross_pnl_usdt", "delta_gross_pnl_bps",
                "delta_tm_500ms_bps", "delta_tm_1000ms_bps",
                "delta_tm_500ms_es10_bps", "delta_tm_1000ms_es10_bps",
                "rms_ratio_rsp_over_glft", "avoided_threatened_rate", "theo_cancel_opp_rate",
            ):
                rec[f"{c}_sd"] = round(float(np.std(vals, ddof=1)), 6) if len(vals) > 1 else ""
                rec[f"{c}_min"] = round(float(np.min(vals)), 6) if vals else ""
                rec[f"{c}_max"] = round(float(np.max(vals)), 6) if vals else ""
        out.append(rec)
    return out


def _plot_all(
    out_fig_dir: Path,
    daily_rows: list[dict[str, Any]],
    exp_a_sum: list[dict[str, Any]],
    exp_b_sum: list[dict[str, Any]],
    sig_daily: list[dict[str, Any]],
    h8_daily: list[dict[str, Any]],
) -> None:
    out_fig_dir.mkdir(parents=True, exist_ok=True)
    plt.rcParams.update({
        "font.size": 9.8, "axes.grid": True, "grid.alpha": 0.25,
        "axes.spines.top": False, "axes.spines.right": False, "figure.dpi": 160,
    })

    # Helper to extract per-day series by scenario list
    by_day_sid = {(r["date_utc"], r["scenario_id"]): r for r in daily_rows}
    sig_by_day_sid = {(r["date_utc"], r["scenario_id"]): r for r in sig_daily}

    # --- Fig 6.4A: Experiment A (Binance Extra Visible Delay) ---
    xs_a = [0, 1, 3, 5, 10, 20, 50]
    x_pos_a = np.arange(len(xs_a))
    fig, axes = plt.subplots(2, 2, figsize=(13.0, 8.2))

    # (a) Delta Gross PnL (USDT)
    ax = axes[0, 0]
    for dt in BTC_DATES_7D:
        ys = [float(by_day_sid[(dt, sid)]["delta_gross_pnl_usdt"]) for sid in EXP_A_IDS]
        ax.plot(x_pos_a, ys, color="#9EB9D4", lw=0.95, alpha=0.65)
    m_y = [float(r["delta_gross_pnl_usdt_mean"]) for r in exp_a_sum]
    sd_y = [float(r["delta_gross_pnl_usdt_sd"]) for r in exp_a_sum]
    ax.fill_between(x_pos_a, np.array(m_y) - np.array(sd_y), np.array(m_y) + np.array(sd_y), color="#1F77B4", alpha=0.18, label="Mean +/- 1 SD")
    ax.plot(x_pos_a, m_y, "o-", color="#1F77B4", lw=2.2, label="7-Day Mean (all 7 days shown)")
    for i, v in enumerate(m_y):
        ax.text(i, v + 0.8, f"{v:+.2f}", ha="center", va="bottom", fontsize=8, color="#124E78", fontweight="bold")
    ax.axhline(0, color="#555", lw=0.9, ls="--")
    ax.set_xticks(x_pos_a); ax.set_xticklabels([f"{x}ms" for x in xs_a])
    ax.set_ylabel("Delta Gross PnL vs GLFT (USDT)")
    ax.set_title("(a) Zero-Fee Gross PnL Improvement vs Signal Extra Delay")
    ax.legend(fontsize=8.2, frameon=True)

    # (b) Per-Turnover Delta bps & 500ms/1000ms Total Markout Gain
    ax = axes[0, 1]
    for dt in BTC_DATES_7D:
        ys = [float(by_day_sid[(dt, sid)]["delta_tm_500ms_bps"]) for sid in EXP_A_IDS]
        ax.plot(x_pos_a, ys, color="#B2DF8A", lw=0.85, alpha=0.55)
    m_gb = [float(r["delta_gross_pnl_bps_mean"]) for r in exp_a_sum]
    m_500 = [float(r["delta_tm_500ms_bps_mean"]) for r in exp_a_sum]
    m_1000 = [float(r["delta_tm_1000ms_bps_mean"]) for r in exp_a_sum]
    ax.plot(x_pos_a, m_gb, "^-", color="#D95F02", lw=2.0, label="Delta Gross PnL (bps)")
    ax.plot(x_pos_a, m_500, "s-", color="#2CA02C", lw=2.0, label="Delta 500ms Markout (bps)")
    ax.plot(x_pos_a, m_1000, "o--", color="#1F77B4", lw=1.7, label="Delta 1000ms Markout (bps)")
    ax.axhline(0, color="#555", lw=0.9, ls="--")
    ax.set_xticks(x_pos_a); ax.set_xticklabels([f"{x}ms" for x in xs_a])
    ax.set_ylabel("Improvement vs GLFT (bps)")
    ax.set_title("(b) Unit-Turnover & Multi-Horizon Markout Attenuation")
    ax.legend(fontsize=8.2, frameon=True)

    # (c) Signal 500ms/1000ms Hit Rate vs Threatened Fill Avoidance Rate
    ax = axes[1, 0]
    hit500 = [float(np.mean([float(sig_by_day_sid[(dt, sid)]["pred_500ms_hit_rate"]) * 100 for dt in BTC_DATES_7D])) for sid in EXP_A_IDS]
    hit1000 = [float(np.mean([float(sig_by_day_sid[(dt, sid)]["pred_1000ms_hit_rate"]) * 100 for dt in BTC_DATES_7D])) for sid in EXP_A_IDS]
    avoid = [float(r["avoided_threatened_rate_mean"]) * 100 for r in exp_a_sum]
    theo = [float(r["theo_cancel_opp_rate_mean"]) * 100 for r in exp_a_sum]
    ax.plot(x_pos_a, hit500, "o-", color="#9467BD", lw=2.0, label="Native BBO 500ms Hit Rate (%)")
    ax.plot(x_pos_a, hit1000, "o--", color="#9467BD", alpha=0.65, lw=1.5, label="Native BBO 1000ms Hit Rate (%)")
    ax.plot(x_pos_a, avoid, "s-", color="#2CA02C", lw=2.0, label="Actual Threatened-Fill Avoidance (%)")
    ax.plot(x_pos_a, theo, "^--", color="#E67E22", lw=1.6, label="Theoretical Cancel Opp. Rate (%)")
    ax.set_xticks(x_pos_a); ax.set_xticklabels([f"{x}ms" for x in xs_a])
    ax.set_xlabel("Binance Extra Visible Delay (ms, Order Latency Fixed at 1ms/1ms)")
    ax.set_ylabel("Rate (%)")
    ax.set_title("(c) Signal Predictive Power vs Threatened-Fill Avoidance")
    ax.legend(fontsize=8.0, frameon=True, loc="lower left")

    # (d) Threatened Fill Count & Inventory RMS Ratio
    ax = axes[1, 1]
    ax2 = ax.twinx()
    ax2.spines["top"].set_visible(False)
    g_thr_m = [float(r["glft_threatened_share_mean"]) * 100 for r in exp_a_sum]
    r_thr_m = [float(r["rsp_threatened_share_mean"]) * 100 for r in exp_a_sum]
    rms_m = [float(r["rms_ratio_rsp_over_glft_mean"]) for r in exp_a_sum]
    l1, = ax.plot(x_pos_a, g_thr_m, "o-", color="#4C566A", lw=1.8, label="GLFT Threatened Fill Share (%)")
    l2, = ax.plot(x_pos_a, r_thr_m, "s-", color="#1F77B4", lw=1.8, label="RSP Threatened Fill Share (%)")
    l3, = ax2.plot(x_pos_a, rms_m, "D--", color="#D62728", lw=1.8, label="Inventory RMS Ratio (RSP/GLFT, right)")
    ax.set_xticks(x_pos_a); ax.set_xticklabels([f"{x}ms" for x in xs_a])
    ax.set_xlabel("Binance Extra Visible Delay (ms, Order Latency Fixed at 1ms/1ms)")
    ax.set_ylabel("Threatened Fill Share (%)")
    ax.set_ylim(-0.6, 13.8)
    ax2.set_ylabel("Inventory RMS Ratio (RSP / GLFT)", color="#D62728")
    ax2.set_ylim(0.84, 1.05)
    ax.set_title("(d) Threatened-Side Exposure & Inventory RMS Ratio")
    ax.legend(handles=[l1, l2, l3], fontsize=7.9, frameon=True, loc="center left", bbox_to_anchor=(0.01, 0.28))

    fig.suptitle("Section 6.4 Experiment A (BTC, 2026-11-23..29): Response to Binance Extra Visible Signal Delay", y=1.01, fontsize=11.5)
    fig.tight_layout()
    fig.savefig(out_fig_dir / "fig6_4a_signal_delay_response.png", bbox_inches="tight")
    plt.close(fig)

    # --- Fig 6.4B: Experiment B (Symmetric Order Entry/Response Latency) ---
    xs_b = [1, 2, 3, 5, 10, 20]
    x_pos_b = np.arange(len(xs_b))
    fig, axes = plt.subplots(2, 2, figsize=(13.0, 8.2))

    # (a) Delta Gross PnL vs Same-Latency GLFT
    ax = axes[0, 0]
    for dt in BTC_DATES_7D:
        ys = [float(by_day_sid[(dt, sid)]["delta_gross_pnl_usdt"]) for sid in EXP_B_IDS]
        ax.plot(x_pos_b, ys, color="#F4B183", lw=0.95, alpha=0.65)
    m_y = [float(r["delta_gross_pnl_usdt_mean"]) for r in exp_b_sum]
    sd_y = [float(r["delta_gross_pnl_usdt_sd"]) for r in exp_b_sum]
    ax.fill_between(x_pos_b, np.array(m_y) - np.array(sd_y), np.array(m_y) + np.array(sd_y), color="#D95F02", alpha=0.18, label="Mean +/- 1 SD")
    ax.plot(x_pos_b, m_y, "o-", color="#D95F02", lw=2.2, label="7-Day Mean (all 7 days shown)")
    for i, v in enumerate(m_y):
        ax.text(i, v + 0.8, f"{v:+.2f}", ha="center", va="bottom", fontsize=8, color="#8C3B00", fontweight="bold")
    ax.axhline(0, color="#555", lw=0.9, ls="--")
    ax.set_xticks(x_pos_b); ax.set_xticklabels([f"{x}/{x}ms" for x in xs_b])
    ax.set_ylabel("Delta Gross PnL vs Same-Latency GLFT (USDT)")
    ax.set_title("(a) Paired Zero-Fee Gross PnL Gain vs Order Latency")
    ax.legend(fontsize=8.2, frameon=True)

    # (b) Per-Turnover Delta bps & 500ms/1000ms Total Markout Gain
    ax = axes[0, 1]
    for dt in BTC_DATES_7D:
        ys = [float(by_day_sid[(dt, sid)]["delta_tm_500ms_bps"]) for sid in EXP_B_IDS]
        ax.plot(x_pos_b, ys, color="#B2DF8A", lw=0.85, alpha=0.55)
    m_gb = [float(r["delta_gross_pnl_bps_mean"]) for r in exp_b_sum]
    m_500 = [float(r["delta_tm_500ms_bps_mean"]) for r in exp_b_sum]
    m_1000 = [float(r["delta_tm_1000ms_bps_mean"]) for r in exp_b_sum]
    ax.plot(x_pos_b, m_gb, "^-", color="#D95F02", lw=2.0, label="Delta Gross PnL (bps)")
    ax.plot(x_pos_b, m_500, "s-", color="#2CA02C", lw=2.0, label="Delta 500ms Markout (bps)")
    ax.plot(x_pos_b, m_1000, "o--", color="#1F77B4", lw=1.7, label="Delta 1000ms Markout (bps)")
    ax.axhline(0, color="#555", lw=0.9, ls="--")
    ax.set_xticks(x_pos_b); ax.set_xticklabels([f"{x}/{x}ms" for x in xs_b])
    ax.set_ylabel("Improvement vs Same-Latency GLFT (bps)")
    ax.set_title("(b) Unit-Turnover & Markout Gain vs Order Latency")
    ax.legend(fontsize=8.2, frameon=True)

    # (c) Theoretical Cancel Opportunity vs Actual Avoidance Rate
    ax = axes[1, 0]
    theo_b = [float(r["theo_cancel_opp_rate_mean"]) * 100 for r in exp_b_sum]
    avoid_b = [float(r["avoided_threatened_rate_mean"]) * 100 for r in exp_b_sum]
    g_thr_b = [float(r["glft_threatened_share_mean"]) * 100 for r in exp_b_sum]
    ax.plot(x_pos_b, theo_b, "^-", color="#E67E22", lw=2.0, label="Theoretical Cancel Opp. Rate (%)")
    ax.plot(x_pos_b, avoid_b, "s-", color="#2CA02C", lw=2.0, label="Actual Threatened-Fill Avoidance (%)")
    ax.plot(x_pos_b, g_thr_b, "o--", color="#4C566A", lw=1.6, label="GLFT Threatened Fill Share (%)")
    ax.set_xticks(x_pos_b); ax.set_xticklabels([f"{x}/{x}ms" for x in xs_b])
    ax.set_xlabel("Bybit Symmetric Order Entry / Response Latency (ms, Signal Delay = 0ms)")
    ax.set_ylabel("Rate (%)")
    ax.set_title("(c) Cancel Deadline Tightening & Avoidance Capability")
    ax.legend(fontsize=8.0, frameon=True)

    # (d) Absolute Gross PnL of GLFT & RSP + Inventory RMS Ratio
    ax = axes[1, 1]
    ax2 = ax.twinx()
    ax2.spines["top"].set_visible(False)
    g_abs = [float(r["glft_gross_pnl_usdt_mean"]) for r in exp_b_sum]
    r_abs = [float(r["rsp_gross_pnl_usdt_mean"]) for r in exp_b_sum]
    rms_b = [float(r["rms_ratio_rsp_over_glft_mean"]) for r in exp_b_sum]
    l1, = ax.plot(x_pos_b, g_abs, "o-", color="#4C566A", lw=1.8, label="GLFT Gross PnL (USDT, left)")
    l2, = ax.plot(x_pos_b, r_abs, "s-", color="#1F77B4", lw=1.8, label="RSP Gross PnL (USDT, left)")
    l3, = ax2.plot(x_pos_b, rms_b, "D--", color="#D62728", lw=1.8, label="Inventory RMS Ratio (right)")
    ax.set_xticks(x_pos_b); ax.set_xticklabels([f"{x}/{x}ms" for x in xs_b])
    ax.set_xlabel("Bybit Symmetric Order Entry / Response Latency (ms, Signal Delay = 0ms)")
    ax.set_ylabel("7-Day Mean Gross PnL (USDT)")
    ax.set_ylim(-135.5, -102.5)
    ax2.set_ylabel("Inventory RMS Ratio (RSP / GLFT)", color="#D62728")
    ax2.set_ylim(0.84, 1.05)
    ax.set_title("(d) Absolute Execution Degradation & Inventory Control")
    ax.legend(handles=[l1, l2, l3], fontsize=7.9, frameon=True, loc="upper right")

    fig.suptitle("Section 6.4 Experiment B (BTC, 2026-11-23..29): Response to Bybit Order Entry/Response Latency", y=1.01, fontsize=11.5)
    fig.tight_layout()
    fig.savefig(out_fig_dir / "fig6_4b_order_latency_response.png", bbox_inches="tight")
    plt.close(fig)

    # --- Fig 6.4C: 8-Horizon Delta Markout Curves across Exp A & Exp B ---
    h_vals = [1, 5, 10, 20, 50, 100, 500, 1000]
    hx = np.arange(len(h_vals))
    h8_loc = [r for r in h8_daily if r["clock"] == "local"]

    def _mean_h8(sid: str) -> list[float]:
        out = []
        for h in h_vals:
            vs = [float(r["delta_mean_bps"]) for r in h8_loc if r["scenario_id"] == sid and int(r["horizon_ms"]) == h]
            out.append(float(np.mean(vs)))
        return out

    fig, (axL, axR) = plt.subplots(1, 2, figsize=(12.8, 4.9), sharey=True)
    cmap_a = plt.cm.viridis(np.linspace(0.1, 0.9, len(EXP_A_IDS)))
    for sid, col in zip(EXP_A_IDS, cmap_a):
        ms = sid.split("_")[0].replace("sig", "")
        axL.plot(hx, _mean_h8(sid), "o-", color=col, lw=1.6, label=f"+{ms} ms")
    axL.axhline(0, color="#555", lw=0.9, ls="--")
    axL.set_xticks(hx); axL.set_xticklabels([f"{h}ms" for h in h_vals])
    axL.set_ylim(-0.0028, 0.0305)
    axL.set_xlabel("Evaluation Horizon")
    axL.set_ylabel("7-Day Mean Delta Total Markout (RSP - GLFT, bps)")
    axL.set_title("(a) Exp A: Signal Extra Delay (Order 1ms/1ms)")
    axL.legend(fontsize=8.0, ncol=3, frameon=True, loc="upper left")

    cmap_b = plt.cm.plasma(np.linspace(0.1, 0.85, len(EXP_B_IDS)))
    for sid, col in zip(EXP_B_IDS, cmap_b):
        ms = sid.split("_")[1].replace("ord", "")
        axR.plot(hx, _mean_h8(sid), "s-", color=col, lw=1.6, label=f"{ms}/{ms} ms")
    axR.axhline(0, color="#555", lw=0.9, ls="--")
    axR.set_xticks(hx); axR.set_xticklabels([f"{h}ms" for h in h_vals])
    axR.set_xlabel("Evaluation Horizon")
    axR.set_title("(b) Exp B: Order Entry/Response Latency (Signal +0ms)")
    axR.legend(fontsize=8.0, ncol=3, frameon=True, loc="upper left")

    fig.suptitle("Section 6.4 (BTC, 7-Day Mean, Local Clock Scheme B): 8-Horizon Markout Gain Across Latency Tiers", y=1.01, fontsize=11)
    fig.tight_layout()
    fig.savefig(out_fig_dir / "fig6_4c_8horizon_latency_profiles.png", bbox_inches="tight")
    plt.close(fig)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--input-dirs", nargs="+", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, default=Path("reports/bybit_empirical_v2/latency_sensitivity_6_4"))
    ap.add_argument("--run-ids-json", type=str, default="{}")
    args = ap.parse_args(argv)

    found = _load_all_summaries(list(args.input_dirs))
    missing = [(dt, sid) for dt in BTC_DATES_7D for sid in ALL_12_IDS if (dt, sid) not in found]
    if missing:
        raise RuntimeError(f"Missing {len(missing)} scenario-days: {missing[:10]}")

    daily_rows: list[dict[str, Any]] = []
    h8_rows: list[dict[str, Any]] = []
    sig_rows: list[dict[str, Any]] = []
    provenance_days: list[dict[str, Any]] = []

    for dt in BTC_DATES_7D:
        for sid in ALL_12_IDS:
            doc, src_path = found[(dt, sid)]
            d_row, h_rows, s_row = _extract_day_row(doc)
            assert d_row["accounting_closed"] and d_row["shadow_5d_parity"] and d_row["strict_warmup_ok"] and (
                d_row["ord_lat_ms"] > 1 or d_row["iso_fills_total"] == 0
            ), (
                f"Gate failure on ({dt}, {sid}): {d_row}"
            )
            daily_rows.append(d_row)
            h8_rows.extend(h_rows)
            if sid in EXP_A_IDS:
                sig_rows.append(s_row)
            provenance_days.append({
                "date_utc": dt,
                "scenario_id": sid,
                "elapsed_s": doc["elapsed_s"],
                "peak_rss_mb": doc["peak_rss_mb"],
                "signal_cache_key": doc["cache"]["signal_cache_key"],
                "maker_cache_key": doc["cache"]["maker_cache_key"],
                "cross_day_seed_sha256": doc["cache"]["cross_day_seed_sha256"],
                "converter_sha256": doc["cache"]["converter_sha256"],
                "reference_parity_passed": (doc.get("reference_parity_check") or {}).get("passed"),
                "iso_fills_total": d_row["iso_fills_total"],
                "glft_vs_0ms_drift_fills": (
                    (((doc.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft") or {}).get("fills", {}).get("diff", 0)
                    if doc.get("glft_vs_0ms_drift_audit") is not None else None
                ),
                "glft_vs_0ms_drift_gross_usdt": (
                    round(float((((doc.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft") or {}).get("gross_marked_pnl_usdt", {}).get("diff", 0.0)), 6)
                    if doc.get("glft_vs_0ms_drift_audit") is not None else None
                ),
                "source_file": src_path.name,
            })

    exp_a_sum = _summarize_group(daily_rows, EXP_A_IDS)
    exp_b_sum = _summarize_group(daily_rows, EXP_B_IDS)

    # 7-day signal health summary by extra_delay_ms
    sig_sum: list[dict[str, Any]] = []
    sig_num_cols = [
        "native_activations", "native_active_s", "native_duty_cycle",
        "native_dur_p50_ms", "native_dur_mean_ms", "native_dur_p90_ms",
        "engine_activations", "engine_episodes", "engine_active_s", "engine_duty_cycle_evaluable",
        "engine_dur_p50_ms", "engine_dur_mean_ms",
        "pred_100ms_cov", "pred_100ms_hit_rate", "pred_100ms_opp_rate", "pred_100ms_drift_bps",
        "pred_500ms_cov", "pred_500ms_hit_rate", "pred_500ms_opp_rate", "pred_500ms_drift_bps",
        "pred_1000ms_cov", "pred_1000ms_hit_rate", "pred_1000ms_opp_rate", "pred_1000ms_drift_bps",
    ]
    for sid in EXP_A_IDS:
        sub = [r for r in sig_rows if r["scenario_id"] == sid]
        srec: dict[str, Any] = {"scenario_id": sid, "sig_extra_ms": sub[0]["sig_extra_ms"], "n_days": len(sub)}
        for c in sig_num_cols:
            vals = [float(r[c]) for r in sub]
            srec[f"{c}_mean"] = round(float(np.mean(vals)), 6)
        sig_sum.append(srec)

    # 8-horizon 7-day summary
    h8_sum: list[dict[str, Any]] = []
    for clk in ("local", "exchange"):
        for sid in ALL_12_IDS:
            for h in HORIZONS_8:
                sub = [r for r in h8_rows if r["clock"] == clk and r["scenario_id"] == sid and str(r["horizon_ms"]) == h]
                h8_sum.append({
                    "clock": clk,
                    "scenario_id": sid,
                    "sig_extra_ms": sub[0]["sig_extra_ms"],
                    "ord_lat_ms": sub[0]["ord_lat_ms"],
                    "horizon_ms": int(h),
                    "glft_mean_bps_mean": round(float(np.mean([r["glft_mean_bps"] for r in sub])), 6),
                    "rsp_mean_bps_mean": round(float(np.mean([r["rsp_mean_bps"] for r in sub])), 6),
                    "delta_mean_bps_mean": round(float(np.mean([r["delta_mean_bps"] for r in sub])), 6),
                    "delta_mean_bps_sd": round(float(np.std([r["delta_mean_bps"] for r in sub], ddof=1)), 6),
                    "days_delta_pos": sum(1 for r in sub if r["delta_mean_bps"] > 0),
                    "glft_neg_rate_mean": round(float(np.mean([r["glft_neg_rate"] for r in sub])), 6),
                    "rsp_neg_rate_mean": round(float(np.mean([r["rsp_neg_rate"] for r in sub])), 6),
                    "glft_es10_bps_mean": round(float(np.mean([r["glft_es10_bps"] for r in sub])), 6),
                    "rsp_es10_bps_mean": round(float(np.mean([r["rsp_es10_bps"] for r in sub])), 6),
                    "delta_es10_bps_mean": round(float(np.mean([r["delta_es10_bps"] for r in sub])), 6),
                    "glft_sev_rate_mean": round(float(np.mean([r["glft_sev_rate"] for r in sub])), 6),
                    "rsp_sev_rate_mean": round(float(np.mean([r["rsp_sev_rate"] for r in sub])), 6),
                })

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    write_csv(out_dir / "latency_6_4_daily_84.csv", daily_rows)
    write_csv(out_dir / "latency_6_4_exp_a_signal_delay_7day.csv", exp_a_sum)
    write_csv(out_dir / "latency_6_4_exp_b_order_latency_7day.csv", exp_b_sum)
    write_csv(out_dir / "latency_6_4_signal_health_daily.csv", sig_rows)
    write_csv(out_dir / "latency_6_4_signal_health_7day.csv", sig_sum)
    write_csv(out_dir / "latency_6_4_8horizon_daily.csv", h8_rows)
    write_csv(out_dir / "latency_6_4_8horizon_7day.csv", h8_sum)

    _plot_all(out_dir / "figures", daily_rows, exp_a_sum, exp_b_sum, sig_rows, h8_rows)

    prov = {
        "schema": "section_6_4_latency_sensitivity_provenance_v1",
        "symbol": "BTC",
        "signal_exchange": "binance_futures",
        "making_exchange": "bybit_linear",
        "dates": list(BTC_DATES_7D),
        "holdout_20261130_excluded": True,
        "models": ["glft", "risk_side_pause"],
        "evaluation_protocol": "audited_scheme_b_v2",
        "exp_a_comparator_policy": "Paired same-clock GLFT(d) evaluated alongside risk_side_pause(d) at every signal delay tier to eliminate frozen-engine post-fill signal_event wakeup-clock confounding; GLFT(d) vs GLFT(0ms) drift is audited and reported transparently.",
        "total_unique_scenario_days": len(daily_rows),
        "exp_a_scenarios": list(EXP_A_IDS),
        "exp_b_scenarios": list(EXP_B_IDS),
        "gha_runs": json.loads(args.run_ids_json),
        "all_gates_passed": True,
        "all_baseline_parity_passed": all(p["reference_parity_passed"] is True for p in provenance_days if p["scenario_id"] == "sig0_ord1"),
        "all_exp_a_glft_drift_audited": all(p["glft_vs_0ms_drift_fills"] is not None for p in provenance_days if p["scenario_id"] in EXP_A_IDS and p["scenario_id"] != "sig0_ord1"),
        "scenario_days": provenance_days,
    }
    (out_dir / "latency_6_4_provenance_and_config.json").write_text(
        json.dumps(prov, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(f"AGGREGATE_LATENCY_6_4_DONE rows={len(daily_rows)} out={out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
