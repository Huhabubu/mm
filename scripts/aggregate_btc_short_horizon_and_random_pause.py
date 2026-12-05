#!/usr/bin/env python3
"""Aggregator & publication figure generator for BTC Main-Experiment Supplement:
  - Section 2 Mechanism Evaluation Special Audit (2.1, 2.2, 2.3)
  - Experiment A: 8-Horizon (1, 5, 10, 20, 50, 100, 500, 1000ms) Dual-Clock Markout
  - Experiment B: Hour-Stratified Circular-Shift `random_time_pause` (10 seeds x 7 days = 70)
                  and Fixed-Baseline `glft` Risk-Timing Identification Comparison.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

HORIZONS_8 = (1, 5, 10, 20, 50, 100, 500, 1000)
EXP_A_DET_MODELS = (
    "glft",
    "both_1p0",
    "defensive_1p0",
    "risk_side_pause",
    "reverse_direction",
    "symmetric_widen",
    "both_side_pause",
)


def _mean_or_none(vals: list[float | None]) -> float | None:
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    return float(np.mean(clean)) if clean else None


def _dist_dict(vals: list[float | None]) -> dict[str, float | None]:
    clean = [float(v) for v in vals if v is not None and math.isfinite(float(v))]
    if not clean:
        return {k: None for k in ("mean", "median", "std", "min", "p10", "p25", "p75", "p90", "max")}
    arr = np.asarray(clean, dtype=np.float64)
    return {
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


def load_day_summaries(input_dirs: list[Path]) -> list[dict[str, Any]]:
    by_date: dict[str, dict[str, Any]] = {}
    for d in input_dirs:
        for p in sorted(Path(d).rglob("*_BTC_sh_rp_summary.json")):
            obj = json.loads(p.read_text(encoding="utf-8"))
            if obj.get("status") == "complete" and obj.get("schema") == "btc_short_horizon_random_pause_v1_day":
                by_date[str(obj["date_utc"])] = obj
    return [by_date[dt] for dt in sorted(by_date.keys())]


def aggregate_all(day_objs: list[dict[str, Any]], out_dir: Path) -> dict[str, Any]:
    out_dir = Path(out_dir)
    fig_dir = out_dir / "figures"
    fig_dir.mkdir(parents=True, exist_ok=True)
    n_days = len(day_objs)
    if n_days == 0:
        raise RuntimeError("No completed *_BTC_sh_rp_summary.json files found")

    # ------------------------------------------------------------------ 1. Section 2 Audits
    audit_21_rows = []
    audit_22_rows = []
    audit_23_rows = []
    for d in day_objs:
        dt = d["date_utc"]
        a21 = d["audit_2_1_shadow_quote_and_cancel_opp"]
        qf = a21["quote_formula_comparison_at_deadline"]
        co = a21["cancel_opportunity_reverification"]
        audit_21_rows.append({
            "date_utc": dt,
            "total_glft_fills": a21["total_glft_fills"],
            "legacy_threatened": a21["legacy_threatened_count"],
            "audited_causal_threatened": a21["audited_causal_threatened_count"],
            "sig_class_mismatches": a21["signal_class_mismatches_legacy_vs_causal"],
            "legacy_only_thr": a21["legacy_only_threatened"],
            "causal_only_thr": a21["audited_causal_only_threatened"],
            "active_quote_diffs": qf["active_fills_quote_diff_count"],
            "active_quote_diff_rate": qf["active_fills_quote_diff_rate"],
            "thr_quote_diffs": qf["threatened_fills_quote_diff_count"],
            "thr_quote_diff_rate": qf["threatened_fills_quote_diff_rate"],
            "thr_diff_clamped_base": qf["threatened_diff_with_clamped_base"],
            "legacy_self_crossed": qf["legacy_formula_self_crossed_active_count"],
            "thr_would_change_diff": qf["threatened_quote_would_change_diff"],
            "legacy_rate_no_px": co["legacy_no_px_match_rate"],
            "legacy_rate_with_px": co["legacy_with_px_match_rate"],
            "formula_fix_only_rate_px": co["formula_fix_only_with_px_rate"],
            "causal_read_legacy_quote_rate_px": co["causal_read_legacy_quote_with_px_rate"],
            "full_audited_both_rate_no_px": co["full_audited_unified_both_no_px_rate"],
            "full_audited_both_rate_px": co["full_audited_unified_both_with_px_rate"],
            "full_audited_defensive_rate_px": co["full_audited_unified_defensive_with_px_rate"],
            "px_match_fail_among_cancellable_thr": co["price_match_fail_among_cancellable_threatened"],
        })
        a23 = d["audit_2_3_warmup_boundary"]
        audit_23_rows.append({
            "date_utc": dt,
            "cross_day_seed": d["cache"].get("cross_day_seed_sha256") is not None,
            **a23,
        })
        for mname in EXP_A_DET_MODELS:
            if mname not in d["models"]:
                continue
            m_loc = d["models"][mname]["markout_8h"]["clocks"]["local"]["horizons"]
            for h in HORIZONS_8:
                a22 = m_loc[str(h)]["audit_2_2_abnormal_interval_diff"]
                audit_22_rows.append({"date_utc": dt, "model": mname, "horizon_ms": h, **a22})

    df_21 = pd.DataFrame(audit_21_rows)
    df_22 = pd.DataFrame(audit_22_rows)
    df_23 = pd.DataFrame(audit_23_rows)
    df_21.to_csv(out_dir / "audit_2_1_shadow_quote_comparison.csv", index=False)
    df_22.to_csv(out_dir / "audit_2_2_abnormal_interval_diff.csv", index=False)
    df_23.to_csv(out_dir / "audit_2_3_warmup_boundary.csv", index=False)

    # ------------------------------------------------------------------ 2. Experiment A (8-Horizon Markout)
    exp_a_daily_rows = []
    tox_daily_rows = []
    su_daily_rows = []
    for d in day_objs:
        dt = d["date_utc"]
        for mname, mobj in d["models"].items():
            for clk in ("local", "exchange"):
                cobj = mobj["markout_8h"]["clocks"][clk]
                e_age = cobj["entry_quote_age_ms"]
                for h in HORIZONS_8:
                    hd = cobj["horizons"][str(h)]
                    ac = hd["all_clean"]
                    st = ac["stats"] or {}
                    ust = ac["updated_stats"] or {}
                    f_age = hd["future_quote_age_ms"]
                    thr_s = (hd["strata_clean"]["threatened"]["stats"] or {})
                    opp_s = (hd["strata_clean"]["opposite"]["stats"] or {})
                    ina_s = (hd["strata_clean"]["inactive"]["stats"] or {})
                    exp_a_daily_rows.append({
                        "date_utc": dt,
                        "model": mname,
                        "clock": clk,
                        "horizon_ms": h,
                        "fills": ac["fills"],
                        "valid_fills": ac["valid_fills"],
                        "coverage_fraction": ac["coverage_fraction"],
                        "mean_bps": st.get("mean_bps"),
                        "nw_mean_bps": st.get("notional_weighted_mean_bps"),
                        "neg_frac": st.get("negative_fraction"),
                        "p10_bps": st.get("p10_bps"),
                        "worst10_bps": st.get("worst10_mean_bps"),
                        "nw_worst10_bps": st.get("notional_weighted_worst10_mean_bps"),
                        "sev_toxic_rate": ac["severe_toxic_rate"],
                        "updated_count": ac["updated_count"],
                        "updated_rate": ac["updated_rate"],
                        "unupdated_rate": ac["unupdated_rate"],
                        "updated_mean_bps": ust.get("mean_bps"),
                        "updated_nw_mean_bps": ust.get("notional_weighted_mean_bps"),
                        "updated_worst10_bps": ust.get("worst10_mean_bps"),
                        "updated_sev_toxic_rate": ac["updated_severe_toxic_rate"],
                        "entry_age_p50_ms": e_age.get("p50"),
                        "entry_age_p90_ms": e_age.get("p90"),
                        "future_age_p50_ms": f_age.get("p50"),
                        "future_age_p90_ms": f_age.get("p90"),
                        "thr_fills": hd["strata_clean"]["threatened"]["fills"],
                        "thr_mean_bps": thr_s.get("mean_bps"),
                        "opp_fills": hd["strata_clean"]["opposite"]["fills"],
                        "opp_mean_bps": opp_s.get("mean_bps"),
                        "inact_fills": hd["strata_clean"]["inactive"]["fills"],
                        "inact_mean_bps": ina_s.get("mean_bps"),
                    })

        # 8-horizon toxicity diagnostics on fixed baseline `glft`
        for clk in ("local", "exchange"):
            for h in HORIZONS_8:
                td = d["toxicity_diagnostics_8h"][clk][str(h)]
                nt = td.get("normal_toxicity") or {}
                sv = td.get("severe_toxicity") or {}
                tox_daily_rows.append({
                    "date_utc": dt,
                    "clock": clk,
                    "horizon_ms": h,
                    "evaluated_fills": td.get("evaluated_fills"),
                    "glft_p10_bps": td.get("glft_p10_bps"),
                    "warned_mean_bps": td.get("warned_mean_bps"),
                    "unwarned_mean_bps": td.get("unwarned_mean_bps"),
                    "norm_base_rate": nt.get("base_rate"),
                    "norm_precision": nt.get("precision"),
                    "norm_recall": nt.get("recall"),
                    "norm_fpr": nt.get("fpr"),
                    "norm_false_alarm": nt.get("false_alarm_rate"),
                    "sev_base_rate": sv.get("base_rate"),
                    "sev_precision": sv.get("precision"),
                    "sev_recall": sv.get("recall"),
                    "sev_fpr": sv.get("fpr"),
                    "sev_false_alarm": sv.get("false_alarm_rate"),
                    "sev_tp_mean_bps": sv.get("tp_mean_bps"),
                    "sev_fn_mean_bps": sv.get("fn_mean_bps"),
                })

        # Shared & unique 8-horizon
        for mname, su in (d.get("shared_and_unique_8h") or {}).items():
            for h in HORIZONS_8:
                sh = su["horizons"][str(h)]
                su_daily_rows.append({
                    "date_utc": dt,
                    "model": mname,
                    "horizon_ms": h,
                    "shared_count": su["shared_count"],
                    "baseline_only_count": su["baseline_only_count"],
                    "model_only_count": su["model_only_count"],
                    "shared_base_mean_bps": (sh["shared_baseline"]["stats"] or {}).get("mean_bps"),
                    "baseline_only_mean_bps": (sh["baseline_only"]["stats"] or {}).get("mean_bps"),
                    "model_only_mean_bps": (sh["model_only"]["stats"] or {}).get("mean_bps"),
                    "baseline_only_worst10_bps": (sh["baseline_only"]["stats"] or {}).get("worst10_mean_bps"),
                    "model_only_worst10_bps": (sh["model_only"]["stats"] or {}).get("worst10_mean_bps"),
                })

    df_exp_a_daily = pd.DataFrame(exp_a_daily_rows)
    df_exp_a_daily.to_csv(out_dir / "exp_a_8horizon_markout_daily.csv", index=False)

    # Collapse random_direction_seed_* and random_time_pause_seed_* into family means for clean summary table
    def _family(m: str) -> str:
        if m.startswith("random_direction_seed_"):
            return "random_direction_10seed_mean"
        if m.startswith("random_time_pause_seed_"):
            return "random_time_pause_10seed_mean"
        return m

    df_exp_a_fam = df_exp_a_daily.copy()
    df_exp_a_fam["model_group"] = df_exp_a_fam["model"].map(_family)
    # First average across seeds within each day, then equal-weight across days!
    num_cols = [c for c in df_exp_a_fam.columns if c not in ("date_utc", "model", "model_group", "clock", "horizon_ms")]
    df_exp_a_day_grp = df_exp_a_fam.groupby(["date_utc", "model_group", "clock", "horizon_ms"], as_index=False)[num_cols].mean()
    df_exp_a_summary = df_exp_a_day_grp.groupby(["model_group", "clock", "horizon_ms"], as_index=False)[num_cols].mean()
    df_exp_a_summary.to_csv(out_dir / "exp_a_8horizon_markout_summary.csv", index=False)

    df_tox_daily = pd.DataFrame(tox_daily_rows)
    df_tox_daily.to_csv(out_dir / "exp_a_toxicity_8horizon_daily.csv", index=False)
    tox_num = [c for c in df_tox_daily.columns if c not in ("date_utc", "clock", "horizon_ms")]
    df_tox_sum = df_tox_daily.groupby(["clock", "horizon_ms"], as_index=False)[tox_num].mean()
    df_tox_sum.to_csv(out_dir / "exp_a_toxicity_8horizon_summary.csv", index=False)

    df_su_daily = pd.DataFrame(su_daily_rows)
    df_su_daily.to_csv(out_dir / "exp_a_shared_unique_8horizon_daily.csv", index=False)
    df_su_fam = df_su_daily.copy()
    df_su_fam["model_group"] = df_su_fam["model"].map(_family)
    su_num = [c for c in df_su_fam.columns if c not in ("date_utc", "model", "model_group", "horizon_ms")]
    df_su_sum = df_su_fam.groupby(["date_utc", "model_group", "horizon_ms"], as_index=False)[su_num].mean().groupby(["model_group", "horizon_ms"], as_index=False)[su_num].mean()
    df_su_sum.to_csv(out_dir / "exp_a_shared_unique_8horizon_summary.csv", index=False)

    # ------------------------------------------------------------------ 3. Experiment B (Random-Time Pause)
    sched_rows = []
    exp_b_daily_rows = []
    rt_fixed_rows = []
    for d in day_objs:
        dt = d["date_utc"]
        sa = d["exp_b_schedule_matching_audit"]
        for sd_str, s_aud in sorted(sa["audit_by_seed"].items(), key=lambda x: int(x[0])):
            m_rp = d["models"][f"random_time_pause_seed_{sd_str}"]
            no_ord = m_rp.get("bilateral_no_order_audit") or {}
            sched_rows.append({
                "date_utc": dt,
                "seed": int(sd_str),
                "schedule_sha256": s_aud["schedule_sha256"][:16],
                "tradable_total_s": s_aud["tradable_total_ns"] / 1e9,
                "real_pause_total_s": s_aud["real_pause_total_ns"] / 1e9,
                "random_pause_total_s": s_aud["random_pause_total_ns"] / 1e9,
                "total_duration_diff_ns": s_aud["total_duration_diff_ns"],
                "max_hourly_duration_diff_ns": s_aud["max_hourly_duration_diff_ns"],
                "real_pause_frac": s_aud["real_pause_fraction"],
                "random_pause_frac": s_aud["random_pause_fraction"],
                "real_events": s_aud["real_event_count"],
                "random_events": s_aud["random_event_count"],
                "event_count_diff": s_aud["event_count_diff"],
                "hour_boundary_splits_in_real": s_aud["hour_boundary_splits_in_real"],
                "wrap_around_splits": s_aud["wrap_around_splits"],
                "isolation_gap_splits": s_aud["isolation_gap_splits"],
                "overlap_frac_of_real_pause": s_aud["overlap_fraction_of_real_pause"],
                "real_dur_p50_ms": s_aud["real_duration_dist"]["p50_ms"],
                "rand_dur_p50_ms": s_aud["random_duration_dist"]["p50_ms"],
                "real_dur_mean_ms": s_aud["real_duration_dist"]["mean_ms"],
                "rand_dur_mean_ms": s_aud["random_duration_dist"]["mean_ms"],
                "actual_zero_orders_both_frac": no_ord.get("zero_orders_both_fraction"),
                "actual_no_cancellable_both_frac": no_ord.get("no_cancellable_both_fraction"),
            })

        glft_t = d["models"]["glft"]["trading"]
        bsp_t = d["models"]["both_side_pause"]["trading"]
        for mname in ["glft", "both_side_pause"] + [f"random_time_pause_seed_{s}" for s in range(10)]:
            if mname not in d["models"]:
                continue
            mobj = d["models"][mname]
            tr = mobj["trading"]
            s1 = mobj["stage1"]
            no_ord = mobj.get("bilateral_no_order_audit") or {}
            loc_h = mobj["markout_8h"]["clocks"]["local"]["horizons"]
            fs = tr["fee_scenarios"]
            exp_b_daily_rows.append({
                "date_utc": dt,
                "model": mname,
                "gross_pnl_usdt": tr["gross_marked_pnl_usdt"],
                "delta_vs_glft_usdt": tr["gross_marked_pnl_usdt"] - glft_t["gross_marked_pnl_usdt"],
                "delta_vs_bsp_usdt": tr["gross_marked_pnl_usdt"] - bsp_t["gross_marked_pnl_usdt"],
                "gross_pnl_bps": tr["gross_pnl_per_turnover_bps"],
                "net_plus2bps_usdt": fs["maker_plus2p0bps"]["net_pnl_usdt"],
                "net_minus0p5bps_usdt": fs["maker_minus0p5bps"]["net_pnl_usdt"],
                "fills": tr["fills"],
                "fill_change_vs_glft_pct": (tr["fills"] - glft_t["fills"]) / glft_t["fills"] if glft_t["fills"] else 0.0,
                "turnover_usdt": tr["turnover_usdt"],
                "spread_capture_a_usdt": s1["spread_capture_a_usdt"],
                "inventory_pnl_a_usdt": s1["inventory_pnl_a_usdt"],
                "rms_inventory": tr["rms_inventory_contracts"],
                "max_abs_position": tr["max_abs_position_contracts"],
                "submissions": mobj["submissions"],
                "cancel_requests": mobj["cancel_requests"],
                "max_ops_per_sec": mobj["max_ops_per_sec"],
                "zero_orders_both_frac": no_ord.get("zero_orders_both_fraction"),
                "no_cancellable_both_frac": no_ord.get("no_cancellable_both_fraction"),
                "tm_10ms_bps": (loc_h["10"]["all_clean"]["stats"] or {}).get("mean_bps"),
                "tm_50ms_bps": (loc_h["50"]["all_clean"]["stats"] or {}).get("mean_bps"),
                "tm_100ms_bps": (loc_h["100"]["all_clean"]["stats"] or {}).get("mean_bps"),
                "tm_500ms_bps": (loc_h["500"]["all_clean"]["stats"] or {}).get("mean_bps"),
                "tm_500ms_worst10_bps": (loc_h["500"]["all_clean"]["stats"] or {}).get("worst10_mean_bps"),
                "tm_500ms_norm_toxic_rate": loc_h["500"]["all_clean"]["normal_toxic_rate"],
                "tm_500ms_sev_toxic_rate": loc_h["500"]["all_clean"]["severe_toxic_rate"],
                "tm_1000ms_bps": (loc_h["1000"]["all_clean"]["stats"] or {}).get("mean_bps"),
                "tm_1000ms_worst10_bps": (loc_h["1000"]["all_clean"]["stats"] or {}).get("worst10_mean_bps"),
            })

        # Fixed baseline risk-timing (Section 4.6)
        rt = d["exp_b_fixed_baseline_risk_timing"]
        for w_label, w_obj in [("real_pause", rt["real_pause"])] + [
            (f"random_pause_seed_{s}", rt["random_pause_by_seed"][str(s)]) for s in range(10)
        ]:
            for h in HORIZONS_8:
                hh = w_obj["horizons"][str(h)]
                nt = hh.get("normal_toxicity") or {}
                sv = hh.get("severe_toxicity") or {}
                rt_fixed_rows.append({
                    "date_utc": dt,
                    "window_type": w_label,
                    "horizon_ms": h,
                    "evaluated_fills": hh.get("evaluated_fills"),
                    "covered_fills": hh.get("covered_fills"),
                    "covered_fill_fraction": hh.get("covered_fill_fraction"),
                    "covered_mean_tm_bps": hh.get("covered_mean_tm_bps"),
                    "covered_worst10_bps": hh.get("covered_worst10_bps"),
                    "uncovered_mean_tm_bps": hh.get("uncovered_mean_tm_bps"),
                    "covered_net_markout_usdt": hh.get("covered_net_markout_usdt"),
                    "norm_tp": nt.get("tp"),
                    "norm_precision": nt.get("precision"),
                    "norm_recall": nt.get("recall"),
                    "norm_adverse_loss_usdt": nt.get("covered_adverse_loss_usdt"),
                    "norm_adverse_loss_share": nt.get("covered_adverse_loss_share"),
                    "sev_tp": sv.get("tp"),
                    "sev_precision": sv.get("precision"),
                    "sev_recall": sv.get("recall"),
                    "sev_adverse_loss_usdt": sv.get("covered_adverse_loss_usdt"),
                    "sev_adverse_loss_share": sv.get("covered_adverse_loss_share"),
                })

    df_sched = pd.DataFrame(sched_rows)
    df_exp_b_daily = pd.DataFrame(exp_b_daily_rows)
    df_rt_daily = pd.DataFrame(rt_fixed_rows)
    df_sched.to_csv(out_dir / "exp_b_schedule_matching_audit.csv", index=False)
    df_exp_b_daily.to_csv(out_dir / "exp_b_daily_all.csv", index=False)
    df_rt_daily.to_csv(out_dir / "exp_b_fixed_baseline_risk_timing_daily.csv", index=False)

    # 10-seed distribution for `random_time_pause`
    rp_10_rows = []
    for s in range(10):
        sub = df_exp_b_daily[df_exp_b_daily["model"] == f"random_time_pause_seed_{s}"]
        if len(sub) == 0:
            continue
        row = {"seed": s, "days": len(sub)}
        for col in [c for c in sub.columns if c not in ("date_utc", "model")]:
            row[f"mean_{col}"] = float(sub[col].mean())
        row["bsp_beats_seed_days_gross"] = int((sub["delta_vs_bsp_usdt"] < 0).sum())
        rp_10_rows.append(row)
    df_rp_10 = pd.DataFrame(rp_10_rows)
    df_rp_10.to_csv(out_dir / "exp_b_random_time_pause_10seed_summary.csv", index=False)

    # Comparison summary: glft vs both_side_pause vs random_time_pause (10-seed mean/median/std)
    bsp_sub = df_exp_b_daily[df_exp_b_daily["model"] == "both_side_pause"]
    glft_sub = df_exp_b_daily[df_exp_b_daily["model"] == "glft"]
    rp_dist_json: dict[str, Any] = {
        "days": n_days,
        "n_seeds": len(df_rp_10),
        "metrics": {},
        "both_side_pause_beats_n_of_10_seeds": {},
    }
    for col in ("gross_pnl_usdt", "gross_pnl_bps", "fills", "tm_10ms_bps", "tm_50ms_bps", "tm_100ms_bps", "tm_500ms_bps", "tm_500ms_worst10_bps", "tm_500ms_sev_toxic_rate", "rms_inventory"):
        mc = f"mean_{col}"
        rp_dist_json["metrics"][mc] = _dist_dict(df_rp_10[mc].tolist())
        bsp_val = float(bsp_sub[col].mean())
        if col in ("tm_500ms_sev_toxic_rate", "rms_inventory"):
            beats = int((df_rp_10[mc] > bsp_val).sum())
        else:
            beats = int((df_rp_10[mc] < bsp_val).sum())
        rp_dist_json["both_side_pause_beats_n_of_10_seeds"][mc] = beats
    (out_dir / "exp_b_random_time_pause_distribution.json").write_text(
        json.dumps(rp_dist_json, indent=2) + "\n", encoding="utf-8"
    )

    # Fixed baseline risk-timing 7-day summary (real_pause vs random_pause 10-seed mean/std)
    df_rt_fam = df_rt_daily.copy()
    df_rt_fam["window_group"] = df_rt_fam["window_type"].map(
        lambda x: "random_pause_10seed_mean" if x.startswith("random_pause_seed_") else x
    )
    rt_num = [c for c in df_rt_fam.columns if c not in ("date_utc", "window_type", "window_group", "horizon_ms")]
    df_rt_sum = (
        df_rt_fam.groupby(["date_utc", "window_group", "horizon_ms"], as_index=False)[rt_num]
        .mean()
        .groupby(["window_group", "horizon_ms"], as_index=False)[rt_num]
        .mean()
    )
    df_rt_sum.to_csv(out_dir / "exp_b_fixed_baseline_risk_timing_summary.csv", index=False)

    # ------------------------------------------------------------------ 4. Publication Figures
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    # Fig A1: 8-Horizon Markout Curves (all valid + updated only) + Signal Duration Reference
    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.2), dpi=180)
    x_pos = np.arange(len(HORIZONS_8))
    x_lbl = [f"{h}ms" for h in HORIZONS_8]
    styles = [
        ("glft", "glft (baseline)", "#1f2937", "--", "o"),
        ("both_1p0", "both_1p0 (real dir)", "#1f77b4", "-", "o"),
        ("defensive_1p0", "defensive_1p0", "#0ea5e9", "-", "^"),
        ("risk_side_pause", "risk_side_pause", "#14b8a6", "-", "v"),
        ("symmetric_widen", "symmetric_widen", "#2ca02c", ":", "s"),
        ("both_side_pause", "both_side_pause", "#9467bd", ":", "D"),
        ("random_direction_10seed_mean", "random_dir (10-seed)", "#ff7f0e", "-.", "x"),
        ("reverse_direction", "reverse_direction", "#d62728", "--", "s"),
    ]
    loc_sum = df_exp_a_summary[df_exp_a_summary["clock"] == "local"]
    for mkey, lbl, col, ls, mk in styles:
        sub = loc_sum[loc_sum["model_group"] == mkey].sort_values("horizon_ms")
        if len(sub) != len(HORIZONS_8):
            continue
        axes[0].plot(x_pos, sub["mean_bps"], label=lbl, color=col, linestyle=ls, marker=mk, lw=1.8, ms=4.5)
        axes[1].plot(x_pos, sub["updated_mean_bps"], label=lbl, color=col, linestyle=ls, marker=mk, lw=1.8, ms=4.5)
    # Signal episode duration median marker (~14ms sits between 10ms (idx 2) and 20ms (idx 3))
    med_durs = [d["frozen_signal_summary"]["episodes"]["duration_ms"]["p50"] for d in day_objs]
    mean_med_dur = float(np.mean(med_durs))
    for ax_i, title in ((0, "All Clean Valid Fills: Mean TM (bps)"), (1, "Future Quote Updated Only: Mean TM (bps)")):
        axes[ax_i].axvspan(2.0, 3.0, color="#fef3c7", alpha=0.55, label=f"Signal ep p50 ({mean_med_dur:.1f}ms)" if ax_i == 0 else None)
        axes[ax_i].set_xticks(x_pos)
        axes[ax_i].set_xticklabels(x_lbl, rotation=30)
        axes[ax_i].set_title(title, fontsize=10.5, fontweight="bold")
        axes[ax_i].set_ylabel("Total Markout (bps)")
        axes[ax_i].grid(alpha=0.25)
    axes[0].legend(fontsize=7.5, loc="lower left")

    # Panel 3: Future Quote Updated Rate & Coverage across 8 horizons (`glft` & `both_1p0`)
    for mkey, lbl, col, mk in (("glft", "glft updated rate", "#1f2937", "o"), ("both_1p0", "both_1p0 updated rate", "#1f77b4", "^")):
        sub = loc_sum[loc_sum["model_group"] == mkey].sort_values("horizon_ms")
        axes[2].plot(x_pos, 100.0 * sub["updated_rate"], label=lbl, color=col, marker=mk, lw=2.0)
    axes[2].axvspan(2.0, 3.0, color="#fef3c7", alpha=0.55)
    axes[2].set_xticks(x_pos)
    axes[2].set_xticklabels(x_lbl, rotation=30)
    axes[2].set_title("Future Quote Updated Rate (%)", fontsize=10.5, fontweight="bold")
    axes[2].set_ylabel("Updated Quotes (%)")
    axes[2].set_ylim(0, 105)
    axes[2].grid(alpha=0.25)
    axes[2].legend(fontsize=8.5, loc="lower right")
    fig.suptitle(f"Experiment A: BTC 8-Horizon Total Markout & Quote-Update Coverage ({n_days}d, Local Clock)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(fig_dir / "fig_exp_a_8horizon_markout.png", dpi=180)
    plt.close(fig)

    # Fig A2: Toxicity Precision & Recall across 8 horizons
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=180)
    t_loc = df_tox_sum[df_tox_sum["clock"] == "local"].sort_values("horizon_ms")
    t_exc = df_tox_sum[df_tox_sum["clock"] == "exchange"].sort_values("horizon_ms")
    axes[0].plot(x_pos, 100 * t_loc["norm_precision"], "o-", color="#1f77b4", label="Normal Precision (local)")
    axes[0].plot(x_pos, 100 * t_loc["norm_base_rate"], "o--", color="#6b7280", label="Normal Base Rate (local)")
    axes[0].plot(x_pos, 100 * t_exc["norm_precision"], "s:", color="#0ea5e9", label="Normal Precision (exch)")
    axes[0].set_xticks(x_pos); axes[0].set_xticklabels(x_lbl, rotation=30)
    axes[0].set_title("Normal Toxicity (TM < 0) Precision vs Base Rate", fontweight="bold")
    axes[0].set_ylabel("Rate (%)"); axes[0].grid(alpha=0.25); axes[0].legend(fontsize=8)

    axes[1].plot(x_pos, 100 * t_loc["sev_precision"], "o-", color="#d62728", label="Severe Precision (local)")
    axes[1].plot(x_pos, 100 * t_loc["sev_recall"], "^-", color="#2ca02c", label="Severe Recall (local)")
    axes[1].plot(x_pos, 100 * t_loc["sev_base_rate"], "--", color="#6b7280", label="Severe Base Rate (10%)")
    axes[1].set_xticks(x_pos); axes[1].set_xticklabels(x_lbl, rotation=30)
    axes[1].set_title("Severe Toxicity (<= Daily GLFT p10) Precision & Recall", fontweight="bold")
    axes[1].set_ylabel("Rate (%)"); axes[1].grid(alpha=0.25); axes[1].legend(fontsize=8)
    fig.suptitle(f"Experiment A: Cross-Exchange Signal Toxicity Identification vs Horizon (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(fig_dir / "fig_exp_a_toxicity_vs_horizon.png", dpi=180)
    plt.close(fig)

    # Fig B1: Real `both_side_pause` vs 10-seed `random_time_pause` distribution
    fig, axes = plt.subplots(2, 2, figsize=(13.0, 8.2), dpi=180)
    panels = [
        ("gross_pnl_usdt", "Mean Zero-Fee Gross PnL (USDT)", axes[0, 0]),
        ("gross_pnl_bps", "Mean Gross PnL / Turnover (bps)", axes[0, 1]),
        ("tm_500ms_bps", "Mean Total Markout 500ms (bps)", axes[1, 0]),
        ("tm_500ms_worst10_bps", "Mean 500ms Worst10 Markout (bps)", axes[1, 1]),
    ]
    y_seeds = np.arange(len(df_rp_10))
    for col, title, ax in panels:
        mc = f"mean_{col}"
        vals = df_rp_10[mc].to_numpy(dtype=float)
        glft_v = float(glft_sub[col].mean())
        bsp_v = float(bsp_sub[col].mean())
        ax.axvspan(vals.min(), vals.max(), color="#ff7f0e", alpha=0.14)
        ax.scatter(vals, y_seeds, color="#ff7f0e", s=55, zorder=4, label="Random-time pause seeds (0..9)")
        ax.axvline(vals.mean(), color="#ff7f0e", ls="--", lw=1.6, label=f"Random-time mean ({vals.mean():.3f})")
        ax.axvline(glft_v, color="#1f2937", ls="--", lw=1.8, label=f"glft baseline ({glft_v:.3f})")
        ax.axvline(bsp_v, color="#9467bd", ls="-", lw=2.3, label=f"both_side_pause real ({bsp_v:.3f})")
        ax.set_yticks(y_seeds)
        ax.set_yticklabels([f"seed {s}" for s in df_rp_10["seed"]])
        ax.set_title(title, fontsize=10.5, fontweight="bold")
        ax.grid(alpha=0.25)
        ax.legend(fontsize=7.8, loc="best")
    fig.suptitle(f"Experiment B: Real Signal Pause (`both_side_pause`) vs 10-Seed Random-Time Pause (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(fig_dir / "fig_exp_b_pause_distribution.png", dpi=180)
    plt.close(fig)

    # Fig B2: Fixed-Baseline GLFT Risk-Timing Identification (Real vs Random Pause Windows)
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=180)
    r_real = df_rt_sum[df_rt_sum["window_group"] == "real_pause"].sort_values("horizon_ms")
    r_rand = df_rt_sum[df_rt_sum["window_group"] == "random_pause_10seed_mean"].sort_values("horizon_ms")
    axes[0].plot(x_pos, 100 * r_real["sev_recall"], "o-", color="#9467bd", lw=2.2, label="Real signal pause (severe recall)")
    axes[0].plot(x_pos, 100 * r_rand["sev_recall"], "s--", color="#ff7f0e", lw=2.0, label="Random-time pause 10-seed mean")
    axes[0].plot(x_pos, 100 * r_real["covered_fill_fraction"], "^:", color="#6b7280", lw=1.5, label="Real pause all-fill coverage")
    axes[0].plot(x_pos, 100 * r_rand["covered_fill_fraction"], "v:", color="#d97706", lw=1.5, label="Random pause all-fill coverage")
    axes[0].set_xticks(x_pos); axes[0].set_xticklabels(x_lbl, rotation=30)
    axes[0].set_title("Fixed GLFT Fill Set: Severe Toxic Recall & Fill Coverage (%)", fontweight="bold")
    axes[0].set_ylabel("Share of Baseline GLFT Fills (%)"); axes[0].grid(alpha=0.25); axes[0].legend(fontsize=7.8)

    axes[1].plot(x_pos, r_real["covered_mean_tm_bps"], "o-", color="#9467bd", lw=2.2, label="Real pause covered fills TM")
    axes[1].plot(x_pos, r_rand["covered_mean_tm_bps"], "s--", color="#ff7f0e", lw=2.0, label="Random pause covered fills TM")
    axes[1].plot(x_pos, r_real["uncovered_mean_tm_bps"], "^:", color="#1f2937", lw=1.5, label="Outside real pause TM")
    axes[1].set_xticks(x_pos); axes[1].set_xticklabels(x_lbl, rotation=30)
    axes[1].set_title("Fixed GLFT Fill Set: Mean TM Inside vs Outside Pause Window", fontweight="bold")
    axes[1].set_ylabel("Total Markout (bps)"); axes[1].grid(alpha=0.25); axes[1].legend(fontsize=8)
    fig.suptitle(f"Experiment B: Fixed-Baseline Risk-Timing Identification Across Horizons (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    fig.savefig(fig_dir / "fig_exp_b_fixed_baseline_risk_timing.png", dpi=180)
    plt.close(fig)

    summary_res = {
        "dates_loaded": [d["date_utc"] for d in day_objs],
        "n_days": n_days,
        "all_noop_passed": all(d["exp_b_noop_timer_check"]["passed"] for d in day_objs),
        "all_parity_ok": all(all(d["parity_checks"].values()) for d in day_objs),
        "audit_2_1_means": {
            "legacy_cancel_rate_px": float(df_21["legacy_rate_with_px"].mean()),
            "full_audited_both_rate_px": float(df_21["full_audited_both_rate_px"].mean()),
            "thr_quote_diffs_total": int(df_21["thr_quote_diffs"].sum()),
            "sig_class_mismatches_total": int(df_21["sig_class_mismatches"].sum()),
        },
        "exp_b_summary": {
            "glft_gross_usdt": float(glft_sub["gross_pnl_usdt"].mean()),
            "both_side_pause_gross_usdt": float(bsp_sub["gross_pnl_usdt"].mean()),
            "random_time_pause_10seed_mean_usdt": rp_dist_json["metrics"]["mean_gross_pnl_usdt"]["mean"],
            "bsp_beats_n_of_10_seeds": rp_dist_json["both_side_pause_beats_n_of_10_seeds"],
        },
    }
    return summary_res


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Aggregate BTC short-horizon Markout & random-time pause results")
    ap.add_argument("--input-dirs", nargs="+", required=True)
    ap.add_argument("--out-dir", required=True)
    args = ap.parse_args(argv)

    day_objs = load_day_summaries([Path(p) for p in args.input_dirs])
    res = aggregate_all(day_objs, Path(args.out_dir))
    print("AGGREGATE_SH_RP_DONE", json.dumps(res, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
