#!/usr/bin/env python3
"""Section 6.6 Engineering Gate (Job 1):
1. Run all 10 synthetic unit tests in `scripts/test_parameter_robustness_6_6.py`.
2. Replay 2026-11-28 Bybit BTC default P0 (glft + risk_side_pause) strictly from
   verified v2 cache and verify exact regression parity against frozen official
   archives (core metrics, sizing/GLFT params, signal health, warmup boundary,
   8-horizon dual-clock Markout, isolation, and 5D shadow parity).
"""
from __future__ import annotations

import argparse
import gc
import json
import math
import os
from pathlib import Path
import shutil
import sys
import time
from typing import Any

CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
for _p in (
    CODE / "repo" / "kaggle" / "tasks",
    CODE / "repo" / "scripts",
    CODE / "collector" / "python",
    Path(__file__).resolve().parent,
    Path(__file__).resolve().parents[2] / "scripts",
):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import unified_backtest as ub  # noqa: E402
import bybit_empirical_batch as beb  # noqa: E402


def _verify_p0_20261128(research: dict[str, Any], ref: dict[str, Any]) -> dict[str, Any]:
    diffs: dict[str, Any] = {}
    s5a_map = {r["model"]: r for r in (research.get("stage5a") or {}).get("table") or ()}
    s1_map = (research.get("stage1") or {}).get("models") or {}
    models_map = research.get("models") or {}
    emp = research.get("empirical_v2") or {}
    aud = emp.get("audited_eval_v2") or {}

    # 1. Core models (glft + risk_side_pause)
    for mname in ("glft", "risk_side_pause"):
        m_diffs: dict[str, Any] = {}
        r_ref = ref["core_models"][mname]
        r5a = s5a_map[mname]
        r1 = s1_map[mname]
        mobj = models_map[mname]
        tr = mobj["trading"]
        iso = mobj["isolation_audit"]

        for label, actual, exp_key in (
            ("fills", int(r5a["fills"]), "fills"),
            ("buy_fills", int(r5a["buy_fills"]), "buy_fills"),
            ("sell_fills", int(r5a["sell_fills"]), "sell_fills"),
            ("submits", int(r5a["submits"]), "submits"),
            ("cancels", int(r5a["cancels"]), "cancels"),
            ("max_ops_per_s", int(r5a["max_order_ops_per_s"]), "max_ops_per_s"),
            ("iso_fills", int(iso["fills_during_isolation_verified"]), "iso_fills"),
        ):
            exp = int(float(r_ref[exp_key]))
            if actual != exp:
                m_diffs[label] = {"actual": actual, "reference": exp, "diff": actual - exp}

        for label, actual, exp_key, tol in (
            ("turnover_usdt", float(r5a["turnover_usdt"]), "turnover_usdt", 1e-4),
            ("gross_pnl_usdt", float(r5a["gross_marked_pnl_usdt"]), "gross_pnl_usdt", 1e-5),
            ("net_pnl_plus2bps_usdt", float(tr["net_marked_pnl_usdt_2bps"]), "net_pnl_plus2bps_usdt", 1e-5),
            ("spread_capture_a_usdt", float(r1["spread_capture_usdt"]), "spread_capture_a_usdt", 1e-5),
            ("inventory_pnl_a_usdt", float(r1["inventory_price_pnl_usdt"]), "inventory_pnl_a_usdt", 1e-5),
            ("rms_inventory_contracts", float(r5a["rms_inventory_contracts"]), "rms_inventory_contracts", 1e-7),
            ("pos_std_contracts", float(tr["position_std_contracts"]), "pos_std_contracts", 1e-7),
            ("mean_abs_inventory_contracts", float(tr["mean_abs_inventory_contracts"]), "mean_abs_inventory_contracts", 1e-7),
            ("max_abs_position_contracts", float(r5a["max_abs_position_contracts"]), "max_abs_position_contracts", 1e-9),
            ("end_position_contracts", float(r5a["end_position_contracts"]), "end_position_contracts", 1e-9),
        ):
            exp = float(r_ref[exp_key])
            if not math.isclose(actual, exp, rel_tol=0.0, abs_tol=tol):
                m_diffs[label] = {"actual": actual, "reference": exp, "diff": actual - exp}

        if m_diffs:
            diffs[f"core_{mname}"] = m_diffs

    # 2. Sizing & GLFT calibration medians
    sz_diffs: dict[str, Any] = {}
    scen = research["effective_parameters"]["scenario"]
    cal = emp["glft_calibration_trajectory"]
    sz_ref = ref["sizing"]
    for label, actual, exp_key, tol in (
        ("pretrade_mid_usdt", float(scen["pretrade_mid_usdt"]), "pretrade_mid_usdt", 1e-6),
        ("order_qty", float(scen["qty"]), "order_qty", 1e-12),
        ("position_cap", float(scen["position_cap"]), "position_cap", 1e-12),
        ("gamma_code", float(scen["gamma_code"]), "gamma_code", 1e-12),
        ("cal_updates", float(cal["count"]), "cal_updates", 0.0),
        ("A_median", float(cal["summary"]["A_per_second"]["quantiles"]["p50"]), "A_median", 1e-6),
        ("k_median", float(cal["summary"]["k_per_real_tick"]["quantiles"]["p50"]), "k_median", 1e-6),
        ("sigma_median", float(cal["summary"]["sigma_tick_per_sqrt_second"]["quantiles"]["p50"]), "sigma_median", 1e-6),
        ("half_spread_ticks_median", float(cal["summary"]["half_spread_ticks"]["quantiles"]["p50"]), "half_spread_ticks_median", 1e-6),
        ("skew_ticks_median", float(cal["summary"]["skew_ticks_per_contract"]["quantiles"]["p50"]), "skew_ticks_median", 1e-4),
    ):
        exp = float(sz_ref[exp_key])
        if not math.isclose(actual, exp, rel_tol=0.0, abs_tol=tol):
            sz_diffs[label] = {"actual": actual, "reference": exp, "diff": actual - exp}
    if sz_diffs:
        diffs["sizing_and_glft"] = sz_diffs

    # 3. Native BBO signal health
    sh_diffs: dict[str, Any] = {}
    sh_act = emp["signal_health_native_bbo"]
    sh_ref = ref["signal_health"]
    if int(sh_act["episodes"]["total_activations"]) != int(float(sh_ref["total_activations"])):
        sh_diffs["total_activations"] = {
            "actual": int(sh_act["episodes"]["total_activations"]),
            "reference": int(float(sh_ref["total_activations"])),
        }
    if not math.isclose(float(sh_act["session"]["duty_cycle"]), float(sh_ref["duty_cycle"]), rel_tol=0.0, abs_tol=1e-7):
        sh_diffs["duty_cycle"] = {
            "actual": float(sh_act["session"]["duty_cycle"]),
            "reference": float(sh_ref["duty_cycle"]),
        }
    if sh_diffs:
        diffs["signal_health"] = sh_diffs

    # 4. Warmup boundary & shadow 5D parity
    wb_diffs: dict[str, Any] = {}
    wb_act = aud["audit_2_3_warmup_boundary"]
    wb_ref = ref["warmup_boundary"]
    for k in ("engine_t0_ns", "first_fit_ns", "first_decision_ns", "first_submit_ns",
              "first_fill_observed_ns", "first_fill_exchange_ns",
              "decisions_before_strict_600s", "submits_before_strict_600s",
              "cancels_before_strict_600s", "fills_before_strict_600s"):
        ref_i = int(str(wb_ref[k]).strip())
        if int(wb_act[k]) != ref_i:
            wb_diffs[k] = {"actual": int(wb_act[k]), "reference": ref_i}
    if not bool(wb_act.get("strict_warmup_gate_passed", False)):
        wb_diffs["strict_warmup_gate_passed"] = wb_act.get("strict_warmup_gate_passed")
    if not bool(emp["shadow_full_5d_parity"].get("parity_verified", False)):
        wb_diffs["shadow_full_5d_parity"] = emp["shadow_full_5d_parity"]
    if wb_diffs:
        diffs["warmup_and_shadow"] = wb_diffs

    # 5. 8-horizon dual-clock Markout (all 16 clock x horizon pairs for glft & risk_side_pause)
    mo_diffs: dict[str, Any] = {}
    mo_by_m = aud["markout_8h_by_model"]
    for mname in ("glft", "risk_side_pause"):
        for clk in ("local", "exchange"):
            for h in (1, 5, 10, 20, 50, 100, 500, 1000):
                key = f"{clk}_{h}ms"
                exp = ref["markout_8h"][mname][key]
                blk = mo_by_m[mname]["clocks"][clk]["horizons"][str(h)]["all_clean"]
                st = blk["stats"]
                if int(blk["valid_fills"]) != int(exp["valid_fills"]):
                    mo_diffs[f"{mname}.{key}.valid_fills"] = {"actual": int(blk["valid_fills"]), "ref": int(exp["valid_fills"])}
                for f_act, f_ref in (
                    ("mean_bps", "mean_bps"),
                    ("notional_weighted_mean_bps", "nw_mean_bps"),
                    ("negative_fraction", "neg_frac"),
                    ("p10_bps", "p10_bps"),
                    ("worst10_mean_bps", "worst10_bps"),
                ):
                    if not math.isclose(float(st[f_act]), float(exp[f_ref]), rel_tol=0.0, abs_tol=1e-6):
                        mo_diffs[f"{mname}.{key}.{f_ref}"] = {"actual": float(st[f_act]), "ref": float(exp[f_ref])}
    if mo_diffs:
        diffs["markout_8h"] = mo_diffs

    return {
        "passed": len(diffs) == 0,
        "checks_run": [
            "core_glft", "core_risk_side_pause", "sizing_and_glft",
            "signal_health", "warmup_and_shadow", "markout_8h_16x2",
        ],
        "diffs": diffs,
    }


def main() -> int:
    import csv
    import importlib

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", nargs="+", default=["2026-11-28"])
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--inventory", default="reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv")
    ap.add_argument("--audit-gaps", default="reports/data_audit_20261123_20261129/connection_gap_intervals.csv")
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--p0-ref-28", default="configs/p0_20261128_regression_reference.json")
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args()

    date_utc = str(args.dates[0])
    t_all = time.time()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    try:
        setup_info: dict[str, Any] = {}
        if not args.skip_kaggle_setup:
            setup_info = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        # 1. Run all 10 synthetic unit tests (requires hftbacktest/numba from setup_kaggle_env)
        import test_parameter_robustness_6_6 as tpr
        t_tests = time.time()
        unit_res = tpr.run_all_tests()
        unit_elapsed = round(time.time() - t_tests, 2)
        print(f"SYNTHETIC_TESTS_ALL_PASSED count={unit_res['tests_passed']} elapsed={unit_elapsed}s", flush=True)

        # 2. Setup strict cache-only Bybit BTC 2026-11-28 replay
        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import build_strategy_isolation_intervals
        from tokyo_l2_research_stages import run_models_on_arrays
        import tokyo_l2_bt_stream_convert as _sc_mod
        import numpy as np

        scripts_dir = Path(_sc_mod.__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        if conv_sha != beb.EXPECTED_CONVERTER_SHA256:
            raise RuntimeError(f"Frozen converter SHA mismatch: {conv_sha} != {beb.EXPECTED_CONVERTER_SHA256}")

        remote_cache, remote_cache_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=None,
            disable=False,
        )
        setup_info["remote_gdrive_cache"] = remote_cache_info

        inv_map = beb.load_cache_inventory_map(beb._resolve_repo_file(args.inventory))
        with beb._resolve_repo_file(args.audit_gaps).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        ref28 = json.loads(beb._resolve_repo_file(args.p0_ref_28).read_text(encoding="utf-8"))

        collector_cfg = json.loads(Path(args.collector_config).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_cache = beb.PerDateMetadataCache(collector_cfg, [date_utc], ub.SCRATCH / "meta_cache")

        day_scratch = ub.SCRATCH / f"sec66_verify_{date_utc}"
        day_scratch.mkdir(parents=True, exist_ok=True)
        t_reg = time.time()
        try:
            prep = beb._fetch_verified_pair_strict_cache_only(
                date_utc=date_utc,
                symbol="BTC",
                meta_cache=meta_cache,
                inv_map=inv_map,
                remote_cache=remote_cache,
                conv_sha=conv_sha,
                day_scratch=day_scratch,
            )
            cfg = beb.build_frozen_bybit_config(
                "BTC", date_utc, prep["cache"]["cross_day_seed_sha256"],
                models=["glft", "risk_side_pause"],
            )
            _, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
                prep["artifacts"]["follower_l2_hbt"],
                prep["stream_report"],
                prep["protocol_audit"].get("strategy_channel_intervals") or [],
                beb.SIGNAL_EXCHANGE,
                beb.MAKING_EXCHANGE,
                prep["day_start_ns"],
                prep["day_end_ns"],
            )
            iso_tuples, iso_records = build_strategy_isolation_intervals(
                signal_exchange=beb.SIGNAL_EXCHANGE,
                making_exchange=beb.MAKING_EXCHANGE,
                base_symbol="BTC",
                day_start_ns=prep["day_start_ns"],
                day_end_ns=prep["day_end_ns"],
                stream_report=prep["stream_report"],
                protocol_intervals=prep["protocol_audit"].get("strategy_channel_intervals") or [],
                audit_gap_rows=audit_gap_rows,
                date_utc=date_utc,
                unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
                planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
                include_planned_depth_clears=bool(cfg["isolation"]["include_planned_depth_clears"]),
            )
            arrays = ub._load_converted_arrays(prep["artifacts"])
            with np.load(prep["artifacts"]["follower_l1_bbo"], allow_pickle=False) as zl:
                maker_l1_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
                maker_l1_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
                maker_l1_bid_qty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
                maker_l1_ask_qty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

            t_replay = time.time()
            research = run_models_on_arrays(
                config=cfg,
                date_utc=date_utc,
                hbt_path=arrays["hbt_path"],
                bbo_local_ns=arrays["bbo_local_ns"],
                bbo_mid=arrays["bbo_mid"],
                maker_l1_local_ns=arrays["maker_l1_local_ns"],
                maker_l1_exch_ns=arrays["maker_l1_exch_ns"],
                maker_l1_mid=arrays["maker_l1_mid"],
                contract_spec=prep["contract_spec"],
                day_start_ns=prep["day_start_ns"],
                day_end_ns=prep["day_end_ns"],
                roi_low=roi_low,
                roi_high=roi_high,
                episodes=episodes,
                isolation_intervals=iso_tuples,
                enable_empirical_v2_analytics=True,
                isolation_records=iso_records,
                curves_out_path=None,
                maker_l1_bid=maker_l1_bid,
                maker_l1_ask=maker_l1_ask,
                maker_l1_bid_qty=maker_l1_bid_qty,
                maker_l1_ask_qty=maker_l1_ask_qty,
            )
            replay_elapsed = round(time.time() - t_replay, 2)
            reg_check = _verify_p0_20261128(research, ref28)
        finally:
            shutil.rmtree(day_scratch, ignore_errors=True)
            gc.collect()

        reg_total_elapsed = round(time.time() - t_reg, 2)
        payload = {
            "schema": "section6_6_verify_gate_v1",
            "date_utc": date_utc,
            "symbol": "BTC",
            "converter_sha256": conv_sha,
            "synthetic_unit_tests": unit_res,
            "synthetic_unit_tests_elapsed_s": unit_elapsed,
            "p0_20261128_regression": reg_check,
            "p0_20261128_replay_only_elapsed_s": replay_elapsed,
            "p0_20261128_total_elapsed_s": reg_total_elapsed,
            "glft_calibration_health": research["models"]["glft"].get("calibration_health"),
            "cache": prep["cache"],
            "peak_rss_mb": ub.peak_rss_mb(),
            "total_elapsed_s": round(time.time() - t_all, 2),
            "engineering_gate_passed": bool(unit_res["all_passed"] and reg_check["passed"]),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        beb._write_json(out_dir / "verify_6_6_summary.json", payload)
        print(
            "SEC66_VERIFY_DONE",
            f"unit_ok={unit_res['all_passed']}",
            f"p0_reg_ok={reg_check['passed']}",
            f"replay_s={replay_elapsed}",
            f"total_s={payload['total_elapsed_s']}",
            flush=True,
        )
        if not payload["engineering_gate_passed"]:
            raise RuntimeError(f"Section 6.6 verification gate FAILED: {json.dumps(reg_check['diffs'])}")
        return 0
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
