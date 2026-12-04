#!/usr/bin/env python3
"""Kaggle strict cache-only runner for BTC Main-Experiment Supplement:
  - Section 2: Mechanism evaluation special audit (2.1 shadow quote unified parity + read-order,
               2.2 channel-aware abnormal interval Markout audit, 2.3 warmup boundary audit)
  - Section 3 (Experiment A): 8-horizon (1, 5, 10, 20, 50, 100, 500, 1000ms) dual-clock Markout
               across all 8 model families (incl. all 10 pre-locked `random_direction` seeds 0..9)
  - Section 4 (Experiment B): Hour-stratified circular-shift `random_time_pause` (10 pre-locked
               seeds 0..9), no-op timer consistency test, `both_side_pause` reproduction,
               bilateral no-order time, and fixed-baseline `glft` risk-timing comparison.

Strict compliance:
  - Cache-only v2 reuse (zero raw `.tsv.zst` downloads, zero reconversion).
  - Hard-blocks `>= 2026-11-30` holdout date; BTC-only.
  - Verifies red-line `converter_sha256` before any work.
  - Persists minimal derived fill records (ZERO raw market quotes/orderbooks leave Kaggle).
"""
from __future__ import annotations

import argparse
import csv
import gc
import importlib
import json
import shutil
import sys
import time
import traceback
from pathlib import Path
from typing import Any

THIS_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(THIS_DIR))
import unified_backtest as ub
import bybit_empirical_batch as beb

EXPECTED_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
SYMBOL = "BTC"
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bybit_linear"


def _extract_fills(raw: tuple) -> dict[str, Any]:
    import numpy as np
    return {
        "exchange_timestamp_ns": np.asarray(raw[-5], dtype=np.int64),
        "side": np.asarray(raw[-4], dtype=np.int64),
        "local_observed_ns": np.asarray(raw[-2][1], dtype=np.int64),
        "exec_price": np.asarray(raw[-2][2], dtype=np.float64),
        "exec_qty": np.asarray(raw[-2][3], dtype=np.float64),
    }


def _pack_min_fills(store: dict[str, Any], key: str, fills: dict[str, Any], sig_class: Any) -> None:
    import numpy as np
    from bybit_empirical_analytics import STRATUM_TO_ID
    store[f"{key}__exch_ts"] = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    store[f"{key}__local_ts"] = np.asarray(fills["local_observed_ns"], dtype=np.int64)
    store[f"{key}__side"] = np.asarray(fills["side"], dtype=np.int8)
    store[f"{key}__px"] = np.asarray(fills["exec_price"], dtype=np.float64)
    store[f"{key}__qty"] = np.asarray(fills["exec_qty"], dtype=np.float32)
    store[f"{key}__sig_id"] = np.array([STRATUM_TO_ID[str(x)] for x in sig_class], dtype=np.int8)


def _eval_accounting_and_summary(
    *,
    model_name: str,
    date_utc: str,
    raw: tuple,
    records: Any,
    diag: Any,
    iso_stats: Any,
    iso_tuples: list[tuple[int, int]],
    scenario: dict[str, Any],
    trade_minutes: int,
    supp_rates: list[float],
    elapsed_s: float,
    no_order_stats: Any | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    import math
    import numpy as np
    from execution_metrics import summarize
    from tokyo_l2_research_stages import _fee_scenarios, run_stage1_accounting

    summary = summarize(
        raw, trade_minutes, True, 0.0,
        scenario["position_cap"], scenario["qty"], tail_tolerance_samples=25,
    )
    trading = dict(summary["trading"])
    active_duration_s = max(len(records), 1) * 0.1
    trading["rms_inventory_contracts"] = math.sqrt(max(0.0, float(raw[24])) / active_duration_s)
    trading["mean_abs_inventory_contracts"] = float(raw[23]) / active_duration_s

    turnover = float(trading["trading_value_usdt"])
    net_2bps = float(trading["end_net_marked_equity_usdt"])
    fee_2bps = float(trading["fee_usdt"])
    balance = float(trading["balance_usdt"])
    end_pos = float(trading["end_position_contracts"])
    end_mid = float(trading["end_mid_usdt_per_btc"])
    gross = net_2bps + fee_2bps
    gross_from_ledger = balance + scenario["ctval"] * end_pos * end_mid

    fills = _extract_fills(raw)
    n_f = int(len(fills["side"]))
    accounting_checks = {
        "fills_count_exact": int(trading["buy_fills"]) + int(trading["sell_fills"]) == int(trading["engine_fills"]) == n_f,
        "fee_turnover_identity": abs(fee_2bps - scenario["maker_fee_rate"] * turnover) <= 1e-6,
        "gross_ledger_identity": abs(gross - gross_from_ledger) <= 1e-6,
        "net_gross_fee_identity": abs(net_2bps - (gross - fee_2bps)) <= 1e-6,
        "position_within_cap": float(trading["max_abs_position_contracts"]) <= scenario["position_cap"] + scenario["qty"] + 1e-9,
    }
    if not all(accounting_checks.values()):
        raise RuntimeError(f"{date_utc} {model_name}: accounting check failed: {accounting_checks}")

    s1 = run_stage1_accounting(
        records, fills, trading, int(summary["end_time_ns"]), scenario["ctval"], date_utc, model_name
    )

    iso_fill_mask = np.zeros(n_f, dtype=bool)
    for s_iso, e_iso in iso_tuples:
        iso_fill_mask |= (
            ((fills["exchange_timestamp_ns"] >= int(s_iso)) & (fills["exchange_timestamp_ns"] < int(e_iso)))
            | ((fills["local_observed_ns"] >= int(s_iso)) & (fills["local_observed_ns"] < int(e_iso)))
        )
    iso_fill_count = int(iso_fill_mask.sum())

    entry: dict[str, Any] = {
        "model": model_name,
        "date_utc": date_utc,
        "elapsed_s": round(elapsed_s, 2),
        "decisions": int(raw[1]),
        "submissions": int(trading["submissions"]),
        "cancel_requests": int(trading["cancel_requests"]),
        "max_ops_per_sec": int(diag[0]),
        "trading": {
            "fills": n_f,
            "buy_fills": int(trading["buy_fills"]),
            "sell_fills": int(trading["sell_fills"]),
            "turnover_usdt": turnover,
            "gross_marked_pnl_usdt": gross,
            "gross_pnl_per_turnover_bps": (10_000.0 * gross / turnover) if turnover > 0 else None,
            "fee_usdt_2bps": fee_2bps,
            "net_marked_pnl_usdt_2bps": net_2bps,
            "fee_scenarios": _fee_scenarios(gross, turnover, supp_rates),
            "rms_inventory_contracts": float(trading["rms_inventory_contracts"]),
            "mean_abs_inventory_contracts": float(trading["mean_abs_inventory_contracts"]),
            "max_abs_position_contracts": float(trading["max_abs_position_contracts"]),
            "end_position_contracts": end_pos,
            "balance_usdt": balance,
            "end_mid_usdt_per_btc": end_mid,
        },
        "stage1": {
            "spread_capture_a_usdt": s1["spread_capture_usdt"],
            "inventory_pnl_a_usdt": s1["inventory_price_pnl_usdt"],
            "residual_a_usdt": s1["accounting_residual_a_usdt"],
            "spread_capture_b_usdt": s1["next_sample_capture_usdt"],
            "inventory_pnl_b_usdt": s1["next_sample_inventory_pnl_usdt"],
            "residual_b_usdt": s1["accounting_residual_b_usdt"],
            "accounting_closed": bool(s1["accounting_closed"]),
        },
        "accounting_checks": accounting_checks,
        "isolation_audit": {
            "isolation_windows_count": len(iso_tuples),
            "intervals_entered": int(iso_stats[0]),
            "cancels_issued": int(iso_stats[2]),
            "fills_during_isolation_verified": iso_fill_count,
        },
    }
    if no_order_stats is not None:
        ns_arr = [int(x) for x in no_order_stats]
        trad_ns = ns_arr[0]
        entry["bilateral_no_order_audit"] = {
            "tradable_tracked_s": round(trad_ns / 1e9, 6),
            "zero_orders_both_s": round(ns_arr[1] / 1e9, 6),
            "zero_orders_both_fraction": (ns_arr[1] / trad_ns) if trad_ns > 0 else None,
            "no_cancellable_both_s": round(ns_arr[2] / 1e9, 6),
            "no_cancellable_both_fraction": (ns_arr[2] / trad_ns) if trad_ns > 0 else None,
            "sched_pause_tracked_s": round(ns_arr[3] / 1e9, 6),
            "sched_pause_tracked_fraction": (ns_arr[3] / trad_ns) if trad_ns > 0 else None,
            "pause_timer_wakeups": ns_arr[4],
            "pause_decisions": ns_arr[5],
        }
    return fills, entry


def _run_one_day(
    *,
    date_utc: str,
    meta_cache: beb.PerDateMetadataCache,
    inv_map: dict[tuple[str, str, str], dict[str, str]],
    gap_rows: list[dict[str, str]],
    ref_4711_day: dict[str, Any],
    ref_54_rows: dict[str, dict[str, Any]],
    ref_54_digest: dict[str, Any],
    remote_cache: Any,
    conv_sha: str,
    out_days_dir: Path,
    cache_input_dir: Path | None = None,
    random_dir_seeds: tuple[int, ...] = tuple(range(10)),
    random_pause_seeds: tuple[int, ...] = tuple(range(10)),
) -> dict[str, Any]:
    import math
    import numpy as np
    from hftbacktest import BacktestAsset, ROIVectorMarketDepthBacktest, Recorder
    import btc_direction_controls as bdc
    import btc_short_horizon_and_random_pause as bsrp
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s
    from glft_calibration import STEP_NS
    from tokyo_l2_eligibility import assert_not_holdout_date, build_strategy_isolation_intervals
    from tokyo_l2_exchange_adapters import compute_strategy_scenario
    from tokyo_l2_research_stages import verify_fill_parity

    assert_not_holdout_date(date_utc, stage5c_authorized=False)
    t_day = time.time()
    summary_path = out_days_dir / f"{date_utc}_BTC_sh_rp_summary.json"
    fills_npz_path = out_days_dir / f"{date_utc}_BTC_min_fills.npz"
    sched_npz_path = out_days_dir / f"{date_utc}_BTC_pause_schedules.npz"

    if summary_path.is_file() and fills_npz_path.is_file() and sched_npz_path.is_file():
        existing = json.loads(summary_path.read_text(encoding="utf-8"))
        if existing.get("status") == "complete" and existing.get("schema") == "btc_short_horizon_random_pause_v1_day":
            print("SKIP_ALREADY_COMPLETE_SH_RP_DAY", date_utc, flush=True)
            return existing

    day_scratch = ub.SCRATCH / f"btc_sh_rp_{date_utc}"
    day_scratch.mkdir(parents=True, exist_ok=True)
    try:
        prep = beb._fetch_verified_pair_strict_cache_only(
            date_utc=date_utc,
            symbol=SYMBOL,
            meta_cache=meta_cache,
            inv_map=inv_map,
            remote_cache=remote_cache,
            conv_sha=conv_sha,
            day_scratch=day_scratch,
            cache_input_dir=cache_input_dir,
        )
        cfg = beb.build_frozen_bybit_config(SYMBOL, date_utc, prep["cache"]["cross_day_seed_sha256"])

        _, _, roi_low, roi_high = ub._inspect_anomalies_and_book(
            prep["artifacts"]["follower_l2_hbt"],
            prep["stream_report"],
            prep["protocol_audit"].get("strategy_channel_intervals") or [],
            SIGNAL_EXCHANGE,
            MAKING_EXCHANGE,
            prep["day_start_ns"],
            prep["day_end_ns"],
        )
        iso_tuples, iso_records = build_strategy_isolation_intervals(
            signal_exchange=SIGNAL_EXCHANGE,
            making_exchange=MAKING_EXCHANGE,
            base_symbol=SYMBOL,
            day_start_ns=prep["day_start_ns"],
            day_end_ns=prep["day_end_ns"],
            stream_report=prep["stream_report"],
            protocol_intervals=prep["protocol_audit"].get("strategy_channel_intervals") or [],
            audit_gap_rows=gap_rows,
            date_utc=date_utc,
            unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
            planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
            include_planned_depth_clears=bool(cfg["isolation"]["include_planned_depth_clears"]),
        )
        iso_arr = np.asarray(iso_tuples, dtype=np.int64).reshape(-1, 2) if iso_tuples else np.empty((0, 2), dtype=np.int64)
        channel_ivs = bsrp.build_channel_interval_sets(iso_records)

        arrays = ub._load_converted_arrays(prep["artifacts"])
        bbo_local_ns = arrays["bbo_local_ns"]
        bbo_mid = arrays["bbo_mid"]
        maker_l1_local_ns = arrays["maker_l1_local_ns"]
        maker_l1_exch_ns = arrays["maker_l1_exch_ns"]
        maker_l1_mid = arrays["maker_l1_mid"]
        day_start_ns = int(prep["day_start_ns"])
        day_end_ns = int(prep["day_end_ns"])

        trade_start_ns = day_start_ns + 600 * ub.NS
        trade_minutes = int(cfg["strategy"]["trade_minutes"])
        trade_steps = trade_minutes * 600
        trade_stop_ns = min(day_end_ns, trade_start_ns + trade_steps * STEP_NS)

        pre_mask = maker_l1_local_ns < trade_start_ns
        pre_mid = float(np.median(maker_l1_mid[pre_mask])) if pre_mask.any() else float(np.median(maker_l1_mid))
        scenario = compute_strategy_scenario(
            pre_mid,
            prep["contract_spec"],
            target_notional_usdt=float(cfg["strategy"]["target_notional_usdt"]),
            risk_aversion_per_usdt=float(cfg["strategy"]["risk_aversion_per_usdt"]),
            inventory_multiple=int(cfg["strategy"]["inventory_multiple"]),
        )
        roi_low = float(roi_low)
        roi_high = float(roi_high)

        valid_l1 = maker_l1_exch_ns <= maker_l1_local_ns
        g_loc_all = np.ascontiguousarray(maker_l1_local_ns[valid_l1], dtype=np.int64)
        g_exch_all = np.ascontiguousarray(maker_l1_exch_ns[valid_l1], dtype=np.int64)
        g_mid_all = np.ascontiguousarray(maker_l1_mid[valid_l1], dtype=np.float64)

        if len(g_loc_all) > 1:
            keep_last = np.r_[g_loc_all[:-1] != g_loc_all[1:], True]
            maker_ts_dedup = np.ascontiguousarray(g_loc_all[keep_last], dtype=np.int64)
            maker_mid_dedup = np.ascontiguousarray(g_mid_all[keep_last], dtype=np.float64)
        else:
            maker_ts_dedup = g_loc_all
            maker_mid_dedup = g_mid_all

        binance_visible_ns = np.ascontiguousarray(bbo_local_ns, dtype=np.int64)
        binance_mid = np.ascontiguousarray(bbo_mid, dtype=np.float64)
        grid, basis, sigma, _ = exact_moments_5s(
            binance_visible_ns, binance_mid, maker_ts_dedup, maker_mid_dedup,
            trade_start_ns, trade_stop_ns,
        )

        hbt_path = str(arrays["hbt_path"])
        order_entry_ns = int(cfg["latency"]["order_entry_latency_ns"])
        order_resp_ns = int(cfg["latency"]["order_response_latency_ns"])
        min_requote_ns = int(cfg["order_controls"]["min_requote_ns"])
        guard_ns = int(cfg["order_controls"]["stage3_guard_ns"])
        supp_rates = list(cfg["fees"]["supplementary_maker_rates_bps"])

        def make_asset():
            margin = max(1000.0 * scenario["tick"], 0.02 * (roi_low + roi_high) / 2.0)
            return (
                BacktestAsset()
                .data([hbt_path])
                .linear_asset(scenario["ctval"])
                .constant_order_latency(order_entry_ns, order_resp_ns)
                .power_prob_queue_model(2.0)
                .no_partial_fill_exchange()
                .trading_value_fee_model(scenario["maker_fee_rate"], scenario["taker_fee_rate"])
                .tick_size(scenario["tick"])
                .lot_size(scenario["lot"])
                .roi_lb(max(scenario["tick"], roi_low - margin))
                .roi_ub(roi_high + margin)
                .last_trades_capacity(20_000)
            )

        # 1. Witness shared_start
        w_stop = min(trade_stop_ns, int(day_start_ns) + 1800 * ub.NS)
        shared_start = None
        for stop_try in (w_stop, trade_stop_ns):
            w_eng = ROIVectorMarketDepthBacktest([make_asset()])
            w_diag = np.zeros(12, dtype=np.float64)
            try:
                w_raw = run_core_glft(
                    w_eng, binance_visible_ns, binance_mid, trade_steps,
                    0.0, grid, basis, sigma, 0, scenario["gamma_code"],
                    scenario["tick"], scenario["ctval"], scenario["qty"], 0.0,
                    None, stop_try, None, False, 0, 0.0, np.inf,
                    min_requote_ns=min_requote_ns, fit_mode="physical_1tick_poisson",
                    wait_book_after_fill=True, post_only_clamp_mode="unified",
                    cap_depth_at_visible_levels=False, forced_start_ns=0,
                    gate_book_local_ns=g_loc_all, gate_book_exchange_ns=g_exch_all,
                    depth_is_20_level_snapshot=False, diagnostics=w_diag,
                    quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                    isolation_intervals_ns=(iso_arr if len(iso_arr) else None),
                )
                if w_diag[5] == 1 and w_diag[3] >= 0:
                    shared_start = int(w_raw[-3]) + int(w_diag[3])
                    break
            finally:
                w_eng.close()
        if shared_start is None:
            raise RuntimeError(f"Witness invalid calibration on {date_utc}")

        # 2. Freeze Public Signal Sequence & assert exact SHA-256 parity with Section 5.4 archive!
        f_eng = ROIVectorMarketDepthBacktest([make_asset()])
        try:
            frozen_seq = bdc.freeze_public_signal_sequence_numba(
                f_eng, binance_visible_ns, binance_mid, trade_steps,
                grid, basis, sigma,
                scenario["tick"], 1, trade_stop_ns, shared_start,
                "physical_1tick_poisson", "microsecond", iso_arr, True,
            )
        finally:
            f_eng.close()
        frozen_summary = bdc.summarize_frozen_signal_sequence(frozen_seq, date_utc, SYMBOL)
        expected_seq_sha = (ref_54_digest or {}).get("sequence_sha256")
        seq_sha_matches_54 = (expected_seq_sha is None) or (frozen_summary["sequence_sha256"] == expected_seq_sha)
        if not seq_sha_matches_54:
            raise RuntimeError(
                f"{date_utc}: frozen signal SHA mismatch vs 5.4 archive: "
                f"{frozen_summary['sequence_sha256']} != {expected_seq_sha}"
            )
        n_episodes = int(frozen_summary["episodes"]["total_continuous_episodes"])
        print("FROZEN_SEQ_VERIFIED", date_utc, f"sha={frozen_summary['sequence_sha256'][:12]}", f"ep={n_episodes}", flush=True)

        min_fills_store: dict[str, Any] = {}
        models_out: dict[str, Any] = {}
        shared_unique_out: dict[str, Any] = {}
        parity_checks: dict[str, Any] = {"frozen_seq_sha256_matches_5_4": seq_sha_matches_54}

        # 3. Baseline `glft` + Section 2.1/2.3 Audited Shadow Replay
        t_g = time.time()
        g_eng = ROIVectorMarketDepthBacktest([make_asset()])
        g_rec = Recorder(g_eng.num_assets, trade_steps + 100)
        g_diag = np.zeros(12, dtype=np.float64)
        g_iso = np.zeros(6, dtype=np.int64)
        try:
            g_raw = run_core_glft(
                g_eng, binance_visible_ns, binance_mid, trade_steps,
                0.0, grid, basis, sigma, 0, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                g_rec.recorder, trade_stop_ns, None, False, 0, 0.0, np.inf,
                min_requote_ns=min_requote_ns, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                cap_depth_at_visible_levels=False, forced_start_ns=shared_start,
                gate_book_local_ns=g_loc_all, gate_book_exchange_ns=g_exch_all,
                depth_is_20_level_snapshot=False, diagnostics=g_diag,
                quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                isolation_intervals_ns=(iso_arr if len(iso_arr) else None),
                isolation_stats=g_iso,
            )
            g_records = g_rec.get(0).copy()
        finally:
            g_eng.close()
        glft_fills, glft_entry = _eval_accounting_and_summary(
            model_name="glft", date_utc=date_utc, raw=g_raw, records=g_records,
            diag=g_diag, iso_stats=g_iso, iso_tuples=iso_tuples,
            scenario=scenario, trade_minutes=trade_minutes, supp_rates=supp_rates,
            elapsed_s=time.time() - t_g,
        )
        # Verify exact parity with Run 47111165444 baseline `glft`
        ref_glft = (ref_4711_day or {}).get("glft")
        if ref_glft:
            parity_checks["glft_matches_run_47111165444"] = (
                int(glft_entry["trading"]["fills"]) == int(ref_glft["fills"])
                and abs(float(glft_entry["trading"]["gross_marked_pnl_usdt"]) - float(ref_glft["gross_marked_pnl_usdt"])) <= 1e-4
            )
            if not parity_checks["glft_matches_run_47111165444"]:
                raise RuntimeError(f"{date_utc}: glft replay mismatch vs Run 47111165444!")

        # Run audited baseline shadow replay (Section 2.1 & 2.3)
        t_sh = time.time()
        glft_deadlines = glft_fills["exchange_timestamp_ns"] - order_entry_ns - guard_ns
        unique_probes, probe_inv = np.unique(glft_deadlines, return_inverse=True)
        sh_eng = ROIVectorMarketDepthBacktest([make_asset()])
        sh_rec = Recorder(sh_eng.num_assets, trade_steps + 100)
        sh_diag = np.zeros(12, dtype=np.float64)
        sh_iso = np.zeros(6, dtype=np.int64)
        try:
            sh_raw, leg_p, aud_p, b_stats = bsrp.run_audited_baseline_shadow_numba(
                sh_eng, binance_visible_ns, binance_mid, trade_steps,
                grid, basis, sigma, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                sh_rec.recorder, trade_stop_ns, unique_probes,
                frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[4], frozen_seq[5],
                frozen_seq[7], frozen_seq[8], trade_start_ns,
                min_requote_ns, "physical_1tick_poisson", True, "unified", False, shared_start,
                g_loc_all, g_exch_all, sh_diag, 1, "microsecond", iso_arr, sh_iso,
            )
            sh_records = sh_rec.get(0).copy()
        finally:
            sh_eng.close()
        sh_fills = _extract_fills(sh_raw)
        verify_fill_parity(sh_fills, glft_fills)
        sh_pos_diff = float(np.max(np.abs(sh_records["position"] - g_records["position"])))
        sh_bal_diff = float(np.max(np.abs(sh_records["balance"] - g_records["balance"])))
        parity_checks["audited_shadow_matches_glft"] = (
            int(sh_raw[7]) == int(g_raw[7])
            and int(sh_raw[8]) == int(g_raw[8])
            and sh_pos_diff <= 1e-9
            and sh_bal_diff <= 1e-6
        )
        if not parity_checks["audited_shadow_matches_glft"]:
            raise RuntimeError(f"{date_utc}: audited baseline shadow diverged from glft!")

        audit_2_1_and_2_3 = bsrp.audit_shadow_quote_and_cancel_opportunity(
            fills=glft_fills, legacy_probe_rows=leg_p, audited_probe_rows=aud_p,
            inverse=probe_inv, boundary_stats=b_stats,
            order_entry_latency_ns=order_entry_ns, guard_ns=guard_ns,
            min_cancel_ns=min_requote_ns, tick_size=scenario["tick"],
            trade_start_ns=trade_start_ns, isolation_intervals=iso_tuples,
        )
        glft_entry["bilateral_no_order_audit"] = {
            "tradable_tracked_s": audit_2_1_and_2_3["audit_2_3_warmup_boundary"]["tradable_tracked_s"],
            "zero_orders_both_s": audit_2_1_and_2_3["audit_2_3_warmup_boundary"]["zero_orders_both_s"],
            "zero_orders_both_fraction": audit_2_1_and_2_3["audit_2_3_warmup_boundary"]["zero_orders_both_fraction"],
            "no_cancellable_both_s": audit_2_1_and_2_3["audit_2_3_warmup_boundary"]["no_cancellable_both_s"],
            "no_cancellable_both_fraction": audit_2_1_and_2_3["audit_2_3_warmup_boundary"]["no_cancellable_both_fraction"],
        }
        print(
            "AUDIT_SHADOW_DONE", date_utc,
            f"leg_rate={audit_2_1_and_2_3['audit_2_1_shadow_quote_and_cancel_opp']['cancel_opportunity_reverification']['legacy_with_px_match_rate']:.4f}",
            f"aud_rate={audit_2_1_and_2_3['audit_2_1_shadow_quote_and_cancel_opp']['cancel_opportunity_reverification']['full_audited_unified_both_with_px_rate']:.4f}",
            f"quote_diffs={audit_2_1_and_2_3['audit_2_1_shadow_quote_and_cancel_opp']['quote_formula_comparison_at_deadline']['threatened_fills_quote_diff_count']}",
            f"elapsed={time.time() - t_sh:.1f}s",
            flush=True,
        )

        # Annotate baseline `glft` across all 8 horizons (local + exchange) & compute daily p10 thresholds
        glft_ann8 = bsrp.annotate_fills_8_horizons(
            fills=glft_fills,
            maker_local_ts=g_loc_all, maker_local_mid=g_mid_all,
            maker_exch_ts=g_exch_all, maker_exch_mid=g_mid_all,
            day_end_ns=day_end_ns, ctval=scenario["ctval"], channel_intervals=channel_ivs,
        )
        glft_thresholds_8h = bsrp.compute_glft_8_horizon_thresholds(glft_ann8)
        glft_sig_cls = bdc.classify_fills_against_frozen_sequence(
            glft_fills, frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[7], frozen_seq[8],
            order_entry_ns, guard_ns,
        )
        glft_entry["markout_8h"] = bsrp.summarize_8_horizon_model(
            ann8=glft_ann8, signal_class=glft_sig_cls, glft_thresholds_8h=glft_thresholds_8h, include_age_strata=True
        )
        toxicity_8h = bsrp.compute_8_horizon_toxicity_diagnostics(
            glft_ann8=glft_ann8, glft_signal_class=glft_sig_cls, glft_thresholds_8h=glft_thresholds_8h
        )
        models_out["glft"] = glft_entry
        _pack_min_fills(min_fills_store, "glft", glft_fills, glft_sig_cls)

        # Helper to evaluate any non-glft model across 8 horizons + shared/unique + minimal fills
        def _finish_model(mname: str, mfills: dict[str, Any], mentry: dict[str, Any], include_age: bool = True, compute_su: bool = True) -> None:
            m_sig = bdc.classify_fills_against_frozen_sequence(
                mfills, frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[7], frozen_seq[8],
                order_entry_ns, guard_ns,
            )
            m_ann8 = bsrp.annotate_fills_8_horizons(
                fills=mfills,
                maker_local_ts=g_loc_all, maker_local_mid=g_mid_all,
                maker_exch_ts=g_exch_all, maker_exch_mid=g_mid_all,
                day_end_ns=day_end_ns, ctval=scenario["ctval"], channel_intervals=channel_ivs,
            )
            mentry["markout_8h"] = bsrp.summarize_8_horizon_model(
                ann8=m_ann8, signal_class=m_sig, glft_thresholds_8h=glft_thresholds_8h, include_age_strata=include_age
            )
            models_out[mname] = mentry
            if compute_su:
                shared_unique_out[mname] = bsrp.compute_8_horizon_shared_unique(
                    glft_fills=glft_fills, glft_ann8=glft_ann8,
                    model_fills=mfills, model_ann8=m_ann8,
                    glft_thresholds_8h=glft_thresholds_8h,
                )
            _pack_min_fills(min_fills_store, mname, mfills, m_sig)

        # 4. Experiment A: Core directional models (`both_1p0`, `defensive_1p0`, `risk_side_pause`)
        for mname, qmode in (("both_1p0", 1), ("defensive_1p0", 2), ("risk_side_pause", 3)):
            tm = time.time()
            eng = ROIVectorMarketDepthBacktest([make_asset()])
            rec = Recorder(eng.num_assets, trade_steps + 100)
            diag = np.zeros(12, dtype=np.float64)
            iso_st = np.zeros(6, dtype=np.int64)
            try:
                raw = run_core_glft(
                    eng, binance_visible_ns, binance_mid, trade_steps,
                    1.0, grid, basis, sigma, qmode, scenario["gamma_code"],
                    scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                    rec.recorder, trade_stop_ns, None, False, 0, 0.0, np.inf,
                    min_requote_ns=min_requote_ns, fit_mode="physical_1tick_poisson",
                    wait_book_after_fill=True, post_only_clamp_mode="unified",
                    cap_depth_at_visible_levels=False, forced_start_ns=shared_start,
                    gate_book_local_ns=g_loc_all, gate_book_exchange_ns=g_exch_all,
                    depth_is_20_level_snapshot=False, diagnostics=diag,
                    quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                    isolation_intervals_ns=(iso_arr if len(iso_arr) else None),
                    isolation_stats=iso_st,
                )
                recs = rec.get(0).copy()
            finally:
                eng.close()
            mfills, mentry = _eval_accounting_and_summary(
                model_name=mname, date_utc=date_utc, raw=raw, records=recs,
                diag=diag, iso_stats=iso_st, iso_tuples=iso_tuples,
                scenario=scenario, trade_minutes=trade_minutes, supp_rates=supp_rates,
                elapsed_s=time.time() - tm,
            )
            ref_m = (ref_4711_day or {}).get(mname)
            if ref_m:
                ok_m = (
                    int(mentry["trading"]["fills"]) == int(ref_m["fills"])
                    and abs(float(mentry["trading"]["gross_marked_pnl_usdt"]) - float(ref_m["gross_marked_pnl_usdt"])) <= 1e-4
                )
                parity_checks[f"{mname}_matches_run_47111165444"] = ok_m
                if not ok_m:
                    raise RuntimeError(f"{date_utc}: {mname} mismatch vs Run 47111165444!")
            _finish_model(mname, mfills, mentry, include_age=True, compute_su=True)
            print("EXP_A_MODEL_DONE", date_utc, mname, f"fills={mentry['trading']['fills']}", f"gross={mentry['trading']['gross_marked_pnl_usdt']:.2f}", f"t={mentry['elapsed_s']}s", flush=True)

        # 5. Experiment A: Section 5.4 direction controls (`reverse_direction`, `symmetric_widen`, `both_side_pause`, `random_direction_seed_0..9`)
        ones_signs = np.ones(n_episodes + 1, dtype=np.int8)
        ctrl_specs: list[tuple[str, int, Any]] = [
            ("reverse_direction", bdc.DIR_MODE_REVERSE, ones_signs),
            ("symmetric_widen", bdc.DIR_MODE_SYMMETRIC_WIDEN, ones_signs),
            ("both_side_pause", bdc.DIR_MODE_BOTH_SIDE_PAUSE, ones_signs),
        ]
        for sd in random_dir_seeds:
            rsigns, _ = bdc.draw_random_episode_signs(n_episodes, int(sd))
            ctrl_specs.append((f"random_direction_seed_{int(sd)}", bdc.DIR_MODE_RANDOM, rsigns))

        bsp_54_raw = None
        bsp_54_records = None
        for mname, dmode, signs in ctrl_specs:
            tm = time.time()
            eng = ROIVectorMarketDepthBacktest([make_asset()])
            rec = Recorder(eng.num_assets, trade_steps + 100)
            diag = np.zeros(12, dtype=np.float64)
            iso_st = np.zeros(6, dtype=np.int64)
            try:
                raw, _ = bdc.run_frozen_signal_glft_numba(
                    eng, binance_visible_ns,
                    frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[5], frozen_seq[6],
                    dmode, signs, trade_steps, 1.0, scenario["gamma_code"],
                    scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                    rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                    True, "unified", False, shared_start, g_loc_all, g_exch_all,
                    diag, 1, iso_arr, iso_st, False,
                )
                recs = rec.get(0).copy()
            finally:
                eng.close()
            if mname == "both_side_pause":
                bsp_54_raw = raw
                bsp_54_records = recs
            mfills, mentry = _eval_accounting_and_summary(
                model_name=mname, date_utc=date_utc, raw=raw, records=recs,
                diag=diag, iso_stats=iso_st, iso_tuples=iso_tuples,
                scenario=scenario, trade_minutes=trade_minutes, supp_rates=supp_rates,
                elapsed_s=time.time() - tm,
            )
            ref_54 = (ref_54_rows or {}).get(mname)
            if ref_54:
                ok_54 = (
                    int(mentry["trading"]["fills"]) == int(float(ref_54["fills"]))
                    and abs(float(mentry["trading"]["gross_marked_pnl_usdt"]) - float(ref_54["gross_pnl_usdt"])) <= 1e-4
                )
                parity_checks[f"{mname}_matches_5_4"] = ok_54
                if not ok_54:
                    raise RuntimeError(f"{date_utc}: {mname} mismatch vs Section 5.4 archive!")
            is_rand = mname.startswith("random_direction_seed_")
            _finish_model(mname, mfills, mentry, include_age=(not is_rand), compute_su=True)
            print("EXP_A_CTRL_DONE", date_utc, mname, f"fills={mentry['trading']['fills']}", f"gross={mentry['trading']['gross_marked_pnl_usdt']:.2f}", f"t={mentry['elapsed_s']}s", flush=True)

        # 6. Experiment B: Random-Time Defense Control (`random_time_pause`)
        real_pause_ivs = bsrp.extract_bilateral_pause_intervals(
            frozen_seq, shared_start, trade_stop_ns, iso_tuples
        )
        sched_pkg = bsrp.generate_random_time_pause_schedules(
            real_intervals_ns=real_pause_ivs,
            day_start_ns=day_start_ns,
            live_start_ns=shared_start,
            t_stop_ns=trade_stop_ns,
            iso_intervals=iso_tuples,
            date_utc=date_utc,
            seeds=random_pause_seeds,
        )
        # Persist schedules NPZ (exact real + 10 random pause schedules)
        sched_save: dict[str, Any] = {"real_pause_ns": real_pause_ivs}
        for sd, arr_s in sched_pkg["schedules_by_seed"].items():
            sched_save[f"random_pause_seed_{sd}_ns"] = arr_s
        np.savez_compressed(sched_npz_path, **sched_save)

        # Section 4.4 Mandatory Test 1: No-op timer consistency test (must match baseline `glft` with 0 diff!)
        t_noop = time.time()
        noop_eng = ROIVectorMarketDepthBacktest([make_asset()])
        noop_rec = Recorder(noop_eng.num_assets, trade_steps + 100)
        noop_diag = np.zeros(12, dtype=np.float64)
        noop_iso = np.zeros(6, dtype=np.int64)
        try:
            noop_raw, noop_no_ord = bsrp.run_scheduled_pause_glft_numba(
                noop_eng, binance_visible_ns, sched_pkg["schedules_by_seed"][int(random_pause_seeds[0])],
                True, True, trade_steps, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                noop_rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                True, "unified", False, shared_start, g_loc_all, g_exch_all,
                noop_diag, 1, iso_arr, noop_iso,
            )
            noop_records = noop_rec.get(0).copy()
        finally:
            noop_eng.close()
        noop_fills = _extract_fills(noop_raw)
        verify_fill_parity(noop_fills, glft_fills)
        noop_pos_diff = float(np.max(np.abs(noop_records["position"] - g_records["position"])))
        noop_bal_diff = float(np.max(np.abs(noop_records["balance"] - g_records["balance"])))
        noop_test_ok = (
            int(noop_no_ord[4]) > 0  # timer wakeups actually occurred!
            and int(noop_raw[1]) == int(g_raw[1])
            and int(noop_raw[7]) == int(g_raw[7])
            and int(noop_raw[8]) == int(g_raw[8])
            and int(noop_raw[11]) == int(g_raw[11])
            and noop_pos_diff <= 1e-9
            and noop_bal_diff <= 1e-6
        )
        noop_timer_report = {
            "passed": bool(noop_test_ok),
            "timer_wakeups_tested": int(noop_no_ord[4]),
            "decisions_diff": int(noop_raw[1]) - int(g_raw[1]),
            "submits_diff": int(noop_raw[7]) - int(g_raw[7]),
            "cancels_diff": int(noop_raw[8]) - int(g_raw[8]),
            "fills_diff": int(noop_raw[11]) - int(g_raw[11]),
            "max_abs_pos_diff": noop_pos_diff,
            "max_abs_bal_diff": noop_bal_diff,
            "elapsed_s": round(time.time() - t_noop, 2),
        }
        print("NOOP_TIMER_CHECK", date_utc, json.dumps(noop_timer_report), flush=True)

        # Section 4.4 Mandatory Test 2: Reproduce `both_side_pause` via scheduled-pause engine
        # (a) wake_on_pause_edges=False (exact Section 5.4 semantics, 0-diff match!)
        # (b) wake_on_pause_edges=True  (identical timer-edge scheduler used by random_time_pause!)
        bsp_repro: dict[str, Any] = {}
        for tag, wake_flag in (("exact_event_clock", False), ("timer_edge_clock", True)):
            t_br = time.time()
            br_eng = ROIVectorMarketDepthBacktest([make_asset()])
            br_rec = Recorder(br_eng.num_assets, trade_steps + 100)
            br_diag = np.zeros(12, dtype=np.float64)
            br_iso = np.zeros(6, dtype=np.int64)
            try:
                br_raw, br_no_ord = bsrp.run_scheduled_pause_glft_numba(
                    br_eng, binance_visible_ns, real_pause_ivs, False, wake_flag, trade_steps,
                    scenario["gamma_code"], scenario["tick"], scenario["ctval"], scenario["qty"],
                    scenario["position_cap"], br_rec.recorder, trade_stop_ns, min_requote_ns,
                    "physical_1tick_poisson", True, "unified", False, shared_start,
                    g_loc_all, g_exch_all, br_diag, 1, iso_arr, br_iso,
                )
                br_records = br_rec.get(0).copy()
            finally:
                br_eng.close()
            br_fills, br_entry = _eval_accounting_and_summary(
                model_name=f"both_side_pause_{tag}", date_utc=date_utc, raw=br_raw, records=br_records,
                diag=br_diag, iso_stats=br_iso, iso_tuples=iso_tuples,
                scenario=scenario, trade_minutes=trade_minutes, supp_rates=supp_rates,
                elapsed_s=time.time() - t_br, no_order_stats=br_no_ord,
            )
            pos_d = float(np.max(np.abs(br_records["position"] - bsp_54_records["position"])))
            bal_d = float(np.max(np.abs(br_records["balance"] - bsp_54_records["balance"])))
            bsp_repro[tag] = {
                "fills_diff_vs_5_4": int(br_raw[11]) - int(bsp_54_raw[11]),
                "submits_diff_vs_5_4": int(br_raw[7]) - int(bsp_54_raw[7]),
                "cancels_diff_vs_5_4": int(br_raw[8]) - int(bsp_54_raw[8]),
                "gross_pnl_diff_usdt_vs_5_4": float(br_entry["trading"]["gross_marked_pnl_usdt"]) - float(models_out["both_side_pause"]["trading"]["gross_marked_pnl_usdt"]),
                "max_abs_pos_diff": pos_d,
                "max_abs_bal_diff": bal_d,
                "bilateral_no_order_audit": br_entry["bilateral_no_order_audit"],
            }
            if tag == "exact_event_clock":
                # Attach exact bilateral no-order audit to primary `both_side_pause`!
                models_out["both_side_pause"]["bilateral_no_order_audit"] = br_entry["bilateral_no_order_audit"]
            elif tag == "timer_edge_clock":
                # Also store `both_side_pause_timer_edge` summary for transparent comparison
                models_out["both_side_pause"]["timer_edge_repro_audit"] = bsp_repro[tag]
        print("BSP_REPRO_CHECK", date_utc, json.dumps({
            "exact_fills_diff": bsp_repro["exact_event_clock"]["fills_diff_vs_5_4"],
            "exact_pnl_diff": round(bsp_repro["exact_event_clock"]["gross_pnl_diff_usdt_vs_5_4"], 6),
            "timer_edge_fills_diff": bsp_repro["timer_edge_clock"]["fills_diff_vs_5_4"],
            "timer_edge_pnl_diff": round(bsp_repro["timer_edge_clock"]["gross_pnl_diff_usdt_vs_5_4"], 6),
        }), flush=True)

        exp_b_blocked = (not noop_test_ok) or (bsp_repro["exact_event_clock"]["fills_diff_vs_5_4"] != 0)
        if exp_b_blocked:
            raise RuntimeError(f"{date_utc}: Experiment B consistency gate failed: noop={noop_timer_report}, bsp={bsp_repro}")

        # Run all 10 `random_time_pause_seed_0..9`
        for sd in random_pause_seeds:
            mname = f"random_time_pause_seed_{int(sd)}"
            tm = time.time()
            eng = ROIVectorMarketDepthBacktest([make_asset()])
            rec = Recorder(eng.num_assets, trade_steps + 100)
            diag = np.zeros(12, dtype=np.float64)
            iso_st = np.zeros(6, dtype=np.int64)
            try:
                raw, no_ord = bsrp.run_scheduled_pause_glft_numba(
                    eng, binance_visible_ns, sched_pkg["schedules_by_seed"][int(sd)],
                    False, True, trade_steps, scenario["gamma_code"],
                    scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                    rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                    True, "unified", False, shared_start, g_loc_all, g_exch_all,
                    diag, 1, iso_arr, iso_st,
                )
                recs = rec.get(0).copy()
            finally:
                eng.close()
            mfills, mentry = _eval_accounting_and_summary(
                model_name=mname, date_utc=date_utc, raw=raw, records=recs,
                diag=diag, iso_stats=iso_st, iso_tuples=iso_tuples,
                scenario=scenario, trade_minutes=trade_minutes, supp_rates=supp_rates,
                elapsed_s=time.time() - tm, no_order_stats=no_ord,
            )
            _finish_model(mname, mfills, mentry, include_age=False, compute_su=True)
            print("EXP_B_PAUSE_DONE", date_utc, mname, f"fills={mentry['trading']['fills']}", f"gross={mentry['trading']['gross_marked_pnl_usdt']:.2f}", f"t={mentry['elapsed_s']}s", flush=True)

        # Section 4.6: Fixed-baseline `glft` risk-timing identification comparison
        fixed_baseline_risk_timing = bsrp.evaluate_fixed_baseline_risk_timing(
            glft_fills=glft_fills,
            glft_ann8=glft_ann8,
            glft_thresholds_8h=glft_thresholds_8h,
            real_pause_intervals_ns=real_pause_ivs,
            random_schedules_by_seed=sched_pkg["schedules_by_seed"],
            order_entry_latency_ns=order_entry_ns,
            guard_ns=guard_ns,
        )

        np.savez_compressed(fills_npz_path, **min_fills_store)

        # Strip raw numpy arrays before JSON serialization
        sched_audit_json = {k: v for k, v in sched_pkg.items() if k != "schedules_by_seed"}

        day_summary = {
            "schema": "btc_short_horizon_random_pause_v1_day",
            "status": "complete",
            "date_utc": date_utc,
            "symbol": SYMBOL,
            "signal_exchange": SIGNAL_EXCHANGE,
            "making_exchange": MAKING_EXCHANGE,
            "elapsed_s": round(time.time() - t_day, 2),
            "peak_rss_mb": ub.peak_rss_mb(),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "cache": prep["cache"],
            "contract_provenance": prep["contract_provenance"],
            "scenario": scenario,
            "isolation_intervals": iso_records,
            "channel_interval_counts": {k: len(v) for k, v in channel_ivs.items()},
            "frozen_signal_summary": frozen_summary,
            "parity_checks": parity_checks,
            "audit_2_1_shadow_quote_and_cancel_opp": audit_2_1_and_2_3["audit_2_1_shadow_quote_and_cancel_opp"],
            "audit_2_3_warmup_boundary": audit_2_1_and_2_3["audit_2_3_warmup_boundary"],
            "glft_8h_severe_thresholds": glft_thresholds_8h,
            "toxicity_diagnostics_8h": toxicity_8h,
            "exp_b_schedule_matching_audit": sched_audit_json,
            "exp_b_noop_timer_check": noop_timer_report,
            "exp_b_both_side_pause_repro": bsp_repro,
            "exp_b_fixed_baseline_risk_timing": fixed_baseline_risk_timing,
            "models": models_out,
            "shared_and_unique_8h": shared_unique_out,
            "artifacts": {
                "min_fills_npz": fills_npz_path.name,
                "pause_schedules_npz": sched_npz_path.name,
            },
        }
        beb._write_json(summary_path, day_summary)
        print(
            "SH_RP_DAY_COMPLETE", date_utc,
            f"models={len(models_out)}",
            f"elapsed_s={day_summary['elapsed_s']}",
            f"rss_mb={day_summary['peak_rss_mb']}",
            flush=True,
        )
        return day_summary
    finally:
        shutil.rmtree(day_scratch, ignore_errors=True)
        gc.collect()


def run_batch(
    *,
    batch_label: str,
    dates: list[str],
    out_dir: Path = ub.WORK,
    inventory_csv: Path = Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"),
    gap_csv: Path = Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"),
    ref_4711_json: Path = Path("reports/bybit_empirical_v2/btc_7day/btc_batch1_reference_47111165444.json"),
    ref_54_daily_csv: Path = Path("reports/bybit_empirical_v2/btc_direction_controls_5_4/direction_controls_daily_all.csv"),
    ref_54_digest_json: Path = Path("reports/bybit_empirical_v2/btc_direction_controls_5_4/frozen_public_signal_digest_7day.json"),
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    cache_input_dir: Path | None = None,
    cache_rclone_conf: Path | None = None,
    skip_kaggle_setup: bool = False,
    random_dir_seeds: tuple[int, ...] = tuple(range(10)),
    random_pause_seeds: tuple[int, ...] = tuple(range(10)),
) -> dict[str, Any]:
    ub._ensure_sys_path()
    out_dir = Path(out_dir)
    out_days_dir = out_dir / "days"
    out_days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    progress: dict[str, Any] = {
        "task": "btc_short_horizon_and_random_pause_v1",
        "batch_label": batch_label,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(dates),
        "random_dir_seeds": list(random_dir_seeds),
        "random_pause_seeds": list(random_pause_seeds),
        "converter_sha256": None,
        "days": {},
    }
    prog_path = out_dir / "batch_progress.json"
    beb._write_json(prog_path, progress)

    try:
        if not skip_kaggle_setup:
            progress["setup"] = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import assert_not_holdout_date
        import tokyo_l2_bt_stream_convert as _sc_mod

        for d in dates:
            assert_not_holdout_date(d, stage5c_authorized=False)

        scripts_dir = Path(_sc_mod.__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        progress["converter_sha256"] = conv_sha
        if conv_sha != EXPECTED_CONVERTER_SHA256:
            raise RuntimeError(f"RED-LINE VIOLATION: converter_sha256={conv_sha} != {EXPECTED_CONVERTER_SHA256}")

        remote_cache, remote_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=cache_rclone_conf,
            disable=False,
        )
        progress.setdefault("setup", {})["remote_gdrive_cache"] = remote_info

        inv_map = beb.load_cache_inventory_map(beb._resolve_repo_file(inventory_csv))
        with beb._resolve_repo_file(gap_csv).open("r", encoding="utf-8", newline="") as fh:
            gap_rows = list(csv.DictReader(fh))
        ref_4711 = json.loads(beb._resolve_repo_file(ref_4711_json).read_text(encoding="utf-8"))
        ref_54_digest_all = json.loads(beb._resolve_repo_file(ref_54_digest_json).read_text(encoding="utf-8"))
        ref_54_by_date: dict[str, dict[str, Any]] = {}
        with beb._resolve_repo_file(ref_54_daily_csv).open("r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                ref_54_by_date.setdefault(str(row["date_utc"]), {})[str(row["model"])] = dict(row)

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_cache = beb.PerDateMetadataCache(collector_cfg, list(dates), ub.SCRATCH / "meta_cache")

        completed = 0
        failed = 0
        for dt in dates:
            try:
                day_sum = _run_one_day(
                    date_utc=dt,
                    meta_cache=meta_cache,
                    inv_map=inv_map,
                    gap_rows=gap_rows,
                    ref_4711_day=(ref_4711.get("models_by_date") or {}).get(dt, {}),
                    ref_54_rows=ref_54_by_date.get(dt, {}),
                    ref_54_digest=(ref_54_digest_all.get("days") or {}).get(dt, {}),
                    remote_cache=remote_cache,
                    conv_sha=conv_sha,
                    out_days_dir=out_days_dir,
                    cache_input_dir=cache_input_dir,
                    random_dir_seeds=random_dir_seeds,
                    random_pause_seeds=random_pause_seeds,
                )
                progress["days"][dt] = {
                    "status": day_sum["status"],
                    "elapsed_s": day_sum["elapsed_s"],
                    "peak_rss_mb": day_sum["peak_rss_mb"],
                    "models_count": len(day_sum["models"]),
                    "noop_passed": day_sum["exp_b_noop_timer_check"]["passed"],
                    "all_parity_ok": all(day_sum["parity_checks"].values()),
                    "summary_file": f"days/{dt}_BTC_sh_rp_summary.json",
                }
                completed += 1
            except Exception as exc:
                failed += 1
                progress["days"][dt] = {
                    "status": "failed",
                    "error": f"{type(exc).__name__}: {exc}",
                    "traceback": traceback.format_exc()[-3000:],
                }
                print("SH_RP_DAY_FAILED", dt, type(exc).__name__, exc, flush=True)
            beb._write_json(prog_path, progress)

        progress["status"] = "completed" if failed == 0 else "completed_with_failures"
        progress["elapsed_s"] = round(time.time() - t_all, 2)
        progress["peak_rss_mb"] = ub.peak_rss_mb()
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["summary"] = {"requested": len(dates), "completed": completed, "failed": failed}
        beb._write_json(prog_path, progress)
        if failed > 0:
            raise RuntimeError(f"btc_short_horizon_random_pause_batch failed on {failed}/{len(dates)} dates")
        return progress
    except Exception as exc:
        progress["status"] = "failed"
        progress["error"] = f"{type(exc).__name__}: {exc}"
        progress["traceback"] = traceback.format_exc()[-3000:]
        progress["elapsed_s"] = round(time.time() - t_all, 2)
        beb._write_json(prog_path, progress)
        raise


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="BTC short-horizon Markout & random-time pause Kaggle runner")
    ap.add_argument("--batch-label", required=True)
    ap.add_argument("--dates", nargs="+", required=True, help="UTC dates (BTC only, <= 2026-11-29)")
    ap.add_argument("--out-dir", default=str(ub.WORK))
    ap.add_argument("--random-dir-seeds", default="0,1,2,3,4,5,6,7,8,9")
    ap.add_argument("--random-pause-seeds", default="0,1,2,3,4,5,6,7,8,9")
    ap.add_argument("--cache-input-dir", default="")
    ap.add_argument("--cache-rclone-conf", default="")
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args(argv)

    dates = [part.strip() for raw in args.dates for part in raw.split(",") if part.strip()]
    rd_seeds = tuple(int(x.strip()) for x in args.random_dir_seeds.split(",") if x.strip())
    rp_seeds = tuple(int(x.strip()) for x in args.random_pause_seeds.split(",") if x.strip())

    run_batch(
        batch_label=args.batch_label,
        dates=dates,
        out_dir=Path(args.out_dir),
        cache_input_dir=(Path(args.cache_input_dir) if args.cache_input_dir else None),
        cache_rclone_conf=(Path(args.cache_rclone_conf) if args.cache_rclone_conf else None),
        skip_kaggle_setup=args.skip_kaggle_setup,
        random_dir_seeds=rd_seeds,
        random_pause_seeds=rp_seeds,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
