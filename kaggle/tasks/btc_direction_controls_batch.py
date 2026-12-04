#!/usr/bin/env python3
"""Kaggle strict cache-only runner for Section 5.4 BTC Direction-Information Controls.

Enforces:
- Strict reuse of verified v2 caches from `reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv`
  (zero raw `.tsv.zst` downloads, zero reconversion, exact converter SHA-256 assertion).
- Strict `2026-11-30` holdout guard & BTC-only scope.
- Per-day Frozen Public Signal Sequence generation with explicit 250ms staleness expiry &
  5s basis-grid switch timers and continuous episode IDs (split on direction flip).
- Section 4 mandatory 7-dimension consistency verification (Live `both_1p0` vs Run 47111165444
  vs Frozen `both_1p0`). Any mismatch blocks direction controls for that date and records `first_diff`.
- Section 5.1–5.5 direction controls on passed dates:
  `reverse_direction`, `random_direction_seed_0..9` (PCG64), `symmetric_widen`, `both_side_pause`.
- Reuses exact daily `glft` p10 severe-toxicity thresholds archived from Run 47111165444.
"""
from __future__ import annotations

import argparse
import csv
import gc
import importlib
import json
import shutil
import sys
import tempfile
import time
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


def _run_btc_direction_controls_day(
    *,
    date_utc: str,
    meta_cache: beb.PerDateMetadataCache,
    inv_map: dict[tuple[str, str, str], dict[str, str]],
    gap_rows: list[dict[str, str]],
    ref_day: dict[str, Any],
    severe_thr_day: dict[str, Any],
    remote_cache: Any,
    conv_sha: str,
    out_days_dir: Path,
    cache_input_dir: Path | None = None,
    include_explicit_timers: bool = True,
) -> dict[str, Any]:
    import numpy as np
    from hftbacktest import BacktestAsset, ROIVectorMarketDepthBacktest, Recorder
    import btc_direction_controls as bdc
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s
    from glft_calibration import STEP_NS, TRAIN
    from tokyo_l2_eligibility import assert_not_holdout_date, build_strategy_isolation_intervals
    from tokyo_l2_exchange_adapters import compute_strategy_scenario

    assert_not_holdout_date(date_utc, stage5c_authorized=False)
    t_day = time.time()
    summary_path = out_days_dir / f"{date_utc}_BTC_dir_controls_summary.json"
    if summary_path.is_file():
        existing = json.loads(summary_path.read_text(encoding="utf-8"))
        if existing.get("status") == "complete" and existing.get("schema") == "btc_direction_controls_v1_day":
            print("SKIP_ALREADY_COMPLETE_DIR_DAY", date_utc, flush=True)
            return existing

    day_scratch = ub.SCRATCH / f"btc_dir_{date_utc}"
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

        anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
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

        arrays = ub._load_converted_arrays(prep["artifacts"])
        bbo_local_ns = arrays["bbo_local_ns"]
        bbo_mid = arrays["bbo_mid"]
        maker_l1_local_ns = arrays["maker_l1_local_ns"]
        maker_l1_exch_ns = arrays["maker_l1_exch_ns"]
        maker_l1_mid = arrays["maker_l1_mid"]
        day_start_ns = int(prep["day_start_ns"])
        day_end_ns = int(prep["day_end_ns"])

        # Exact same contract scenario, deduped maker L1, 5s basis grid & ROI as Run 47111165444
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

        # Filter exch_ts > local_ts exactly as tokyo_l2_research_stages.py does
        valid_l1 = maker_l1_exch_ns <= maker_l1_local_ns
        g_loc_all = np.ascontiguousarray(maker_l1_local_ns[valid_l1], dtype=np.int64)
        g_exch_all = np.ascontiguousarray(maker_l1_exch_ns[valid_l1], dtype=np.int64)
        g_mid_all = np.ascontiguousarray(maker_l1_mid[valid_l1], dtype=np.float64)

        # Deduplicate maker L1 keeping last per timestamp for exact_moments_5s and markout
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

        # 1. Witness shared_start (exact match with Run 47111165444)
        t_w = time.time()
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
        print("WITNESS_OK", date_utc, f"shared_start={shared_start}", f"elapsed={time.time() - t_w:.2f}s", flush=True)

        # 2. Freeze Public Signal Sequence (exogenous + explicit 250ms & 5s timers)
        t_f = time.time()
        f_eng = ROIVectorMarketDepthBacktest([make_asset()])
        try:
            frozen_seq = bdc.freeze_public_signal_sequence_numba(
                f_eng, binance_visible_ns, binance_mid, trade_steps,
                grid, basis, sigma,
                scenario["tick"], 1, trade_stop_ns, shared_start,
                "physical_1tick_poisson", "microsecond", iso_arr,
                include_explicit_timers,
            )
        finally:
            f_eng.close()
        frozen_summary = bdc.summarize_frozen_signal_sequence(frozen_seq, date_utc, SYMBOL)
        n_episodes = int(frozen_summary["episodes"]["total_continuous_episodes"])
        print(
            "SIGNAL_FROZEN", date_utc,
            f"transitions={frozen_summary['total_transitions']}",
            f"episodes={n_episodes}",
            f"sha256={frozen_summary['sequence_sha256'][:12]}",
            f"exp250_deact={frozen_summary['explicit_timer_stats']['expire_250ms_deactivations']}",
            f"grid5s_chg={frozen_summary['explicit_timer_stats']['grid_5s_state_changes']}",
            f"elapsed={time.time() - t_f:.2f}s",
            flush=True,
        )

        glft_p10_by_h = {
            h: float(severe_thr_day[h]["glft_p10_bps"])
            for h in ("100", "500", "1000")
            if severe_thr_day and h in severe_thr_day and severe_thr_day[h].get("glft_p10_bps") is not None
        }

        # 3. Run Live `both_1p0` (traced)
        t_l = time.time()
        l_eng = ROIVectorMarketDepthBacktest([make_asset()])
        l_rec = Recorder(l_eng.num_assets, trade_steps + 100)
        l_diag = np.zeros(12, dtype=np.float64)
        l_iso = np.zeros(6, dtype=np.int64)
        try:
            l_raw, l_traces = bdc.run_live_both_1p0_traced_numba(
                l_eng, binance_visible_ns, binance_mid, trade_steps, 1.0,
                grid, basis, sigma, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                l_rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                True, "unified", False, shared_start,
                g_loc_all, g_exch_all, False, l_diag, 1, "microsecond", iso_arr, l_iso,
            )
            l_records = l_rec.get(0).copy()
        finally:
            l_eng.close()
        l_elapsed = time.time() - t_l
        l_rep, l_fills = bdc.evaluate_model_run(
            model_name="both_1p0_live", raw=l_raw, records=l_records, diag=l_diag, iso_stats=l_iso,
            active_iso_list=iso_tuples, scenario=scenario, date_utc=date_utc,
            day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
            shared_start=shared_start, maker_ts_dedup=maker_ts_dedup, maker_mid_dedup=maker_mid_dedup,
            frozen_seq=frozen_seq, glft_p10_by_h=glft_p10_by_h, supplementary_rates_bps=supp_rates,
            order_entry_latency_ns=order_entry_ns, guard_ns=guard_ns, elapsed_s=l_elapsed,
        )
        print("LIVE_BOTH1P0_DONE", date_utc, f"fills={l_rep['trading']['engine_fills']}", f"gross={l_rep['trading']['gross_marked_pnl_usdt']:.4f}", f"elapsed={l_elapsed:.2f}s", flush=True)

        # 4. Run Frozen `both_1p0` (traced)
        seq_ts_ns, _, seq_active, seq_direction, _, seq_abs_shift_ticks, seq_episode_id = frozen_seq[:7]
        empty_signs = np.zeros(1, dtype=np.int8)
        t_fr = time.time()
        fr_eng = ROIVectorMarketDepthBacktest([make_asset()])
        fr_rec = Recorder(fr_eng.num_assets, trade_steps + 100)
        fr_diag = np.zeros(12, dtype=np.float64)
        fr_iso = np.zeros(6, dtype=np.int64)
        try:
            fr_raw, fr_traces = bdc.run_frozen_signal_glft_numba(
                fr_eng, binance_visible_ns, seq_ts_ns, seq_active, seq_direction, seq_abs_shift_ticks, seq_episode_id,
                bdc.DIR_MODE_REAL, empty_signs, trade_steps, 1.0,
                scenario["gamma_code"], scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                fr_rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                True, "unified", False, shared_start,
                g_loc_all, g_exch_all, fr_diag, 1, iso_arr, fr_iso, True,
            )
            fr_records = fr_rec.get(0).copy()
        finally:
            fr_eng.close()
        fr_elapsed = time.time() - t_fr
        fr_rep, fr_fills = bdc.evaluate_model_run(
            model_name="both_1p0_frozen", raw=fr_raw, records=fr_records, diag=fr_diag, iso_stats=fr_iso,
            active_iso_list=iso_tuples, scenario=scenario, date_utc=date_utc,
            day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
            shared_start=shared_start, maker_ts_dedup=maker_ts_dedup, maker_mid_dedup=maker_mid_dedup,
            frozen_seq=frozen_seq, glft_p10_by_h=glft_p10_by_h, supplementary_rates_bps=supp_rates,
            order_entry_latency_ns=order_entry_ns, guard_ns=guard_ns, elapsed_s=fr_elapsed,
        )

        # 5. Mandatory 7-dimension consistency gate (Section 4)
        live_pkg = {**l_rep, "fills": l_fills, "records": l_records, "traces": l_traces}
        froz_pkg = {**fr_rep, "fills": fr_fills, "records": fr_records, "traces": fr_traces}
        consistency = bdc.verify_live_vs_frozen_consistency(
            live_pkg=live_pkg,
            frozen_pkg=froz_pkg,
            run4711_both1p0_ref=(ref_day.get("both_1p0") if ref_day else None),
        )
        print(
            "CONSISTENCY_GATE", date_utc,
            f"verified={consistency['consistency_verified']}",
            f"first_diff={consistency['first_diff']}",
            flush=True,
        )

        # Free heavy traces immediately before launching direction controls
        del l_traces, fr_traces, l_records, fr_records, l_fills, fr_fills, live_pkg, froz_pkg
        gc.collect()

        models_out: dict[str, Any] = {
            "both_1p0_live": l_rep,
            "both_1p0_frozen": fr_rep,
        }
        random_seed_manifests: dict[str, Any] = {}
        controls_blocked = not bool(consistency["consistency_verified"])

        if not controls_blocked:
            control_specs: list[tuple[str, int, np.ndarray]] = [
                ("reverse_direction", bdc.DIR_MODE_REVERSE, empty_signs),
                ("symmetric_widen", bdc.DIR_MODE_SYMMETRIC_WIDEN, empty_signs),
                ("both_side_pause", bdc.DIR_MODE_BOTH_SIDE_PAUSE, empty_signs),
            ]
            for seed in bdc.RANDOM_SEEDS:
                s_arr, s_meta = bdc.draw_random_episode_signs(n_episodes, seed)
                random_seed_manifests[str(seed)] = s_meta
                control_specs.append((f"random_direction_seed_{seed}", bdc.DIR_MODE_RANDOM, s_arr))

            for mname, dmode, s_arr in control_specs:
                t_m = time.time()
                eng = ROIVectorMarketDepthBacktest([make_asset()])
                rec = Recorder(eng.num_assets, trade_steps + 100)
                dg = np.zeros(12, dtype=np.float64)
                ist = np.zeros(6, dtype=np.int64)
                try:
                    rw, _ = bdc.run_frozen_signal_glft_numba(
                        eng, binance_visible_ns, seq_ts_ns, seq_active, seq_direction, seq_abs_shift_ticks, seq_episode_id,
                        dmode, s_arr, trade_steps, 1.0,
                        scenario["gamma_code"], scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                        rec.recorder, trade_stop_ns, min_requote_ns, "physical_1tick_poisson",
                        True, "unified", False, shared_start,
                        g_loc_all, g_exch_all, dg, 1, iso_arr, ist, False,
                    )
                    recs = rec.get(0).copy()
                finally:
                    eng.close()
                m_elapsed = time.time() - t_m
                rep, _ = bdc.evaluate_model_run(
                    model_name=mname, raw=rw, records=recs, diag=dg, iso_stats=ist,
                    active_iso_list=iso_tuples, scenario=scenario, date_utc=date_utc,
                    day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
                    shared_start=shared_start, maker_ts_dedup=maker_ts_dedup, maker_mid_dedup=maker_mid_dedup,
                    frozen_seq=frozen_seq, glft_p10_by_h=glft_p10_by_h, supplementary_rates_bps=supp_rates,
                    order_entry_latency_ns=order_entry_ns, guard_ns=guard_ns, elapsed_s=m_elapsed,
                )
                models_out[mname] = rep
                print(
                    "DIR_MODEL_DONE", date_utc, mname,
                    f"fills={rep['trading']['engine_fills']}",
                    f"gross={rep['trading']['gross_marked_pnl_usdt']:.4f}",
                    f"bps={rep['trading']['gross_pnl_per_turnover_bps']:.4f}" if rep["trading"]["gross_pnl_per_turnover_bps"] is not None else "bps=None",
                    f"tm500={rep['markout_and_toxicity']['all']['horizons']['500']['mean_bps']:.4f}" if rep["markout_and_toxicity"]["all"]["horizons"]["500"]["mean_bps"] is not None else "tm500=None",
                    f"elapsed={m_elapsed:.2f}s",
                    flush=True,
                )
                del recs, rw
                gc.collect()

        day_doc = {
            "schema": "btc_direction_controls_v1_day",
            "status": "complete" if not controls_blocked else "blocked_consistency_failed",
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
            "isolation_intervals": [
                {"start_ns": int(s), "end_ns": int(e), "duration_ms": round((int(e) - int(s)) / 1e6, 3)}
                for s, e in iso_tuples
            ],
            "include_explicit_timers": bool(include_explicit_timers),
            "frozen_signal_summary": frozen_summary,
            "consistency_verification": consistency,
            "controls_blocked": bool(controls_blocked),
            "random_seed_manifests": random_seed_manifests,
            "glft_daily_severe_thresholds": severe_thr_day,
            "reference_47111165444": ref_day,
            "models": models_out,
        }
        beb._write_json(summary_path, day_doc)
        print(
            "DIR_DAY_COMPLETE", date_utc,
            f"status={day_doc['status']}",
            f"models={len(models_out)}",
            f"elapsed_s={day_doc['elapsed_s']}",
            f"rss_mb={day_doc['peak_rss_mb']}",
            flush=True,
        )
        return day_doc
    finally:
        shutil.rmtree(day_scratch, ignore_errors=True)
        gc.collect()


def run_job(
    *,
    batch_label: str,
    dates: list[str],
    out_dir: Path = ub.WORK,
    inventory_csv: Path = Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"),
    gap_csv: Path = Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"),
    ref_json: Path = Path("reports/bybit_empirical_v2/btc_7day/btc_batch1_reference_47111165444.json"),
    thr_json: Path = Path("reports/bybit_empirical_v2/btc_7day/btc_glft_daily_severe_thresholds.json"),
    include_explicit_timers: bool = True,
    skip_kaggle_setup: bool = False,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    out_dir = Path(out_dir)
    out_days_dir = out_dir / "days"
    out_days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    progress: dict[str, Any] = {
        "task": "btc_direction_controls_5_4",
        "batch_label": batch_label,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(dates),
        "symbol": SYMBOL,
        "include_explicit_timers": bool(include_explicit_timers),
        "converter_sha256": None,
        "days": {},
        "summary": {},
    }
    prog_path = out_dir / "batch_progress.json"
    beb._write_json(prog_path, progress)

    try:
        if not skip_kaggle_setup:
            progress["setup"] = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import assert_not_holdout_date

        for d in dates:
            assert_not_holdout_date(d, stage5c_authorized=False)

        scripts_dir = ub.CODE / "repo" / "scripts"
        if not scripts_dir.is_dir():
            scripts_dir = Path(__file__).resolve().parents[2] / "scripts"
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        if conv_sha != EXPECTED_CONVERTER_SHA256:
            raise RuntimeError(f"RED-LINE converter_sha256 mismatch: {conv_sha} != {EXPECTED_CONVERTER_SHA256}")
        progress["converter_sha256"] = conv_sha

        remote_cache, remote_cache_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=None,
            disable=False,
        )
        progress.setdefault("setup", {})["remote_gdrive_cache"] = remote_cache_info

        inv_map = beb.load_cache_inventory_map(beb._resolve_repo_file(inventory_csv))
        with beb._resolve_repo_file(gap_csv).open("r", encoding="utf-8", newline="") as fh:
            gap_rows = list(csv.DictReader(fh))
        ref_doc = json.loads(beb._resolve_repo_file(ref_json).read_text(encoding="utf-8"))
        thr_doc = json.loads(beb._resolve_repo_file(thr_json).read_text(encoding="utf-8"))

        collector_cfg = json.loads(Path(ub.DEFAULT_COLLECTOR_CONFIG).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_cache = beb.PerDateMetadataCache(collector_cfg, sorted(set(dates)), ub.SCRATCH / "meta_cache")

        completed = 0
        blocked = 0
        failed = 0
        for dt in dates:
            try:
                day_doc = _run_btc_direction_controls_day(
                    date_utc=dt,
                    meta_cache=meta_cache,
                    inv_map=inv_map,
                    gap_rows=gap_rows,
                    ref_day=ref_doc["models_by_date"].get(dt),
                    severe_thr_day=thr_doc["thresholds_by_date"].get(dt),
                    remote_cache=remote_cache,
                    conv_sha=conv_sha,
                    out_days_dir=out_days_dir,
                    include_explicit_timers=include_explicit_timers,
                )
                progress["days"][dt] = {
                    "status": day_doc["status"],
                    "consistency_verified": day_doc["consistency_verification"]["consistency_verified"],
                    "controls_blocked": day_doc["controls_blocked"],
                    "first_diff": day_doc["consistency_verification"]["first_diff"],
                    "sequence_sha256": day_doc["frozen_signal_summary"]["sequence_sha256"],
                    "total_episodes": day_doc["frozen_signal_summary"]["episodes"]["total_continuous_episodes"],
                    "models_completed": len(day_doc["models"]),
                    "elapsed_s": day_doc["elapsed_s"],
                    "peak_rss_mb": day_doc["peak_rss_mb"],
                }
                if day_doc["controls_blocked"]:
                    blocked += 1
                else:
                    completed += 1
            except Exception as exc:
                failed += 1
                progress["days"][dt] = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
                print("DIR_DAY_ERROR", dt, type(exc).__name__, str(exc), flush=True)
            beb._write_json(prog_path, progress)

        progress["status"] = "complete" if (failed == 0 and blocked == 0) else ("blocked" if failed == 0 else "partial_failure")
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["total_elapsed_s"] = round(time.time() - t_all, 2)
        progress["summary"] = {
            "batch_label": batch_label,
            "dates_total": len(dates),
            "completed": completed,
            "blocked_consistency": blocked,
            "failed": failed,
            "all_ok": (failed == 0 and blocked == 0 and completed == len(dates)),
            "index_discover_elapsed_s": meta_cache.index_discover_elapsed_s,
            "disk_free_gib": {
                "/kaggle/working": round(shutil.disk_usage(out_dir).free / (1024 ** 3), 2),
                "/tmp": round(shutil.disk_usage("/tmp").free / (1024 ** 3), 2),
            },
        }
        beb._write_json(prog_path, progress)
        print("DIR_CONTROLS_BATCH_DONE", json.dumps(progress["summary"]), flush=True)
        return progress
    except Exception as exc:
        progress["status"] = "error"
        progress["error"] = f"{type(exc).__name__}: {exc}"
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        beb._write_json(prog_path, progress)
        raise


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--batch-label", required=True)
    ap.add_argument("--dates", nargs="+", required=True)
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--no-explicit-timers", action="store_true")
    args = ap.parse_args()

    res = run_job(
        batch_label=args.batch_label,
        dates=args.dates,
        out_dir=args.out_dir,
        include_explicit_timers=not args.no_explicit_timers,
    )
    return 0 if res["summary"].get("all_ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
