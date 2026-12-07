#!/usr/bin/env python3
"""Section 6.2 Phase 3 — Step 1 (Sections 2.1, 2.2, 3): 2026-11-28 Single-Day Re-Verification.

Strictly `cache-only` (ZERO raw `.tsv.zst` downloads, ZERO re-conversion):
  1. Verifies frozen original 3-file hash (`c7b01b52...`) and independent Bitget v3 hash (`65da5500...`).
  2. Executes FULL expanded Part A + Part B (real `hftbacktest==2.4.4`) test suite (15 tests).
  3. Runs Section 2.1 zero-lookahead full-cache Class A reference path (`follower_l2_hbt` true
     `(local_ts, exch_ts)` + `causal_feed_events` + `follower_l2_edges` zero-diff fallback without
     zero-lag approximation + FULL `follower_l1_bbo` + `binance_bbo_report.json` real META gaps),
     compares against the Phase 2 compressed path across all 5 required dimensions, and executes
     end-to-end raw-cache-truncation + adversarial-future-perturbation prefix-invariance proofs.
  4. Runs strict `cache-only` replay on `2026-11-28` using the zero-lookahead Class A windows
     (confirming exact identity with Phase 2 results if windows match, or producing corrected results
     with version diff if they differ).
  5. Runs enhanced Section 3 finite 50-level depth boundary diagnostic (all 7 required indicators:
     boundary submission/resting/exit-reentry, per-fill details, 500/1000ms Clean Markout of boundary
     fills, before/after filtering under fixed baseline `glft` p10 threshold, realized-trajectory
     direct EOD MTM attribution & cross-model difference).
  6. Extracts fill-by-fill nanosecond cancel-in-flight timing evidence for ALL remaining `threatened`
     fills of `risk_side_pause` (§2.2) and unified Section 7.3 market microstructure metrics.
"""
from __future__ import annotations

import argparse
import csv
import gc
import importlib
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
import bitget_pilot_replay as bpr  # noqa: E402

DATE_UTC = "2026-11-28"
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bitget_v3"
BASE_SYMBOL = "BTC"
ENTRYPOINT_ID = "kaggle/tasks/bitget_pilot_replay.py"
EXPECTED_FROZEN_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
EXPECTED_BITGET_V3_SHA256 = "65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229"
EXPECTED_BINANCE_KEY = "9385cde058cb60515f2e4a7f"
EXPECTED_BITGET_KEY = "1561f1ae8e21513b6db3d27a"


def _sanitize(obj: Any) -> Any:
    return bpr._sanitize(obj)


def _write_json(path: Path, data: Any) -> None:
    bpr._write_json(path, data)


def _resolve_repo_file(rel_or_abs: str | Path) -> Path:
    return bpr._resolve_repo_file(rel_or_abs)


def run_reverify_20261128(
    *,
    admission_manifest_path: str = "reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_cache_admission_manifest.json",
    gap_csv_path: str = "reports/data_audit_20261123_20261129/connection_gap_intervals.csv",
    bbo_l2_div_csv_path: str = "reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv",
    phase2_core_csv_path: str = "reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_20261128_core_comparison.csv",
    books50_silent_timeout_ms: int = 1500,
    stale_lag_ms: int = 1000,
    fresh_lag_ms: int = 100,
    out_dir: Path = ub.WORK,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    days_dir = out_dir / "days"
    days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    scratch = ub.SCRATCH / f"bitget_reverify_{DATE_UTC}"
    try:
        ub.setup_kaggle_env()
        importlib.invalidate_caches()

        import numpy as np
        import hourly_incremental_qa as archive
        from hftbacktest import BacktestAsset, event_dtype
        from hftbacktest.data.validation import validate_event_order
        import test_bitget_v3_converter_and_isolation as test_suite
        from bitget_depth_boundary_audit import (
            audit_remaining_threatened_fills_timing,
            run_depth_boundary_audit_for_model,
            summarize_boundary_pair_comparison,
        )
        from bitget_isolation_v3 import (
            MS,
            build_causal_events_from_bitget_cache,
            build_class_b_eval_isolation_windows,
            compare_binance_causal_vs_audit_gaps,
            compare_full_vs_compressed_class_a,
            compute_union_coverage_stats,
            extract_books50_frames_from_hbt,
            replay_causal_event_stream,
            replay_causal_isolator_from_full_cache,
            verify_bitget_cache_admission,
            verify_end_to_end_causal_prefix_invariance,
        )
        from bybit_empirical_analytics import (
            annotate_isolation_records,
            compute_market_microstructure_metrics,
        )
        import btc_short_horizon_and_random_pause as bsrp
        from cross_exchange_signal import exact_moments_5s
        from tokyo_l2_bitget_stream_convert_v3 import (
            CONVERTER_VERSION,
            bitget_v3_converter_sha256,
            verify_original_frozen_converter_sha256,
        )
        from tokyo_l2_bt_cache import compute_exchange_cache_key, sha256_file, source_partitions_digest
        from tokyo_l2_bt_fetch import WINDOWS_PER_DAY_15M, day_start_s, fetch_meta
        from tokyo_l2_eligibility import assert_not_holdout_date
        from tokyo_l2_exchange_adapters import contract_spec_digest, load_live_contract_from_meta
        from tokyo_l2_research_stages import dedup_last_by_ts, run_models_on_arrays

        assert_not_holdout_date(DATE_UTC, stage5c_authorized=False)

        # 1. Verify frozen converter hashes
        scripts_dir = Path(verify_original_frozen_converter_sha256.__code__.co_filename).resolve().parent
        qa_conv_path = CODE / "collector" / "python" / "qa_convert.py"
        frozen_sha = verify_original_frozen_converter_sha256(scripts_dir)
        assert frozen_sha == EXPECTED_FROZEN_SHA256, f"frozen hash changed: {frozen_sha}"
        v3_sha = bitget_v3_converter_sha256(
            scripts_dir=scripts_dir,
            collector_qa_convert_path=qa_conv_path if qa_conv_path.is_file() else None,
        )
        assert v3_sha == EXPECTED_BITGET_V3_SHA256, f"bitget v3 hash changed: {v3_sha}"
        rs_sha = sha256_file(scripts_dir / "tokyo_l2_research_stages.py")

        # 2. Fail-closed execution of FULL expanded Part A + Part B (real hftbacktest 2.4.4) test suite
        print("UNIT_TESTS_START", flush=True)
        t_ut = time.time()
        test_res = test_suite.run_all_tests(require_hbt=True)
        test_res["elapsed_s"] = round(time.time() - t_ut, 2)
        _write_json(out_dir / "bitget_phase3_unit_tests_report.json", test_res)
        if not test_res.get("all_executed_passed"):
            raise RuntimeError("Expanded Bitget v3 unit/HBT test suite failed")
        print(
            "UNIT_TESTS_ALL_PASSED",
            f"part_a={len(test_res['part_a'])}",
            f"part_b={len(test_res['part_b'])}",
            f"elapsed_s={test_res['elapsed_s']}",
            flush=True,
        )

        # 3. Load manifests & fetch verified caches strictly cache-only
        adm_manifest = json.loads(_resolve_repo_file(admission_manifest_path).read_text(encoding="utf-8"))
        with _resolve_repo_file(gap_csv_path).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        with _resolve_repo_file(bbo_l2_div_csv_path).open("r", encoding="utf-8", newline="") as fh:
            bbo_l2_div_rows = list(csv.DictReader(fh))
        phase2_core: dict[str, dict[str, str]] = {}
        with _resolve_repo_file(phase2_core_csv_path).open("r", encoding="utf-8", newline="") as fh:
            for r in csv.DictReader(fh):
                if r.get("exchange") == "bitget_v3" and r.get("date_utc") == DATE_UTC:
                    phase2_core[r["model"]] = r

        remote_cache, _ = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache failed to initialize")

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        day_start_sec = day_start_s(DATE_UTC)
        day_start_ns = day_start_sec * ub.NS
        day_end_ns = day_start_ns + ub.DAY_NS
        trade_start_ns = day_start_ns + 600 * ub.NS
        trade_stop_ns = day_end_ns

        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=DATE_UTC, since_start_s=day_start_sec,
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")

        bin_cands = sorted(
            [c for c in candidates if c["exchange"] == SIGNAL_EXCHANGE and c["date_utc"] == DATE_UTC],
            key=lambda x: str(x["window_id"]),
        )
        bg_cands = sorted(
            [c for c in candidates if c["exchange"] == MAKING_EXCHANGE and c["date_utc"] == DATE_UTC],
            key=lambda x: str(x["window_id"]),
        )
        if len(bin_cands) != WINDOWS_PER_DAY_15M or len(bg_cands) != WINDOWS_PER_DAY_15M:
            raise RuntimeError(f"Incomplete partitions: bin={len(bin_cands)}, bitget={len(bg_cands)}")

        scratch.mkdir(parents=True, exist_ok=True)
        meta_root = scratch / "meta_root"
        fetch_meta(ub.REMOTE, DATE_UTC, (SIGNAL_EXCHANGE, MAKING_EXCHANGE), meta_root)
        live_bg = load_live_contract_from_meta(
            ub.REMOTE, meta_root / "meta", MAKING_EXCHANGE, "BTCUSDT", day_start_ns,
            quote_tick_mult=1, hbt_tick_size_override=None,
        )
        bg_spec = live_bg["contract"]
        bg_spec_sha = contract_spec_digest(bg_spec)

        bin_src_sha = source_partitions_digest(bin_cands)
        bg_src_sha = source_partitions_digest(bg_cands)
        bin_key = compute_exchange_cache_key(
            exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=DATE_UTC,
            source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
            contract_spec_sha256="", tier="formal",
        )
        bg_key = compute_exchange_cache_key(
            exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=DATE_UTC,
            source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
            contract_spec_sha256=bg_spec_sha, tier="formal",
        )
        assert bin_key == EXPECTED_BINANCE_KEY, f"bin_key mismatch: {bin_key}"
        assert bg_key == EXPECTED_BITGET_KEY, f"bg_key mismatch: {bg_key}"

        bin_dir = scratch / f"v2_signal_{bin_key}"
        bg_dir = scratch / f"v2_maker_{bg_key}"
        ok_b, r_b, bin_man, bin_rstats = remote_cache.try_fetch_verified_exchange_cache(
            bin_dir,
            exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=DATE_UTC,
            source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
            contract_spec_sha256="", tier="formal",
        )
        if not ok_b or bin_man is None:
            raise RuntimeError(f"STRICT CACHE-ONLY MISS for Binance: {r_b}")
        ok_m, r_m, bg_man, bg_rstats = remote_cache.try_fetch_verified_exchange_cache(
            bg_dir,
            exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=DATE_UTC,
            source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
            contract_spec_sha256=bg_spec_sha, tier="formal",
        )
        if not ok_m or bg_man is None:
            raise RuntimeError(f"STRICT CACHE-ONLY MISS for Bitget: {r_m}")

        ok_pilot_auth, r_pilot_auth = verify_bitget_cache_admission(
            bg_man, allow_pilot_candidate=True, admission_manifest=adm_manifest, entrypoint_name=ENTRYPOINT_ID,
        )
        if not ok_pilot_auth:
            raise RuntimeError(f"Bitget pilot admission check failed: {r_pilot_auth}")

        arts = {
            "binance_bbo": bin_dir / bin_man["artifacts"]["binance_bbo"]["file"],
            "follower_l2_hbt": bg_dir / bg_man["artifacts"]["follower_l2_hbt"]["file"],
            "follower_l1_bbo": bg_dir / bg_man["artifacts"]["follower_l1_bbo"]["file"],
            "follower_l2_edges": bg_dir / bg_man["artifacts"]["follower_l2_edges"]["file"],
        }
        with np.load(arts["follower_l2_hbt"], allow_pickle=False) as zh:
            hd = zh["data"]
            if hd.dtype != event_dtype:
                raise ValueError(f"HBT dtype mismatch: {hd.dtype}")
            validate_event_order(hd)
            hbt_b50_local_ns, hbt_b50_exch_ns = extract_books50_frames_from_hbt(hd)
            del hd
        gc.collect()

        bg_stream_report = json.loads((bg_dir / bg_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
        bin_stream_report = json.loads((bin_dir / bin_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))

        arrays = ub._load_converted_arrays(arts)
        with np.load(arts["follower_l1_bbo"], allow_pickle=False) as zl:
            maker_l1_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
            maker_l1_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
            maker_l1_bid_qty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
            maker_l1_ask_qty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None
        with np.load(arts["follower_l2_edges"], allow_pickle=False) as ze:
            edges_local_ts_ns = ze["local_ts_ns"].copy()

        # 4. Section 2.1 Zero-Lookahead Full-Cache Reference Path vs Legacy Compressed Path
        print("SECTION_2_1_CAUSALITY_AUDIT_START", flush=True)
        timeout_ns = int(books50_silent_timeout_ms) * MS
        stale_ns = int(stale_lag_ms) * MS
        fresh_ns = int(fresh_lag_ms) * MS

        t_iso = time.time()
        full_tuples, full_records, full_iso, full_stats = replay_causal_isolator_from_full_cache(
            stream_report=bg_stream_report,
            hbt_books50_local_ns=hbt_b50_local_ns,
            hbt_books50_exch_ns=hbt_b50_exch_ns,
            edges_local_ts_ns=edges_local_ts_ns,
            l1_local_ts_ns=arrays["maker_l1_local_ns"],
            l1_exch_ts_ns=arrays["maker_l1_exch_ns"],
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            binance_stream_report=bin_stream_report,
            date_utc=DATE_UTC,
            books50_silent_timeout_ns=timeout_ns,
            stale_lag_ns=stale_ns,
            fresh_lag_ns=fresh_ns,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
            order_entry_latency_ns=1 * MS,
        )
        full_iso_elapsed_s = round(time.time() - t_iso, 2)

        legacy_events = build_causal_events_from_bitget_cache(
            stream_report=bg_stream_report,
            edges_local_ts_ns=edges_local_ts_ns,
            l1_local_ts_ns=arrays["maker_l1_local_ns"],
            l1_exch_ts_ns=arrays["maker_l1_exch_ns"],
            binance_audit_gap_rows=audit_gap_rows,
            date_utc=DATE_UTC,
        )
        comp_tuples, comp_records, comp_iso = replay_causal_event_stream(
            legacy_events,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            books50_silent_timeout_ns=timeout_ns,
            stale_lag_ns=stale_ns,
            fresh_lag_ns=fresh_ns,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
            order_entry_latency_ns=1 * MS,
        )
        bn_obs = compare_binance_causal_vs_audit_gaps(bin_stream_report, audit_gap_rows, DATE_UTC)
        full_vs_comp = compare_full_vs_compressed_class_a(
            full_records=full_records,
            compressed_records=comp_records,
            full_stats=full_stats,
            compressed_isolator=comp_iso,
            binance_observability=bn_obs,
        )
        full_vs_comp["full_replay_elapsed_s"] = full_iso_elapsed_s

        # End-to-end prefix invariance (raw cache truncation + adversarial future append!) across 73+ cutoffs
        real_cutoffs: list[int] = [day_start_ns + h * 3600 * ub.NS for h in range(1, 24)]
        for s_a, e_a in full_tuples:
            for delta_ms in (-1000, -1, 0, 1, 500):
                c_ts = s_a + delta_ms * MS
                if day_start_ns < c_ts < day_end_ns:
                    real_cutoffs.append(c_ts)
                c_te = e_a + delta_ms * MS
                if day_start_ns < c_te < day_end_ns:
                    real_cutoffs.append(c_te)
        real_cutoffs = sorted(set(real_cutoffs))

        t_pi = time.time()
        e2e_prefix = verify_end_to_end_causal_prefix_invariance(
            stream_report=bg_stream_report,
            hbt_books50_local_ns=hbt_b50_local_ns,
            hbt_books50_exch_ns=hbt_b50_exch_ns,
            edges_local_ts_ns=edges_local_ts_ns,
            l1_local_ts_ns=arrays["maker_l1_local_ns"],
            l1_exch_ts_ns=arrays["maker_l1_exch_ns"],
            cutoffs_ns=real_cutoffs,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            binance_stream_report=bin_stream_report,
            date_utc=DATE_UTC,
            books50_silent_timeout_ns=timeout_ns,
            stale_lag_ns=stale_ns,
            fresh_lag_ns=fresh_ns,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
            test_future_append_perturbation=True,
            use_numba_if_available=True,
        )
        e2e_prefix["elapsed_s"] = round(time.time() - t_pi, 2)
        print(
            "SECTION_2_1_DONE",
            f"all_exact_match={full_vs_comp['all_exact_match']}",
            f"full_wins={len(full_tuples)}",
            f"e2e_cutoffs={e2e_prefix['cutoffs_checked']}",
            f"future_pert={e2e_prefix['future_perturbation_cutoffs_checked']}",
            f"numba_parity={e2e_prefix['numba_vs_python_exact_parity_verified']}",
            f"unk_exch_open={full_stats['diagnostic_books50_unknown_exch_in_open_window']}",
            flush=True,
        )

        # Class B ex-post evaluation union windows
        class_b_tuples, class_b_records = build_class_b_eval_isolation_windows(
            class_a_records=full_records,
            stream_report=bg_stream_report,
            audit_gap_rows=audit_gap_rows,
            date_utc=DATE_UTC,
            base_symbol=BASE_SYMBOL,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            bbo_l2_divergence_rows=bbo_l2_div_rows,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
            books50_silent_timeout_ns=timeout_ns,
        )
        class_b_annotated = annotate_isolation_records(class_b_records)
        class_b_ch_ivs = bsrp.build_channel_interval_sets(class_b_annotated)

        isolation_ab = {
            "parameters": {
                "books50_silent_timeout_ms": int(books50_silent_timeout_ms),
                "stale_lag_ms": int(stale_lag_ms),
                "fresh_lag_ms": int(fresh_lag_ms),
                "unplanned_recovery_ms": 1000,
                "planned_recovery_ms": 500,
            },
            "section_2_1_full_vs_compressed": full_vs_comp,
            "end_to_end_prefix_invariance_real_stream": e2e_prefix,
            "class_a_causal_execution": {
                **compute_union_coverage_stats(
                    full_tuples, day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                    session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                ),
                "full_stream_stats": full_stats,
                "windows": full_records,
            },
            "class_b_expost_evaluation": {
                "all_channels_union": compute_union_coverage_stats(
                    class_b_tuples, day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                    session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                ),
                "maker_invalid_union": compute_union_coverage_stats(
                    class_b_ch_ivs["maker_invalid_intervals"], day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                    session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                ),
                "binance_only_gap_union": compute_union_coverage_stats(
                    class_b_ch_ivs["binance_only_gap_intervals"], day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                    session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                ),
                "windows": class_b_annotated,
            },
        }

        # 5. Replay 2026-11-28 with zero-lookahead Class A windows + check parity with Phase 2
        merged_sr = {
            **bg_stream_report,
            "gaps": {**(bin_stream_report.get("gaps") or {}), **(bg_stream_report.get("gaps") or {})},
            "switches": {**(bin_stream_report.get("switches") or {}), **(bg_stream_report.get("switches") or {})},
        }
        anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
            arts["follower_l2_hbt"], merged_sr, [], SIGNAL_EXCHANGE, MAKING_EXCHANGE, day_start_ns, day_end_ns,
        )
        cfg = bpr._build_frozen_bitget_pilot_config(DATE_UTC, ["glft", "risk_side_pause"])
        curves_path = days_dir / f"{DATE_UTC}_{BASE_SYMBOL}_curves.npz"

        research = run_models_on_arrays(
            config=cfg,
            date_utc=DATE_UTC,
            hbt_path=arrays["hbt_path"],
            bbo_local_ns=arrays["bbo_local_ns"],
            bbo_mid=arrays["bbo_mid"],
            maker_l1_local_ns=arrays["maker_l1_local_ns"],
            maker_l1_exch_ns=arrays["maker_l1_exch_ns"],
            maker_l1_mid=arrays["maker_l1_mid"],
            contract_spec=bg_spec,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            roi_low=roi_low,
            roi_high=roi_high,
            episodes=episodes,
            isolation_intervals=full_tuples,
            enable_empirical_v2_analytics=True,
            isolation_records=full_records,
            eval_isolation_records=class_b_records,
            curves_out_path=curves_path,
            maker_l1_bid=maker_l1_bid,
            maker_l1_ask=maker_l1_ask,
            maker_l1_bid_qty=maker_l1_bid_qty,
            maker_l1_ask_qty=maker_l1_ask_qty,
            queue_model="power_prob_queue_model(2.0)",
            include_iso_boundary_fill_diagnostics=True,
        )

        # Verify parity vs Phase 2 archived 2026-11-28 results
        s5a_map = {r["model"]: r for r in research["stage5a"]["table"]}
        phase2_parity: dict[str, Any] = {}
        for mname in ("glft", "risk_side_pause"):
            ref = phase2_core.get(mname) or {}
            cur = s5a_map[mname]
            phase2_parity[mname] = {
                "fills_phase2": int(ref["fills"]) if ref else None,
                "fills_phase3": int(cur["fills"]),
                "fills_exact": (int(cur["fills"]) == int(ref["fills"])) if ref else None,
                "gross_pnl_phase2": float(ref["gross_pnl_usdt"]) if ref else None,
                "gross_pnl_phase3": round(float(cur["gross_marked_pnl_usdt"]), 6),
                "gross_pnl_exact": (
                    math.isclose(float(cur["gross_marked_pnl_usdt"]), float(ref["gross_pnl_usdt"]), abs_tol=1e-5)
                    if ref else None
                ),
            }
        phase2_all_exact = all(
            bool(v["fills_exact"] and v["gross_pnl_exact"]) for v in phase2_parity.values()
        )
        if full_vs_comp["exact_window_boundaries_match"] and not phase2_all_exact:
            raise RuntimeError(f"Windows matched Phase 2 identically but replay diverged: {phase2_parity}")

        # 6. Section 3 Enhanced 50-Level Depth Boundary Special Diagnostic + Section 2.2 8-Fill Timing Proof
        print("SECTION_3_BOUNDARY_DIAGNOSTIC_START", flush=True)
        scenario = research["effective_parameters"]["scenario"]
        shared_start_ns = int(research["effective_parameters"]["shared_first_eligible_entry_ns"])
        m_loc = np.asarray(arrays["maker_l1_local_ns"], dtype=np.int64)
        m_exc = np.asarray(arrays["maker_l1_exch_ns"], dtype=np.int64)
        m_mid = np.asarray(arrays["maker_l1_mid"], dtype=np.float64)
        exch_ahead = m_exc > m_loc
        book_locals = np.ascontiguousarray(m_loc[~exch_ahead] if exch_ahead.any() else m_loc, dtype=np.int64)
        book_exchanges = np.ascontiguousarray(m_exc[~exch_ahead] if exch_ahead.any() else m_exc, dtype=np.int64)
        book_mids = np.ascontiguousarray(m_mid[~exch_ahead] if exch_ahead.any() else m_mid, dtype=np.float64)
        bin_loc = np.ascontiguousarray(arrays["bbo_local_ns"], dtype=np.int64)
        bin_mid = np.ascontiguousarray(arrays["bbo_mid"], dtype=np.float64)
        bin_ts_d, bin_mid_d = dedup_last_by_ts(bin_loc, bin_mid)
        mak_ts_d, mak_mid_d = dedup_last_by_ts(m_loc, m_mid)
        grid_stop_ns = min(trade_stop_ns, int(min(bin_ts_d[-1], mak_ts_d[-1])) + 1)
        grid, basis, sigma, _ = exact_moments_5s(bin_ts_d, bin_mid_d, mak_ts_d, mak_mid_d, trade_start_ns, grid_stop_ns)

        def _make_bg_asset():
            margin = max(1000.0 * scenario["tick"], 0.02 * (roi_low + roi_high) / 2.0)
            return (
                BacktestAsset()
                .data([str(arrays["hbt_path"])])
                .linear_asset(scenario["ctval"])
                .constant_order_latency(1_000_000, 1_000_000)
                .power_prob_queue_model(2.0)
                .no_partial_fill_exchange()
                .trading_value_fee_model(scenario["maker_fee_rate"], scenario["taker_fee_rate"])
                .tick_size(scenario["tick"])
                .lot_size(scenario["lot"])
                .roi_lb(max(scenario["tick"], roi_low - margin))
                .roi_ub(roi_high + margin)
                .last_trades_capacity(20_000)
            )

        glft_thresholds_8h = research["empirical_v2"]["audited_eval_v2"]["glft_thresholds_8h"]
        depth_boundary_audit: dict[str, Any] = {}
        rsp_raw_fills = None
        for mname, qm, beta_v in (("glft", 0, 0.0), ("risk_side_pause", 3, 1.0)):
            db = run_depth_boundary_audit_for_model(
                model_name=mname,
                quote_mode=qm,
                beta=beta_v,
                make_asset=_make_bg_asset,
                binance_visible_ns=bin_loc,
                binance_mid=bin_mid,
                trade_steps=1430 * 600,
                grid=grid,
                basis=basis,
                sigma=sigma,
                scenario=scenario,
                trade_stop_ns=trade_stop_ns,
                shared_start_ns=shared_start_ns,
                book_locals=book_locals,
                book_exchanges=book_exchanges,
                isolation_intervals=full_tuples,
                official_model_entry=research["models"][mname],
                visible_levels=50,
                maker_l1_mid=book_mids,
                day_end_ns=day_end_ns,
                eval_channel_intervals=class_b_ch_ivs,
                glft_thresholds_8h=glft_thresholds_8h,
                return_raw_fill_arrays=(mname == "risk_side_pause"),
            )
            if not db["mirror_parity_verified"]:
                raise RuntimeError(f"Mirror parity failed for {mname}: {db['mirror_parity_checks']}")
            if not db["realized_path_direct_mtm_attribution"]["mtm_ledger_closed"]:
                raise RuntimeError(f"Direct MTM ledger closure failed for {mname}: {db['realized_path_direct_mtm_attribution']}")
            if mname == "risk_side_pause":
                rsp_raw_fills = db.pop("_raw_fill_arrays")
            depth_boundary_audit[mname] = db
            print(
                "BOUNDARY_DIAG_MODEL_DONE", mname,
                f"any={db['fills_affected_by_boundary']['fills_any_boundary_flag_count']}",
                f"reentry={db['fills_affected_by_boundary']['fills_level_reentered_while_resting_count']}",
                f"mtm_any={db['realized_path_direct_mtm_attribution']['boundary_any_direct_mtm_usdt']}",
                f"mtm_re={db['realized_path_direct_mtm_attribution']['boundary_exit_reentry_direct_mtm_usdt']}",
                flush=True,
            )

        depth_boundary_audit["pair_comparison"] = summarize_boundary_pair_comparison(
            depth_boundary_audit["glft"], depth_boundary_audit["risk_side_pause"],
        )

        # Fill-by-fill timing proof for remaining threatened fills in risk_side_pause (§2.2)
        with np.load(curves_path, allow_pickle=False) as zc:
            rsp_sig_cls_id = zc["fills_risk_side_pause_signal_class_id"].copy()
        remaining_threatened_timing = audit_remaining_threatened_fills_timing(
            rsp_raw_fills=rsp_raw_fills,
            rsp_signal_class_id=rsp_sig_cls_id,
            order_entry_latency_ns=1_000_000,
            guard_ns=1_000,
        )
        print("REMAINING_THREATENED_TIMING_DONE", json.dumps({
            "count": remaining_threatened_timing["remaining_threatened_count"],
            "classes": remaining_threatened_timing["classification_counts"],
            "all_pause_inflight": remaining_threatened_timing["all_proven_pause_cancel_in_flight"],
        }), flush=True)

        # Unified market microstructure stats (Section 7.3)
        market_micro = compute_market_microstructure_metrics(
            date_utc=DATE_UTC,
            symbol=BASE_SYMBOL,
            maker_l1_local_ns=m_loc,
            maker_l1_mid=m_mid,
            maker_l1_bid=maker_l1_bid,
            maker_l1_ask=maker_l1_ask,
            maker_l1_bid_qty=maker_l1_bid_qty,
            maker_l1_ask_qty=maker_l1_ask_qty,
            trade_start_ns=trade_start_ns,
            trade_stop_ns=trade_stop_ns,
            maker_invalid_intervals=class_b_ch_ivs["maker_invalid_intervals"],
        )

        summary = {
            "schema": "bitget_pilot_reverify_20261128_v3",
            "evaluation_protocol": "audited_scheme_b_v2",
            "status": "complete",
            "date_utc": DATE_UTC,
            "symbol": BASE_SYMBOL,
            "signal_exchange": SIGNAL_EXCHANGE,
            "making_exchange": MAKING_EXCHANGE,
            "elapsed_s": round(time.time() - t_all, 2),
            "peak_rss_mb": ub.peak_rss_mb(),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "provenance": {
                "original_frozen_converter_sha256": frozen_sha,
                "bitget_v3_converter_version": CONVERTER_VERSION,
                "bitget_v3_converter_sha256": v3_sha,
                "tokyo_l2_research_stages_sha256": rs_sha,
                "index_run_id": index_run_id,
            },
            "unit_tests_summary": {
                "all_executed_passed": bool(test_res["all_executed_passed"]),
                "part_a_count": len(test_res["part_a"]),
                "part_b_count": len(test_res["part_b"]),
                "elapsed_s": test_res["elapsed_s"],
            },
            "cache": {
                "strict_cache_only": True,
                "raw_download_elapsed_s": 0.0,
                "convert_elapsed_s": 0.0,
                "signal_bbo": {
                    "exchange": SIGNAL_EXCHANGE,
                    "converter_version": "stream_convert_v3_v2",
                    "converter_sha256": frozen_sha,
                    "cache_key": bin_key,
                    "remote_fetch": bin_rstats,
                },
                "maker_market": {
                    "exchange": MAKING_EXCHANGE,
                    "converter_version": CONVERTER_VERSION,
                    "converter_sha256": v3_sha,
                    "cache_key": bg_key,
                    "eligibility_status": bg_man.get("eligibility_status"),
                    "remote_fetch": bg_rstats,
                },
            },
            "contract_provenance": {
                "mode": "auto_live",
                "meta_file": live_bg["meta_file"],
                "reply_wall_ns": live_bg["reply_wall_ns"],
                "raw_sha256": live_bg["raw_sha256"],
                "spec_sha256": bg_spec_sha,
                "contract": bg_spec,
            },
            "phase2_vs_phase3_replay_parity": {
                "windows_identical": full_vs_comp["exact_window_boundaries_match"],
                "replay_all_exact": phase2_all_exact,
                "by_model": phase2_parity,
            },
            "isolation_ab": isolation_ab,
            "depth_boundary_audit_50lvl": depth_boundary_audit,
            "remaining_threatened_fills_timing": remaining_threatened_timing,
            "market_microstructure": market_micro,
            "anomalies": anom_diag,
            "research": research,
        }
        _write_json(out_dir / "bitget_pilot_reverify_20261128_summary.json", summary)
        _write_json(out_dir / "bitget_pilot_reverify_20261128_boundary_and_causality.json", {
            "date_utc": DATE_UTC,
            "provenance": summary["provenance"],
            "unit_tests_summary": summary["unit_tests_summary"],
            "phase2_vs_phase3_replay_parity": summary["phase2_vs_phase3_replay_parity"],
            "isolation_ab": isolation_ab,
            "depth_boundary_audit_50lvl": depth_boundary_audit,
            "remaining_threatened_fills_timing": remaining_threatened_timing,
            "market_microstructure": market_micro,
        })
        print(
            "BITGET_REVERIFY_20261128_COMPLETE",
            f"elapsed_s={summary['elapsed_s']}",
            f"rss_mb={summary['peak_rss_mb']}",
            f"sec21_exact={full_vs_comp['all_exact_match']}",
            f"phase2_parity={phase2_all_exact}",
            flush=True,
        )
        return summary
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        gc.collect()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--admission-manifest", default="reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_cache_admission_manifest.json")
    ap.add_argument("--gap-csv", default="reports/data_audit_20261123_20261129/connection_gap_intervals.csv")
    ap.add_argument("--bbo-l2-div-csv", default="reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv")
    ap.add_argument("--phase2-core-csv", default="reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_20261128_core_comparison.csv")
    ap.add_argument("--books50-silent-timeout-ms", type=int, default=1500)
    ap.add_argument("--stale-lag-ms", type=int, default=1000)
    ap.add_argument("--fresh-lag-ms", type=int, default=100)
    args = ap.parse_args(argv)
    run_reverify_20261128(
        admission_manifest_path=args.admission_manifest,
        gap_csv_path=args.gap_csv,
        bbo_l2_div_csv_path=args.bbo_l2_div_csv,
        phase2_core_csv_path=args.phase2_core_csv,
        books50_silent_timeout_ms=args.books50_silent_timeout_ms,
        stale_lag_ms=args.stale_lag_ms,
        fresh_lag_ms=args.fresh_lag_ms,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
