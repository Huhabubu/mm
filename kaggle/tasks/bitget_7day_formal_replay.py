#!/usr/bin/env python3
"""Section 6.2 Phase 3 — Strict Cache-Only Formal Bitget BTC Multi-Day Replay (`glft` vs `risk_side_pause`).

For each requested qualified date in `2026-11-23..29` (strictly excluding `2026-11-30` holdout):
  - Strictly `cache-only`: `raw_download_elapsed_s = 0.0`, `convert_elapsed_s = 0.0`.
  - Verifies original 3-file frozen hash (`c7b01b52...`) and Bitget v3 hash (`65da5500...`).
  - Dual-version cache verification:
      * Binance BTC `signal_bbo` -> `stream_convert_v3_v2` (`c7b01b52...`)
      * Bitget BTC `maker_market` -> `bitget_snapshot_diff_v3` (`65da5500...`)
      * Enforces Bitget formal admission gate (`bitget_formal_approved` OR explicit
        `bitget_formal_cache_admission_manifest_v1` for reused `2026-11-28` cache `1561f1ae8e21513b6db3d27a`).
  - Zero-lookahead full-cache Class A causal execution isolation (`replay_causal_isolator_from_full_cache`)
    with end-to-end raw-truncation + adversarial-future-perturbation prefix-invariance proof on EVERY day,
    plus Binance `stream_report.json` vs `connection_gap_intervals.csv` observability cross-check.
  - Strictly separated Class B ex-post evaluation validity union windows (`eval_isolation_records`).
  - Runs frozen `glft` and `risk_side_pause` (`80 USDT` target notional, Bitget daily real contract spec &
    pretrade mid, `50/USDT`, `20x`, `physical_1tick_poisson`, 600s/5s, 0ms signal, 1/1ms order,
    `power_prob_queue_model(2.0)`, `NoPartialFillExchange`, Scheme B zero-fee primary).
  - Executes enhanced Section 3 50-level finite depth boundary diagnostic on BOTH models (all 7 metrics,
    Markout filtering under fixed baseline `glft` p10 threshold, realized-trajectory EOD MTM attribution),
    fill-by-fill cancel-in-flight timing audit for remaining `threatened` fills of `risk_side_pause`,
    and unified Section 7.3 market microstructure metrics.
  - Cleans local day scratch immediately after each day to keep disk & RSS minimal.
"""
from __future__ import annotations

import argparse
import csv
import gc
import importlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback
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

ALLOWED_7DAY_DATES = frozenset({
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
})
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bitget_v3"
BASE_SYMBOL = "BTC"
ENTRYPOINT_ID = "kaggle/tasks/bitget_7day_formal_replay.py"
EXPECTED_FROZEN_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
EXPECTED_BITGET_V3_SHA256 = "65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229"


def _load_expected_binance_keys(inventory_csv: Path) -> dict[str, str]:
    out: dict[str, str] = {}
    with inventory_csv.open("r", encoding="utf-8", newline="") as fh:
        for r in csv.DictReader(fh):
            if (
                r.get("exchange") == SIGNAL_EXCHANGE
                and r.get("cache_role") == "signal_bbo"
                and r.get("symbol") == BASE_SYMBOL
            ):
                out[str(r["date_utc"])] = str(r["cache_key"])
    return out


def run_bitget_formal_replay(
    *,
    dates: list[str],
    batch_tag: str = "batch",
    admission_manifest_path: str | None = None,
    binance_inventory_csv: str = "reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv",
    gap_csv_path: str = "reports/data_audit_20261123_20261129/connection_gap_intervals.csv",
    bbo_l2_div_csv_path: str = "reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv",
    books50_silent_timeout_ms: int = 1500,
    stale_lag_ms: int = 1000,
    fresh_lag_ms: int = 100,
    out_dir: Path = ub.WORK,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    clean_dates = [d.strip() for d in dates if d.strip()]
    if not clean_dates:
        raise ValueError("No dates provided")
    for d in clean_dates:
        if d not in ALLOWED_7DAY_DATES:
            raise ValueError(f"Date {d!r} not in allowed Section 6.2 7-day sample {sorted(ALLOWED_7DAY_DATES)}")

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    days_dir = out_dir / "days"
    days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    master: dict[str, Any] = {
        "schema": "bitget_7day_formal_replay_v3_batch",
        "evaluation_protocol": "audited_scheme_b_v2",
        "batch_tag": batch_tag,
        "dates_requested": clean_dates,
        "signal_exchange": SIGNAL_EXCHANGE,
        "making_exchange": MAKING_EXCHANGE,
        "base_symbol": BASE_SYMBOL,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "days": {},
    }

    def save_master() -> None:
        master["elapsed_s"] = round(time.time() - t_all, 2)
        master["peak_rss_mb"] = ub.peak_rss_mb()
        bpr._write_json(out_dir / f"bitget_formal_replay_{batch_tag}_master.json", master)

    save_master()
    try:
        ub.setup_kaggle_env()
        importlib.invalidate_caches()

        import numpy as np
        import hourly_incremental_qa as archive
        from hftbacktest import BacktestAsset, event_dtype
        from hftbacktest.data.validation import validate_event_order
        from bitget_depth_boundary_audit import (
            audit_remaining_threatened_fills_timing,
            run_depth_boundary_audit_for_model,
            summarize_boundary_pair_comparison,
        )
        from bitget_isolation_v3 import (
            MS,
            build_class_b_eval_isolation_windows,
            compare_binance_causal_vs_audit_gaps,
            compute_union_coverage_stats,
            extract_books50_frames_from_hbt,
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

        scripts_dir = Path(verify_original_frozen_converter_sha256.__code__.co_filename).resolve().parent
        qa_conv_path = CODE / "collector" / "python" / "qa_convert.py"
        frozen_sha = verify_original_frozen_converter_sha256(scripts_dir)
        assert frozen_sha == EXPECTED_FROZEN_SHA256
        v3_sha = bitget_v3_converter_sha256(
            scripts_dir=scripts_dir,
            collector_qa_convert_path=qa_conv_path if qa_conv_path.is_file() else None,
        )
        assert v3_sha == EXPECTED_BITGET_V3_SHA256
        rs_sha = sha256_file(scripts_dir / "tokyo_l2_research_stages.py")
        master["provenance"] = {
            "original_frozen_converter_sha256": frozen_sha,
            "bitget_v3_converter_version": CONVERTER_VERSION,
            "bitget_v3_converter_sha256": v3_sha,
            "tokyo_l2_research_stages_sha256": rs_sha,
        }

        adm_manifest = None
        if admission_manifest_path:
            adm_manifest = json.loads(bpr._resolve_repo_file(admission_manifest_path).read_text(encoding="utf-8"))
        expected_bin_keys = _load_expected_binance_keys(bpr._resolve_repo_file(binance_inventory_csv))
        with bpr._resolve_repo_file(gap_csv_path).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        with bpr._resolve_repo_file(bbo_l2_div_csv_path).open("r", encoding="utf-8", newline="") as fh:
            bbo_l2_div_rows = list(csv.DictReader(fh))

        remote_cache, _ = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache failed to initialize")

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        min_date = min(clean_dates)
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=min_date, since_start_s=day_start_s(min_date),
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")
        master["provenance"]["index_run_id"] = index_run_id
        save_master()

        timeout_ns = int(books50_silent_timeout_ms) * MS
        stale_ns = int(stale_lag_ms) * MS
        fresh_ns = int(fresh_lag_ms) * MS

        for date_utc in clean_dates:
            assert_not_holdout_date(date_utc, stage5c_authorized=False)
            t_day = time.time()
            scratch = ub.SCRATCH / f"bitget_formal_replay_{date_utc}"
            print(f"=== BITGET_FORMAL_REPLAY_START {date_utc} ===", flush=True)
            try:
                day_start_sec = day_start_s(date_utc)
                day_start_ns = day_start_sec * ub.NS
                day_end_ns = day_start_ns + ub.DAY_NS
                trade_start_ns = day_start_ns + 600 * ub.NS
                trade_stop_ns = day_end_ns

                bin_cands = sorted(
                    [c for c in candidates if c["exchange"] == SIGNAL_EXCHANGE and c["date_utc"] == date_utc],
                    key=lambda x: str(x["window_id"]),
                )
                bg_cands = sorted(
                    [c for c in candidates if c["exchange"] == MAKING_EXCHANGE and c["date_utc"] == date_utc],
                    key=lambda x: str(x["window_id"]),
                )
                if len(bin_cands) != WINDOWS_PER_DAY_15M or len(bg_cands) != WINDOWS_PER_DAY_15M:
                    raise RuntimeError(f"{date_utc}: incomplete partitions bin={len(bin_cands)}, bg={len(bg_cands)}")

                scratch.mkdir(parents=True, exist_ok=True)
                meta_root = scratch / "meta_root"
                fetch_meta(ub.REMOTE, date_utc, (SIGNAL_EXCHANGE, MAKING_EXCHANGE), meta_root)
                live_bg = load_live_contract_from_meta(
                    ub.REMOTE, meta_root / "meta", MAKING_EXCHANGE, "BTCUSDT", day_start_ns,
                    quote_tick_mult=1, hbt_tick_size_override=None,
                )
                bg_spec = live_bg["contract"]
                bg_spec_sha = contract_spec_digest(bg_spec)

                bin_src_sha = source_partitions_digest(bin_cands)
                bg_src_sha = source_partitions_digest(bg_cands)
                bin_key = compute_exchange_cache_key(
                    exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
                    contract_spec_sha256="", tier="formal",
                )
                exp_bkey = expected_bin_keys.get(date_utc)
                if exp_bkey and bin_key != exp_bkey:
                    raise RuntimeError(f"{date_utc}: Binance signal_bbo key mismatch {bin_key} != {exp_bkey}")
                bg_key = compute_exchange_cache_key(
                    exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
                    contract_spec_sha256=bg_spec_sha, tier="formal",
                )

                bin_dir = scratch / f"v2_signal_{bin_key}"
                bg_dir = scratch / f"v2_maker_{bg_key}"
                ok_b, r_b, bin_man, bin_rstats = remote_cache.try_fetch_verified_exchange_cache(
                    bin_dir,
                    exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
                    contract_spec_sha256="", tier="formal",
                )
                if not ok_b or bin_man is None:
                    raise RuntimeError(f"{date_utc}: STRICT CACHE-ONLY MISS for Binance: {r_b}")
                ok_m, r_m, bg_man, bg_rstats = remote_cache.try_fetch_verified_exchange_cache(
                    bg_dir,
                    exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
                    contract_spec_sha256=bg_spec_sha, tier="formal",
                )
                if not ok_m or bg_man is None:
                    raise RuntimeError(f"{date_utc}: STRICT CACHE-ONLY MISS for Bitget: {r_m}")

                ok_adm, adm_reason = verify_bitget_cache_admission(
                    bg_man,
                    allow_pilot_candidate=False,
                    admission_manifest=adm_manifest,
                    entrypoint_name=ENTRYPOINT_ID,
                )
                if not ok_adm:
                    raise RuntimeError(f"{date_utc}: Bitget formal admission rejected: {adm_reason}")

                arts = {
                    "binance_bbo": bin_dir / bin_man["artifacts"]["binance_bbo"]["file"],
                    "follower_l2_hbt": bg_dir / bg_man["artifacts"]["follower_l2_hbt"]["file"],
                    "follower_l1_bbo": bg_dir / bg_man["artifacts"]["follower_l1_bbo"]["file"],
                    "follower_l2_edges": bg_dir / bg_man["artifacts"]["follower_l2_edges"]["file"],
                }
                with np.load(arts["follower_l2_hbt"], allow_pickle=False) as zh:
                    hd = zh["data"]
                    if hd.dtype != event_dtype:
                        raise ValueError(f"{date_utc}: HBT dtype mismatch: {hd.dtype}")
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

                # Zero-lookahead full-cache Class A causal execution isolation + end-to-end prefix invariance proof
                class_a_tuples, class_a_records, _, full_stats = replay_causal_isolator_from_full_cache(
                    stream_report=bg_stream_report,
                    hbt_books50_local_ns=hbt_b50_local_ns,
                    hbt_books50_exch_ns=hbt_b50_exch_ns,
                    edges_local_ts_ns=edges_local_ts_ns,
                    l1_local_ts_ns=arrays["maker_l1_local_ns"],
                    l1_exch_ts_ns=arrays["maker_l1_exch_ns"],
                    day_start_ns=day_start_ns,
                    day_end_ns=day_end_ns,
                    binance_stream_report=bin_stream_report,
                    date_utc=date_utc,
                    books50_silent_timeout_ns=timeout_ns,
                    stale_lag_ns=stale_ns,
                    fresh_lag_ns=fresh_ns,
                    unplanned_recovery_ns=1_000 * MS,
                    planned_recovery_ns=500 * MS,
                    order_entry_latency_ns=1 * MS,
                )
                bn_obs = compare_binance_causal_vs_audit_gaps(bin_stream_report, audit_gap_rows, date_utc)

                real_cutoffs: list[int] = [day_start_ns + h * 3600 * ub.NS for h in range(1, 24)]
                for s_a, e_a in class_a_tuples:
                    for delta_ms in (-1000, -1, 0, 1, 500):
                        c_ts = s_a + delta_ms * MS
                        if day_start_ns < c_ts < day_end_ns:
                            real_cutoffs.append(c_ts)
                        c_te = e_a + delta_ms * MS
                        if day_start_ns < c_te < day_end_ns:
                            real_cutoffs.append(c_te)
                real_cutoffs = sorted(set(real_cutoffs))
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
                    date_utc=date_utc,
                    books50_silent_timeout_ns=timeout_ns,
                    stale_lag_ns=stale_ns,
                    fresh_lag_ns=fresh_ns,
                    unplanned_recovery_ns=1_000 * MS,
                    planned_recovery_ns=500 * MS,
                    test_future_append_perturbation=True,
                    use_numba_if_available=True,
                )
                del hbt_b50_local_ns, hbt_b50_exch_ns, edges_local_ts_ns
                gc.collect()

                # Strictly separated Class B ex-post evaluation validity union windows
                class_b_tuples, class_b_records = build_class_b_eval_isolation_windows(
                    class_a_records=class_a_records,
                    stream_report=bg_stream_report,
                    audit_gap_rows=audit_gap_rows,
                    date_utc=date_utc,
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
                    "binance_observability": bn_obs,
                    "end_to_end_prefix_invariance_real_stream": e2e_prefix,
                    "class_a_causal_execution": {
                        **compute_union_coverage_stats(
                            class_a_tuples, day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                            session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                        ),
                        "full_stream_stats": full_stats,
                        "windows": class_a_records,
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

                # Official frozen strategy replay (glft & risk_side_pause ONLY)
                merged_sr = {
                    **bg_stream_report,
                    "gaps": {**(bin_stream_report.get("gaps") or {}), **(bg_stream_report.get("gaps") or {})},
                    "switches": {**(bin_stream_report.get("switches") or {}), **(bg_stream_report.get("switches") or {})},
                }
                anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
                    arts["follower_l2_hbt"], merged_sr, [], SIGNAL_EXCHANGE, MAKING_EXCHANGE, day_start_ns, day_end_ns,
                )
                cfg = bpr._build_frozen_bitget_pilot_config(date_utc, ["glft", "risk_side_pause"])
                cfg["experiment_name"] = f"tokyo_l2_{date_utc.replace('-', '')}_binance_bitget_btc_formal_v3"
                curves_path = days_dir / f"{date_utc}_{BASE_SYMBOL}_curves.npz"

                research = run_models_on_arrays(
                    config=cfg,
                    date_utc=date_utc,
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
                    isolation_intervals=class_a_tuples,
                    enable_empirical_v2_analytics=True,
                    isolation_records=class_a_records,
                    eval_isolation_records=class_b_records,
                    curves_out_path=curves_path,
                    maker_l1_bid=maker_l1_bid,
                    maker_l1_ask=maker_l1_ask,
                    maker_l1_bid_qty=maker_l1_bid_qty,
                    maker_l1_ask_qty=maker_l1_ask_qty,
                    queue_model="power_prob_queue_model(2.0)",
                    include_iso_boundary_fill_diagnostics=True,
                )

                # Hard scenario gates (Section 6)
                ev2 = research["empirical_v2"]
                shadow_ok = bool((ev2.get("shadow_full_5d_parity") or {}).get("parity_verified", False))
                if not shadow_ok:
                    raise RuntimeError(f"{date_utc}: 5D shadow parity failed!")
                for mname in ("glft", "risk_side_pause"):
                    if not research["stage1"]["models"][mname]["accounting_closed"]:
                        raise RuntimeError(f"{date_utc}: accounting closure failed for {mname}")
                warmup_ok = bool(ev2["audited_eval_v2"]["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"])
                if not warmup_ok:
                    raise RuntimeError(f"{date_utc}: strict 600s warmup gate failed!")

                # Enhanced Section 3 50-Level Depth Boundary Special Diagnostic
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

                glft_thresholds_8h = ev2["audited_eval_v2"]["glft_thresholds_8h"]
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
                        isolation_intervals=class_a_tuples,
                        official_model_entry=research["models"][mname],
                        visible_levels=50,
                        maker_l1_mid=book_mids,
                        day_end_ns=day_end_ns,
                        eval_channel_intervals=class_b_ch_ivs,
                        glft_thresholds_8h=glft_thresholds_8h,
                        return_raw_fill_arrays=(mname == "risk_side_pause"),
                    )
                    if not db["mirror_parity_verified"]:
                        raise RuntimeError(f"{date_utc}: mirror parity failed for {mname}: {db['mirror_parity_checks']}")
                    if not db["realized_path_direct_mtm_attribution"]["mtm_ledger_closed"]:
                        raise RuntimeError(f"{date_utc}: MTM ledger closure failed for {mname}")
                    if mname == "risk_side_pause":
                        rsp_raw_fills = db.pop("_raw_fill_arrays")
                    depth_boundary_audit[mname] = db

                depth_boundary_audit["pair_comparison"] = summarize_boundary_pair_comparison(
                    depth_boundary_audit["glft"], depth_boundary_audit["risk_side_pause"],
                )

                with np.load(curves_path, allow_pickle=False) as zc:
                    rsp_sig_cls_id = zc["fills_risk_side_pause_signal_class_id"].copy()
                remaining_threatened_timing = audit_remaining_threatened_fills_timing(
                    rsp_raw_fills=rsp_raw_fills,
                    rsp_signal_class_id=rsp_sig_cls_id,
                    order_entry_latency_ns=1_000_000,
                    guard_ns=1_000,
                )

                market_micro = compute_market_microstructure_metrics(
                    date_utc=date_utc,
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

                day_summary = {
                    "schema": "bitget_7day_formal_replay_v3_day",
                    "evaluation_protocol": "audited_scheme_b_v2",
                    "status": "complete",
                    "date_utc": date_utc,
                    "symbol": BASE_SYMBOL,
                    "signal_exchange": SIGNAL_EXCHANGE,
                    "making_exchange": MAKING_EXCHANGE,
                    "elapsed_s": round(time.time() - t_day, 2),
                    "peak_rss_mb": ub.peak_rss_mb(),
                    "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "provenance": {
                        **master["provenance"],
                        "admission_reason": adm_reason,
                    },
                    "gates": {
                        "strict_cache_only": True,
                        "raw_download_elapsed_s": 0.0,
                        "convert_elapsed_s": 0.0,
                        "shadow_5d_parity": shadow_ok,
                        "strict_600s_warmup": warmup_ok,
                        "e2e_prefix_invariance": bool(e2e_prefix["end_to_end_prefix_invariance_verified"]),
                        "mirror_parity_glft": bool(depth_boundary_audit["glft"]["mirror_parity_verified"]),
                        "mirror_parity_rsp": bool(depth_boundary_audit["risk_side_pause"]["mirror_parity_verified"]),
                        "eval_isolation_distinct": bool(ev2["isolation_provenance"].get("eval_isolation_distinct", False)),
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
                    "isolation_ab": isolation_ab,
                    "depth_boundary_audit_50lvl": depth_boundary_audit,
                    "remaining_threatened_fills_timing": remaining_threatened_timing,
                    "market_microstructure": market_micro,
                    "anomalies": anom_diag,
                    "research": research,
                }
                day_file = days_dir / f"bitget_formal_replay_{date_utc.replace('-', '')}_summary.json"
                bpr._write_json(day_file, day_summary)

                s5a_m = {r["model"]: r for r in research["stage5a"]["table"]}
                master["days"][date_utc] = {
                    "status": "complete",
                    "summary_file": str(day_file.relative_to(out_dir)),
                    "elapsed_s": day_summary["elapsed_s"],
                    "peak_rss_mb": day_summary["peak_rss_mb"],
                    "gates": day_summary["gates"],
                    "cache_keys": {"binance_signal": bin_key, "bitget_maker": bg_key},
                    "glft_gross_usdt": round(float(s5a_m["glft"]["gross_marked_pnl_usdt"]), 4),
                    "rsp_gross_usdt": round(float(s5a_m["risk_side_pause"]["gross_marked_pnl_usdt"]), 4),
                    "delta_gross_usdt": round(float(s5a_m["risk_side_pause"]["delta_vs_glft_gross_usdt"]), 4),
                    "class_a_windows": len(class_a_tuples),
                    "class_a_iso_s_session": isolation_ab["class_a_causal_execution"]["union_isolated_s_session"],
                    "boundary_any_glft": depth_boundary_audit["glft"]["fills_affected_by_boundary"]["fills_any_boundary_flag_count"],
                    "boundary_any_rsp": depth_boundary_audit["risk_side_pause"]["fills_affected_by_boundary"]["fills_any_boundary_flag_count"],
                    "remaining_threatened_rsp": remaining_threatened_timing["remaining_threatened_count"],
                }
                save_master()
                print(
                    "BITGET_FORMAL_DAY_COMPLETE", date_utc,
                    f"elapsed_s={day_summary['elapsed_s']}",
                    f"delta_usdt={master['days'][date_utc]['delta_gross_usdt']:+.4f}",
                    f"class_a={len(class_a_tuples)}({master['days'][date_utc]['class_a_iso_s_session']}s)",
                    f"b_any={master['days'][date_utc]['boundary_any_glft']}/{master['days'][date_utc]['boundary_any_rsp']}",
                    flush=True,
                )
            except Exception as exc:
                master["days"][date_utc] = {
                    "status": "failed",
                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                    "trace": traceback.format_exc()[-3000:],
                    "elapsed_s": round(time.time() - t_day, 2),
                }
                save_master()
                raise
            finally:
                shutil.rmtree(scratch, ignore_errors=True)
                gc.collect()

        master["status"] = "complete"
        master["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save_master()
        print("BITGET_FORMAL_REPLAY_BATCH_COMPLETE", batch_tag, f"days={len(clean_dates)}", flush=True)
        return master
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        gc.collect()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", required=True, help="Comma-separated UTC dates in 2026-11-23..29")
    ap.add_argument("--batch-tag", default="batch")
    ap.add_argument("--admission-manifest", default=None)
    ap.add_argument("--binance-inventory-csv", default="reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv")
    ap.add_argument("--gap-csv", default="reports/data_audit_20261123_20261129/connection_gap_intervals.csv")
    ap.add_argument("--bbo-l2-div-csv", default="reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv")
    ap.add_argument("--books50-silent-timeout-ms", type=int, default=1500)
    ap.add_argument("--stale-lag-ms", type=int, default=1000)
    ap.add_argument("--fresh-lag-ms", type=int, default=100)
    args = ap.parse_args(argv)
    run_bitget_formal_replay(
        dates=[d.strip() for d in args.dates.split(",") if d.strip()],
        batch_tag=args.batch_tag,
        admission_manifest_path=args.admission_manifest,
        binance_inventory_csv=args.binance_inventory_csv,
        gap_csv_path=args.gap_csv,
        bbo_l2_div_csv_path=args.bbo_l2_div_csv,
        books50_silent_timeout_ms=args.books50_silent_timeout_ms,
        stale_lag_ms=args.stale_lag_ms,
        fresh_lag_ms=args.fresh_lag_ms,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
