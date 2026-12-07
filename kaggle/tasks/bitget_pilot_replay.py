#!/usr/bin/env python3
"""Section 6.2 Phase 2 — Job 2: Strict Cache-Only Bitget BTC 2026-11-28 Single-Day Replay Acceptance.

Key invariants:
  - Strictly `cache-only`: ZERO raw `.tsv.zst` download, ZERO re-conversion.
  - Independent dual-version cache verification (§2):
      * Binance BTC `signal_bbo` -> `stream_convert_v3_v2`, frozen `c7b01b52...`, key `9385cde058cb60515f2e4a7f`
      * Bitget BTC `maker_market` -> `bitget_snapshot_diff_v3`, independent v3 SHA-256, authorized ONLY via
        explicit §10.4 pilot admission manifest (`allow_pilot_candidate=True`); asserts formal batch
        (`allow_pilot_candidate=False`) rejects it.
  - A/B dual-window anomaly isolation (§4, §10.1, §10.2):
      * Class A: strictly forward-only causal execution isolation (`BitgetCausalExecutionIsolator`) with
        cadence-calibrated `books50` silent timeout + real-stream prefix-invariance proof.
      * Class B: ex-post evaluation validity union windows passed via `eval_isolation_records`.
  - Runs `glft` and `risk_side_pause` under frozen Bybit rules (`80 USDT`, `20x`, `50/USDT`,
    `physical_1tick_poisson`, 600s/5s, 0ms signal, 1ms/1ms order, `power_prob_queue_model(2.0)`,
    `NoPartialFillExchange`, Scheme B zero-fee primary), computing `qty` & `gamma_code` strictly
    from Bitget's actual `2026-11-28` contract spec & actual `2026-11-28` pretrade mid.
  - Runs §10.3 finite 50-level depth boundary & queue-impact special audit on BOTH models,
    asserting bit-for-bit parity with frozen `core_glft_engine.py`.
  - Optionally runs Bybit `2026-11-28` BTC default-parameter (`eval_isolation_records=None`)
    backward-compatibility check against archived official Bybit metrics (§10.1).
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

ALLOWED_PILOT_DATE = "2026-11-28"
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bitget_v3"
BASE_SYMBOL = "BTC"
ENTRYPOINT_ID = "kaggle/tasks/bitget_pilot_replay.py"
EXPECTED_FROZEN_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
EXPECTED_BINANCE_20261128_KEY = "9385cde058cb60515f2e4a7f"
EXPECTED_BYBIT_20261128_KEY = "4179794ca541e20b009cb5ad"


def _sanitize(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k in ("root_folder_id", "expected_folder_id") and isinstance(v, str) and v:
                out[k] = "<REDACTED_GDRIVE_CACHE_FOLDER_ID>"
            else:
                out[k] = _sanitize(v)
        return out
    if isinstance(obj, list):
        return [_sanitize(x) for x in obj]
    return obj


def _write_json(path: Path, data: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(_sanitize(data), indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")


def _resolve_repo_file(rel_or_abs: str | Path) -> Path:
    p = Path(rel_or_abs)
    if p.is_file():
        return p
    for base in (CODE / "repo", Path(__file__).resolve().parents[2], Path.cwd()):
        cand = base / rel_or_abs
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"required file not found: {rel_or_abs}")


def _build_frozen_bitget_pilot_config(date_utc: str, models: list[str]) -> dict[str, Any]:
    return {
        "experiment_name": f"tokyo_l2_{date_utc.replace('-', '')}_binance_bitget_btc_pilot_v3",
        "data_source": "google_drive_tokyo_l2",
        "signal_exchange": SIGNAL_EXCHANGE,
        "making_exchange": MAKING_EXCHANGE,
        "symbol": BASE_SYMBOL,
        "dates": {
            "eval_dates": [date_utc],
            "train_dates": [],
            "holdout_dates": [],
            "holdout_chronology": "forward_oos",
        },
        "contract_spec": {
            "mode": "auto_live",
            "quote_tick_mult": 1,
            "hbt_tick_size_override": None,
            "explicit": None,
        },
        "strategy": {
            "target_notional_usdt": 80.0,
            "risk_aversion_per_usdt": 50.0,
            "inventory_multiple": 20,
            "train_minutes": 10,
            "trade_minutes": 1430,
            "recalibration_interval_seconds": 5,
            "fit_mode": "physical_1tick_poisson",
            "sigma_threshold": 1.645,
            "beta": 1.0,
            "wait_book_after_fill": True,
            "post_only_clamp_mode": "unified",
            "cap_depth_at_visible_levels": False,
            "cross_timestamp_tie_mode": "microsecond",
        },
        "latency": {
            "binance_extra_visible_delay_ns": 0,
            "order_entry_latency_ns": 1_000_000,
            "order_response_latency_ns": 1_000_000,
            "order_latency_assumption_note": "Uniform 1ms one-way simulated assumption; not measured live exchange order latency",
        },
        "order_controls": {
            "min_requote_ns": 0,
            "native_order_modify_enabled": False,
            "stage3_guard_ns": 1_000,
        },
        "models": list(models),
        "stages": ["stage1", "stage2", "stage3", "stage5a", "stage5b"],
        "stage4": {
            "authorized": False,
            "lock_file": None,
            "widen_ratios": [0.10, 0.25, 0.50, 1.00],
            "vol_quantiles": [0.55, 0.70, 0.85, 0.95],
        },
        "stage5c": {
            "authorized": False,
            "lock_file": None,
            "selection_metric": "gross_marked_pnl_usdt",
            "rank_order": ["both_1p0", "defensive_1p0", "risk_side_pause"],
            "rms_multiplier_cap": 1.25,
        },
        "fees": {
            "primary_zero_fee": True,
            "engine_maker_fee_rate": 0.0002,
            "engine_taker_fee_rate": 0.0005,
            "supplementary_maker_rates_bps": [2.0, -0.5],
        },
        "cache": {
            "schema": "v2",
            "tier": "formal",
            "reuse_converted": True,
            "require_cache_hit": True,
            "cache_input_dir": None,
            "converter_version": "bitget_snapshot_diff_v3",
        },
        "isolation": {
            "enabled": True,
            "unplanned_recovery_ns": 1_000_000_000,
            "planned_recovery_ns": 500_000_000,
            "include_planned_depth_clears": True,
        },
        "execution": {
            "batch_windows": 8,
            "download_workers": 8,
            "diagnostic_allow_known_gaps": False,
        },
    }


def _run_bybit_default_param_compat_check(
    *,
    date_utc: str,
    remote_cache: Any,
    frozen_sha: str,
    bin_dir: Path,
    bin_man: dict[str, Any],
    bin_cands: list[dict[str, Any]],
    bybit_cands: list[dict[str, Any]],
    meta_dir: Path,
    audit_gap_rows: list[dict[str, Any]],
    bybit_ref_csv: Path,
    scratch: Path,
) -> dict[str, Any]:
    """Verify §10.1: default `eval_isolation_records=None` matches archived official Bybit 2026-11-28 BTC identically."""
    import numpy as np
    from tokyo_l2_bt_cache import compute_exchange_cache_key, source_partitions_digest
    from tokyo_l2_bt_fetch import day_start_s
    from tokyo_l2_eligibility import build_strategy_isolation_intervals
    from tokyo_l2_exchange_adapters import contract_spec_digest, load_live_contract_from_meta
    from tokyo_l2_research_stages import run_models_on_arrays
    import bybit_empirical_batch as beb

    day_start_ns = day_start_s(date_utc) * ub.NS
    day_end_ns = day_start_ns + ub.DAY_NS

    live_byb = load_live_contract_from_meta(
        ub.REMOTE, meta_dir, "bybit_linear", "BTCUSDT", day_start_ns,
        quote_tick_mult=1, hbt_tick_size_override=None,
    )
    byb_spec = live_byb["contract"]
    byb_spec_sha = contract_spec_digest(byb_spec)
    byb_src_sha = source_partitions_digest(bybit_cands)
    byb_key = compute_exchange_cache_key(
        exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=date_utc,
        source_sha256=byb_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
        contract_spec_sha256=byb_spec_sha, tier="formal",
    )
    assert byb_key == EXPECTED_BYBIT_20261128_KEY, f"Bybit 2026-11-28 key mismatch: {byb_key}"

    byb_dir = scratch / f"bybit_compat_{byb_key}"
    ok, reason, byb_man, _ = remote_cache.try_fetch_verified_exchange_cache(
        byb_dir,
        exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=date_utc,
        source_sha256=byb_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
        contract_spec_sha256=byb_spec_sha, tier="formal",
    )
    if not ok or byb_man is None:
        raise RuntimeError(f"Bybit compat cache fetch failed: {reason}")
    try:
        arts = {
            "binance_bbo": bin_dir / bin_man["artifacts"]["binance_bbo"]["file"],
            "follower_l2_hbt": byb_dir / byb_man["artifacts"]["follower_l2_hbt"]["file"],
            "follower_l1_bbo": byb_dir / byb_man["artifacts"]["follower_l1_bbo"]["file"],
        }
        sig_rep = json.loads((bin_dir / bin_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
        byb_rep = json.loads((byb_dir / byb_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
        merged_sr = {
            **byb_rep,
            "gaps": {**(sig_rep.get("gaps") or {}), **(byb_rep.get("gaps") or {})},
            "switches": {**(sig_rep.get("switches") or {}), **(byb_rep.get("switches") or {})},
        }
        cfg = beb.build_frozen_bybit_config("BTC", date_utc, None, models=["glft", "risk_side_pause"])
        _, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
            arts["follower_l2_hbt"], merged_sr, [], SIGNAL_EXCHANGE, "bybit_linear", day_start_ns, day_end_ns,
        )
        iso_tuples, iso_records = build_strategy_isolation_intervals(
            signal_exchange=SIGNAL_EXCHANGE, making_exchange="bybit_linear", base_symbol="BTC",
            day_start_ns=day_start_ns, day_end_ns=day_end_ns,
            stream_report=merged_sr, protocol_intervals=[], audit_gap_rows=audit_gap_rows,
            date_utc=date_utc,
            unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
            planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
            include_planned_depth_clears=True,
        )
        arrays = ub._load_converted_arrays(arts)
        with np.load(arts["follower_l1_bbo"], allow_pickle=False) as zl:
            m_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
            m_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
            m_bq = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
            m_aq = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

        # Invoke with DEFAULT eval_isolation_records=None!
        res = run_models_on_arrays(
            config=cfg, date_utc=date_utc,
            hbt_path=arrays["hbt_path"],
            bbo_local_ns=arrays["bbo_local_ns"], bbo_mid=arrays["bbo_mid"],
            maker_l1_local_ns=arrays["maker_l1_local_ns"],
            maker_l1_exch_ns=arrays["maker_l1_exch_ns"],
            maker_l1_mid=arrays["maker_l1_mid"],
            contract_spec=byb_spec, day_start_ns=day_start_ns, day_end_ns=day_end_ns,
            roi_low=roi_low, roi_high=roi_high,
            episodes=episodes, isolation_intervals=iso_tuples,
            enable_empirical_v2_analytics=True,
            isolation_records=iso_records,
            maker_l1_bid=m_bid, maker_l1_ask=m_ask, maker_l1_bid_qty=m_bq, maker_l1_ask_qty=m_aq,
        )
        ref_map = beb._load_reference_map(bybit_ref_csv)
        parity = beb._verify_day_against_reference(date_utc, "BTC", res, ref_map)
        # Also verify 100/500/1000ms legacy (vs btc_core_model_days_28.csv) & audited clean (vs Q0 2026-11-28)!
        q0_clean_ref = {
            ("glft", "100"): -0.604349,
            ("glft", "500"): -0.727343,
            ("glft", "1000"): -0.758379,
            ("risk_side_pause", "100"): -0.593395,
            ("risk_side_pause", "500"): -0.715097,
            ("risk_side_pause", "1000"): -0.741885,
        }
        markout_diffs: dict[str, Any] = {}
        markout_verified: dict[str, Any] = {}
        m8 = (res.get("empirical_v2") or {}).get("audited_eval_v2", {}).get("markout_8h_by_model") or {}
        for mname in ("glft", "risk_side_pause"):
            ref = ref_map.get((date_utc, "BTC", mname)) or {}
            loc_h = ((m8.get(mname) or {}).get("clocks") or {}).get("local", {}).get("horizons") or {}
            for h_str, csv_col in (
                ("100", "tm_all_100ms_mean"),
                ("500", "tm_all_500ms_mean"),
                ("1000", "tm_all_1000ms_mean"),
            ):
                h_entry = loc_h.get(h_str) or {}
                got_leg = (((h_entry.get("all_legacy") or {}).get("stats") or {}).get("mean_bps"))
                got_cln = (((h_entry.get("all_clean") or {}).get("stats") or {}).get("mean_bps"))
                if csv_col in ref and ref[csv_col] not in (None, ""):
                    exp_leg = float(ref[csv_col])
                    if got_leg is None or not math.isclose(float(got_leg), exp_leg, rel_tol=0.0, abs_tol=1e-6):
                        markout_diffs[f"{mname}_{csv_col}_legacy"] = {"actual": got_leg, "ref": exp_leg}
                exp_cln = q0_clean_ref.get((mname, h_str))
                if exp_cln is not None:
                    if got_cln is None or not math.isclose(float(got_cln), exp_cln, rel_tol=0.0, abs_tol=2e-6):
                        markout_diffs[f"{mname}_{h_str}ms_clean"] = {"actual": got_cln, "ref": exp_cln}
                markout_verified[f"{mname}_{h_str}ms"] = {
                    "legacy_actual": got_leg,
                    "clean_actual": got_cln,
                    "q0_clean_ref": exp_cln,
                }
        assert "eval_isolation_distinct" not in (res["empirical_v2"]["isolation_provenance"]), \
            "Default eval_isolation_records=None must not add extra keys to isolation_provenance"
        return {
            "bybit_date_utc": date_utc,
            "bybit_cache_key": byb_key,
            "trading_path_parity": parity,
            "markout_verified": markout_verified,
            "markout_clean_diffs": markout_diffs,
            "all_exact_match": bool(parity["passed"] and len(markout_diffs) == 0),
        }
    finally:
        shutil.rmtree(byb_dir, ignore_errors=True)
        gc.collect()


def run_bitget_pilot_replay(
    *,
    date_utc: str = ALLOWED_PILOT_DATE,
    admission_manifest_path: str = "reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_cache_admission_manifest.json",
    gap_csv_path: str = "reports/data_audit_20261123_20261129/connection_gap_intervals.csv",
    bbo_l2_div_csv_path: str = "reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv",
    bybit_ref_csv_path: str = "reports/bybit_empirical_v2/btc_7day/btc_core_model_days_28.csv",
    books50_silent_timeout_ms: int = 1500,
    stale_lag_ms: int = 1000,
    fresh_lag_ms: int = 100,
    run_bybit_compat_check: bool = True,
    out_dir: Path = ub.WORK,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    if str(date_utc).strip() != ALLOWED_PILOT_DATE:
        raise ValueError(f"Bitget pilot replay is strictly locked to {ALLOWED_PILOT_DATE}; got {date_utc!r}")

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    days_dir = out_dir / "days"
    days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    scratch = ub.SCRATCH / f"bitget_pilot_replay_{date_utc}"
    try:
        setup_info = ub.setup_kaggle_env()
        importlib.invalidate_caches()

        import numpy as np
        import hourly_incremental_qa as archive
        from hftbacktest import event_dtype
        from hftbacktest.data.validation import validate_event_order
        from bitget_depth_boundary_audit import run_depth_boundary_audit_for_model
        from bitget_isolation_v3 import (
            MS,
            build_causal_events_from_bitget_cache,
            build_class_b_eval_isolation_windows,
            compute_union_coverage_stats,
            replay_causal_event_stream,
            verify_bitget_cache_admission,
            verify_causal_prefix_invariance,
        )
        from bybit_empirical_analytics import annotate_isolation_records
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

        assert_not_holdout_date(date_utc, stage5c_authorized=False)

        scripts_dir = Path(verify_original_frozen_converter_sha256.__code__.co_filename).resolve().parent
        qa_conv_path = CODE / "collector" / "python" / "qa_convert.py"
        frozen_sha = verify_original_frozen_converter_sha256(scripts_dir)
        assert frozen_sha == EXPECTED_FROZEN_SHA256
        v3_sha = bitget_v3_converter_sha256(
            scripts_dir=scripts_dir,
            collector_qa_convert_path=qa_conv_path if qa_conv_path.is_file() else None,
        )
        rs_sha = sha256_file(scripts_dir / "tokyo_l2_research_stages.py")

        adm_manifest = json.loads(_resolve_repo_file(admission_manifest_path).read_text(encoding="utf-8"))
        with _resolve_repo_file(gap_csv_path).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        with _resolve_repo_file(bbo_l2_div_csv_path).open("r", encoding="utf-8", newline="") as fh:
            bbo_l2_div_rows = list(csv.DictReader(fh))

        remote_cache, remote_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache failed to initialize")

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        day_start_sec = day_start_s(date_utc)
        day_start_ns = day_start_sec * ub.NS
        day_end_ns = day_start_ns + ub.DAY_NS
        trade_start_ns = day_start_ns + 600 * ub.NS
        trade_stop_ns = day_end_ns

        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=date_utc, since_start_s=day_start_sec,
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")

        bin_cands = sorted(
            [c for c in candidates if c["exchange"] == SIGNAL_EXCHANGE and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )
        bg_cands = sorted(
            [c for c in candidates if c["exchange"] == MAKING_EXCHANGE and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )
        byb_cands = sorted(
            [c for c in candidates if c["exchange"] == "bybit_linear" and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )
        if len(bin_cands) != WINDOWS_PER_DAY_15M or len(bg_cands) != WINDOWS_PER_DAY_15M:
            raise RuntimeError(f"Incomplete partitions: bin={len(bin_cands)}, bitget={len(bg_cands)}")

        scratch.mkdir(parents=True, exist_ok=True)
        meta_root = scratch / "meta_root"
        ex_meta_list = (SIGNAL_EXCHANGE, MAKING_EXCHANGE, "bybit_linear") if run_bybit_compat_check else (SIGNAL_EXCHANGE, MAKING_EXCHANGE)
        fetch_meta(ub.REMOTE, date_utc, ex_meta_list, meta_root)
        meta_dir = meta_root / "meta"

        live_bg = load_live_contract_from_meta(
            ub.REMOTE, meta_dir, MAKING_EXCHANGE, "BTCUSDT", day_start_ns,
            quote_tick_mult=1, hbt_tick_size_override=None,
        )
        bg_spec = live_bg["contract"]
        bg_spec_sha = contract_spec_digest(bg_spec)

        # Dual-version cache key verification (§2): Binance original frozen vs Bitget independent v3!
        bin_src_sha = source_partitions_digest(bin_cands)
        bg_src_sha = source_partitions_digest(bg_cands)
        bin_key = compute_exchange_cache_key(
            exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
            source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
            contract_spec_sha256="", tier="formal",
        )
        bg_key = compute_exchange_cache_key(
            exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
            source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
            contract_spec_sha256=bg_spec_sha, tier="formal",
        )
        if bin_key != EXPECTED_BINANCE_20261128_KEY:
            raise RuntimeError(f"Binance signal cache key mismatch: {bin_key} != {EXPECTED_BINANCE_20261128_KEY}")
        if bg_key != str(adm_manifest["cache_key"]):
            raise RuntimeError(f"Bitget maker cache key mismatch: {bg_key} != {adm_manifest['cache_key']}")

        bin_dir = scratch / f"v2_signal_{bin_key}"
        bg_dir = scratch / f"v2_maker_{bg_key}"
        ok_b, r_b, bin_man, bin_rstats = remote_cache.try_fetch_verified_exchange_cache(
            bin_dir,
            exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
            source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
            contract_spec_sha256="", tier="formal",
        )
        if not ok_b or bin_man is None:
            raise RuntimeError(f"STRICT CACHE-ONLY MISS for Binance signal_bbo: {r_b}")

        ok_m, r_m, bg_man, bg_rstats = remote_cache.try_fetch_verified_exchange_cache(
            bg_dir,
            exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
            source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
            contract_spec_sha256=bg_spec_sha, tier="formal",
        )
        if not ok_m or bg_man is None:
            raise RuntimeError(f"STRICT CACHE-ONLY MISS for Bitget maker_market: {r_m}")

        # §10.4 Admission gate checks: formal batch MUST reject, pilot entrypoint MUST succeed
        ok_formal_rej, r_formal_rej = verify_bitget_cache_admission(bg_man, allow_pilot_candidate=False)
        if ok_formal_rej:
            raise RuntimeError("Formal batch guard MUST reject unapproved Bitget pilot candidate!")
        ok_pilot_auth, r_pilot_auth = verify_bitget_cache_admission(
            bg_man,
            allow_pilot_candidate=True,
            admission_manifest=adm_manifest,
            entrypoint_name=ENTRYPOINT_ID,
        )
        if not ok_pilot_auth:
            raise RuntimeError(f"Bitget pilot admission check failed: {r_pilot_auth}")
        print("DUAL_VERSION_CACHE_AND_ADMISSION_VERIFIED", bin_key, bg_key, flush=True)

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

        # Build Class A strictly causal execution isolation windows (§4, §10.1, §10.2)
        timeout_ns = int(books50_silent_timeout_ms) * MS
        stale_ns = int(stale_lag_ms) * MS
        fresh_ns = int(fresh_lag_ms) * MS
        causal_events = build_causal_events_from_bitget_cache(
            stream_report=bg_stream_report,
            edges_local_ts_ns=edges_local_ts_ns,
            l1_local_ts_ns=arrays["maker_l1_local_ns"],
            l1_exch_ts_ns=arrays["maker_l1_exch_ns"],
            binance_audit_gap_rows=audit_gap_rows,
            date_utc=date_utc,
        )
        class_a_tuples, class_a_records, isolator_obj = replay_causal_event_stream(
            causal_events,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            books50_silent_timeout_ns=timeout_ns,
            stale_lag_ns=stale_ns,
            fresh_lag_ns=fresh_ns,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
            order_entry_latency_ns=1 * MS,
        )
        # Real-stream prefix invariance verification across boundaries of every Class A window + hourly cutoffs (§10.1)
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
        prefix_check = verify_causal_prefix_invariance(
            causal_events,
            real_cutoffs,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            books50_silent_timeout_ns=timeout_ns,
            stale_lag_ns=stale_ns,
            fresh_lag_ns=fresh_ns,
            unplanned_recovery_ns=1_000 * MS,
            planned_recovery_ns=500 * MS,
        )
        print("REAL_STREAM_PREFIX_INVARIANCE_OK", json.dumps(prefix_check), flush=True)

        # Build Class B ex-post evaluation validity union windows (§4, §10.1)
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

        isolation_coverage = {
            "parameters": {
                "books50_silent_timeout_ms": int(books50_silent_timeout_ms),
                "stale_lag_ms": int(stale_lag_ms),
                "fresh_lag_ms": int(fresh_lag_ms),
                "unplanned_recovery_ms": 1000,
                "planned_recovery_ms": 500,
            },
            "prefix_invariance_real_stream": prefix_check,
            "class_a_causal_execution": {
                **compute_union_coverage_stats(
                    class_a_tuples, day_start_ns=day_start_ns, day_end_ns=day_end_ns,
                    session_start_ns=trade_start_ns, session_end_ns=trade_stop_ns,
                ),
                "diagnostic_books1_only_silences": isolator_obj.diagnostic_books1_only_silences,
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
        print(
            "ISOLATION_AB_READY",
            f"class_a={len(class_a_tuples)} ({isolation_coverage['class_a_causal_execution']['union_isolated_s_session']}s)",
            f"class_b={len(class_b_tuples)} ({isolation_coverage['class_b_expost_evaluation']['all_channels_union']['union_isolated_s_session']}s)",
            flush=True,
        )

        # Compute ROI & run official Bitget single-day replay (glft & risk_side_pause ONLY)
        merged_sr = {
            **bg_stream_report,
            "gaps": {**(bin_stream_report.get("gaps") or {}), **(bg_stream_report.get("gaps") or {})},
            "switches": {**(bin_stream_report.get("switches") or {}), **(bg_stream_report.get("switches") or {})},
        }
        anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
            arts["follower_l2_hbt"], merged_sr, [], SIGNAL_EXCHANGE, MAKING_EXCHANGE, day_start_ns, day_end_ns,
        )
        models = ["glft", "risk_side_pause"]
        cfg = _build_frozen_bitget_pilot_config(date_utc, models)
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

        # §10.3 Finite 50-Level Depth Boundary Special Audit on BOTH glft & risk_side_pause
        print("DEPTH_BOUNDARY_AUDIT_START", flush=True)
        scenario = research["effective_parameters"]["scenario"]
        shared_start_ns = int(research["effective_parameters"]["shared_first_eligible_entry_ns"])

        m_loc = np.asarray(arrays["maker_l1_local_ns"], dtype=np.int64)
        m_exc = np.asarray(arrays["maker_l1_exch_ns"], dtype=np.int64)
        m_mid = np.asarray(arrays["maker_l1_mid"], dtype=np.float64)
        exch_ahead = m_exc > m_loc
        book_locals = np.ascontiguousarray(m_loc[~exch_ahead] if exch_ahead.any() else m_loc, dtype=np.int64)
        book_exchanges = np.ascontiguousarray(m_exc[~exch_ahead] if exch_ahead.any() else m_exc, dtype=np.int64)
        bin_loc = np.ascontiguousarray(arrays["bbo_local_ns"], dtype=np.int64)
        bin_mid = np.ascontiguousarray(arrays["bbo_mid"], dtype=np.float64)
        bin_ts_d, bin_mid_d = dedup_last_by_ts(bin_loc, bin_mid)
        mak_ts_d, mak_mid_d = dedup_last_by_ts(m_loc, m_mid)
        grid_stop_ns = min(trade_stop_ns, int(min(bin_ts_d[-1], mak_ts_d[-1])) + 1)
        grid, basis, sigma, _ = exact_moments_5s(bin_ts_d, bin_mid_d, mak_ts_d, mak_mid_d, trade_start_ns, grid_stop_ns)

        from hftbacktest import BacktestAsset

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

        depth_boundary_audit: dict[str, Any] = {}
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
            )
            depth_boundary_audit[mname] = db
            print(
                "DEPTH_BOUNDARY_AUDIT_MODEL_DONE", mname,
                f"parity={db['mirror_parity_verified']}",
                f"touch50={db['boundary_touch_50th']['submit_touch_50th_total']}",
                f"outside50={db['orders_outside_visible_50']['submit_outside_50_total']}",
                f"exit_rest={db['level_exit_and_reentry_while_resting']['level_exit_while_resting_total']}",
                f"fills_aff={db['fills_affected_by_boundary']['fills_any_boundary_flag_count']}",
                f"min_margin_b={db['quote_margin_to_50th_level_ticks']['min_bid_margin_ticks']}",
                f"min_margin_a={db['quote_margin_to_50th_level_ticks']['min_ask_margin_ticks']}",
                flush=True,
            )
        _write_json(out_dir / f"bitget_pilot_depth_boundary_audit_{date_utc.replace('-', '')}.json", depth_boundary_audit)

        # Optional Bybit 2026-11-28 default-param backward-compatibility proof (§10.1)
        bybit_compat = None
        if run_bybit_compat_check:
            print("BYBIT_COMPAT_CHECK_START", flush=True)
            bybit_compat = _run_bybit_default_param_compat_check(
                date_utc=date_utc,
                remote_cache=remote_cache,
                frozen_sha=frozen_sha,
                bin_dir=bin_dir,
                bin_man=bin_man,
                bin_cands=bin_cands,
                bybit_cands=byb_cands,
                meta_dir=meta_dir,
                audit_gap_rows=audit_gap_rows,
                bybit_ref_csv=_resolve_repo_file(bybit_ref_csv_path),
                scratch=scratch,
            )
            print("BYBIT_COMPAT_CHECK_DONE", f"all_exact={bybit_compat['all_exact_match']}", flush=True)
            if not bybit_compat["all_exact_match"]:
                raise RuntimeError(f"Bybit default-param backward compatibility failed: {bybit_compat}")

        summary = {
            "schema": "bitget_pilot_replay_v3_day_summary",
            "evaluation_protocol": "audited_scheme_b_v2",
            "status": "complete",
            "date_utc": date_utc,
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
                "admission_manifest_state": adm_manifest["admission_state"],
                "formal_batch_rejection_verified": (not ok_formal_rej),
                "formal_batch_rejection_reason": r_formal_rej,
                "pilot_entrypoint_authorization_verified": ok_pilot_auth,
                "index_run_id": index_run_id,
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
            "isolation_ab": isolation_coverage,
            "depth_boundary_audit_50lvl": depth_boundary_audit,
            "bybit_default_param_compat_check": bybit_compat,
            "anomalies": anom_diag,
            "research": research,
        }
        _write_json(out_dir / f"bitget_pilot_replay_{date_utc.replace('-', '')}_summary.json", summary)
        print(
            "BITGET_PILOT_REPLAY_COMPLETE",
            f"elapsed_s={summary['elapsed_s']}",
            f"rss_mb={summary['peak_rss_mb']}",
            f"shadow_5d={research['empirical_v2']['shadow_full_5d_parity']['parity_verified']}",
            f"bybit_compat={bybit_compat['all_exact_match'] if bybit_compat else None}",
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
    ap.add_argument("--date", default=ALLOWED_PILOT_DATE)
    ap.add_argument("--admission-manifest", default="reports/cross_exchange_6_2/bitget_pilot/bitget_pilot_cache_admission_manifest.json")
    ap.add_argument("--gap-csv", default="reports/data_audit_20261123_20261129/connection_gap_intervals.csv")
    ap.add_argument("--bbo-l2-div-csv", default="reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv")
    ap.add_argument("--bybit-ref-csv", default="reports/bybit_empirical_v2/btc_7day/btc_core_model_days_28.csv")
    ap.add_argument("--books50-silent-timeout-ms", type=int, default=1500)
    ap.add_argument("--stale-lag-ms", type=int, default=1000)
    ap.add_argument("--fresh-lag-ms", type=int, default=100)
    ap.add_argument("--skip-bybit-compat-check", action="store_true")
    args = ap.parse_args(argv)
    run_bitget_pilot_replay(
        date_utc=args.date,
        admission_manifest_path=args.admission_manifest,
        gap_csv_path=args.gap_csv,
        bbo_l2_div_csv_path=args.bbo_l2_div_csv,
        bybit_ref_csv_path=args.bybit_ref_csv,
        books50_silent_timeout_ms=args.books50_silent_timeout_ms,
        stale_lag_ms=args.stale_lag_ms,
        fresh_lag_ms=args.fresh_lag_ms,
        run_bybit_compat_check=(not args.skip_bybit_compat_check),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
