#!/usr/bin/env python3
"""Section 6.6 Formal Parameter Robustness Batch Runner (Strict Cache-Only).

Reuses verified Binance + Bybit BTC v2 caches ONCE per day in memory and executes
pre-registered Section 6.6 scenarios (Group A: G1, G2, T1, T2; Group B: P0-W, S1,
S2, C1, C2) for models (`glft`, `risk_side_pause`) with full Audited Scheme B v2
analytics, Window-Group shared-start & locked-stop alignment, and live zero-
contamination parity checks (`T1/T2 glft == P0 glft`, `S1/S2 glft == P0-W glft`).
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

NS = 1_000_000_000
STEP_NS = 100_000_000
DEFAULT_NEW_SCENARIOS = ("G1", "G2", "T1", "T2", "P0-W", "S1", "S2", "C1", "C2")
GROUP_B_SCENARIOS = frozenset({"P0-W", "S1", "S2", "C1", "C2"})


def _build_scenario_config(
    date_utc: str,
    cross_day_seed_sha256: str | None,
    scen: dict[str, Any],
) -> dict[str, Any]:
    cfg = beb.build_frozen_bybit_config(
        "BTC", date_utc, cross_day_seed_sha256, models=["glft", "risk_side_pause"]
    )
    strat = cfg["strategy"]
    strat["allow_parameter_robustness_override"] = True
    strat["risk_aversion_per_usdt"] = float(scen["economic_gamma_per_usdt"])
    strat["sigma_threshold"] = float(scen["sigma_threshold"])
    strat["signal_window_seconds"] = int(scen["signal_window_seconds"])
    strat["glft_window_seconds"] = int(scen["glft_window_seconds"])
    return cfg


def _compute_group_b_day_alignment(
    *,
    date_utc: str,
    hbt_path: Path,
    bbo_local_ns: Any,
    bbo_mid: Any,
    maker_l1_local_ns: Any,
    maker_l1_exch_ns: Any,
    maker_l1_mid: Any,
    contract_spec: dict[str, Any],
    day_start_ns: int,
    day_end_ns: int,
    roi_low: float,
    roi_high: float,
    iso_tuples: list[tuple[int, int]],
    p0_pretrade_mid_m0: float,
) -> dict[str, Any]:
    """Causally determine shared_window_start_ns (>= day_start + 900s) and locked P0 stop_at_ns."""
    import numpy as np
    from hftbacktest import BacktestAsset, ROIVectorMarketDepthBacktest
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s
    from tokyo_l2_exchange_adapters import normalize_contract_spec
    from tokyo_l2_research_stages import compute_strategy_scenario, dedup_last_by_ts

    spec = normalize_contract_spec(contract_spec)
    scenario_p0 = compute_strategy_scenario(
        p0_pretrade_mid_m0, spec, target_notional_usdt=80.0, risk_aversion_per_usdt=50.0,
        inventory_multiple=20, maker_fee_rate=0.0002, taker_fee_rate=0.0005,
    )
    b_ts = np.ascontiguousarray(bbo_local_ns, dtype=np.int64)
    b_mid = np.ascontiguousarray(bbo_mid, dtype=np.float64)
    m_loc = np.ascontiguousarray(maker_l1_local_ns, dtype=np.int64)
    m_exc = np.ascontiguousarray(maker_l1_exch_ns, dtype=np.int64)
    m_mid = np.ascontiguousarray(maker_l1_mid, dtype=np.float64)
    keep_clk = ~(m_exc > m_loc)
    book_locals = np.ascontiguousarray(m_loc[keep_clk], dtype=np.int64)
    book_exchanges = np.ascontiguousarray(m_exc[keep_clk], dtype=np.int64)
    bin_ts_d, bin_mid_d = dedup_last_by_ts(b_ts, b_mid)
    mak_ts_d, mak_mid_d = dedup_last_by_ts(m_loc, m_mid)

    # 1. First valid basis timestamp for each signal window {300, 600, 900}s
    grid_stop_ns = min(int(day_end_ns), int(min(bin_ts_d[-1], mak_ts_d[-1])) + 1)
    first_valid_basis_by_sig_w: dict[str, int] = {}
    basis_600 = None
    for sw in (300, 600, 900):
        g, b, s, _ = exact_moments_5s(
            bin_ts_d, bin_mid_d, mak_ts_d, mak_mid_d,
            int(day_start_ns) + sw * NS, grid_stop_ns, window_seconds=sw,
        )
        valid_mask = np.isfinite(b) & np.isfinite(s) & (s > 0.0)
        valid_idx = np.flatnonzero(valid_mask)
        if not len(valid_idx):
            raise RuntimeError(f"{date_utc}: no valid basis for signal_window={sw}s")
        first_valid_basis_by_sig_w[str(sw)] = int(g[int(valid_idx[0])])
        if sw == 600:
            basis_600 = (g, b, s)
    assert basis_600 is not None

    # 2. Feed-only witness (cap=0) for each GLFT window {300, 600, 900}s
    margin = max(1000.0 * scenario_p0["tick"], 0.02 * (roi_low + roi_high) / 2.0)

    def make_asset():
        return (
            BacktestAsset()
            .data([str(hbt_path)])
            .linear_asset(scenario_p0["ctval"])
            .constant_order_latency(1_000_000, 1_000_000)
            .power_prob_queue_model(2.0)
            .no_partial_fill_exchange()
            .trading_value_fee_model(scenario_p0["maker_fee_rate"], scenario_p0["taker_fee_rate"])
            .tick_size(scenario_p0["tick"])
            .lot_size(scenario_p0["lot"])
            .roi_lb(max(scenario_p0["tick"], roi_low - margin))
            .roi_ub(roi_high + margin)
            .last_trades_capacity(20_000)
        )

    iso_iv_arr = np.asarray(iso_tuples, dtype=np.int64).reshape(-1, 2) if iso_tuples else None
    first_fit_by_glft_w: dict[str, int] = {}
    t0_ns: int | None = None
    for gw in (300, 600, 900):
        ts_w = gw * 10
        w_stop = min(int(day_end_ns), int(day_start_ns) + max(1800, gw + 1200) * NS)
        found_fit = None
        for stop_try in (w_stop, int(day_end_ns)):
            eng = ROIVectorMarketDepthBacktest([make_asset()])
            try:
                pdiag = np.zeros(12, dtype=np.float64)
                eng_steps = int(math.ceil((stop_try - int(day_start_ns)) / STEP_NS)) - ts_w + 20
                raw_p = run_core_glft(
                    eng, b_ts, b_mid, eng_steps,
                    0.0, basis_600[0], basis_600[1], basis_600[2], 0,
                    scenario_p0["gamma_code"], scenario_p0["tick"], scenario_p0["ctval"],
                    scenario_p0["qty"], 0.0, None, stop_try,
                    min_requote_ns=0, fit_mode="physical_1tick_poisson",
                    wait_book_after_fill=True, post_only_clamp_mode="unified",
                    cap_depth_at_visible_levels=False, forced_start_ns=0,
                    gate_book_local_ns=book_locals, gate_book_exchange_ns=book_exchanges,
                    depth_is_20_level_snapshot=False, diagnostics=pdiag,
                    quote_tick_mult=int(scenario_p0["quote_tick_mult"]),
                    cross_timestamp_tie_mode="microsecond",
                    isolation_intervals_ns=iso_iv_arr,
                    sigma_threshold=1.645, train_steps=ts_w,
                )
                if pdiag[5] == 1 and pdiag[3] >= 0:
                    t0_cur = int(raw_p[-3])
                    if t0_ns is None:
                        t0_ns = t0_cur
                    elif t0_ns != t0_cur:
                        raise RuntimeError(f"{date_utc}: inconsistent t0 across witnesses: {t0_ns} vs {t0_cur}")
                    found_fit = t0_cur + int(pdiag[3])
                    break
            finally:
                eng.close()
        if found_fit is None:
            raise RuntimeError(f"{date_utc}: witness failed for glft_window={gw}s")
        first_fit_by_glft_w[str(gw)] = int(found_fit)

    assert t0_ns is not None
    strict_900s_ns = int(day_start_ns) + 900 * NS
    # Earliest 100ms step where C2 (train_steps=9000) has sample_count > 9000
    c2_first_live_step_ns = int(t0_ns) + (9000 + 1) * STEP_NS
    shared_window_start_ns = max(
        strict_900s_ns,
        c2_first_live_step_ns,
        max(first_fit_by_glft_w.values()),
        max(first_valid_basis_by_sig_w.values()) + 1,
    )
    # Lock stop_at_ns identically to P0's effective t_stop on this day
    p0_stop_ns = min(int(t0_ns) + (6000 + 1430 * 600) * STEP_NS, int(day_end_ns))
    return {
        "date_utc": date_utc,
        "engine_t0_ns": int(t0_ns),
        "day_start_ns": int(day_start_ns),
        "day_end_ns": int(day_end_ns),
        "strict_900s_ns": int(strict_900s_ns),
        "c2_first_live_step_ns": int(c2_first_live_step_ns),
        "p0_pretrade_mid_m0": float(p0_pretrade_mid_m0),
        "p0_locked_stop_at_ns": int(p0_stop_ns),
        "witness_first_fit_by_glft_window_s": first_fit_by_glft_w,
        "first_valid_basis_by_signal_window_s": first_valid_basis_by_sig_w,
        "shared_window_start_ns": int(shared_window_start_ns),
        "shared_start_minus_strict_900s_ms": round((shared_window_start_ns - strict_900s_ns) / 1e6, 6),
    }


def _strip_heavy_traces(research: dict[str, Any]) -> dict[str, Any]:
    """Keep all summary tables, 8h Markout, toxicity, shared/unique, and health; drop per-5s trace."""
    out = dict(research)
    if "models" in out and isinstance(out["models"], dict):
        new_m = {}
        for k, v in out["models"].items():
            mv = dict(v)
            mv.pop("calibration_trace", None)
            new_m[k] = mv
        out["models"] = new_m
    if "empirical_v2" in out and isinstance(out["empirical_v2"], dict):
        ev2 = dict(out["empirical_v2"])
        if isinstance(ev2.get("glft_calibration_trajectory"), dict):
            ct = dict(ev2["glft_calibration_trajectory"])
            ct.pop("sampled_1m", None)
            ev2["glft_calibration_trajectory"] = ct
        # Drop legacy comparison block to keep JSON lean while retaining full audited_eval_v2
        ev2.pop("legacy_eval_comparison", None)
        out["empirical_v2"] = ev2
    return out


def _check_glft_parity_vs_p0(research: dict[str, Any], p0_glft_ref: dict[str, Any]) -> dict[str, Any]:
    s5a = {r["model"]: r for r in research["stage5a"]["table"]}["glft"]
    mobj = research["models"]["glft"]
    diffs: dict[str, Any] = {}
    for k_act, k_ref in (
        ("fills", "fills"), ("buy_fills", "buy_fills"), ("sell_fills", "sell_fills"),
        ("submits", "submits"), ("cancels", "cancels"), ("max_order_ops_per_s", "max_ops_per_s"),
    ):
        a, e = int(s5a[k_act]), int(str(p0_glft_ref[k_ref]).strip())
        if a != e:
            diffs[k_ref] = {"actual": a, "p0_ref": e, "diff": a - e}
    for k_act, k_ref, tol in (
        ("turnover_usdt", "turnover_usdt", 1e-4),
        ("gross_marked_pnl_usdt", "gross_pnl_usdt", 1e-5),
        ("rms_inventory_contracts", "rms_inventory_contracts", 1e-7),
        ("end_position_contracts", "end_position_contracts", 1e-9),
    ):
        a, e = float(s5a[k_act]), float(p0_glft_ref[k_ref])
        if not math.isclose(a, e, rel_tol=0.0, abs_tol=tol):
            diffs[k_ref] = {"actual": a, "p0_ref": e, "diff": a - e}
    return {
        "compared_to": "P0_archived_glft",
        "passed": len(diffs) == 0,
        "fills": int(s5a["fills"]),
        "gross_pnl_usdt": float(s5a["gross_marked_pnl_usdt"]),
        "end_time_ns": int(mobj["end_time_ns"]),
        "diffs": diffs,
    }


def _check_glft_parity_vs_p0w(research: dict[str, Any], p0w_research: dict[str, Any]) -> dict[str, Any]:
    s_cur = {r["model"]: r for r in research["stage5a"]["table"]}["glft"]
    s_ref = {r["model"]: r for r in p0w_research["stage5a"]["table"]}["glft"]
    m_cur = research["models"]["glft"]
    m_ref = p0w_research["models"]["glft"]
    diffs: dict[str, Any] = {}
    for k in ("fills", "buy_fills", "sell_fills", "submits", "cancels", "max_order_ops_per_s"):
        if int(s_cur[k]) != int(s_ref[k]):
            diffs[k] = {"actual": int(s_cur[k]), "p0w": int(s_ref[k])}
    for k in ("decisions", "effective_trading_start_ns", "end_time_ns"):
        if int(m_cur[k]) != int(m_ref[k]):
            diffs[k] = {"actual": int(m_cur[k]), "p0w": int(m_ref[k])}
    if int(m_cur["trading"]["active_inventory_samples"]) != int(m_ref["trading"]["active_inventory_samples"]):
        diffs["active_inventory_samples"] = {
            "actual": int(m_cur["trading"]["active_inventory_samples"]),
            "p0w": int(m_ref["trading"]["active_inventory_samples"]),
        }
    for k, tol in (
        ("turnover_usdt", 1e-4),
        ("gross_marked_pnl_usdt", 1e-5),
        ("rms_inventory_contracts", 1e-7),
        ("end_position_contracts", 1e-9),
    ):
        if not math.isclose(float(s_cur[k]), float(s_ref[k]), rel_tol=0.0, abs_tol=tol):
            diffs[k] = {"actual": float(s_cur[k]), "p0w": float(s_ref[k])}
    return {
        "compared_to": "P0-W_glft",
        "passed": len(diffs) == 0,
        "fills": int(s_cur["fills"]),
        "gross_pnl_usdt": float(s_cur["gross_marked_pnl_usdt"]),
        "diffs": diffs,
    }


def main() -> int:
    import csv
    import importlib

    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", nargs="+", required=True)
    ap.add_argument("--scenarios", nargs="+", default=list(DEFAULT_NEW_SCENARIOS))
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--grid-config", default="configs/section6_6_parameter_robustness_grid.json")
    ap.add_argument("--inventory", default="reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv")
    ap.add_argument("--audit-gaps", default="reports/data_audit_20261123_20261129/connection_gap_intervals.csv")
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--p0-ref-7day", default="configs/p0_btc_7day_reference.json")
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args()

    for d in args.dates:
        beb._assert_empirical_date_allowed(d, allow_stage5c_holdout_20261130=False)
        if d < "2026-11-23" or d > "2026-11-29":
            raise ValueError(f"Date {d} outside Section 6.6 authorized range 2026-11-23..2026-11-29")

    t_batch = time.time()
    out_dir = Path(args.out_dir)
    out_scen_dir = out_dir / "scenarios"
    out_scen_dir.mkdir(parents=True, exist_ok=True)

    try:
        if not args.skip_kaggle_setup:
            ub.setup_kaggle_env()
            importlib.invalidate_caches()

        grid_doc = json.loads(beb._resolve_repo_file(args.grid_config).read_text(encoding="utf-8"))
        scen_map = {s["scenario_id"]: s for s in grid_doc["scenarios"]}
        selected_scenarios = []
        for sid in args.scenarios:
            if sid not in scen_map or not scen_map[sid].get("replay_required", False):
                raise ValueError(f"Invalid or non-replay scenario_id: {sid!r}")
            selected_scenarios.append(sid)

        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import build_strategy_isolation_intervals
        from tokyo_l2_research_stages import dedup_last_by_ts, run_models_on_arrays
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

        remote_cache, _ = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=None,
            disable=False,
        )

        inv_map = beb.load_cache_inventory_map(beb._resolve_repo_file(args.inventory))
        with beb._resolve_repo_file(args.audit_gaps).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        p0_ref_7 = json.loads(beb._resolve_repo_file(args.p0_ref_7day).read_text(encoding="utf-8"))

        collector_cfg = json.loads(Path(args.collector_config).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_cache = beb.PerDateMetadataCache(collector_cfg, list(args.dates), ub.SCRATCH / "meta_cache")

        progress: dict[str, Any] = {
            "schema": "section6_6_batch_progress_v1",
            "dates": list(args.dates),
            "scenarios": selected_scenarios,
            "converter_sha256": conv_sha,
            "completed": [],
            "failed": [],
            "day_alignments": {},
            "group_b_window_checks": {},
            "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }

        has_group_b = any(sid in GROUP_B_SCENARIOS for sid in selected_scenarios)

        for date_utc in args.dates:
            day_scratch = ub.SCRATCH / f"sec66_{date_utc}_BTC"
            day_scratch.mkdir(parents=True, exist_ok=True)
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
                base_cfg = beb.build_frozen_bybit_config(
                    "BTC", date_utc, prep["cache"]["cross_day_seed_sha256"], models=["glft", "risk_side_pause"]
                )
                anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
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
                    unplanned_recovery_ns=int(base_cfg["isolation"]["unplanned_recovery_ns"]),
                    planned_recovery_ns=int(base_cfg["isolation"]["planned_recovery_ns"]),
                    include_planned_depth_clears=bool(base_cfg["isolation"]["include_planned_depth_clears"]),
                )
                arrays = ub._load_converted_arrays(prep["artifacts"])
                with np.load(prep["artifacts"]["follower_l1_bbo"], allow_pickle=False) as zl:
                    maker_l1_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
                    maker_l1_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
                    maker_l1_bid_qty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
                    maker_l1_ask_qty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

                # Verify P0 600s pretrade mid m0 exactly matches archived sizing table
                mak_ts_d, mak_mid_d = dedup_last_by_ts(arrays["maker_l1_local_ns"], arrays["maker_l1_mid"])
                p0_m0 = float(np.median(mak_mid_d[mak_ts_d < int(prep["day_start_ns"]) + 600 * NS]))
                ref_m0 = float(p0_ref_7["sizing_by_date"][date_utc]["pretrade_mid_usdt"])
                if not math.isclose(p0_m0, ref_m0, rel_tol=0.0, abs_tol=1e-6):
                    raise RuntimeError(f"{date_utc}: recomputed 600s m0 {p0_m0} != P0 ref {ref_m0}")

                day_align: dict[str, Any] | None = None
                if has_group_b:
                    t_al = time.time()
                    day_align = _compute_group_b_day_alignment(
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
                        iso_tuples=iso_tuples,
                        p0_pretrade_mid_m0=p0_m0,
                    )
                    day_align["alignment_elapsed_s"] = round(time.time() - t_al, 2)
                    progress["day_alignments"][date_utc] = day_align
                    print(
                        "GROUP_B_ALIGNED", date_utc,
                        f"shared_start_ns={day_align['shared_window_start_ns']}",
                        f"offset_ms={day_align['shared_start_minus_strict_900s_ms']}",
                        f"stop_ns={day_align['p0_locked_stop_at_ns']}",
                        flush=True,
                    )

                p0w_research: dict[str, Any] | None = None
                gb_starts: dict[str, int] = {}
                gb_ends: dict[str, int] = {}
                gb_samples: dict[str, int] = {}

                for sid in selected_scenarios:
                    scen = scen_map[sid]
                    is_gb = sid in GROUP_B_SCENARIOS
                    t_sc = time.time()
                    print("SCENARIO_START", date_utc, sid, flush=True)
                    sc_cfg = _build_scenario_config(date_utc, prep["cache"]["cross_day_seed_sha256"], scen)
                    research = run_models_on_arrays(
                        config=sc_cfg,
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
                        forced_start_ns_override=(day_align["shared_window_start_ns"] if is_gb and day_align else None),
                        stop_at_ns_override=(day_align["p0_locked_stop_at_ns"] if is_gb and day_align else None),
                        pretrade_mid_override=(p0_m0 if is_gb else None),
                        strict_warmup_ns_override=(day_align["strict_900s_ns"] if is_gb and day_align else None),
                    )

                    # Hard engineering gates per scenario-day
                    sc_ep = research["effective_parameters"]["scenario"]
                    if not math.isclose(float(sc_ep["qty"]), 0.001, rel_tol=0.0, abs_tol=1e-12):
                        raise RuntimeError(f"{date_utc} {sid}: order_qty drifted to {sc_ep['qty']}")
                    if not math.isclose(float(sc_ep["position_cap"]), 0.020, rel_tol=0.0, abs_tol=1e-12):
                        raise RuntimeError(f"{date_utc} {sid}: position_cap drifted to {sc_ep['position_cap']}")
                    if not math.isclose(float(sc_ep["gamma_code"]), float(scen["gamma_code"]), rel_tol=0.0, abs_tol=1e-12):
                        raise RuntimeError(f"{date_utc} {sid}: gamma_code {sc_ep['gamma_code']} != {scen['gamma_code']}")

                    emp = research["empirical_v2"]
                    shadow_ok = bool(emp["shadow_full_5d_parity"]["parity_verified"])
                    w_gate = bool(emp["audited_eval_v2"]["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"])
                    if not shadow_ok:
                        raise RuntimeError(f"{date_utc} {sid}: shadow 5D parity failed!")
                    if not w_gate:
                        raise RuntimeError(f"{date_utc} {sid}: strict warmup gate failed!")

                    # Zero-contamination GLFT cross-checks
                    glft_parity_check: dict[str, Any] | None = None
                    if sid in ("T1", "T2"):
                        glft_parity_check = _check_glft_parity_vs_p0(research, p0_ref_7["core_glft_by_date"][date_utc])
                        if not glft_parity_check["passed"]:
                            raise RuntimeError(
                                f"{date_utc} {sid}: GLFT zero-contamination check vs P0 FAILED: {glft_parity_check['diffs']}"
                            )
                    elif sid == "P0-W":
                        p0w_research = research
                    elif sid in ("S1", "S2") and p0w_research is not None:
                        glft_parity_check = _check_glft_parity_vs_p0w(research, p0w_research)
                        if not glft_parity_check["passed"]:
                            raise RuntimeError(
                                f"{date_utc} {sid}: GLFT zero-contamination check vs P0-W FAILED: {glft_parity_check['diffs']}"
                            )

                    if is_gb:
                        gm = research["models"]["glft"]
                        rm = research["models"]["risk_side_pause"]
                        if int(gm["effective_trading_start_ns"]) != int(rm["effective_trading_start_ns"]):
                            raise RuntimeError(f"{date_utc} {sid}: glft/rsp start mismatch")
                        if int(gm["end_time_ns"]) != int(rm["end_time_ns"]):
                            raise RuntimeError(f"{date_utc} {sid}: glft/rsp end mismatch")
                        gb_starts[sid] = int(gm["effective_trading_start_ns"])
                        gb_ends[sid] = int(gm["end_time_ns"])
                        gb_samples[sid] = int(gm["trading"]["active_inventory_samples"])

                    sc_elapsed = round(time.time() - t_sc, 2)
                    out_payload = {
                        "schema": "section6_6_scenario_day_v1",
                        "status": "complete",
                        "date_utc": date_utc,
                        "symbol": "BTC",
                        "scenario_id": sid,
                        "scenario_spec": scen,
                        "elapsed_s": sc_elapsed,
                        "peak_rss_mb": ub.peak_rss_mb(),
                        "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                        "cache": prep["cache"],
                        "day_alignment": day_align if is_gb else None,
                        "glft_zero_contamination_check": glft_parity_check,
                        "research": _strip_heavy_traces(research),
                    }
                    fname = f"{date_utc}_{sid}_summary.json"
                    beb._write_json(out_scen_dir / fname, out_payload)

                    s5_map = {r["model"]: r for r in research["stage5a"]["table"]}
                    progress["completed"].append({
                        "date_utc": date_utc,
                        "scenario_id": sid,
                        "elapsed_s": sc_elapsed,
                        "glft_fills": int(s5_map["glft"]["fills"]),
                        "glft_gross": round(float(s5_map["glft"]["gross_marked_pnl_usdt"]), 6),
                        "rsp_fills": int(s5_map["risk_side_pause"]["fills"]),
                        "rsp_gross": round(float(s5_map["risk_side_pause"]["gross_marked_pnl_usdt"]), 6),
                        "delta_gross": round(
                            float(s5_map["risk_side_pause"]["gross_marked_pnl_usdt"])
                            - float(s5_map["glft"]["gross_marked_pnl_usdt"]), 6
                        ),
                        "shadow_5d_ok": shadow_ok,
                        "warmup_gate_ok": w_gate,
                        "glft_zero_contam_ok": glft_parity_check["passed"] if glft_parity_check else None,
                    })
                    beb._write_json(out_dir / "batch_progress.json", progress)
                    print(
                        "SCENARIO_DONE", date_utc, sid,
                        f"glft={s5_map['glft']['gross_marked_pnl_usdt']:.2f}",
                        f"rsp={s5_map['risk_side_pause']['gross_marked_pnl_usdt']:.2f}",
                        f"delta={s5_map['risk_side_pause']['gross_marked_pnl_usdt'] - s5_map['glft']['gross_marked_pnl_usdt']:.2f}",
                        f"elapsed={sc_elapsed}s",
                        flush=True,
                    )

                if len(gb_starts) > 1:
                    if len(set(gb_starts.values())) != 1:
                        raise RuntimeError(f"{date_utc}: Group B effective start mismatch: {gb_starts}")
                    if len(set(gb_ends.values())) != 1:
                        raise RuntimeError(f"{date_utc}: Group B end_time_ns mismatch: {gb_ends}")
                    if len(set(gb_samples.values())) != 1:
                        raise RuntimeError(f"{date_utc}: Group B active_inventory_samples mismatch: {gb_samples}")
                    progress["group_b_window_checks"][date_utc] = {
                        "all_starts_identical": True,
                        "all_ends_identical": True,
                        "all_active_samples_identical": True,
                        "start_ns": next(iter(gb_starts.values())),
                        "end_ns": next(iter(gb_ends.values())),
                        "active_inventory_samples": next(iter(gb_samples.values())),
                    }
                    beb._write_json(out_dir / "batch_progress.json", progress)
            finally:
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()

        progress["total_elapsed_s"] = round(time.time() - t_batch, 2)
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        beb._write_json(out_dir / "batch_progress.json", progress)
        print(
            "SEC66_BATCH_COMPLETE",
            f"completed={len(progress['completed'])}",
            f"elapsed={progress['total_elapsed_s']}s",
            flush=True,
        )
        return 0
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
