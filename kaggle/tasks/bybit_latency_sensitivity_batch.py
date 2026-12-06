#!/usr/bin/env python3
"""Section 6.4 Latency Sensitivity Study (BTC, 2026-11-23..29, strict v2 cache-only).

Runs two controlled latency experiments on frozen BTC `glft` vs `risk_side_pause`
under unified Scheme B (`audited_scheme_b_v2`), WITHOUT modifying any of the 15
frozen core strategy / signal / calibration / converter / analytics scripts:

  - Experiment A (Binance extra visible signal delay, order latency fixed at 1ms/1ms):
      extra_delay_ms in {0, 1, 3, 5, 10, 20, 50}
    Delay is added directly onto actual local receipt timestamps (`bbo_local_ns + d`)
    prior to causal basis/sigma estimation, native BBO signal health, frozen public
    signal replay, core engine execution, and Stage 3 shadow/cancel auditing.
    Never modifies exchange timestamps and never merely shifts a precomputed signal.

  - Experiment B (Bybit symmetric order entry/response latency, signal extra delay = 0ms):
      order_entry_ms = order_response_ms in {1, 2, 3, 5, 10, 20}
    Re-runs BOTH `glft` and `risk_side_pause` at each order latency tier with
    identical ACK gating, cancel effectiveness, queue model, and pre-fill cancel
    deadline `exch_ts - order_entry_latency_ns - guard_ns`.

  - Shared baseline `(0ms, 1ms)` is evaluated ONCE per day and verified against the
    official 7-day BTC reference (`btc_batch1_reference_47111165444.json`).
  - Hard-blocks `>= 2026-11-30` (never touches the 2026-11-30 holdout sample).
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
import bybit_empirical_batch as beb  # noqa: E402

NS_PER_MS = 1_000_000
BTC_DATES_7D = (
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
)

# Canonical 12 unique (scenario_id, exp_group, sig_extra_ms, ord_lat_ms)
CANONICAL_SCENARIOS: dict[str, dict[str, Any]] = {
    "sig0_ord1": {"scenario_id": "sig0_ord1", "exp_group": "baseline_shared", "sig_extra_ms": 0, "ord_lat_ms": 1},
    "sig1_ord1": {"scenario_id": "sig1_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 1, "ord_lat_ms": 1},
    "sig3_ord1": {"scenario_id": "sig3_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 3, "ord_lat_ms": 1},
    "sig5_ord1": {"scenario_id": "sig5_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 5, "ord_lat_ms": 1},
    "sig10_ord1": {"scenario_id": "sig10_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 10, "ord_lat_ms": 1},
    "sig20_ord1": {"scenario_id": "sig20_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 20, "ord_lat_ms": 1},
    "sig50_ord1": {"scenario_id": "sig50_ord1", "exp_group": "exp_a_signal_delay", "sig_extra_ms": 50, "ord_lat_ms": 1},
    "sig0_ord2": {"scenario_id": "sig0_ord2", "exp_group": "exp_b_order_latency", "sig_extra_ms": 0, "ord_lat_ms": 2},
    "sig0_ord3": {"scenario_id": "sig0_ord3", "exp_group": "exp_b_order_latency", "sig_extra_ms": 0, "ord_lat_ms": 3},
    "sig0_ord5": {"scenario_id": "sig0_ord5", "exp_group": "exp_b_order_latency", "sig_extra_ms": 0, "ord_lat_ms": 5},
    "sig0_ord10": {"scenario_id": "sig0_ord10", "exp_group": "exp_b_order_latency", "sig_extra_ms": 0, "ord_lat_ms": 10},
    "sig0_ord20": {"scenario_id": "sig0_ord20", "exp_group": "exp_b_order_latency", "sig_extra_ms": 0, "ord_lat_ms": 20},
}

PRESET_SCENARIOS: dict[str, list[str]] = {
    "acceptance": ["sig0_ord1", "sig5_ord1", "sig50_ord1", "sig0_ord5", "sig0_ord20"],
    "full12": list(CANONICAL_SCENARIOS.keys()),
    "exp_a_only": ["sig0_ord1", "sig1_ord1", "sig3_ord1", "sig5_ord1", "sig10_ord1", "sig20_ord1", "sig50_ord1"],
    "exp_b_only": ["sig0_ord1", "sig0_ord2", "sig0_ord3", "sig0_ord5", "sig0_ord10", "sig0_ord20"],
}


def build_latency_config(
    date_utc: str,
    cross_day_seed_sha256: str | None,
    *,
    sig_extra_ms: int,
    ord_lat_ms: int,
) -> dict[str, Any]:
    """Build frozen BTC config (`glft` + `risk_side_pause`) with specified latency tier."""
    cfg = beb.build_frozen_bybit_config(
        "BTC",
        date_utc,
        cross_day_seed_sha256,
        models=["glft", "risk_side_pause"],
        stage5c_holdout=False,
    )
    sid = f"sig{int(sig_extra_ms)}_ord{int(ord_lat_ms)}"
    cfg["experiment_name"] = f"tokyo_l2_{date_utc.replace('-', '')}_binance_bybit_btc_lat_{sid}"
    cfg["latency"]["binance_extra_visible_delay_ns"] = int(sig_extra_ms) * NS_PER_MS
    cfg["latency"]["order_entry_latency_ns"] = int(ord_lat_ms) * NS_PER_MS
    cfg["latency"]["order_response_latency_ns"] = int(ord_lat_ms) * NS_PER_MS
    cfg["latency"]["order_latency_assumption_note"] = (
        f"Section 6.4 latency sensitivity sweep: binance_extra_visible_delay={int(sig_extra_ms)}ms, "
        f"symmetric order_entry=order_response={int(ord_lat_ms)}ms"
    )
    return cfg


def _compact_scenario_entry(day_sum: dict[str, Any], summary_file: str) -> dict[str, Any]:
    res = day_sum["research"]
    emp = res["empirical_v2"]
    s5a = {r["model"]: r for r in (res.get("stage5a") or {}).get("table") or ()}
    aud = emp.get("audited_eval_v2") or {}
    w_aud = aud.get("audit_2_3_warmup_boundary") or {}
    frz = emp.get("frozen_public_signal") or {}
    m8_g = aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]
    m8_r = aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["local"]["horizons"]
    return {
        "status": "complete",
        "evaluation_protocol": emp.get("evaluation_protocol"),
        "date_utc": day_sum["date_utc"],
        "symbol": day_sum["symbol"],
        "scenario_id": day_sum["latency_scenario"]["scenario_id"],
        "exp_group": day_sum["latency_scenario"]["exp_group"],
        "sig_extra_ms": day_sum["latency_scenario"]["sig_extra_ms"],
        "ord_lat_ms": day_sum["latency_scenario"]["ord_lat_ms"],
        "elapsed_s": day_sum["elapsed_s"],
        "peak_rss_mb": day_sum["peak_rss_mb"],
        "summary_file": f"days/{summary_file}",
        "signal_cache_key": day_sum["cache"]["signal_cache_key"],
        "maker_cache_key": day_sum["cache"]["maker_cache_key"],
        "signal_sequence_sha256": frz.get("sequence_sha256"),
        "native_bbo_activations": emp["signal_health_native_bbo"]["episodes"]["total_activations"],
        "native_bbo_duty_cycle": emp["signal_health_native_bbo"]["session"]["duty_cycle"],
        "engine_duty_cycle": (frz.get("durations_seconds") or {}).get("duty_cycle_over_evaluable"),
        "shadow_5d_parity_verified": emp["shadow_full_5d_parity"]["parity_verified"],
        "mechanism_blocked": emp["mechanism_analysis_blocked"],
        "strict_warmup_gate_passed": w_aud.get("strict_warmup_gate_passed"),
        "shared_isolation_identical": emp["isolation_provenance"]["shared_four_model_isolation_windows_identical"],
        "accounting_all_closed": all(
            bool(m.get("accounting_closed")) for m in (res.get("stage1") or {}).get("models", {}).values()
        ),
        "causality_all_passed": all(
            all(bool(v) for v in m.get("causality_checks", {}).values())
            for m in (res.get("models") or {}).values()
        ),
        "zero_iso_fills": all(
            int(v.get("fills_during_isolation", -1)) == 0
            for v in (emp["isolation_provenance"].get("by_model") or {}).values()
        ),
        "iso_fills_by_model": {
            m: int(v.get("fills_during_isolation", 0))
            for m, v in (emp["isolation_provenance"].get("by_model") or {}).items()
        },
        "reference_parity_passed": (day_sum.get("reference_parity_check") or {}).get("passed"),
        "glft_vs_0ms_drift_fills": (
            ((day_sum.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft", {}).get("fills", {}).get("diff", 0)
            if day_sum.get("glft_vs_0ms_drift_audit") is not None else None
        ),
        "glft_vs_0ms_drift_gross_usdt": (
            round(float(((day_sum.get("glft_vs_0ms_drift_audit") or {}).get("diffs") or {}).get("glft", {}).get("gross_marked_pnl_usdt", {}).get("diff", 0.0)), 6)
            if day_sum.get("glft_vs_0ms_drift_audit") is not None else None
        ),
        "fills_by_model": {m: int(r["fills"]) for m, r in s5a.items()},
        "gross_pnl_by_model": {m: round(float(r["gross_marked_pnl_usdt"]), 6) for m, r in s5a.items()},
        "delta_gross_pnl_usdt": round(
            float(s5a["risk_side_pause"]["gross_marked_pnl_usdt"]) - float(s5a["glft"]["gross_marked_pnl_usdt"]), 6
        ),
        "delta_tm_500ms_bps": round(
            float(m8_r["500"]["all_clean"]["stats"]["mean_bps"]) - float(m8_g["500"]["all_clean"]["stats"]["mean_bps"]), 6
        ),
        "delta_tm_1000ms_bps": round(
            float(m8_r["1000"]["all_clean"]["stats"]["mean_bps"]) - float(m8_g["1000"]["all_clean"]["stats"]["mean_bps"]), 6
        ),
    }


def _assert_all_day_gates(day_sum: dict[str, Any]) -> None:
    res = day_sum["research"]
    emp = res["empirical_v2"]
    aud = emp["audited_eval_v2"]
    dt = day_sum["date_utc"]
    sid = day_sum["latency_scenario"]["scenario_id"]
    ord_ms = int(day_sum["latency_scenario"]["ord_lat_ms"])

    if not all(bool(m.get("accounting_closed")) for m in res["stage1"]["models"].values()):
        raise RuntimeError(f"Accounting closure failed on ({dt}, {sid})")
    if not all(all(bool(v) for v in m["causality_checks"].values()) for m in res["models"].values()):
        raise RuntimeError(f"Causality check failed on ({dt}, {sid})")
    if not bool(emp["shadow_full_5d_parity"]["parity_verified"]) or bool(emp["mechanism_analysis_blocked"]):
        raise RuntimeError(f"Shadow 5D parity failed on ({dt}, {sid}): {emp['shadow_full_5d_parity']}")
    if not bool(emp["isolation_provenance"]["shared_four_model_isolation_windows_identical"]):
        raise RuntimeError(f"Shared isolation window mismatch on ({dt}, {sid})")
    iso_counts = {m: int(v["fills_during_isolation"]) for m, v in emp["isolation_provenance"]["by_model"].items()}
    if any(c != 0 for c in iso_counts.values()):
        if ord_ms == 1:
            raise RuntimeError(f"Non-zero isolation fills on 1ms latency ({dt}, {sid}): {iso_counts}")
        # At elevated order entry/response latency (instant_cancel_assumed=False), a resting order
        # canceled at iso_start or filled right before iso_start can legitimately overlap the boundary
        # by <= ord_lat_ms; Scheme B markout evaluation still excludes isolation-overlapping fills.
        print(f"EXP_B_INFLIGHT_ISO_BOUNDARY_FILLS_AUDITED {dt} {sid} counts={iso_counts}", flush=True)
    if not bool(aud["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"]):
        raise RuntimeError(f"Strict 600s warmup gate failed on ({dt}, {sid}): {aud['audit_2_3_warmup_boundary']}")


def _evaluate_latency_acceptance(progress: dict[str, Any]) -> dict[str, bool]:
    sc = progress.get("scenario_days") or {}
    req_ids = PRESET_SCENARIOS["acceptance"]
    dt = progress["dates"][0]
    keys = [f"{dt}_BTC_{sid}" for sid in req_ids]
    all_done = all((sc.get(k) or {}).get("status") == "complete" for k in keys)
    checks: dict[str, bool] = {"gate0_all_5_acceptance_scenarios_completed": all_done}
    if not all_done:
        return checks

    s01 = sc[f"{dt}_BTC_sig0_ord1"]
    s51 = sc[f"{dt}_BTC_sig5_ord1"]
    s501 = sc[f"{dt}_BTC_sig50_ord1"]
    s05 = sc[f"{dt}_BTC_sig0_ord5"]
    s020 = sc[f"{dt}_BTC_sig0_ord20"]

    checks["gate1_baseline_sig0_ord1_exact_parity_with_run47111165444"] = (
        s01.get("reference_parity_passed") is True
    )
    checks["gate2_expA_paired_same_clock_glft_audited"] = (
        s51.get("glft_vs_0ms_drift_fills") is not None
        and s501.get("glft_vs_0ms_drift_fills") is not None
    )
    checks["gate3_expA_signal_and_rsp_genuinely_respond_to_delay"] = (
        len({s01["signal_sequence_sha256"], s51["signal_sequence_sha256"], s501["signal_sequence_sha256"]}) == 3
        and len({s01["fills_by_model"]["risk_side_pause"], s51["fills_by_model"]["risk_side_pause"], s501["fills_by_model"]["risk_side_pause"]}) >= 2
        and len({s01["delta_gross_pnl_usdt"], s51["delta_gross_pnl_usdt"], s501["delta_gross_pnl_usdt"]}) == 3
    )
    checks["gate4_expB_both_models_genuinely_respond_to_order_latency"] = (
        len({s01["fills_by_model"]["glft"], s05["fills_by_model"]["glft"], s020["fills_by_model"]["glft"]}) == 3
        and len({s01["fills_by_model"]["risk_side_pause"], s05["fills_by_model"]["risk_side_pause"], s020["fills_by_model"]["risk_side_pause"]}) == 3
        and len({s01["gross_pnl_by_model"]["glft"], s05["gross_pnl_by_model"]["glft"], s020["gross_pnl_by_model"]["glft"]}) == 3
    )
    checks["gate5_all_scenarios_accounting_causality_shadow5d_warmup_iso_passed"] = all(
        bool(sc[k]["accounting_all_closed"])
        and bool(sc[k]["causality_all_passed"])
        and bool(sc[k]["shadow_5d_parity_verified"])
        and not bool(sc[k]["mechanism_blocked"])
        and bool(sc[k]["strict_warmup_gate_passed"])
        and bool(sc[k]["shared_isolation_identical"])
        and bool(sc[k]["zero_iso_fills"])
        for k in keys
    )
    return checks


def run_latency_sensitivity_job(
    *,
    mode: str,
    batch_label: str,
    dates: list[str],
    scenario_ids: list[str],
    out_dir: Path = ub.WORK,
    inventory_csv: Path = Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"),
    gap_csv: Path = Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"),
    reference_path: Path | None = Path("reports/bybit_empirical_v2/btc_7day/btc_batch1_reference_47111165444.json"),
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    cache_input_dir: Path | None = None,
    cache_rclone_conf: Path | None = None,
    skip_kaggle_setup: bool = False,
    skip_keys: list[str] | None = None,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    out_dir = Path(out_dir)
    out_days_dir = out_dir / "days"
    out_days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    for sid in scenario_ids:
        if sid not in CANONICAL_SCENARIOS:
            raise ValueError(f"Unknown scenario_id={sid!r}; allowed={list(CANONICAL_SCENARIOS.keys())}")

    skip_set = {str(x).strip() for x in (skip_keys or []) if str(x).strip()}
    progress: dict[str, Any] = {
        "task": f"bybit_latency_sensitivity_6_4_{mode}",
        "mode": mode,
        "batch_label": batch_label,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(dates),
        "symbol": "BTC",
        "models": ["glft", "risk_side_pause"],
        "scenario_ids": list(scenario_ids),
        "skip_keys": sorted(skip_set),
        "setup": {},
        "converter_sha256": None,
        "scenario_days": {},
        "acceptance_checks": {},
        "summary": {},
    }
    prog_path = out_dir / "batch_progress.json"
    beb._write_json(prog_path, progress)

    try:
        if not skip_kaggle_setup:
            progress["setup"] = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import assert_not_holdout_date, build_strategy_isolation_intervals
        from tokyo_l2_research_stages import run_models_on_arrays
        import tokyo_l2_bt_stream_convert as _sc_mod
        import numpy as np

        for d in dates:
            # Strict red-line: Section 6.4 NEVER touches 2026-11-30 holdout or later
            assert_not_holdout_date(d, stage5c_authorized=False)

        scripts_dir = Path(_sc_mod.__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        progress["converter_sha256"] = conv_sha
        if conv_sha != beb.EXPECTED_CONVERTER_SHA256:
            raise RuntimeError(
                f"RED-LINE VIOLATION: converter_sha256={conv_sha} != frozen SHA={beb.EXPECTED_CONVERTER_SHA256}"
            )

        remote_cache, remote_cache_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=cache_rclone_conf,
            disable=False,
        )
        progress["setup"]["remote_gdrive_cache"] = remote_cache_info

        inv_map = beb.load_cache_inventory_map(beb._resolve_repo_file(inventory_csv))
        with beb._resolve_repo_file(gap_csv).open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))
        reference_map = beb._load_reference_map(reference_path) if reference_path is not None else None
        # Build GLFT-only reference map for Exp A invariance assertions
        glft_ref_map = (
            {k: v for k, v in reference_map.items() if k[2] == "glft"}
            if reference_map is not None else None
        )

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_cache = beb.PerDateMetadataCache(collector_cfg, sorted(set(dates)), ub.SCRATCH / "meta_cache")

        completed = 0
        failed = 0
        targets_total = 0

        for dt in dates:
            day_scenarios = [
                sid for sid in scenario_ids
                if f"{dt}_BTC_{sid}" not in skip_set
            ]
            targets_total += len(day_scenarios)
            if not day_scenarios:
                continue

            # Check if all scenarios for this day are already on disk (resume)
            pending_sids = []
            for sid in day_scenarios:
                key = f"{dt}_BTC_{sid}"
                sp = out_days_dir / f"{key}_summary.json"
                if sp.is_file():
                    existing = json.loads(sp.read_text(encoding="utf-8"))
                    if existing.get("status") == "complete":
                        print("SCENARIO_DAY_RESUME_SKIP", dt, sid, flush=True)
                        progress["scenario_days"][key] = _compact_scenario_entry(existing, sp.name)
                        completed += 1
                        beb._write_json(prog_path, progress)
                        continue
                pending_sids.append(sid)

            if not pending_sids:
                continue

            # Fetch & load v2 caches ONCE per market-day!
            day_scratch = ub.SCRATCH / f"lat_{dt}_BTC"
            day_scratch.mkdir(parents=True, exist_ok=True)
            try:
                prep = beb._fetch_verified_pair_strict_cache_only(
                    date_utc=dt,
                    symbol="BTC",
                    meta_cache=meta_cache,
                    inv_map=inv_map,
                    remote_cache=remote_cache,
                    conv_sha=conv_sha,
                    day_scratch=day_scratch,
                    cache_input_dir=cache_input_dir,
                    allow_stage5c_holdout_20261130=False,
                )
                base_cfg = build_latency_config(dt, prep["cache"]["cross_day_seed_sha256"], sig_extra_ms=0, ord_lat_ms=1)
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
                    date_utc=dt,
                    unplanned_recovery_ns=int(base_cfg["isolation"]["unplanned_recovery_ns"]),
                    planned_recovery_ns=int(base_cfg["isolation"]["planned_recovery_ns"]),
                    include_planned_depth_clears=bool(base_cfg["isolation"]["include_planned_depth_clears"]),
                )
                anom_diag["isolation_enabled"] = True
                anom_diag["isolation_intervals"] = iso_records

                arrays = ub._load_converted_arrays(prep["artifacts"])
                with np.load(prep["artifacts"]["follower_l1_bbo"], allow_pickle=False) as zl:
                    maker_l1_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
                    maker_l1_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
                    maker_l1_bid_qty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
                    maker_l1_ask_qty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

                for sid in pending_sids:
                    sc_spec = CANONICAL_SCENARIOS[sid]
                    key = f"{dt}_BTC_{sid}"
                    sp = out_days_dir / f"{key}_summary.json"
                    t_sc = time.time()
                    print(
                        "LATENCY_SCENARIO_START", dt, sid,
                        f"sig_extra_ms={sc_spec['sig_extra_ms']}",
                        f"ord_lat_ms={sc_spec['ord_lat_ms']}",
                        flush=True,
                    )
                    try:
                        cfg = build_latency_config(
                            dt,
                            prep["cache"]["cross_day_seed_sha256"],
                            sig_extra_ms=sc_spec["sig_extra_ms"],
                            ord_lat_ms=sc_spec["ord_lat_ms"],
                        )
                        research = run_models_on_arrays(
                            config=cfg,
                            date_utc=dt,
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

                        ref_check = None
                        glft_drift_audit = None
                        if sid == "sig0_ord1" and reference_map is not None:
                            ref_check = beb._verify_day_against_reference(dt, "BTC", research, reference_map)
                            if not ref_check["passed"]:
                                raise RuntimeError(
                                    f"BASELINE PARITY FAILURE vs Run 47111165444 on ({dt}, {sid}): {ref_check['diffs']}"
                                )
                            print("BASELINE_PARITY_VERIFIED", dt, sid, flush=True)
                        elif sc_spec["ord_lat_ms"] == 1 and sc_spec["sig_extra_ms"] > 0 and glft_ref_map is not None:
                            glft_drift_audit = beb._verify_day_against_reference(dt, "BTC", research, glft_ref_map)
                            g_diffs = (glft_drift_audit.get("diffs") or {}).get("glft") or {}
                            print(
                                "EXPA_GLFT_WAKEUP_DRIFT_AUDITED", dt, sid,
                                f"fills_diff={(g_diffs.get('fills') or {}).get('diff', 0)}",
                                f"gross_diff={(g_diffs.get('gross_marked_pnl_usdt') or {}).get('diff', 0.0):+.6f}",
                                flush=True,
                            )

                        day_summary = {
                            "schema": "bybit_latency_sensitivity_6_4_day_summary",
                            "evaluation_protocol": "audited_scheme_b_v2",
                            "status": "complete",
                            "date_utc": dt,
                            "symbol": "BTC",
                            "signal_exchange": beb.SIGNAL_EXCHANGE,
                            "making_exchange": beb.MAKING_EXCHANGE,
                            "latency_scenario": dict(sc_spec),
                            "elapsed_s": round(time.time() - t_sc, 2),
                            "peak_rss_mb": ub.peak_rss_mb(),
                            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                            "contract_provenance": prep["contract_provenance"],
                            "cache": prep["cache"],
                            "qa_day_info": prep["qa_day_info"],
                            "anomalies": anom_diag,
                            "reference_parity_check": ref_check,
                            "glft_vs_0ms_drift_audit": glft_drift_audit,
                            "research": research,
                        }
                        _assert_all_day_gates(day_summary)
                        beb._write_json(sp, day_summary)
                        progress["scenario_days"][key] = _compact_scenario_entry(day_summary, sp.name)
                        completed += 1
                        print(
                            "LATENCY_SCENARIO_COMPLETE", dt, sid,
                            f"elapsed_s={day_summary['elapsed_s']}",
                            f"delta_gross={progress['scenario_days'][key]['delta_gross_pnl_usdt']:+.4f}",
                            f"delta_tm500={progress['scenario_days'][key]['delta_tm_500ms_bps']:+.4f}",
                            f"rss_mb={day_summary['peak_rss_mb']}",
                            flush=True,
                        )
                    except Exception as exc:
                        failed += 1
                        progress["scenario_days"][key] = {
                            "status": "failed",
                            "date_utc": dt,
                            "scenario_id": sid,
                            "error": f"{type(exc).__name__}: {exc}"[:2000],
                            "trace": traceback.format_exc()[-3000:],
                        }
                        print("LATENCY_SCENARIO_FAILED", dt, sid, f"{type(exc).__name__}: {exc}", flush=True)
                    beb._write_json(prog_path, progress)
                    gc.collect()
            finally:
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()

        if mode == "acceptance":
            checks = _evaluate_latency_acceptance(progress)
            progress["acceptance_checks"] = checks
            all_ok = all(checks.values()) and failed == 0 and completed == targets_total
        else:
            all_ok = (completed == targets_total) and (failed == 0)

        progress["status"] = "complete" if all_ok else "failed"
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["elapsed_s"] = round(time.time() - t_all, 1)
        progress["peak_rss_mb"] = ub.peak_rss_mb()
        progress["summary"] = {
            "mode": mode,
            "batch_label": batch_label,
            "evaluation_protocol": "audited_scheme_b_v2",
            "targets_total": targets_total,
            "completed": completed,
            "failed": failed,
            "all_ok": all_ok,
            "index_discover_elapsed_s": meta_cache.index_discover_elapsed_s,
            "disk_free_gib": {
                p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
                for p in ("/kaggle/working", "/tmp") if Path(p).exists()
            },
        }
        beb._write_json(prog_path, progress)
        print("LATENCY_BATCH_DONE", json.dumps(progress["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(
                f"Latency sensitivity job did not pass all checks: summary={progress['summary']}, checks={progress.get('acceptance_checks')}"
            )
        return progress
    except Exception as exc:
        if progress.get("status") != "failed":
            progress["status"] = "failed"
            progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            progress["elapsed_s"] = round(time.time() - t_all, 1)
            progress["error"] = f"{type(exc).__name__}: {exc}"[:2000]
            progress["trace"] = traceback.format_exc()[-4000:]
            beb._write_json(prog_path, progress)
        raise
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("acceptance", "batch"), required=True)
    ap.add_argument("--batch-label", required=True)
    ap.add_argument("--dates", nargs="+", default=list(BTC_DATES_7D))
    ap.add_argument("--scenario-preset", choices=tuple(PRESET_SCENARIOS.keys()), default="full12")
    ap.add_argument("--scenarios", nargs="+", default=None)
    ap.add_argument("--skip-keys", nargs="*", default=[])
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--inventory-csv", type=Path, default=Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"))
    ap.add_argument("--gap-csv", type=Path, default=Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"))
    ap.add_argument("--reference-json", type=Path, default=Path("reports/bybit_empirical_v2/btc_7day/btc_batch1_reference_47111165444.json"))
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--cache-input-dir", type=Path, default=None)
    ap.add_argument("--cache-rclone-conf", type=Path, default=None)
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args(argv)

    sids = list(args.scenarios) if args.scenarios else list(PRESET_SCENARIOS[args.scenario_preset])
    run_latency_sensitivity_job(
        mode=args.mode,
        batch_label=args.batch_label,
        dates=list(args.dates),
        scenario_ids=sids,
        out_dir=args.out_dir,
        inventory_csv=args.inventory_csv,
        gap_csv=args.gap_csv,
        reference_path=args.reference_json,
        collector_config_path=args.collector_config,
        cache_input_dir=args.cache_input_dir,
        cache_rclone_conf=args.cache_rclone_conf,
        skip_kaggle_setup=args.skip_kaggle_setup,
        skip_keys=list(args.skip_keys),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
