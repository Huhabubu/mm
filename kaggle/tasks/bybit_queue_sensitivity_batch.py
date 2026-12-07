#!/usr/bin/env python3
"""Section 6.4 Queue Model Sensitivity Runner (BTC, 2026-11-23..29, Scheme B).

Evaluates native `hftbacktest==2.4.4` queue position models under identical frozen
strategy, signal, GLFT calibration, 0ms Binance signal delay, 1ms/1ms Bybit order
latency, NoPartialFillExchange matching, and strict cache-only v2 caches:
  - Q0: power_prob_queue_model(2.0)   [ProbQueueModel<PowerProbQueueFunc(n=2.0)>] (baseline)
  - Q1: risk_adverse_queue_model()    [RiskAdverseQueueModel]                     (conservative)
  - Q2: power_prob_queue_model2(2.0)  [ProbQueueModel<PowerProbQueueFunc2(n=2.0)>](alternative)

Optionally also executes the standalone Section 9.2 forensic reproduction of
(2026-11-26, BTC, sig0_ord20, Q0) to inspect the two isolation-boundary fills
without altering or counting them toward the queue-sensitivity scenario-days.

Strict red-lines:
  - Excludes 2026-11-30 holdout date (enforced via assert_not_holdout_date).
  - Strictly cache-only; never modifies frozen strategies, signal math, GLFT
    calibration, converters, or Scheme B analytics.
  - Rejects any queue model outside {Q0, Q1, Q2}; no silent fallback.
"""
from __future__ import annotations

import argparse
import copy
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

_THIS_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _THIS_DIR.parent.parent
for _p in (str(_REPO_ROOT), str(_THIS_DIR), str(_REPO_ROOT / "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import bybit_empirical_batch as beb  # noqa: E402
import unified_backtest as ub  # noqa: E402

QUEUE_MODELS: dict[str, dict[str, Any]] = {
    "Q0": {
        "queue_code": "Q0",
        "queue_model": "power_prob_queue_model(2.0)",
        "rust_struct": "ProbQueueModel<PowerProbQueueFunc(n=2.0)>",
        "role": "baseline",
    },
    "Q1": {
        "queue_code": "Q1",
        "queue_model": "risk_adverse_queue_model()",
        "rust_struct": "RiskAdverseQueueModel",
        "role": "conservative",
    },
    "Q2": {
        "queue_code": "Q2",
        "queue_model": "power_prob_queue_model2(2.0)",
        "rust_struct": "ProbQueueModel<PowerProbQueueFunc2(n=2.0)>",
        "role": "alternative_prob",
    },
}

PRESET_QUEUES: dict[str, tuple[str, ...]] = {
    "acceptance": ("Q0", "Q1", "Q2"),
    "q1_q2": ("Q1", "Q2"),
    "all3": ("Q0", "Q1", "Q2"),
}

# Archived Section 6.4 latency study record for (2026-11-26, BTC, sig0_ord20)
ARCHIVED_20261126_ORD20_EXPECTATION: dict[str, Any] = {
    "date_utc": "2026-11-26",
    "symbol": "BTC",
    "scenario_id": "sig0_ord20",
    "glft_fills": 19130,
    "rsp_fills": 18450,
    "glft_gross_pnl_usdt": -85.0996,
    "rsp_gross_pnl_usdt": -81.6614,
    "glft_tm_500ms_bps": -0.658501,
    "rsp_tm_500ms_bps": -0.650578,
    "glft_iso_fills": 1,
    "rsp_iso_fills": 1,
    "signal_sequence_sha256": "7732adf34a9fa9b783ccb86f6e6af67e1d421b6591ae53c00af692f970fd5da8",
}


def build_queue_config(
    date_utc: str,
    cross_day_seed_sha256: str | None,
    *,
    ord_lat_ms: int = 1,
    queue_code: str = "Q0",
) -> dict[str, Any]:
    cfg = copy.deepcopy(
        beb.build_frozen_bybit_config(
            "BTC",
            date_utc,
            cross_day_seed_sha256,
            models=["glft", "risk_side_pause"],
            stage5c_holdout=False,
        )
    )
    cfg["experiment_name"] = f"tokyo_l2_{date_utc.replace('-', '')}_binance_bybit_btc_queue_{queue_code}_ord{int(ord_lat_ms)}"
    cfg["latency"]["binance_extra_visible_delay_ns"] = 0
    cfg["latency"]["order_entry_latency_ns"] = int(ord_lat_ms) * 1_000_000
    cfg["latency"]["order_response_latency_ns"] = int(ord_lat_ms) * 1_000_000
    cfg["latency"]["order_latency_assumption_note"] = (
        f"Section 6.4 queue sensitivity ({queue_code}): Binance extra delay = 0ms; "
        f"Bybit symmetric order entry/response latency = {ord_lat_ms}ms/{ord_lat_ms}ms."
    )
    return cfg


def _compact_queue_entry(day_sum: dict[str, Any], summary_file: str) -> dict[str, Any]:
    res = day_sum["research"]
    emp = res["empirical_v2"]
    aud = emp["audited_eval_v2"]
    eff = res["effective_parameters"]
    s5a = {r["model"]: r for r in res["stage5a"]["table"]}
    m8_g = aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]
    m8_r = aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["local"]["horizons"]
    frz = emp["frozen_public_signal"]
    w_aud = aud["audit_2_3_warmup_boundary"]
    q_spec = day_sum["queue_scenario"]
    return {
        "status": day_sum["status"],
        "evaluation_protocol": emp["evaluation_protocol"],
        "date_utc": day_sum["date_utc"],
        "symbol": "BTC",
        "queue_code": q_spec["queue_code"],
        "queue_model": eff["queue_model"],
        "rust_struct": (eff.get("queue_model_spec") or {}).get("rust_struct"),
        "exchange_model": eff["exchange_model"],
        "elapsed_s": day_sum["elapsed_s"],
        "peak_rss_mb": day_sum["peak_rss_mb"],
        "summary_file": f"days/{summary_file}",
        "signal_cache_key": day_sum["cache"]["signal_cache_key"],
        "maker_cache_key": day_sum["cache"]["maker_cache_key"],
        "converter_sha256": day_sum["cache"]["converter_sha256"],
        "shared_first_eligible_entry_ns": int(eff["shared_first_eligible_entry_ns"]),
        "signal_sequence_sha256": frz["sequence_sha256"],
        "isolation_windows": [
            [int(w["start_ns"]), int(w["end_ns"])]
            for w in (day_sum["anomalies"].get("isolation_intervals") or [])
        ],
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
        "fills_by_model": {m: int(r["fills"]) for m, r in s5a.items()},
        "gross_pnl_by_model": {m: round(float(r["gross_marked_pnl_usdt"]), 6) for m, r in s5a.items()},
        "rms_inventory_contracts_by_model": {m: round(float(r["rms_inventory_contracts"]), 8) for m, r in s5a.items()},
        "delta_gross_pnl_usdt": round(
            float(s5a["risk_side_pause"]["gross_marked_pnl_usdt"]) - float(s5a["glft"]["gross_marked_pnl_usdt"]), 6
        ),
        "delta_gross_pnl_bps": round(
            float(s5a["risk_side_pause"]["gross_pnl_bps"]) - float(s5a["glft"]["gross_pnl_bps"]), 6
        ),
        "delta_tm_500ms_bps": round(
            float(m8_r["500"]["all_clean"]["stats"]["mean_bps"]) - float(m8_g["500"]["all_clean"]["stats"]["mean_bps"]), 6
        ),
        "delta_tm_1000ms_bps": round(
            float(m8_r["1000"]["all_clean"]["stats"]["mean_bps"]) - float(m8_g["1000"]["all_clean"]["stats"]["mean_bps"]), 6
        ),
    }


def _assert_all_queue_day_gates(day_sum: dict[str, Any]) -> None:
    res = day_sum["research"]
    emp = res["empirical_v2"]
    aud = emp["audited_eval_v2"]
    eff = res["effective_parameters"]
    dt = day_sum["date_utc"]
    qcode = day_sum["queue_scenario"]["queue_code"]
    expected_qm = QUEUE_MODELS[qcode]["queue_model"]

    if eff.get("queue_model") != expected_qm:
        raise RuntimeError(f"Queue model mismatch on ({dt}, {qcode}): got {eff.get('queue_model')!r} != {expected_qm!r}")
    if eff.get("exchange_model") != "no_partial_fill_exchange":
        raise RuntimeError(f"Exchange model altered on ({dt}, {qcode}): {eff.get('exchange_model')!r}")
    if not all(bool(m.get("accounting_closed")) for m in res["stage1"]["models"].values()):
        raise RuntimeError(f"Accounting closure failed on ({dt}, {qcode})")
    if not all(all(bool(v) for v in m["causality_checks"].values()) for m in res["models"].values()):
        raise RuntimeError(f"Causality check failed on ({dt}, {qcode})")
    if not bool(emp["shadow_full_5d_parity"]["parity_verified"]) or bool(emp["mechanism_analysis_blocked"]):
        raise RuntimeError(f"Shadow 5D parity failed on ({dt}, {qcode}): {emp['shadow_full_5d_parity']}")
    if not bool(emp["isolation_provenance"]["shared_four_model_isolation_windows_identical"]):
        raise RuntimeError(f"Shared isolation window mismatch on ({dt}, {qcode})")
    iso_counts = {m: int(v["fills_during_isolation"]) for m, v in emp["isolation_provenance"]["by_model"].items()}
    if any(c != 0 for c in iso_counts.values()):
        raise RuntimeError(f"Non-zero isolation fills on 1ms queue study ({dt}, {qcode}): {iso_counts}")
    if not bool(aud["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"]):
        raise RuntimeError(f"Strict 600s warmup gate failed on ({dt}, {qcode}): {aud['audit_2_3_warmup_boundary']}")


def _evaluate_queue_acceptance(progress: dict[str, Any]) -> dict[str, bool]:
    sc = progress.get("scenario_days") or {}
    dt = progress["dates"][0]
    keys = [f"{dt}_BTC_{qc}" for qc in ("Q0", "Q1", "Q2")]
    all_done = all((sc.get(k) or {}).get("status") == "complete" for k in keys)
    checks: dict[str, bool] = {"gate0_all_3_queue_models_completed": all_done}
    if not all_done:
        return checks

    q0, q1, q2 = sc[keys[0]], sc[keys[1]], sc[keys[2]]
    checks["gate1_q0_exact_parity_with_run47111165444"] = (
        q0.get("reference_parity_passed") is True
    )
    checks["gate2_shared_start_signal_sha_cache_iso_identical_across_q0_q1_q2"] = (
        len({q0["shared_first_eligible_entry_ns"], q1["shared_first_eligible_entry_ns"], q2["shared_first_eligible_entry_ns"]}) == 1
        and len({q0["signal_sequence_sha256"], q1["signal_sequence_sha256"], q2["signal_sequence_sha256"]}) == 1
        and len({q0["signal_cache_key"], q1["signal_cache_key"], q2["signal_cache_key"]}) == 1
        and len({q0["maker_cache_key"], q1["maker_cache_key"], q2["maker_cache_key"]}) == 1
        and len({q0["converter_sha256"], q1["converter_sha256"], q2["converter_sha256"]}) == 1
        and (q0["isolation_windows"] == q1["isolation_windows"] == q2["isolation_windows"])
    )
    checks["gate3_q0_q1_q2_use_distinct_native_models_and_change_fills_pnl"] = (
        q0["queue_model"] == "power_prob_queue_model(2.0)"
        and q1["queue_model"] == "risk_adverse_queue_model()"
        and q2["queue_model"] == "power_prob_queue_model2(2.0)"
        and len({q0["fills_by_model"]["glft"], q1["fills_by_model"]["glft"], q2["fills_by_model"]["glft"]}) == 3
        and len({q0["gross_pnl_by_model"]["glft"], q1["gross_pnl_by_model"]["glft"], q2["gross_pnl_by_model"]["glft"]}) == 3
        and len({q0["fills_by_model"]["risk_side_pause"], q1["fills_by_model"]["risk_side_pause"], q2["fills_by_model"]["risk_side_pause"]}) == 3
    )
    checks["gate4_all_accounting_causality_shadow5d_warmup_zero_iso_passed"] = all(
        bool(sc[k]["accounting_all_closed"])
        and bool(sc[k]["causality_all_passed"])
        and bool(sc[k]["shadow_5d_parity_verified"])
        and not bool(sc[k]["mechanism_blocked"])
        and bool(sc[k]["strict_warmup_gate_passed"])
        and bool(sc[k]["shared_isolation_identical"])
        and bool(sc[k]["zero_iso_fills"])
        and sc[k]["exchange_model"] == "no_partial_fill_exchange"
        for k in keys
    )
    if progress.get("include_iso_forensic_20261126"):
        forensic = progress.get("iso_boundary_forensic_20261126_ord20") or {}
        checks["gate5_standalone_20261126_ord20_forensic_parity_and_extracted"] = (
            forensic.get("status") == "complete"
            and forensic.get("parity_with_archived_latency_study") is True
        )
    return checks


def _run_standalone_20261126_ord20_forensic(
    *,
    out_dir: Path,
    meta_cache: Any,
    inv_map: Any,
    remote_cache: Any,
    conv_sha: str,
    cache_input_dir: Path | None,
    audit_gap_rows: list[dict[str, str]],
) -> dict[str, Any]:
    """Section 9.2 standalone diagnostic reproduction of (2026-11-26, BTC, sig0_ord20, Q0)."""
    from tokyo_l2_eligibility import build_strategy_isolation_intervals
    from tokyo_l2_research_stages import run_models_on_arrays
    import numpy as np

    dt = "2026-11-26"
    t0 = time.time()
    print("FORENSIC_ISO_20261126_ORD20_START", flush=True)
    day_scratch = ub.SCRATCH / "forensic_2026-11-26_ord20"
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
        cfg = build_queue_config(dt, prep["cache"]["cross_day_seed_sha256"], ord_lat_ms=20)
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
            unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
            planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
            include_planned_depth_clears=bool(cfg["isolation"]["include_planned_depth_clears"]),
        )
        with np.load(prep["artifacts"]["binance_bbo"], allow_pickle=False) as zb:
            bbo_local_ns = zb["local_ts_ns"]
            bbo_mid = zb["mid"]
        with np.load(prep["artifacts"]["follower_l1"], allow_pickle=False) as zm:
            m_loc = zm["local_ts_ns"]
            m_exc = zm["exch_ts_ns"]
            m_mid = zm["mid"]
            m_bid = zm["bid"] if "bid" in zm.files else None
            m_ask = zm["ask"] if "ask" in zm.files else None
            m_bq = zm["bid_qty"] if "bid_qty" in zm.files else None
            m_aq = zm["ask_qty"] if "ask_qty" in zm.files else None

        research = run_models_on_arrays(
            config=cfg,
            date_utc=dt,
            hbt_path=prep["artifacts"]["follower_l2_hbt"],
            bbo_local_ns=bbo_local_ns,
            bbo_mid=bbo_mid,
            maker_l1_local_ns=m_loc,
            maker_l1_exch_ns=m_exc,
            maker_l1_mid=m_mid,
            maker_l1_bid=m_bid,
            maker_l1_ask=m_ask,
            maker_l1_bid_qty=m_bq,
            maker_l1_ask_qty=m_aq,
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
            queue_model="power_prob_queue_model(2.0)",
            include_iso_boundary_fill_diagnostics=True,
        )

        s5a = {r["model"]: r for r in research["stage5a"]["table"]}
        emp = research["empirical_v2"]
        aud = emp["audited_eval_v2"]
        m8_g = aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]["500"]["all_clean"]["stats"]["mean_bps"]
        m8_r = aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["local"]["horizons"]["500"]["all_clean"]["stats"]["mean_bps"]
        g_iso = research["models"]["glft"]["isolation_audit"]
        r_iso = research["models"]["risk_side_pause"]["isolation_audit"]
        sig_sha = emp["frozen_public_signal"]["sequence_sha256"]

        exp = ARCHIVED_20261126_ORD20_EXPECTATION
        parity_checks = {
            "glft_fills_exact": int(s5a["glft"]["fills"]) == exp["glft_fills"],
            "rsp_fills_exact": int(s5a["risk_side_pause"]["fills"]) == exp["rsp_fills"],
            "glft_gross_exact": abs(float(s5a["glft"]["gross_marked_pnl_usdt"]) - exp["glft_gross_pnl_usdt"]) <= 1e-4,
            "rsp_gross_exact": abs(float(s5a["risk_side_pause"]["gross_marked_pnl_usdt"]) - exp["rsp_gross_pnl_usdt"]) <= 1e-4,
            "glft_tm500_exact": abs(float(m8_g) - exp["glft_tm_500ms_bps"]) <= 1e-5,
            "rsp_tm500_exact": abs(float(m8_r) - exp["rsp_tm_500ms_bps"]) <= 1e-5,
            "glft_iso_fills_exact": int(g_iso["fills_during_isolation_verified"]) == exp["glft_iso_fills"],
            "rsp_iso_fills_exact": int(r_iso["fills_during_isolation_verified"]) == exp["rsp_iso_fills"],
            "signal_sha_exact": sig_sha == exp["signal_sequence_sha256"],
        }
        all_parity = all(parity_checks.values())
        if not all_parity:
            raise RuntimeError(f"Forensic 2026-11-26 sig0_ord20 parity FAILED: {parity_checks}")

        forensic_doc = {
            "schema": "bybit_iso_boundary_forensic_20261126_ord20_v1",
            "status": "complete",
            "standalone_diagnostic_not_counted_in_queue_days": True,
            "date_utc": dt,
            "symbol": "BTC",
            "scenario_id": "sig0_ord20",
            "queue_model": research["effective_parameters"]["queue_model"],
            "order_entry_latency_ms": 20,
            "order_response_latency_ms": 20,
            "converter_sha256": conv_sha,
            "cache": prep["cache"],
            "elapsed_s": round(time.time() - t0, 2),
            "parity_with_archived_latency_study": all_parity,
            "parity_checks": parity_checks,
            "reproduced_metrics": {
                "glft": {
                    "fills": int(s5a["glft"]["fills"]),
                    "gross_marked_pnl_usdt": round(float(s5a["glft"]["gross_marked_pnl_usdt"]), 6),
                    "tm_500ms_all_clean_bps": round(float(m8_g), 6),
                    "tm_500ms_excluded_isolation_overlap": int(
                        aud["markout_8h_by_model"]["glft"]["clocks"]["local"]["horizons"]["500"]["all_clean"].get("excluded_isolation_overlap", 0)
                    ),
                    "isolation_audit": g_iso,
                },
                "risk_side_pause": {
                    "fills": int(s5a["risk_side_pause"]["fills"]),
                    "gross_marked_pnl_usdt": round(float(s5a["risk_side_pause"]["gross_marked_pnl_usdt"]), 6),
                    "tm_500ms_all_clean_bps": round(float(m8_r), 6),
                    "tm_500ms_excluded_isolation_overlap": int(
                        aud["markout_8h_by_model"]["risk_side_pause"]["clocks"]["local"]["horizons"]["500"]["all_clean"].get("excluded_isolation_overlap", 0)
                    ),
                    "isolation_audit": r_iso,
                },
            },
            "isolation_intervals_all": iso_records,
            "methodological_note": (
                "Reproduced strictly from original frozen engine, v2 caches, and 20/20ms latency config "
                "without modifying raw fills or re-running the other 83 latency scenario-days. "
                "Direct EOD MTM PnL contribution is evaluated along the realized path only and MUST NOT "
                "be interpreted as the counterfactual total PnL impact of deleting the fill."
            ),
        }
        beb._write_json(out_dir / "iso_boundary_forensic_20261126_ord20.json", forensic_doc)
        print("FORENSIC_ISO_20261126_ORD20_COMPLETE", "parity=", all_parity, flush=True)
        return {
            "status": "complete",
            "parity_with_archived_latency_study": all_parity,
            "elapsed_s": forensic_doc["elapsed_s"],
            "file": "iso_boundary_forensic_20261126_ord20.json",
            "glft_iso_detail": g_iso.get("iso_boundary_fills_detail"),
            "rsp_iso_detail": r_iso.get("iso_boundary_fills_detail"),
        }
    finally:
        shutil.rmtree(day_scratch, ignore_errors=True)
        gc.collect()


def run_queue_sensitivity_job(
    *,
    mode: str,
    batch_label: str,
    dates: list[str],
    queue_codes: list[str],
    out_dir: Path,
    collector_config_path: Path,
    inventory_csv: Path,
    gap_csv: Path,
    reference_path: Path | None,
    cache_rclone_conf: Path | None,
    cache_input_dir: Path | None,
    skip_kaggle_setup: bool,
    include_iso_forensic_20261126: bool,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    out_days_dir = out_dir / "days"
    out_days_dir.mkdir(parents=True, exist_ok=True)
    t_job = time.time()

    for qc in queue_codes:
        if qc not in QUEUE_MODELS:
            raise ValueError(f"Unknown queue_code={qc!r}; allowed={list(QUEUE_MODELS.keys())}")

    progress: dict[str, Any] = {
        "task": f"bybit_queue_sensitivity_6_4_{mode}",
        "mode": mode,
        "batch_label": batch_label,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(dates),
        "symbol": "BTC",
        "models": ["glft", "risk_side_pause"],
        "queue_codes": list(queue_codes),
        "include_iso_forensic_20261126": bool(include_iso_forensic_20261126),
        "setup": {},
        "converter_sha256": None,
        "research_stages_sha256": None,
        "scenario_days": {},
        "iso_boundary_forensic_20261126_ord20": None,
        "acceptance_checks": {},
        "summary": {},
    }
    prog_path = out_dir / "batch_progress.json"
    beb._write_json(prog_path, progress)

    try:
        if not skip_kaggle_setup:
            progress["setup"] = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        import hashlib
        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_eligibility import assert_not_holdout_date, build_strategy_isolation_intervals
        from tokyo_l2_research_stages import run_models_on_arrays
        import tokyo_l2_research_stages as _rs_mod
        import tokyo_l2_bt_stream_convert as _sc_mod
        import numpy as np

        for d in dates:
            assert_not_holdout_date(d, stage5c_authorized=False)

        scripts_dir = Path(_sc_mod.__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        progress["converter_sha256"] = conv_sha
        progress["research_stages_sha256"] = hashlib.sha256(
            Path(_rs_mod.__file__).resolve().read_bytes()
        ).hexdigest()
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

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_dates = sorted(set(dates) | ({"2026-11-26"} if include_iso_forensic_20261126 else set()))
        meta_cache = beb.PerDateMetadataCache(collector_cfg, meta_dates, ub.SCRATCH / "meta_cache")

        completed = 0
        failed = 0
        targets_total = len(dates) * len(queue_codes)

        for dt in dates:
            pending_qcs = []
            for qc in queue_codes:
                key = f"{dt}_BTC_{qc}"
                sp = out_days_dir / f"{key}_summary.json"
                if sp.is_file():
                    existing = json.loads(sp.read_text(encoding="utf-8"))
                    if existing.get("status") == "complete":
                        print("QUEUE_SCENARIO_RESUME_SKIP", dt, qc, flush=True)
                        progress["scenario_days"][key] = _compact_queue_entry(existing, sp.name)
                        completed += 1
                        beb._write_json(prog_path, progress)
                        continue
                pending_qcs.append(qc)

            if not pending_qcs:
                continue

            day_scratch = ub.SCRATCH / f"queue_{dt}_BTC"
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
                base_cfg = build_queue_config(dt, prep["cache"]["cross_day_seed_sha256"], ord_lat_ms=1)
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

                with np.load(prep["artifacts"]["binance_bbo"], allow_pickle=False) as zb:
                    bbo_local_ns = zb["local_ts_ns"]
                    bbo_mid = zb["mid"]
                with np.load(prep["artifacts"]["follower_l1"], allow_pickle=False) as zm:
                    m_loc = zm["local_ts_ns"]
                    m_exc = zm["exch_ts_ns"]
                    m_mid = zm["mid"]
                    m_bid = zm["bid"] if "bid" in zm.files else None
                    m_ask = zm["ask"] if "ask" in zm.files else None
                    m_bq = zm["bid_qty"] if "bid_qty" in zm.files else None
                    m_aq = zm["ask_qty"] if "ask_qty" in zm.files else None

                day_seen_starts: set[int] = set()
                day_seen_sig_shas: set[str] = set()

                for qc in pending_qcs:
                    key = f"{dt}_BTC_{qc}"
                    q_spec = QUEUE_MODELS[qc]
                    t_sc = time.time()
                    print("QUEUE_SCENARIO_START", dt, qc, q_spec["queue_model"], flush=True)
                    try:
                        cfg = build_queue_config(dt, prep["cache"]["cross_day_seed_sha256"], ord_lat_ms=1, queue_code=qc)
                        research = run_models_on_arrays(
                            config=cfg,
                            date_utc=dt,
                            hbt_path=prep["artifacts"]["follower_l2_hbt"],
                            bbo_local_ns=bbo_local_ns,
                            bbo_mid=bbo_mid,
                            maker_l1_local_ns=m_loc,
                            maker_l1_exch_ns=m_exc,
                            maker_l1_mid=m_mid,
                            maker_l1_bid=m_bid,
                            maker_l1_ask=m_ask,
                            maker_l1_bid_qty=m_bq,
                            maker_l1_ask_qty=m_aq,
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
                            queue_model=q_spec["queue_model"],
                        )

                        ref_check = None
                        if qc == "Q0" and reference_map is not None:
                            ref_check = beb._verify_day_against_reference(dt, "BTC", research, reference_map)
                            if not ref_check["passed"]:
                                raise RuntimeError(
                                    f"Q0 BASELINE PARITY FAILURE on ({dt}, Q0): {ref_check['diffs']}"
                                )
                            print("Q0_BASELINE_PARITY_VERIFIED", dt, flush=True)

                        day_summary = {
                            "schema": "bybit_queue_sensitivity_6_4_day_summary",
                            "status": "complete",
                            "date_utc": dt,
                            "symbol": "BTC",
                            "queue_scenario": q_spec,
                            "elapsed_s": round(time.time() - t_sc, 2),
                            "peak_rss_mb": ub.peak_rss_mb(),
                            "config": cfg,
                            "cache": prep["cache"],
                            "contract_spec": prep["contract_spec"],
                            "qa_day_info": prep["qa_day_info"],
                            "anomalies": anom_diag,
                            "reference_parity_check": ref_check,
                            "research": research,
                        }
                        _assert_all_queue_day_gates(day_summary)

                        day_seen_starts.add(int(research["effective_parameters"]["shared_first_eligible_entry_ns"]))
                        day_seen_sig_shas.add(str(research["empirical_v2"]["frozen_public_signal"]["sequence_sha256"]))
                        if len(day_seen_starts) != 1 or len(day_seen_sig_shas) != 1:
                            raise RuntimeError(
                                f"Cross-queue invariant violation on {dt}: starts={day_seen_starts}, sig_shas={day_seen_sig_shas}"
                            )

                        sp = out_days_dir / f"{key}_summary.json"
                        beb._write_json(sp, day_summary)
                        compact = _compact_queue_entry(day_summary, sp.name)
                        progress["scenario_days"][key] = compact
                        completed += 1
                        beb._write_json(prog_path, progress)
                        print(
                            "QUEUE_SCENARIO_COMPLETE", dt, qc,
                            f"elapsed_s={day_summary['elapsed_s']}",
                            f"glft_fills={compact['fills_by_model']['glft']}",
                            f"rsp_fills={compact['fills_by_model']['risk_side_pause']}",
                            f"delta_gross={compact['delta_gross_pnl_usdt']:+.4f}",
                            f"delta_tm500={compact['delta_tm_500ms_bps']:+.5f}",
                            f"rss_mb={day_summary['peak_rss_mb']}",
                            flush=True,
                        )
                    except Exception as exc:
                        failed += 1
                        progress["scenario_days"][key] = {
                            "status": "failed",
                            "date_utc": dt,
                            "symbol": "BTC",
                            "queue_code": qc,
                            "error": f"{type(exc).__name__}: {exc}",
                            "elapsed_s": round(time.time() - t_sc, 2),
                        }
                        beb._write_json(prog_path, progress)
                        print("QUEUE_SCENARIO_FAILED", dt, qc, f"{type(exc).__name__}: {exc}", flush=True)
                    finally:
                        gc.collect()
            finally:
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()

        if include_iso_forensic_20261126:
            progress["iso_boundary_forensic_20261126_ord20"] = _run_standalone_20261126_ord20_forensic(
                out_dir=out_dir,
                meta_cache=meta_cache,
                inv_map=inv_map,
                remote_cache=remote_cache,
                conv_sha=conv_sha,
                cache_input_dir=cache_input_dir,
                audit_gap_rows=audit_gap_rows,
            )
            beb._write_json(prog_path, progress)

        if mode == "acceptance":
            progress["acceptance_checks"] = _evaluate_queue_acceptance(progress)
            all_ok = (failed == 0 and completed == targets_total and all(progress["acceptance_checks"].values()))
        else:
            all_ok = (failed == 0 and completed == targets_total)

        progress["summary"] = {
            "mode": mode,
            "batch_label": batch_label,
            "evaluation_protocol": "audited_scheme_b_v2",
            "queue_scenario_days_total": targets_total,
            "queue_scenario_days_completed": completed,
            "queue_scenario_days_failed": failed,
            "standalone_iso_forensic_executed": bool(include_iso_forensic_20261126),
            "all_ok": all_ok,
            "disk_free_gib": {
                str(p): round(shutil.disk_usage(p).free / (1024 ** 3), 2)
                for p in (out_dir, Path("/tmp")) if p.exists()
            },
        }
        progress["status"] = "complete" if all_ok else "failed"
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["elapsed_s"] = round(time.time() - t_job, 2)
        progress["peak_rss_mb"] = ub.peak_rss_mb()
        beb._write_json(prog_path, progress)
        print("QUEUE_BATCH_DONE", json.dumps(progress["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(
                f"Queue sensitivity job did not pass all checks: summary={progress['summary']}, checks={progress.get('acceptance_checks')}"
            )
        return progress
    except Exception as exc:
        progress["status"] = "failed"
        progress["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        progress["trace"] = traceback.format_exc()[-4000:]
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["elapsed_s"] = round(time.time() - t_job, 2)
        beb._write_json(prog_path, progress)
        raise
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=["acceptance", "batch"], required=True)
    ap.add_argument("--batch-label", type=str, required=True)
    ap.add_argument("--dates", nargs="+", required=True)
    ap.add_argument("--queue-preset", choices=list(PRESET_QUEUES.keys()), default=None)
    ap.add_argument("--queue-codes", nargs="+", default=None)
    ap.add_argument("--include-iso-forensic-20261126", action="store_true")
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--inventory-csv", type=Path, default=Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"))
    ap.add_argument("--gap-csv", type=Path, default=Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"))
    ap.add_argument("--reference-json", type=Path, default=Path("reports/bybit_empirical_v2/btc_7day/btc_batch1_reference_47111165444.json"))
    ap.add_argument("--cache-rclone-conf", type=Path, default=None)
    ap.add_argument("--cache-input-dir", type=Path, default=None)
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args(argv)

    if args.queue_codes:
        qcs = list(args.queue_codes)
    elif args.queue_preset:
        qcs = list(PRESET_QUEUES[args.queue_preset])
    else:
        qcs = list(PRESET_QUEUES["acceptance" if args.mode == "acceptance" else "q1_q2"])

    run_queue_sensitivity_job(
        mode=args.mode,
        batch_label=args.batch_label,
        dates=list(args.dates),
        queue_codes=qcs,
        out_dir=args.out_dir,
        collector_config_path=args.collector_config,
        inventory_csv=args.inventory_csv,
        gap_csv=args.gap_csv,
        reference_path=args.reference_json,
        cache_rclone_conf=args.cache_rclone_conf,
        cache_input_dir=args.cache_input_dir,
        skip_kaggle_setup=bool(args.skip_kaggle_setup),
        include_iso_forensic_20261126=bool(args.include_iso_forensic_20261126),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
