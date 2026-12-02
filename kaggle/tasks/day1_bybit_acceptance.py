#!/usr/bin/env python3
"""End-to-end Day-1 acceptance runner (2026-11-28 Binance BTC -> Bybit BTC).

Executes in two strictly separated phases with full local scratch cleanup in between:
  Phase A: Decoupled v2 NPZ conversion (`signal_bbo` + `maker_market`), field/unit/side/
           `validate_event_order` verification, throttled upload to `gdrive_cache`
           (`converted_hbt/...`), local temp cleanup, and clean-dir remote cache reuse check.
  Phase B: Full-day `hftbacktest==2.4.4` acceptance backtest via `unified_backtest.py`
           loading ONLY the persisted v2 caches from `gdrive_cache` (`raw_download_elapsed_s=0`,
           `convert_elapsed_s=0`), running frozen `glft`, `both_1p0`, `defensive_1p0`,
           `risk_side_pause`, Stage 1/2/3/5A/5B, zero-fee primary + fee scenarios,
           causality verification, and channel-scoped anomaly isolation audit.
"""
from __future__ import annotations

import argparse
import gc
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

import convert_and_cache as cc  # noqa: E402
import unified_backtest as ub  # noqa: E402


def run_day1_acceptance(
    config_path: Path,
    *,
    out_dir: Path = ub.WORK,
    audit_digest: str = "unified_7day_final_e2b8c52b",
    eligibility_status: str = "tier1_formal_eligible",
    transfers: int = 1,
    checkers: int = 2,
    tpslimit: int = 2,
    bwlimit: str = "10M",
    force_reconvert: bool = False,
) -> dict[str, Any]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    summary: dict[str, Any] = {
        "task": "tokyo_l2_day1_bybit_btc_acceptance",
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "config_path": str(config_path),
        "phase_a_convert_v2": {},
        "phase_b_backtest": {},
        "acceptance_checks": {},
    }
    summary_path = out_dir / "day1_acceptance_summary.json"

    def save() -> None:
        summary_path.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )

    save()
    try:
        # ---- Phase A: Decoupled v2 convert + upload + clean-dir reuse verification ----
        print("=== PHASE A: DECOUPLED V2 CONVERT & PERSIST ===", flush=True)
        t_a = time.time()
        phase_a = cc.run_decoupled_convert_and_cache(
            [config_path],
            out_dir=out_dir,
            tier="formal",
            eligibility_status=eligibility_status,
            audit_digest=audit_digest,
            force_reconvert=force_reconvert,
            verify_reuse_after_upload=True,
            allow_known_gaps=False,
            transfers=transfers,
            checkers=checkers,
            tpslimit=tpslimit,
            bwlimit=bwlimit,
            skip_kaggle_setup=False,
        )
        summary["phase_a_convert_v2"] = {
            "status": phase_a["status"],
            "elapsed_s": round(time.time() - t_a, 1),
            "summary": phase_a["summary"],
            "entries": [
                {
                    "exchange": it.get("exchange"),
                    "cache_role": it.get("cache_role"),
                    "base_symbol": it.get("base_symbol"),
                    "date_utc": it.get("date_utc"),
                    "cache_key": it.get("cache_key"),
                    "cache_hit": it.get("cache_hit"),
                    "cache_reason": it.get("cache_reason"),
                    "stream_status": it.get("stream_status"),
                    "download_elapsed_s": it.get("download_elapsed_s"),
                    "convert_elapsed_s": it.get("convert_elapsed_s"),
                    "remote_dir": (it.get("remote_upload") or it.get("remote_fetch") or {}).get("remote_dir"),
                    "total_bytes": (it.get("remote_upload") or {}).get("total_bytes")
                    or (it.get("remote_fetch") or {}).get("downloaded_bytes"),
                    "npz_validation": it.get("npz_validation_pre_upload") or it.get("npz_validation"),
                    "reuse_verification": it.get("reuse_verification"),
                    "local_temp_cleaned": it.get("local_temp_cleaned"),
                }
                for it in phase_a.get("items") or ()
            ],
        }
        save()

        # Wipe any scratch directory completely so Phase B MUST reload from gdrive_cache
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)
        gc.collect()

        # ---- Phase B: Full-day HBT backtest reusing ONLY persisted v2 caches ----
        print("=== PHASE B: FULL-DAY HFTBACKTEST FROM V2 CACHE ===", flush=True)
        t_b = time.time()
        phase_b = ub.run_unified_experiment(
            config_path,
            out_dir=out_dir,
            disable_remote_cache=False,
            skip_kaggle_setup=False,
        )
        day_key = next(iter(phase_b["days"]))
        day_rep = phase_b["days"][day_key]
        res = day_rep["research"]
        cache_b = day_rep["cache"]
        qa_b = day_rep["qa_and_data"]
        s5a_table = (res.get("stage5a") or {}).get("table") or []
        s1_models = (res.get("stage1") or {}).get("models") or {}
        s3_rep = res.get("stage3") or {}

        checks = {
            "phase_a_all_entries_complete": bool(phase_a["summary"].get("all_entries_complete")),
            "phase_a_reuse_verified": int(phase_a["summary"].get("reuse_verifications_passed", 0)) == 2,
            "phase_b_v2_cache_hit": bool(cache_b.get("cache_hit")) and bool(cache_b.get("signal_cache_hit")) and bool(cache_b.get("maker_cache_hit")),
            "phase_b_zero_raw_download_and_convert": (
                float(qa_b.get("download_elapsed_s", -1)) == 0.0
                and float(qa_b.get("convert_elapsed_s", -1)) == 0.0
            ),
            "initial_book_valid_before_600s_warmup": bool((res.get("initial_book_check") or {}).get("initial_book_valid_before_trading")),
            "all_models_accounting_closed": all(
                bool(m.get("accounting_closed")) for m in s1_models.values()
            ) and len(s1_models) >= 2,
            "all_models_causality_passed": all(
                all((m.get("causality_checks") or {}).values())
                for m in (res.get("models") or {}).values()
            ),
            "stage3_shadow_parity_verified": bool(s3_rep.get("parity_verified")),
            "isolation_enabled": bool((res.get("isolation_summary") or {}).get("enabled")),
            "any_model_affected_by_isolation_fill": bool(
                (res.get("isolation_summary") or {}).get("any_model_affected_by_isolation_fill")
            ),
        }

        summary["phase_b_backtest"] = {
            "status": phase_b["status"],
            "elapsed_s": round(time.time() - t_b, 1),
            "date_utc": day_key,
            "cache": {
                k: cache_b.get(k) for k in (
                    "schema", "tier", "cache_hit", "signal_cache_hit", "maker_cache_hit",
                    "reason", "signal_cache_key", "maker_cache_key",
                )
            },
            "raw_download_elapsed_s": qa_b.get("download_elapsed_s"),
            "convert_elapsed_s": qa_b.get("convert_elapsed_s"),
            "initial_book_check": res.get("initial_book_check"),
            "isolation_summary": res.get("isolation_summary"),
            "isolation_audit_by_model": {
                mname: mobj.get("isolation_audit")
                for mname, mobj in (res.get("models") or {}).items()
            },
            "stage3_parity_verified": s3_rep.get("parity_verified"),
            "stage3_category_counts": s3_rep.get("category_counts"),
            "stage5a_table": s5a_table,
            "written_reports": phase_b.get("written_reports"),
        }
        summary["acceptance_checks"] = checks
        summary["status"] = "complete"
        summary["elapsed_s"] = round(time.time() - t_all, 1)
        summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        print("DAY1_ACCEPTANCE_COMPLETE", json.dumps(checks, ensure_ascii=False), flush=True)
        return summary
    except Exception as exc:
        summary["status"] = "failed"
        summary["elapsed_s"] = round(time.time() - t_all, 1)
        summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        summary["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        summary["trace"] = traceback.format_exc()[-4000:]
        save()
        raise


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--config",
        default="configs/tokyo_l2_20261128_bybit_btc_day1_acceptance.json",
    )
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--audit-digest", default="unified_7day_final_e2b8c52b")
    ap.add_argument("--eligibility-status", default="tier1_formal_eligible")
    ap.add_argument("--force-reconvert", action="store_true")
    ap.add_argument("--transfers", type=int, default=1)
    ap.add_argument("--checkers", type=int, default=2)
    ap.add_argument("--tpslimit", type=int, default=2)
    ap.add_argument("--bwlimit", default="10M")
    args = ap.parse_args(argv)

    cfg_path = ub._resolve_config_path(args.config)
    run_day1_acceptance(
        cfg_path,
        out_dir=args.out_dir,
        audit_digest=args.audit_digest,
        eligibility_status=args.eligibility_status,
        transfers=args.transfers,
        checkers=args.checkers,
        tpslimit=args.tpslimit,
        bwlimit=args.bwlimit,
        force_reconvert=args.force_reconvert,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
