#!/usr/bin/env python3
"""Standalone daily NPZ conversion, throttled upload to `gdrive_cache`, verification, reuse & cleanup.

Does NOT run any strategy backtest (`backtest_executed: false`).
Strictly preserves the read-only `[qa]` raw-data connection (`scope=drive.readonly`)
and uses the isolated `[gdrive_cache]` OAuth remote (`scope=drive.file`) with initial
upload throttling `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`.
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

import unified_backtest as ub  # noqa: E402


def run_convert_and_cache(
    config_paths: list[Path],
    *,
    dates_override: list[str] | None = None,
    out_dir: Path = ub.WORK,
    cache_rclone_conf: Path | None = None,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    force_reconvert: bool = False,
    verify_reuse_after_upload: bool = False,
    transfers: int = 1,
    checkers: int = 2,
    tpslimit: int = 2,
    bwlimit: str = "10M",
    skip_kaggle_setup: bool = False,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    from tokyo_l2_experiment_config import load_experiment_config

    if not config_paths:
        raise ValueError("at least one config path is required")
    configs = [(p, load_experiment_config(p)) for p in config_paths]

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "convert_and_cache_report.json"

    report: dict[str, Any] = {
        "task": "tokyo_l2_convert_and_cache",
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "backtest_executed": False,
        "readonly_raw_config_modified": False,
        "setup": {},
        "items": [],
        "summary": {
            "total_items": 0,
            "completed_items": 0,
            "cache_hits": 0,
            "converted_and_uploaded": 0,
            "reuse_verifications_passed": 0,
            "failed_items": 0,
        },
    }

    def save() -> None:
        report_path.write_text(
            json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )

    save()
    try:
        if not skip_kaggle_setup:
            report["setup"] = ub.setup_kaggle_env()

        cache_cfg = dict(configs[0][1]["cache"])
        remote_cfg = dict(cache_cfg.get("remote_gdrive_cache") or {})
        remote_cfg.update(
            {
                "enabled": True,
                "upload_on_miss": True,
                "transfers": int(transfers),
                "checkers": int(checkers),
                "tpslimit": int(tpslimit),
                "bwlimit": str(bwlimit),
            }
        )
        cache_cfg["remote_gdrive_cache"] = remote_cfg

        remote_cache, remote_info = ub.setup_remote_gdrive_cache(
            cache_cfg,
            explicit_conf=cache_rclone_conf,
            disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache client failed to initialize")
        report["setup"]["remote_gdrive_cache"] = remote_info
        save()

        work_plan: list[tuple[Path, dict[str, Any], str]] = []
        for cpath, cfg in configs:
            dates = list(dates_override) if dates_override else list(cfg["dates"]["eval_dates"])
            for d in dates:
                work_plan.append((cpath, cfg, d))
        report["summary"]["total_items"] = len(work_plan)
        save()

        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        for cpath, cfg, date_utc in work_plan:
            t0 = time.time()
            mak_ex = cfg["making_exchange"]
            base_sym = cfg["base_symbol"]
            day_scratch = ub.SCRATCH / f"cache_{date_utc}_{mak_ex}_{base_sym}"
            day_scratch.mkdir(parents=True, exist_ok=True)
            item_entry: dict[str, Any] = {
                "config_path": str(cpath),
                "date_utc": date_utc,
                "signal_exchange": cfg["signal_exchange"],
                "making_exchange": mak_ex,
                "base_symbol": base_sym,
            }
            cache_info: dict[str, Any] | None = None
            try:
                prep = ub._fetch_and_convert_drive_day(
                    cfg=cfg,
                    date_utc=date_utc,
                    collector_config_path=collector_config_path,
                    cache_input_dir=None,
                    day_scratch=day_scratch,
                    remote_cache=remote_cache,
                    upload_to_remote_cache=True,
                    force_reconvert=force_reconvert,
                )
                cache_info = prep["cache"]
                item_entry.update(
                    {
                        "status": "complete",
                        "elapsed_s": round(time.time() - t0, 1),
                        "peak_rss_mb": ub.peak_rss_mb(),
                        "cache_hit": bool(cache_info["cache_hit"]),
                        "cache_reason": cache_info["reason"],
                        "cache_key": cache_info["cache_key"],
                        "remote_fetch": cache_info.get("remote_fetch"),
                        "remote_upload": cache_info.get("remote_upload"),
                        "qa_and_data": prep["qa_and_data"],
                        "contract_provenance": prep["contract_provenance"],
                    }
                )
            except Exception as exc:
                item_entry.update(
                    {
                        "status": "failed",
                        "elapsed_s": round(time.time() - t0, 1),
                        "error": f"{type(exc).__name__}: {exc}"[:2000],
                        "trace": traceback.format_exc()[-3000:],
                    }
                )
                report["summary"]["failed_items"] += 1
                print("CONVERT_CACHE_FAILED", date_utc, mak_ex, base_sym, item_entry["error"], flush=True)
            finally:
                # Immediately delete all temporary local raw & NPZ files after upload & verification
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()
                item_entry["local_temp_cleaned"] = not day_scratch.exists()

            if item_entry.get("status") == "complete" and cache_info is not None:
                if verify_reuse_after_upload:
                    reuse_scratch = ub.SCRATCH / f"reuse_verify_{date_utc}_{mak_ex}_{base_sym}"
                    reuse_scratch.mkdir(parents=True, exist_ok=True)
                    t_reuse = time.time()
                    try:
                        reuse_prep = ub._fetch_and_convert_drive_day(
                            cfg=cfg,
                            date_utc=date_utc,
                            collector_config_path=collector_config_path,
                            cache_input_dir=None,
                            day_scratch=reuse_scratch,
                            remote_cache=remote_cache,
                            upload_to_remote_cache=False,
                            force_reconvert=False,
                        )
                        rcache = reuse_prep["cache"]
                        rqa = reuse_prep["qa_and_data"]
                        reuse_ok = (
                            bool(rcache["cache_hit"])
                            and rcache["reason"] == "remote_cache_hit_verified"
                            and rcache["cache_key"] == cache_info["cache_key"]
                            and float(rqa["download_elapsed_s"]) == 0.0
                            and float(rqa["convert_elapsed_s"]) == 0.0
                        )
                        item_entry["reuse_verification"] = {
                            "ok": reuse_ok,
                            "elapsed_s": round(time.time() - t_reuse, 1),
                            "cache_hit": bool(rcache["cache_hit"]),
                            "cache_reason": rcache["reason"],
                            "cache_key": rcache["cache_key"],
                            "raw_download_elapsed_s": rqa["download_elapsed_s"],
                            "convert_elapsed_s": rqa["convert_elapsed_s"],
                            "remote_fetch": rcache.get("remote_fetch"),
                        }
                        if not reuse_ok:
                            raise RuntimeError(f"reuse verification did not hit remote cache cleanly: {rcache['reason']}")
                        report["summary"]["reuse_verifications_passed"] += 1
                    except Exception as exc:
                        item_entry["status"] = "failed"
                        item_entry["reuse_verification"] = {
                            "ok": False,
                            "elapsed_s": round(time.time() - t_reuse, 1),
                            "error": f"{type(exc).__name__}: {exc}"[:1500],
                        }
                        report["summary"]["failed_items"] += 1
                    finally:
                        shutil.rmtree(reuse_scratch, ignore_errors=True)
                        gc.collect()
                        if isinstance(item_entry.get("reuse_verification"), dict):
                            item_entry["reuse_verification"]["reuse_temp_cleaned"] = not reuse_scratch.exists()

                if item_entry.get("status") == "complete":
                    report["summary"]["completed_items"] += 1
                    if cache_info["cache_hit"]:
                        report["summary"]["cache_hits"] += 1
                    else:
                        report["summary"]["converted_and_uploaded"] += 1

            report["items"].append(item_entry)
            save()

        all_ok = (
            report["summary"]["completed_items"] == report["summary"]["total_items"]
            and report["summary"]["failed_items"] == 0
        )
        report["status"] = "complete" if all_ok else "failed"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["summary"]["all_items_complete"] = all_ok
        report["summary"]["disk_free_gib"] = {
            p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
            for p in ("/kaggle/working", "/tmp") if Path(p).exists()
        }
        save()
        print("CONVERT_AND_CACHE_DONE", json.dumps(report["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(f"convert_and_cache had {report['summary']['failed_items']} failed item(s)")
        return report
    except Exception as exc:
        if report.get("status") != "failed":
            report["status"] = "failed"
            report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            report["error"] = f"{type(exc).__name__}: {exc}"[:2000]
            report["trace"] = traceback.format_exc()[-4000:]
            save()
        raise
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", action="append", default=[],
                    help="Experiment config JSON path (may be specified multiple times)")
    ap.add_argument("--batch-config", default="",
                    help="Optional batch config JSON path (converts all listed experiments without running backtest)")
    ap.add_argument("--dates", nargs="*", default=None,
                    help="Optional explicit UTC dates (YYYY-MM-DD ...) overriding eval_dates")
    ap.add_argument("--force-reconvert", action="store_true",
                    help="Bypass existing cache and force fresh conversion + upload")
    ap.add_argument("--verify-reuse-after-upload", action="store_true",
                    help="After temp cleanup, re-fetch from gdrive_cache into a fresh dir to verify cache reuse")
    ap.add_argument("--transfers", type=int, default=1)
    ap.add_argument("--checkers", type=int, default=2)
    ap.add_argument("--tpslimit", type=int, default=2)
    ap.add_argument("--bwlimit", default="10M")
    ap.add_argument("--cache-rclone-conf", type=Path, default=None)
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    args = ap.parse_args(argv)

    config_paths: list[Path] = []
    if args.batch_config:
        bpath = ub._resolve_config_path(args.batch_config)
        bspec = json.loads(bpath.read_text(encoding="utf-8"))
        for item in bspec.get("experiments") or ():
            config_paths.append(ub._resolve_config_path(str(item["config"])))
        dates_override = args.dates or ([str(bspec["date_utc"])] if bspec.get("date_utc") else None)
    else:
        raw_cfgs = list(args.config) or ["configs/tokyo_l2_20261123_gate_btc.json"]
        config_paths = [ub._resolve_config_path(c) for c in raw_cfgs]
        dates_override = args.dates

    run_convert_and_cache(
        config_paths,
        dates_override=dates_override,
        out_dir=args.out_dir,
        cache_rclone_conf=args.cache_rclone_conf,
        collector_config_path=args.collector_config,
        force_reconvert=args.force_reconvert,
        verify_reuse_after_upload=args.verify_reuse_after_upload,
        transfers=args.transfers,
        checkers=args.checkers,
        tpslimit=args.tpslimit,
        bwlimit=args.bwlimit,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
