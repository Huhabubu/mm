#!/usr/bin/env python3
"""Standalone daily NPZ conversion, throttled upload to `gdrive_cache`, verification, reuse & cleanup.

Does NOT run any strategy backtest (`backtest_executed: false`).
Strictly preserves the read-only `[qa]` raw-data connection (`scope=drive.readonly`)
and uses the isolated `[gdrive_cache]` OAuth remote (`scope=drive.file`) with initial
upload throttling `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import gc
import hashlib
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


def _validate_reloaded_npz_bundle(cache_dir: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    """Actually open every downloaded NPZ artifact and verify dtype, row count, units, sides, and HBT event order."""
    import numpy as np
    from hftbacktest import (
        BUY_EVENT,
        DEPTH_CLEAR_EVENT,
        DEPTH_EVENT,
        DEPTH_SNAPSHOT_EVENT,
        SELL_EVENT,
        TRADE_EVENT,
        event_dtype,
    )
    from hftbacktest.data.validation import validate_event_order

    checks: dict[str, Any] = {}
    for kind, info in sorted((manifest.get("artifacts") or {}).items()):
        fpath = Path(cache_dir) / str(info["file"])
        with np.load(fpath, allow_pickle=False) as z:
            if kind == "follower_l2_hbt":
                data = z["data"]
                if data.dtype != event_dtype:
                    raise ValueError(f"{fpath.name}: dtype {data.dtype} != official event_dtype")
                if int(len(data)) != int(info["rows"]):
                    raise ValueError(f"{fpath.name}: rows {len(data)} != manifest {info['rows']}")
                validate_event_order(data)
                ev = data["ev"].astype(np.uint64)
                ev_kind = ev & np.uint64(0xFF)
                snap_mask = ev_kind == np.uint64(DEPTH_SNAPSHOT_EVENT)
                depth_mask = ev_kind == np.uint64(DEPTH_EVENT)
                trade_mask = ev_kind == np.uint64(TRADE_EVENT)
                clear_mask = ev_kind == np.uint64(DEPTH_CLEAR_EVENT)
                buy_trades = int(np.sum(trade_mask & ((ev & np.uint64(BUY_EVENT)) != 0)))
                sell_trades = int(np.sum(trade_mask & ((ev & np.uint64(SELL_EVENT)) != 0)))
                snap_rows = int(np.sum(snap_mask))
                depth_rows = int(np.sum(depth_mask))
                trade_rows = int(np.sum(trade_mask))
                clear_rows = int(np.sum(clear_mask))
                if snap_rows == 0:
                    raise ValueError(f"{fpath.name}: missing DEPTH_SNAPSHOT_EVENT rows")
                non_clear = ~clear_mask
                if bool(np.any(non_clear)):
                    px = data["px"][non_clear]
                    qty = data["qty"][non_clear]
                    if bool(np.any(~np.isfinite(px) | (px <= 0.0))):
                        raise ValueError(f"{fpath.name}: non-positive or non-finite price on non-clear HBT event")
                    if bool(np.any(~np.isfinite(qty) | (qty < 0.0))):
                        raise ValueError(f"{fpath.name}: negative or non-finite qty on non-clear HBT event")
                if trade_rows > 0:
                    tqty = data["qty"][trade_mask]
                    if bool(np.any(~np.isfinite(tqty) | (tqty <= 0.0))):
                        raise ValueError(f"{fpath.name}: non-positive trade qty")
                exch_ts = data["exch_ts"]
                local_ts = data["local_ts"]
                valid_both_ts = (exch_ts > 0) & (local_ts > 0)
                exch_ahead = int(np.sum(valid_both_ts & (exch_ts > local_ts)))
                first_snap_local_ts = int(local_ts[snap_mask][0]) if snap_rows else None
                checks[kind] = {
                    "ok": True,
                    "rows": int(len(data)),
                    "event_order_valid": True,
                    "snapshot_rows": snap_rows,
                    "depth_delta_rows": depth_rows,
                    "trade_rows": trade_rows,
                    "buy_trade_rows": buy_trades,
                    "sell_trade_rows": sell_trades,
                    "clear_rows": clear_rows,
                    "first_snapshot_local_ts_ns": first_snap_local_ts,
                    "exch_ahead_of_local_rows": exch_ahead,
                    "px_min": float(data["px"][non_clear].min()) if bool(np.any(non_clear)) else None,
                    "px_max": float(data["px"][non_clear].max()) if bool(np.any(non_clear)) else None,
                }
            else:
                cols = list(z.files)
                rows = int(len(z[cols[0]])) if cols else 0
                if rows != int(info["rows"]):
                    raise ValueError(f"{fpath.name}: rows {rows} != manifest {info['rows']}")
                extra: dict[str, Any] = {}
                if "local_ts_ns" in z.files and rows > 0:
                    ts = z["local_ts_ns"]
                    if str(ts.dtype) != "int64":
                        raise ValueError(f"{fpath.name}: local_ts_ns dtype {ts.dtype} != int64")
                    if bool(np.any(ts[1:] < ts[:-1])):
                        raise ValueError(f"{fpath.name}: local_ts_ns not non-decreasing")
                    extra["first_local_ts_ns"] = int(ts[0])
                    extra["last_local_ts_ns"] = int(ts[-1])
                if {"bid_px", "ask_px", "bid_qty", "ask_qty", "mid_px"}.issubset(z.files) and rows > 0:
                    bp = z["bid_px"]
                    ap = z["ask_px"]
                    bq = z["bid_qty"]
                    aq = z["ask_qty"]
                    mp = z["mid_px"]
                    if bool(np.any(~np.isfinite(bp) | ~np.isfinite(ap) | (bp <= 0.0) | (ap <= bp))):
                        raise ValueError(f"{fpath.name}: invalid or crossed BBO prices")
                    if bool(np.any(~np.isfinite(bq) | ~np.isfinite(aq) | (bq <= 0.0) | (aq <= 0.0))):
                        raise ValueError(f"{fpath.name}: non-positive BBO quantities")
                    if bool(np.any(np.abs(mp - 0.5 * (bp + ap)) > 1e-8 * np.maximum(1.0, mp))):
                        raise ValueError(f"{fpath.name}: mid_px != 0.5*(bid_px + ask_px)")
                    extra["mid_min"] = float(mp.min())
                    extra["mid_max"] = float(mp.max())
                checks[kind] = {"ok": True, "rows": rows, "columns": cols, **extra}
    return checks


def run_decoupled_convert_and_cache(
    config_paths: list[Path],
    *,
    dates_override: list[str] | None = None,
    out_dir: Path = ub.WORK,
    cache_rclone_conf: Path | None = None,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    tier: str = "formal",
    eligibility_status: str = "formal_eligible",
    audit_digest: str = "",
    force_reconvert: bool = False,
    verify_reuse_after_upload: bool = True,
    allow_known_gaps: bool = False,
    transfers: int = 1,
    checkers: int = 2,
    tpslimit: int = 2,
    bwlimit: str = "10M",
    skip_kaggle_setup: bool = False,
) -> dict[str, Any]:
    """Convert & persist decoupled per-exchange v2 NPZ caches (`converted_hbt/<exchange>/<sym>/<date>/<key>`)."""
    from concurrent.futures import ThreadPoolExecutor
    import hashlib
    import importlib

    ub._ensure_sys_path()
    from tokyo_l2_bt_cache import (
        CACHE_SCHEMA_V2,
        compute_exchange_cache_key,
        converter_code_sha256,
        source_partitions_digest,
        write_exchange_cache_manifest,
    )
    from tokyo_l2_bt_fetch import WINDOWS_PER_DAY_15M, _safe_rel, day_start_s, fetch_meta, find_day_report
    from tokyo_l2_exchange_adapters import (
        contract_spec_digest,
        load_live_contract_from_meta,
        normalize_contract_spec,
        to_native_symbol,
    )
    from tokyo_l2_experiment_config import load_experiment_config

    if tier == "formal" and allow_known_gaps:
        raise ValueError("allow_known_gaps=True is strictly forbidden in formal cache tier")
    if not config_paths:
        raise ValueError("at least one config path is required")
    configs = [(p, load_experiment_config(p)) for p in config_paths]

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "convert_and_cache_report.json"

    report: dict[str, Any] = {
        "task": "tokyo_l2_convert_and_cache_v2_decoupled",
        "schema": CACHE_SCHEMA_V2,
        "tier": tier,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "backtest_executed": False,
        "readonly_raw_config_modified": False,
        "setup": {},
        "items": [],
        "summary": {
            "total_exchange_entries": 0,
            "completed_entries": 0,
            "cache_hits": 0,
            "converted_and_uploaded": 0,
            "reuse_verifications_passed": 0,
            "failed_entries": 0,
            "total_remote_bytes": 0,
        },
    }

    def save() -> None:
        report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8")

    save()
    try:
        dep_versions: dict[str, Any] = {}
        if not skip_kaggle_setup:
            setup_info = ub.setup_kaggle_env()
            importlib.invalidate_caches()
            report["setup"] = setup_info
            dep_versions = dict(setup_info)
        dep_versions["collector_sha"] = "78f7a69ac070cdb1d823e93a871b0801c4a1e3b7"

        import hourly_incremental_qa as archive
        from tokyo_l2_bt_stream_convert import MultiSymbolBinanceBBOExtractor, StreamConverter, frozen_sort_key

        cache_cfg = dict(configs[0][1]["cache"])
        remote_cfg = dict(cache_cfg.get("remote_gdrive_cache") or {})
        remote_cfg.update({
            "enabled": True, "upload_on_miss": True,
            "transfers": int(transfers), "checkers": int(checkers),
            "tpslimit": int(tpslimit), "bwlimit": str(bwlimit),
        })
        cache_cfg["remote_gdrive_cache"] = remote_cfg
        remote_cache, remote_info = ub.setup_remote_gdrive_cache(
            cache_cfg, explicit_conf=cache_rclone_conf, disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache client failed to initialize")
        report["setup"]["remote_gdrive_cache"] = remote_info
        save()

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        scripts_dir = Path(sys.modules["tokyo_l2_bt_stream_convert"].__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])

        qa_prov = {}
        prov_path = ub.QA_PROTOCOL / "provenance.json"
        if prov_path.is_file():
            qa_prov = json.loads(prov_path.read_text(encoding="utf-8"))

        # Deduplicate work entries across configs: signal_bbo first, then maker_market
        seen_entries: set[tuple[str, str, str, str]] = set()
        entries_plan: list[dict[str, Any]] = []
        for cpath, cfg in configs:
            dates = list(dates_override) if dates_override else list(cfg["dates"]["eval_dates"])
            for d in dates:
                if d >= "2026-11-30":
                    raise ValueError(f"Date {d!r} >= 2026-11-30 is strictly forbidden (Nov 30 independent holdout)")
                sig_k = (d, cfg["signal_exchange"], "signal_bbo", cfg["base_symbol"])
                if sig_k not in seen_entries:
                    seen_entries.add(sig_k)
                    entries_plan.append({
                        "date_utc": d, "exchange": cfg["signal_exchange"], "cache_role": "signal_bbo",
                        "base_symbol": cfg["base_symbol"], "cfg": cfg, "config_path": str(cpath),
                    })
                mak_k = (d, cfg["making_exchange"], "maker_market", cfg["base_symbol"])
                if mak_k not in seen_entries:
                    seen_entries.add(mak_k)
                    entries_plan.append({
                        "date_utc": d, "exchange": cfg["making_exchange"], "cache_role": "maker_market",
                        "base_symbol": cfg["base_symbol"], "cfg": cfg, "config_path": str(cpath),
                    })

        report["summary"]["total_exchange_entries"] = len(entries_plan)
        save()
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)

        for entry in entries_plan:
            t0 = time.time()
            date_utc = entry["date_utc"]
            exchange = entry["exchange"]
            role = entry["cache_role"]
            base_sym = entry["base_symbol"]
            cfg = entry["cfg"]
            conv_ver = str(cfg["cache"]["converter_version"]) + "_v2"
            day_scratch = ub.SCRATCH / f"v2_{date_utc}_{exchange}_{base_sym}"
            day_scratch.mkdir(parents=True, exist_ok=True)
            item: dict[str, Any] = {
                "date_utc": date_utc, "exchange": exchange, "cache_role": role,
                "base_symbol": base_sym, "tier": tier, "converter_version": conv_ver,
            }
            try:
                day_start_sec = day_start_s(date_utc)
                day_start_ns = day_start_sec * ub.NS
                run_id = ""
                if ub.QA_DAYS.is_dir():
                    try:
                        rpath = find_day_report(ub.QA_DAYS, date_utc, None)
                        run_id = str(json.loads(rpath.read_text(encoding="utf-8")).get("run_id") or "")
                    except Exception:
                        run_id = ""

                candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
                    ub.REMOTE, collector_cfg, since_date=date_utc, since_start_s=day_start_sec,
                    run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
                )
                if disc_mode != "archive_manifest_index":
                    raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")
                chosen = sorted(
                    [c for c in candidates if c["exchange"] == exchange and c["date_utc"] == date_utc],
                    key=lambda x: str(x["window_id"]),
                )
                if len(chosen) != WINDOWS_PER_DAY_15M:
                    raise RuntimeError(f"{exchange} {date_utc}: found {len(chosen)} windows, need {WINDOWS_PER_DAY_15M}")

                src_sha = source_partitions_digest(chosen)
                win_revs = {
                    str(c["window_id"]): str((qa_prov.get("window_archive_revisions") or {}).get(str(c["window_id"])) or "")
                    for c in chosen
                }
                arch_rev_digest = hashlib.sha256(
                    json.dumps(sorted(win_revs.items()), separators=(",", ":")).encode("utf-8")
                ).hexdigest()

                meta_root = day_scratch / "meta_root"
                meta_root.mkdir(parents=True, exist_ok=True)
                fetch_meta(ub.REMOTE, date_utc, (exchange,), meta_root)

                contract_spec = None
                contract_spec_sha = ""
                contract_prov = None
                if role == "maker_market":
                    native = to_native_symbol(exchange, base_sym)
                    cspec_cfg = cfg["contract_spec"]
                    if cspec_cfg["mode"] == "explicit":
                        contract_spec = normalize_contract_spec(cspec_cfg["explicit"])
                        contract_spec_sha = contract_spec_digest(contract_spec)
                        contract_prov = {"mode": "explicit", "spec_sha256": contract_spec_sha}
                    else:
                        live = load_live_contract_from_meta(
                            ub.REMOTE, meta_root / "meta", exchange, native, day_start_ns,
                            quote_tick_mult=int(cspec_cfg.get("quote_tick_mult", 1)),
                            hbt_tick_size_override=cspec_cfg.get("hbt_tick_size_override"),
                        )
                        contract_spec = live["contract"]
                        contract_spec_sha = str(live["spec_sha256"])
                        contract_prov = {
                            "mode": "auto_live", "meta_file": live["meta_file"],
                            "reply_wall_ns": live["reply_wall_ns"], "raw_sha256": live["raw_sha256"],
                            "spec_sha256": contract_spec_sha,
                        }

                qa_binding = {
                    "qa_state_sha": qa_prov.get("qa_state_sha", ""),
                    "qa_rules_main_sha": qa_prov.get("qa_rules_main_sha", ""),
                    "expected_protocol_rules_sha": qa_prov.get("expected_protocol_rules_sha", ""),
                    "run_id": run_id or index_run_id,
                    "audit_digest": audit_digest,
                    "eligibility_status": eligibility_status,
                }
                cache_key = compute_exchange_cache_key(
                    exchange=exchange, cache_role=role, base_symbol=base_sym,
                    date_utc=date_utc, source_sha256=src_sha, converter_sha256=conv_sha,
                    converter_version=conv_ver, contract_spec_sha256=contract_spec_sha, tier=tier,
                )
                item["cache_key"] = cache_key
                item["source_sha256"] = src_sha
                item["archive_revision_digest"] = arch_rev_digest
                item["compressed_bytes"] = sum(int(c.get("data_bytes") or 0) for c in chosen)

                # Check if already present in remote cache (unless force_reconvert)
                converted_dir = day_scratch / "converted" / cache_key
                cache_hit = False
                remote_fetch_stats = None
                manifest: dict[str, Any] | None = None
                if not force_reconvert:
                    ok_r, r_reason, r_man, r_stats = remote_cache.try_fetch_verified_exchange_cache(
                        converted_dir,
                        exchange=exchange, cache_role=role, base_symbol=base_sym,
                        date_utc=date_utc, source_sha256=src_sha, converter_sha256=conv_sha,
                        converter_version=conv_ver, contract_spec_sha256=contract_spec_sha, tier=tier,
                    )
                    remote_fetch_stats = r_stats
                    if ok_r and r_man is not None:
                        cache_hit = True
                        manifest = r_man
                        item["cache_reason"] = r_reason
                        item["npz_validation"] = _validate_reloaded_npz_bundle(converted_dir, manifest)

                dl_s = 0.0
                cv_s = 0.0
                upload_info = None
                if not cache_hit:
                    converted_dir.mkdir(parents=True, exist_ok=True)
                    parts_dir = day_scratch / "parts"
                    raw_stage = day_scratch / "raw_stage"
                    parts_dir.mkdir(parents=True, exist_ok=True)
                    raw_stage.mkdir(parents=True, exist_ok=True)
                    batch_w = int(cfg["execution"].get("batch_windows", 8))
                    dl_w = int(cfg["execution"].get("download_workers", 8))

                    def dl_one(c: dict[str, Any]):
                        rel_m = _safe_rel(c["source_manifest"], "raw")
                        rel_d = _safe_rel(c["source_data"], "raw")
                        mpath, dpath = raw_stage / rel_m, raw_stage / rel_d
                        mpath.parent.mkdir(parents=True, exist_ok=True)
                        archive._download_with_retry(ub.REMOTE, str(rel_m), mpath, retries=3, sleeper=time.sleep)
                        archive._download_with_retry(ub.REMOTE, str(rel_d), dpath, retries=3, sleeper=time.sleep)
                        mf = json.loads(mpath.read_bytes())
                        archive._verify_three_way_index_manifest_data(
                            cand=c, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=(run_id or None),
                        )
                        return dpath, mpath, frozen_sort_key(mf, dpath)

                    if role == "signal_bbo":
                        extractor = MultiSymbolBinanceBBOExtractor([base_sym], config=collector_cfg, coverage_date=date_utc)
                        for b0 in range(0, len(chosen), batch_w):
                            t_dl = time.time()
                            with ThreadPoolExecutor(max_workers=dl_w) as pool:
                                dls = list(pool.map(dl_one, chosen[b0 : b0 + batch_w]))
                            dl_s += time.time() - t_dl
                            dls.sort(key=lambda x: x[2])
                            t_cv = time.time()
                            for dpath, mpath, _ in dls:
                                extractor.process_partition(dpath, mpath, parts_dir)
                                if dpath.exists():
                                    dpath.unlink()
                            cv_s += time.time() - t_cv
                        t_fin = time.time()
                        sr = extractor.finalize(
                            parts_dir, converted_dir, meta_root / "meta", date_utc,
                            diagnostic_allow_known_gaps=allow_known_gaps,
                        )
                        cv_s += time.time() - t_fin
                        if sr["status"] not in ("ok", "ok_with_known_gaps"):
                            raise RuntimeError(f"signal_bbo conversion blocked ({sr['status']}): {sr.get('failed_items')}")
                        art_info = sr["artifacts"][base_sym]
                        artifacts_spec = {
                            "binance_bbo": {"file": art_info["path"], "rows": art_info["rows"], "sha256": art_info["sha256"]},
                        }
                        manifest = write_exchange_cache_manifest(
                            converted_dir,
                            exchange=exchange, cache_role=role, base_symbol=base_sym, date_utc=date_utc,
                            source_sha256=src_sha, source_partition_count=len(chosen),
                            converter_sha256=conv_sha, converter_version=conv_ver,
                            artifacts_spec=artifacts_spec, report_file="binance_bbo_report.json",
                            stream_status=sr["status"], tier=tier,
                            archive_revision_digest=arch_rev_digest, dependency_versions=dep_versions,
                            qa_binding=qa_binding, eligibility_status=eligibility_status,
                        )
                    else:
                        native = to_native_symbol(exchange, base_sym)
                        conv = StreamConverter(
                            native, config=collector_cfg, coverage_date=date_utc,
                            making_exchange=exchange, include_leader=False,
                        )
                        for b0 in range(0, len(chosen), batch_w):
                            t_dl = time.time()
                            with ThreadPoolExecutor(max_workers=dl_w) as pool:
                                dls = list(pool.map(dl_one, chosen[b0 : b0 + batch_w]))
                            dl_s += time.time() - t_dl
                            dls.sort(key=lambda x: x[2])
                            t_cv = time.time()
                            for dpath, mpath, _ in dls:
                                conv.process_partition(dpath, mpath, parts_dir, progress_every=0)
                                if dpath.exists():
                                    dpath.unlink()
                            cv_s += time.time() - t_cv
                        t_fin = time.time()
                        sr = conv.finalize(
                            parts_dir, converted_dir, meta_root / "meta", date_utc,
                            diagnostic_allow_known_gaps=allow_known_gaps,
                        )
                        cv_s += time.time() - t_fin
                        if sr["status"] not in ("ok", "ok_with_known_gaps"):
                            raise RuntimeError(f"maker_market conversion blocked ({sr['status']}): {sr.get('failed_items')}")
                        cspec_path = converted_dir / "contract_spec.json"
                        cspec_path.write_text(
                            json.dumps({"contract": contract_spec, "provenance": contract_prov}, indent=2, sort_keys=True) + "\n",
                            encoding="utf-8",
                        )
                        artifacts_spec = {
                            str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]}
                            for a in sr.get("artifacts", [])
                        }
                        manifest = write_exchange_cache_manifest(
                            converted_dir,
                            exchange=exchange, cache_role=role, base_symbol=base_sym, date_utc=date_utc,
                            source_sha256=src_sha, source_partition_count=len(chosen),
                            converter_sha256=conv_sha, converter_version=conv_ver,
                            artifacts_spec=artifacts_spec, report_file="stream_report.json",
                            stream_status=sr["status"], tier=tier,
                            contract_spec_sha256=contract_spec_sha, contract_spec_file="contract_spec.json",
                            contract_spec_summary=contract_spec,
                            archive_revision_digest=arch_rev_digest, dependency_versions=dep_versions,
                            qa_binding=qa_binding, eligibility_status=eligibility_status,
                        )

                    item["npz_validation_pre_upload"] = _validate_reloaded_npz_bundle(converted_dir, manifest)
                    upload_info = remote_cache.upload_and_verify_exchange_cache_dir(converted_dir, manifest=manifest)
                    item["cache_reason"] = "converted_and_uploaded_v2"
                    item["stream_status"] = manifest["stream_status"]
                    item["stream_exch_ahead_of_local"] = sr.get("exch_ahead_of_local")
                    item["stream_order_diagnostics"] = sr.get("order_diagnostics")
                    item["stream_event_histogram"] = sr.get("hbt_event_types") or sr.get("event_histogram")
                    item["stream_hbt_time_range"] = sr.get("hbt_time_range")

                item.update({
                    "status": "complete",
                    "cache_hit": cache_hit,
                    "download_elapsed_s": round(dl_s, 2),
                    "convert_elapsed_s": round(cv_s, 2),
                    "elapsed_s": round(time.time() - t0, 2),
                    "peak_rss_mb": ub.peak_rss_mb(),
                    "remote_fetch": remote_fetch_stats,
                    "remote_upload": upload_info,
                    "manifest": manifest,
                })
            except Exception as exc:
                item.update({
                    "status": "failed",
                    "elapsed_s": round(time.time() - t0, 2),
                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                    "trace": traceback.format_exc()[-3000:],
                })
                report["summary"]["failed_entries"] += 1
            finally:
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()
                item["local_temp_cleaned"] = not day_scratch.exists()

            if item.get("status") == "complete" and item.get("manifest") is not None:
                man = item["manifest"]
                if verify_reuse_after_upload:
                    reuse_dir = ub.SCRATCH / f"reuse_v2_{date_utc}_{exchange}_{base_sym}"
                    t_re = time.time()
                    try:
                        ok_re, re_reason, re_man, re_stats = remote_cache.try_fetch_verified_exchange_cache(
                            reuse_dir,
                            exchange=exchange, cache_role=role, base_symbol=base_sym, date_utc=date_utc,
                            source_sha256=man["source_sha256"], converter_sha256=man["converter_sha256"],
                            converter_version=man["converter_version"],
                            contract_spec_sha256=man.get("contract_spec_sha256") or "", tier=tier,
                        )
                        if not ok_re or re_man is None:
                            raise RuntimeError(f"v2 reuse fetch failed: {re_reason}")
                        npz_check = _validate_reloaded_npz_bundle(reuse_dir, re_man)
                        item["reuse_verification"] = {
                            "ok": True, "elapsed_s": round(time.time() - t_re, 2),
                            "cache_reason": re_reason, "remote_fetch": re_stats,
                            "npz_validation": npz_check,
                        }
                        report["summary"]["reuse_verifications_passed"] += 1
                    except Exception as exc:
                        item["status"] = "failed"
                        item["reuse_verification"] = {"ok": False, "error": f"{type(exc).__name__}: {exc}"[:1500]}
                        report["summary"]["failed_entries"] += 1
                    finally:
                        shutil.rmtree(reuse_dir, ignore_errors=True)
                        gc.collect()
                        if isinstance(item.get("reuse_verification"), dict):
                            item["reuse_verification"]["reuse_temp_cleaned"] = not reuse_dir.exists()

                if item.get("status") == "complete":
                    report["summary"]["completed_entries"] += 1
                    if item["cache_hit"]:
                        report["summary"]["cache_hits"] += 1
                        report["summary"]["total_remote_bytes"] += int((item.get("remote_fetch") or {}).get("downloaded_bytes") or 0)
                    else:
                        report["summary"]["converted_and_uploaded"] += 1
                        report["summary"]["total_remote_bytes"] += int((item.get("remote_upload") or {}).get("total_bytes") or 0)

            report["items"].append(item)
            save()

        all_ok = (
            report["summary"]["completed_entries"] == report["summary"]["total_exchange_entries"]
            and report["summary"]["failed_entries"] == 0
        )
        report["status"] = "complete" if all_ok else "failed"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["summary"]["all_entries_complete"] = all_ok
        report["summary"]["disk_free_gib"] = {
            p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
            for p in ("/kaggle/working", "/tmp") if Path(p).exists()
        }
        save()
        print("CONVERT_AND_CACHE_V2_DONE", json.dumps(report["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(f"decoupled convert_and_cache had {report['summary']['failed_entries']} failed entry(s)")
        return report
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def _sanitize_report_secrets(obj: Any) -> Any:
    """Redact Google Drive folder IDs from setup/credential metadata before persisting reports."""
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k in ("root_folder_id", "expected_folder_id") and isinstance(v, str) and v:
                out[k] = "<REDACTED_GDRIVE_CACHE_FOLDER_ID>"
            else:
                out[k] = _sanitize_report_secrets(v)
        return out
    if isinstance(obj, list):
        return [_sanitize_report_secrets(x) for x in obj]
    return obj


def _is_audited_bounded_gap_formal_ok(stream_report: dict[str, Any]) -> bool:
    """True iff stream_report is `ok` OR has ONLY documented bounded GAP_START/GAP_END intervals (no clock/loss/book errors)."""
    st = str(stream_report.get("status") or "")
    if st == "ok":
        return True
    if st != "ok_with_known_gaps":
        return False
    failed = list(stream_report.get("failed_items") or [])
    if failed != ["complete_day_gap_or_uncertified_clock"]:
        return False
    label_date = str(stream_report.get("label_date") or "")
    chrony = stream_report.get("chrony_uncertified_samples") or {}
    if chrony.get(label_date):
        return False
    if stream_report.get("local_loss_partitions"):
        return False
    if stream_report.get("unrebuildable_depth_intervals"):
        return False
    return True


def _write_batch_inventory_csv(items: list[dict[str, Any]], csv_path: Path) -> None:
    import csv

    fields = [
        "date_utc", "exchange", "cache_role", "base_symbol", "tier", "status", "cache_hit",
        "cache_reason", "stream_status", "eligibility_status", "cache_key", "remote_dir",
        "total_bytes", "reuse_verified", "cross_day_mode", "cross_day_seed_sha256",
        "download_elapsed_s", "convert_elapsed_s", "finalize_elapsed_s", "upload_elapsed_s",
        "reuse_elapsed_s", "peak_rss_mb", "error",
    ]
    with Path(csv_path).open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        for it in items:
            ru = it.get("remote_upload") or {}
            rf = it.get("remote_fetch") or {}
            rv = it.get("reuse_verification") or {}
            w.writerow({
                "date_utc": it.get("date_utc", ""),
                "exchange": it.get("exchange", ""),
                "cache_role": it.get("cache_role", ""),
                "base_symbol": it.get("base_symbol", ""),
                "tier": it.get("tier", ""),
                "status": it.get("status", ""),
                "cache_hit": it.get("cache_hit", ""),
                "cache_reason": it.get("cache_reason", ""),
                "stream_status": it.get("stream_status", ""),
                "eligibility_status": it.get("eligibility_status", ""),
                "cache_key": it.get("cache_key", ""),
                "remote_dir": ru.get("remote_dir") or rf.get("remote_dir") or "",
                "total_bytes": ru.get("total_bytes") or rf.get("downloaded_bytes") or 0,
                "reuse_verified": bool(rv.get("ok")) if isinstance(rv, dict) else False,
                "cross_day_mode": it.get("cross_day_mode", ""),
                "cross_day_seed_sha256": it.get("cross_day_seed_sha256", ""),
                "download_elapsed_s": it.get("download_elapsed_s", 0.0),
                "convert_elapsed_s": it.get("convert_elapsed_s", 0.0),
                "finalize_elapsed_s": it.get("finalize_elapsed_s", 0.0),
                "upload_elapsed_s": ru.get("upload_elapsed_s", 0.0),
                "reuse_elapsed_s": rv.get("elapsed_s", 0.0) if isinstance(rv, dict) else 0.0,
                "peak_rss_mb": it.get("peak_rss_mb", ""),
                "error": it.get("error", ""),
            })


def run_grouped_batch_convert_and_cache(
    *,
    dates: list[str],
    exchanges: list[str] | tuple[str, ...] = ("binance_futures", "bybit_linear"),
    symbols: list[str] | tuple[str, ...] = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI"),
    out_dir: Path = ub.WORK,
    cache_rclone_conf: Path | None = None,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    audit_digest: str = "unified_7day_final_e2b8c52b",
    converter_version_base: str = "stream_convert_v3",
    seed_export_dates: set[str] | None = None,
    seed_consume_map: dict[str, str] | None = None,
    allow_bounded_gaps_formal: bool = True,
    force_reconvert: bool = False,
    verify_reuse_after_upload: bool = True,
    batch_windows: int = 8,
    download_workers: int = 8,
    transfers: int = 1,
    checkers: int = 2,
    tpslimit: int = 2,
    bwlimit: str = "10M",
    skip_kaggle_setup: bool = False,
    batch_label: str = "bybit_v2_batch",
    allow_stage5c_holdout_20261130: bool = False,
) -> dict[str, Any]:
    """Grouped `(date_utc, exchange, cache_role)` multi-symbol v2 conversion & persistence scheduler.

    Downloads, verifies, and scans each exchange-day's 96 raw partitions AT MOST ONCE across
    all requested symbols, supports Bybit cross-day L2 seed export/verification/injection with
    automatic `12:00-24:00Z` diagnostic half-day fallback on continuity failure, uploads to
    `gdrive_cache` with throttled rclone, cleans local scratch, and verifies clean-dir reuse.
    """
    ub._ensure_sys_path()
    from tokyo_l2_bt_cache import (
        CACHE_SCHEMA_V2,
        compute_exchange_cache_key,
        converter_code_sha256,
        source_partitions_digest,
        write_exchange_cache_manifest,
    )
    from tokyo_l2_eligibility import assert_not_holdout_date

    ordered_dates = sorted({str(d).strip() for d in dates if str(d).strip()})
    if not ordered_dates:
        raise ValueError("dates must not be empty")
    for d in ordered_dates:
        if d >= "2026-12-01":
            raise ValueError(f"Date {d!r} >= 2026-12-01 is strictly forbidden")
        assert_not_holdout_date(
            d,
            stage5c_authorized=bool(allow_stage5c_holdout_20261130 and d == "2026-11-30"),
        )

    ordered_exchanges = [str(e).strip() for e in exchanges]
    ordered_symbols = [str(s).strip().upper() for s in symbols]
    export_set = set(seed_export_dates or ())
    consume_map = dict(seed_consume_map or {})
    conv_ver = converter_version_base if converter_version_base.endswith("_v2") else f"{converter_version_base}_v2"

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / "batch_convert_report.json"
    csv_path = out_dir / "batch_cache_inventory.csv"
    local_seeds_dir = out_dir / "cross_day_seeds"
    local_seeds_dir.mkdir(parents=True, exist_ok=True)

    t_job = time.time()
    report: dict[str, Any] = {
        "task": "tokyo_l2_grouped_batch_convert_v2",
        "batch_label": batch_label,
        "cache_schema": CACHE_SCHEMA_V2,
        "converter_version": conv_ver,
        "audit_digest": audit_digest,
        "dates": ordered_dates,
        "exchanges": ordered_exchanges,
        "symbols": ordered_symbols,
        "seed_export_dates": sorted(export_set),
        "seed_consume_map": consume_map,
        "allow_bounded_gaps_formal": bool(allow_bounded_gaps_formal),
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "setup": {},
        "cross_day_seeds_exported": {},
        "cross_day_continuity": {},
        "groups": [],
        "items": [],
        "summary": {
            "total_target_caches": len(ordered_dates) * len(ordered_exchanges) * len(ordered_symbols),
            "completed_entries": 0,
            "formal_entries": 0,
            "diagnostic_entries": 0,
            "cache_hits": 0,
            "converted_and_uploaded": 0,
            "reuse_verifications_passed": 0,
            "failed_entries": 0,
            "total_remote_bytes": 0,
            "total_raw_partitions_downloaded": 0,
            "total_raw_bytes_downloaded": 0,
            "total_raw_partition_scans": 0,
        },
    }

    def save() -> None:
        report["elapsed_s"] = round(time.time() - t_job, 1)
        report["peak_rss_mb"] = ub.peak_rss_mb()
        report_path.write_text(
            json.dumps(_sanitize_report_secrets(report), indent=2, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )
        _write_batch_inventory_csv(report["items"], csv_path)

    save()
    try:
        dep_versions: dict[str, Any] = {}
        if not skip_kaggle_setup:
            setup_info = ub.setup_kaggle_env()
            importlib.invalidate_caches()
            report["setup"]["kaggle"] = _sanitize_report_secrets(setup_info)
            dep_versions = dict(setup_info)
        dep_versions["collector_sha"] = "78f7a69ac070cdb1d823e93a871b0801c4a1e3b7"
        import hourly_incremental_qa as archive
        from tokyo_l2_bt_fetch import WINDOWS_PER_DAY_15M, _safe_rel, day_start_s, fetch_meta, find_day_report
        from tokyo_l2_bt_stream_convert import (
            MultiSymbolBinanceBBOExtractor,
            MultiSymbolFollowerConverter,
            frozen_sort_key,
            verify_cross_day_continuity_batch,
        )
        from tokyo_l2_exchange_adapters import load_live_contract_from_meta, to_native_symbol
        cache_cfg = {
            "remote_gdrive_cache": {
                "enabled": True,
                "transfers": int(transfers),
                "checkers": int(checkers),
                "tpslimit": int(tpslimit),
                "bwlimit": str(bwlimit),
            }
        }
        remote_cache, remote_info = ub.setup_remote_gdrive_cache(
            cache_cfg, explicit_conf=cache_rclone_conf, disable=False,
        )
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache client failed to initialize")
        report["setup"]["remote_gdrive_cache"] = _sanitize_report_secrets(remote_info)
        save()

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        scripts_dir = Path(sys.modules["tokyo_l2_bt_stream_convert"].__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        report["converter_sha256"] = conv_sha

        qa_prov = {}
        prov_path = ub.QA_PROTOCOL / "provenance.json"
        if prov_path.is_file():
            qa_prov = json.loads(prov_path.read_text(encoding="utf-8"))

        # In-memory cache of exported seeds within the same batch (also persisted to local_seeds_dir + gdrive_cache)
        local_seeds: dict[tuple[str, str, str], dict[str, Any]] = {}
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)

        for date_utc in ordered_dates:
            day_start_sec = day_start_s(date_utc)
            day_start_ns = day_start_sec * ub.NS
            run_id = ""
            if ub.QA_DAYS.is_dir():
                try:
                    rpath = find_day_report(ub.QA_DAYS, date_utc, None)
                    run_id = str(json.loads(rpath.read_text(encoding="utf-8")).get("run_id") or "")
                except Exception:
                    run_id = ""

            # Discover verified archive candidates ONCE per date across exchanges
            candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
                ub.REMOTE, collector_cfg, since_date=date_utc, since_start_s=day_start_sec,
                run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
            )
            if disc_mode != "archive_manifest_index":
                raise RuntimeError(f"verified archive index unavailable for {date_utc}: {disc_mode}, {warnings}")

            for exchange in ordered_exchanges:
                role = "signal_bbo" if exchange == "binance_futures" else "maker_market"
                t_grp = time.time()
                group_scratch = ub.SCRATCH / f"grp_{date_utc}_{exchange}"
                group_scratch.mkdir(parents=True, exist_ok=True)
                grp_rec: dict[str, Any] = {
                    "date_utc": date_utc,
                    "exchange": exchange,
                    "cache_role": role,
                    "symbols": list(ordered_symbols),
                    "raw_partitions_downloaded": 0,
                    "raw_bytes_downloaded": 0,
                    "raw_partition_scans": 0,
                    "download_elapsed_s": 0.0,
                    "convert_elapsed_s": 0.0,
                    "finalize_elapsed_s": 0.0,
                    "upload_elapsed_s": 0.0,
                    "reuse_verify_elapsed_s": 0.0,
                }
                try:
                    chosen = sorted(
                        [c for c in candidates if c["exchange"] == exchange and c["date_utc"] == date_utc],
                        key=lambda x: str(x["window_id"]),
                    )
                    if len(chosen) != WINDOWS_PER_DAY_15M:
                        raise RuntimeError(f"{exchange} {date_utc}: found {len(chosen)} windows, need {WINDOWS_PER_DAY_15M}")

                    src_sha = source_partitions_digest(chosen)
                    win_revs = {
                        str(c["window_id"]): str((qa_prov.get("window_archive_revisions") or {}).get(str(c["window_id"])) or "")
                        for c in chosen
                    }
                    arch_rev_digest = hashlib.sha256(
                        json.dumps(sorted(win_revs.items()), separators=(",", ":")).encode("utf-8")
                    ).hexdigest()
                    meta_root = group_scratch / "meta_root"
                    meta_root.mkdir(parents=True, exist_ok=True)
                    fetch_meta(ub.REMOTE, date_utc, (exchange,), meta_root)

                    # Resolve live contract specs for maker_market ONCE for all symbols
                    specs_by_sym: dict[str, dict[str, Any]] = {}
                    spec_sha_by_sym: dict[str, str] = {s: "" for s in ordered_symbols}
                    spec_prov_by_sym: dict[str, dict[str, Any] | None] = {s: None for s in ordered_symbols}
                    if role == "maker_market":
                        for s in ordered_symbols:
                            native = to_native_symbol(exchange, s)
                            live = load_live_contract_from_meta(
                                ub.REMOTE, meta_root / "meta", exchange, native, day_start_ns,
                                quote_tick_mult=1, hbt_tick_size_override=None,
                            )
                            specs_by_sym[s] = live["contract"]
                            spec_sha_by_sym[s] = str(live["spec_sha256"])
                            spec_prov_by_sym[s] = {
                                "mode": "auto_live",
                                "meta_file": live["meta_file"],
                                "reply_wall_ns": live["reply_wall_ns"],
                                "raw_sha256": live["raw_sha256"],
                                "spec_sha256": spec_sha_by_sym[s],
                            }

                    # Pre-downloaded partition 0 cache (for cross-day verification without re-downloading)
                    part0_stage = group_scratch / "part0_stage"
                    pre_dl_by_wid: dict[str, tuple[Path, Path, tuple]] = {}
                    raw_stage = group_scratch / "raw_stage"
                    raw_stage.mkdir(parents=True, exist_ok=True)

                    def dl_one(c: dict[str, Any]) -> tuple[Path, Path, tuple, int]:
                        wid = str(c["window_id"])
                        if wid in pre_dl_by_wid:
                            dp, mp, sk = pre_dl_by_wid.pop(wid)
                            return dp, mp, sk, 0
                        rel_m = _safe_rel(c["source_manifest"], "raw")
                        rel_d = _safe_rel(c["source_data"], "raw")
                        mpath, dpath = raw_stage / rel_m, raw_stage / rel_d
                        mpath.parent.mkdir(parents=True, exist_ok=True)
                        archive._download_with_retry(ub.REMOTE, str(rel_m), mpath, retries=3, sleeper=time.sleep)
                        archive._download_with_retry(ub.REMOTE, str(rel_d), dpath, retries=3, sleeper=time.sleep)
                        mf = json.loads(mpath.read_bytes())
                        archive._verify_three_way_index_manifest_data(
                            cand=c, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=(run_id or None),
                        )
                        return dpath, mpath, frozen_sort_key(mf, dpath), int(c.get("data_bytes") or dpath.stat().st_size)

                    # Cross-day continuity verification on partition 0 (e.g. Bybit 2026-11-24 -> 2026-11-25)
                    cross_day_by_sym: dict[str, dict[str, Any]] = {}
                    prev_seeds_by_sym: dict[str, dict[str, Any] | None] = {}
                    target_tier_by_sym: dict[str, str] = {s: "formal" for s in ordered_symbols}
                    target_elig_by_sym: dict[str, str] = {s: "tier1_formal_eligible" for s in ordered_symbols}
                    seed_sha_by_sym: dict[str, str] = {s: "" for s in ordered_symbols}
                    seed_prov_by_sym: dict[str, dict[str, Any] | None] = {s: None for s in ordered_symbols}
                    midday_fallback_by_sym: dict[str, bool] = {s: False for s in ordered_symbols}

                    if role == "maker_market" and date_utc in consume_map:
                        prev_date = str(consume_map[date_utc])
                        for s in ordered_symbols:
                            sd = local_seeds.get((exchange, prev_date, s))
                            if sd is None:
                                lpath = local_seeds_dir / f"cross_day_seed_{exchange}_{s}_{prev_date}.json"
                                if lpath.is_file():
                                    sd = json.loads(lpath.read_text(encoding="utf-8"))
                                else:
                                    ok_sd, _sd_reason, fetched_sd = remote_cache.try_fetch_verified_cross_day_seed(
                                        lpath, exchange=exchange, base_symbol=s, source_date_utc=prev_date,
                                    )
                                    if ok_sd and fetched_sd is not None:
                                        sd = fetched_sd
                            prev_seeds_by_sym[s] = sd

                        # Download partition 0 ONCE for cross-day verification and save for reuse in batch 0
                        t_p0 = time.time()
                        c0 = chosen[0]
                        rel_m0 = _safe_rel(c0["source_manifest"], "raw")
                        rel_d0 = _safe_rel(c0["source_data"], "raw")
                        part0_stage.mkdir(parents=True, exist_ok=True)
                        mp0, dp0 = part0_stage / rel_m0, part0_stage / rel_d0
                        mp0.parent.mkdir(parents=True, exist_ok=True)
                        archive._download_with_retry(ub.REMOTE, str(rel_m0), mp0, retries=3, sleeper=time.sleep)
                        archive._download_with_retry(ub.REMOTE, str(rel_d0), dp0, retries=3, sleeper=time.sleep)
                        mf0 = json.loads(mp0.read_bytes())
                        archive._verify_three_way_index_manifest_data(
                            cand=c0, manifest_path=mp0, manifest=mf0, data_path=dp0, run_id_filter=(run_id or None),
                        )
                        p0_bytes = int(c0.get("data_bytes") or dp0.stat().st_size)
                        grp_rec["download_elapsed_s"] = round(grp_rec["download_elapsed_s"] + (time.time() - t_p0), 2)
                        grp_rec["raw_partitions_downloaded"] += 1
                        grp_rec["raw_bytes_downloaded"] += p0_bytes
                        pre_dl_by_wid[str(c0["window_id"])] = (dp0, mp0, frozen_sort_key(mf0, dp0))

                        cross_day_by_sym = verify_cross_day_continuity_batch(
                            seeds_by_base=prev_seeds_by_sym,
                            target_date_utc=date_utc,
                            target_specs_by_base=specs_by_sym,
                            first_partition_data=dp0,
                            first_partition_manifest=mp0,
                            making_exchange=exchange,
                        )
                        report["cross_day_continuity"][f"{exchange}|{date_utc}"] = cross_day_by_sym
                        print(
                            "CROSS_DAY_CONTINUITY", exchange, date_utc,
                            json.dumps({s: {"passed": r["passed"], "mode": r["mode"], "reasons": r["reasons"]}
                                        for s, r in cross_day_by_sym.items()}, ensure_ascii=False),
                            flush=True,
                        )
                        for s, cres in cross_day_by_sym.items():
                            if cres["passed"] and cres["needs_seed"]:
                                target_tier_by_sym[s] = "formal"
                                target_elig_by_sym[s] = "tier1_formal_eligible_cross_day_seeded"
                                seed_sha_by_sym[s] = str(cres["seed_payload_sha256"])
                                sd = prev_seeds_by_sym[s] or {}
                                seed_prov_by_sym[s] = {
                                    "source_date_utc": prev_date,
                                    "source_sha256": str(sd.get("source_sha256") or ""),
                                    "seed_payload_sha256": seed_sha_by_sym[s],
                                    "anchor": sd.get("anchor"),
                                    "rx_seq_gap": cres.get("rx_seq_gap"),
                                    "first_depth": cres.get("first_depth"),
                                }
                            elif cres["passed"]:
                                target_tier_by_sym[s] = "formal"
                                target_elig_by_sym[s] = "tier1_formal_eligible"
                            else:
                                target_tier_by_sym[s] = "diagnostic"
                                target_elig_by_sym[s] = "diagnostic_halfday_1200_2400Z"
                                midday_fallback_by_sym[s] = True
                        save()

                    # Step 2: Check remote cache hits for all 6 symbols before downloading raw partitions
                    need_seed_export = (role == "maker_market" and date_utc in export_set)
                    missing_symbols: list[str] = []
                    hit_items_by_sym: dict[str, dict[str, Any]] = {}
                    for s in ordered_symbols:
                        tier = target_tier_by_sym[s]
                        c_seed_sha = seed_sha_by_sym[s] or None
                        ckey = compute_exchange_cache_key(
                            exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                            source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
                            contract_spec_sha256=spec_sha_by_sym[s], tier=tier,
                            cross_day_seed_sha256=c_seed_sha,
                        )
                        seed_already_ok = True
                        if need_seed_export:
                            sd_path = local_seeds_dir / f"cross_day_seed_{exchange}_{s}_{date_utc}.json"
                            ok_sd, _, existing_sd = remote_cache.try_fetch_verified_cross_day_seed(
                                sd_path, exchange=exchange, base_symbol=s, source_date_utc=date_utc,
                            )
                            if ok_sd and existing_sd is not None and existing_sd.get("source_sha256") == src_sha:
                                local_seeds[(exchange, date_utc, s)] = existing_sd
                                seed_already_ok = True
                            else:
                                seed_already_ok = False

                        if not force_reconvert and seed_already_ok:
                            probe_dir = group_scratch / f"probe_{s}_{ckey}"
                            t_pr = time.time()
                            ok_r, r_reason, r_man, r_stats = remote_cache.try_fetch_verified_exchange_cache(
                                probe_dir,
                                exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                                source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
                                contract_spec_sha256=spec_sha_by_sym[s], tier=tier,
                                cross_day_seed_sha256=c_seed_sha,
                            )
                            if ok_r and r_man is not None:
                                try:
                                    npz_val = _validate_reloaded_npz_bundle(probe_dir, r_man)
                                    hit_items_by_sym[s] = {
                                        "date_utc": date_utc, "exchange": exchange, "cache_role": role,
                                        "base_symbol": s, "tier": tier, "status": "complete",
                                        "cache_hit": True, "cache_reason": r_reason,
                                        "cache_key": ckey, "source_sha256": src_sha,
                                        "stream_status": r_man.get("stream_status"),
                                        "eligibility_status": r_man.get("eligibility_status") or target_elig_by_sym[s],
                                        "cross_day_mode": (cross_day_by_sym.get(s) or {}).get("mode", ""),
                                        "cross_day_seed_sha256": seed_sha_by_sym[s],
                                        "download_elapsed_s": 0.0, "convert_elapsed_s": 0.0, "finalize_elapsed_s": 0.0,
                                        "remote_fetch": r_stats,
                                        "npz_validation": npz_val,
                                        "reuse_verification": {
                                            "ok": True, "elapsed_s": round(time.time() - t_pr, 2),
                                            "cache_reason": r_reason, "remote_fetch": r_stats,
                                        },
                                        "peak_rss_mb": ub.peak_rss_mb(),
                                        "local_temp_cleaned": True,
                                    }
                                    grp_rec["reuse_verify_elapsed_s"] = round(
                                        grp_rec["reuse_verify_elapsed_s"] + (time.time() - t_pr), 2
                                    )
                                    shutil.rmtree(probe_dir, ignore_errors=True)
                                    print("BATCH_V2_CACHE_HIT", date_utc, exchange, s, ckey, flush=True)
                                    continue
                                except Exception:
                                    shutil.rmtree(probe_dir, ignore_errors=True)
                            else:
                                shutil.rmtree(probe_dir, ignore_errors=True)
                        missing_symbols.append(s)

                    for s in ordered_symbols:
                        if s in hit_items_by_sym:
                            it = hit_items_by_sym[s]
                            report["items"].append(it)
                            report["summary"]["completed_entries"] += 1
                            report["summary"]["cache_hits"] += 1
                            report["summary"]["reuse_verifications_passed"] += 1
                            report["summary"]["total_remote_bytes"] += int((it.get("remote_fetch") or {}).get("downloaded_bytes") or 0)
                            if it["tier"] == "formal":
                                report["summary"]["formal_entries"] += 1
                            else:
                                report["summary"]["diagnostic_entries"] += 1
                    save()

                    if not missing_symbols:
                        grp_rec["elapsed_s"] = round(time.time() - t_grp, 2)
                        grp_rec["peak_rss_mb"] = ub.peak_rss_mb()
                        report["groups"].append(grp_rec)
                        save()
                        continue

                    qa_binding = {
                        "qa_state_sha": qa_prov.get("qa_state_sha", ""),
                        "qa_rules_main_sha": qa_prov.get("qa_rules_main_sha", ""),
                        "expected_protocol_rules_sha": qa_prov.get("expected_protocol_rules_sha", ""),
                        "run_id": run_id or index_run_id,
                        "audit_digest": audit_digest,
                    }

                    # Step 3 & 4: Download 96 partitions ONCE and run single-pass multi-symbol conversion
                    parts_root = group_scratch / "parts"
                    parts_root.mkdir(parents=True, exist_ok=True)
                    dl_s = cv_s = 0.0
                    dl_count = dl_bytes = scan_count = 0

                    if role == "signal_bbo":
                        extractor = MultiSymbolBinanceBBOExtractor(
                            missing_symbols, config=collector_cfg, coverage_date=date_utc,
                        )
                        for b0 in range(0, len(chosen), batch_windows):
                            t_dl = time.time()
                            with ThreadPoolExecutor(max_workers=download_workers) as pool:
                                dls = list(pool.map(dl_one, chosen[b0 : b0 + batch_windows]))
                            dl_s += time.time() - t_dl
                            for _dp, _mp, _sk, nb in dls:
                                if nb > 0:
                                    dl_count += 1
                                    dl_bytes += nb
                            dls.sort(key=lambda x: x[2])
                            t_cv = time.time()
                            for dpath, mpath, _, _ in dls:
                                extractor.process_partition(dpath, mpath, parts_root)
                                scan_count += 1
                                if dpath.exists():
                                    dpath.unlink()
                            cv_s += time.time() - t_cv
                            print(
                                "GROUP_BATCH_DONE", date_utc, exchange,
                                f"windows={min(b0 + batch_windows, len(chosen))}/{len(chosen)}",
                                f"syms={len(missing_symbols)}", f"dl_s={dl_s:.1f}", f"cv_s={cv_s:.1f}",
                                f"rss_mb={ub.peak_rss_mb()}", flush=True,
                            )

                        grp_rec["raw_partitions_downloaded"] += dl_count
                        grp_rec["raw_bytes_downloaded"] += dl_bytes
                        grp_rec["raw_partition_scans"] += scan_count
                        grp_rec["download_elapsed_s"] = round(grp_rec["download_elapsed_s"] + dl_s, 2)
                        grp_rec["convert_elapsed_s"] = round(cv_s, 2)

                        out_dirs_by_sym = {s: group_scratch / f"out_{s}" for s in missing_symbols}
                        t_fin = time.time()
                        sr_by_sym = extractor.finalize_per_symbol(
                            parts_root, out_dirs_by_sym, meta_root / "meta", date_utc,
                            diagnostic_allow_known_gaps=bool(allow_bounded_gaps_formal),
                        )
                        grp_rec["finalize_elapsed_s"] = round(time.time() - t_fin, 2)
                        shutil.rmtree(parts_root, ignore_errors=True)
                        gc.collect()

                        for s in missing_symbols:
                            t_sym = time.time()
                            cdir = out_dirs_by_sym[s]
                            sr = sr_by_sym[s]
                            item: dict[str, Any] = {
                                "date_utc": date_utc, "exchange": exchange, "cache_role": role,
                                "base_symbol": s, "tier": "formal", "source_sha256": src_sha,
                                "download_elapsed_s": round(dl_s, 2), "convert_elapsed_s": round(cv_s, 2),
                                "finalize_elapsed_s": float(sr.get("finalize_s") or 0.0),
                                "cross_day_mode": "", "cross_day_seed_sha256": "",
                            }
                            try:
                                if not _is_audited_bounded_gap_formal_ok(sr):
                                    raise RuntimeError(
                                        f"binance signal_bbo blocked for {s} {date_utc}: status={sr.get('status')}, "
                                        f"failed={sr.get('failed_items')}, chrony={sr.get('chrony_uncertified_samples')}"
                                    )
                                bounded_ok = sr.get("status") == "ok_with_known_gaps"
                                art_info = sr["artifacts"][s]
                                artifacts_spec = {
                                    "binance_bbo": {
                                        "file": art_info["path"], "rows": art_info["rows"], "sha256": art_info["sha256"],
                                    }
                                }
                                elig = "tier1_formal_eligible_bounded_gap_isolated" if bounded_ok else "tier1_formal_eligible"
                                man = write_exchange_cache_manifest(
                                    cdir,
                                    exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                                    source_sha256=src_sha, source_partition_count=len(chosen),
                                    converter_sha256=conv_sha, converter_version=conv_ver,
                                    artifacts_spec=artifacts_spec, report_file="binance_bbo_report.json",
                                    stream_status=sr["status"], tier="formal",
                                    archive_revision_digest=arch_rev_digest, dependency_versions=dep_versions,
                                    qa_binding={**qa_binding, "eligibility_status": elig},
                                    eligibility_status=elig,
                                    allow_known_gaps_for_formal=bounded_ok,
                                )
                                npz_pre = _validate_reloaded_npz_bundle(cdir, man)
                                upload_info = remote_cache.upload_and_verify_exchange_cache_dir(cdir, manifest=man)
                                grp_rec["upload_elapsed_s"] = round(
                                    grp_rec["upload_elapsed_s"] + float(upload_info.get("upload_elapsed_s") or 0.0), 2
                                )
                                shutil.rmtree(cdir, ignore_errors=True)
                                gc.collect()

                                reuse_info: dict[str, Any] = {"ok": False}
                                if verify_reuse_after_upload:
                                    rdir = group_scratch / f"reuse_{s}"
                                    t_re = time.time()
                                    try:
                                        ok_re, re_reason, re_man, re_stats = remote_cache.try_fetch_verified_exchange_cache(
                                            rdir,
                                            exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                                            source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
                                            contract_spec_sha256="", tier="formal",
                                        )
                                        if not ok_re or re_man is None:
                                            raise RuntimeError(f"v2 reuse fetch failed: {re_reason}")
                                        npz_re = _validate_reloaded_npz_bundle(rdir, re_man)
                                        re_el = round(time.time() - t_re, 2)
                                        grp_rec["reuse_verify_elapsed_s"] = round(grp_rec["reuse_verify_elapsed_s"] + re_el, 2)
                                        reuse_info = {
                                            "ok": True, "elapsed_s": re_el, "cache_reason": re_reason,
                                            "remote_fetch": re_stats, "npz_validation": npz_re,
                                        }
                                    finally:
                                        shutil.rmtree(rdir, ignore_errors=True)
                                        gc.collect()
                                        reuse_info["reuse_temp_cleaned"] = not rdir.exists()
                                else:
                                    reuse_info = {"ok": True, "skipped": True}

                                item.update({
                                    "status": "complete", "cache_hit": False,
                                    "cache_reason": "converted_and_uploaded_v2",
                                    "cache_key": man["cache_key"], "stream_status": sr["status"],
                                    "eligibility_status": elig, "npz_validation_pre_upload": npz_pre,
                                    "remote_upload": upload_info, "reuse_verification": reuse_info,
                                    "local_temp_cleaned": not cdir.exists(),
                                    "elapsed_s": round(time.time() - t_sym, 2),
                                    "peak_rss_mb": ub.peak_rss_mb(),
                                })
                                report["summary"]["completed_entries"] += 1
                                report["summary"]["formal_entries"] += 1
                                report["summary"]["converted_and_uploaded"] += 1
                                if reuse_info.get("ok"):
                                    report["summary"]["reuse_verifications_passed"] += 1
                                report["summary"]["total_remote_bytes"] += int(upload_info.get("total_bytes") or 0)
                                print("SYMBOL_V2_DONE", date_utc, exchange, s, man["cache_key"], sr["status"], flush=True)
                            except Exception as exc:
                                shutil.rmtree(cdir, ignore_errors=True)
                                item.update({
                                    "status": "failed",
                                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                                    "trace": traceback.format_exc()[-2500:],
                                    "peak_rss_mb": ub.peak_rss_mb(),
                                })
                                report["summary"]["failed_entries"] += 1
                                print("SYMBOL_V2_FAILED", date_utc, exchange, s, item["error"], flush=True)
                            report["items"].append(item)
                            save()
                    else:
                        # Maker market (Bybit): single-pass MultiSymbolFollowerConverter
                        multi_conv = MultiSymbolFollowerConverter(
                            missing_symbols,
                            config=collector_cfg,
                            coverage_date=date_utc,
                            making_exchange=exchange,
                            allow_midday_snapshot_init_by_symbol=midday_fallback_by_sym,
                        )
                        for s in missing_symbols:
                            if seed_sha_by_sym[s] and prev_seeds_by_sym.get(s) is not None:
                                multi_conv.inject_cross_day_seed(
                                    s, prev_seeds_by_sym[s], day_start_ns=day_start_ns, parts_root=parts_root,
                                )

                        for b0 in range(0, len(chosen), batch_windows):
                            t_dl = time.time()
                            with ThreadPoolExecutor(max_workers=download_workers) as pool:
                                dls = list(pool.map(dl_one, chosen[b0 : b0 + batch_windows]))
                            dl_s += time.time() - t_dl
                            for _dp, _mp, _sk, nb in dls:
                                if nb > 0:
                                    dl_count += 1
                                    dl_bytes += nb
                            dls.sort(key=lambda x: x[2])
                            t_cv = time.time()
                            for dpath, mpath, _, _ in dls:
                                multi_conv.process_partition(dpath, mpath, parts_root, progress_every=0)
                                scan_count += 1
                                if dpath.exists():
                                    dpath.unlink()
                            cv_s += time.time() - t_cv
                            print(
                                "GROUP_BATCH_DONE", date_utc, exchange,
                                f"windows={min(b0 + batch_windows, len(chosen))}/{len(chosen)}",
                                f"syms={len(missing_symbols)}", f"dl_s={dl_s:.1f}", f"cv_s={cv_s:.1f}",
                                f"rss_mb={ub.peak_rss_mb()}", flush=True,
                            )

                        grp_rec["raw_partitions_downloaded"] += dl_count
                        grp_rec["raw_bytes_downloaded"] += dl_bytes
                        grp_rec["raw_partition_scans"] += scan_count
                        grp_rec["download_elapsed_s"] = round(grp_rec["download_elapsed_s"] + dl_s, 2)
                        grp_rec["convert_elapsed_s"] = round(cv_s, 2)

                        # Export & persist verified end-of-day cross-day seeds (e.g. 2026-11-24 Bybit)
                        if need_seed_export:
                            exported_for_day: dict[str, Any] = {}
                            for s in missing_symbols:
                                conv = multi_conv.converters[s]
                                seed_doc = conv.export_cross_day_seed(
                                    source_date_utc=date_utc,
                                    source_sha256=src_sha,
                                    converter_sha256=conv_sha,
                                    converter_version=conv_ver,
                                    contract_spec=specs_by_sym[s],
                                )
                                sd_path = local_seeds_dir / f"cross_day_seed_{exchange}_{s}_{date_utc}.json"
                                sd_path.write_text(
                                    json.dumps(seed_doc, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
                                    encoding="utf-8",
                                )
                                local_seeds[(exchange, date_utc, s)] = seed_doc
                                up_sd = remote_cache.upload_and_verify_cross_day_seed(
                                    sd_path, exchange=exchange, base_symbol=s, source_date_utc=date_utc,
                                )
                                exported_for_day[s] = {
                                    "book_valid": seed_doc["book_valid"],
                                    "book_invalid_reasons": seed_doc["book_invalid_reasons"],
                                    "bid_levels": seed_doc["bid_levels"],
                                    "ask_levels": seed_doc["ask_levels"],
                                    "best_bid": seed_doc["best_bid"],
                                    "best_ask": seed_doc["best_ask"],
                                    "anchor": seed_doc["anchor"],
                                    "prev_file_last_rx_seq": seed_doc["exchange_state"]["prev_file_last_rx_seq"],
                                    "seed_payload_sha256": seed_doc["seed_payload_sha256"],
                                    "remote_upload": up_sd,
                                }
                                print(
                                    "CROSS_DAY_SEED_EXPORTED", date_utc, exchange, s,
                                    f"book_valid={seed_doc['book_valid']}",
                                    f"sha={seed_doc['seed_payload_sha256'][:12]}",
                                    flush=True,
                                )
                            report["cross_day_seeds_exported"][f"{exchange}|{date_utc}"] = exported_for_day
                            save()

                        # Finalize, validate, upload, cleanup, and verify reuse ONE symbol at a time
                        for s in missing_symbols:
                            t_sym = time.time()
                            conv = multi_conv.converters[s]
                            sym_parts = parts_root / s
                            cdir = group_scratch / f"out_{s}"
                            tier = target_tier_by_sym[s]
                            elig = target_elig_by_sym[s]
                            is_halfday = bool(midday_fallback_by_sym[s])
                            c_seed_sha = seed_sha_by_sym[s] or None
                            item = {
                                "date_utc": date_utc, "exchange": exchange, "cache_role": role,
                                "base_symbol": s, "tier": tier, "source_sha256": src_sha,
                                "download_elapsed_s": round(dl_s, 2), "convert_elapsed_s": round(cv_s, 2),
                                "cross_day_mode": (cross_day_by_sym.get(s) or {}).get("mode", ""),
                                "cross_day_seed_sha256": seed_sha_by_sym[s],
                            }
                            try:
                                t_fin = time.time()
                                sr = conv.finalize(
                                    sym_parts, cdir, meta_root / "meta", date_utc,
                                    diagnostic_allow_known_gaps=(bool(allow_bounded_gaps_formal) and not is_halfday),
                                    diagnostic_halfday_mode=is_halfday,
                                )
                                fin_el = round(time.time() - t_fin, 2)
                                grp_rec["finalize_elapsed_s"] = round(grp_rec["finalize_elapsed_s"] + fin_el, 2)
                                item["finalize_elapsed_s"] = fin_el
                                shutil.rmtree(sym_parts, ignore_errors=True)

                                if is_halfday:
                                    if sr.get("status") != "diagnostic_halfday_from_midday_snapshot":
                                        raise RuntimeError(
                                            f"halfday diagnostic fallback blocked for {s} {date_utc}: "
                                            f"status={sr.get('status')}, failed={sr.get('failed_items')}"
                                        )
                                    bounded_ok = False
                                else:
                                    if not _is_audited_bounded_gap_formal_ok(sr):
                                        raise RuntimeError(
                                            f"maker_market blocked for {s} {date_utc}: status={sr.get('status')}, "
                                            f"failed={sr.get('failed_items')}, chrony={sr.get('chrony_uncertified_samples')}"
                                        )
                                    bounded_ok = sr.get("status") == "ok_with_known_gaps"

                                cspec_path = cdir / "contract_spec.json"
                                cspec_path.write_text(
                                    json.dumps(
                                        {"contract": specs_by_sym[s], "provenance": spec_prov_by_sym[s]},
                                        indent=2, sort_keys=True,
                                    ) + "\n",
                                    encoding="utf-8",
                                )
                                artifacts_spec = {
                                    str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]}
                                    for a in sr.get("artifacts", [])
                                }
                                man = write_exchange_cache_manifest(
                                    cdir,
                                    exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                                    source_sha256=src_sha, source_partition_count=len(chosen),
                                    converter_sha256=conv_sha, converter_version=conv_ver,
                                    artifacts_spec=artifacts_spec, report_file="stream_report.json",
                                    stream_status=sr["status"], tier=tier,
                                    contract_spec_sha256=spec_sha_by_sym[s], contract_spec_file="contract_spec.json",
                                    contract_spec_summary=specs_by_sym[s],
                                    archive_revision_digest=arch_rev_digest, dependency_versions=dep_versions,
                                    qa_binding={**qa_binding, "eligibility_status": elig},
                                    eligibility_status=elig,
                                    cross_day_seed_sha256=c_seed_sha,
                                    cross_day_seed_provenance=seed_prov_by_sym[s],
                                    allow_known_gaps_for_formal=bounded_ok,
                                )
                                npz_pre = _validate_reloaded_npz_bundle(cdir, man)
                                upload_info = remote_cache.upload_and_verify_exchange_cache_dir(cdir, manifest=man)
                                grp_rec["upload_elapsed_s"] = round(
                                    grp_rec["upload_elapsed_s"] + float(upload_info.get("upload_elapsed_s") or 0.0), 2
                                )
                                shutil.rmtree(cdir, ignore_errors=True)
                                gc.collect()

                                reuse_info = {"ok": False}
                                if verify_reuse_after_upload:
                                    rdir = group_scratch / f"reuse_{s}"
                                    t_re = time.time()
                                    try:
                                        ok_re, re_reason, re_man, re_stats = remote_cache.try_fetch_verified_exchange_cache(
                                            rdir,
                                            exchange=exchange, cache_role=role, base_symbol=s, date_utc=date_utc,
                                            source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
                                            contract_spec_sha256=spec_sha_by_sym[s], tier=tier,
                                            cross_day_seed_sha256=c_seed_sha,
                                        )
                                        if not ok_re or re_man is None:
                                            raise RuntimeError(f"v2 reuse fetch failed: {re_reason}")
                                        npz_re = _validate_reloaded_npz_bundle(rdir, re_man)
                                        re_el = round(time.time() - t_re, 2)
                                        grp_rec["reuse_verify_elapsed_s"] = round(grp_rec["reuse_verify_elapsed_s"] + re_el, 2)
                                        reuse_info = {
                                            "ok": True, "elapsed_s": re_el, "cache_reason": re_reason,
                                            "remote_fetch": re_stats, "npz_validation": npz_re,
                                        }
                                    finally:
                                        shutil.rmtree(rdir, ignore_errors=True)
                                        gc.collect()
                                        reuse_info["reuse_temp_cleaned"] = not rdir.exists()
                                else:
                                    reuse_info = {"ok": True, "skipped": True}

                                item.update({
                                    "status": "complete", "cache_hit": False,
                                    "cache_reason": "converted_and_uploaded_v2",
                                    "cache_key": man["cache_key"], "stream_status": sr["status"],
                                    "eligibility_status": elig,
                                    "stream_exch_ahead_of_local": sr.get("exch_ahead_of_local"),
                                    "stream_event_histogram": sr.get("hbt_event_types"),
                                    "stream_hbt_time_range": sr.get("hbt_time_range"),
                                    "npz_validation_pre_upload": npz_pre,
                                    "remote_upload": upload_info,
                                    "reuse_verification": reuse_info,
                                    "local_temp_cleaned": not cdir.exists(),
                                    "elapsed_s": round(time.time() - t_sym, 2),
                                    "peak_rss_mb": ub.peak_rss_mb(),
                                })
                                report["summary"]["completed_entries"] += 1
                                if tier == "formal":
                                    report["summary"]["formal_entries"] += 1
                                else:
                                    report["summary"]["diagnostic_entries"] += 1
                                report["summary"]["converted_and_uploaded"] += 1
                                if reuse_info.get("ok"):
                                    report["summary"]["reuse_verifications_passed"] += 1
                                report["summary"]["total_remote_bytes"] += int(upload_info.get("total_bytes") or 0)
                                print("SYMBOL_V2_DONE", date_utc, exchange, s, tier, man["cache_key"], sr["status"], flush=True)
                            except Exception as exc:
                                shutil.rmtree(sym_parts, ignore_errors=True)
                                shutil.rmtree(cdir, ignore_errors=True)
                                item.update({
                                    "status": "failed",
                                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                                    "trace": traceback.format_exc()[-2500:],
                                    "peak_rss_mb": ub.peak_rss_mb(),
                                })
                                report["summary"]["failed_entries"] += 1
                                print("SYMBOL_V2_FAILED", date_utc, exchange, s, item["error"], flush=True)
                            report["items"].append(item)
                            save()

                    report["summary"]["total_raw_partitions_downloaded"] += int(grp_rec["raw_partitions_downloaded"])
                    report["summary"]["total_raw_bytes_downloaded"] += int(grp_rec["raw_bytes_downloaded"])
                    report["summary"]["total_raw_partition_scans"] += int(grp_rec["raw_partition_scans"])
                    grp_rec["elapsed_s"] = round(time.time() - t_grp, 2)
                    grp_rec["peak_rss_mb"] = ub.peak_rss_mb()
                    report["groups"].append(grp_rec)
                    save()
                finally:
                    shutil.rmtree(group_scratch, ignore_errors=True)
                    gc.collect()

        all_ok = (
            report["summary"]["completed_entries"] == report["summary"]["total_target_caches"]
            and report["summary"]["failed_entries"] == 0
        )
        report["status"] = "complete" if all_ok else "partial_failed"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["summary"]["all_entries_complete"] = all_ok
        report["summary"]["disk_free_gib"] = {
            p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
            for p in ("/kaggle/working", "/tmp") if Path(p).exists()
        }
        save()
        print("GROUPED_BATCH_CONVERT_V2_DONE", json.dumps(report["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(
                f"grouped batch convert had {report['summary']['failed_entries']} failed entry(s) "
                f"({report['summary']['completed_entries']}/{report['summary']['total_target_caches']} completed)"
            )
        return report
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def run_focused_real_parity_check(
    *,
    date_utc: str = "2026-11-28",
    window_ids: tuple[str, ...] = ("2026-11-28T00:00Z", "2026-11-28T12:00Z"),
    symbols: tuple[str, ...] = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI"),
    out_dir: Path = ub.WORK,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    skip_kaggle_setup: bool = False,
) -> dict[str, Any]:
    """Section 6.1 focused real-data parity check on real Tokyo L2 partitions before full batch runs."""
    ub._ensure_sys_path()
    from tokyo_l2_eligibility import assert_not_holdout_date

    assert_not_holdout_date(date_utc, stage5c_authorized=False)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    report: dict[str, Any] = {
        "task": "tokyo_l2_focused_real_parity_check",
        "date_utc": date_utc,
        "window_ids": list(window_ids),
        "symbols": list(symbols),
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    rpath = out_dir / "focused_parity_report.json"

    def save() -> None:
        report["elapsed_s"] = round(time.time() - t0, 1)
        report["peak_rss_mb"] = ub.peak_rss_mb()
        rpath.write_text(
            json.dumps(_sanitize_report_secrets(report), indent=2, ensure_ascii=False, default=str) + "\n",
            encoding="utf-8",
        )

    save()
    scratch = ub.SCRATCH / f"focused_parity_{date_utc}"
    try:
        if not skip_kaggle_setup:
            report["setup"] = _sanitize_report_secrets(ub.setup_kaggle_env())
            importlib.invalidate_caches()
        import numpy as np
        import hourly_incremental_qa as archive
        from hftbacktest.data.validation import validate_event_order
        from tokyo_l2_bt_fetch import _safe_rel, day_start_s, fetch_meta, find_day_report
        from tokyo_l2_bt_stream_convert import (
            MultiSymbolBinanceBBOExtractor,
            MultiSymbolFollowerConverter,
            StreamConverter,
            frozen_sort_key,
        )
        from tokyo_l2_exchange_adapters import load_live_contract_from_meta, to_native_symbol

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        day_start_sec = day_start_s(date_utc)
        day_start_ns = day_start_sec * ub.NS
        run_id = ""
        if ub.QA_DAYS.is_dir():
            try:
                rp = find_day_report(ub.QA_DAYS, date_utc, None)
                run_id = str(json.loads(rp.read_text(encoding="utf-8")).get("run_id") or "")
            except Exception:
                run_id = ""

        candidates, disc_mode, warnings, _, _ = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=date_utc, since_start_s=day_start_sec,
            run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")

        scratch.mkdir(parents=True, exist_ok=True)
        meta_root = scratch / "meta_root"
        fetch_meta(ub.REMOTE, date_utc, ("binance_futures", "bybit_linear"), meta_root)

        # 1) Verify all 6 Bybit live contract specs load cleanly from real meta
        live_specs: dict[str, Any] = {}
        for s in symbols:
            native = to_native_symbol("bybit_linear", s)
            live = load_live_contract_from_meta(
                ub.REMOTE, meta_root / "meta", "bybit_linear", native, day_start_ns,
                quote_tick_mult=1, hbt_tick_size_override=None,
            )
            live_specs[s] = {"contract": live["contract"], "spec_sha256": live["spec_sha256"], "meta_file": live["meta_file"]}
        report["bybit_live_contract_specs"] = live_specs
        save()

        def dl_selected(exchange: str) -> list[tuple[Path, Path]]:
            wset = set(window_ids)
            chosen = [c for c in candidates if c["exchange"] == exchange and str(c["window_id"]) in wset]
            if len(chosen) != len(window_ids):
                raise RuntimeError(f"{exchange}: found {len(chosen)} of {len(window_ids)} requested windows")
            raw_dir = scratch / "raw" / exchange
            out_pairs: list[tuple[Path, Path, tuple]] = []
            for c in chosen:
                rel_m = _safe_rel(c["source_manifest"], "raw")
                rel_d = _safe_rel(c["source_data"], "raw")
                mp, dp = raw_dir / rel_m, raw_dir / rel_d
                mp.parent.mkdir(parents=True, exist_ok=True)
                archive._download_with_retry(ub.REMOTE, str(rel_m), mp, retries=3, sleeper=time.sleep)
                archive._download_with_retry(ub.REMOTE, str(rel_d), dp, retries=3, sleeper=time.sleep)
                mf = json.loads(mp.read_bytes())
                archive._verify_three_way_index_manifest_data(
                    cand=c, manifest_path=mp, manifest=mf, data_path=dp, run_id_filter=(run_id or None),
                )
                out_pairs.append((dp, mp, frozen_sort_key(mf, dp)))
            out_pairs.sort(key=lambda x: x[2])
            return [(dp, mp) for dp, mp, _ in out_pairs]

        # 2) Binance multi-symbol vs single-symbol BTC exact parity
        bin_pairs = dl_selected("binance_futures")
        b_multi = MultiSymbolBinanceBBOExtractor(list(symbols))
        b_ref = MultiSymbolBinanceBBOExtractor(["BTC"])
        for dp, mp in bin_pairs:
            b_multi.process_partition(dp, mp, scratch / "bin_multi_parts")
            b_ref.process_partition(dp, mp, scratch / "bin_ref_parts")
        b_out_dirs = {s: scratch / f"bin_multi_out_{s}" for s in symbols}
        bm_reps = b_multi.finalize_per_symbol(scratch / "bin_multi_parts", b_out_dirs, None, date_utc)
        br_rep = b_ref.finalize(scratch / "bin_ref_parts", scratch / "bin_ref_out", None, date_utc)
        ymd = date_utc.replace("-", "")
        with np.load(b_out_dirs["BTC"] / f"binance_bbo_BTC_{ymd}.npz") as zm, \
                np.load(scratch / "bin_ref_out" / f"binance_bbo_BTC_{ymd}.npz") as zr:
            bin_exact = all(np.array_equal(zm[col], zr[col]) for col in zm.files) and zm.files == zr.files
        if not bin_exact:
            raise AssertionError("Binance multi-symbol vs single-symbol BTC parity mismatch")
        report["binance_parity"] = {
            "btc_exact_array_equal": bin_exact,
            "rows_by_symbol": {s: bm_reps[s]["artifacts"][s]["rows"] for s in symbols},
            "status_by_symbol": {s: bm_reps[s]["status"] for s in symbols},
        }
        save()

        # 3) Bybit MultiSymbolFollowerConverter vs single-symbol StreamConverter BTC exact parity + 6-symbol validation
        byb_pairs = dl_selected("bybit_linear")
        f_multi = MultiSymbolFollowerConverter(list(symbols), making_exchange="bybit_linear")
        f_ref = StreamConverter("BTCUSDT", making_exchange="bybit_linear", include_leader=False)
        for dp, mp in byb_pairs:
            f_multi.process_partition(dp, mp, scratch / "byb_multi_parts")
            f_ref.process_partition(dp, mp, scratch / "byb_ref_parts")

        seed_check: dict[str, Any] = {}
        byb_rows_by_sym: dict[str, Any] = {}
        for s in symbols:
            conv = f_multi.converters[s]
            sd = conv.export_cross_day_seed(
                source_date_utc=date_utc, source_sha256="focused_sample",
                converter_sha256="focused_sample", converter_version="stream_convert_v3_v2",
                contract_spec=live_specs[s]["contract"],
            )
            seed_check[s] = {
                "book_valid": sd["book_valid"],
                "book_invalid_reasons": sd["book_invalid_reasons"],
                "bid_levels": sd["bid_levels"],
                "ask_levels": sd["ask_levels"],
                "best_bid": sd["best_bid"],
                "best_ask": sd["best_ask"],
            }
            out_s = scratch / f"byb_multi_out_{s}"
            sr_s = conv.finalize(scratch / "byb_multi_parts" / s, out_s, None, date_utc)
            if sr_s["status"] != "ok":
                raise AssertionError(f"Bybit multi {s} failed: {sr_s['status']} {sr_s['failed_items']}")
            with np.load(out_s / f"bybit_linear_l2_{s}_{ymd}.npz") as zh:
                validate_event_order(zh["data"])
            byb_rows_by_sym[s] = {a["kind"]: a["rows"] for a in sr_s["artifacts"]}

        ref_out = scratch / "byb_ref_out_BTC"
        sr_ref = f_ref.finalize(scratch / "byb_ref_parts", ref_out, None, date_utc)
        m_btc_out = scratch / "byb_multi_out_BTC"
        with np.load(m_btc_out / f"bybit_linear_l2_BTC_{ymd}.npz") as zm, \
                np.load(ref_out / f"bybit_linear_l2_BTC_{ymd}.npz") as zr:
            hbt_exact = bool(np.array_equal(zm["data"], zr["data"]))
        with np.load(m_btc_out / f"bybit_linear_l1_BTC_{ymd}.npz") as zm, \
                np.load(ref_out / f"bybit_linear_l1_BTC_{ymd}.npz") as zr:
            l1_exact = all(np.array_equal(zm[c], zr[c]) for c in zm.files)
        with np.load(m_btc_out / f"bybit_linear_l2_edges_BTC_{ymd}.npz") as zm, \
                np.load(ref_out / f"bybit_linear_l2_edges_BTC_{ymd}.npz") as zr:
            edges_exact = all(np.array_equal(zm[c], zr[c], equal_nan=True) for c in zm.files)
        if not (hbt_exact and l1_exact and edges_exact):
            raise AssertionError(f"Bybit BTC parity mismatch: hbt={hbt_exact}, l1={l1_exact}, edges={edges_exact}")

        report["bybit_parity"] = {
            "btc_hbt_exact_equal": hbt_exact,
            "btc_l1_exact_equal": l1_exact,
            "btc_edges_exact_equal": edges_exact,
            "ref_status": sr_ref["status"],
            "rows_by_symbol": byb_rows_by_sym,
            "cross_day_seed_export_check": seed_check,
            "all_6_seeds_book_valid": all(v["book_valid"] for v in seed_check.values()),
        }
        report["status"] = "complete"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        print("FOCUSED_REAL_PARITY_OK", json.dumps({
            "bin_exact": bin_exact, "byb_hbt_exact": hbt_exact, "byb_l1_exact": l1_exact,
            "byb_edges_exact": edges_exact, "all_6_seeds_valid": report["bybit_parity"]["all_6_seeds_book_valid"],
        }), flush=True)
        return report
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", action="append", default=[],
                    help="Experiment config JSON path (may be specified multiple times)")
    ap.add_argument("--batch-config", default="",
                    help="Optional batch config JSON path (converts all listed experiments without running backtest)")
    ap.add_argument("--dates", nargs="*", default=None,
                    help="Optional explicit UTC dates (YYYY-MM-DD ...) overriding eval_dates")
    ap.add_argument("--focused-verify-date", default="",
                    help="Run Section 6.1 focused real-data multi-vs-single parity check on 2 real windows for this date")
    ap.add_argument("--grouped-batch", action="store_true",
                    help="Use grouped (date, exchange, role) multi-symbol v2 scheduler with cross-day seed support")
    ap.add_argument("--exchanges", nargs="*", default=["binance_futures", "bybit_linear"],
                    help="Exchanges for --grouped-batch")
    ap.add_argument("--symbols", nargs="*", default=["BTC", "ETH", "SOL", "XRP", "DOGE", "SUI"],
                    help="Base symbols for --grouped-batch")
    ap.add_argument("--seed-export-dates", nargs="*", default=[],
                    help="UTC dates for which maker_market exports verified end-of-day cross-day seeds")
    ap.add_argument("--seed-consume-map", nargs="*", default=[],
                    help="Pairs of TARGET_DATE=SOURCE_DATE (e.g. 2026-11-25=2026-11-24) for cross-day seed verification")
    ap.add_argument("--batch-label", default="bybit_v2_batch")
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=8)
    ap.add_argument("--decoupled-v2", action="store_true",
                    help="Use decoupled per-exchange v2 cache layout (converted_hbt/<exchange>/<sym>/<date>/<key>)")
    ap.add_argument("--tier", choices=("formal", "diagnostic"), default="formal",
                    help="Cache tier for --decoupled-v2 (isolates formal vs diagnostic caches)")
    ap.add_argument("--eligibility-status", default="formal_eligible",
                    help="Audited eligibility status recorded in v2 cache_manifest.json")
    ap.add_argument("--audit-digest", default="",
                    help="SHA-256 digest or version tag of the independent data audit bound into v2 manifest")
    ap.add_argument("--allow-known-gaps", action="store_true",
                    help="Only permitted with --tier diagnostic")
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
    ap.add_argument(
        "--allow-stage5c-holdout-20261130",
        action="store_true",
        help="Explicitly authorize formal v2 cache conversion of 2026-11-30 holdout (2026-12-01+ remains hard-blocked).",
    )
    args = ap.parse_args(argv)

    if args.focused_verify_date:
        d = str(args.focused_verify_date).strip()
        run_focused_real_parity_check(
            date_utc=d,
            window_ids=(f"{d}T00:00Z", f"{d}T12:00Z"),
            symbols=tuple(args.symbols),
            out_dir=args.out_dir,
            collector_config_path=args.collector_config,
        )
        return 0

    if args.grouped_batch:
        consume_map: dict[str, str] = {}
        for pair in args.seed_consume_map or ():
            if "=" not in pair:
                raise ValueError(f"invalid --seed-consume-map entry {pair!r}; expected TARGET=SOURCE")
            t_d, s_d = pair.split("=", 1)
            consume_map[t_d.strip()] = s_d.strip()
        run_grouped_batch_convert_and_cache(
            dates=list(args.dates or []),
            exchanges=list(args.exchanges),
            symbols=list(args.symbols),
            out_dir=args.out_dir,
            cache_rclone_conf=args.cache_rclone_conf,
            collector_config_path=args.collector_config,
            audit_digest=args.audit_digest or "unified_7day_final_e2b8c52b",
            seed_export_dates=set(args.seed_export_dates or ()),
            seed_consume_map=consume_map,
            allow_bounded_gaps_formal=True,
            force_reconvert=args.force_reconvert,
            verify_reuse_after_upload=args.verify_reuse_after_upload,
            batch_windows=args.batch_windows,
            download_workers=args.download_workers,
            transfers=args.transfers,
            checkers=args.checkers,
            tpslimit=args.tpslimit,
            bwlimit=args.bwlimit,
            batch_label=args.batch_label,
            allow_stage5c_holdout_20261130=bool(args.allow_stage5c_holdout_20261130),
        )
        return 0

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

    if args.decoupled_v2:
        run_decoupled_convert_and_cache(
            config_paths,
            dates_override=dates_override,
            out_dir=args.out_dir,
            cache_rclone_conf=args.cache_rclone_conf,
            collector_config_path=args.collector_config,
            tier=args.tier,
            eligibility_status=args.eligibility_status,
            audit_digest=args.audit_digest,
            force_reconvert=args.force_reconvert,
            verify_reuse_after_upload=args.verify_reuse_after_upload,
            allow_known_gaps=args.allow_known_gaps,
            transfers=args.transfers,
            checkers=args.checkers,
            tpslimit=args.tpslimit,
            bwlimit=args.bwlimit,
        )
        return 0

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

