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


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--config", action="append", default=[],
                    help="Experiment config JSON path (may be specified multiple times)")
    ap.add_argument("--batch-config", default="",
                    help="Optional batch config JSON path (converts all listed experiments without running backtest)")
    ap.add_argument("--dates", nargs="*", default=None,
                    help="Optional explicit UTC dates (YYYY-MM-DD ...) overriding eval_dates")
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

