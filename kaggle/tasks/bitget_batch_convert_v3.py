#!/usr/bin/env python3
"""Section 6.2 Phase 3 — Serial Batch Conversion of Remaining Bitget BTC Days (`bitget_snapshot_diff_v3`).

Strictly adheres to Section 4 & Supplementary Detail #3:
  - Processes ONLY explicitly listed non-holdout dates from `{2026-11-23..27, 2026-11-29}`
    (strictly forbids `2026-11-28` so remote `1561f1ae8e21513b6db3d27a` is NEVER overwritten,
    and strictly forbids `2026-11-30` holdout).
  - Verifies original 3-file frozen hash (`c7b01b52...`) and independent Bitget v3 hash (`65da5500...`).
  - Reuses existing verified Binance BTC `signal_bbo` v2 caches from `merged_84_cache_inventory.csv`
    (ZERO Binance raw download, ZERO Binance re-conversion).
  - Processes strictly ONE day at a time:
      * Checks if Bitget v3 formal cache already exists remotely -> if hit & verified, reuses without re-converting!
      * Otherwise downloads 96 Bitget partitions in small batches (`batch_windows=8`), streams through
        unmodified `BitgetSnapshotDiffStreamConverter`, checks strict bounded-gap formal quality gate
        (NEVER forces through failed days!), validates NPZ + `validate_event_order`, uploads throttled
        (`--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`) with `eligibility_status="bitget_formal_approved"`,
        runs clean-dir remote reuse verification, and IMMEDIATELY deletes all local temporary files & calls `gc.collect()`!
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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
import bitget_pilot_convert as bpc  # noqa: E402

ALLOWED_BATCH_DATES = frozenset({
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-29",
})
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bitget_v3"
BASE_SYMBOL = "BTC"
EXPECTED_FROZEN_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
EXPECTED_BITGET_V3_SHA256 = "65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229"
FORMAL_BITGET_STATUS = "bitget_formal_approved"


def _resolve_repo_file(rel_or_abs: str | Path) -> Path:
    p = Path(rel_or_abs)
    if p.is_file():
        return p
    for base in (CODE / "repo", Path(__file__).resolve().parents[2], Path.cwd()):
        cand = base / rel_or_abs
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"required file not found: {rel_or_abs}")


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


def run_bitget_batch_convert(
    *,
    dates: list[str],
    binance_inventory_csv: str = "reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv",
    batch_tag: str = "batch",
    out_dir: Path = ub.WORK,
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    batch_windows: int = 8,
    download_workers: int = 8,
    transfers: int = 1,
    checkers: int = 2,
    tpslimit: int = 2,
    bwlimit: str = "10M",
    verify_reuse_after_upload: bool = True,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    clean_dates = [d.strip() for d in dates if d.strip()]
    if not clean_dates:
        raise ValueError("No dates provided")
    for d in clean_dates:
        if d == "2026-11-28":
            raise ValueError("2026-11-28 is explicitly excluded from batch conversion (reuse existing 1561f1ae8e21513b6db3d27a)")
        if d not in ALLOWED_BATCH_DATES:
            raise ValueError(f"Date {d!r} not in allowed Section 6.2 Phase 3 conversion dates {sorted(ALLOWED_BATCH_DATES)}")

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / f"bitget_batch_convert_{batch_tag}_report.json"
    t_all = time.time()

    report: dict[str, Any] = {
        "task": "bitget_batch_convert_v3",
        "batch_tag": batch_tag,
        "dates_requested": clean_dates,
        "signal_exchange": SIGNAL_EXCHANGE,
        "making_exchange": MAKING_EXCHANGE,
        "base_symbol": BASE_SYMBOL,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "backtest_executed": False,
        "binance_raw_downloaded": False,
        "holdout_2026_11_30_touched": False,
        "pilot_2026_11_28_overwritten": False,
        "days": {},
    }

    def save() -> None:
        report["elapsed_s"] = round(time.time() - t_all, 2)
        report["peak_rss_mb"] = ub.peak_rss_mb()
        bpc._write_json(report_path, report)

    save()
    try:
        report["setup"] = ub.setup_kaggle_env()
        importlib.invalidate_caches()

        from tokyo_l2_bitget_stream_convert_v3 import (
            CONVERTER_VERSION,
            BitgetSnapshotDiffStreamConverter,
            bitget_v3_converter_sha256,
            verify_original_frozen_converter_sha256,
        )
        from tokyo_l2_bt_cache import (
            compute_exchange_cache_key,
            source_partitions_digest,
            write_exchange_cache_manifest,
        )
        from tokyo_l2_bt_fetch import WINDOWS_PER_DAY_15M, _safe_rel, day_start_s, fetch_meta
        from tokyo_l2_bt_stream_convert import frozen_sort_key
        from tokyo_l2_eligibility import assert_not_holdout_date
        from tokyo_l2_exchange_adapters import contract_spec_digest, load_live_contract_from_meta, to_native_symbol
        import hourly_incremental_qa as archive
        import hftbacktest
        import numpy

        scripts_dir = Path(verify_original_frozen_converter_sha256.__code__.co_filename).resolve().parent
        qa_conv_path = CODE / "collector" / "python" / "qa_convert.py"
        frozen_sha = verify_original_frozen_converter_sha256(scripts_dir)
        assert frozen_sha == EXPECTED_FROZEN_SHA256, f"frozen converter hash changed: {frozen_sha}"
        v3_sha = bitget_v3_converter_sha256(
            scripts_dir=scripts_dir,
            collector_qa_convert_path=qa_conv_path if qa_conv_path.is_file() else None,
        )
        assert v3_sha == EXPECTED_BITGET_V3_SHA256, f"bitget v3 converter hash changed: {v3_sha}"
        report["converter_hashes"] = {
            "original_frozen_converter_sha256": frozen_sha,
            "bitget_v3_converter_version": CONVERTER_VERSION,
            "bitget_v3_converter_sha256": v3_sha,
        }

        expected_bin_keys = _load_expected_binance_keys(_resolve_repo_file(binance_inventory_csv))
        cache_cfg = {
            "remote_gdrive_cache": {
                "enabled": True,
                "upload_on_miss": True,
                "transfers": int(transfers),
                "checkers": int(checkers),
                "tpslimit": int(tpslimit),
                "bwlimit": str(bwlimit),
            }
        }
        remote_cache, remote_info = ub.setup_remote_gdrive_cache(cache_cfg, disable=False)
        if remote_cache is None:
            raise RuntimeError("remote gdrive_cache failed to initialize")
        report["remote_gdrive_cache_setup"] = remote_info

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        min_date = min(clean_dates)
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=min_date, since_start_s=day_start_s(min_date),
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: {disc_mode}, {warnings}")
        report["index_run_id"] = index_run_id
        save()

        dep_versions = {
            "hftbacktest": getattr(hftbacktest, "__version__", "unknown"),
            "numpy": numpy.__version__,
            "converter_version": CONVERTER_VERSION,
        }

        converted_ok = 0
        reused_ok = 0
        failed_days = 0

        for date_utc in clean_dates:
            assert_not_holdout_date(date_utc, stage5c_authorized=False)
            t_day = time.time()
            day_scratch = ub.SCRATCH / f"bitget_conv_{date_utc}"
            day_rep: dict[str, Any] = {"date_utc": date_utc, "status": "started"}
            report["days"][date_utc] = day_rep
            save()
            print(f"=== BITGET_DAY_START {date_utc} ===", flush=True)

            try:
                day_start_sec = day_start_s(date_utc)
                day_start_ns = day_start_sec * ub.NS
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

                # 1. Verify existing Binance BTC signal_bbo cache without downloading raw data
                bin_src_sha = source_partitions_digest(bin_cands)
                bin_key = compute_exchange_cache_key(
                    exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
                    contract_spec_sha256="", tier="formal",
                )
                exp_bkey = expected_bin_keys.get(date_utc)
                if exp_bkey and bin_key != exp_bkey:
                    raise RuntimeError(f"{date_utc}: Binance cache key mismatch {bin_key} != {exp_bkey}")
                bin_rdir = remote_cache.remote_exchange_cache_dir(
                    exchange=SIGNAL_EXCHANGE, base_symbol=BASE_SYMBOL, date_utc=date_utc, cache_key=bin_key, tier="formal",
                )
                bin_names = sorted(str(e.get("Name") or "") for e in remote_cache.list_remote_files(bin_rdir))
                if "cache_manifest.json" not in bin_names:
                    raise RuntimeError(f"{date_utc}: expected Binance signal_bbo cache missing at {bin_rdir}")
                day_rep["binance_signal_cache"] = {
                    "cache_key": bin_key,
                    "remote_dir": bin_rdir,
                    "verified_present": True,
                    "raw_binance_downloaded": False,
                }

                # 2. Fetch Bitget meta & compute target cache key
                day_scratch.mkdir(parents=True, exist_ok=True)
                meta_root = day_scratch / "meta_root"
                fetch_meta(ub.REMOTE, date_utc, (MAKING_EXCHANGE,), meta_root)
                native_sym = to_native_symbol(MAKING_EXCHANGE, BASE_SYMBOL)
                live = load_live_contract_from_meta(
                    ub.REMOTE, meta_root / "meta", MAKING_EXCHANGE, native_sym, day_start_ns,
                    quote_tick_mult=1, hbt_tick_size_override=None,
                )
                contract_spec = live["contract"]
                spec_sha = contract_spec_digest(contract_spec)
                bg_src_sha = source_partitions_digest(bg_cands)
                target_key = compute_exchange_cache_key(
                    exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
                    contract_spec_sha256=spec_sha, tier="formal",
                )
                day_rep["bitget_contract_spec"] = {
                    "contract": contract_spec,
                    "meta_file": live["meta_file"],
                    "reply_wall_ns": live["reply_wall_ns"],
                    "raw_sha256": live["raw_sha256"],
                    "spec_sha256": spec_sha,
                }
                day_rep["target_cache_identity"] = {
                    "exchange": MAKING_EXCHANGE,
                    "cache_role": "maker_market",
                    "base_symbol": BASE_SYMBOL,
                    "date_utc": date_utc,
                    "source_sha256": bg_src_sha,
                    "converter_version": CONVERTER_VERSION,
                    "converter_sha256": v3_sha,
                    "contract_spec_sha256": spec_sha,
                    "tier": "formal",
                    "eligibility_status": FORMAL_BITGET_STATUS,
                    "cache_key": target_key,
                }

                # 3. Check if already present & verified remotely (idempotent resume!)
                check_dir = day_scratch / "remote_hit_check"
                ok_hit, hit_reason, hit_man, hit_stats = remote_cache.try_fetch_verified_exchange_cache(
                    check_dir,
                    exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=BASE_SYMBOL, date_utc=date_utc,
                    source_sha256=bg_src_sha, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
                    contract_spec_sha256=spec_sha, tier="formal",
                )
                if ok_hit and hit_man is not None:
                    hit_val = bpc._validate_npz_bundle(check_dir, hit_man)
                    sr_hit = json.loads((check_dir / hit_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
                    bounded_ok, bounded_reasons = bpc._is_bounded_gap_formal_ok(sr_hit)
                    shutil.rmtree(check_dir, ignore_errors=True)
                    gc.collect()
                    day_rep["action"] = "reused_existing_remote_cache"
                    day_rep["status"] = "complete" if bounded_ok else "gate_failed"
                    day_rep["bounded_gap_formal_gate_passed"] = bounded_ok
                    day_rep["bounded_gap_formal_gate_reasons"] = bounded_reasons
                    day_rep["cache_persistence"] = {
                        "cache_key": hit_man["cache_key"],
                        "eligibility_status": hit_man.get("eligibility_status"),
                        "stream_status": hit_man.get("stream_status"),
                        "remote_fetch": hit_stats,
                        "npz_validation": hit_val,
                        "artifacts": hit_man.get("artifacts"),
                    }
                    day_rep["elapsed_s"] = round(time.time() - t_day, 2)
                    if bounded_ok:
                        reused_ok += 1
                    else:
                        failed_days += 1
                    print(f"BITGET_DAY_REUSED {date_utc} key={target_key} gate_ok={bounded_ok}", flush=True)
                    save()
                    continue
                shutil.rmtree(check_dir, ignore_errors=True)

                # 4. Single-pass batched download & streaming conversion of 96 Bitget partitions
                conv = BitgetSnapshotDiffStreamConverter(BASE_SYMBOL, config=collector_cfg, coverage_date=date_utc)
                parts_dir = day_scratch / "parts"
                out_cdir = day_scratch / "converted_out"
                total_raw_bytes = 0
                dl_elapsed = 0.0
                cv_elapsed = 0.0

                def _download_one(cand: dict[str, Any], batch_dir: Path) -> tuple[Path, Path, tuple, int]:
                    rel_m = _safe_rel(cand["source_manifest"], "raw")
                    rel_d = _safe_rel(cand["source_data"], "raw")
                    mp = batch_dir / rel_m
                    dp = batch_dir / rel_d
                    mp.parent.mkdir(parents=True, exist_ok=True)
                    archive._download_with_retry(ub.REMOTE, str(rel_m), mp, retries=3, sleeper=time.sleep)
                    archive._download_with_retry(ub.REMOTE, str(rel_d), dp, retries=3, sleeper=time.sleep)
                    mf = json.loads(mp.read_bytes())
                    archive._verify_three_way_index_manifest_data(
                        cand=cand, manifest_path=mp, manifest=mf, data_path=dp, run_id_filter=None,
                    )
                    return dp, mp, frozen_sort_key(mf, dp), int(dp.stat().st_size)

                bw = max(1, int(batch_windows))
                for b_idx in range(0, len(bg_cands), bw):
                    chunk = bg_cands[b_idx:b_idx + bw]
                    bdir = day_scratch / f"raw_batch_{b_idx:03d}"
                    bdir.mkdir(parents=True, exist_ok=True)
                    try:
                        t_dl = time.time()
                        with ThreadPoolExecutor(max_workers=min(int(download_workers), len(chunk))) as pool:
                            fetched = list(pool.map(lambda c: _download_one(c, bdir), chunk))
                        dl_elapsed += time.time() - t_dl
                        fetched.sort(key=lambda x: x[2])
                        t_cv = time.time()
                        for dp, mp, _, sz in fetched:
                            total_raw_bytes += sz
                            conv.process_partition(dp, mp, parts_dir, progress_every=0)
                        cv_elapsed += time.time() - t_cv
                        if ((b_idx // bw) + 1) % 4 == 0 or (b_idx + bw) >= len(bg_cands):
                            print(
                                "CONVERT_PROGRESS", date_utc,
                                f"{min(b_idx + bw, len(bg_cands))}/{len(bg_cands)}",
                                f"raw_gib={total_raw_bytes / (2**30):.3f}",
                                f"cv_s={cv_elapsed:.1f}",
                                f"rss_mb={ub.peak_rss_mb()}",
                                flush=True,
                            )
                    finally:
                        shutil.rmtree(bdir, ignore_errors=True)
                        gc.collect()

                # 5. Finalize & strictly check bounded-gap formal quality gate (NEVER force through bad days!)
                t_fin = time.time()
                sr = conv.finalize(parts_dir, out_cdir, meta_root / "meta", date_utc, allow_known_gaps=True)
                fin_elapsed = round(time.time() - t_fin, 2)
                del conv
                shutil.rmtree(parts_dir, ignore_errors=True)
                gc.collect()

                bounded_ok, bounded_reasons = bpc._is_bounded_gap_formal_ok(sr)
                day_rep["conversion_metrics"] = {
                    "raw_partitions": len(bg_cands),
                    "raw_bytes_downloaded": total_raw_bytes,
                    "raw_gib_downloaded": round(total_raw_bytes / (2 ** 30), 4),
                    "download_elapsed_s": round(dl_elapsed, 2),
                    "convert_elapsed_s": round(cv_elapsed, 2),
                    "finalize_elapsed_s": fin_elapsed,
                    "stream_status": sr.get("status"),
                    "failed_items": sr.get("failed_items"),
                    "bounded_gap_formal_gate_passed": bounded_ok,
                    "bounded_gap_formal_gate_reasons": bounded_reasons,
                    "first_real_snapshot_wall_ns": sr.get("first_real_snapshot_wall_ns"),
                    "first_real_snapshot_offset_ms": (
                        round((int(sr["first_real_snapshot_wall_ns"]) - day_start_ns) / 1e6, 3)
                        if sr.get("first_real_snapshot_wall_ns") is not None else None
                    ),
                    "order_diagnostics": sr.get("order_diagnostics"),
                    "hbt_event_types": sr.get("hbt_event_types"),
                    "hbt_time_range": sr.get("hbt_time_range"),
                    "exch_ahead_of_local": sr.get("exch_ahead_of_local"),
                    "snapshot_diff_audit": sr.get("snapshot_diff_audit"),
                    "books1_guardrail_audit": sr.get("books1_guardrail_audit"),
                    "trade_audit": sr.get("trade_audit"),
                    "trade_dedup": sr.get("trade_dedup"),
                    "gaps": sr.get("gaps"),
                    "switches": sr.get("switches"),
                    "switch_events_log": sr.get("switch_events_log"),
                    "depth_unavailable_intervals": sr.get("depth_unavailable_intervals"),
                    "execution_unavailable_intervals": sr.get("execution_unavailable_intervals"),
                    "channel_cadence": sr.get("channel_cadence"),
                    "artifacts": sr.get("artifacts"),
                }

                if not bounded_ok:
                    day_rep["action"] = "blocked_by_quality_gate"
                    day_rep["status"] = "gate_failed"
                    day_rep["elapsed_s"] = round(time.time() - t_day, 2)
                    failed_days += 1
                    print(f"BITGET_DAY_GATE_FAILED {date_utc} reasons={bounded_reasons}", flush=True)
                    save()
                    continue

                allow_known_gaps_for_formal = sr.get("status") == "ok_with_known_gaps"
                (out_cdir / "contract_spec.json").write_text(
                    json.dumps(
                        {"contract": contract_spec, "provenance": day_rep["bitget_contract_spec"]},
                        indent=2, sort_keys=True,
                    ) + "\n",
                    encoding="utf-8",
                )
                artifacts_spec = {
                    str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]}
                    for a in sr.get("artifacts", [])
                }
                man = write_exchange_cache_manifest(
                    out_cdir,
                    exchange=MAKING_EXCHANGE,
                    cache_role="maker_market",
                    base_symbol=BASE_SYMBOL,
                    date_utc=date_utc,
                    source_sha256=bg_src_sha,
                    source_partition_count=len(bg_cands),
                    converter_sha256=v3_sha,
                    converter_version=CONVERTER_VERSION,
                    artifacts_spec=artifacts_spec,
                    report_file="stream_report.json",
                    stream_status=sr["status"],
                    tier="formal",
                    contract_spec_sha256=spec_sha,
                    contract_spec_file="contract_spec.json",
                    contract_spec_summary=contract_spec,
                    dependency_versions=dep_versions,
                    qa_binding={"index_run_id": index_run_id, "eligibility_status": FORMAL_BITGET_STATUS},
                    eligibility_status=FORMAL_BITGET_STATUS,
                    allow_known_gaps_for_formal=allow_known_gaps_for_formal,
                )
                assert man["cache_key"] == target_key

                pre_val = bpc._validate_npz_bundle(out_cdir, man)
                upload_info = remote_cache.upload_and_verify_exchange_cache_dir(out_cdir, manifest=man)
                shutil.rmtree(out_cdir, ignore_errors=True)
                gc.collect()

                reuse_info: dict[str, Any] = {"ok": False}
                if verify_reuse_after_upload:
                    rdir = day_scratch / "reuse_verify_clean"
                    t_re = time.time()
                    try:
                        ok_re, re_reason, re_man, re_stats = remote_cache.try_fetch_verified_exchange_cache(
                            rdir,
                            exchange=MAKING_EXCHANGE,
                            cache_role="maker_market",
                            base_symbol=BASE_SYMBOL,
                            date_utc=date_utc,
                            source_sha256=bg_src_sha,
                            converter_sha256=v3_sha,
                            converter_version=CONVERTER_VERSION,
                            contract_spec_sha256=spec_sha,
                            tier="formal",
                        )
                        if not ok_re or re_man is None:
                            raise RuntimeError(f"{date_utc}: clean-dir reuse verification failed: {re_reason}")
                        re_val = bpc._validate_npz_bundle(rdir, re_man)
                        reuse_info = {
                            "ok": True,
                            "elapsed_s": round(time.time() - t_re, 2),
                            "cache_reason": re_reason,
                            "cache_key": re_man["cache_key"],
                            "remote_fetch": re_stats,
                            "npz_validation": re_val,
                        }
                    finally:
                        shutil.rmtree(rdir, ignore_errors=True)
                        gc.collect()
                        reuse_info["reuse_temp_cleaned"] = not rdir.exists()

                day_rep["action"] = "converted_and_uploaded"
                day_rep["status"] = "complete"
                day_rep["cache_persistence"] = {
                    "cache_key": man["cache_key"],
                    "eligibility_status": man["eligibility_status"],
                    "formal_bounded_gaps_allowed": man["formal_bounded_gaps_allowed"],
                    "remote_dir": upload_info["remote_dir"],
                    "artifacts": man["artifacts"],
                    "npz_validation_pre_upload": pre_val,
                    "remote_upload": upload_info,
                    "reuse_verification": reuse_info,
                    "local_temp_cleaned": not out_cdir.exists(),
                }
                day_rep["elapsed_s"] = round(time.time() - t_day, 2)
                converted_ok += 1
                print(
                    "BITGET_DAY_COMPLETE", date_utc,
                    f"key={man['cache_key']}",
                    f"status={sr['status']}",
                    f"reuse_ok={reuse_info.get('ok')}",
                    f"elapsed_s={day_rep['elapsed_s']}",
                    f"rss_mb={ub.peak_rss_mb()}",
                    flush=True,
                )
                save()
            except Exception as exc:
                day_rep["status"] = "failed"
                day_rep["error"] = f"{type(exc).__name__}: {exc}"[:2000]
                day_rep["trace"] = traceback.format_exc()[-3000:]
                day_rep["elapsed_s"] = round(time.time() - t_day, 2)
                failed_days += 1
                save()
                raise
            finally:
                shutil.rmtree(day_scratch, ignore_errors=True)
                gc.collect()

        report["summary"] = {
            "total_dates": len(clean_dates),
            "converted_and_uploaded": converted_ok,
            "reused_existing": reused_ok,
            "failed_or_blocked": failed_days,
            "all_dates_qualified": (converted_ok + reused_ok == len(clean_dates) and failed_days == 0),
        }
        report["status"] = "complete"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        print("BITGET_BATCH_CONVERT_COMPLETE", json.dumps(report["summary"]), flush=True)
        return report
    except Exception as exc:
        report["status"] = "failed"
        report["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        report["trace"] = traceback.format_exc()[-4000:]
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        raise
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        gc.collect()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", required=True, help="Comma-separated UTC dates (excluding 2026-11-28 and 2026-11-30)")
    ap.add_argument("--batch-tag", default="batch")
    ap.add_argument("--binance-inventory-csv", default="reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv")
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=8)
    ap.add_argument("--transfers", type=int, default=1)
    ap.add_argument("--checkers", type=int, default=2)
    ap.add_argument("--tpslimit", type=int, default=2)
    ap.add_argument("--bwlimit", default="10M")
    args = ap.parse_args(argv)
    run_bitget_batch_convert(
        dates=[d.strip() for d in args.dates.split(",") if d.strip()],
        batch_tag=args.batch_tag,
        binance_inventory_csv=args.binance_inventory_csv,
        batch_windows=args.batch_windows,
        download_workers=args.download_workers,
        transfers=args.transfers,
        checkers=args.checkers,
        tpslimit=args.tpslimit,
        bwlimit=args.bwlimit,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
