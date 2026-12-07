#!/usr/bin/env python3
"""Section 6.2 Phase 2 — Job 1: Bitget v3 Unit/HBT Tests + 2026-11-28 Pilot Conversion & Cadence Audit.

Strictly scoped to `2026-11-28 UTC` Bitget BTC (`bitget_v3`, `maker_market`):
  1. Verifies the three frozen converter scripts match `c7b01b52...` byte-for-byte.
  2. Executes ALL unit tests & real `hftbacktest==2.4.4` queue/matching/parity tests
     (`scripts/test_bitget_v3_converter_and_isolation.py --require-hbt`); aborts fail-closed
     before touching Drive if any test fails.
  3. Verifies the existing Binance BTC `2026-11-28` `signal_bbo` v2 cache (`stream_convert_v3_v2`,
     `c7b01b52...`, key `9385cde058cb60515f2e4a7f`) is intact on `gdrive_cache` — ZERO Binance
     raw download and ZERO Binance re-conversion.
  4. Downloads ONLY `2026-11-28` Bitget raw partitions (96 partitions) once via 3-way verification,
     converts BTC via independent `BitgetSnapshotDiffStreamConverter` (`bitget_snapshot_diff_v3`),
     checks bounded-gap formal criteria, writes formal-format v2 candidate cache marked
     `eligibility_status = "bitget_pilot_candidate_pending_approval"`, uploads throttled to
     `gdrive_cache`, cleans local temp, and performs clean-dir remote reuse verification.
  5. Outputs full `2026-11-28` normal channel cadence distributions (`books50`, `books1`,
     `publicTrade`) for data-quality-driven §10.2 silent-timeout calibration prior to replay.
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

ALLOWED_PILOT_DATE = "2026-11-28"
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bitget_v3"
BASE_SYMBOL = "BTC"
EXPECTED_FROZEN_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
EXPECTED_BINANCE_20261128_KEY = "9385cde058cb60515f2e4a7f"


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


def _is_bounded_gap_formal_ok(sr: dict[str, Any]) -> tuple[bool, list[str]]:
    """Strict §10.4 bounded-gap gate: ONLY allow `allow_known_gaps_for_formal=True` when all hard gates pass."""
    reasons: list[str] = []
    st = str(sr.get("status") or "")
    if st not in ("ok", "ok_with_known_gaps"):
        reasons.append(f"invalid_stream_status:{st}")
    if sr.get("local_loss_partitions"):
        reasons.append(f"local_loss_partitions:{len(sr['local_loss_partitions'])}")
    if sr.get("unrebuildable_depth_intervals"):
        reasons.append(f"unrebuildable_depth:{len(sr['unrebuildable_depth_intervals'])}")
    chrony = sr.get("chrony_uncertified_samples") or {}
    if any(int(v) > 0 for v in chrony.values()):
        reasons.append(f"chrony_uncertified:{chrony}")
    sdiff = sr.get("snapshot_diff_audit") or {}
    if int(sdiff.get("books50_parity_checks_failed") or 0) > 0:
        reasons.append(f"books50_parity_failed:{sdiff.get('books50_parity_checks_failed')}")
    taud = sr.get("trade_audit") or {}
    if int(taud.get("special_trade_violations_count") or 0) > 0:
        reasons.append(f"special_trade_violations:{taud.get('special_trade_violations_count')}")
    if (sr.get("coverage") or {}).get("status") != "complete":
        reasons.append(f"incomplete_coverage:{(sr.get('coverage') or {}).get('status')}")
    # Ensure failed_items (if any) contain ONLY known gap failures
    if st == "ok_with_known_gaps":
        from tokyo_l2_bt_stream_convert import only_known_gap_failures
        if not only_known_gap_failures(sr.get("failed_items") or []):
            reasons.append(f"non_gap_failures:{sr.get('failed_items')}")
    return len(reasons) == 0, reasons


def _validate_npz_bundle(cache_dir: Path, manifest: dict[str, Any]) -> dict[str, Any]:
    import numpy as np
    from hftbacktest import event_dtype
    from hftbacktest.data.validation import validate_event_order

    out: dict[str, Any] = {}
    for kind, info in sorted((manifest.get("artifacts") or {}).items()):
        p = cache_dir / str(info["file"])
        with np.load(p, allow_pickle=False) as z:
            if kind == "follower_l2_hbt":
                d = z["data"]
                if d.dtype != event_dtype:
                    raise ValueError(f"dtype mismatch for {p.name}: {d.dtype}")
                validate_event_order(d)
                out[kind] = {
                    "rows": int(len(d)),
                    "bytes": int(p.stat().st_size),
                    "first_local_ts": int(d["local_ts"][0]) if len(d) else None,
                    "last_local_ts": int(d["local_ts"][-1]) if len(d) else None,
                    "event_order_valid": True,
                }
            else:
                ts_key = "local_ts_ns" if "local_ts_ns" in z.files else z.files[0]
                ts = z[ts_key]
                out[kind] = {
                    "rows": int(len(ts)),
                    "bytes": int(p.stat().st_size),
                    "columns": list(z.files),
                    "first_local_ts": int(ts[0]) if len(ts) else None,
                    "last_local_ts": int(ts[-1]) if len(ts) else None,
                }
    return out


def run_bitget_pilot_convert(
    *,
    date_utc: str = ALLOWED_PILOT_DATE,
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
    if str(date_utc).strip() != ALLOWED_PILOT_DATE:
        raise ValueError(
            f"Section 6.2 Phase 2 pilot convert is strictly locked to {ALLOWED_PILOT_DATE}; got {date_utc!r}"
        )

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / f"bitget_pilot_convert_{date_utc.replace('-', '')}_report.json"
    t_all = time.time()

    report: dict[str, Any] = {
        "task": "bitget_pilot_convert_v3",
        "date_utc": date_utc,
        "signal_exchange": SIGNAL_EXCHANGE,
        "making_exchange": MAKING_EXCHANGE,
        "base_symbol": BASE_SYMBOL,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "backtest_executed": False,
        "binance_raw_downloaded": False,
        "holdout_2026_11_30_touched": False,
    }

    def save() -> None:
        report["elapsed_s"] = round(time.time() - t_all, 2)
        report["peak_rss_mb"] = ub.peak_rss_mb()
        _write_json(report_path, report)

    save()
    scratch = ub.SCRATCH / f"bitget_pilot_convert_{date_utc}"
    try:
        # 1. Setup Kaggle environment & verify frozen hashes
        report["setup"] = ub.setup_kaggle_env()
        importlib.invalidate_caches()

        from bitget_isolation_v3 import PILOT_CANDIDATE_STATUS, verify_bitget_cache_admission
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
        import test_bitget_v3_converter_and_isolation as test_suite

        assert_not_holdout_date(date_utc, stage5c_authorized=False)

        scripts_dir = Path(test_suite.__file__).resolve().parent
        qa_conv_path = CODE / "collector" / "python" / "qa_convert.py"
        frozen_sha = verify_original_frozen_converter_sha256(scripts_dir)
        assert frozen_sha == EXPECTED_FROZEN_SHA256
        v3_sha = bitget_v3_converter_sha256(
            scripts_dir=scripts_dir,
            collector_qa_convert_path=qa_conv_path if qa_conv_path.is_file() else None,
        )
        report["converter_hashes"] = {
            "original_frozen_converter_sha256": frozen_sha,
            "original_frozen_unchanged": frozen_sha == EXPECTED_FROZEN_SHA256,
            "bitget_v3_converter_version": CONVERTER_VERSION,
            "bitget_v3_converter_sha256": v3_sha,
            "hashes_distinct": v3_sha != frozen_sha,
        }
        save()

        # 2. Fail-closed execution of FULL Part A + Part B (real hftbacktest 2.4.4) unit test suite
        print("UNIT_TESTS_START", flush=True)
        t_ut = time.time()
        test_res = test_suite.run_all_tests(require_hbt=True)
        test_res["elapsed_s"] = round(time.time() - t_ut, 2)
        _write_json(out_dir / "bitget_pilot_unit_tests_report.json", test_res)
        report["unit_tests"] = {
            "all_executed_passed": bool(test_res.get("all_executed_passed")),
            "hbt_available": bool(test_res.get("hbt_available")),
            "part_a_count": len(test_res.get("part_a") or {}),
            "part_b_count": len(test_res.get("part_b") or {}),
            "elapsed_s": test_res["elapsed_s"],
        }
        if not test_res.get("all_executed_passed"):
            raise RuntimeError("Bitget v3 unit/HBT test suite failed; aborting conversion")
        print("UNIT_TESTS_ALL_PASSED", json.dumps(report["unit_tests"]), flush=True)
        save()

        # 3. Initialize remote gdrive_cache client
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
        save()

        # 4. Discover verified archive candidates for 2026-11-28 (Binance for key-check ONLY + Bitget for conversion)
        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        day_start_sec = day_start_s(date_utc)
        day_start_ns = day_start_sec * ub.NS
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
        if len(bin_cands) != WINDOWS_PER_DAY_15M or len(bg_cands) != WINDOWS_PER_DAY_15M:
            raise RuntimeError(f"Incomplete partitions: binance={len(bin_cands)}, bitget={len(bg_cands)}")

        # 5. Verify existing Binance 2026-11-28 signal_bbo cache WITHOUT downloading Binance raw data!
        bin_src_sha = source_partitions_digest(bin_cands)
        bin_key = compute_exchange_cache_key(
            exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=BASE_SYMBOL, date_utc=date_utc,
            source_sha256=bin_src_sha, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
            contract_spec_sha256="", tier="formal",
        )
        if bin_key != EXPECTED_BINANCE_20261128_KEY:
            raise RuntimeError(f"Binance 2026-11-28 signal_bbo key mismatch: {bin_key} != {EXPECTED_BINANCE_20261128_KEY}")
        bin_rdir = remote_cache.remote_exchange_cache_dir(
            exchange=SIGNAL_EXCHANGE, base_symbol=BASE_SYMBOL, date_utc=date_utc, cache_key=bin_key, tier="formal",
        )
        bin_remote_files = remote_cache.list_remote_files(bin_rdir)
        bin_names = sorted(str(e.get("Name") or "") for e in bin_remote_files)
        if "cache_manifest.json" not in bin_names:
            raise RuntimeError(f"Expected Binance 2026-11-28 signal_bbo cache missing at {bin_rdir}")
        report["binance_signal_cache_reuse_check"] = {
            "exchange": SIGNAL_EXCHANGE,
            "converter_version": "stream_convert_v3_v2",
            "converter_sha256": frozen_sha,
            "cache_key": bin_key,
            "remote_dir": bin_rdir,
            "remote_files": bin_names,
            "raw_binance_downloaded": False,
            "verified_present": True,
        }
        print("BINANCE_CACHE_REUSE_VERIFIED", bin_key, flush=True)
        save()

        # 6. Fetch 2026-11-28 Bitget meta & live contract spec
        scratch.mkdir(parents=True, exist_ok=True)
        meta_root = scratch / "meta_root"
        meta_files = fetch_meta(ub.REMOTE, date_utc, (MAKING_EXCHANGE,), meta_root)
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
        report["bitget_contract_spec"] = {
            "contract": contract_spec,
            "meta_file": live["meta_file"],
            "reply_wall_ns": live["reply_wall_ns"],
            "raw_sha256": live["raw_sha256"],
            "spec_sha256": spec_sha,
        }
        report["target_cache_identity"] = {
            "exchange": MAKING_EXCHANGE,
            "cache_role": "maker_market",
            "base_symbol": BASE_SYMBOL,
            "date_utc": date_utc,
            "source_sha256": bg_src_sha,
            "converter_version": CONVERTER_VERSION,
            "converter_sha256": v3_sha,
            "contract_spec_sha256": spec_sha,
            "tier": "formal",
            "eligibility_status": PILOT_CANDIDATE_STATUS,
            "cache_key": target_key,
        }
        save()

        # 7. Single-pass batched download & streaming conversion of 96 Bitget partitions
        conv = BitgetSnapshotDiffStreamConverter(BASE_SYMBOL, config=collector_cfg, coverage_date=date_utc)
        parts_dir = scratch / "parts"
        out_cdir = scratch / "converted_out"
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
            bdir = scratch / f"raw_batch_{b_idx:03d}"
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
                print(
                    "CONVERT_BATCH_DONE",
                    f"{min(b_idx + bw, len(bg_cands))}/{len(bg_cands)}",
                    f"raw_gib={total_raw_bytes / (2**30):.3f}",
                    f"rss_mb={ub.peak_rss_mb()}",
                    flush=True,
                )
            finally:
                shutil.rmtree(bdir, ignore_errors=True)
                gc.collect()

        # 8. Finalize, check bounded-gap formal gate (§10.4), write manifest, upload & verify reuse
        t_fin = time.time()
        sr = conv.finalize(parts_dir, out_cdir, meta_root / "meta", date_utc, allow_known_gaps=True)
        fin_elapsed = round(time.time() - t_fin, 2)
        shutil.rmtree(parts_dir, ignore_errors=True)
        gc.collect()

        bounded_ok, bounded_reasons = _is_bounded_gap_formal_ok(sr)
        report["conversion_metrics"] = {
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
        # Save compact cadence summary separately for fast inspection
        _write_json(out_dir / f"bitget_20261128_channel_cadence.json", sr.get("channel_cadence") or {})
        save()

        if not bounded_ok:
            raise RuntimeError(f"Bitget 2026-11-28 failed bounded-gap formal gate: {bounded_reasons}")

        allow_known_gaps_for_formal = sr.get("status") == "ok_with_known_gaps"
        cspec_path = out_cdir / "contract_spec.json"
        cspec_path.write_text(
            json.dumps(
                {"contract": contract_spec, "provenance": report["bitget_contract_spec"]},
                indent=2, sort_keys=True,
            ) + "\n",
            encoding="utf-8",
        )
        artifacts_spec = {
            str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]}
            for a in sr.get("artifacts", [])
        }
        import hftbacktest
        import numpy
        dep_versions = {
            "hftbacktest": getattr(hftbacktest, "__version__", "unknown"),
            "numpy": numpy.__version__,
            "converter_version": CONVERTER_VERSION,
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
            qa_binding={"index_run_id": index_run_id, "eligibility_status": PILOT_CANDIDATE_STATUS},
            eligibility_status=PILOT_CANDIDATE_STATUS,
            allow_known_gaps_for_formal=allow_known_gaps_for_formal,
        )
        assert man["cache_key"] == target_key

        # Pre-upload NPZ validation
        pre_val = _validate_npz_bundle(out_cdir, man)
        upload_info = remote_cache.upload_and_verify_exchange_cache_dir(out_cdir, manifest=man)
        shutil.rmtree(out_cdir, ignore_errors=True)
        gc.collect()

        # Clean-dir remote reuse verification
        reuse_info: dict[str, Any] = {"ok": False}
        if verify_reuse_after_upload:
            rdir = scratch / "reuse_verify_clean"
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
                    raise RuntimeError(f"clean-dir reuse verification failed: {re_reason}")
                re_val = _validate_npz_bundle(rdir, re_man)
                # Also verify §10.4 formal batch rejection & pilot authorization on the real manifest!
                ok_formal_rej, r_formal_rej = verify_bitget_cache_admission(re_man, allow_pilot_candidate=False)
                if ok_formal_rej:
                    raise AssertionError("Formal batch guard MUST reject unapproved pilot candidate!")
                admission_manifest = {
                    "schema": "bitget_pilot_cache_admission_manifest_v1",
                    "admission_state": PILOT_CANDIDATE_STATUS,
                    "formal_batch_allowed": False,
                    "exchange": MAKING_EXCHANGE,
                    "cache_role": "maker_market",
                    "base_symbol": BASE_SYMBOL,
                    "date_utc": date_utc,
                    "tier": "formal",
                    "cache_key": re_man["cache_key"],
                    "remote_dir": upload_info["remote_dir"],
                    "source_sha256": bg_src_sha,
                    "converter_version": CONVERTER_VERSION,
                    "converter_sha256": v3_sha,
                    "contract_spec_sha256": spec_sha,
                    "stream_status": re_man["stream_status"],
                    "formal_bounded_gaps_allowed": re_man["formal_bounded_gaps_allowed"],
                    "authorized_entrypoints": ["kaggle/tasks/bitget_pilot_replay.py"],
                    "signal_bbo_companion": {
                        "exchange": SIGNAL_EXCHANGE,
                        "cache_role": "signal_bbo",
                        "base_symbol": BASE_SYMBOL,
                        "date_utc": date_utc,
                        "converter_version": "stream_convert_v3_v2",
                        "converter_sha256": frozen_sha,
                        "cache_key": bin_key,
                        "remote_dir": bin_rdir,
                    },
                    "artifacts": re_man["artifacts"],
                }
                ok_pilot_auth, r_pilot_auth = verify_bitget_cache_admission(
                    re_man,
                    allow_pilot_candidate=True,
                    admission_manifest=admission_manifest,
                    entrypoint_name="kaggle/tasks/bitget_pilot_replay.py",
                )
                if not ok_pilot_auth:
                    raise AssertionError(f"Pilot authorization failed: {r_pilot_auth}")
                _write_json(out_dir / "bitget_pilot_cache_admission_manifest.json", admission_manifest)
                reuse_info = {
                    "ok": True,
                    "elapsed_s": round(time.time() - t_re, 2),
                    "cache_reason": re_reason,
                    "cache_key": re_man["cache_key"],
                    "remote_fetch": re_stats,
                    "npz_validation": re_val,
                    "formal_batch_rejection_verified": (not ok_formal_rej),
                    "formal_batch_rejection_reason": r_formal_rej,
                    "pilot_entrypoint_authorization_verified": ok_pilot_auth,
                }
            finally:
                shutil.rmtree(rdir, ignore_errors=True)
                gc.collect()
                reuse_info["reuse_temp_cleaned"] = not rdir.exists()

        report["cache_persistence"] = {
            "cache_key": man["cache_key"],
            "eligibility_status": man["eligibility_status"],
            "formal_bounded_gaps_allowed": man["formal_bounded_gaps_allowed"],
            "npz_validation_pre_upload": pre_val,
            "remote_upload": upload_info,
            "reuse_verification": reuse_info,
            "local_temp_cleaned": not out_cdir.exists(),
        }
        report["status"] = "complete"
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        print(
            "BITGET_PILOT_CONVERT_COMPLETE",
            f"key={man['cache_key']}",
            f"status={sr['status']}",
            f"reuse_ok={reuse_info.get('ok')}",
            f"rss_mb={ub.peak_rss_mb()}",
            flush=True,
        )
        return report
    except Exception as exc:
        report["status"] = "failed"
        report["error"] = f"{type(exc).__name__}: {exc}"[:2000]
        report["trace"] = traceback.format_exc()[-4000:]
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        save()
        raise
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date", default=ALLOWED_PILOT_DATE)
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=8)
    ap.add_argument("--transfers", type=int, default=1)
    ap.add_argument("--checkers", type=int, default=2)
    ap.add_argument("--tpslimit", type=int, default=2)
    ap.add_argument("--bwlimit", default="10M")
    args = ap.parse_args(argv)
    run_bitget_pilot_convert(
        date_utc=args.date,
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
