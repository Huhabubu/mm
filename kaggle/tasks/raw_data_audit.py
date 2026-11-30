#!/usr/bin/env python3
"""Independent full-EOF raw market data audit Kaggle task (NO strategy backtest).

Downloads and streams every archived 15-minute `.tsv.zst` partition for requested
`(exchange, date_utc)` pairs from line 1 to EOF, verifies SHA-256 / manifest / sequence /
orderbook / trade protocol integrity, records all A/B connection faults & unavailable
intervals, and computes Chapter 4 descriptive market statistics.

Strict boundaries:
  - Read-only access to raw archive (`[qa]` / `scope=drive.readonly`).
  - Hard-blocks 2026-11-30 (independent holdout) and dates >= 2026-11-30.
  - Deletes each `.tsv.zst` immediately after scanning to keep disk usage minimal.
  - Writes compact JSON summaries only (zero raw market payloads or credentials).
  - Never executes any strategy backtest.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
import gc
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from typing import Any

WORK = Path("/kaggle/working")
REMOTE = "qa:"
CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
DEFAULT_COLLECTOR_CONFIG = CODE / "collector" / "specs" / "config.trial_15m.json"
AUDIT_SCRATCH = Path("/tmp/tokyo_l2_raw_audit")

ALLOWED_AUDIT_DATES = frozenset({
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
})


def _ensure_sys_path() -> None:
    for p in (
        CODE / "repo" / "scripts",
        CODE / "collector" / "python",
        Path(__file__).resolve().parents[2] / "scripts",
        Path(__file__).resolve().parents[2] / "kaggle" / "tasks",
    ):
        s = str(p)
        if p.exists() and s not in sys.path:
            sys.path.insert(0, s)


def _peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def setup_audit_env() -> dict[str, Any]:
    """Configure Kaggle env (rclone + read-only Drive [qa] + zstandard) and optional orjson."""
    import importlib

    _ensure_sys_path()
    import unified_backtest as ub

    env_info = ub.setup_kaggle_env()
    orjson_installed = False
    orjson_importable = False
    orjson_err = ""
    try:
        import orjson  # noqa: F401
        orjson_installed = True
        orjson_importable = True
    except ImportError:
        r_oj = subprocess.run(
            [sys.executable, "-m", "pip", "install", "-q", "orjson"],
            capture_output=True, text=True,
        )
        if r_oj.returncode == 0:
            orjson_installed = True
            importlib.invalidate_caches()
            try:
                import orjson  # noqa: F401
                orjson_importable = True
            except ImportError as exc:
                orjson_err = f"{type(exc).__name__}: {exc}"
        else:
            orjson_err = (r_oj.stderr or r_oj.stdout or "")[-300:]
    env_info["orjson_installed"] = orjson_installed
    env_info["orjson_importable"] = orjson_importable
    if orjson_err:
        env_info["orjson_error"] = orjson_err
    return env_info


def _resolve_exchange_specs(
    remote: str,
    meta_dir: Path,
    exchange: str,
    day_start_ns: int,
) -> tuple[dict[str, float], dict[str, dict[str, Any]]]:
    """Load historical contract specs (observed <= day_start_ns) for all 6 symbols."""
    import hourly_incremental_qa as archive
    from tokyo_l2_exchange_adapters import load_live_contract_from_meta, to_native_symbol
    from tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, parse_binance_exchange_info

    multipliers: dict[str, float] = {s: 1.0 for s in ALL_SYMBOLS}
    specs: dict[str, dict[str, Any]] = {}

    if exchange == BINANCE:
        metas = []
        for path in sorted((meta_dir / "specs").glob("binance_futures_*.meta.json")):
            meta = json.loads(path.read_text(encoding="utf-8"))
            if meta.get("exchange") == BINANCE and int(meta.get("reply_wall_ns") or 0) <= day_start_ns:
                metas.append((int(meta["reply_wall_ns"]), path.name, meta))
        if metas:
            reply_ns, meta_name, meta = max(metas, key=lambda x: (x[0], x[1]))
            raw_name = str(meta["raw_file"])
            if Path(raw_name).name == raw_name and raw_name.startswith("binance_futures_"):
                with tempfile.TemporaryDirectory() as td:
                    raw_path = Path(td) / raw_name
                    archive._download_with_retry(remote, "meta/specs/" + raw_name, raw_path, retries=3, sleeper=time.sleep)
                    raw_bytes = raw_path.read_bytes()
                if hashlib.sha256(raw_bytes).hexdigest() != meta["sha256"]:
                    raise ValueError("Binance exchangeInfo snapshot digest mismatch")
                parsed = parse_binance_exchange_info(json.loads(raw_bytes))
                for sym, sp in parsed.items():
                    sp["meta_file"] = meta_name
                    sp["reply_wall_ns"] = reply_ns
                    sp["raw_sha256"] = meta["sha256"]
                    specs[sym] = sp
                    multipliers[sym] = float(sp.get("contract_multiplier") or 1.0)
        return multipliers, specs

    for sym in ALL_SYMBOLS:
        native = to_native_symbol(exchange, sym)
        live = load_live_contract_from_meta(remote, meta_dir, exchange, native, day_start_ns)
        c = live["contract"]
        ctval = float(c.get("contract_value") or c.get("contract_size") or 1.0)
        multipliers[sym] = ctval
        specs[sym] = {
            "native_symbol": native,
            "price_tick": c.get("tick_size"),
            "qty_step": c.get("lot_size"),
            "min_qty": c.get("min_order_size"),
            "contract_multiplier": ctval,
            "api_maker_fee_rate": c.get("api_maker_fee_rate"),
            "api_taker_fee_rate": c.get("api_taker_fee_rate"),
            "meta_file": live.get("meta_file"),
            "reply_wall_ns": live.get("reply_wall_ns"),
            "raw_sha256": live.get("raw_sha256"),
            "spec_sha256": live.get("spec_sha256"),
        }
    return multipliers, specs


def _audit_one_exchange_day(task_spec: dict[str, Any]) -> dict[str, Any]:
    """Worker entrypoint: download, full-EOF scan, and summarize one (exchange, date_utc)."""
    _ensure_sys_path()
    import hourly_incremental_qa as archive
    from qa_convert import load_spec_change_isolations
    from tokyo_l2_bt_fetch import _safe_rel, day_start_s, fetch_meta
    from tokyo_l2_raw_audit import (
        ALL_SYMBOLS,
        ExchangeDayAuditor,
        day_bounds_ns,
        load_chrony_day_summary,
        norm_base_symbol,
    )

    exchange = str(task_spec["exchange"])
    date_utc = str(task_spec["date_utc"])
    out_dir = Path(task_spec["out_dir"])
    collector_cfg = json.loads(Path(task_spec["collector_config"]).read_text(encoding="utf-8"))
    run_id = str(task_spec.get("run_id") or "")
    batch_windows = int(task_spec.get("batch_windows", 8))
    download_workers = int(task_spec.get("download_workers", 4))

    t0 = time.time()
    work_dir = AUDIT_SCRATCH / f"{date_utc}_{exchange}_{os.getpid()}"
    work_dir.mkdir(parents=True, exist_ok=True)
    meta_root = work_dir / "meta_root"
    raw_stage = work_dir / "raw_stage"
    meta_root.mkdir(parents=True, exist_ok=True)
    raw_stage.mkdir(parents=True, exist_ok=True)

    try:
        d_start_s = day_start_s(date_utc)
        day_start_ns, day_end_ns = day_bounds_ns(date_utc)

        # 1. Discover verified partitions for this (exchange, date_utc)
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            REMOTE, collector_cfg, since_date=date_utc, since_start_s=d_start_s,
            run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
        chosen = sorted(
            [c for c in candidates if c["exchange"] == exchange and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )

        # 2. Fetch Chrony & contract spec metadata
        fetch_meta(REMOTE, date_utc, (exchange,), meta_root)
        meta_dir = meta_root / "meta"
        chrony_csv = meta_dir / "chrony" / f"chrony_{date_utc.replace('-', '')}.csv"
        chrony_info = load_chrony_day_summary(chrony_csv if chrony_csv.is_file() else None, date_utc)
        multipliers, specs = _resolve_exchange_specs(REMOTE, meta_dir, exchange, day_start_ns)

        raw_spec_iso = load_spec_change_isolations(meta_dir)
        spec_change_events = list(raw_spec_iso.get((exchange, date_utc), ()))
        spec_iso_by_sym: dict[str, list[tuple[int, int]]] = {s: [] for s in ALL_SYMBOLS}
        for ev in spec_change_events:
            # Only apply an unavailable interval when an explicit isolation_required span is present;
            # never fabricate a synthetic 60s outage from routine utc_midnight spec poll diffs.
            if ev.get("isolation_required") is True and ev.get("start_wall_ns") and ev.get("end_wall_ns"):
                s_ns = int(ev["start_wall_ns"])
                e_ns = int(ev["end_wall_ns"])
                b = norm_base_symbol(ev.get("symbol"))
                if b:
                    spec_iso_by_sym[b].append((s_ns, e_ns))
                else:
                    for sym in ALL_SYMBOLS:
                        spec_iso_by_sym[sym].append((s_ns, e_ns))

        auditor = ExchangeDayAuditor(
            exchange,
            date_utc,
            multipliers=multipliers,
            contract_specs=specs,
            chrony_info=chrony_info,
            spec_isolations=spec_iso_by_sym,
        )

        # 3. Stream download + scan in small window batches, deleting .tsv.zst immediately
        download_s = 0.0
        scan_s = 0.0

        def download_one(c: dict[str, Any]) -> tuple[dict[str, Any], Path, Path, dict[str, Any]]:
            rel_m = _safe_rel(c["source_manifest"], "raw")
            rel_d = _safe_rel(c["source_data"], "raw")
            mpath = raw_stage / rel_m
            dpath = raw_stage / rel_d
            mpath.parent.mkdir(parents=True, exist_ok=True)
            archive._download_with_retry(REMOTE, str(rel_m), mpath, retries=3, sleeper=time.sleep)
            archive._download_with_retry(REMOTE, str(rel_d), dpath, retries=3, sleeper=time.sleep)
            mf = json.loads(mpath.read_bytes())
            archive._verify_three_way_index_manifest_data(
                cand=c, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=(run_id or None),
            )
            return c, dpath, mpath, mf

        for b_idx in range(0, len(chosen), batch_windows):
            batch = chosen[b_idx : b_idx + batch_windows]
            t_dl = time.time()
            with ThreadPoolExecutor(max_workers=download_workers) as pool:
                downloaded = list(pool.map(download_one, batch))
            download_s += time.time() - t_dl
            downloaded.sort(key=lambda x: str(x[0]["window_id"]))

            t_sc = time.time()
            for cand, dpath, mpath, mf in downloaded:
                wid = str(cand["window_id"])
                try:
                    auditor.scan_partition(dpath, mf, wid)
                finally:
                    if dpath.exists():
                        dpath.unlink()
                    if mpath.exists():
                        mpath.unlink()
            scan_s += time.time() - t_sc
            done_n = b_idx + len(batch)
            if done_n % 24 == 0 or done_n == len(chosen):
                print(
                    f"AUDIT_PROGRESS {date_utc} {exchange} windows={done_n}/{len(chosen)} "
                    f"dl_s={download_s:.1f} scan_s={scan_s:.1f} lines={auditor.total_lines:,} "
                    f"rss_mb={_peak_rss_mb()}",
                    flush=True,
                )

        report = auditor.finalize()
        report["run_id"] = run_id or index_run_id
        report["index_effective_run_id"] = index_run_id
        report["spec_change_events_count"] = len(spec_change_events)
        report["spec_change_events"] = spec_change_events[:20]
        report["timing"] = {
            "download_elapsed_s": round(download_s, 2),
            "scan_elapsed_s": round(scan_s, 2),
            "total_elapsed_s": round(time.time() - t0, 2),
        }

        out_path = out_dir / f"audit_{exchange}_{date_utc}.json"
        tmp_path = out_dir / f".audit_{exchange}_{date_utc}.json.tmp"
        tmp_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        tmp_path.replace(out_path)

        return {
            "exchange": exchange,
            "date_utc": date_utc,
            "status": "ok",
            "report_file": out_path.name,
            "partitions_scanned": report["archive_integrity"]["partitions_scanned"],
            "compressed_gib": report["archive_integrity"]["total_compressed_gib"],
            "total_lines": report["archive_integrity"]["total_lines"],
            "sha256_failures": len(report["archive_integrity"]["sha256_failures"]),
            "manifest_mismatches": len(report["archive_integrity"]["manifest_mismatches"]),
            "switches_total": report["connection_summary"]["switches_total"],
            "dual_gap_count": report["connection_summary"]["dual_gap_count"],
            "local_loss_events": report["connection_summary"]["local_loss_events"],
            "timing": report["timing"],
            "peak_rss_mb": report["peak_rss_mb"],
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        gc.collect()


def main(argv: list[str] | None = None) -> int:
    _ensure_sys_path()
    import unified_backtest as ub

    all_exchanges = ("binance_futures", "gate_futures", "bybit_linear", "bitget_v3")
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", nargs="+", required=True, help="UTC dates in 2026-11-23..2026-11-29")
    ap.add_argument("--exchanges", nargs="+", default=list(all_exchanges))
    ap.add_argument("--run-id", default="trial15_20261122T0745Z")
    ap.add_argument("--exchange-workers", type=int, default=2,
                    help="Concurrent (exchange, date) worker processes")
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=4)
    ap.add_argument("--collector-config", type=Path, default=DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--out-dir", type=Path, default=WORK)
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    args = ap.parse_args(argv)

    for d in args.dates:
        if d not in ALLOWED_AUDIT_DATES:
            raise ValueError(
                f"Date {d!r} is outside allowed 7-day audit window {sorted(ALLOWED_AUDIT_DATES)}; "
                "2026-11-30 holdout and later dates are strictly forbidden in this task."
            )
    for ex in args.exchanges:
        if ex not in all_exchanges:
            raise ValueError(f"Unsupported exchange {ex!r}; allowed: {all_exchanges}")

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / "raw_audit_summary.json"

    summary: dict[str, Any] = {
        "task": "tokyo_l2_independent_raw_audit",
        "backtest_executed": False,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(args.dates),
        "exchanges": list(args.exchanges),
        "run_id": args.run_id,
        "setup": {},
        "items": [],
        "failed_items": [],
    }

    def save_summary() -> None:
        summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    try:
        if not args.skip_kaggle_setup:
            summary["setup"] = setup_audit_env()
        save_summary()

        # Order heaviest exchange (binance_futures) first across all dates for optimal multi-core load balance
        ex_order = {"binance_futures": 0, "bitget_v3": 1, "bybit_linear": 2, "gate_futures": 3}
        ordered_exchanges = sorted(args.exchanges, key=lambda x: ex_order.get(x, 9))
        tasks = [
            {
                "date_utc": d,
                "exchange": ex,
                "out_dir": str(out_dir),
                "collector_config": str(args.collector_config),
                "run_id": args.run_id,
                "batch_windows": args.batch_windows,
                "download_workers": args.download_workers,
            }
            for ex in ordered_exchanges
            for d in args.dates
        ]

        workers = max(1, min(int(args.exchange_workers), len(tasks)))
        if workers == 1:
            for t in tasks:
                try:
                    res = _audit_one_exchange_day(t)
                    summary["items"].append(res)
                except Exception as exc:
                    err = {
                        "exchange": t["exchange"],
                        "date_utc": t["date_utc"],
                        "status": "failed",
                        "error": f"{type(exc).__name__}: {exc}"[:1500],
                        "trace": traceback.format_exc()[-2500:],
                    }
                    summary["failed_items"].append(err)
                save_summary()
        else:
            with ProcessPoolExecutor(max_workers=workers) as pool:
                fut_map = {pool.submit(_audit_one_exchange_day, t): t for t in tasks}
                for fut in as_completed(fut_map):
                    t = fut_map[fut]
                    try:
                        res = fut.result()
                        summary["items"].append(res)
                    except Exception as exc:
                        err = {
                            "exchange": t["exchange"],
                            "date_utc": t["date_utc"],
                            "status": "failed",
                            "error": f"{type(exc).__name__}: {exc}"[:1500],
                            "trace": traceback.format_exc()[-2500:],
                        }
                        summary["failed_items"].append(err)
                    save_summary()

        summary["items"].sort(key=lambda x: (x["date_utc"], x["exchange"]))
        all_ok = len(summary["failed_items"]) == 0 and len(summary["items"]) == len(tasks)
        summary["status"] = "complete" if all_ok else "failed"
        summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        summary["totals"] = {
            "exchange_days_completed": len(summary["items"]),
            "exchange_days_expected": len(tasks),
            "partitions_scanned": sum(int(x["partitions_scanned"]) for x in summary["items"]),
            "compressed_gib": round(sum(float(x["compressed_gib"]) for x in summary["items"]), 3),
            "total_lines": sum(int(x["total_lines"]) for x in summary["items"]),
            "disk_free_gib": {
                p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
                for p in ("/kaggle/working", "/tmp") if Path(p).exists()
            },
        }
        save_summary()
        print("RAW_AUDIT_DONE", json.dumps(summary["totals"], ensure_ascii=False), flush=True)
        return 0 if all_ok else 2
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(AUDIT_SCRATCH, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
