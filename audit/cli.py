#!/usr/bin/env python3
"""Unified CLI entrypoint for incremental Tokyo L2 data auditing (read-only).

Supports:
  - Local directory partition scanning (`--source-mode local`)
  - Verified remote `[qa]` rclone archive scanning (`--source-mode rclone`, Kaggle)
  - Selective `--window-filter` for Phase 2 small-scale real-archive acceptance or Phase 4 targeted windows
  - Toggleable `--checks` modules
  - Bounded prefetch queue (`--prefetch-size`, `--download-workers`)
  - Periodic atomic checkpointing (`--checkpoint-every`) and lossless `--resume`
  - Cross-day orderbook stitching (`--seed-checkpoint`)
  - Strict holdout date enforcement (`2026-11-30` and later hard-blocked)
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import tempfile
from typing import Any

from audit import ALLOWED_AUDIT_DATES
from audit.checks import ALL_CHECKS, DEFAULT_INCREMENTAL_CHECKS
from audit.prefetch import LocalPartitionSource, RemoteRcloneArchiveSource
from audit.runner import run_exchange_day_audit
from scripts.tokyo_l2_raw_audit import ALL_EXCHANGES, load_chrony_day_summary


def _discover_local_partitions(raw_dir: Path, window_filter: set[str] | None) -> list[tuple[str, Path, Path]]:
    items: list[tuple[str, Path, Path]] = []
    for mpath in sorted(raw_dir.rglob("*.manifest.json")):
        dpath = mpath.with_name(mpath.name.removesuffix(".manifest.json") + ".tsv.zst")
        if not dpath.is_file():
            continue
        mf = json.loads(mpath.read_bytes())
        wid = str(mf.get("window_id") or mpath.stem)
        if window_filter is not None and wid not in window_filter:
            continue
        items.append((wid, dpath, mpath))
    return sorted(items, key=lambda x: x[0])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--exchange", required=True, choices=ALL_EXCHANGES)
    ap.add_argument("--date-utc", required=True)
    ap.add_argument("--source-mode", choices=("local", "rclone"), default="local")
    ap.add_argument("--raw-dir", type=Path, default=None, help="Local raw partition directory (source-mode=local)")
    ap.add_argument("--remote", default="qa:", help="rclone read-only remote (source-mode=rclone)")
    ap.add_argument("--collector-config", type=Path, default=None, help="Collector config JSON (source-mode=rclone)")
    ap.add_argument("--run-id", default="trial15_20261122T0745Z")
    ap.add_argument("--window-filter", nargs="*", default=None, help="Optional subset of window_ids to scan")
    ap.add_argument("--checks", nargs="+", default=list(DEFAULT_INCREMENTAL_CHECKS), choices=ALL_CHECKS)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--prefetch-size", type=int, default=4)
    ap.add_argument("--download-workers", type=int, default=2)
    ap.add_argument("--checkpoint-every", type=int, default=16)
    ap.add_argument("--checkpoint-path", type=Path, default=None)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--seed-checkpoint", type=Path, default=None)
    ap.add_argument("--full-day", action="store_true", help="Enforce strict 96-window UTC day completeness (default when --window-filter is omitted)")
    ap.add_argument("--partial-day", action="store_true", help="Allow partial-window runs without flagging incomplete_day")
    ap.add_argument("--git-sha", default="")
    ap.add_argument("--collector-sha", default="")
    args = ap.parse_args(argv)

    if args.date_utc not in ALLOWED_AUDIT_DATES:
        raise ValueError(
            f"Date {args.date_utc!r} is outside allowed 7-day window {sorted(ALLOWED_AUDIT_DATES)}; "
            "2026-11-30 holdout is strictly blocked."
        )

    wfilter = set(args.window_filter) if args.window_filter else None
    full_day_mode = True if args.full_day else (False if (args.partial_day or wfilter is not None) else True)
    multipliers: dict[str, float] | None = None
    contract_specs: dict[str, dict[str, Any]] | None = None
    chrony_info: dict[str, Any] | None = None

    with tempfile.TemporaryDirectory(prefix="tokyo_l2_unified_audit_") as stage_td:
        stage_dir = Path(stage_td)
        if args.source_mode == "local":
            if args.raw_dir is None:
                raise ValueError("--raw-dir is required when --source-mode=local")
            items = _discover_local_partitions(args.raw_dir, wfilter)
            source = LocalPartitionSource(items)
        else:
            if args.collector_config is None:
                raise ValueError("--collector-config is required when --source-mode=rclone")
            from kaggle.tasks.raw_data_audit import _resolve_exchange_specs
            from scripts.tokyo_l2_bt_fetch import fetch_meta
            from scripts.tokyo_l2_raw_audit import day_bounds_ns

            cfg = json.loads(args.collector_config.read_text(encoding="utf-8"))
            meta_root = stage_dir / "meta_root"
            meta_root.mkdir(parents=True, exist_ok=True)
            fetch_meta(args.remote, args.date_utc, (args.exchange,), meta_root)
            meta_dir = meta_root / "meta"
            chrony_csv = meta_dir / "chrony" / f"chrony_{args.date_utc.replace('-', '')}.csv"
            chrony_info = load_chrony_day_summary(chrony_csv if chrony_csv.is_file() else None, args.date_utc)
            day_s, _ = day_bounds_ns(args.date_utc)
            multipliers, contract_specs = _resolve_exchange_specs(args.remote, meta_dir, args.exchange, day_s)
            source = RemoteRcloneArchiveSource(
                remote=args.remote,
                collector_config=cfg,
                exchange=args.exchange,
                date_utc=args.date_utc,
                stage_dir=stage_dir / "raw_stage",
                run_id=args.run_id,
                window_filter=wfilter,
            )

        report = run_exchange_day_audit(
            exchange=args.exchange,
            date_utc=args.date_utc,
            source=source,
            out_dir=args.out_dir,
            enabled_checks=args.checks,
            multipliers=multipliers,
            contract_specs=contract_specs,
            chrony_info=chrony_info,
            prefetch_size=args.prefetch_size,
            download_workers=args.download_workers,
            checkpoint_every=args.checkpoint_every,
            checkpoint_path=args.checkpoint_path,
            resume=args.resume,
            seed_checkpoint_path=args.seed_checkpoint,
            input_version={"git_sha": args.git_sha, "collector_sha": args.collector_sha},
            code_version=args.git_sha or None,
            full_day_mode=full_day_mode,
        )
        print(
            "UNIFIED_AUDIT_DONE",
            json.dumps({
                "status": report["status"],
                "exchange": report["exchange"],
                "date_utc": report["date_utc"],
                "partitions": report["archive_integrity"]["partitions_scanned"],
                "complete_96_windows": report["archive_integrity"]["complete_96_windows"],
                "lines": report["archive_integrity"]["total_lines"],
                "anomalies": report["anomaly_summary"]["total_anomalies_counted"],
                "trade_gaps": report["anomaly_summary"]["trade_gaps_total_events"],
                "timing": report["timing"],
                "peak_rss_mb": report["peak_rss_mb"],
            }, ensure_ascii=False),
            flush=True,
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
