#!/usr/bin/env python3
"""Merge Batch A + Batch B grouped v2 batch conversion reports into unified 84-cache deliverables.

Produces:
  - `merged_84_cache_inventory.csv`: full 84-row table (date, exchange, role, symbol, tier,
    cache_key, remote_dir, bytes, stream_status, reuse_verified, cross_day_mode, seed_sha256).
  - `merged_batch_convert_summary.json`: unified summary, totals, Google Drive size, per-group
    resource/performance comparison, and Bybit 11-25 6-symbol cross-day continuity summary.
  - `updated_bybit_eligibility_v2.csv` + `updated_bybit_eligibility_v2.json`: updated candidate
    market-day eligibility table explicitly separating:
      * `cache_conversion_status` (complete / diagnostic / failed)
      * `data_eligibility_status` (tier1_formal_eligible / tier1_formal_eligible_cross_day_seeded /
        diagnostic_halfday_1200_2400Z / deferred_venue_pending_policy)
      * `backtest_confirmation_status` (day1_confirmed_20261128_btc / pending_backtest_run)
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any


def merge_batch_reports(
    report_paths: list[Path],
    *,
    base_eligibility_csv: Path,
    out_dir: Path,
) -> dict[str, Any]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    # Deduplicate by (date_utc, exchange, base_symbol), keeping the latest completed record
    by_key: dict[tuple[str, str, str], dict[str, Any]] = {}
    groups_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    seeds_exported: dict[str, Any] = {}
    cross_day_continuity: dict[str, Any] = {}
    batch_meta: list[dict[str, Any]] = []

    for rp in report_paths:
        doc = json.loads(Path(rp).read_text(encoding="utf-8"))
        batch_meta.append({
            "report_file": Path(rp).name,
            "batch_label": doc.get("batch_label"),
            "status": doc.get("status"),
            "dates": doc.get("dates"),
            "converter_sha256": doc.get("converter_sha256"),
            "started_utc": doc.get("started_utc"),
            "finished_utc": doc.get("finished_utc"),
            "elapsed_s": doc.get("elapsed_s"),
            "peak_rss_mb": doc.get("peak_rss_mb"),
            "summary": doc.get("summary"),
        })
        for k, v in (doc.get("cross_day_seeds_exported") or {}).items():
            seeds_exported[k] = v
        for k, v in (doc.get("cross_day_continuity") or {}).items():
            cross_day_continuity[k] = v
        for g in doc.get("groups") or ():
            groups_by_key[(str(g["date_utc"]), str(g["exchange"]))] = g
        for it in doc.get("items") or ():
            k = (str(it["date_utc"]), str(it["exchange"]), str(it["base_symbol"]))
            prev = by_key.get(k)
            if prev is None or it.get("status") == "complete" or prev.get("status") != "complete":
                by_key[k] = it

    ordered_items = [by_key[k] for k in sorted(by_key.keys())]
    ordered_groups = [groups_by_key[k] for k in sorted(groups_by_key.keys())]

    # Write unified 84-cache inventory CSV
    inv_fields = [
        "date_utc", "exchange", "cache_role", "base_symbol", "tier", "status", "cache_hit",
        "cache_reason", "stream_status", "eligibility_status", "cache_key", "remote_dir",
        "total_bytes", "reuse_verified", "cross_day_mode", "cross_day_seed_sha256",
        "download_elapsed_s", "convert_elapsed_s", "finalize_elapsed_s", "upload_elapsed_s",
        "reuse_elapsed_s", "peak_rss_mb", "error",
    ]
    inv_csv = out_dir / "merged_84_cache_inventory.csv"
    with inv_csv.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=inv_fields)
        w.writeheader()
        for it in ordered_items:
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

    # Update Bybit priority candidate market-day eligibility table (42 market-days)
    updated_elig_rows: list[dict[str, Any]] = []
    with Path(base_eligibility_csv).open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            d = row["date_utc"]
            sym = row["symbol"]
            sig_it = by_key.get((d, "binance_futures", sym))
            mak_it = by_key.get((d, "bybit_linear", sym))
            sig_ok = bool(sig_it and sig_it.get("status") == "complete" and (sig_it.get("reuse_verification") or {}).get("ok"))
            mak_ok = bool(mak_it and mak_it.get("status") == "complete" and (mak_it.get("reuse_verification") or {}).get("ok"))
            mak_tier = str(mak_it.get("tier") or "") if mak_it else ""
            mak_xmode = str(mak_it.get("cross_day_mode") or "") if mak_it else ""

            if sig_ok and mak_ok and mak_tier == "formal":
                conv_status = "complete_formal_verified"
                if d == "2026-11-25" and mak_xmode == "cross_day_seed_verified":
                    data_elig = "tier1_formal_eligible_cross_day_seeded"
                elif sig_it and sig_it.get("stream_status") == "ok_with_known_gaps":
                    data_elig = "tier1_formal_eligible_with_isolated_signal_gap"
                else:
                    data_elig = "tier1_formal_eligible"
            elif sig_ok and mak_ok and mak_tier == "diagnostic":
                conv_status = "complete_diagnostic_halfday_verified"
                data_elig = "diagnostic_halfday_1200_2400Z_not_for_full_day_pool"
            else:
                conv_status = "incomplete_or_failed"
                data_elig = "pending_or_blocked"

            bt_status = (
                "day1_acceptance_confirmed_run_46850974289"
                if (d == "2026-11-28" and sym == "BTC")
                else "pending_formal_backtest"
            )
            updated_elig_rows.append({
                "date_utc": d,
                "signal_exchange": "binance_futures",
                "making_exchange": "bybit_linear",
                "symbol": sym,
                "prev_eligibility_status": row.get("eligibility_status", ""),
                "cache_conversion_status": conv_status,
                "data_eligibility_status": data_elig,
                "backtest_confirmation_status": bt_status,
                "signal_cache_key": (sig_it or {}).get("cache_key", ""),
                "signal_stream_status": (sig_it or {}).get("stream_status", ""),
                "maker_cache_key": (mak_it or {}).get("cache_key", ""),
                "maker_tier": mak_tier,
                "maker_stream_status": (mak_it or {}).get("stream_status", ""),
                "maker_cross_day_mode": mak_xmode,
                "maker_cross_day_seed_sha256": (mak_it or {}).get("cross_day_seed_sha256", ""),
            })

    elig_csv = out_dir / "updated_bybit_eligibility_v2.csv"
    if updated_elig_rows:
        with elig_csv.open("w", encoding="utf-8", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=list(updated_elig_rows[0].keys()))
            w.writeheader()
            w.writerows(updated_elig_rows)

    total_bytes = sum(
        int((it.get("remote_upload") or {}).get("total_bytes") or (it.get("remote_fetch") or {}).get("downloaded_bytes") or 0)
        for it in ordered_items if it.get("status") == "complete"
    )
    summary = {
        "batches": batch_meta,
        "totals": {
            "total_entries": len(ordered_items),
            "complete_entries": sum(1 for it in ordered_items if it.get("status") == "complete"),
            "formal_complete": sum(1 for it in ordered_items if it.get("status") == "complete" and it.get("tier") == "formal"),
            "diagnostic_complete": sum(1 for it in ordered_items if it.get("status") == "complete" and it.get("tier") == "diagnostic"),
            "cache_hits": sum(1 for it in ordered_items if it.get("cache_hit")),
            "converted_and_uploaded": sum(1 for it in ordered_items if it.get("status") == "complete" and not it.get("cache_hit")),
            "reuse_verified": sum(1 for it in ordered_items if isinstance(it.get("reuse_verification"), dict) and it["reuse_verification"].get("ok")),
            "failed_entries": sum(1 for it in ordered_items if it.get("status") != "complete"),
            "total_remote_cache_bytes": total_bytes,
            "total_remote_cache_gib": round(total_bytes / (2 ** 30), 3),
            "total_raw_partitions_downloaded": sum(int(g.get("raw_partitions_downloaded") or 0) for g in ordered_groups),
            "total_raw_bytes_downloaded": sum(int(g.get("raw_bytes_downloaded") or 0) for g in ordered_groups),
            "total_raw_gib_downloaded": round(sum(int(g.get("raw_bytes_downloaded") or 0) for g in ordered_groups) / (2 ** 30), 3),
            "total_raw_partition_scans": sum(int(g.get("raw_partition_scans") or 0) for g in ordered_groups),
            "unoptimized_baseline_partitions": len(ordered_items) * 96,
            "bybit_market_days_formal_eligible": sum(
                1 for r in updated_elig_rows if r["data_eligibility_status"].startswith("tier1_formal_eligible")
            ),
            "bybit_market_days_diagnostic_halfday": sum(
                1 for r in updated_elig_rows if r["data_eligibility_status"].startswith("diagnostic_halfday")
            ),
        },
        "groups": ordered_groups,
        "cross_day_seeds_exported": seeds_exported,
        "cross_day_continuity": cross_day_continuity,
        "updated_eligibility_rows": updated_elig_rows,
    }
    (out_dir / "merged_batch_convert_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False, default=str) + "\n", encoding="utf-8",
    )
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--reports", nargs="+", type=Path, required=True)
    ap.add_argument("--base-eligibility", type=Path, default=Path("reports/eligibility_v2/bybit_priority_eligibility_v2.csv"))
    ap.add_argument("--out-dir", type=Path, default=Path("reports/batch_convert_bybit_v2"))
    args = ap.parse_args(argv)
    s = merge_batch_reports(args.reports, base_eligibility_csv=args.base_eligibility, out_dir=args.out_dir)
    print(json.dumps(s["totals"], indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
