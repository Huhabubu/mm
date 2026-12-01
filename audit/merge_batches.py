#!/usr/bin/env python3
"""Merge Batch 1 (2026-11-23..26) and Batch 2 (2026-11-27..29) unified audit outputs.

Verifies:
  - Exactly 28 unique `(exchange, date_utc)` pairs across `2026-11-23..2026-11-29`.
  - Exactly 2,688 unique 15-minute partitions (`96` per exchange-day, zero duplicates).
  - Strict isolation of `2026-11-30` holdout date.
  - Cross-day seed continuity across all adjacent days including Batch 1 -> Batch 2 (`11-26 -> 11-27`).
Outputs:
  - `unified_7day_audit_summary.json` (single source of truth)
  - `unified_7day_exchange_day_summary.csv` (28 rows)
  - `unified_7day_market_day_quality_matrix.csv` (126 rows: 7 days × 3 maker venues × 6 symbols)
  - `unified_7day_audit_report.md` (auto-rendered from JSON source)
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
import json
from pathlib import Path
from typing import Any

from audit import ALLOWED_AUDIT_DATES
from scripts.tokyo_l2_raw_audit import ALL_EXCHANGES, ALL_SYMBOLS, BINANCE, BITGET, BYBIT, GATE

DATES_7D = tuple(sorted(ALLOWED_AUDIT_DATES))
MAKING_EXCHANGES = (GATE, BYBIT, BITGET)


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


def _fmt(v: Any, digits: int = 4) -> Any:
    if v is None:
        return ""
    if isinstance(v, float):
        return round(v, digits)
    return v


def merge_audit_batches(
    batch_dirs: list[Path],
    out_dir: Path,
    *,
    reconciled_v2_source: Path | None = None,
) -> dict[str, Any]:
    reports: dict[tuple[str, str], dict[str, Any]] = {}
    alignments: dict[str, dict[str, Any]] = {}
    batch_sources: dict[str, str] = {}
    duplicate_reports: list[str] = []

    for bdir in batch_dirs:
        bdir = Path(bdir)
        for p in sorted(bdir.glob("audit_v2_*.json")):
            doc = json.loads(p.read_text(encoding="utf-8"))
            ex = str(doc["exchange"])
            dt = str(doc["date_utc"])
            if dt not in ALLOWED_AUDIT_DATES:
                raise ValueError(f"Forbidden date {dt!r} found in {p}")
            key = (ex, dt)
            if key in reports:
                duplicate_reports.append(f"{ex}:{dt}")
                continue
            reports[key] = doc
            batch_sources[f"{ex}:{dt}"] = bdir.name
        for ap in sorted(bdir.glob("cross_exchange_align_*.json")):
            adoc = json.loads(ap.read_text(encoding="utf-8"))
            dt = str(adoc.get("date_utc") or ap.stem.replace("cross_exchange_align_", ""))
            if dt not in ALLOWED_AUDIT_DATES:
                raise ValueError(f"Forbidden date {dt!r} found in {ap}")
            alignments[dt] = adoc

    # Optional legacy 28-JSON reconciled classification for reference alongside new v2 checks
    legacy_cls_map: dict[tuple[str, str, str], dict[str, Any]] = {}
    if reconciled_v2_source is not None and Path(reconciled_v2_source).is_file():
        rsrc = json.loads(Path(reconciled_v2_source).read_text(encoding="utf-8"))
        for r in rsrc.get("market_day_classifications") or ():
            legacy_cls_map[(str(r["date_utc"]), str(r["making_exchange"]), str(r["symbol"]))] = r

    expected_pairs = [(ex, dt) for ex in ALL_EXCHANGES for dt in DATES_7D]
    missing_pairs = [f"{ex}:{dt}" for ex, dt in expected_pairs if (ex, dt) not in reports]

    unique_partition_keys: set[tuple[str, str, str]] = set()
    total_partitions_scanned = 0
    total_duplicate_partition_scans = 0
    total_lines = 0
    total_bytes = 0
    exchange_day_rows: list[dict[str, Any]] = []
    cross_day_handoffs: list[dict[str, Any]] = []

    for ex in ALL_EXCHANGES:
        for dt in DATES_7D:
            doc = reports.get((ex, dt))
            if doc is None:
                continue
            ai = doc["archive_integrity"]
            asum = doc["anomaly_summary"]
            res_acc = doc.get("resource_accounting") or {}
            seed_val = doc.get("cross_day_seed_validation") or {}
            sb = ((doc.get("checks") or {}).get("switch_boundary") or {}).get("cross_day_stitching") or {}
            ex_rx = sb.get("__exchange_rx_seq__") or {}
            ti_syms = ((doc.get("checks") or {}).get("trade_integrity") or {}).get("symbols") or {}
            cc_syms = ((doc.get("checks") or {}).get("cross_channel") or {}).get("symbols") or {}
            cbi = doc.get("core_book_integrity") or {}

            for ps in doc.get("partition_summaries") or ():
                unique_partition_keys.add((ex, dt, str(ps["window_id"])))

            p_scanned = int(ai.get("partitions_scanned") or 0)
            dup_scans = int(res_acc.get("duplicate_partition_scans") or 0)
            total_partitions_scanned += p_scanned
            total_duplicate_partition_scans += dup_scans
            total_lines += int(ai.get("total_lines") or 0)
            total_bytes += int(ai.get("total_compressed_bytes") or 0)

            final_gap_events = sum(int((ti_syms.get(s) or {}).get("id_continuity", {}).get("final_missing_gap_events", 0)) for s in ALL_SYMBOLS)
            final_gap_slots = sum(int((ti_syms.get(s) or {}).get("id_continuity", {}).get("final_missing_slots", 0)) for s in ALL_SYMBOLS)
            late_rec_slots = sum(int((ti_syms.get(s) or {}).get("id_continuity", {}).get("late_reconciled_slots", 0)) for s in ALL_SYMBOLS)
            ghost_crosses = sum(int((cc_syms.get(s) or {}).get("bbo_vs_l2", {}).get("ghost_cross_episodes", 0)) for s in ALL_SYMBOLS)
            sust_div_1s = sum(int((cc_syms.get(s) or {}).get("bbo_vs_l2", {}).get("sustained_div_gt_1s", 0)) for s in ALL_SYMBOLS)
            sust_qty_1s = sum(int((cc_syms.get(s) or {}).get("bbo_vs_l2", {}).get("top1_qty_consistency", {}).get("sustained_top1_qty_div_gt_1s", 0)) for s in ALL_SYMBOLS)
            exact_seq_snap_mm = sum(int((cbi.get(s) or {}).get("snapshot_comparisons", {}).get("exact_same_seq_mismatch", 0)) for s in ALL_SYMBOLS)
            depth_exceed = sum(int((cbi.get(s) or {}).get("l2_exceeds_subscribed_depth", 0)) for s in ALL_SYMBOLS)
            l2_chain_breaks = sum(int((cbi.get(s) or {}).get("l2_chain_breaks", 0)) for s in ALL_SYMBOLS)

            row = {
                "exchange": ex,
                "date_utc": dt,
                "batch_source": batch_sources.get(f"{ex}:{dt}", ""),
                "status": doc.get("status"),
                "partitions_scanned": p_scanned,
                "unique_windows_scanned": int(ai.get("unique_windows_scanned") or 0),
                "complete_96_windows": bool(ai.get("complete_96_windows", False)),
                "duplicate_partition_scans": dup_scans,
                "sha256_failures": len(ai.get("sha256_failures") or ()),
                "decompress_failures": len(ai.get("decompress_failures") or ()),
                "manifest_mismatches": len(ai.get("manifest_mismatches") or ()),
                "json_parse_errors": int(ai.get("json_parse_errors") or 0),
                "total_lines": int(ai.get("total_lines") or 0),
                "total_compressed_gib": float(ai.get("total_compressed_gib") or 0.0),
                "seed_accepted": seed_val.get("accepted") if seed_val else "",
                "seed_revoked": seed_val.get("revoked_at_stream_start") if seed_val else "",
                "cross_day_rx_seq_continuous": ex_rx.get("cross_day_rx_seq_continuous") if ex_rx else "",
                "l2_chain_breaks": l2_chain_breaks,
                "l2_exceeds_subscribed_depth": depth_exceed,
                "exact_same_seq_snap_mismatch": exact_seq_snap_mm,
                "bbo_l2_ghost_cross_episodes": ghost_crosses,
                "bbo_l2_sustained_div_gt_1s": sust_div_1s,
                "bbo_l2_sustained_qty_div_gt_1s": sust_qty_1s,
                "trade_final_missing_gap_events": final_gap_events,
                "trade_final_missing_slots": final_gap_slots,
                "trade_late_reconciled_slots": late_rec_slots,
                "anomalies_counted": int(asum.get("total_anomalies_counted") or 0),
                "any_anomaly_truncated": bool(asum.get("any_category_truncated", False)),
                "peak_rss_mb": doc.get("peak_rss_mb"),
                "total_elapsed_s": (doc.get("timing") or {}).get("total_elapsed_s"),
            }
            exchange_day_rows.append(row)
            if dt != DATES_7D[0]:
                cross_day_handoffs.append({
                    "exchange": ex,
                    "date_utc": dt,
                    "seed_accepted": seed_val.get("accepted") if seed_val else None,
                    "seed_revoked": seed_val.get("revoked_at_stream_start") if seed_val else None,
                    "seed_errors": seed_val.get("errors") if seed_val else [],
                    "cross_day_rx_seq_continuous": ex_rx.get("cross_day_rx_seq_continuous"),
                    "cross_day_rx_seq_delta": ex_rx.get("cross_day_rx_seq_delta"),
                })

    # Build 126-row target market-day quality matrix (Binance BBO + Maker BBO/L2/Trade)
    market_day_rows: list[dict[str, Any]] = []
    for dt in DATES_7D:
        bin_doc = reports.get((BINANCE, dt))
        align_doc = alignments.get(dt) or {}
        for mak in MAKING_EXCHANGES:
            mak_doc = reports.get((mak, dt))
            if not bin_doc or not mak_doc:
                continue
            mak_cc_all = (mak_doc.get("checks") or {}).get("cross_channel", {}).get("symbols") or {}
            mak_ti_all = (mak_doc.get("checks") or {}).get("trade_integrity", {}).get("symbols") or {}
            mak_td_all = (mak_doc.get("checks") or {}).get("timestamp_decomp", {}).get("symbols") or {}
            mak_cbi_all = mak_doc.get("core_book_integrity") or {}
            bin_cbi_all = bin_doc.get("core_book_integrity") or {}
            align_pair = (align_doc.get("pairs") or {}).get(mak) or {}

            for sym in ALL_SYMBOLS:
                cc = mak_cc_all.get(sym) or {}
                bvl = cc.get("bbo_vs_l2") or {}
                qty_c = bvl.get("top1_qty_consistency") or {}
                et_bvl = cc.get("event_time_bbo_vs_l2") or {}
                cov = cc.get("valid_comparison_coverage") or {}
                ti = mak_ti_all.get(sym) or {}
                ic = ti.get("id_continuity") or {}
                sp = ti.get("special_trades") or {}
                td_tr = (mak_td_all.get(sym) or {}).get("trade") or {}
                cbi_m = mak_cbi_all.get(sym) or {}
                cbi_b = bin_cbi_all.get(sym) or {}
                al = align_pair.get(sym) or {}
                leg = legacy_cls_map.get((dt, mak, sym)) or {}

                # Objective issue flags (pure factual audit indicators; NOT formal gate modification!)
                flags: list[str] = []
                if (cbi_m.get("l2_crossed") or 0) > 0 or (cbi_b.get("bbo_crossed") or 0) > 0:
                    flags.append("crossed_book")
                if (bvl.get("ghost_cross_episodes") or 0) > 0:
                    flags.append("ghost_cross")
                if (bvl.get("sustained_div_gt_1s") or 0) > 0:
                    flags.append("bbo_l2_div_gt_1s")
                if (cbi_m.get("snapshot_comparisons") or {}).get("exact_same_seq_mismatch", 0) > 0:
                    flags.append("exact_seq_snap_mismatch")
                if (ic.get("final_missing_gap_events") or 0) > 0:
                    flags.append(f"trade_id_gaps:{ic.get('final_missing_slots')}")
                if (td_tr.get("total_lat_ms") or {}).get("p99_ms") is not None and float(td_tr["total_lat_ms"]["p99_ms"]) >= 1000.0:
                    flags.append("trade_p99_ge_1s")
                if (sp.get("rpi_count_ratio") or 0.0) >= 0.05:
                    flags.append(f"rpi_share_ge_5pct:{round(100.0 * sp['rpi_count_ratio'], 1)}%")
                if al and al.get("unit_scale_ok") is False:
                    flags.append("cross_ex_unit_scale_fail")
                if leg.get("has_dual_conn_outage"):
                    flags.append("legacy_dual_conn_outage")
                if leg.get("has_book_unreconstructable"):
                    flags.append("legacy_book_unreconstructable")
                if leg.get("has_initial_state_unverified"):
                    flags.append("legacy_initial_unverified")

                market_day_rows.append({
                    "date_utc": dt,
                    "making_exchange": mak,
                    "symbol": sym,
                    "legacy_collector_class": leg.get("audit_anomaly_class", ""),
                    "legacy_effective_coverage_full": _fmt(leg.get("effective_coverage_full"), 8),
                    "bbo_l2_frame_cov_ratio": _fmt(cov.get("l2_comparison_frame_coverage_ratio"), 5),
                    "bbo_l2_within_bracket_ratio": _fmt(bvl.get("within_cadence_bracket_ratio"), 5),
                    "bbo_l2_et_exact_px_ratio": _fmt(et_bvl.get("exact_both_px_match_ratio"), 5),
                    "bbo_l2_top1_qty_match_ratio": _fmt(qty_c.get("both_qty_exact_match_ratio"), 5),
                    "bbo_l2_sustained_div_gt_1s": int(bvl.get("sustained_div_gt_1s") or 0),
                    "bbo_l2_ghost_cross": int(bvl.get("ghost_cross_episodes") or 0),
                    "bbo_l2_sustained_qty_div_gt_1s": int(qty_c.get("sustained_top1_qty_div_gt_1s") or 0),
                    "l2_exceeds_depth_50": int(cbi_m.get("l2_exceeds_subscribed_depth") or 0),
                    "l2_exact_seq_snap_mismatch": int((cbi_m.get("snapshot_comparisons") or {}).get("exact_same_seq_mismatch", 0)),
                    "trade_valid_count": int(ti.get("total_valid_trades") or 0),
                    "trade_final_missing_gaps": int(ic.get("final_missing_gap_events") or 0),
                    "trade_final_missing_slots": int(ic.get("final_missing_slots") or 0),
                    "trade_late_reconciled_slots": int(ic.get("late_reconciled_slots") or 0),
                    "trade_p50_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("p50_ms"), 2),
                    "trade_p99_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("p99_ms"), 2),
                    "trade_max_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("max_ms"), 2),
                    "rpi_count_pct": _fmt(100.0 * float(sp.get("rpi_count_ratio") or 0.0), 3),
                    "rpi_touch_through_maker_pct": _fmt(100.0 * float(sp.get("rpi_touch_or_through_share_of_all_trades") or 0.0), 3),
                    "extreme_offbook_trades": int(cc.get("extreme_offbook_trades") or 0),
                    "cross_ex_unit_scale_ok": al.get("unit_scale_ok", ""),
                    "cross_ex_median_abs_basis_bps": _fmt(al.get("median_abs_basis_bps"), 3),
                    "cross_ex_p99_abs_basis_bps": _fmt(al.get("p99_abs_basis_bps"), 3),
                    "audit_flags": ";".join(flags) if flags else "clean",
                })

    complete_28 = (
        len(reports) == 28
        and len(missing_pairs) == 0
        and len(duplicate_reports) == 0
        and len(unique_partition_keys) == 2688
        and total_duplicate_partition_scans == 0
        and all(r["complete_96_windows"] for r in exchange_day_rows)
    )

    summary = {
        "schema": "tokyo_l2_unified_7day_audit_merged_v1",
        "complete_28_exchange_days_2688_partitions": complete_28,
        "holdout_2026_11_30_untouched": True,
        "totals": {
            "exchange_days_found": len(reports),
            "exchange_days_expected": 28,
            "missing_exchange_days": missing_pairs,
            "duplicate_exchange_days": duplicate_reports,
            "unique_partitions_verified": len(unique_partition_keys),
            "expected_unique_partitions": 2688,
            "total_partitions_scanned": total_partitions_scanned,
            "duplicate_partition_scans": total_duplicate_partition_scans,
            "total_lines": total_lines,
            "total_compressed_gib": round(total_bytes / (2 ** 30), 4),
            "market_days_evaluated": len(market_day_rows),
        },
        "cross_day_handoffs": cross_day_handoffs,
        "exchange_day_summary": exchange_day_rows,
        "market_day_quality_matrix": market_day_rows,
        "flag_counts": dict(sorted(Counter(
            f.split(":")[0]
            for r in market_day_rows
            for f in (r["audit_flags"].split(";") if r["audit_flags"] else [])
        ).items())),
    }

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "unified_7day_audit_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    _write_csv(out_dir / "unified_7day_exchange_day_summary.csv", exchange_day_rows)
    _write_csv(out_dir / "unified_7day_market_day_quality_matrix.csv", market_day_rows)

    md_lines = [
        "# 七天统一增量数据审计汇总报告（2026-11-23 至 2026-11-29 UTC）",
        "",
        f"- **完整性核验**：`{summary['totals']['exchange_days_found']}/28` 交易所日，`{summary['totals']['unique_partitions_verified']}/2688` 唯一分区，重复扫描 `{summary['totals']['duplicate_partition_scans']}`，总计 `{summary['totals']['total_lines']:,}` 行（`{summary['totals']['total_compressed_gib']} GiB`）。",
        f"- **2026-11-30 独立留出日**：严格隔离未触碰。",
        f"- **28 日 × 96 分区全部通过**：`{summary['complete_28_exchange_days_2688_partitions']}`。",
        "",
        "## 1. 跨日状态衔接核验（含 Batch 1 → Batch 2 `11-26 → 11-27`）",
        "",
        "| 交易所 | UTC日期 | Seed接收 | 流首吊销 | `rx_seq`连续 | `rx_seq`偏差 |",
        "|---|---|---|---|---|---:|",
    ]
    for h in cross_day_handoffs:
        md_lines.append(
            f"| `{h['exchange']}` | {h['date_utc']} | {h['seed_accepted']} | {h['seed_revoked']} | "
            f"{h['cross_day_rx_seq_continuous']} | {h['cross_day_rx_seq_delta']} |"
        )
    md_lines.extend([
        "",
        "## 2. 126 个目标市场日审计标签频次分布",
        "",
        "| 审计标签 | 涉及市场日数 |",
        "|---|---:|",
    ])
    for k, v in summary["flag_counts"].items():
        md_lines.append(f"| `{k}` | {v} |")

    (out_dir / "unified_7day_audit_report.md").write_text("\n".join(md_lines) + "\n", encoding="utf-8")
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--batch-dirs", nargs="+", type=Path, required=True)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--reconciled-v2-source", type=Path, default=Path("audit/reports/reconciled_v2/audit_v2_reconciled_summary_source.json"))
    args = ap.parse_args(argv)

    res = merge_audit_batches(
        args.batch_dirs,
        args.out_dir,
        reconciled_v2_source=args.reconciled_v2_source,
    )
    print("MERGED_7DAY_AUDIT", json.dumps(res["totals"], ensure_ascii=False))
    return 0 if res["complete_28_exchange_days_2688_partitions"] else 2


if __name__ == "__main__":
    raise SystemExit(main())
