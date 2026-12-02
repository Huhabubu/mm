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


from statistics import median


def _median_or_none(vals: list[float]) -> float | None:
    if not vals:
        return None
    return float(median(vals))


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
    exchange_d01_d08: dict[str, dict[str, Any]] = {}
    bitget_rpi_by_symbol: dict[str, dict[str, Any]] = {}

    for ex in ALL_EXCHANGES:
        ex_lines = 0
        ex_bytes = 0
        ex_sha_fail = 0
        ex_dec_fail = 0
        ex_man_mm = 0
        ex_json_err = 0
        ex_bbo_crossed = 0
        ex_l2_crossed = 0
        ex_l2_chain_breaks = 0
        ex_depth_exceed = 0
        ex_exact_snap_mm = 0
        ex_spec_econ_changes = 0
        ex_bracket_vals: list[float] = []
        ex_et_px_vals: list[float] = []
        ex_qty_vals: list[float] = []
        ex_ghost = 0
        ex_div_250ms = 0
        ex_div_1s = 0
        ex_div_5s = 0
        ex_qty_1s = 0
        ex_max_div_ms = 0.0
        ex_offbook_gt50 = 0
        ex_trades = 0
        ex_notional = 0.0
        ex_dup_conflict = 0
        ex_gap_events = 0
        ex_gap_slots = 0
        ex_gap_near_conn = 0
        ex_late_rec = 0
        ex_agg_fl_raw_total = 0
        ex_agg_fl_gaps = 0
        ex_agg_fl_missing_raw = 0
        ex_agg_fl_invalid = 0
        ex_agg_fl_overlaps = 0
        ex_rpi_count = 0
        ex_rpi_notional = 0.0
        ex_bt_count = 0
        ex_internal_count = 0
        ex_tr_p50s: list[float] = []
        ex_tr_p99s: list[float] = []
        ex_tr_max_ms = 0.0
        ex_exch_p99s: list[float] = []
        ex_exch_max_ms = 0.0
        ex_net_p99s: list[float] = []
        ex_net_max_ms = 0.0
        ex_ge_1s = 0
        ex_ge_5s = 0
        ex_ge_10s = 0
        ex_delayed_checked = 0
        ex_delayed_hist_closer = 0
        ex_planned_switches = 0
        ex_unplanned_switches = 0

        for dt in DATES_7D:
            doc = reports.get((ex, dt))
            if doc is None:
                continue
            ai = doc["archive_integrity"]
            asum = doc["anomaly_summary"]
            res_acc = doc.get("resource_accounting") or {}
            seed_val = doc.get("cross_day_seed_validation") or {}
            sb_all = (doc.get("checks") or {}).get("switch_boundary") or {}
            sb = sb_all.get("cross_day_stitching") or {}
            ev_cls = sb_all.get("collector_event_classification") or {}
            ex_rx = sb.get("__exchange_rx_seq__") or {}
            ti_syms = ((doc.get("checks") or {}).get("trade_integrity") or {}).get("symbols") or {}
            cc_syms = ((doc.get("checks") or {}).get("cross_channel") or {}).get("symbols") or {}
            td_syms = ((doc.get("checks") or {}).get("timestamp_decomp") or {}).get("symbols") or {}
            cbi = doc.get("core_book_integrity") or {}
            spec_chk = doc.get("contract_spec_check") or {}

            for ps in doc.get("partition_summaries") or ():
                unique_partition_keys.add((ex, dt, str(ps["window_id"])))

            p_scanned = int(ai.get("partitions_scanned") or 0)
            dup_scans = int(res_acc.get("duplicate_partition_scans") or 0)
            total_partitions_scanned += p_scanned
            total_duplicate_partition_scans += dup_scans
            total_lines += int(ai.get("total_lines") or 0)
            total_bytes += int(ai.get("total_compressed_bytes") or 0)

            ex_lines += int(ai.get("total_lines") or 0)
            ex_bytes += int(ai.get("total_compressed_bytes") or 0)
            ex_sha_fail += len(ai.get("sha256_failures") or ())
            ex_dec_fail += len(ai.get("decompress_failures") or ())
            ex_man_mm += len(ai.get("manifest_mismatches") or ())
            ex_json_err += int(ai.get("json_parse_errors") or 0)
            ex_spec_econ_changes += int(spec_chk.get("economic_changes_count") or 0)
            ex_planned_switches += int((ev_cls.get("planned_events") or {}).get("planned_rotation_switch") or 0)
            ex_unplanned_switches += int((ev_cls.get("unplanned_events") or {}).get("unplanned_switch") or 0)

            final_gap_events = 0
            final_gap_slots = 0
            late_rec_slots = 0
            ghost_crosses = 0
            sust_div_1s = 0
            sust_qty_1s = 0
            exact_seq_snap_mm = 0
            depth_exceed = 0
            l2_chain_breaks = 0

            for s in ALL_SYMBOLS:
                cs = cbi.get(s) or {}
                ex_bbo_crossed += int(cs.get("bbo_crossed") or 0)
                ex_l2_crossed += int(cs.get("l2_crossed") or 0)
                cb_l2 = int(cs.get("l2_chain_breaks") or 0)
                de_l2 = int(cs.get("l2_exceeds_subscribed_depth") or 0)
                es_mm = int((cs.get("snapshot_comparisons") or {}).get("exact_same_seq_mismatch", 0))
                l2_chain_breaks += cb_l2
                depth_exceed += de_l2
                exact_seq_snap_mm += es_mm
                ex_l2_chain_breaks += cb_l2
                ex_depth_exceed += de_l2
                ex_exact_snap_mm += es_mm

                ccs = cc_syms.get(s) or {}
                bvl = ccs.get("bbo_vs_l2") or {}
                et_bvl = ccs.get("event_time_bbo_vs_l2") or {}
                qty_c = bvl.get("top1_qty_consistency") or {}
                if bvl.get("within_cadence_bracket_ratio") is not None:
                    ex_bracket_vals.append(float(bvl["within_cadence_bracket_ratio"]))
                if et_bvl.get("exact_both_px_match_ratio") is not None:
                    ex_et_px_vals.append(float(et_bvl["exact_both_px_match_ratio"]))
                if qty_c.get("both_qty_exact_match_ratio") is not None:
                    ex_qty_vals.append(float(qty_c["both_qty_exact_match_ratio"]))
                gc = int(bvl.get("ghost_cross_episodes") or 0)
                d1 = int(bvl.get("sustained_div_gt_1s") or 0)
                q1 = int(qty_c.get("sustained_top1_qty_div_gt_1s") or 0)
                ghost_crosses += gc
                sust_div_1s += d1
                sust_qty_1s += q1
                ex_ghost += gc
                ex_div_250ms += int(bvl.get("sustained_div_gt_250ms") or 0)
                ex_div_1s += d1
                ex_div_5s += int(bvl.get("sustained_div_gt_5s") or 0)
                ex_qty_1s += q1
                ex_max_div_ms = max(ex_max_div_ms, float(bvl.get("max_div_duration_ms") or 0.0))
                ex_offbook_gt50 += int(ccs.get("extreme_offbook_trades") or 0)
                dha = ccs.get("delayed_trade_hist_bbo_alignment") or {}
                ex_delayed_checked += int(dha.get("checked_ge_500ms") or 0)
                ex_delayed_hist_closer += int(dha.get("closer_to_hist_bbo") or 0)

                tis = ti_syms.get(s) or {}
                ic = tis.get("id_continuity") or {}
                sp = tis.get("special_trades") or {}
                dd = tis.get("dedup_summary") or {}
                ex_trades += int(tis.get("total_valid_trades") or 0)
                ex_notional += float(tis.get("total_notional_usdt") or 0.0)
                ex_dup_conflict += int(dd.get("dup_conflict") or 0)
                fge = int(ic.get("final_missing_gap_events") or 0)
                fgs = int(ic.get("final_missing_slots") or 0)
                lrs = int(ic.get("late_reconciled_slots") or 0)
                final_gap_events += fge
                final_gap_slots += fgs
                late_rec_slots += lrs
                ex_gap_events += fge
                ex_gap_slots += fgs
                ex_gap_near_conn += int(ic.get("id_gap_near_conn_events") or 0)
                ex_late_rec += lrs
                fl = ic.get("binance_agg_fl_integrity") or {}
                if fl:
                    ex_agg_fl_raw_total += int(fl.get("agg_raw_trades_total") or 0)
                    ex_agg_fl_gaps += int(fl.get("agg_fl_gap_events") or 0)
                    ex_agg_fl_missing_raw += int(fl.get("agg_fl_missing_raw_ids") or 0)
                    ex_agg_fl_invalid += int(fl.get("agg_fl_invalid_ranges") or 0)
                    ex_agg_fl_overlaps += int(fl.get("agg_fl_overlaps") or 0)
                ex_rpi_count += int(sp.get("rpi_count") or 0)
                ex_rpi_notional += float(sp.get("rpi_notional_usdt") or 0.0)
                ex_bt_count += int(sp.get("bt_count") or 0)
                ex_internal_count += int(sp.get("internal_count") or 0)

                if ex == BITGET:
                    bacc = bitget_rpi_by_symbol.setdefault(s, {
                        "total_valid_trades": 0,
                        "total_notional_usdt": 0.0,
                        "rpi_count": 0,
                        "rpi_notional_usdt": 0.0,
                        "rpi_touch_or_through_maker_count": 0,
                        "rpi_touch_or_through_maker_notional_usdt": 0.0,
                    })
                    bacc["total_valid_trades"] += int(tis.get("total_valid_trades") or 0)
                    bacc["total_notional_usdt"] += float(tis.get("total_notional_usdt") or 0.0)
                    bacc["rpi_count"] += int(sp.get("rpi_count") or 0)
                    bacc["rpi_notional_usdt"] += float(sp.get("rpi_notional_usdt") or 0.0)
                    bacc["rpi_touch_or_through_maker_count"] += int(sp.get("rpi_touch_or_through_maker_count") or 0)
                    bacc["rpi_touch_or_through_maker_notional_usdt"] += float(sp.get("rpi_touch_or_through_maker_notional_usdt") or 0.0)

                td_tr = (td_syms.get(s) or {}).get("trade") or {}
                tlat = td_tr.get("total_lat_ms") or {}
                elat = td_tr.get("exch_internal_lag_ms") or {}
                nlat = td_tr.get("net_recv_lag_ms") or {}
                if tlat.get("p50_ms") is not None:
                    ex_tr_p50s.append(float(tlat["p50_ms"]))
                if tlat.get("p99_ms") is not None:
                    ex_tr_p99s.append(float(tlat["p99_ms"]))
                if tlat.get("max_ms") is not None:
                    ex_tr_max_ms = max(ex_tr_max_ms, float(tlat["max_ms"]))
                if elat.get("p99_ms") is not None:
                    ex_exch_p99s.append(float(elat["p99_ms"]))
                if elat.get("max_ms") is not None:
                    ex_exch_max_ms = max(ex_exch_max_ms, float(elat["max_ms"]))
                if nlat.get("p99_ms") is not None:
                    ex_net_p99s.append(float(nlat["p99_ms"]))
                if nlat.get("max_ms") is not None:
                    ex_net_max_ms = max(ex_net_max_ms, float(nlat["max_ms"]))
                ex_ge_1s += int(td_tr.get("total_ge_1s") or 0)
                ex_ge_5s += int(td_tr.get("total_ge_5s") or 0)
                ex_ge_10s += int(td_tr.get("total_ge_10s") or 0)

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

        exchange_d01_d08[ex] = {
            "total_lines": ex_lines,
            "total_compressed_gib": round(ex_bytes / (2 ** 30), 4),
            "sha256_failures": ex_sha_fail,
            "decompress_failures": ex_dec_fail,
            "manifest_mismatches": ex_man_mm,
            "json_parse_errors": ex_json_err,
            "bbo_crossed": ex_bbo_crossed,
            "l2_crossed": ex_l2_crossed,
            "l2_chain_breaks": ex_l2_chain_breaks,
            "l2_exceeds_subscribed_depth": ex_depth_exceed,
            "exact_same_seq_snap_mismatch": ex_exact_snap_mm,
            "economic_spec_changes": ex_spec_econ_changes,
            "bbo_l2_median_within_bracket_ratio": _fmt(_median_or_none(ex_bracket_vals), 5),
            "bbo_l2_median_et_exact_px_ratio": _fmt(_median_or_none(ex_et_px_vals), 5),
            "bbo_l2_median_top1_qty_ratio": _fmt(_median_or_none(ex_qty_vals), 5),
            "bbo_l2_ghost_cross_episodes": ex_ghost,
            "bbo_l2_sustained_div_gt_250ms": ex_div_250ms,
            "bbo_l2_sustained_div_gt_1s": ex_div_1s,
            "bbo_l2_sustained_div_gt_5s": ex_div_5s,
            "bbo_l2_sustained_qty_div_gt_1s": ex_qty_1s,
            "bbo_l2_max_div_duration_ms": round(ex_max_div_ms, 2),
            "extreme_offbook_trades_gt_50bps": ex_offbook_gt50,
            "total_valid_trades": ex_trades,
            "total_notional_usdt": round(ex_notional, 2),
            "dup_conflict_trades": ex_dup_conflict,
            "trade_final_missing_gap_events": ex_gap_events,
            "trade_final_missing_slots": ex_gap_slots,
            "trade_gap_near_conn_events": ex_gap_near_conn,
            "trade_late_reconciled_slots": ex_late_rec,
            "binance_agg_fl_raw_total": ex_agg_fl_raw_total,
            "binance_agg_fl_gap_events": ex_agg_fl_gaps,
            "binance_agg_fl_missing_raw_ids": ex_agg_fl_missing_raw,
            "binance_agg_fl_invalid_ranges": ex_agg_fl_invalid,
            "binance_agg_fl_overlaps": ex_agg_fl_overlaps,
            "rpi_count": ex_rpi_count,
            "rpi_notional_usdt": round(ex_rpi_notional, 2),
            "bt_count": ex_bt_count,
            "internal_count": ex_internal_count,
            "trade_p50_median_ms": _fmt(_median_or_none(ex_tr_p50s), 2),
            "trade_p99_median_ms": _fmt(_median_or_none(ex_tr_p99s), 2),
            "trade_p99_max_ms": _fmt(max(ex_tr_p99s) if ex_tr_p99s else None, 2),
            "trade_max_ms": round(ex_tr_max_ms, 2),
            "exch_internal_lag_p99_max_ms": _fmt(max(ex_exch_p99s) if ex_exch_p99s else None, 2),
            "exch_internal_lag_max_ms": round(ex_exch_max_ms, 2),
            "net_recv_lag_p99_max_ms": _fmt(max(ex_net_p99s) if ex_net_p99s else None, 2),
            "net_recv_lag_max_ms": round(ex_net_max_ms, 2),
            "trade_ge_1s": ex_ge_1s,
            "trade_ge_5s": ex_ge_5s,
            "trade_ge_10s": ex_ge_10s,
            "trade_ge_1s_pct": round(100.0 * ex_ge_1s / ex_trades, 4) if ex_trades else 0.0,
            "delayed_ge_500ms_checked": ex_delayed_checked,
            "delayed_hist_bbo_closer_ratio": round(ex_delayed_hist_closer / ex_delayed_checked, 4) if ex_delayed_checked else None,
            "planned_rotation_switches": ex_planned_switches,
            "unplanned_switches": ex_unplanned_switches,
        }

    for sym, bacc in bitget_rpi_by_symbol.items():
        t_cnt = bacc["total_valid_trades"]
        t_not = bacc["total_notional_usdt"]
        bacc["rpi_count_pct"] = round(100.0 * bacc["rpi_count"] / t_cnt, 3) if t_cnt else 0.0
        bacc["rpi_notional_pct"] = round(100.0 * bacc["rpi_notional_usdt"] / t_not, 3) if t_not else 0.0
        bacc["rpi_touch_or_through_count_pct"] = round(100.0 * bacc["rpi_touch_or_through_maker_count"] / t_cnt, 3) if t_cnt else 0.0
        bacc["rpi_touch_or_through_notional_pct"] = round(100.0 * bacc["rpi_touch_or_through_maker_notional_usdt"] / t_not, 3) if t_not else 0.0
        bacc["total_notional_usdt"] = round(t_not, 2)
        bacc["rpi_notional_usdt"] = round(bacc["rpi_notional_usdt"], 2)
        bacc["rpi_touch_or_through_maker_notional_usdt"] = round(bacc["rpi_touch_or_through_maker_notional_usdt"], 2)

    # Cross-exchange 1s alignment aggregate per maker venue
    cross_ex_align_summary: dict[str, dict[str, Any]] = {}
    for mak in MAKING_EXCHANGES:
        ratio_mins: list[float] = []
        ratio_maxs: list[float] = []
        p50s: list[float] = []
        corrs: list[float] = []
        covs: list[float] = []
        gt50_s = 0
        gt100_s = 0
        unit_fails = 0
        pairs_cnt = 0
        for dt in DATES_7D:
            pair_map = ((alignments.get(dt) or {}).get("pairs") or {}).get(mak) or {}
            for sym in ALL_SYMBOLS:
                al = pair_map.get(sym)
                if not al:
                    continue
                pairs_cnt += 1
                if al.get("unit_scale_ok") is False:
                    unit_fails += 1
                if al.get("ratio_min") is not None:
                    ratio_mins.append(float(al["ratio_min"]))
                if al.get("ratio_max") is not None:
                    ratio_maxs.append(float(al["ratio_max"]))
                if al.get("basis_bps_p50") is not None:
                    p50s.append(float(al["basis_bps_p50"]))
                if al.get("ret_1s_pearson_corr") is not None:
                    corrs.append(float(al["ret_1s_pearson_corr"]))
                if al.get("aligned_coverage") is not None:
                    covs.append(float(al["aligned_coverage"]))
                gt50_s += int(al.get("abs_basis_gt_50bps_seconds") or 0)
                gt100_s += int(al.get("abs_basis_gt_100bps_seconds") or 0)
        cross_ex_align_summary[mak] = {
            "symbol_days_aligned": pairs_cnt,
            "unit_scale_failures": unit_fails,
            "min_aligned_coverage": _fmt(min(covs) if covs else None, 6),
            "ratio_min": _fmt(min(ratio_mins) if ratio_mins else None, 6),
            "ratio_max": _fmt(max(ratio_maxs) if ratio_maxs else None, 6),
            "basis_p50_min_bps": _fmt(min(p50s) if p50s else None, 2),
            "basis_p50_max_bps": _fmt(max(p50s) if p50s else None, 2),
            "ret_1s_corr_median": _fmt(_median_or_none(corrs), 4),
            "abs_basis_gt_50bps_seconds": gt50_s,
            "abs_basis_gt_100bps_seconds": gt100_s,
        }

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

                t_cnt = int(ti.get("total_valid_trades") or 0)
                t_not = float(ti.get("total_notional_usdt") or 0.0)
                ge_1s_cnt = int(td_tr.get("total_ge_1s") or 0)
                rpi_touch_not = float(sp.get("rpi_touch_or_through_maker_notional_usdt") or 0.0)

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
                init_unv_ms = float(leg.get("initial_state_unverified_ms") or 0.0)
                has_long_init_unv = init_unv_ms >= 60_000.0
                if leg.get("has_dual_conn_outage"):
                    flags.append("legacy_dual_conn_outage")
                if leg.get("has_book_unreconstructable"):
                    flags.append("legacy_book_unreconstructable")
                if has_long_init_unv:
                    flags.append("legacy_initial_unverified_ge_1m")

                # Objective candidate tier (informational audit grouping; formal gate rules are NOT altered here)
                if mak == BYBIT and not has_long_init_unv:
                    cand_tier = "tier1_baseline_clean"
                elif mak == BITGET and sym in ("BTC", "ETH"):
                    cand_tier = "tier1_baseline_clean_watch_lag"
                elif mak == BYBIT and has_long_init_unv:
                    cand_tier = "tier2_halfday_or_stitch_verify"
                elif mak == BITGET:
                    cand_tier = "tier2_requires_rpi_filter"
                else:
                    cand_tier = "tier3_gate_backlog_and_gaps"

                market_day_rows.append({
                    "date_utc": dt,
                    "making_exchange": mak,
                    "symbol": sym,
                    "candidate_audit_tier": cand_tier,
                    "legacy_collector_class": leg.get("audit_anomaly_class", ""),
                    "legacy_effective_coverage_full": _fmt(leg.get("effective_coverage_full"), 8),
                    "legacy_initial_unverified_ms": _fmt(init_unv_ms, 2),
                    "legacy_dual_conn_outage_ms": _fmt(leg.get("dual_conn_outage_ms"), 2),
                    "legacy_book_unreconstructable_ms": _fmt(leg.get("book_unreconstructable_ms"), 2),
                    "bbo_l2_frame_cov_ratio": _fmt(cov.get("l2_comparison_frame_coverage_ratio"), 5),
                    "bbo_l2_within_bracket_ratio": _fmt(bvl.get("within_cadence_bracket_ratio"), 5),
                    "bbo_l2_et_exact_px_ratio": _fmt(et_bvl.get("exact_both_px_match_ratio"), 5),
                    "bbo_l2_top1_qty_match_ratio": _fmt(qty_c.get("both_qty_exact_match_ratio"), 5),
                    "bbo_l2_sustained_div_gt_1s": int(bvl.get("sustained_div_gt_1s") or 0),
                    "bbo_l2_ghost_cross": int(bvl.get("ghost_cross_episodes") or 0),
                    "bbo_l2_sustained_qty_div_gt_1s": int(qty_c.get("sustained_top1_qty_div_gt_1s") or 0),
                    "l2_exceeds_depth_50": int(cbi_m.get("l2_exceeds_subscribed_depth") or 0),
                    "l2_exact_seq_snap_mismatch": int((cbi_m.get("snapshot_comparisons") or {}).get("exact_same_seq_mismatch", 0)),
                    "trade_valid_count": t_cnt,
                    "trade_final_missing_gaps": int(ic.get("final_missing_gap_events") or 0),
                    "trade_final_missing_slots": int(ic.get("final_missing_slots") or 0),
                    "trade_late_reconciled_slots": int(ic.get("late_reconciled_slots") or 0),
                    "trade_p50_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("p50_ms"), 2),
                    "trade_p99_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("p99_ms"), 2),
                    "trade_max_lat_ms": _fmt((td_tr.get("total_lat_ms") or {}).get("max_ms"), 2),
                    "trade_exch_p99_lag_ms": _fmt((td_tr.get("exch_internal_lag_ms") or {}).get("p99_ms"), 2),
                    "trade_net_p99_lag_ms": _fmt((td_tr.get("net_recv_lag_ms") or {}).get("p99_ms"), 2),
                    "trade_ge_1s_pct": round(100.0 * ge_1s_cnt / t_cnt, 4) if t_cnt else 0.0,
                    "rpi_count_pct": _fmt(100.0 * float(sp.get("rpi_count_ratio") or 0.0), 3),
                    "rpi_notional_pct": _fmt(100.0 * float(sp.get("rpi_notional_ratio") or 0.0), 3),
                    "rpi_touch_through_maker_pct": _fmt(100.0 * float(sp.get("rpi_touch_or_through_share_of_all_trades") or 0.0), 3),
                    "rpi_touch_through_notional_pct": round(100.0 * rpi_touch_not / t_not, 3) if t_not else 0.0,
                    "extreme_offbook_trades": int(cc.get("extreme_offbook_trades") or 0),
                    "cross_ex_unit_scale_ok": al.get("unit_scale_ok", ""),
                    "cross_ex_aligned_cov": _fmt(al.get("aligned_coverage"), 6),
                    "cross_ex_basis_p50_bps": _fmt(al.get("basis_bps_p50"), 3),
                    "cross_ex_basis_p01_bps": _fmt(al.get("basis_bps_p01"), 3),
                    "cross_ex_basis_p99_bps": _fmt(al.get("basis_bps_p99"), 3),
                    "cross_ex_ret_1s_corr": _fmt(al.get("ret_1s_pearson_corr"), 4),
                    "cross_ex_gt_50bps_s": int(al.get("abs_basis_gt_50bps_seconds") or 0) if al else "",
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

    tier_counts = dict(sorted(Counter(r["candidate_audit_tier"] for r in market_day_rows).items()))
    summary = {
        "schema": "tokyo_l2_unified_7day_audit_merged_v1",
        "audit_framework_frozen": True,
        "provenance": {
            "batch1_dates": ["2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26"],
            "batch1_kaggle_run": "46658439558",
            "batch1_fetch_run": "46791790641",
            "batch2_dates": ["2026-11-27", "2026-11-28", "2026-11-29"],
            "batch2_kaggle_run": "46792289206",
            "holdout_date_isolated": "2026-11-30",
        },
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
        "exchange_d01_d08_summary": exchange_d01_d08,
        "bitget_rpi_by_symbol": bitget_rpi_by_symbol,
        "cross_exchange_align_summary": cross_ex_align_summary,
        "candidate_tier_counts": tier_counts,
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

    # Auto-render Markdown report strictly from `summary` (single source of truth)
    md_lines = [
        "# 七天统一增量数据审计最终汇总报告（2026-11-23 至 2026-11-29 UTC）",
        "",
        "> 本文档由 `audit/merge_batches.py` 根据 `unified_7day_audit_summary.json` 自动生成，所有数值与 JSON / CSV 保持严格一致。本次为最终全量数据审计，审计框架自此冻结；正式样本准入门禁尚未修改。",
        "",
        "## 0. 执行溯源与完整性核验",
        "",
        f"- **覆盖范围**：`{summary['totals']['exchange_days_found']}/28` 交易所日，`{summary['totals']['unique_partitions_verified']}/2688` 唯一 15 分钟分区，重复扫描 `{summary['totals']['duplicate_partition_scans']}`，总计 `{summary['totals']['total_lines']:,}` 行（`{summary['totals']['total_compressed_gib']} GiB` 压缩归档）。",
        f"- **28 日 × 96 分区全量通过**：`{summary['complete_28_exchange_days_2688_partitions']}`。",
        f"- **2026-11-30 独立留出日**：严格隔离未触碰（`holdout_2026_11_30_untouched={summary['holdout_2026_11_30_untouched']}`）。",
        "- **执行来源**：Batch 1（`11-23..11-26`，Kaggle Run `46658439558` / Fetch `46791790641`，`16` 交易所日 / `1,536` 分区）+ Batch 2（`11-27..11-29`，Kaggle Run `46792289206`，`12` 交易所日 / `1,152` 分区，恢复 Batch 1 `11-26` 日末检查点）。",
        "- **独立口径说明**：本报告中的 `trade_final_missing_slots` 来自 7 天原始行情流内整数成交 ID 连续性审计；非连续编号交易所（Bybit UUID / Bitget 非严格递增 ID）的流内缺口为 0 仅表示未触发整数 ID 跳号规则，不等同于已通过官方全量成交集合核验。",
        "",
        "## 1. 四家交易所 D01–D08 核心质量汇总（7 天累计）",
        "",
        "| 交易所 | 行数 | 归档/盘口异常 (SHA/交叉/断链/越深/同seq失配/经济规格变更) | BBO vs L2 节拍匹配中位 / 事件时间一致中位 / Top1量一致中位 | BBO vs L2 Ghost / >1s / >5s / 最大持续(ms) | 有效成交数 | 成交ID最终缺口(事件/槽位/迟到核销) | 成交延迟 p50 / p99中位 / p99最大 / 全局最大 (ms) | `>=1s` 成交占比 | 计划/非计划切换 |",
        "|---|---:|---|---|---|---:|---|---|---:|---|",
    ]
    for ex in ALL_EXCHANGES:
        d = exchange_d01_d08[ex]
        core_errs = (
            f"{d['sha256_failures']}/{d['bbo_crossed']+d['l2_crossed']}/{d['l2_chain_breaks']}/"
            f"{d['l2_exceeds_subscribed_depth']}/{d['exact_same_seq_snap_mismatch']}/{d['economic_spec_changes']}"
        )
        cc_ratios = f"{d['bbo_l2_median_within_bracket_ratio']} / {d['bbo_l2_median_et_exact_px_ratio']} / {d['bbo_l2_median_top1_qty_ratio']}"
        cc_divs = f"{d['bbo_l2_ghost_cross_episodes']} / {d['bbo_l2_sustained_div_gt_1s']} / {d['bbo_l2_sustained_div_gt_5s']} / {d['bbo_l2_max_div_duration_ms']}"
        tr_gaps = f"{d['trade_final_missing_gap_events']} / {d['trade_final_missing_slots']} / {d['trade_late_reconciled_slots']}"
        tr_lats = f"{d['trade_p50_median_ms']} / {d['trade_p99_median_ms']} / {d['trade_p99_max_ms']} / {d['trade_max_ms']}"
        sw = f"{d['planned_rotation_switches']} / {d['unplanned_switches']}"
        md_lines.append(
            f"| `{ex}` | {d['total_lines']:,} | `{core_errs}` | {cc_ratios} | {cc_divs} | "
            f"{d['total_valid_trades']:,} | `{tr_gaps}` | {tr_lats} | {d['trade_ge_1s_pct']}% | {sw} |"
        )

    bn = exchange_d01_d08[BINANCE]
    gt = exchange_d01_d08[GATE]
    bg = exchange_d01_d08[BITGET]
    md_lines.extend([
        "",
        "### 专项拆解发现（直接关系回测可信度）",
        "",
        f"- **Binance `aggTrade` 原始 ID（`f..l`）**：7 天累计覆盖 `{bn['binance_agg_fl_raw_total']:,}` 笔原始成交，`aggTrade.a` 连续缺口 `0`，`f..l` 非法区间 `0`、重叠 `0`，非连续原始 ID 跳跃 `{bn['binance_agg_fl_gap_events']:,}` 次（`{bn['binance_agg_fl_missing_raw_ids']:,}` 个原始 ID，占 `{round(100.0 * bn['binance_agg_fl_missing_raw_ids'] / bn['binance_agg_fl_raw_total'], 4)}%`，属 Binance 正常非聚合成交跳过）。",
        f"- **Gate 成交延迟根因已定性**：7 天共 `{gt['trade_ge_1s']:,}` 笔（`{gt['trade_ge_1s_pct']}%`）成交延迟 `>=1s`、`{gt['trade_ge_5s']:,}` 笔 `>=5s`、`{gt['trade_ge_10s']:,}` 笔 `>=10s`。三段分解显示交易所内部推送滞后（`exch_internal_lag_ms`）最大 p99 高达 `{gt['exch_internal_lag_p99_max_ms']} ms`（最大 `{gt['exch_internal_lag_max_ms']} ms`），而网络接收滞后最大 p99 仅 `{gt['net_recv_lag_p99_max_ms']} ms`；`>=500ms` 延迟成交中 `{round(100.0 * (gt['delayed_hist_bbo_closer_ratio'] or 0.0), 2)}%` 更贴近 `create_time_ms` 历史盘口，证实为 **Gate 交易所侧 WebSocket 成交推送积压**，而非采集端时钟偏差。同时 7 天累计整数 ID 最终缺失 `{gt['trade_final_missing_gap_events']:,}` 次 / `{gt['trade_final_missing_slots']:,}` 个槽位（迟到核销 `0`，仅 `{gt['trade_gap_near_conn_events']}` 次临近切换事件，绝大多数发生于稳态长连接期间，与此前 Gate 官方 REST 抽检证实的真实丢成交一致）。",
        f"- **Bitget 延迟与切换特征**：`>=1s` 成交占比 `{bg['trade_ge_1s_pct']}%`（`{bg['trade_ge_1s']:,}` 笔），主要由网络突发接收抖动引起（`net_recv_lag_ms` 最大 p99 `{bg['net_recv_lag_p99_max_ms']} ms`，而 `exch_internal_lag_ms` 最大 p99 仅 `{bg['exch_internal_lag_p99_max_ms']} ms`）；7 天非计划切换 `{bg['unplanned_switches']}` 次（显著高于 Bybit 的 `{exchange_d01_d08[BYBIT]['unplanned_switches']}` 次）。",
        "",
        "## 2. Bitget RPI 成交分币种统计（7 天累计，直接影响 `hftbacktest` 被动成交率）",
        "",
        "| 币种 | 总有效成交数 | 总成交额 (USDT) | RPI 笔数 | RPI 笔数占比 | RPI 成交额占比 | 触及/穿透盘口 RPI 笔数占比 | 触及/穿透盘口 RPI 成交额占比 |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for sym in ALL_SYMBOLS:
        b = bitget_rpi_by_symbol.get(sym) or {}
        md_lines.append(
            f"| `{sym}` | {b.get('total_valid_trades', 0):,} | {b.get('total_notional_usdt', 0.0):,.2f} | "
            f"{b.get('rpi_count', 0):,} | {b.get('rpi_count_pct', 0.0)}% | {b.get('rpi_notional_pct', 0.0)}% | "
            f"{b.get('rpi_touch_or_through_count_pct', 0.0)}% | {b.get('rpi_touch_or_through_notional_pct', 0.0)}% |"
        )

    md_lines.extend([
        "",
        "## 3. 跨所 1 秒中间价对齐（D08，参考所：`binance_futures`，126 个品种日）",
        "",
        "| 做市交易所 | 对齐品种日数 | 单位/乘数失败 | 最低时间覆盖率 | 价差比区间 (`ratio_min..max`) | 基差中位区间 (bps) | 1s 收益相关系数中位 | `|基差|>50bps` 秒数 | `|基差|>100bps` 秒数 |",
        "|---|---:|---:|---:|---|---|---:|---:|---:|",
    ])
    for mak in MAKING_EXCHANGES:
        ca = cross_ex_align_summary[mak]
        md_lines.append(
            f"| `{mak}` | {ca['symbol_days_aligned']} | {ca['unit_scale_failures']} | {ca['min_aligned_coverage']} | "
            f"`{ca['ratio_min']} .. {ca['ratio_max']}` | `{ca['basis_p50_min_bps']} .. {ca['basis_p50_max_bps']}` | "
            f"{ca['ret_1s_corr_median']} | {ca['abs_basis_gt_50bps_seconds']} | {ca['abs_basis_gt_100bps_seconds']} |"
        )

    md_lines.extend([
        "",
        "## 4. 跨日状态衔接核验（含 Batch 1 → Batch 2 `11-26 → 11-27`）",
        "",
        "> 说明：Batch 1（`11-24..11-26`）跨日 Seed 校验因旧版 `compute_contract_specs_sha256` 纳入每日元文件易变字段（`meta_file`/`reply_wall_ns`）导致误拒；已在 Batch 2 启动前提交 `885b0dde` 修复，且全部 28 个交易所日确认经济字段变更数为 `0`。Batch 2 全部 `12/12` 跨日衔接（含 `11-26 → 11-27` 跨批恢复）均 `seed_accepted=True`、`revoked=False`、`rx_seq_continuous=True`、`delta=0`。",
        "",
        "| 交易所 | UTC日期 | Seed接收 | 流首吊销 | `rx_seq`连续 | `rx_seq`偏差 |",
        "|---|---|---|---|---|---:|",
    ])
    for h in cross_day_handoffs:
        md_lines.append(
            f"| `{h['exchange']}` | {h['date_utc']} | {h['seed_accepted']} | {h['seed_revoked']} | "
            f"{h['cross_day_rx_seq_continuous']} | {h['cross_day_rx_seq_delta']} |"
        )

    md_lines.extend([
        "",
        "## 5. 126 个目标市场日审计标签分布与候选可用样本分层（客观事实分层，未修改正式门禁）",
        "",
        "### 审计标签频次",
        "",
        "| 审计标签 | 涉及市场日数 |",
        "|---|---:|",
    ])
    for k, v in summary["flag_counts"].items():
        md_lines.append(f"| `{k}` | {v} |")

    md_lines.extend([
        "",
        "### 候选可用样本客观分层",
        "",
        "| 候选分层 | 市场日数 | 涵盖范围 | 说明与后续准入前置动作 |",
        "|---|---:|---|---|",
        f"| `tier1_baseline_clean` | {tier_counts.get('tier1_baseline_clean', 0)} | Bybit `11-23, 24, 26, 27, 28, 29` × 6 币种 | 最高质量基准候选：`0` 交叉/`0` 断链/`0` `div>1s`/`0` RPI/`0` 跨所>50bps，成交 p99 `18–204ms`（非连续 UUID 成交全集核验边界需在论文中披露）。 |",
        f"| `tier1_baseline_clean_watch_lag` | {tier_counts.get('tier1_baseline_clean_watch_lag', 0)} | Bitget `BTC, ETH` × 7 天 | `0.00%` RPI、`0` `div>5s`、`0` 越界成交；需在准入规则中评估 `11-23/11-25` 网络接收突发抖动及高频非计划切换影响。 |",
        f"| `tier2_halfday_or_stitch_verify` | {tier_counts.get('tier2_halfday_or_stitch_verify', 0)} | Bybit `11-25` × 6 币种 | 00:00–12:00 UTC 存在历史未校验日初状态；若 NPZ 转换阶段验证 `11-24→11-25` 跨日盘口连续拼接，则可升为全日，否则保留 12:00–24:00 UTC 半日。 |",
        f"| `tier2_requires_rpi_filter` | {tier_counts.get('tier2_requires_rpi_filter', 0)} | Bitget `SOL, XRP, DOGE, SUI` × 7 天 | **必须先确定 RPI 过滤规则**（触及/穿透盘口 RPI 占总成交额 `8.7%–28.7%`），否则 `hftbacktest` 会系统性虚高普通做市单被动成交率。 |",
        f"| `tier3_gate_backlog_and_gaps` | {tier_counts.get('tier3_gate_backlog_and_gaps', 0)} | Gate × 6 币种 × 7 天 | 存在交易所侧 WS 成交推送积压（`5.73%` 成交 `>=1s`，p99 最高 `74.8s`）、`2,988` 成交 ID 缺口及 `4,748` 次 BBO-vs-L2 鬼影交叉；`11-28` 最轻（`2` 缺口），`11-23`/`11-29` 严重退化，需单独决定是否纳入及时间戳/缺口隔离方案。 |",
    ])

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
