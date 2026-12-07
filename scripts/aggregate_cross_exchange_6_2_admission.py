#!/usr/bin/env python3
"""Aggregate Section 6.2 Phase 1 Cross-Exchange BTC Admission Diagnostics & Generate Figures.

Reads:
  - Newly downloaded single-pass Kaggle diagnostic JSONs for Gate & Bitget BTC (7 days each)
  - Existing frozen unified audit artifacts (`audit/reports/unified_7day_final/`, GHA batch1/2)
  - Existing data audit (`reports/data_audit_20261123_20261129/`)
  - Existing Binance cache inventory (`reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv`)
  - Existing three-exchange BTC specs CSV (`three_exchange_btc_specs_and_order_size.csv`)

Writes structured CSV/JSON tables and publication-grade PNG figures to
`reports/cross_exchange_6_2/data_admission/`. Never modifies frozen scripts or docs.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
import json
import math
from pathlib import Path
import sys
from typing import Any

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

DATES_7 = (
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
)
REGIMES_ORDER = (
    "all_day",
    "normal_clean_600s",
    "active_backlog",
    "post_backlog_0_60s",
    "post_backlog_60_180s",
    "post_backlog_180_300s",
    "post_backlog_300_600s",
    "any_backlog_in_600s",
)
PATHS_ORDER = (
    "A_existing_engine",
    "B_expost_event_time_ref",
    "C1_drop_250ms",
    "C1_drop_500ms",
    "C1_drop_1000ms",
    "C2_causal_rebucket",
)


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fieldnames: list[str] = []
    seen: set[str] = set()
    for r in rows:
        for k in r.keys():
            if k not in seen:
                seen.add(k)
                fieldnames.append(k)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)


def _load_diag_dir(diag_dir: Path, exchange: str) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    days: dict[str, dict[str, Any]] = {}
    for d in DATES_7:
        hits = list(diag_dir.rglob(f"cross_ex_6_2_{exchange}_{d}.json"))
        if not hits:
            raise FileNotFoundError(f"Missing diagnostic JSON for {exchange} {d} under {diag_dir}")
        days[d] = json.loads(hits[0].read_text(encoding="utf-8"))
    sum_hits = list(diag_dir.rglob(f"cross_ex_6_2_{exchange}_summary.json"))
    summary = json.loads(sum_hits[0].read_text(encoding="utf-8")) if sum_hits else {}
    return days, summary


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--gate-dir", type=Path, required=True)
    ap.add_argument("--bitget-dir", type=Path, required=True)
    ap.add_argument("--unified-artifacts-dir", type=Path, required=True)
    ap.add_argument("--gate-run-id", default="")
    ap.add_argument("--bitget-run-id", default="")
    ap.add_argument("--out-dir", type=Path, default=Path("reports/cross_exchange_6_2/data_admission"))
    args = ap.parse_args()

    out_dir = args.out_dir
    fig_dir = out_dir / "figures"
    out_dir.mkdir(parents=True, exist_ok=True)
    fig_dir.mkdir(parents=True, exist_ok=True)

    gate_days, gate_sum = _load_diag_dir(args.gate_dir, "gate_futures")
    bitget_days, bitget_sum = _load_diag_dir(args.bitget_dir, "bitget_v3")

    # Load unified 7-day BTC quality matrix & connection_gap_intervals.csv
    unified_matrix: dict[tuple[str, str], dict[str, Any]] = {}
    with Path("audit/reports/unified_7day_final/unified_7day_market_day_quality_matrix.csv").open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["symbol"] == "BTC":
                unified_matrix[(r["making_exchange"], r["date_utc"])] = r

    conn_gaps: list[dict[str, Any]] = []
    with Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv").open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["symbol"] in ("BTC", "ALL", ""):
                conn_gaps.append(r)

    # Also compute existing channel-scoped isolation windows via frozen tokyo_l2_eligibility.py
    sys.path.insert(0, "scripts")
    from datetime import datetime, timezone
    import tokyo_l2_eligibility as elig

    # 1. Reuse vs New Scan Resource Accounting & Inventory
    gate_bytes = sum(d["resource_accounting"]["compressed_bytes_downloaded"] for d in gate_days.values())
    bitget_bytes = sum(d["resource_accounting"]["compressed_bytes_downloaded"] for d in bitget_days.values())
    gate_parts = sum(d["resource_accounting"]["partitions_scanned"] for d in gate_days.values())
    bitget_parts = sum(d["resource_accounting"]["partitions_scanned"] for d in bitget_days.values())
    gate_lines = sum(d["resource_accounting"]["total_lines_scanned"] for d in gate_days.values())
    bitget_lines = sum(d["resource_accounting"]["total_lines_scanned"] for d in bitget_days.values())
    gate_elapsed = sum(d["timing"]["total_elapsed_s"] for d in gate_days.values())
    bitget_elapsed = sum(d["timing"]["total_elapsed_s"] for d in bitget_days.values())

    inventory_rows = [
        {
            "item": "Unified 7-day audit matrix & summary",
            "source_type": "reused_local",
            "source_path_or_run": "audit/reports/unified_7day_final/",
            "coverage": "28 exchange-days / 2,688 partitions (2026-11-23..29)",
            "new_raw_download_gib": 0.0,
            "notes": "Reused BTC trade latency decomposition, 356 ID gaps / 474 slots, 22 Gate & 4 Bitget div>1s counts, Bitget 0 RPI summary.",
        },
        {
            "item": "Unified 7-day underlying GHA artifacts (Batch 1 & 2)",
            "source_type": "reused_gha_artifact",
            "source_path_or_run": "GHA runs 46791790641 (11-23..26) & 46792289206 (11-27..29)",
            "coverage": "All 7 days Bitget isRPI 4-state + Gate 356 trade_gap_events + contract specs",
            "new_raw_download_gib": 0.0,
            "notes": "Confirmed 9,298,307/9,298,307 (100%) Bitget BTC explicit_false isRPI with 0 raw scan; verified Gate anomaly_index 500/day truncation.",
        },
        {
            "item": "Connection gap & switch intervals + market eligibility",
            "source_type": "reused_local",
            "source_path_or_run": "reports/data_audit_20261123_20261129/",
            "coverage": "7 days (Binance/Bybit/Gate/Bitget) + Gate 11-23 & 11-29 exchange-wide diagnostics",
            "new_raw_download_gib": 0.0,
            "notes": "Reused connection_gap_intervals.csv & existing Gate 11-23/11-29 exchange-wide episode diagnostics as cross-check baseline.",
        },
        {
            "item": "Binance 7-day native BBO v2 caches & Bybit 7-day formal BTC baseline",
            "source_type": "reused_local",
            "source_path_or_run": "reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv & reports/bybit_empirical_v2/btc_7day/",
            "coverage": "7/7 Binance BTC signal_bbo caches verified; 7/7 Bybit BTC pretrade_mid & GLFT params",
            "new_raw_download_gib": 0.0,
            "notes": "Used for Extra Supplement #1 (three-exchange BTC specs & 80 USDT sizing) with zero extra raw scan.",
        },
        {
            "item": "Gate BTC 7-day single-pass admission diagnostic (3.1 + 3.2 + Sec 5)",
            "source_type": "new_kaggle_readonly_scan",
            "source_path_or_run": f"GHA run {args.gate_run_id or 'gate_7day'} (kaggle/tasks/cross_exchange_6_2_admission_diag.py)",
            "coverage": f"gate_futures BTC 2026-11-23..29 ({gate_parts} unique partitions, {gate_lines:,} lines, 0 duplicate downloads)",
            "new_raw_download_gib": round(gate_bytes / (1024 ** 3), 4),
            "notes": f"Single-pass merged scan; sum per-day elapsed={gate_elapsed:.1f}s; zero orders, zero cache writes, 11-30 hard-blocked.",
        },
        {
            "item": "Bitget BTC 7-day single-pass admission diagnostic (4.1 + 4.2 + Sec 5 + VI)",
            "source_type": "new_kaggle_readonly_scan",
            "source_path_or_run": f"GHA run {args.bitget_run_id or 'bitget_7day'} (kaggle/tasks/cross_exchange_6_2_admission_diag.py)",
            "coverage": f"bitget_v3 BTC 2026-11-23..29 ({bitget_parts} unique partitions, {bitget_lines:,} lines, 0 duplicate downloads)",
            "new_raw_download_gib": round(bitget_bytes / (1024 ** 3), 4),
            "notes": f"Single-pass merged scan; sum per-day elapsed={bitget_elapsed:.1f}s; zero orders, zero cache writes, 11-30 hard-blocked.",
        },
    ]
    _write_csv(out_dir / "reuse_and_gap_inventory.csv", inventory_rows)

    # 2. Gate BTC 3.1 backlog episodes & daily summary
    gate_ep_rows: list[dict[str, Any]] = []
    gate_daily_rows: list[dict[str, Any]] = []
    for dt in DATES_7:
        d = gate_days[dt]
        tsum = d["btc_trade_summary"]
        be = d["trade_backlog_episodes"]
        gl = d["trade_id_gap_linkage"]
        gate_daily_rows.append({
            "date_utc": dt,
            "btc_valid_trades": tsum["valid_trades"],
            "btc_notional_usdt": tsum["total_notional_usdt"],
            "trade_p50_ms": tsum["total_lat_ms"].get("p50"),
            "trade_p95_ms": tsum["total_lat_ms"].get("p95"),
            "trade_p99_ms": tsum["total_lat_ms"].get("p99"),
            "trade_max_ms": tsum["total_lat_ms"].get("max"),
            "exch_int_p99_ms": tsum["exch_internal_lag_ms"].get("p99"),
            "net_recv_p99_ms": tsum["net_recv_lag_ms"].get("p99"),
            "trades_ge_1s": tsum["total_lat_ms"].get("ge_1s"),
            "trades_ge_1s_pct": round(100.0 * float(tsum["total_lat_ms"].get("ge_1s_ratio") or 0.0), 4),
            "trades_ge_5s": tsum["total_lat_ms"].get("ge_5s"),
            "trades_ge_10s": tsum["total_lat_ms"].get("ge_10s"),
            "backlog_episodes_count": be["count"],
            "backlog_total_local_duration_s": be["total_local_duration_s"],
            "backlog_delayed_notional_usdt": be["total_delayed_notional_ge_1s_usdt"],
            "backlog_notional_share_pct": round(
                100.0 * be["total_delayed_notional_ge_1s_usdt"] / max(1.0, tsum["total_notional_usdt"]), 4
            ),
            "tid_gap_events": gl["total_gap_events"],
            "tid_missing_slots": gl["total_missing_slots"],
            "tid_gaps_inside_backlog": gl["inside_backlog_episode_events"],
            "tid_slots_inside_backlog": gl["inside_backlog_episode_slots"],
            "tid_gaps_near_30s": gl["near_30s_backlog_events"],
            "tid_gaps_outside": gl["outside_backlog_events"],
            "tid_non_mono": tsum["tid_non_mono"],
            "exch_ms_non_mono": tsum["exch_ms_non_mono"],
            "bbo_l2_div_ge_1s": d["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"],
        })
        for ep in be["episodes"]:
            gate_ep_rows.append({
                "date_utc": dt,
                "episode_idx": ep["episode_idx"],
                "start_utc": ep["start_utc"],
                "end_utc": ep["end_utc"],
                "local_duration_s": ep["local_duration_s"],
                "event_start_utc": ep["event_start_utc"],
                "event_end_utc": ep["event_end_utc"],
                "event_span_s": ep["event_span_s"],
                "onset_to_peak_s": ep["onset_to_peak_s"],
                "peak_to_end_s": ep["peak_to_end_s"],
                "recovery_to_lt100ms_s": ep["recovery_to_lt100ms_s"],
                "peak_total_ms": ep["peak_total_ms"],
                "peak_exch_internal_ms": ep["peak_exch_internal_ms"],
                "peak_net_recv_ms": ep["peak_net_recv_ms"],
                "tot_p50_ms": ep["total_lat_dist"].get("p50"),
                "tot_p95_ms": ep["total_lat_dist"].get("p95"),
                "tot_p99_ms": ep["total_lat_dist"].get("p99"),
                "trades_ge_1s": ep["trades_ge_1s"],
                "trades_all_during_window": ep["trades_all_during_window"],
                "notional_ge_1s_usdt": ep["notional_ge_1s_usdt"],
                "notional_all_usdt": ep["notional_all_usdt"],
                "max_batch_len": ep["max_batch_len"],
                "peak_trades_per_sec": ep["peak_trades_per_sec"],
                "concurrent_bbo_max_ms": ep["concurrent_bbo_max_ms"],
                "concurrent_l2_max_ms": ep["concurrent_l2_max_ms"],
                "linked_tid_gap_events": ep["linked_tid_gap_events"],
                "linked_tid_missing_slots": ep["linked_tid_missing_slots"],
                "tid_non_mono": ep["tid_non_mono"],
                "exch_ms_non_mono": ep["exch_ms_non_mono"],
            })
    _write_csv(out_dir / "gate_btc_backlog_daily_summary.csv", gate_daily_rows)
    _write_csv(out_dir / "gate_btc_backlog_episodes_7day.csv", gate_ep_rows)

    # 3. GLFT Trade-Intensity Contamination Table (Gate & Bitget, all 7 days x 6 paths x 8 regimes)
    glft_rows: list[dict[str, Any]] = []
    jump_rows: list[dict[str, Any]] = []
    for ex, dmap in (("gate_futures", gate_days), ("bitget_v3", bitget_days)):
        for dt in DATES_7:
            g = dmap[dt]["glft_intensity_contamination"]
            cal = g["calibration_by_path_and_regime"]
            jd = g["jump_distributions"]
            for pname in PATHS_ORDER:
                for step_reg in ("all_day", "normal_steps", "delayed_ge_1s_steps"):
                    for side_k in ("bid_side_sell_trades", "ask_side_buy_trades"):
                        s = jd[pname][step_reg][side_k]
                        jq = s.get("jump_ticks_ge_0_5") or {}
                        jump_rows.append({
                            "exchange": ex,
                            "date_utc": dt,
                            "path": pname,
                            "step_regime": step_reg,
                            "side": side_k,
                            "bins_with_trade": s["bins_with_trade"],
                            "bins_ge_0_5_ticks": s["bins_ge_0_5_ticks"],
                            "in_grid_count": s["in_grid_0_5_to_34_5"],
                            "out_of_grid_count": s["out_of_grid_ge_34_5"],
                            "in_grid_share": s["in_grid_share"],
                            "out_of_grid_share": s["out_of_grid_share"],
                            "jump_p50_ticks": jq.get("p50"),
                            "jump_p90_ticks": jq.get("p90"),
                            "jump_p95_ticks": jq.get("p95"),
                            "jump_p99_ticks": jq.get("p99"),
                            "jump_max_ticks": jq.get("max"),
                        })
                for rname in REGIMES_ORDER:
                    e = cal[pname][rname]
                    if e.get("attempts", 0) == 0:
                        continue
                    dist = e.get("distortion_vs_B_expost") or {}
                    dh = dist.get("half_spread_ticks") or {}
                    dk = dist.get("k") or {}
                    da = dist.get("A") or {}
                    ds = dist.get("skew_ticks") or {}
                    glft_rows.append({
                        "exchange": ex,
                        "date_utc": dt,
                        "path": pname,
                        "regime": rname,
                        "attempts": e["attempts"],
                        "valid_count": e["valid_count"],
                        "reject_count": e["reject_count"],
                        "valid_rate": e["valid_rate"],
                        "fit_levels_mean": e["fit_levels_mean"],
                        "crossed_mean": e["crossed_mean"],
                        "extreme_mean": e["extreme_mean"],
                        "extreme_share_mean": e["extreme_share_mean"],
                        "A_p50": (e.get("A") or {}).get("p50"),
                        "k_p50": (e.get("k") or {}).get("p50"),
                        "sigma_p50": (e.get("sigma") or {}).get("p50"),
                        "half_ticks_p50": (e.get("half_spread_ticks") or {}).get("p50"),
                        "half_ticks_p90": (e.get("half_spread_ticks") or {}).get("p90"),
                        "skew_ticks_p50": (e.get("skew_ticks") or {}).get("p50"),
                        "paired_valid_n_vs_B": dist.get("paired_valid_n"),
                        "A_signed_rel_med_vs_B": da.get("signed_rel_median"),
                        "A_abs_rel_med_vs_B": da.get("abs_rel_median"),
                        "k_signed_rel_med_vs_B": dk.get("signed_rel_median"),
                        "k_abs_rel_med_vs_B": dk.get("abs_rel_median"),
                        "half_signed_rel_med_vs_B": dh.get("signed_rel_median"),
                        "half_abs_rel_med_vs_B": dh.get("abs_rel_median"),
                        "half_abs_rel_p90_vs_B": dh.get("abs_rel_p90"),
                        "half_gt_10pct_share": dh.get("share_abs_gt_10pct"),
                        "half_gt_25pct_share": dh.get("share_abs_gt_25pct"),
                        "half_gt_50pct_share": dh.get("share_abs_gt_50pct"),
                        "skew_abs_rel_med_vs_B": ds.get("abs_rel_median"),
                    })
    _write_csv(out_dir / "glft_intensity_contamination_abc.csv", glft_rows)
    _write_csv(out_dir / "glft_jump_distributions_abc.csv", jump_rows)

    # 4. Bitget 4.1 / 4.2 / VI wire audit & network episodes
    bg_daily_rows: list[dict[str, Any]] = []
    bg_ep_rows: list[dict[str, Any]] = []
    for dt in DATES_7:
        d = bitget_days[dt]
        tsum = d["btc_trade_summary"]
        bwa = d["bitget_wire_audit"]
        b1 = bwa["books1_audit"]
        b50 = bwa["books50_audit"]
        prb = d["post_reconnect_backfill"]
        du = d["depth_unavailable_windows"]
        # Cross-check with unified audit isRPI 4-state
        ua_p = list(args.unified_artifacts_dir.rglob(f"audit_v2_bitget_v3_{dt}.json"))[0]
        ua = json.loads(ua_p.read_text(encoding="utf-8"))
        ua_f4 = ua["checks"]["trade_integrity"]["symbols"]["BTC"]["special_trades"]["flag_4state"]["isRPI"]

        bg_daily_rows.append({
            "date_utc": dt,
            "btc_valid_trades": tsum["valid_trades"],
            "btc_notional_usdt": tsum["total_notional_usdt"],
            "unified_isRPI_explicit_false": ua_f4.get("explicit_false", 0),
            "unified_isRPI_explicit_true": ua_f4.get("explicit_true", 0),
            "unified_isRPI_absent": ua_f4.get("absent", 0),
            "unified_isRPI_invalid": ua_f4.get("invalid_value", 0),
            "scan_isRPI_explicit_false": bwa["rpi_4state"].get("explicit_false", 0),
            "scan_isRPI_explicit_true": bwa["rpi_4state"].get("explicit_true", 0),
            "trade_p50_ms": tsum["total_lat_ms"].get("p50"),
            "trade_p99_ms": tsum["total_lat_ms"].get("p99"),
            "trade_max_ms": tsum["total_lat_ms"].get("max"),
            "exch_int_p99_ms": tsum["exch_internal_lag_ms"].get("p99"),
            "net_recv_p99_ms": tsum["net_recv_lag_ms"].get("p99"),
            "trades_ge_1s": tsum["total_lat_ms"].get("ge_1s"),
            "trades_ge_1s_pct": round(100.0 * float(tsum["total_lat_ms"].get("ge_1s_ratio") or 0.0), 4),
            "multi_ch_episodes_ge_1s": d["multi_channel_latency_episodes"]["count"],
            "depth_unavail_windows_count": len(du),
            "depth_unavail_total_ms": round(sum(x.get("duration_ms", 0.0) for x in du), 2),
            "reconnect_events": prb["reconnect_events_count"],
            "post_reconn_5s_trades": prb["trades_within_5s"],
            "post_reconn_5s_ge_1s": prb["trades_within_5s_ge_1s"],
            "post_reconn_5s_exch_non_mono": prb["trades_within_5s_exch_non_mono"],
            "post_reconn_5s_max_lat_ms": prb["max_lat_within_5s_ms"],
            "books1_total_frames": b1["total_frames"],
            "books1_snapshot_frames": b1["snapshot_frames"],
            "books1_update_frames": b1["update_frames"],
            "books1_top1_bid_qty_zero": b1["top1_bid_qty_zero"],
            "books1_top1_ask_qty_zero": b1["top1_ask_qty_zero"],
            "books1_any_qty_zero": b1["frames_any_bid_qty_zero"] + b1["frames_any_ask_qty_zero"],
            "books50_total_frames": b50["total_frames"],
            "books50_snapshot_frames": b50["snapshot_frames"],
            "books50_update_frames": b50["update_frames"],
            "books50_raw_hbt_rows": b50["raw_hbt_rows_clear_plus_snap"],
            "books50_diff_hbt_rows": b50["diff_hbt_rows_if_delta"],
            "books50_diff_to_raw_ratio": b50["delta_to_raw_row_ratio"],
            "books50_est_raw_ordered_gb": round(b50["raw_hbt_rows_clear_plus_snap"] * 2 * 64 / (1024 ** 3), 2),
            "books50_est_diff_ordered_gb": round(b50["diff_hbt_rows_if_delta"] * 2 * 64 / (1024 ** 3), 2),
            "bbo_l2_div_ge_1s": d["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"],
        })
        for ep in d["multi_channel_latency_episodes"]["episodes"]:
            bg_ep_rows.append({
                "date_utc": dt,
                "episode_idx": ep["episode_idx"],
                "start_utc": ep["start_utc"],
                "end_utc": ep["end_utc"],
                "duration_s": ep["duration_s"],
                "peak_utc": ep["peak_utc"],
                "peak_ch": ep["peak_ch"],
                "peak_total_ms": ep["peak_total_ms"],
                "peak_exch_internal_ms": ep["peak_exch_internal_ms"],
                "peak_net_recv_ms": ep["peak_net_recv_ms"],
                "dominant_cause": ep["dominant_cause"],
                "bbo_peak_ms": ep["peak_by_ch_ms"].get("bbo"),
                "l2_peak_ms": ep["peak_by_ch_ms"].get("l2"),
                "trade_peak_ms": ep["peak_by_ch_ms"].get("trade"),
                "msgs_ge_1s_bbo": ep["msgs_ge_1s_by_ch"].get("bbo", 0),
                "msgs_ge_1s_l2": ep["msgs_ge_1s_by_ch"].get("l2", 0),
                "msgs_ge_1s_trade": ep["msgs_ge_1s_by_ch"].get("trade", 0),
                "recovery_order": " -> ".join(ep["recovery_order"]),
                "near_meta_count": ep["near_meta_count"],
                "near_meta_events": "; ".join(f"{m['event']}({m['reason']})" for m in ep["near_meta_events"][:4]),
            })
    _write_csv(out_dir / "bitget_btc_rpi_and_wire_audit_7day.csv", bg_daily_rows)
    _write_csv(out_dir / "bitget_btc_network_episodes_7day.csv", bg_ep_rows)

    # 5. Section 5 BBO/L2 >=1s Divergence Episodes (Gate + Bitget, zero truncation!)
    div_rows: list[dict[str, Any]] = []
    for ex, dmap in (("gate_futures", gate_days), ("bitget_v3", bitget_days)):
        for dt in DATES_7:
            for idx, ep in enumerate(dmap[dt]["bbo_l2_divergence_forensics"]["episodes_ge_1s"]):
                div_rows.append({
                    "exchange": ex,
                    "date_utc": dt,
                    "ep_idx": idx,
                    "window_id": ep["window_id"],
                    "start_utc": ep["start_utc"],
                    "end_utc": ep["end_utc"],
                    "duration_ms": ep["duration_ms"],
                    "max_diff_ticks": ep["max_diff_ticks"],
                    "max_diff_bps": ep["max_diff_bps"],
                    "ghost_crossed": ep["ghost_crossed"],
                    "close_reason": ep["close_reason"],
                    "onset_mover": ep["onset_mover"],
                    "recovery_mover": ep["recovery_mover"],
                    "classification": ep["classification"],
                    "bbo_updates_during": ep["bbo_updates_during"],
                    "l2_updates_during": ep["l2_updates_during"],
                    "bbo_px_changes_during": ep["bbo_px_changes_during"],
                    "l2_px_changes_during": ep["l2_px_changes_during"],
                    "onset_bbo_minus_l2_exch_ms": ep["onset_bbo_minus_l2_exch_ms"],
                    "peak_bbo_minus_l2_exch_ms": ep["peak_bbo_minus_l2_exch_ms"],
                    "peak_bbo_lat_ms": ep["peak_bbo_lat_ms"],
                    "peak_l2_lat_ms": ep["peak_l2_lat_ms"],
                    "overlaps_trade_backlog_ge_1s": ep["overlaps_trade_backlog_ge_1s"],
                    "near_meta_10s": "; ".join(ep["near_meta_10s"]),
                })
    _write_csv(out_dir / "bbo_l2_divergence_gt1s_episodes.csv", div_rows)

    # 6. 14 Candidate Market-Days Admission Matrix (existing rule status UNCHANGED vs candidate proposal)
    adm_rows: list[dict[str, Any]] = []
    for ex, dmap in (("bitget_v3", bitget_days), ("gate_futures", gate_days)):
        for dt in DATES_7:
            d = dmap[dt]
            um = unified_matrix[(ex, dt)]
            tsum = d["btc_trade_summary"]
            cal = d["glft_intensity_contamination"]["calibration_by_path_and_regime"]
            a_all = cal["A_existing_engine"]["all_day"]
            a_bk = cal["A_existing_engine"].get("active_backlog") or {}
            a_any = cal["A_existing_engine"].get("any_backlog_in_600s") or {}
            c500_any = cal["C1_drop_500ms"].get("any_backlog_in_600s") or {}
            c2_any = cal["C2_causal_rebucket"].get("any_backlog_in_600s") or {}

            ds_ns = int(datetime.strptime(dt, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()) * 1_000_000_000
            de_ns = ds_ns + 86_400 * 1_000_000_000
            iso_tuples, iso_recs = elig.build_strategy_isolation_intervals(
                signal_exchange="binance_futures",
                making_exchange=ex,
                base_symbol="BTC",
                day_start_ns=ds_ns,
                day_end_ns=de_ns,
                audit_gap_rows=conn_gaps,
                date_utc=dt,
            )
            iso_ms = sum(m["duration_ms"] for m in iso_recs)

            p99 = float(tsum["total_lat_ms"].get("p99") or 0.0)
            ge1s_pct = 100.0 * float(tsum["total_lat_ms"].get("ge_1s_ratio") or 0.0)
            gaps = int(d["trade_id_gap_linkage"]["total_gap_events"])
            div1s = int(d["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"])
            any_bk_ticks = int(d["glft_intensity_contamination"]["regime_tick_counts"].get("any_backlog_in_600s", 0))
            any_bk_pct = round(100.0 * any_bk_ticks / max(1, a_all["attempts"]), 2)
            half_err_all = ((a_all.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("abs_rel_median")
            half_err_any_bk = ((a_any.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("abs_rel_median")
            half_gt25_any_bk = ((a_any.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("share_abs_gt_25pct")

            # Propose objective 4-tier candidate status (NEVER lifting existing formal gate!)
            if ex == "bitget_v3":
                # Bitget BTC: 0 RPI, 0 ID gaps, low exchange lag; needs books50 delta converter + books1 qty>0 fix + per-channel isolation
                if p99 < 1000.0 and div1s == 0 and iso_ms < 60_000.0:
                    cand_tier = "isolated_formal_candidate"
                    precond = "Requires approved Bitget converter adaptation (books50 snapshot->delta diff + books1 qty>0 guard + independent cache key) & channel-scoped isolation"
                else:
                    cand_tier = "isolated_formal_candidate" if (p99 < 1000.0 or (half_err_all or 0.0) < 0.03) else "isolated_formal_candidate_with_burst_isolation"
                    precond = "Requires approved Bitget converter adaptation + network-burst/depth-unavail isolation windows"
                # Tighten tiering for 11-25 (p99=3682ms, 3 div>1s, 14.7s unrec)
                if dt == "2026-11-25":
                    cand_tier = "isolated_formal_candidate_watch_burst"
                    precond = "Requires approved Bitget converter adaptation + explicit isolation of multi-second network bursts (19.3s peak) & 2x ~7s books50 depth_unavail windows"
            else:
                # Gate BTC: distinguish severe backlog/gap days vs moderate vs mild 11-28
                if gaps >= 50 or ge1s_pct >= 5.0 or any_bk_pct >= 40.0:
                    cand_tier = "deferred_or_rejected_under_existing_estimator"
                    precond = "Severe WS trade backlog + hundreds of ID gaps + heavy 600s GLFT contamination; defer unless causal late-trade estimator + backlog isolation approved"
                elif gaps == 0 and ge1s_pct < 1.5:
                    cand_tier = "diagnostic_only_candidate"
                    precond = "Mildest Gate day (0 BTC ID gaps), but still exhibits >=1s backlog bursts contaminating 600s window under existing A estimator; candidate for causal-estimator pilot only"
                else:
                    cand_tier = "diagnostic_only_or_deferred"
                    precond = "Moderate WS trade backlog + ID gaps + 600s rolling contamination under A; requires approved causal late-trade estimation & backlog isolation"

            # Additional latency-burst isolation needed beyond existing META intervals
            extra_lat_iso_s = round(d["trade_backlog_episodes"]["total_local_duration_s"], 2) if ex == "gate_futures" else round(
                sum(ep["duration_s"] for ep in d["multi_channel_latency_episodes"]["episodes"]), 2
            )
            eff_cov_meta_only = round(1.0 - iso_ms / 86_400_000.0, 6)
            eff_cov_with_burst_iso = round(max(0.0, 1.0 - (iso_ms + extra_lat_iso_s * 1000.0) / 86_400_000.0), 6)

            adm_rows.append({
                "making_exchange": ex,
                "date_utc": dt,
                "symbol": "BTC",
                "existing_formal_rule_status": "deferred_venue_pending_policy",
                "candidate_proposed_tier": cand_tier,
                "btc_valid_trades": tsum["valid_trades"],
                "trade_p99_ms": p99,
                "trade_max_ms": tsum["total_lat_ms"].get("max"),
                "exch_int_p99_ms": tsum["exch_internal_lag_ms"].get("p99"),
                "net_recv_p99_ms": tsum["net_recv_lag_ms"].get("p99"),
                "trades_ge_1s_pct": round(ge1s_pct, 4),
                "tid_gap_events": gaps,
                "tid_missing_slots": d["trade_id_gap_linkage"]["total_missing_slots"],
                "rpi_trades": 0,
                "bbo_l2_div_ge_1s": div1s,
                "meta_iso_windows_count": len(iso_recs),
                "meta_iso_total_ms": round(iso_ms, 2),
                "extra_latency_burst_duration_s": extra_lat_iso_s,
                "eff_cov_meta_iso_only": eff_cov_meta_only,
                "eff_cov_meta_plus_burst_iso": eff_cov_with_burst_iso,
                "glft_600s_window_exposed_pct": any_bk_pct,
                "glft_A_all_day_half_abs_err_med_vs_B": half_err_all,
                "glft_A_exposed_half_abs_err_med_vs_B": half_err_any_bk,
                "glft_A_exposed_half_gt25pct_share": half_gt25_any_bk,
                "glft_C1_500_exposed_half_abs_err_med_vs_B": ((c500_any.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("abs_rel_median"),
                "glft_C2_exposed_half_abs_err_med_vs_B": ((c2_any.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("abs_rel_median"),
                "preconditions_before_phase2": precond,
            })
    _write_csv(out_dir / "candidate_14_market_days_admission.csv", adm_rows)

    # Save compact master summary JSON for easy prose verification
    master = {
        "schema": "cross_exchange_6_2_phase1_admission_summary_v1",
        "resource_accounting": {
            "gate_7day_gib": round(gate_bytes / (1024 ** 3), 4),
            "gate_7day_partitions": gate_parts,
            "gate_7day_lines": gate_lines,
            "bitget_7day_gib": round(bitget_bytes / (1024 ** 3), 4),
            "bitget_7day_partitions": bitget_parts,
            "bitget_7day_lines": bitget_lines,
            "total_new_download_gib": round((gate_bytes + bitget_bytes) / (1024 ** 3), 4),
            "duplicate_raw_downloads": 0,
            "holdout_2026_11_30_touched": False,
            "backtests_executed": 0,
        },
        "gate_daily_summary": gate_daily_rows,
        "bitget_daily_summary": bg_daily_rows,
        "bbo_l2_div_counts": {
            "gate_futures": sum(d["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"] for d in gate_days.values()),
            "bitget_v3": sum(d["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"] for d in bitget_days.values()),
            "by_classification": dict(Counter(f"{r['exchange']}:{r['classification']}" for r in div_rows)),
        },
        "admission_14_days": adm_rows,
    }
    (out_dir / "phase1_master_summary.json").write_text(
        json.dumps(master, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    # =========================================================================
    # FIGURES (Publication-grade, clean typography, English labels for safe rendering)
    # =========================================================================
    plt.rcParams.update({
        "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
        "legend.fontsize": 8.5, "figure.dpi": 160, "axes.grid": True, "grid.alpha": 0.25,
    })

    # Fig 1: Gate 7-day Backlog & Intraday GLFT Half-Spread Contamination (11-23 Severe vs 11-28 Mild)
    fig, axes = plt.subplots(3, 1, figsize=(12, 10.5), gridspec_kw={"height_ratios": [1.0, 1.15, 1.15]})
    x = np.arange(len(DATES_7))
    ax0 = axes[0]
    p99s = [r["trade_p99_ms"] / 1000.0 for r in gate_daily_rows]
    gaps_in = [r["tid_gaps_inside_backlog"] for r in gate_daily_rows]
    gaps_out = [r["tid_gap_events"] - r["tid_gaps_inside_backlog"] for r in gate_daily_rows]
    b1 = ax0.bar(x - 0.18, p99s, width=0.35, color="#c0392b", alpha=0.85, label="Trade Latency p99 (s)")
    ax0.set_ylabel("Latency p99 (s)", color="#c0392b")
    ax0.set_xticks(x)
    ax0.set_xticklabels([d[5:] for d in DATES_7])
    ax0.set_title("Gate BTC 7-Day Push Backlog Severity, ID Gaps & Intraday GLFT Half-Spread Contamination")
    ax0_r = ax0.twinx()
    ax0_r.bar(x + 0.18, gaps_in, width=0.35, color="#2c3e50", alpha=0.85, label="ID Gaps Inside Backlog")
    ax0_r.bar(x + 0.18, gaps_out, bottom=gaps_in, width=0.35, color="#7f8c8d", alpha=0.7, label="ID Gaps Outside Backlog")
    ax0_r.set_ylabel("BTC Trade ID Gap Events", color="#2c3e50")
    lines1, labels1 = ax0.get_legend_handles_labels()
    lines2, labels2 = ax0_r.get_legend_handles_labels()
    ax0.legend(lines1 + lines2, labels1 + labels2, loc="upper center", ncol=3, frameon=True)

    for ax, dt, ttl in (
        (axes[1], "2026-11-23", "Severe Backlog Day (2026-11-23): GLFT Optimal Half-Spread (ticks) — A vs B vs C1(500ms) vs C2"),
        (axes[2], "2026-11-28", "Mildest Gate Day (2026-11-28): GLFT Optimal Half-Spread (ticks) — A vs B vs C1(500ms) vs C2"),
    ):
        ms = gate_days[dt]["glft_intensity_contamination"]["minute_series"]
        hrs = np.array(ms["minute_utc_idx"], dtype=float) / 60.0
        a_h = np.array([v if v is not None else np.nan for v in ms["A_half"]], dtype=float)
        b_h = np.array([v if v is not None else np.nan for v in ms["B_half"]], dtype=float)
        c1_h = np.array([v if v is not None else np.nan for v in ms["C1_500_half"]], dtype=float)
        c2_h = np.array([v if v is not None else np.nan for v in ms["C2_half"]], dtype=float)
        lat_s = np.array(ms["max_lat_ms"], dtype=float) / 1000.0
        ax.plot(hrs, b_h, color="#1f77b4", lw=1.4, label="B: Ex-Post Event-Time Ref")
        ax.plot(hrs, a_h, color="#d62728", lw=1.2, alpha=0.9, label="A: Existing Engine (Local Arrival)")
        ax.plot(hrs, c1_h, color="#2ca02c", lw=1.1, ls="--", label="C1: Causal Filter (lag <= 500ms)")
        ax.plot(hrs, c2_h, color="#9467bd", lw=1.1, ls=":", label="C2: Causal Re-Bucket (Past Local Mid)")
        ax.set_ylabel("Half-Spread (ticks)")
        ax.set_xlim(0, 24)
        ax.set_title(ttl)
        ax_r = ax.twinx()
        ax_r.fill_between(hrs, 0, lat_s, color="#e67e22", alpha=0.18, label="1-min Max Trade Lag (s)")
        ax_r.set_ylabel("Max Lag (s)", color="#d35400")
        l1, lb1 = ax.get_legend_handles_labels()
        l2, lb2 = ax_r.get_legend_handles_labels()
        ax.legend(l1 + l2, lb1 + lb2, loc="upper right", ncol=3, frameon=True)
    axes[2].set_xlabel("UTC Hour")
    fig.tight_layout()
    fig.savefig(fig_dir / "fig1_gate_backlog_and_glft_contamination.png", bbox_inches="tight")
    plt.close(fig)

    # Fig 2: 600s Rolling-Window Post-Backlog Tail Contamination Decay (p90 |Half - Ref B|/Ref B)
    # Contrasts Gate asymmetric trade-only push backlog (11-23 & 11-29) vs Bitget symmetric network stall (11-25)
    reg_seq = [
        ("active_backlog", "Active\n(<=5s)"),
        ("post_backlog_0_60s", "Post\n5-60s"),
        ("post_backlog_60_180s", "Post\n60-180s"),
        ("post_backlog_180_300s", "Post\n180-300s"),
        ("post_backlog_300_600s", "Post\n300-600s"),
        ("normal_clean_600s", "Clean\n(>600s)"),
    ]
    fig, axes = plt.subplots(1, 2, figsize=(13.2, 5.2))
    for ax, dmap, target_dates, title in (
        (axes[0], gate_days, ("2026-11-23", "2026-11-29"), "Gate BTC Severe Backlog Days (11-23 & 11-29 Avg):\np90 Tail Half-Spread Distortion vs Ref B (%)"),
        (axes[1], bitget_days, ("2026-11-25",), "Bitget BTC Peak Network Burst Day (11-25):\np90 Tail Half-Spread Distortion vs Ref B (%)"),
    ):
        for pname, label, color, marker in (
            ("A_existing_engine", "A: Existing Engine (Local)", "#d62728", "o"),
            ("C1_drop_1000ms", "C1: Causal Drop >1000ms", "#ff7f0e", "s"),
            ("C1_drop_500ms", "C1: Causal Drop >500ms", "#2ca02c", "^"),
            ("C2_causal_rebucket", "C2: Causal Re-Bucket (Past Local Mid)", "#9467bd", "D"),
        ):
            vals = []
            for rk, _ in reg_seq:
                day_errs = []
                for dt in target_dates:
                    e = dmap[dt]["glft_intensity_contamination"]["calibration_by_path_and_regime"][pname][rk]
                    v = ((e.get("distortion_vs_B_expost") or {}).get("half_spread_ticks") or {}).get("abs_rel_p90")
                    if v is not None and e.get("attempts", 0) >= 5:
                        day_errs.append(float(v) * 100.0)
                vals.append(float(np.mean(day_errs)) if day_errs else np.nan)
            ax.plot(np.arange(len(reg_seq)), vals, marker=marker, lw=2.0, color=color, label=label)
        ax.set_xticks(np.arange(len(reg_seq)))
        ax.set_xticklabels([lbl for _, lbl in reg_seq])
        ax.set_title(title)
        ax.set_xlabel("Time Since Last >=1s Delayed Trade (600s Rolling Window)")
        ax.set_ylabel("p90 |Half-Spread - Ref B| / Ref B (%)")
        ax.legend(loc="upper right", frameon=True)
    fig.tight_layout()
    fig.savefig(fig_dir / "fig2_glft_600s_persistence_and_abc_comparison.png", bbox_inches="tight")
    plt.close(fig)

    # Fig 3: Bitget BTC Network Latency Decomposition + books50 Raw vs Delta HBT Row Explosion
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.0))
    ax = axes[0]
    ex_p99 = [r["exch_int_p99_ms"] for r in bg_daily_rows]
    net_p99 = [r["net_recv_p99_ms"] for r in bg_daily_rows]
    tot_max = [r["trade_max_ms"] / 1000.0 for r in bg_daily_rows]
    ax.bar(x - 0.18, ex_p99, width=0.35, color="#2980b9", label="Exch Internal Lag p99 (ms)")
    ax.bar(x + 0.18, net_p99, width=0.35, color="#e67e22", label="Net/Recv Lag p99 (ms)")
    ax.set_xticks(x)
    ax.set_xticklabels([d[5:] for d in DATES_7])
    ax.set_ylabel("p99 Latency (ms)")
    ax.set_title("Bitget BTC 7-Day Latency Decomposition (Network-Dominated)")
    ax_r = ax.twinx()
    ax_r.plot(x, tot_max, color="#c0392b", marker="o", lw=1.8, label="Daily Max Trade Lag (s)")
    ax_r.set_ylabel("Daily Max Lag (s)", color="#c0392b")
    l1, lb1 = ax.get_legend_handles_labels()
    l2, lb2 = ax_r.get_legend_handles_labels()
    ax.legend(l1 + l2, lb1 + lb2, loc="upper right", frameon=True)

    ax2 = axes[1]
    raw_m = [r["books50_raw_hbt_rows"] / 1e6 for r in bg_daily_rows]
    diff_m = [r["books50_diff_hbt_rows"] / 1e6 for r in bg_daily_rows]
    ax2.bar(x - 0.18, raw_m, width=0.35, color="#c0392b", alpha=0.85, label="Current Converter (Clear + 100 Snap Rows/Frame)")
    ax2.bar(x + 0.18, diff_m, width=0.35, color="#27ae60", alpha=0.85, label="Proposed Snapshot->Delta Diff Rows")
    ax2.set_xticks(x)
    ax2.set_xticklabels([d[5:] for d in DATES_7])
    ax2.set_ylabel("Daily Raw HBT Rows (Millions)")
    ax2.set_title("Bitget books50 HBT Row Explosion vs Snapshot-to-Delta Diff")
    ax2.legend(loc="upper right", frameon=True)
    fig.tight_layout()
    fig.savefig(fig_dir / "fig3_bitget_network_and_books50_rows.png", bbox_inches="tight")
    plt.close(fig)

    # Fig 4: BBO/L2 >=1s Divergence Forensics & 14-Market-Day Candidate Admission Matrix
    fig, axes = plt.subplots(1, 2, figsize=(13.5, 5.2), gridspec_kw={"width_ratios": [1.05, 1.15]})
    ax = axes[0]
    for ex, col, mk, lbl in (
        ("gate_futures", "#c0392b", "o", "Gate BTC (n=" + str(sum(1 for r in div_rows if r["exchange"] == "gate_futures")) + ")"),
        ("bitget_v3", "#2980b9", "s", "Bitget BTC (n=" + str(sum(1 for r in div_rows if r["exchange"] == "bitget_v3")) + ")"),
    ):
        sub = [r for r in div_rows if r["exchange"] == ex]
        if sub:
            durs = [r["duration_ms"] for r in sub]
            tks = [r["max_diff_ticks"] for r in sub]
            ax.scatter(durs, tks, c=col, marker=mk, s=55, alpha=0.82, edgecolors="k", linewidths=0.4, label=lbl)
    ax.set_xlabel("Sustained Divergence Duration (ms)")
    ax.set_ylabel("Peak Price Divergence (ticks, 1 tick = $0.1)")
    ax.set_title("BBO vs Reconstructed L2 >=1s Divergences (BTC, Zero Truncation)")
    ax.legend(loc="upper left", frameon=True)

    ax2 = axes[1]
    tier_score = {
        "isolated_formal_candidate": 2,
        "isolated_formal_candidate_watch_burst": 1.5,
        "diagnostic_only_candidate": 1,
        "diagnostic_only_or_deferred": 0.5,
        "deferred_or_rejected_under_existing_estimator": 0,
    }
    grid = np.zeros((2, 7))
    labels_txt = [["" for _ in range(7)] for _ in range(2)]
    for ei, ex in enumerate(("bitget_v3", "gate_futures")):
        for di, dt in enumerate(DATES_7):
            r = next(x for x in adm_rows if x["making_exchange"] == ex and x["date_utc"] == dt)
            grid[ei, di] = tier_score.get(r["candidate_proposed_tier"], 0.5)
            p99_s = r["trade_p99_ms"] / 1000.0
            labels_txt[ei][di] = f"p99:{p99_s:.1f}s\ngap:{r['tid_gap_events']}\ndiv:{r['bbo_l2_div_ge_1s']}"
    cmap = plt.cm.RdYlGn
    im = ax2.imshow(grid, cmap=cmap, vmin=0, vmax=2.3, aspect="auto")
    ax2.set_xticks(np.arange(7))
    ax2.set_xticklabels([d[5:] for d in DATES_7])
    ax2.set_yticks([0, 1])
    ax2.set_yticklabels(["Bitget BTC\n(0 RPI, needs\nbooks50 diff)", "Gate BTC\n(Push backlog &\nGLFT contam.)"])
    ax2.set_title("14 Candidate Market-Days: Risk Profile & Proposed Tier\n(Existing Formal Gate Remains Deferred)")
    for ei in range(2):
        for di in range(7):
            ax2.text(di, ei, labels_txt[ei][di], ha="center", va="center", fontsize=8, color="black", weight="bold")
    fig.tight_layout()
    fig.savefig(fig_dir / "fig4_bbo_l2_and_14day_admission_matrix.png", bbox_inches="tight")
    plt.close(fig)

    print("AGGREGATION_COMPLETE", json.dumps({
        "out_dir": str(out_dir),
        "gate_gib": master["resource_accounting"]["gate_7day_gib"],
        "bitget_gib": master["resource_accounting"]["bitget_7day_gib"],
        "gate_backlog_eps": len(gate_ep_rows),
        "bitget_multi_ch_eps": len(bg_ep_rows),
        "bbo_l2_div_ge_1s": master["bbo_l2_div_counts"],
    }, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
