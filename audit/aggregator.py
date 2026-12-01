#!/usr/bin/env python3
"""Unified v2 audit aggregator & single-source-of-truth summary generator.

Addresses audit logic fixes (Requirements 1, 2, 3, 5, 7, 8) directly from the 28
authoritative raw audit JSONs without re-scanning the 1.698B raw market rows:
  1. Eliminates interval overlap double-counting via `clip_and_merge_intervals`
     per anomaly category AND across the union of all unavailable intervals.
  2. Enforces 5-class anomaly taxonomy separating `confirmed_missing_data`,
     `dual_conn_outage`, `book_unreconstructable` (including short post-failover
     snapshot re-acquisition), `continuity_unverified`, and `planned_rotation`.
  3. Reclassifies all deployed collector (`78f7a69a`) planned rotation events
     (including `cmd_reconnect: planned_rotation` and `cmd_reconnect: planned_standby_rotation`).
  4. Surfaces all hidden metrics from the 28 underlying raw JSONs (RPI, BT,
     internal trades, BBO seq regressions, duplicate/conflict trades, missing anchors).
  5. Reconciles numeric discrepancies between legacy `data_audit_report.md` and CSVs,
     and renders v2 CSVs + Markdown strictly from ONE unified JSON source with an
     automated programmatic consistency checker (`verify_markdown_csv_consistency`).

Does NOT modify formal eligibility gate definitions or protected docs.
"""
from __future__ import annotations

from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
import re
from typing import Any

from audit.shared_state import PLANNED_ROTATION_REASONS, classify_collector_planned_event
from scripts.tokyo_l2_raw_audit import (
    ALL_EXCHANGES,
    ALL_SYMBOLS,
    BINANCE,
    BITGET,
    BYBIT,
    GATE,
    MS,
    clip_and_merge_intervals,
    compute_effective_coverage,
    day_bounds_ns,
)

DATES_7D = (
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
)
MAKING_EXCHANGES = (GATE, BYBIT, BITGET)


def _merged_ms(intervals: list[tuple[int, int]], day_start_ns: int, day_end_ns: int) -> float:
    merged = clip_and_merge_intervals(intervals, day_start_ns, day_end_ns)
    return round(sum(e - s for s, e in merged) / MS, 4)


def compute_category_and_union_durations(
    detail_intervals: list[dict[str, Any]],
    day_start_ns: int,
    day_end_ns: int,
    *,
    chrony_uncertified_intervals: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Merge overlapping intervals per 5-class anomaly category AND across the full union.

    Mathematically guarantees:
      `max(category_ms) <= total_unavailable_ms_union <= sum(category_ms) + chrony_ms`
    """
    buckets: dict[str, list[tuple[int, int]]] = {
        "confirmed_missing_data": [],
        "dual_conn_outage": [],
        "book_unreconstructable": [],
        "unplanned_continuity_unverified": [],
        "initial_state_unverified": [],
        "planned_rotation": [],
    }
    naive_sum_ms = 0.0

    for iv in detail_intervals:
        s_ns = iv.get("start_wall_ns")
        e_ns = iv.get("end_wall_ns")
        if s_ns is None or e_ns is None:
            continue
        pair = (int(s_ns), int(e_ns))
        if pair[1] <= pair[0]:
            continue
        naive_sum_ms += (pair[1] - pair[0]) / MS

        cat = str(iv.get("category") or "")
        reason = str(iv.get("reason") or "").strip()
        planned = bool(iv.get("planned")) or reason in PLANNED_ROTATION_REASONS

        if cat == "local_loss":
            buckets["confirmed_missing_data"].append(pair)
        elif cat == "dual_conn_gap":
            buckets["dual_conn_outage"].append(pair)
        elif cat == "depth_unavailable_unplanned":
            buckets["book_unreconstructable"].append(pair)
        elif cat == "depth_unavailable_planned":
            buckets["planned_rotation"].append(pair)
        elif cat == "initial_state_unverified":
            buckets["initial_state_unverified"].append(pair)
        elif cat == "continuity_unverified":
            if planned:
                buckets["planned_rotation"].append(pair)
            else:
                buckets["unplanned_continuity_unverified"].append(pair)
        else:
            # Unrecognized non-verified interval defaults conservatively to unplanned continuity unverified
            buckets["unplanned_continuity_unverified"].append(pair)

    continuity_all = buckets["unplanned_continuity_unverified"] + buckets["initial_state_unverified"]
    chrony_ivs = list(chrony_uncertified_intervals or ())

    all_union_ivs: list[tuple[int, int]] = []
    for arr in buckets.values():
        all_union_ivs.extend(arr)
    all_union_ivs.extend(chrony_ivs)

    union_cov = compute_effective_coverage(all_union_ivs, day_start_ns, day_end_ns)
    total_union_ms = union_cov["unavailable_ms_total"]
    return {
        "confirmed_missing_data_ms": _merged_ms(buckets["confirmed_missing_data"], day_start_ns, day_end_ns),
        "dual_conn_outage_ms": _merged_ms(buckets["dual_conn_outage"], day_start_ns, day_end_ns),
        "book_unreconstructable_ms": _merged_ms(buckets["book_unreconstructable"], day_start_ns, day_end_ns),
        "unplanned_continuity_unverified_ms": _merged_ms(
            buckets["unplanned_continuity_unverified"], day_start_ns, day_end_ns
        ),
        "initial_state_unverified_ms": _merged_ms(
            buckets["initial_state_unverified"], day_start_ns, day_end_ns
        ),
        "continuity_unverified_ms": _merged_ms(continuity_all, day_start_ns, day_end_ns),
        "planned_rotation_ms": _merged_ms(buckets["planned_rotation"], day_start_ns, day_end_ns),
        "chrony_uncertified_ms": _merged_ms(chrony_ivs, day_start_ns, day_end_ns),
        "total_unavailable_ms_union": total_union_ms,
        "naive_sum_before_merge_ms": round(naive_sum_ms, 4),
        "overlap_eliminated_ms": round(max(0.0, naive_sum_ms - total_union_ms), 4),
        "effective_coverage_full": union_cov["effective_coverage_full"],
        "effective_coverage_warmup": union_cov["effective_coverage_warmup"],
        "effective_coverage_trading": union_cov["effective_coverage_trading"],
    }


def classify_exchange_day_connection_events(audit_doc: dict[str, Any]) -> dict[str, Any]:
    """Reclassify all connection events in a raw audit JSON using deployed collector (`78f7a69a`) semantics."""
    cs = audit_doc["connection_summary"]
    planned_switches = 0
    unplanned_switches = 0
    planned_standby_disconnects = 0
    unplanned_standby_disconnects = 0
    standby_invalid_events = 0
    legacy_misclassified_planned_standby = 0
    reason_counts: Counter[tuple[str, bool, str]] = Counter()

    for ev in cs.get("connection_events") or ():
        cat = str(ev.get("category") or "")
        reason = str(ev.get("reason") or "").strip()
        old_planned = bool(ev.get("planned"))

        if cat in ("planned_rotation_switch", "unplanned_switch"):
            is_pl, cls_name = classify_collector_planned_event("SWITCH", {"planned": old_planned, "reason": reason})
            if is_pl:
                planned_switches += 1
            else:
                unplanned_switches += 1
            reason_counts[(cls_name, is_pl, reason)] += 1
        elif cat == "single_conn_disconnect":
            is_pl, cls_name = classify_collector_planned_event(
                "STANDBY_DISCONNECT", {"planned": old_planned, "reason": reason}
            )
            if is_pl:
                planned_standby_disconnects += 1
                if not old_planned:
                    legacy_misclassified_planned_standby += 1
            else:
                unplanned_standby_disconnects += 1
            reason_counts[(cls_name, is_pl, reason)] += 1
        elif cat == "single_conn_invalid":
            standby_invalid_events += 1
            reason_counts[("single_conn_invalid", False, reason)] += 1
        else:
            reason_counts[(cat, old_planned, reason)] += 1

    return {
        "planned_switches": planned_switches,
        "unplanned_switches": unplanned_switches,
        "planned_standby_disconnects": planned_standby_disconnects,
        "unplanned_standby_disconnects": unplanned_standby_disconnects,
        "standby_invalid_events": standby_invalid_events,
        "dual_gap_count": int(cs.get("dual_gap_count") or 0),
        "local_loss_events": int(cs.get("local_loss_events") or 0),
        "legacy_misclassified_planned_standby": legacy_misclassified_planned_standby,
    }


def classify_market_day_anomalies(
    *,
    date_utc: str,
    maker_ex: str,
    symbol: str,
    bin_audit: dict[str, Any],
    mak_audit: dict[str, Any],
) -> dict[str, Any]:
    """Compute overlap-free durations & 5-class anomaly taxonomy for one target market-day.

    Uses only strategy-dependent channels: Binance `bbo` + Maker `(bbo, l2, trade)`.
    Strictly separates `confirmed_missing_data` from `dual_conn_outage` and
    `book_unreconstructable` (e.g., short `post_failover_fresh_anchor` snapshot re-acquisition).
    """
    ds, de = day_bounds_ns(date_utc)
    bin_sym = bin_audit["symbols"][symbol]
    mak_sym = mak_audit["symbols"][symbol]

    strat_details: list[dict[str, Any]] = list(bin_sym["channels"]["bbo"].get("detail_intervals") or ())
    for role in ("bbo", "l2", "trade"):
        strat_details.extend(mak_sym["channels"][role].get("detail_intervals") or ())

    chrony_ivs: list[tuple[int, int]] = []
    for a in (bin_audit, mak_audit):
        for iv in (a.get("chrony") or {}).get("uncertified_intervals") or ():
            chrony_ivs.append((int(iv[0]), int(iv[1])))

    dur = compute_category_and_union_durations(
        strat_details, ds, de, chrony_uncertified_intervals=chrony_ivs
    )

    bin_ai = bin_audit["archive_integrity"]
    mak_ai = mak_audit["archive_integrity"]
    bin_conn = classify_exchange_day_connection_events(bin_audit)
    mak_conn = classify_exchange_day_connection_events(mak_audit)

    archive_loss = (
        not bin_ai.get("complete_96_windows", True)
        or not mak_ai.get("complete_96_windows", True)
        or bool(bin_ai.get("sha256_failures"))
        or bool(mak_ai.get("sha256_failures"))
        or bool(bin_ai.get("decompress_failures"))
        or bool(mak_ai.get("decompress_failures"))
        or bool(bin_ai.get("manifest_mismatches"))
        or bool(mak_ai.get("manifest_mismatches"))
        or bin_conn["local_loss_events"] > 0
        or mak_conn["local_loss_events"] > 0
        or int(mak_sym["trade_quality"].get("dup_conflict") or 0) > 0
    )

    has_confirmed_missing_data = archive_loss or dur["confirmed_missing_data_ms"] > 0.0
    has_dual_conn_outage = dur["dual_conn_outage_ms"] > 0.0
    has_book_unreconstructable = (
        dur["book_unreconstructable_ms"] > 0.0
        or int(mak_sym["l2_quality"].get("chain_breaks") or 0) > 0
        or int(mak_sym["l2_quality"].get("missing_anchor") or 0) > 0
    )
    has_unplanned_continuity_unverified = dur["unplanned_continuity_unverified_ms"] > 0.0
    has_initial_state_unverified = dur["initial_state_unverified_ms"] > 0.0
    has_planned_rotation = (
        dur["planned_rotation_ms"] > 0.0
        or bin_conn["planned_switches"] > 0
        or mak_conn["planned_switches"] > 0
        or bin_conn["planned_standby_disconnects"] > 0
        or mak_conn["planned_standby_disconnects"] > 0
    )

    # Clear 5-class primary taxonomy (highest severity first)
    if has_confirmed_missing_data:
        primary_class = "confirmed_missing_data"
    elif has_dual_conn_outage:
        primary_class = "dual_conn_outage"
    elif has_book_unreconstructable:
        primary_class = "book_unreconstructable"
    elif has_unplanned_continuity_unverified:
        primary_class = "continuity_unverified_unplanned"
    elif has_initial_state_unverified or dur["planned_rotation_ms"] > 0.0 or has_planned_rotation:
        primary_class = "planned_rotation_or_initial_unverified"
    else:
        primary_class = "clean_verified"

    return {
        "date_utc": date_utc,
        "signal_exchange": BINANCE,
        "making_exchange": maker_ex,
        "symbol": symbol,
        "audit_anomaly_class": primary_class,
        "has_confirmed_missing_data": has_confirmed_missing_data,
        "has_dual_conn_outage": has_dual_conn_outage,
        "has_book_unreconstructable": has_book_unreconstructable,
        "has_unplanned_continuity_unverified": has_unplanned_continuity_unverified,
        "has_initial_state_unverified": has_initial_state_unverified,
        "has_planned_rotation": has_planned_rotation,
        **dur,
    }


def extract_hidden_metrics_rows(audits: dict[tuple[str, str], dict[str, Any]]) -> list[dict[str, Any]]:
    """Surface ALL important metrics present in the 28 underlying raw JSONs (Requirement 5)."""
    rows: list[dict[str, Any]] = []
    for dt in DATES_7D:
        for ex in ALL_EXCHANGES:
            a = audits.get((dt, ex))
            if not a:
                continue
            conn = classify_exchange_day_connection_events(a)
            for sym in ALL_SYMBOLS:
                s = a["symbols"][sym]
                bq = s["bbo_quality"]
                lq = s["l2_quality"]
                tq = s["trade_quality"]
                valid_tr = int(tq.get("valid_count") or 0)
                rpi_tr = int(tq.get("rpi_count") or 0)
                rows.append({
                    "date_utc": dt,
                    "exchange": ex,
                    "symbol": sym,
                    "bbo_seq_regressions": int(bq.get("seq_regressions") or 0),
                    "bbo_crossed": int(bq.get("crossed_count") or 0),
                    "bbo_invalid_px_qty": int(bq.get("invalid_px_qty") or 0),
                    "l2_chain_breaks": int(lq.get("chain_breaks") or 0),
                    "l2_missing_anchor": int(lq.get("missing_anchor") or 0),
                    "l2_crossed": int(lq.get("crossed_count") or 0),
                    "l2_invalid_px": int(lq.get("invalid_px") or 0),
                    "l2_invalid_qty": int(lq.get("invalid_qty") or 0),
                    "l2_non_decimal_size_count": int(lq.get("non_decimal_size_count") or 0),
                    "l2_initial_unanchored_deltas": int(lq.get("initial_unanchored_deltas") or 0),
                    "trade_valid_count": valid_tr,
                    "trade_rpi_count": rpi_tr,
                    "trade_rpi_pct": round(100.0 * rpi_tr / valid_tr, 4) if valid_tr > 0 else 0.0,
                    "trade_bt_count": int(tq.get("bt_count") or 0),
                    "trade_internal_count": int(tq.get("internal_count") or 0),
                    "trade_internal_notional_usdt": round(float(tq.get("internal_notional_usdt") or 0.0), 4),
                    "trade_invalid_count": int(tq.get("invalid_count") or 0),
                    "trade_dup_handover": int(tq.get("dup_handover") or 0),
                    "trade_dup_same_conn": int(tq.get("dup_same_conn") or 0),
                    "trade_dup_other_conn_late": int(tq.get("dup_other_conn_late") or 0),
                    "trade_dup_conflict": int(tq.get("dup_conflict") or 0),
                    "conn_planned_switches": conn["planned_switches"],
                    "conn_unplanned_switches": conn["unplanned_switches"],
                    "conn_planned_standby_disconnects": conn["planned_standby_disconnects"],
                    "conn_unplanned_standby_disconnects": conn["unplanned_standby_disconnects"],
                })
    return rows


def reconcile_legacy_md_vs_csv(legacy_report_dir: Path) -> dict[str, Any]:
    """Programmatically reconcile legacy `data_audit_report.md` against `market_eligibility.csv` & 28 JSONs."""
    md_path = legacy_report_dir / "data_audit_report.md"
    elig_path = legacy_report_dir / "market_eligibility.csv"
    if not md_path.is_file() or not elig_path.is_file():
        return {"status": "legacy_files_not_present", "md_vs_csv_diffs": []}

    md_text = md_path.read_text(encoding="utf-8")
    with elig_path.open(encoding="utf-8") as fh:
        elig_rows = list(csv.DictReader(fh))
    elig_gate_btc = {
        r["date_utc"]: r
        for r in elig_rows
        if r["making_exchange"] == GATE and r["symbol"] == "BTC"
    }

    md_vs_csv_diffs: list[dict[str, Any]] = []
    row_re = re.compile(
        r"^\|\s*(2026-11-\d\d)\s*\|\s*`([^`]+)`\s*\|\s*(\w+)\s*\|\s*(\w+)\s*\|\s*(\w+)\s*\|"
        r"\s*([\d,.]+)\s*\|\s*([\d,.]+)\s*\|\s*([\d,.]+)\s*\|\s*([\d,.]+)\s*\|\s*([\d,.]+)\s*\|\s*([\d,.]+)\s*\|"
    )
    for ln in md_text.splitlines():
        m = row_re.match(ln)
        if not m:
            continue
        dt, cat, _sf, _ig, _s3, conf, unpl, plan, init, cov_f, cov_t = m.groups()
        r = elig_gate_btc.get(dt)
        if not r:
            continue
        checks = [
            ("eligibility_category", cat, r["eligibility_category"]),
            ("strategy_confirmed_gap_ms", float(conf.replace(",", "")), float(r["strategy_confirmed_gap_ms"])),
            ("strategy_unplanned_unverified_ms", float(unpl.replace(",", "")), float(r["strategy_unplanned_unverified_ms"])),
            ("strategy_planned_rotation_unverified_ms", float(plan.replace(",", "")), float(r["strategy_planned_rotation_unverified_ms"])),
            ("strategy_initial_unverified_ms", float(init.replace(",", "")), float(r["strategy_initial_unverified_ms"])),
            ("strategy_effective_coverage_full", float(cov_f), float(r["strategy_effective_coverage_full"])),
            ("strategy_effective_coverage_trading", float(cov_t), float(r["strategy_effective_coverage_trading"])),
        ]
        for field, md_val, csv_val in checks:
            if md_val != csv_val:
                md_vs_csv_diffs.append({
                    "table": "Gate BTC eligibility",
                    "date_utc": dt,
                    "field": field,
                    "legacy_md_value": md_val,
                    "legacy_csv_value": csv_val,
                })

    return {
        "status": "reconciled",
        "legacy_md_path": str(md_path),
        "legacy_csv_path": str(elig_path),
        "md_vs_csv_diff_count": len(md_vs_csv_diffs),
        "md_vs_csv_diffs": md_vs_csv_diffs,
    }


def _write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)


EXTERNAL_TRADE_LOSS_DISCLOSURE: dict[str, Any] = {
    "legacy_reclassification_scope": (
        "collector_and_archive_layer_only "
        "(LOCAL_LOSS, SHA-256/decompress/manifest failure, missing partition, trade dup_conflict)"
    ),
    "legacy_confirmed_missing_data_implies_zero_exchange_trade_loss": False,
    "gate_official_crosscheck": {
        "source_ref": "origin/audit/gate-official-trades-20261201:reports/gate_official_trade_crosscheck_v2_20261201.json",
        "schema": "gate_official_trade_crosscheck_v2",
        "sample_passed": 13,
        "sample_count": 13,
        "gap_windows_both_boundaries": 10,
        "windows_with_official_missing_trades": 4,
        "official_missing_trades_confirmed": 719,
        "official_missing_breakdown_eth_usdt": [256, 74, 96, 293],
    },
    "disclosure_statement": (
        "旧 28 份审计 JSON 重分类得到的 confirmed_missing_data=0 仅代表本地采集器/归档层未发生 "
        "LOCAL_LOSS、SHA-256/解压/manifest 损坏或分区缺失，绝不代表交易所成交无真实缺失；"
        "独立 Gate 官方 REST 成交核验已证实 10 个双边界 ID 跳号窗口中存在 719 笔真实成交缺失"
        "（4 个 ETH_USDT 多笔缺口：256+74+96+293 笔）。两类口径必须分开披露。"
    ),
}


def render_reconciled_markdown(source: dict[str, Any]) -> str:
    """Render Markdown summary strictly from the single-source-of-truth JSON dict (zero manual edits)."""
    totals = source["overall_totals"]
    class_counts = source["anomaly_class_counts"]
    hm_totals = source["hidden_metrics_totals"]
    conn_totals = source["connection_event_totals"]
    legacy = source["legacy_reconciliation"]
    ext_disc = source.get("external_trade_loss_disclosure") or EXTERNAL_TRADE_LOSS_DISCLOSURE
    gate_ext = ext_disc["gate_official_crosscheck"]

    lines = [
        "# 统一数据源审计修正汇总报告（2026-11-23 至 2026-11-29 UTC，v2 自动生成）",
        "",
        "> 本报告由 `audit/aggregator.py` 严格依据 `audit_v2_reconciled_summary_source.json` 自动渲染生成，禁止手动修改数值；不修改正式样本准入门禁。",
        "",
        "## 1. 基础扫描与修正概览",
        "",
        f"- 权威原始审计 JSON：`{totals['exchange_days_audited']}` / `28` 个交易所日（`{totals['partitions_scanned']}` 分区，`{totals['total_lines']:,}` 行）。",
        f"- 区间重叠去重：旧汇总中 `{totals['rows_with_overlap_eliminated']}` / `126` 个市场日存在跨频道/跨类别区间重叠重复计数，累计消除重叠时长 `{totals['total_overlap_eliminated_ms']:.4f} ms`。",
        f"- 计划轮换事件修正：重分类部署版采集器（`78f7a69a`）中 `{conn_totals['legacy_misclassified_planned_standby']}` 条 `STANDBY_DISCONNECT`（`cmd_reconnect: planned_rotation` / `planned_standby_rotation`）为计划事件；修正后总计划切换 `{conn_totals['planned_switches']}`、计划备连断开 `{conn_totals['planned_standby_disconnects']}`、非计划切换 `{conn_totals['unplanned_switches']}`、非计划备连断开 `{conn_totals['unplanned_standby_disconnects']}`。",
        f"- 旧报告 vs 旧 CSV 核对：发现 `{legacy.get('md_vs_csv_diff_count', 0)}` 处数值不一致（见下表）。",
        "",
        "## 2. 修正后五类异常分级汇总（126 个目标市场日，仅采集/归档层策略依赖频道并集）",
        "",
        "| 异常分级 (`audit_anomaly_class`) | 市场日数 |",
        "|---|---:|",
    ]
    for cls_name in (
        "confirmed_missing_data",
        "dual_conn_outage",
        "book_unreconstructable",
        "continuity_unverified_unplanned",
        "planned_rotation_or_initial_unverified",
        "clean_verified",
    ):
        lines.append(f"| `{cls_name}` | {class_counts.get(cls_name, 0)} |")

    lines.extend([
        "",
        "### 2.1 重要口径隔离披露：采集/归档层 `confirmed_missing_data=0` ≠ 交易所成交无缺失",
        "",
        f"- **旧 28 份 JSON 重分类口径范围**：仅覆盖本地采集器与归档层（`LOCAL_LOSS`、SHA-256/解压/manifest 失败、缺失分区、冲突重复成交），不包含交易所 WS 上游成交漏推检测。",
        f"- **独立 Gate 官方成交 REST 核验结果**（来源：`{gate_ext['source_ref']}`）："
        f"样本核验 `{gate_ext['sample_passed']}/{gate_ext['sample_count']}` 通过；"
        f"在 `{gate_ext['gap_windows_both_boundaries']}` 个双边界确认的 ID 跳号窗口中，已证实本地缺失 `{gate_ext['official_missing_trades_confirmed']}` 笔官方真实成交"
        f"（分布在 `{gate_ext['windows_with_official_missing_trades']}` 个 `ETH_USDT` 窗口：`{'+'.join(str(x) for x in gate_ext['official_missing_breakdown_eth_usdt'])}` 笔）。",
        f"- **禁止误读声明**：{ext_disc['disclosure_statement']}",
        "",
        "## 3. Gate BTC 逐日修正对比（严格并集去重 + 五类分离，采集/归档层）",
        "",
        "| UTC日期 | 异常分级 | 采集层漏采(ms) | 双连中断(ms) | 盘口不可重建(ms) | 非计划连续未验(ms) | 日初未验(ms) | 计划轮换(ms) | 总不可用并集(ms) | 消除重叠(ms) | 全天覆盖率 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for r in source["market_day_classifications"]:
        if r["making_exchange"] == GATE and r["symbol"] == "BTC":
            lines.append(
                f"| {r['date_utc']} | `{r['audit_anomaly_class']}` | "
                f"{r['confirmed_missing_data_ms']:.4f} | {r['dual_conn_outage_ms']:.4f} | "
                f"{r['book_unreconstructable_ms']:.4f} | {r['unplanned_continuity_unverified_ms']:.4f} | "
                f"{r['initial_state_unverified_ms']:.4f} | {r['planned_rotation_ms']:.4f} | "
                f"{r['total_unavailable_ms_union']:.4f} | {r['overlap_eliminated_ms']:.4f} | "
                f"{r['effective_coverage_full']:.8f} |"
            )

    lines.extend([
        "",
        "## 4. 底层 28 份 JSON 透出关键指标汇总（此前未完整透出项）",
        "",
        "| 指标 | 七天四所合计 |",
        "|---|---:|",
    ])
    for k in (
        "bbo_seq_regressions",
        "bbo_crossed",
        "bbo_invalid_px_qty",
        "l2_chain_breaks",
        "l2_missing_anchor",
        "l2_crossed",
        "l2_non_decimal_size_count",
        "trade_valid_count",
        "trade_rpi_count",
        "trade_bt_count",
        "trade_internal_count",
        "trade_invalid_count",
        "trade_dup_handover",
        "trade_dup_same_conn",
        "trade_dup_other_conn_late",
        "trade_dup_conflict",
    ):
        lines.append(f"| `{k}` | {hm_totals.get(k, 0)} |")

    if legacy.get("md_vs_csv_diffs"):
        lines.extend([
            "",
            "## 5. 旧版 Markdown 报告 vs CSV 数值差异清查记录",
            "",
            "| 表 | UTC日期 | 字段 | 旧 MD 数值 | 旧 CSV 数值 |",
            "|---|---|---|---:|---:|",
        ])
        for d in legacy["md_vs_csv_diffs"]:
            lines.append(
                f"| {d['table']} | {d['date_utc']} | `{d['field']}` | {d['legacy_md_value']} | {d['legacy_csv_value']} |"
            )

    return "\n".join(lines) + "\n"


def generate_unified_reconciled_summary(
    *,
    raw_audit_dir: Path,
    out_dir: Path,
    legacy_report_dir: Path | None = None,
) -> dict[str, Any]:
    """Generate single-source-of-truth JSON + CSVs + auto-rendered Markdown from 28 raw audit JSONs."""
    audits: dict[tuple[str, str], dict[str, Any]] = {}
    for p in sorted(Path(raw_audit_dir).glob("audit_*.json")):
        doc = json.loads(p.read_text(encoding="utf-8"))
        audits[(str(doc["date_utc"]), str(doc["exchange"]))] = doc

    market_day_rows: list[dict[str, Any]] = []
    for dt in DATES_7D:
        bin_a = audits.get((dt, BINANCE))
        if not bin_a:
            continue
        for mak in MAKING_EXCHANGES:
            mak_a = audits.get((dt, mak))
            if not mak_a:
                continue
            for sym in ALL_SYMBOLS:
                market_day_rows.append(
                    classify_market_day_anomalies(
                        date_utc=dt, maker_ex=mak, symbol=sym, bin_audit=bin_a, mak_audit=mak_a
                    )
                )

    hidden_rows = extract_hidden_metrics_rows(audits)
    conn_totals: Counter[str] = Counter()
    for doc in audits.values():
        c = classify_exchange_day_connection_events(doc)
        for k, v in c.items():
            conn_totals[k] += int(v)

    hm_totals: Counter[str] = Counter()
    for r in hidden_rows:
        for k in (
            "bbo_seq_regressions", "bbo_crossed", "bbo_invalid_px_qty",
            "l2_chain_breaks", "l2_missing_anchor", "l2_crossed",
            "l2_non_decimal_size_count", "trade_valid_count", "trade_rpi_count",
            "trade_bt_count", "trade_internal_count", "trade_invalid_count",
            "trade_dup_handover", "trade_dup_same_conn", "trade_dup_other_conn_late",
            "trade_dup_conflict",
        ):
            hm_totals[k] += int(r[k])

    legacy_rec = (
        reconcile_legacy_md_vs_csv(legacy_report_dir)
        if legacy_report_dir is not None
        else {"status": "skipped", "md_vs_csv_diff_count": 0, "md_vs_csv_diffs": []}
    )

    source: dict[str, Any] = {
        "schema": "tokyo_l2_audit_v2_reconciled_summary_v2",
        "overall_totals": {
            "exchange_days_audited": len(audits),
            "partitions_scanned": sum(int(d["archive_integrity"]["partitions_scanned"]) for d in audits.values()),
            "total_lines": sum(int(d["archive_integrity"]["total_lines"]) for d in audits.values()),
            "rows_with_overlap_eliminated": sum(
                1 for r in market_day_rows if r["overlap_eliminated_ms"] > 0.0
            ),
            "total_overlap_eliminated_ms": round(
                sum(r["overlap_eliminated_ms"] for r in market_day_rows), 4
            ),
        },
        "anomaly_class_counts": dict(sorted(Counter(r["audit_anomaly_class"] for r in market_day_rows).items())),
        "external_trade_loss_disclosure": EXTERNAL_TRADE_LOSS_DISCLOSURE,
        "connection_event_totals": dict(sorted(conn_totals.items())),
        "hidden_metrics_totals": dict(sorted(hm_totals.items())),
        "legacy_reconciliation": legacy_rec,
        "market_day_classifications": market_day_rows,
        "hidden_metrics_rows": hidden_rows,
    }

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "audit_v2_reconciled_summary_source.json").write_text(
        json.dumps(source, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    _write_csv(out_dir / "audit_v2_anomaly_classification.csv", market_day_rows)
    _write_csv(out_dir / "audit_v2_hidden_metrics.csv", hidden_rows)
    md_text = render_reconciled_markdown(source)
    (out_dir / "audit_v2_reconciled_summary.md").write_text(md_text, encoding="utf-8")
    return source


def verify_markdown_csv_consistency(out_dir: Path) -> list[str]:
    """Parse auto-rendered Markdown tables and verify 100% numeric equality against CSVs & JSON source."""
    out_dir = Path(out_dir)
    source = json.loads((out_dir / "audit_v2_reconciled_summary_source.json").read_text(encoding="utf-8"))
    md = (out_dir / "audit_v2_reconciled_summary.md").read_text(encoding="utf-8")
    with (out_dir / "audit_v2_anomaly_classification.csv").open(encoding="utf-8") as fh:
        cls_csv = list(csv.DictReader(fh))
    with (out_dir / "audit_v2_hidden_metrics.csv").open(encoding="utf-8") as fh:
        hm_csv = list(csv.DictReader(fh))

    errors: list[str] = []

    # 1. Verify anomaly class table in MD matches CSV counts
    csv_cls_counts = Counter(r["audit_anomaly_class"] for r in cls_csv)
    for m in re.finditer(r"^\|\s*`([a-z_]+)`\s*\|\s*(\d+)\s*\|$", md, flags=re.MULTILINE):
        key, val = m.group(1), int(m.group(2))
        if key in (
            "confirmed_missing_data", "dual_conn_outage", "book_unreconstructable",
            "continuity_unverified_unplanned", "planned_rotation_or_initial_unverified", "clean_verified",
        ):
            if val != csv_cls_counts.get(key, 0):
                errors.append(f"class_count_mismatch:{key}:md={val}:csv={csv_cls_counts.get(key, 0)}")
        elif key in source["hidden_metrics_totals"]:
            csv_sum = sum(int(r[key]) for r in hm_csv)
            if val != csv_sum:
                errors.append(f"hidden_metric_mismatch:{key}:md={val}:csv={csv_sum}")

    # 2. Verify separate Gate official trade-loss disclosure is present and matches JSON source
    ext = source.get("external_trade_loss_disclosure") or {}
    gate_ext = ext.get("gate_official_crosscheck") or {}
    exp_missing = gate_ext.get("official_missing_trades_confirmed")
    if exp_missing is None or f"`{exp_missing}` 笔官方真实成交" not in md:
        errors.append(f"external_gate_trade_loss_disclosure_missing_in_md:expected={exp_missing}")
    if ext.get("legacy_confirmed_missing_data_implies_zero_exchange_trade_loss") is not False:
        errors.append("external_disclosure_flag_must_be_false")

    # 3. Verify Gate BTC table in MD matches CSV row-for-row
    gate_btc_csv = {
        r["date_utc"]: r
        for r in cls_csv
        if r["making_exchange"] == GATE and r["symbol"] == "BTC"
    }
    row_re = re.compile(
        r"^\|\s*(2026-11-\d\d)\s*\|\s*`([^`]+)`\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|"
        r"\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|\s*([\d.]+)\s*\|$"
    )
    matched_dates = 0
    for ln in md.splitlines():
        m = row_re.match(ln)
        if not m:
            continue
        matched_dates += 1
        dt, cls_n, c_ms, d_ms, b_ms, u_ms, i_ms, p_ms, tot_ms, ov_ms, cov_f = m.groups()
        r = gate_btc_csv.get(dt)
        if not r:
            errors.append(f"gate_btc_missing_date_in_csv:{dt}")
            continue
        if cls_n != r["audit_anomaly_class"]:
            errors.append(f"gate_btc_class_mismatch:{dt}:{cls_n}!={r['audit_anomaly_class']}")
        for label, mv, cv in (
            ("confirmed_missing_data_ms", float(c_ms), float(r["confirmed_missing_data_ms"])),
            ("dual_conn_outage_ms", float(d_ms), float(r["dual_conn_outage_ms"])),
            ("book_unreconstructable_ms", float(b_ms), float(r["book_unreconstructable_ms"])),
            ("unplanned_continuity_unverified_ms", float(u_ms), float(r["unplanned_continuity_unverified_ms"])),
            ("initial_state_unverified_ms", float(i_ms), float(r["initial_state_unverified_ms"])),
            ("planned_rotation_ms", float(p_ms), float(r["planned_rotation_ms"])),
            ("total_unavailable_ms_union", float(tot_ms), float(r["total_unavailable_ms_union"])),
            ("overlap_eliminated_ms", float(ov_ms), float(r["overlap_eliminated_ms"])),
            ("effective_coverage_full", float(cov_f), float(r["effective_coverage_full"])),
        ):
            if abs(mv - cv) > 1e-7:
                errors.append(f"gate_btc_value_mismatch:{dt}:{label}:md={mv}:csv={cv}")
    if matched_dates != len(gate_btc_csv):
        errors.append(f"gate_btc_row_count_mismatch:md={matched_dates}:csv={len(gate_btc_csv)}")

    return errors
