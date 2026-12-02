#!/usr/bin/env python3
"""Independent sample eligibility and strategy-channel anomaly isolation rules (v2).

Replaces the legacy four-exchange coupled rejection logic with independent per
`(date_utc, making_exchange, symbol, actual_strategy_channels)` admission backed by
the frozen 7-day unified incremental audit (`audit/reports/unified_7day_final/`).

Key invariants:
  - Priority experimental group: `binance_futures` (signal, `@bookTicker` ONLY) ->
    `bybit_linear` (maker, `orderbook.1` + `orderbook.50` + `publicTrade`), 6 symbols.
  - Strict holdout red line: `2026-11-30` and later dates are hard-blocked unless
    explicitly authorized under a pre-locked Stage 5C holdout run.
  - Channel-scoped anomaly isolation: ONLY anomalies affecting actual strategy-dependent
    channels trigger isolation intervals (e.g. Binance `depth@100ms` unavailability NEVER
    pauses a strategy that only reads Binance `@bookTicker`).
  - Never deletes anomaly-window market data or splices the timeline; isolation executes
    inside `core_glft_engine.py` using realistic order latency without fake state resets.
"""
from __future__ import annotations

import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
from typing import Any

NS = 1_000_000_000
HOLDOUT_ISOLATED_MIN_DATE = "2026-11-30"

SIGNAL_EXCHANGE = "binance_futures"
PRIORITY_MAKER_EXCHANGE = "bybit_linear"
DEFERRED_MAKER_EXCHANGES = frozenset({"bitget_v3", "gate_futures"})
ALL_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")
PRIORITY_TIER1_DATES = (
    "2026-11-23",
    "2026-11-24",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
)
CROSS_DAY_STITCH_PENDING_DATE = "2026-11-25"

# Verified directly from scripts/core_glft_engine.py, scripts/cross_exchange_signal.py,
# scripts/tokyo_l2_research_stages.py, and scripts/tokyo_l2_bt_stream_convert.py.
ACTUAL_STRATEGY_CHANNEL_DEPS: dict[str, dict[str, Any]] = {
    "binance_futures": {
        "role": "signal",
        "required_channels": ("bookTicker",),
        "channel_aliases": frozenset({"bookTicker", "book_ticker", "@bookTicker", "bbo"}),
        "ignored_channels": frozenset({"depth@100ms", "depth", "aggTrade", "trade", "l2"}),
        "consumer_modules": (
            "scripts/cross_exchange_signal.py::exact_moments_5s",
            "scripts/core_glft_engine.py::run_core_glft (binance_visible_ns, binance_mid)",
            "scripts/tokyo_l2_bt_stream_convert.py::MultiSymbolBinanceBBOExtractor",
        ),
    },
    "bybit_linear": {
        "role": "maker",
        "required_channels": ("orderbook.1", "orderbook.50", "publicTrade"),
        "channel_aliases": frozenset({"orderbook.1", "orderbook.50", "publicTrade", "bbo", "l2", "trade"}),
        "ignored_channels": frozenset(),
        "consumer_modules": (
            "scripts/tokyo_l2_bt_stream_convert.py::StreamConverter (follower_l2_hbt + follower_l1_bbo)",
            "scripts/tokyo_l2_research_stages.py::run_models_on_arrays (HBT L2/Trade + L1 unlock/markout/basis)",
            "scripts/core_glft_engine.py::run_core_glft (ROIVectorMarketDepthBacktest + last_trades + L1 sync)",
        ),
    },
    "bitget_v3": {
        "role": "maker",
        "required_channels": ("books1", "books50", "publicTrade"),
        "channel_aliases": frozenset({"books1", "books50", "publicTrade", "bbo", "l2", "trade"}),
        "ignored_channels": frozenset(),
        "consumer_modules": ("deferred_pending_rpi_filter_policy",),
    },
    "gate_futures": {
        "role": "maker",
        "required_channels": ("futures.book_ticker", "futures.obu", "futures.trades"),
        "channel_aliases": frozenset({"futures.book_ticker", "futures.obu", "futures.trades", "bbo", "l2", "trade"}),
        "ignored_channels": frozenset(),
        "consumer_modules": ("deferred_pending_backlog_and_gap_tiering_policy",),
    },
}

DEFAULT_UNPLANNED_RECOVERY_NS = 1_000_000_000  # 1,000 ms after unplanned outage / unrebuildable depth recovery
DEFAULT_PLANNED_RECOVERY_NS = 500_000_000      # 500 ms after planned rotation depth clear recovery


def assert_not_holdout_date(date_utc: str, *, stage5c_authorized: bool = False) -> None:
    """Hard-block 2026-11-30 and later dates outside pre-locked Stage 5C holdout execution."""
    d = str(date_utc or "").strip()
    if d >= HOLDOUT_ISOLATED_MIN_DATE and not stage5c_authorized:
        raise ValueError(
            f"Holdout red line violated: date {d!r} >= {HOLDOUT_ISOLATED_MIN_DATE!r} is strictly isolated "
            f"and forbidden from reading, conversion, or backtesting."
        )


def is_strategy_dependent_channel(exchange: str, channel: str | None) -> bool:
    """Return True iff `(exchange, channel)` is actually consumed by the backtest engine."""
    spec = ACTUAL_STRATEGY_CHANNEL_DEPS.get(str(exchange or ""))
    if spec is None:
        return False
    ch = str(channel or "").strip()
    if not ch:
        return False
    if ch in spec["ignored_channels"]:
        return False
    if ch in spec["channel_aliases"]:
        return True
    # Exchange-level dual_conn_gap (`ALL`) affects every WS endpoint including bookTicker / maker channels
    if ch.upper() == "ALL":
        return True
    return False


def _norm_sym(raw: str | None) -> str:
    s = str(raw or "").strip().upper()
    if s in ("", "ALL"):
        return "ALL"
    if s.endswith("_USDT"):
        return s[:-5]
    if s.endswith("USDT") and len(s) > 4:
        return s[:-4]
    return s


def build_strategy_isolation_intervals(
    *,
    signal_exchange: str,
    making_exchange: str,
    base_symbol: str,
    day_start_ns: int,
    day_end_ns: int,
    stream_report: dict[str, Any] | None = None,
    protocol_intervals: list[dict[str, Any]] | None = None,
    audit_gap_rows: list[dict[str, Any]] | None = None,
    date_utc: str | None = None,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
    include_planned_depth_clears: bool = True,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
    """Build merged, disjoint isolation windows `[start_ns, end_ns]` strictly on strategy-dependent channels.

    Rules:
      - Unrelated channels (e.g. Binance `depth@100ms`, Binance `aggTrade`) are strictly ignored.
      - Unrelated exchanges are strictly ignored.
      - Never deletes market data; returns explicit `(start_ns, end_ns)` windows + provenance records.
      - `initial_state_unverified` at 00:00Z (~420ms pre-snapshot) is NOT treated as an active-trading outage
        if it finishes during the 600s warmup period (before `day_start_ns + 600s`).
    """
    base = _norm_sym(base_symbol)
    raw_windows: list[tuple[int, int, str, str, bool]] = []
    # tuple = (start_ns, end_ns_with_recovery, source_tag, channel_tag, is_planned)

    def _add(s_ns: int, e_ns: int, tag: str, ch_tag: str, planned: bool) -> None:
        s_clamped = max(int(day_start_ns), int(s_ns))
        e_base = max(s_clamped, int(e_ns))
        rec_ns = int(planned_recovery_ns if planned else unplanned_recovery_ns)
        e_clamped = min(int(day_end_ns), e_base + max(0, rec_ns))
        if e_clamped <= s_clamped:
            e_clamped = min(int(day_end_ns), s_clamped + 1)
        if s_clamped < int(day_end_ns):
            raw_windows.append((s_clamped, e_clamped, tag, ch_tag, planned))

    # 1. Stream converter gaps & maker depth-unavailable / unrebuildable intervals
    if stream_report:
        for ex_key, gap_list in (stream_report.get("gaps") or {}).items():
            ex_name = str(ex_key).split("|", 1)[0]
            if ex_name not in (signal_exchange, making_exchange):
                continue
            for g in gap_list or ():
                s = g.get("start_wall_ns")
                e = g.get("end_wall_ns")
                s_ns = int(s) if s is not None else int(day_start_ns)
                e_ns = int(e) if e is not None else int(day_end_ns)
                ch = "bookTicker" if ex_name == signal_exchange else "ALL"
                _add(s_ns, e_ns, f"stream_gap:{ex_name}:{g.get('reason', '')}", f"{ex_name}:{ch}", False)

        for iv in stream_report.get("depth_unavailable_intervals") or ():
            planned = bool(iv.get("planned", False))
            if planned and not include_planned_depth_clears:
                continue
            s_ns = int(iv.get("start_wall_ns") or day_start_ns)
            e_raw = iv.get("end_wall_ns")
            e_ns = int(e_raw) if (e_raw is not None and int(e_raw) >= s_ns) else int(day_end_ns)
            _add(
                s_ns,
                e_ns,
                f"stream_depth_unavailable:{making_exchange}:{iv.get('reason', '')}",
                f"{making_exchange}:l2",
                planned,
            )

        for iv in stream_report.get("unrebuildable_depth_intervals") or ():
            s_ns = int(iv.get("start_wall_ns") or day_start_ns)
            e_raw = iv.get("end_wall_ns")
            e_ns = int(e_raw) if (e_raw is not None and int(e_raw) >= s_ns) else s_ns
            _add(
                s_ns,
                e_ns,
                f"stream_unrebuildable:{making_exchange}:{iv.get('reason', '')}",
                f"{making_exchange}:l2",
                False,
            )

    # 2. Protocol QA intervals (strictly filtered by strategy-dependent channels)
    for iv in protocol_intervals or ():
        ex = str(iv.get("exchange") or "")
        ch = str(iv.get("channel") or "")
        if ex not in (signal_exchange, making_exchange):
            continue
        if not is_strategy_dependent_channel(ex, ch):
            continue
        reason = str(iv.get("reason") or "")
        qa_status = str(iv.get("qa_status") or iv.get("status") or "")
        # Only isolate real outages/unrebuildable/crossed/depth clears, not normal ~0ms planned metadata ticks
        planned = "planned" in reason.lower()
        if planned and not include_planned_depth_clears:
            continue
        if qa_status == "verified_usable":
            continue
        s_ns = int(iv["start_wall_ns"])
        e_ns = int(iv["end_wall_ns"]) if iv.get("end_wall_ns") is not None else s_ns
        # Skip sub-millisecond planned rotation metadata on BBO/trade unless it's a maker L2 depth clear
        if planned and ch not in ("orderbook.50", "futures.obu", "books50", "l2"):
            continue
        _add(s_ns, e_ns, f"protocol:{ex}:{ch}:{reason}", f"{ex}:{ch}", planned)

    # 3. Frozen 7-day audit connection_gap_intervals.csv rows (strictly channel-scoped!)
    for row in audit_gap_rows or ():
        if date_utc and str(row.get("date_utc") or "") != date_utc:
            continue
        ex = str(row.get("exchange") or "")
        if ex not in (signal_exchange, making_exchange):
            continue
        sym = _norm_sym(row.get("symbol"))
        if sym not in ("ALL", base):
            continue
        ch = str(row.get("channel") or "")
        if not is_strategy_dependent_channel(ex, ch):
            continue
        cat = str(row.get("category") or "")
        if cat not in (
            "dual_conn_gap",
            "depth_unavailable_unplanned",
            "depth_unavailable_planned",
            "book_unreconstructable",
            "crossed_book",
            "local_loss",
        ):
            continue
        planned = (cat == "depth_unavailable_planned") or (str(row.get("planned") or "").lower() == "true")
        if planned and not include_planned_depth_clears:
            continue
        s_raw = row.get("start_wall_ns")
        e_raw = row.get("end_wall_ns")
        if not s_raw:
            continue
        s_ns = int(float(s_raw))
        e_ns = int(float(e_raw)) if e_raw not in (None, "") else s_ns
        _add(s_ns, e_ns, f"audit:{ex}:{ch}:{cat}:{row.get('reason', '')}", f"{ex}:{ch}", planned)

    raw_windows.sort(key=lambda x: (x[0], x[1]))
    merged_records: list[dict[str, Any]] = []
    for s, e, tag, ch_tag, planned in raw_windows:
        if merged_records and s <= merged_records[-1]["end_ns"] + 5_000_000:
            rec = merged_records[-1]
            rec["end_ns"] = max(rec["end_ns"], e)
            rec["duration_ms"] = round((rec["end_ns"] - rec["start_ns"]) / 1e6, 3)
            if tag not in rec["sources"]:
                rec["sources"].append(tag)
            if ch_tag not in rec["channels"]:
                rec["channels"].append(ch_tag)
            rec["any_unplanned"] = bool(rec["any_unplanned"] or (not planned))
        else:
            merged_records.append({
                "index": len(merged_records),
                "start_ns": s,
                "end_ns": e,
                "duration_ms": round((e - s) / 1e6, 3),
                "channels": [ch_tag],
                "sources": [tag],
                "any_unplanned": not planned,
            })

    merged_tuples = [(m["start_ns"], m["end_ns"]) for m in merged_records]
    return merged_tuples, merged_records


def evaluate_independent_eligibility(
    audit_summary: dict[str, Any],
    *,
    gap_rows: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Evaluate all 126 audited market-days under the revised independent v2 admission rules."""
    if not audit_summary.get("complete_28_exchange_days_2688_partitions"):
        raise ValueError("Refusing to evaluate eligibility from an incomplete 7-day audit summary")

    ex_day_map: dict[tuple[str, str], dict[str, Any]] = {
        (str(r["exchange"]), str(r["date_utc"])): r
        for r in (audit_summary.get("exchange_day_summary") or ())
    }
    matrix_rows = list(audit_summary.get("market_day_quality_matrix") or ())
    if len(matrix_rows) != 126:
        raise ValueError(f"Expected 126 market-day rows in unified_7day_audit_summary.json, got {len(matrix_rows)}")

    decisions: list[dict[str, Any]] = []
    for row in matrix_rows:
        dt = str(row["date_utc"])
        assert_not_holdout_date(dt, stage5c_authorized=False)
        mak = str(row["making_exchange"])
        sym = str(row["symbol"])
        bin_day = ex_day_map[(SIGNAL_EXCHANGE, dt)]
        mak_day = ex_day_map[(mak, dt)]

        # Independent archive & core-book checks strictly on (signal_exchange, making_exchange)
        integrity_issues: list[str] = []
        for label, drow in (("signal", bin_day), ("maker", mak_day)):
            if not drow.get("complete_96_windows"):
                integrity_issues.append(f"{label}_incomplete_96_windows")
            for k in ("sha256_failures", "decompress_failures", "manifest_mismatches", "json_parse_errors"):
                if int(drow.get(k) or 0) > 0:
                    integrity_issues.append(f"{label}_{k}:{drow[k]}")
        if int(mak_day.get("l2_chain_breaks") or 0) > 0:
            integrity_issues.append(f"maker_l2_chain_breaks:{mak_day['l2_chain_breaks']}")
        if int(mak_day.get("l2_exceeds_subscribed_depth") or 0) > 0:
            integrity_issues.append(f"maker_depth_overflow:{mak_day['l2_exceeds_subscribed_depth']}")
        if int(mak_day.get("exact_same_seq_snap_mismatch") or 0) > 0:
            integrity_issues.append(f"maker_exact_seq_snap_mismatch:{mak_day['exact_same_seq_snap_mismatch']}")
        if row.get("cross_ex_unit_scale_ok") is False:
            integrity_issues.append("cross_ex_unit_scale_fail")

        # Count channel-scoped isolation intervals from gap_rows (if provided)
        from datetime import datetime, timezone
        ds_s = int(datetime.strptime(dt, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp())
        ds_ns = ds_s * NS
        de_ns = ds_ns + 86_400 * NS
        iso_tuples, iso_recs = build_strategy_isolation_intervals(
            signal_exchange=SIGNAL_EXCHANGE,
            making_exchange=mak,
            base_symbol=sym,
            day_start_ns=ds_ns,
            day_end_ns=de_ns,
            audit_gap_rows=gap_rows,
            date_utc=dt,
        )
        unplanned_iso = [m for m in iso_recs if m["any_unplanned"]]
        planned_iso = [m for m in iso_recs if not m["any_unplanned"]]

        init_unv_ms = float(row.get("legacy_initial_unverified_ms") or 0.0)
        has_long_init_unv = init_unv_ms >= 60_000.0

        if integrity_issues:
            elig_status = "rejected_integrity_failure"
            batch_eligible = False
            reason = ";".join(integrity_issues)
        elif mak in DEFERRED_MAKER_EXCHANGES:
            elig_status = "deferred_venue_pending_policy"
            batch_eligible = False
            reason = (
                "Bitget deferred until RPI filter rule is finalized"
                if mak == "bitget_v3"
                else "Gate deferred until WS trade push backlog & ID-gap tiering rule is finalized"
            )
        elif mak == PRIORITY_MAKER_EXCHANGE:
            if dt == CROSS_DAY_STITCH_PENDING_DATE and has_long_init_unv:
                elig_status = "pending_cross_day_stitch_1124_1125"
                batch_eligible = False  # Activated in 7-day batch conversion after 11-24->11-25 continuity check
                reason = (
                    "Not excluded; deferred to post-Day-1 batch conversion for 11-24->11-25 L2 cross-day "
                    "continuity verification (fallback: 12:00-24:00Z half-day if broken at 00:00Z)"
                )
            elif dt in PRIORITY_TIER1_DATES and not has_long_init_unv:
                elig_status = "tier1_formal_eligible"
                batch_eligible = True
                reason = (
                    "Independent strategy-channel gate passed (Binance @bookTicker + Bybit orderbook.1/50/publicTrade); "
                    f"channel-scoped isolation windows: unplanned={len(unplanned_iso)}, planned={len(planned_iso)}"
                )
            else:
                elig_status = "review_required"
                batch_eligible = False
                reason = f"Unexpected Bybit state: date={dt}, init_unv_ms={init_unv_ms}"
        else:
            elig_status = "unsupported_exchange"
            batch_eligible = False
            reason = f"Unsupported making exchange {mak}"

        decisions.append({
            "date_utc": dt,
            "signal_exchange": SIGNAL_EXCHANGE,
            "making_exchange": mak,
            "symbol": sym,
            "signal_required_channels": ",".join(ACTUAL_STRATEGY_CHANNEL_DEPS[SIGNAL_EXCHANGE]["required_channels"]),
            "maker_required_channels": ",".join(ACTUAL_STRATEGY_CHANNEL_DEPS[mak]["required_channels"]),
            "eligibility_status": elig_status,
            "tier1_priority_eligible": batch_eligible,
            "independent_integrity_passed": len(integrity_issues) == 0,
            "legacy_4ex_coupled_ignored": True,
            "unplanned_isolation_windows": len(unplanned_iso),
            "planned_isolation_windows": len(planned_iso),
            "total_isolation_window_ms": round(sum(m["duration_ms"] for m in iso_recs), 3),
            "initial_unverified_ms": round(init_unv_ms, 2),
            "trade_p99_lat_ms": row.get("trade_p99_lat_ms"),
            "bbo_l2_sustained_div_gt_1s": row.get("bbo_l2_sustained_div_gt_1s"),
            "cross_ex_unit_scale_ok": row.get("cross_ex_unit_scale_ok"),
            "reason": reason,
        })

    counts = dict(sorted(Counter(d["eligibility_status"] for d in decisions).items()))
    bybit_counts = dict(sorted(Counter(
        d["eligibility_status"] for d in decisions if d["making_exchange"] == PRIORITY_MAKER_EXCHANGE
    ).items()))
    body = {
        "schema": "tokyo_l2_independent_eligibility_v2",
        "holdout_isolated_min_date": HOLDOUT_ISOLATED_MIN_DATE,
        "priority_pair": f"{SIGNAL_EXCHANGE} -> {PRIORITY_MAKER_EXCHANGE}",
        "actual_strategy_channel_dependencies": {
            ex: {
                "role": v["role"],
                "required_channels": list(v["required_channels"]),
                "ignored_channels": sorted(v["ignored_channels"]),
                "consumer_modules": list(v["consumer_modules"]),
            }
            for ex, v in ACTUAL_STRATEGY_CHANNEL_DEPS.items()
        },
        "isolation_policy": {
            "channel_scoped_only": True,
            "timeline_deletion_or_splicing_forbidden": True,
            "instant_cancel_assumed": False,
            "post_recovery_state_reset_forbidden": True,
            "unplanned_recovery_window_ms": DEFAULT_UNPLANNED_RECOVERY_NS / 1e6,
            "planned_depth_clear_recovery_window_ms": DEFAULT_PLANNED_RECOVERY_NS / 1e6,
        },
        "overall_status_counts": counts,
        "bybit_priority_status_counts": bybit_counts,
        "total_market_days_evaluated": len(decisions),
        "decisions": decisions,
    }
    body["eligibility_rules_sha256"] = hashlib.sha256(
        json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()
    return body


def write_eligibility_artifacts(
    audit_summary_path: Path,
    gap_csv_path: Path | None,
    out_dir: Path,
) -> dict[str, Any]:
    audit_summary = json.loads(Path(audit_summary_path).read_text(encoding="utf-8"))
    gap_rows: list[dict[str, Any]] = []
    if gap_csv_path is not None and Path(gap_csv_path).is_file():
        with Path(gap_csv_path).open("r", encoding="utf-8", newline="") as fh:
            gap_rows = list(csv.DictReader(fh))
    res = evaluate_independent_eligibility(audit_summary, gap_rows=gap_rows)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "independent_eligibility_v2.json").write_text(
        json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    rows = res["decisions"]
    with (out_dir / "independent_eligibility_v2.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        w.writeheader()
        w.writerows(rows)
    bybit_rows = [r for r in rows if r["making_exchange"] == PRIORITY_MAKER_EXCHANGE]
    with (out_dir / "bybit_priority_eligibility_v2.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(bybit_rows[0].keys()))
        w.writeheader()
        w.writerows(bybit_rows)
    return res


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--audit-summary",
        type=Path,
        default=Path("audit/reports/unified_7day_final/unified_7day_audit_summary.json"),
    )
    ap.add_argument(
        "--gap-csv",
        type=Path,
        default=Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"),
    )
    ap.add_argument("--out-dir", type=Path, default=Path("reports/eligibility_v2"))
    args = ap.parse_args(argv)
    res = write_eligibility_artifacts(args.audit_summary, args.gap_csv, args.out_dir)
    print(
        "ELIGIBILITY_V2_DONE",
        json.dumps({
            "overall": res["overall_status_counts"],
            "bybit": res["bybit_priority_status_counts"],
            "sha256": res["eligibility_rules_sha256"][:16],
        }, ensure_ascii=False),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
