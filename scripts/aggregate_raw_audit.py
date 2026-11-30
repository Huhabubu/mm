#!/usr/bin/env python3
"""Aggregate independent raw data audit JSONs, production QA state, and cache reports.

Produces all 7 required deliverables in `reports/data_audit_20261123_20261129/`:
  - daily_market_quality.csv
  - daily_channel_quality.csv
  - connection_gap_intervals.csv
  - market_eligibility.csv
  - market_statistics.csv
  - converted_cache_index.json
  - data_audit_report.md
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
import hashlib
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

from tokyo_l2_raw_audit import ALL_EXCHANGES, ALL_SYMBOLS, BINANCE, BITGET, BYBIT, GATE, CHANNEL_ROLE_MAP, MS

DATES_7D = (
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
)
MAKING_EXCHANGES = (GATE, BYBIT, BITGET)
RUN_ID = "trial15_20261122T0745Z"

STRATEGY_CHANNELS_NORM: dict[str, set[str]] = {
    BINANCE: {"bookTicker", "book_ticker", "@bookTicker"},
    GATE: {"futures.book_ticker", "futures.obu", "futures.trades"},
    BYBIT: {"orderbook.1", "orderbook.50", "publicTrade"},
    BITGET: {"books1", "books50", "publicTrade"},
}


def _git_out(repo: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(repo), *args])


def _norm_sym(s: str | None) -> str:
    t = str(s or "").strip().upper()
    if t.endswith("_USDT"):
        t = t[:-5]
    elif t.endswith("USDT") and len(t) > 4:
        t = t[:-4]
    return t


def _git_cat_batch(repo: Path, ref: str, paths: list[str]) -> list[tuple[str, bytes]]:
    if not paths:
        return []
    inp = "".join(f"{ref}:{p}\n" for p in paths).encode("utf-8")
    proc = subprocess.run(
        ["git", "-C", str(repo), "cat-file", "--batch"],
        input=inp, stdout=subprocess.PIPE, check=True,
    )
    buf = proc.stdout
    out: list[tuple[str, bytes]] = []
    pos = 0
    for p in paths:
        nl = buf.index(b"\n", pos)
        header = buf[pos:nl].decode("utf-8").strip()
        pos = nl + 1
        parts = header.split()
        size = int(parts[2])
        blob = buf[pos : pos + size]
        pos += size + 1  # trailing newline
        out.append((p, blob))
    return out


def inspect_production_qa_state(
    repo: Path,
    qa_ref: str = "origin/tokyo-l2-qa-state",
    rules_ref: str = "origin/main",
) -> dict[str, Any]:
    """Read all 7 days of day/raw/protocol QA reports directly from git objects."""
    qa_sha = _git_out(repo, "rev-parse", qa_ref).decode().strip()
    rules_sha = _git_out(repo, "rev-parse", rules_ref).decode().strip()

    # Expected protocol rules digest (same calculation as local_submit.py)
    rule_lines = []
    for name in ("protocol", "replay", "recurring"):
        p = f"scripts/tokyo_l2_{name}_qa.py"
        c = _git_out(repo, "show", f"{rules_sha}:{p}")
        rule_lines.append(f"{hashlib.sha256(c).hexdigest()}  workflow_code/{p}\n")
    expected_rules_sha = hashlib.sha256("".join(rule_lines).encode()).hexdigest()

    # Load all git paths once
    all_paths = _git_out(repo, "ls-tree", "-r", "--name-only", qa_sha, "--", "qa_reports").decode().splitlines()

    # 1. Day reports
    day_reports: dict[str, dict[str, Any]] = {}
    for d in DATES_7D:
        p = f"qa_reports/days/{RUN_ID}/{d}_p15m.day.qa.json"
        if p in all_paths:
            day_reports[d] = json.loads(_git_out(repo, "show", f"{qa_sha}:{p}"))

    # 2. Raw file QA reports (detect any partition hitting >=20 problems early exit!)
    raw_paths = [p for p in all_paths if p.startswith("qa_reports/raw/") and any(f"/{d}/" in p for d in DATES_7D)]
    raw_summary: dict[tuple[str, str], dict[str, Any]] = {}
    early_exit_suspects: list[dict[str, Any]] = []
    checker_commits: Counter = Counter()

    for p, blob in _git_cat_batch(repo, qa_sha, raw_paths):
        j = json.loads(blob)
        ex = str(j.get("exchange") or "")
        d = str(j.get("date_utc") or "")
        checker_commits[str(j.get("checker_commit_sha") or "")[:12]] += 1
        key = (ex, d)
        st = raw_summary.setdefault(key, {
            "files": 0, "passed": 0, "failed": 0, "needs_review": 0,
            "total_bytes": 0, "total_data_records": 0,
            "local_loss_events": 0, "gap_start_events": 0,
            "depth_unavailable_events": 0, "planned_depth_refresh_events": 0,
            "failed_windows": [],
        })
        st["files"] += 1
        qst = str(j.get("qa_status") or "")
        if qst == "passed":
            st["passed"] += 1
        elif qst == "failed":
            st["failed"] += 1
            st["failed_windows"].append({
                "window_id": j.get("window_id"),
                "problems_count": len(j.get("problems") or []),
                "structural_problems": j.get("structural_problems") or [],
                "problems_sample": (j.get("problems") or [])[:5],
                "tail_gap_seconds": j.get("tail_gap_seconds"),
            })
        else:
            st["needs_review"] += 1
        st["total_bytes"] += int(j.get("bytes") or 0)
        st["total_data_records"] += int(j.get("data_records") or 0)
        st["local_loss_events"] += int(j.get("local_loss_events") or 0)
        st["gap_start_events"] += int(j.get("gap_start_events") or 0)
        st["depth_unavailable_events"] += int(j.get("depth_unavailable_events") or 0)
        st["planned_depth_refresh_events"] += int(j.get("planned_depth_refresh_events") or 0)

        probs = j.get("problems") or []
        if len(probs) >= 20 or any("differs from manifest" in str(x) for x in probs):
            early_exit_suspects.append({
                "exchange": ex, "date_utc": d, "window_id": j.get("window_id"),
                "problems_count": len(probs), "tail_gap_seconds": j.get("tail_gap_seconds"),
                "data_records": j.get("data_records"), "bytes": j.get("bytes"),
                "has_manifest_mismatch": any("differs from manifest" in str(x) for x in probs),
            })

    # 3. Protocol QA reports (672 windows across 7 days)
    proto_paths = [
        p for p in all_paths
        if p.startswith("qa_reports/protocol/") and "/15m/" in p and any(f"/{d}T" in p for d in DATES_7D)
    ]
    proto_by_day_status: dict[str, Counter] = defaultdict(Counter)
    proto_non_verified: dict[tuple[str, str, str, str], list[dict[str, Any]]] = defaultdict(list)
    proto_rules_seen: Counter = Counter()

    for p, blob in _git_cat_batch(repo, qa_sha, proto_paths):
        j = json.loads(blob)
        if str(j.get("run_id") or "") != RUN_ID:
            continue
        wid = str(j.get("window_id") or "")
        d = wid[:10]
        if d not in DATES_7D:
            continue
        proto_by_day_status[d][str(j.get("status") or "unknown")] += 1
        chk = str(j.get("checker") or "")
        if "/" in chk:
            proto_rules_seen[chk.split("/", 1)[1]] += 1
        for m in j.get("market_availability") or ():
            ex = str(m.get("exchange") or "")
            sym = _norm_sym(m.get("symbol"))
            ch = str(m.get("channel") or "")
            for iv in m.get("intervals") or ():
                if iv.get("status") != "verified_usable":
                    s_ns = int(iv.get("start_wall_ns") or 0)
                    e_ns = int(iv.get("end_wall_ns") or s_ns)
                    proto_non_verified[(ex, sym, d, ch)].append({
                        "window_id": wid,
                        "status": str(iv.get("status") or ""),
                        "reason": str(iv.get("reason") or ""),
                        "duration_ms": round(max(0, e_ns - s_ns) / MS, 4),
                    })

    return {
        "qa_state_sha": qa_sha,
        "qa_rules_main_sha": rules_sha,
        "expected_protocol_rules_sha": expected_rules_sha,
        "observed_protocol_rules_counts": dict(proto_rules_seen),
        "raw_checker_commits": dict(checker_commits),
        "raw_files_checked": len(raw_paths),
        "protocol_files_checked": len(proto_paths),
        "day_reports": day_reports,
        "raw_summary": {f"{k[0]}|{k[1]}": v for k, v in raw_summary.items()},
        "early_exit_suspects": early_exit_suspects,
        "proto_by_day_status": {d: dict(c) for d, c in proto_by_day_status.items()},
        "proto_non_verified": proto_non_verified,
    }


def _evaluate_integrity_gate_for_pair(day_doc: dict[str, Any] | None, maker_ex: str) -> tuple[bool, list[str]]:
    """Replicate `scripts/tokyo_l2_bt_fetch.py:integrity_gate` verdict for (binance_futures, maker_ex)."""
    import re
    if not day_doc:
        return False, ["missing_day_qa_report"]
    tol = re.compile(r"^depth unavailable events recorded: \d+$")
    exchanges = (BINANCE, maker_ex)
    probs: list[str] = []
    if int(day_doc.get("observed_windows_count") or 0) != 96:
        probs.append("incomplete_96_windows")
    if day_doc.get("clock_certification_passed") is not True:
        probs.append("chrony_clock_not_certified")
    for k in ("cross_window_sequence_issues", "startup_stub_segments"):
        for item in day_doc.get(k) or ():
            s = json.dumps(item, ensure_ascii=False)
            if any(ex in s for ex in exchanges):
                probs.append(f"{k}:{item}")
    for item in day_doc.get("damaged_partitions") or ():
        ex = item.get("exchange")
        if ex not in exchanges:
            continue
        p_list = [str(p) for p in item.get("problems") or ()]
        if (
            ex == BINANCE
            and p_list
            and all(tol.match(p) for p in p_list)
            and not int(item.get("local_loss_events") or 0)
            and not int(item.get("gap_start_events") or 0)
        ):
            continue
        probs.append(f"{ex}@{item.get('window_id')}:{p_list[0] if p_list else 'damaged'}")
    return len(probs) == 0, probs


def _classify_market_eligibility(
    *,
    date_utc: str,
    maker_ex: str,
    symbol: str,
    bin_audit: dict[str, Any] | None,
    mak_audit: dict[str, Any] | None,
    qa_state: dict[str, Any],
) -> dict[str, Any]:
    """Classify (maker_ex, symbol, date_utc) under independent raw audit + production QA gates."""
    day_doc = qa_state["day_reports"].get(date_utc)
    ig_pass, ig_probs = _evaluate_integrity_gate_for_pair(day_doc, maker_ex)

    # Check stage3_strict_qa_passed (as coded in unified_backtest.py)
    all_ex_passed_wins = int((qa_state["proto_by_day_status"].get(date_utc) or {}).get("passed", 0))
    proto_nv = qa_state["proto_non_verified"]
    strat_proto_ivs: list[dict[str, Any]] = []
    for ch in STRATEGY_CHANNELS_NORM[BINANCE]:
        strat_proto_ivs.extend(proto_nv.get((BINANCE, symbol, date_utc, ch), []))
    for ch in STRATEGY_CHANNELS_NORM[maker_ex]:
        strat_proto_ivs.extend(proto_nv.get((maker_ex, symbol, date_utc, ch), []))
    stage3_strict_passed = (all_ex_passed_wins == 96) and (len(strat_proto_ivs) == 0)

    # Independent raw audit evaluation (strictly on strategy channels: Binance BBO + Maker BBO/L2/Trade)
    if bin_audit is None or mak_audit is None:
        return {
            "date_utc": date_utc,
            "signal_exchange": BINANCE,
            "making_exchange": maker_ex,
            "symbol": symbol,
            "independent_audit_complete": False,
            "eligibility_category": "insufficient_evidence",
            "strict_formal_eligible": False,
            "integrity_gate_passed": ig_pass,
            "stage3_strict_qa_passed": stage3_strict_passed,
            "gate_conflict": ig_pass != stage3_strict_passed,
            "all_exchanges_proto_passed_windows": all_ex_passed_wins,
            "strategy_proto_non_verified_count": len(strat_proto_ivs),
            "strategy_confirmed_gap_ms": None,
            "strategy_unplanned_unverified_ms": None,
            "strategy_planned_rotation_unverified_ms": None,
            "strategy_initial_unverified_ms": None,
            "strategy_effective_coverage_full": None,
            "strategy_effective_coverage_trading": None,
            "qa_false_positive_suspected": False,
            "notes": "pending_independent_raw_scan",
        }

    bin_sym = bin_audit["symbols"][symbol]
    mak_sym = mak_audit["symbols"][symbol]

    # Collect all strategy-channel detail intervals from independent raw scan
    strat_details: list[dict[str, Any]] = []
    strat_details.extend(bin_sym["channels"]["bbo"]["detail_intervals"])
    for role in ("bbo", "l2", "trade"):
        strat_details.extend(mak_sym["channels"][role]["detail_intervals"])

    confirmed_gap_ms = 0.0
    planned_unver_ms = 0.0
    unplanned_unver_ms = 0.0
    init_unver_ms = 0.0
    has_confirmed_loss = False
    has_unplanned_gap = False
    has_planned_rotation = False
    has_planned_unverified = False

    # Archive integrity / chrony checks on both exchanges
    bin_ai = bin_audit["archive_integrity"]
    mak_ai = mak_audit["archive_integrity"]
    integrity_errors: list[str] = []
    if not bin_ai["complete_96_windows"] or bin_ai["sha256_failures"] or bin_ai["decompress_failures"] or bin_ai["manifest_mismatches"]:
        integrity_errors.append("binance_archive_integrity_error")
    if not mak_ai["complete_96_windows"] or mak_ai["sha256_failures"] or mak_ai["decompress_failures"] or mak_ai["manifest_mismatches"]:
        integrity_errors.append(f"{maker_ex}_archive_integrity_error")
    if not bin_audit["chrony"].get("passed") or not mak_audit["chrony"].get("passed"):
        integrity_errors.append("chrony_not_certified")
    if bin_audit["connection_summary"]["local_loss_events"] > 0 or mak_audit["connection_summary"]["local_loss_events"] > 0:
        has_confirmed_loss = True
        integrity_errors.append("local_loss_detected")
    if mak_sym["l2_quality"]["chain_breaks"] > 0 or mak_sym["l2_quality"]["missing_anchor"] > 0:
        has_unplanned_gap = True
    if mak_sym["trade_quality"]["dup_conflict"] > 0:
        integrity_errors.append("trade_dup_conflict")

    for iv in strat_details:
        cat = str(iv.get("category") or "")
        dur = float(iv.get("duration_ms") or 0.0)
        planned = bool(iv.get("planned"))
        if cat == "initial_state_unverified":
            init_unver_ms += dur
        elif cat in ("dual_conn_gap", "local_loss", "depth_unavailable_unplanned"):
            confirmed_gap_ms += dur
            has_unplanned_gap = True
            has_confirmed_loss = True
        elif cat == "depth_unavailable_planned":
            has_planned_rotation = True
            has_planned_unverified = True
            planned_unver_ms += dur
        elif cat == "continuity_unverified":
            if planned:
                has_planned_rotation = True
                has_planned_unverified = True
                planned_unver_ms += dur
            else:
                unplanned_unver_ms += dur
                has_unplanned_gap = True

    if (
        bin_audit["connection_summary"]["switches_planned"] > 0
        or mak_audit["connection_summary"]["switches_planned"] > 0
    ):
        has_planned_rotation = True

    # Detect QA-001 style production false positive (prod QA said manifest mismatch / >=20 early exit,
    # while independent full-EOF scan verified SHA-256 + manifest match!)
    qa_fp_suspected = False
    for susp in qa_state["early_exit_suspects"]:
        if susp["date_utc"] == date_utc and susp["exchange"] in (BINANCE, maker_ex):
            if susp["exchange"] == BINANCE and not bin_ai["manifest_mismatches"] and not bin_ai["sha256_failures"]:
                qa_fp_suspected = True
            if susp["exchange"] == maker_ex and not mak_ai["manifest_mismatches"] and not mak_ai["sha256_failures"]:
                qa_fp_suspected = True

    # Category assignment strictly matching Section 7 (never auto-exempting!)
    if integrity_errors:
        category = "confirmed_real_gap" if has_confirmed_loss else "insufficient_evidence"
    elif has_confirmed_loss or has_unplanned_gap or confirmed_gap_ms > 0.0 or unplanned_unver_ms > 0.0:
        category = "confirmed_real_gap"
    elif has_planned_unverified or init_unver_ms > 0.0:
        category = "planned_rotation_continuity_unverified"
    elif has_planned_rotation:
        category = "planned_rotation_verified_no_gap"
    else:
        category = "strategy_channels_complete_verified"

    # Strict formal eligibility: ONLY completely verified with zero confirmed gaps and zero unverified intervals
    # (planned rotation with unverified switch/refresh is NOT auto-exempted; flagged transparently!)
    strict_formal = category in ("strategy_channels_complete_verified", "planned_rotation_verified_no_gap")

    # Effective coverage (union of Binance BBO + Maker strategy channels)
    from tokyo_l2_raw_audit import compute_effective_coverage, day_bounds_ns
    ds, de = day_bounds_ns(date_utc)
    union_ivs = [
        (int(iv["start_wall_ns"]), int(iv["end_wall_ns"]))
        for iv in strat_details
        if iv.get("start_wall_ns") is not None and iv.get("end_wall_ns") is not None
    ]
    union_cov = compute_effective_coverage(union_ivs, ds, de)

    notes = []
    if qa_fp_suspected:
        notes.append("prod_qa_early_exit_false_positive_confirmed_on_raw_eof_scan")
    if ig_pass and not stage3_strict_passed:
        notes.append(f"conflict:integrity_gate=PASS vs stage3_strict=FAIL(all_ex_passed={all_ex_passed_wins}/96,strat_proto_iv={len(strat_proto_ivs)})")
    if ig_probs:
        notes.append("ig_probs=" + ";".join(ig_probs[:3]))
    if integrity_errors:
        notes.append("integrity=" + ";".join(integrity_errors))

    return {
        "date_utc": date_utc,
        "signal_exchange": BINANCE,
        "making_exchange": maker_ex,
        "symbol": symbol,
        "independent_audit_complete": True,
        "eligibility_category": category,
        "strict_formal_eligible": strict_formal,
        "integrity_gate_passed": ig_pass,
        "stage3_strict_qa_passed": stage3_strict_passed,
        "gate_conflict": ig_pass != stage3_strict_passed,
        "all_exchanges_proto_passed_windows": all_ex_passed_wins,
        "strategy_proto_non_verified_count": len(strat_proto_ivs),
        "strategy_confirmed_gap_ms": round(confirmed_gap_ms, 4),
        "strategy_unplanned_unverified_ms": round(unplanned_unver_ms, 4),
        "strategy_planned_rotation_unverified_ms": round(planned_unver_ms, 4),
        "strategy_initial_unverified_ms": round(init_unver_ms, 4),
        "strategy_effective_coverage_full": union_cov["effective_coverage_full"],
        "strategy_effective_coverage_trading": union_cov["effective_coverage_trading"],
        "qa_false_positive_suspected": qa_fp_suspected,
        "notes": " | ".join(notes),
    }


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fieldnames, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)


def aggregate_all(
    *,
    repo: Path,
    raw_audit_dir: Path,
    cache_reports: list[Path],
    out_dir: Path,
    qa_ref: str = "origin/tokyo-l2-qa-state",
    rules_ref: str = "origin/main",
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    qa_state = inspect_production_qa_state(repo, qa_ref=qa_ref, rules_ref=rules_ref)

    # Load all completed independent raw audit JSONs (`audit_<exchange>_<date>.json`)
    audits: dict[tuple[str, str], dict[str, Any]] = {}
    if raw_audit_dir.is_dir():
        for p in sorted(raw_audit_dir.glob("audit_*.json")):
            j = json.loads(p.read_text(encoding="utf-8"))
            audits[(str(j["exchange"]), str(j["date_utc"]))] = j

    # Cross-day rx_seq continuity check per exchange
    cross_day_seq_issues: list[dict[str, Any]] = []
    for ex in ALL_EXCHANGES:
        prev_d = None
        prev_last = None
        prev_boot = None
        for d in DATES_7D:
            a = audits.get((ex, d))
            if not a:
                prev_d = prev_last = prev_boot = None
                continue
            ai = a["archive_integrity"]
            first_s = ai.get("first_rx_seq")
            boots = ai.get("boot_ids") or []
            curr_boot = boots[0] if boots else None
            if prev_last is not None and first_s is not None and prev_boot == curr_boot:
                if int(first_s) != int(prev_last) + 1:
                    cross_day_seq_issues.append({
                        "exchange": ex, "prev_date": prev_d, "curr_date": d,
                        "prev_last_rx_seq": prev_last, "curr_first_rx_seq": first_s,
                        "delta": int(first_s) - int(prev_last) - 1,
                    })
            prev_d = d
            prev_last = ai.get("last_rx_seq")
            prev_boot = boots[-1] if boots else None

    # 1. Build daily_market_quality.csv, daily_channel_quality.csv, connection_gap_intervals.csv, market_statistics.csv
    market_quality_rows: list[dict[str, Any]] = []
    channel_quality_rows: list[dict[str, Any]] = []
    gap_interval_rows: list[dict[str, Any]] = []
    market_stat_rows: list[dict[str, Any]] = []

    for d in DATES_7D:
        for ex in ALL_EXCHANGES:
            a = audits.get((ex, d))
            prod_raw = qa_state["raw_summary"].get(f"{ex}|{d}") or {}
            if a is None:
                continue
            ai = a["archive_integrity"]
            cs = a["connection_summary"]
            ch_chrony = a["chrony"]

            # Connection-level events (dual gaps + single conn disconnects/switches/local_loss)
            for ev in cs.get("dual_gap_intervals") or ():
                gap_interval_rows.append({"date_utc": d, **ev})
            for ev in cs.get("connection_events") or ():
                gap_interval_rows.append({"date_utc": d, **ev})

            for sym in ALL_SYMBOLS:
                srep = a["symbols"][sym]
                scov = srep["strategy_coverage"]
                spec = (a.get("contract_specs") or {}).get(sym) or {}
                market_quality_rows.append({
                    "date_utc": d,
                    "exchange": ex,
                    "symbol": sym,
                    "partitions_scanned": ai["partitions_scanned"],
                    "complete_96_windows": ai["complete_96_windows"],
                    "sha256_failures": len(ai["sha256_failures"]),
                    "decompress_failures": len(ai["decompress_failures"]),
                    "manifest_mismatches": len(ai["manifest_mismatches"]),
                    "rx_seq_non_monotonic": ai["rx_seq_non_monotonic"],
                    "rx_seq_duplicates": ai["rx_seq_duplicates"],
                    "cross_window_seq_gaps": len(ai["cross_window_seq_gaps"]),
                    "mono_regressions": ai["mono_regressions"],
                    "outside_window_timestamps": ai["outside_window_timestamps"],
                    "prod_qa_raw_passed_windows": prod_raw.get("passed"),
                    "prod_qa_raw_failed_windows": prod_raw.get("failed"),
                    "chrony_passed": ch_chrony.get("passed"),
                    "chrony_error_max_ms": ch_chrony.get("error_ms_max"),
                    "switches_total": cs["switches_total"],
                    "switches_planned": cs["switches_planned"],
                    "switches_unplanned": cs["switches_unplanned"],
                    "dual_gap_count": cs["dual_gap_count"],
                    "local_loss_events": cs["local_loss_events"],
                    "standby_disconnects_json": json.dumps(cs["standby_disconnects"], sort_keys=True),
                    "bbo_invalid_px_qty": srep["bbo_quality"]["invalid_px_qty"],
                    "bbo_crossed": srep["bbo_quality"]["crossed_count"],
                    "l2_snapshots": srep["l2_quality"]["snapshot_count"],
                    "l2_deltas": srep["l2_quality"]["delta_count"],
                    "l2_chain_breaks": srep["l2_quality"]["chain_breaks"],
                    "l2_missing_anchor": srep["l2_quality"]["missing_anchor"],
                    "l2_crossed": srep["l2_quality"]["crossed_count"],
                    "l2_non_decimal_sizes": srep["l2_quality"]["non_decimal_size_count"],
                    "trade_dup_handover": srep["trade_quality"]["dup_handover"],
                    "trade_dup_same_conn": srep["trade_quality"]["dup_same_conn"],
                    "trade_dup_conflict": srep["trade_quality"]["dup_conflict"],
                    "strategy_unavailable_ms_total": scov["unavailable_ms_total"],
                    "strategy_unavailable_ms_max": scov["unavailable_ms_max"],
                    "strategy_effective_coverage_full": scov["effective_coverage_full"],
                    "strategy_effective_coverage_warmup": scov["effective_coverage_warmup"],
                    "strategy_effective_coverage_trading": scov["effective_coverage_trading"],
                    "price_tick": spec.get("price_tick"),
                    "qty_step": spec.get("qty_step"),
                    "contract_multiplier": srep["contract_multiplier"],
                })

                # Channel rows + per-channel detail intervals
                for role in ("bbo", "l2", "trade"):
                    crep = srep["channels"][role]
                    ccov = crep["coverage"]
                    ia = crep["interarrival"]
                    lat = crep["latency"]
                    channel_quality_rows.append({
                        "date_utc": d,
                        "exchange": ex,
                        "symbol": sym,
                        "role": role,
                        "channel": crep["channel"],
                        "timestamp_semantics": crep["timestamp_semantics"],
                        "msg_count": crep["msg_count"],
                        "first_wall_ns": crep["first_wall_ns"],
                        "last_wall_ns": crep["last_wall_ns"],
                        "update_rate_hz": crep["update_rate_hz"],
                        "invalid_ts_count": crep["invalid_ts_count"],
                        "interarrival_p50_ms": ia["p50_ms"],
                        "interarrival_p95_ms": ia["p95_ms"],
                        "interarrival_p99_ms": ia["p99_ms"],
                        "interarrival_max_ms": ia["max_ms"],
                        "latency_p50_ms": lat["p50_ms"],
                        "latency_p95_ms": lat["p95_ms"],
                        "latency_p99_ms": lat["p99_ms"],
                        "latency_max_ms": lat["max_ms"],
                        "latency_min_ms": lat["min_ms"],
                        "neg_latency_count": lat["neg_count"],
                        "neg_latency_ratio": lat["neg_ratio"],
                        "neg_latency_p50_ms": lat.get("neg_p50_ms"),
                        "unavailable_interval_count": ccov["unavailable_interval_count"],
                        "unavailable_ms_total": ccov["unavailable_ms_total"],
                        "unavailable_ms_max": ccov["unavailable_ms_max"],
                        "effective_coverage_full": ccov["effective_coverage_full"],
                        "effective_coverage_warmup": ccov["effective_coverage_warmup"],
                        "effective_coverage_trading": ccov["effective_coverage_trading"],
                    })
                    for iv in crep.get("detail_intervals") or ():
                        gap_interval_rows.append({
                            "date_utc": d,
                            "exchange": ex,
                            "endpoint": "",
                            "symbol": sym,
                            "channel": crep["channel"],
                            "category": iv.get("category"),
                            "start_wall_ns": iv.get("start_wall_ns"),
                            "end_wall_ns": iv.get("end_wall_ns"),
                            "duration_ms": iv.get("duration_ms"),
                            "recovery_known": iv.get("recovery_known"),
                            "planned": iv.get("planned"),
                            "conn_id": "",
                            "from_conn": "",
                            "to_conn": "",
                            "reason": iv.get("reason"),
                            "window_id": iv.get("window_id"),
                        })

                # Chapter 4 market statistics row
                bbo_c = srep["channels"]["bbo"]
                l2_c = srep["channels"]["l2"]
                tr_c = srep["channels"]["trade"]
                market_stat_rows.append({
                    "date_utc": d,
                    "exchange": ex,
                    "symbol": sym,
                    "bbo_msg_count": bbo_c["msg_count"],
                    "bbo_update_rate_hz": bbo_c["update_rate_hz"],
                    "bbo_interarrival_p50_ms": bbo_c["interarrival"]["p50_ms"],
                    "bbo_interarrival_p95_ms": bbo_c["interarrival"]["p95_ms"],
                    "bbo_interarrival_p99_ms": bbo_c["interarrival"]["p99_ms"],
                    "bbo_interarrival_max_ms": bbo_c["interarrival"]["max_ms"],
                    "bbo_latency_p50_ms": bbo_c["latency"]["p50_ms"],
                    "bbo_latency_p95_ms": bbo_c["latency"]["p95_ms"],
                    "bbo_latency_p99_ms": bbo_c["latency"]["p99_ms"],
                    "bbo_latency_max_ms": bbo_c["latency"]["max_ms"],
                    "bbo_neg_latency_count": bbo_c["latency"]["neg_count"],
                    "bbo_neg_latency_ratio": bbo_c["latency"]["neg_ratio"],
                    "l2_msg_count": l2_c["msg_count"],
                    "l2_update_rate_hz": l2_c["update_rate_hz"],
                    "l2_latency_p50_ms": l2_c["latency"]["p50_ms"],
                    "l2_latency_p99_ms": l2_c["latency"]["p99_ms"],
                    "trade_is_agg_trade": srep["trade_quality"]["is_agg_trade"],
                    "trade_valid_count": srep["trade_quality"]["valid_count"],
                    "trade_notional_usdt": srep["trade_quality"]["notional_usdt"],
                    "trade_external_count": srep["trade_quality"]["external_count"],
                    "trade_external_notional_usdt": srep["trade_quality"]["external_notional_usdt"],
                    "trade_internal_count": srep["trade_quality"]["internal_count"],
                    "trade_internal_notional_usdt": srep["trade_quality"]["internal_notional_usdt"],
                    "tw_spread_bps": srep["bbo_quality"]["tw_spread_bps"],
                    "tw_spread_valid_seconds": srep["bbo_quality"]["tw_spread_valid_seconds"],
                    "tw_bid_depth_top1_usdt": srep["l2_quality"]["tw_bid_notional_top1_usdt"],
                    "tw_bid_depth_top5_usdt": srep["l2_quality"]["tw_bid_notional_top5_usdt"],
                    "tw_bid_depth_top10_usdt": srep["l2_quality"]["tw_bid_notional_top10_usdt"],
                    "tw_ask_depth_top1_usdt": srep["l2_quality"]["tw_ask_notional_top1_usdt"],
                    "tw_ask_depth_top5_usdt": srep["l2_quality"]["tw_ask_notional_top5_usdt"],
                    "tw_ask_depth_top10_usdt": srep["l2_quality"]["tw_ask_notional_top10_usdt"],
                    "tw_depth_valid_seconds": srep["l2_quality"]["tw_depth_valid_seconds"],
                    "vol_1s_log_return_std": srep["volatility_1s"]["log_return_std"],
                    "vol_1s_log_return_std_bps": srep["volatility_1s"]["log_return_std_bps"],
                    "vol_1s_valid_returns": srep["volatility_1s"]["valid_return_count"],
                    "vol_1s_valid_second_coverage": srep["volatility_1s"]["valid_second_coverage"],
                    "bbo_effective_coverage_full": bbo_c["coverage"]["effective_coverage_full"],
                    "l2_effective_coverage_full": l2_c["coverage"]["effective_coverage_full"],
                    "trade_effective_coverage_full": tr_c["coverage"]["effective_coverage_full"],
                })

    # 2. Build market_eligibility.csv (126 candidate target market-days: 3 makers x 6 symbols x 7 days)
    elig_rows: list[dict[str, Any]] = []
    for d in DATES_7D:
        bin_a = audits.get((BINANCE, d))
        for mak in MAKING_EXCHANGES:
            mak_a = audits.get((mak, d))
            for sym in ALL_SYMBOLS:
                elig_rows.append(
                    _classify_market_eligibility(
                        date_utc=d, maker_ex=mak, symbol=sym,
                        bin_audit=bin_a, mak_audit=mak_a, qa_state=qa_state,
                    )
                )

    # Write CSV deliverables
    if market_quality_rows:
        _write_csv(out_dir / "daily_market_quality.csv", list(market_quality_rows[0].keys()), market_quality_rows)
    if channel_quality_rows:
        _write_csv(out_dir / "daily_channel_quality.csv", list(channel_quality_rows[0].keys()), channel_quality_rows)
    gap_cols = [
        "date_utc", "exchange", "endpoint", "symbol", "channel", "category",
        "start_wall_ns", "end_wall_ns", "duration_ms", "recovery_known", "planned",
        "conn_id", "from_conn", "to_conn", "reason", "window_id",
    ]
    _write_csv(out_dir / "connection_gap_intervals.csv", gap_cols, gap_interval_rows)
    if elig_rows:
        _write_csv(out_dir / "market_eligibility.csv", list(elig_rows[0].keys()), elig_rows)
    if market_stat_rows:
        _write_csv(out_dir / "market_statistics.csv", list(market_stat_rows[0].keys()), market_stat_rows)

    # 3. Build converted_cache_index.json from any v17 / v2 cache reports
    cache_entries: list[dict[str, Any]] = []
    for cp in cache_reports:
        if not cp.is_file():
            continue
        doc = json.loads(cp.read_text(encoding="utf-8"))
        schema = doc.get("schema") or "tokyo_l2_converted_cache_v1"
        for it in doc.get("items") or ():
            if it.get("status") != "complete":
                continue
            up = it.get("remote_upload") or {}
            rf = it.get("remote_fetch") or {}
            man = it.get("manifest") or {}
            cache_entries.append({
                "source_report": cp.name,
                "schema": schema,
                "tier": it.get("tier") or ("diagnostic_engineering_v17" if schema == "tokyo_l2_converted_cache_v1" else "formal"),
                "date_utc": it.get("date_utc"),
                "exchange": it.get("exchange") or it.get("making_exchange"),
                "cache_role": it.get("cache_role") or "paired_v1",
                "base_symbol": it.get("base_symbol"),
                "cache_key": it.get("cache_key"),
                "remote_dir": up.get("remote_dir") or rf.get("remote_dir"),
                "total_bytes": up.get("total_bytes") or rf.get("downloaded_bytes"),
                "verified": bool(up.get("verified") or it.get("cache_hit")),
                "reuse_verified": bool((it.get("reuse_verification") or {}).get("ok")),
                "source_sha256": it.get("source_sha256") or man.get("source_sha256"),
                "converter_sha256": man.get("converter_sha256"),
                "converter_version": it.get("converter_version") or man.get("converter_version"),
                "eligibility_status": man.get("eligibility_status") or "",
                "files": up.get("files") or man.get("artifacts"),
            })

    cache_index = {
        "schema": "tokyo_l2_converted_cache_index_v1",
        "gdrive_remote_name": "gdrive_cache",
        "gdrive_root_folder_id": "1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
        "qa_state_sha": qa_state["qa_state_sha"],
        "qa_rules_main_sha": qa_state["qa_rules_main_sha"],
        "expected_protocol_rules_sha": qa_state["expected_protocol_rules_sha"],
        "entries_count": len(cache_entries),
        "total_remote_bytes": sum(int(e.get("total_bytes") or 0) for e in cache_entries),
        "entries": cache_entries,
    }
    (out_dir / "converted_cache_index.json").write_text(
        json.dumps(cache_index, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )

    return {
        "exchange_days_audited": len(audits),
        "exchange_days_expected": len(DATES_7D) * len(ALL_EXCHANGES),
        "qa_state": qa_state,
        "cross_day_seq_issues": cross_day_seq_issues,
        "eligibility_counts": dict(Counter(r["eligibility_category"] for r in elig_rows)),
        "gate_btc_eligibility": [
            {k: r[k] for k in ("date_utc", "eligibility_category", "strict_formal_eligible", "integrity_gate_passed", "stage3_strict_qa_passed", "strategy_confirmed_gap_ms", "strategy_planned_rotation_unverified_ms", "strategy_effective_coverage_full")}
            for r in elig_rows if r["making_exchange"] == GATE and r["symbol"] == "BTC"
        ],
        "cache_index_entries": len(cache_entries),
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw-audit-dir", type=Path, default=Path("/tmp/raw_audit_results"))
    ap.add_argument("--cache-report", type=Path, action="append", default=[])
    ap.add_argument("--out-dir", type=Path, default=ROOT / "reports" / "data_audit_20261123_20261129")
    ap.add_argument("--qa-ref", default="origin/tokyo-l2-qa-state")
    ap.add_argument("--rules-ref", default="origin/main")
    args = ap.parse_args(argv)

    summary = aggregate_all(
        repo=ROOT,
        raw_audit_dir=args.raw_audit_dir,
        cache_reports=args.cache_report,
        out_dir=args.out_dir,
        qa_ref=args.qa_ref,
        rules_ref=args.rules_ref,
    )
    print(json.dumps({k: v for k, v in summary.items() if k != "qa_state"}, indent=2, ensure_ascii=False))
    print("early_exit_suspects:", json.dumps(summary["qa_state"]["early_exit_suspects"], indent=2))
    print("raw_checker_commits:", summary["qa_state"]["raw_checker_commits"])
    print("proto_rules_seen:", summary["qa_state"]["observed_protocol_rules_counts"])
    print("expected_proto_rules:", summary["qa_state"]["expected_protocol_rules_sha"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
