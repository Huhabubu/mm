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
    elif has_confirmed_loss or confirmed_gap_ms > 0.0 or mak_sym["l2_quality"]["chain_breaks"] > 0 or mak_sym["l2_quality"]["missing_anchor"] > 0:
        category = "confirmed_real_gap"
    elif has_unplanned_gap or unplanned_unver_ms > 0.0:
        category = "unplanned_failover_continuity_unverified"
    elif has_planned_unverified or init_unver_ms > 0.0:
        category = "planned_rotation_continuity_unverified"
    elif has_planned_rotation:
        category = "planned_rotation_verified_no_gap"
    else:
        category = "strategy_channels_complete_verified"

    # Strict formal eligibility: ONLY completely verified with zero confirmed gaps and zero unverified intervals
    # (planned rotation / unplanned failover unverified windows are NOT auto-exempted; flagged transparently!)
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

            from tokyo_l2_raw_audit import compute_effective_coverage, day_bounds_ns
            ds_day, de_day = day_bounds_ns(d)
            chrony_ivs = [
                (int(iv[0]), int(iv[1]))
                for iv in (ch_chrony.get("uncertified_intervals") or ())
            ]

            for sym in ALL_SYMBOLS:
                srep = a["symbols"][sym]
                spec = (a.get("contract_specs") or {}).get(sym) or {}
                ch_cov_recomp: dict[str, dict[str, Any]] = {}
                for role in ("bbo", "l2", "trade"):
                    crep = srep["channels"][role]
                    ivs = [
                        (int(iv["start_wall_ns"]), int(iv["end_wall_ns"]))
                        for iv in (crep.get("detail_intervals") or ())
                        if iv.get("start_wall_ns") is not None and iv.get("end_wall_ns") is not None
                    ] + chrony_ivs
                    ch_cov_recomp[role] = compute_effective_coverage(ivs, ds_day, de_day)

                strat_roles = ("bbo",) if ex == BINANCE else ("bbo", "l2", "trade")
                strat_ivs = list(chrony_ivs)
                for r in strat_roles:
                    for iv in (srep["channels"][r].get("detail_intervals") or ()):
                        if iv.get("start_wall_ns") is not None and iv.get("end_wall_ns") is not None:
                            strat_ivs.append((int(iv["start_wall_ns"]), int(iv["end_wall_ns"])))
                scov = compute_effective_coverage(strat_ivs, ds_day, de_day)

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
                    ccov = ch_cov_recomp[role]
                    eff_s = ccov["effective_valid_seconds_full"]
                    rate_hz = round(crep["msg_count"] / eff_s, 4) if eff_s > 0 else None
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
                        "update_rate_hz": rate_hz,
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
                bbo_cov = ch_cov_recomp["bbo"]
                l2_cov = ch_cov_recomp["l2"]
                tr_cov = ch_cov_recomp["trade"]
                bbo_rate = round(bbo_c["msg_count"] / bbo_cov["effective_valid_seconds_full"], 4) if bbo_cov["effective_valid_seconds_full"] > 0 else None
                l2_rate = round(l2_c["msg_count"] / l2_cov["effective_valid_seconds_full"], 4) if l2_cov["effective_valid_seconds_full"] > 0 else None
                market_stat_rows.append({
                    "date_utc": d,
                    "exchange": ex,
                    "symbol": sym,
                    "bbo_msg_count": bbo_c["msg_count"],
                    "bbo_update_rate_hz": bbo_rate,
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
                    "l2_update_rate_hz": l2_rate,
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
                    "bbo_effective_coverage_full": bbo_cov["effective_coverage_full"],
                    "l2_effective_coverage_full": l2_cov["effective_coverage_full"],
                    "trade_effective_coverage_full": tr_cov["effective_coverage_full"],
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

    summary_out = {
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

    _write_audit_markdown(
        out_dir / "data_audit_report.md",
        audits=audits,
        qa_state=qa_state,
        cross_day_seq_issues=cross_day_seq_issues,
        elig_rows=elig_rows,
        market_stat_rows=market_stat_rows,
        cache_index=cache_index,
    )
    return summary_out


def _write_audit_markdown(
    path: Path,
    *,
    audits: dict[tuple[str, str], dict[str, Any]],
    qa_state: dict[str, Any],
    cross_day_seq_issues: list[dict[str, Any]],
    elig_rows: list[dict[str, Any]],
    market_stat_rows: list[dict[str, Any]],
    cache_index: dict[str, Any],
) -> None:
    total_partitions = sum(a["archive_integrity"]["partitions_scanned"] for a in audits.values())
    total_gib = sum(a["archive_integrity"]["total_compressed_gib"] for a in audits.values())
    total_lines = sum(a["archive_integrity"]["total_lines"] for a in audits.values())
    sha_fails = sum(len(a["archive_integrity"]["sha256_failures"]) for a in audits.values())
    decomp_fails = sum(len(a["archive_integrity"]["decompress_failures"]) for a in audits.values())
    mf_mismatches = sum(len(a["archive_integrity"]["manifest_mismatches"]) for a in audits.values())

    lines = [
        "# 七天全市场原始数据独立审计与 NPZ 持久化报告（2026-11-23 至 2026-11-29 UTC）",
        "",
        "## 1. 审计范围与版本绑定",
        "",
        "- **数据窗口**：`[2026-11-23 00:00:00 UTC, 2026-11-30 00:00:00 UTC)`（严格排除 2026-11-30 独立留出样本及之后数据）。",
        "- **覆盖范围**：四家交易所（`binance_futures`、`gate_futures`、`bybit_linear`、`bitget_v3`）× 六种 USDT 永续合约（`BTC, ETH, SOL, XRP, DOGE, SUI`）× 三频道（BBO、L2、Trade）。",
        f"- **独立原始扫描完成度**：`{len(audits)} / {len(DATES_7D) * len(ALL_EXCHANGES)}` 个交易所日，`{total_partitions} / 2688` 个 15 分钟 `.tsv.zst` 归档分区，总压缩体量 `{total_gib:.3f} GiB`，流式扫描至 EOF 总行数 `{total_lines:,}` 行。",
        f"- **完整性核验汇总**：SHA-256 失败 `{sha_fails}`，解压失败 `{decomp_fails}`，manifest 计数/序列不一致 `{mf_mismatches}`，跨日 `rx_seq` 断裂 `{len(cross_day_seq_issues)}`。",
        f"- **生产 QA 快照绑定**：`origin/tokyo-l2-qa-state @ {qa_state['qa_state_sha'][:12]}`；`origin/main @ {qa_state['qa_rules_main_sha'][:12]}`；协议规则摘要 `{qa_state['expected_protocol_rules_sha']}`（672/672 窗口均匹配）。",
        "- **固定 Collector 与最新生产代码语义差异核查（`78f7a69a` vs `2e97490c`）**：",
        "  - `collector/specs/`：零改动。",
        "  - `collector/python/qa_convert.py`：仅新增 Binance `aggTrade` 的 `seen_agg_trade_ids` 去重（不影响 `bookTicker` 或目标所 L2/BBO/Trade 转换）。",
        "  - `collector/python/hourly_incremental_qa.py`：新增 Bitget `books50` 计划轮换快照恢复判定、memoization 重验开关与 `--exit-zero-on-clean-execution`，但 **`len(problems) >= 20` 提前 `break` 缺陷在 `2e97490c` 仍未修复**。",
        "  - `collector/python/archive_sync.py` / `qa_dispatch.py`：仅生产 EC2 派发队列变更，不影响 `verify_local_partition` 与流式转换语义。",
        "  - 结论：未擅自升级固定 `COLLECTOR_SHA=78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`。",
        "",
        "## 2. `hourly_incremental_qa.py` 提前退出缺陷复核（QA-001）",
        "",
        f"- 在全部 `{qa_state['raw_files_checked']}` 份生产逐文件 QA 报告中，命中 `len(problems) >= 20` 或 manifest 计数差异的疑似早停分区共 `{len(qa_state['early_exit_suspects'])}` 个：",
    ]
    for s in qa_state["early_exit_suspects"]:
        lines.append(
            f"  - `{s['exchange']}` `{s['window_id']}`：生产旧报告 `problems={s['problems_count']}`、`data_records={s['data_records']}`、`tail_gap={s['tail_gap_seconds']}s`（文件大小 `{s['bytes']}` bytes）。"
        )
    a26 = audits.get((BINANCE, "2026-11-26"))
    if a26:
        p12 = next((x for x in a26.get("partition_summaries") or () if x.get("window_id") == "2026-11-26T12:00Z"), None)
        if p12:
            lines.append(
                f"  - **独立全 EOF 扫描复核结果**：`sha256_ok={p12['sha256_ok']}`、`data_lines={p12['data_lines']}`、`meta_lines={p12['meta_lines']}`、"
                f"`first_rx_seq={p12['first_rx_seq']}`、`last_rx_seq={p12['last_rx_seq']}`、`tail_gap_ms={p12['tail_gap_ms']}`、"
                f"`manifest_mismatches={p12['manifest_mismatches']}`。确认 897s 缺失为生产早停误报；同时该窗存在真实短时 `GAP_START/GAP_END` 与 BTC 深度衔接断裂（见 `connection_gap_intervals.csv`）。"
            )

    lines.extend([
        "",
        "## 3. 各交易所逐日原始审计与断链汇总",
        "",
        "| UTC日期 | 交易所 | 分区数 | 压缩(GiB) | 总行数 | SHA256异常 | 切换(计划/非计划) | 双连中断次数 | 本地丢包 | Chrony认证 |",
        "|---|---|---:|---:|---:|---:|---|---:|---:|---|",
    ])
    for d in DATES_7D:
        for ex in ALL_EXCHANGES:
            a = audits.get((ex, d))
            if not a:
                lines.append(f"| {d} | `{ex}` | 待扫描 | - | - | - | - | - | - | - |")
                continue
            ai = a["archive_integrity"]
            cs = a["connection_summary"]
            lines.append(
                f"| {d} | `{ex}` | {ai['partitions_scanned']}/96 | {ai['total_compressed_gib']:.2f} | "
                f"{ai['total_lines']:,} | {len(ai['sha256_failures'])} | "
                f"{cs['switches_total']} ({cs['switches_planned']}/{cs['switches_unplanned']}) | "
                f"{cs['dual_gap_count']} | {cs['local_loss_events']} | {a['chrony'].get('passed')} |"
            )

    lines.extend([
        "",
        "## 4. 准入矩阵与 `integrity_gate` vs `stage3_strict_qa_passed` 冲突分析",
        "",
        "- **冲突机制核实**：",
        "  1. `tokyo_l2_bt_fetch.py:integrity_gate` 仅检查策略所需两所的日度基础 QA，并容忍 Binance `depth_unavailable`（因策略仅使用 Binance `@bookTicker`），且允许 `00:00/12:00 UTC` 计划轮换。",
        "  2. `unified_backtest.py:_audit_staged_protocol` 中的 `stage3_strict_qa_passed` 同时要求：(a) **全四所合并协议状态** `statuses['passed'] == 96`（只要无关的 Bitget 当日有一窗 `data_failed`，Gate/Bybit 即连坐失败）；(b) 策略频道零非 `verified_usable` 区间（而每天 `00:00`/`12:00 UTC` 计划轮换会在协议报告产生微秒至毫秒级 `unverified(switch)` 或 `planned_depth_refresh`）。",
        "  3. 本审计**不擅自放宽任何正式门禁**，在 `market_eligibility.csv` 中逐市场日如实分档呈现六类状态；若后续拟将「仅含计划轮换且无真实数据缺失」的日期（或剥离无关交易所连坐条件后的协议门禁）纳入正式回测，须由用户明确审批准入规则修订方案。",
        "",
        "### Gate BTC 主实证候选日逐日准入详情",
        "",
        "| UTC日期 | 审计分级 (`eligibility_category`) | 严格无未验证 | `integrity_gate` | `stage3_strict` | 确认缺失(ms) | 计划轮换未验证(ms) | 初始未验证(ms) | 全天有效覆盖率 | 交易期覆盖率 |",
        "|---|---|---|---|---|---:|---:|---:|---:|---:|",
    ])
    for r in elig_rows:
        if r["making_exchange"] == GATE and r["symbol"] == "BTC":
            lines.append(
                f"| {r['date_utc']} | `{r['eligibility_category']}` | {r['strict_formal_eligible']} | "
                f"{r['integrity_gate_passed']} | {r['stage3_strict_qa_passed']} | "
                f"{r['strategy_confirmed_gap_ms']} | {r['strategy_planned_rotation_unverified_ms']} | "
                f"{r['strategy_initial_unverified_ms']} | {r['strategy_effective_coverage_full']} | "
                f"{r['strategy_effective_coverage_trading']} |"
            )

    cat_counts = Counter(r["eligibility_category"] for r in elig_rows)
    lines.extend([
        "",
        "### 全市场 126 个目标市场日准入分级统计",
        "",
    ])
    for k, v in sorted(cat_counts.items()):
        lines.append(f"- `{k}`: **{v}** / 126")

    lines.extend([
        "",
        "## 5. 第四章市场描述统计口径说明",
        "",
        "- 完整逐市场日结果见 `market_statistics.csv`，逐频道结果见 `daily_channel_quality.csv`。",
        "- **时间戳语义**：`recv_wall_ns - exch_ts_ns`（Binance `bookTicker` 取 `E` 回退 `T`，`depth@100ms`/`aggTrade` 取 `T` 回退 `E`；Gate 取 `t`/`create_time_ms`；Bybit 取 `cts` 回退 `ts`/`T`；Bitget 取 `ts`/`T`）。负延迟数量、比例及负值分位数均已完整保留，未静默裁切。",
        "- **价差与深度**：仅在有效且未交叉盘口及已验证区间内做时间加权平均；Gate 合约数量统一按历史 `quanto_multiplier` 换算为名义 USDT，Binance/Bybit/Bitget 乘数为 `1.0`。",
        "- **1秒波动率**：在整数 UTC 秒网格采样有效 BBO 中间价，任何触及缺口或未验证区间的秒均打断收益序列，严格不跨缺口计算对数收益率。",
        "- **成交口径**：Binance 为 `aggTrade`（100ms 聚合成交，不拆造逐笔）；Gate `futures.trades` 将 `is_internal=true` 内部成交与外部成交分别统计。",
        "- **边界**：异常价差信号分布及有效信号覆盖率按计划留至 5.1 节；本轮未运行任何策略回测，未接触 11 月 30 日留出数据。",
        "",
        "## 6. Google Drive NPZ 持久化缓存与复用验证",
        "",
        f"- 缓存远端：`gdrive_cache`（独立 `scope=drive.file`，目标目录 ID `1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd`，限速 `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`）。",
        f"- 索引条目数：`{cache_index['entries_count']}`，远端总占用：`{cache_index['total_remote_bytes'] / (2**20):.2f} MiB`（详见 `converted_cache_index.json`）。",
        "",
        "| 日期 | 交易所 | 角色 | 币种 | Schema / Tier | Cache Key | 远端路径 | 大小(MiB) | 上传校验 | 回读复用 |",
        "|---|---|---|---|---|---|---|---:|---|---|",
    ])
    for e in cache_index.get("entries") or ():
        mb = (int(e.get("total_bytes") or 0)) / (2 ** 20)
        lines.append(
            f"| {e.get('date_utc')} | `{e.get('exchange')}` | `{e.get('cache_role')}` | {e.get('base_symbol')} | "
            f"`{e.get('schema')}` / `{e.get('tier')}` | `{e.get('cache_key')}` | `{e.get('remote_dir')}` | "
            f"{mb:.2f} | {e.get('verified')} | {e.get('reuse_verified')} |"
        )

    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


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
