#!/usr/bin/env python3
"""Comprehensive unit & real-hftbacktest 2.4.4 acceptance tests for Section 6.2 Phase 2.

Covers all scenarios required by §§5, 10.1, 10.2, 10.3, 10.4:
  - Part A (Pure-Python, runs anywhere including local devbox & Kaggle):
      1. Frozen converter hash invariance & Bitget v3 independent hash
      2. Identical consecutive snapshots -> 0 events
      3. Level add / qty increase / qty decrease / interior deletion & exact reconstruction
      4. 50-level boundary exit & re-entry classification & exact reconstruction
      5. Single-sided empty book, zero qty, negative/NaN, crossed quotes on books50 & books1
      6. Switch continuity policy (planned continuous vs unplanned/gap/regression re-anchor)
      7. Public trade special-flag fail-closed guard (`isRPI` != explicit_false blocks)
      8. Class A causal isolator strict prefix-invariance proof (§10.1)
      9. Silent timeout: books50 primary (with books1 live -> triggers), publicTrade & books1-only silent -> zero trigger (§10.2)
     10. Disjoint interval union coverage & no-backfill Class A vs ex-post Class B separation (§4)
     11. Dual-version cache key separation & §10.4 pilot candidate admission gate
  - Part B (Real `hftbacktest==2.4.4` + `numpy` + `zstandard`, runs on Kaggle prior to conversion):
     12. End-to-end streaming `.tsv.zst` -> HBT `.npz` conversion & snapshot-boundary book parity
     13. Real `PowerProbQueueModel(2.0)` + `NoPartialFillExchange` queue & matching verification
         (steady-state queue preservation, interior cancel advance, 50-level boundary exit/re-entry
         `front_q_qty` clamp behavior, outage recovery, and realistic 1ms-latency in-flight fill during isolation)
     14. Strict 600s warmup & `eval_isolation_records=None` backward compatibility
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import sys
import tempfile
from typing import Any

SCRIPTS_DIR = Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

from bitget_isolation_v3 import (
    PILOT_CANDIDATE_STATUS,
    BitgetCausalExecutionIsolator,
    build_causal_events_from_bitget_cache,
    build_class_b_eval_isolation_windows,
    compare_binance_causal_vs_audit_gaps,
    compare_full_vs_compressed_class_a,
    compute_union_coverage_stats,
    extract_binance_causal_meta_events,
    extract_books50_frames_from_hbt,
    merge_disjoint_intervals,
    replay_causal_event_stream,
    replay_causal_isolator_from_full_cache,
    verify_bitget_cache_admission,
    verify_causal_prefix_invariance,
    verify_end_to_end_causal_prefix_invariance,
)
from tokyo_l2_bitget_stream_convert_v3 import (
    CONVERTER_VERSION,
    ORIGINAL_FROZEN_CONVERTER_SHA256,
    bitget_v3_converter_sha256,
    diff_books50_snapshot,
    evaluate_switch_continuity,
    parse_and_validate_bitget_trades,
    validate_bitget_books1_item,
    validate_bitget_books50_snapshot,
    verify_original_frozen_converter_sha256,
)
from tokyo_l2_bt_cache import compute_exchange_cache_key

NS = 1_000_000_000
MS = 1_000_000


def _apply_delta_book(
    book: dict[float, float],
    updates: list[tuple[float, float]],
) -> dict[float, float]:
    out = dict(book)
    for px, qty in updates:
        if qty <= 0.0:
            out.pop(px, None)
        else:
            out[px] = qty
    return out


# ==============================================================================
# Part A: Pure-Python Unit Tests
# ==============================================================================

def test_01_frozen_hash_and_v3_hash() -> dict[str, Any]:
    frozen = verify_original_frozen_converter_sha256(SCRIPTS_DIR)
    assert frozen == ORIGINAL_FROZEN_CONVERTER_SHA256
    v3_sha = bitget_v3_converter_sha256(SCRIPTS_DIR)
    assert v3_sha != frozen
    assert len(v3_sha) == 64
    # Deterministic
    assert bitget_v3_converter_sha256(SCRIPTS_DIR) == v3_sha
    return {"frozen_sha256": frozen, "bitget_v3_sha256": v3_sha}


def test_02_identical_snapshots_zero_diff() -> dict[str, Any]:
    bids = {60000.0 - i * 0.1: 1.0 + 0.01 * i for i in range(50)}
    asks = {60000.1 + i * 0.1: 2.0 + 0.01 * i for i in range(50)}
    bu, au, st = diff_books50_snapshot(bids, asks, dict(bids), dict(asks))
    assert bu == [] and au == [], f"expected empty diff, got {len(bu)}/{len(au)}"
    assert sum(st.values()) == 0
    return {"identical_diff_events": 0}


def test_03_add_inc_dec_del_exact_reconstruction() -> dict[str, Any]:
    b0 = {100.0: 5.0, 99.9: 4.0, 99.8: 3.0, 99.7: 2.0}
    a0 = {100.1: 5.0, 100.2: 4.0, 100.3: 3.0, 100.4: 2.0}
    # Add 100.05 (wait keep 0.1 tick: add 99.6, inc 100.0, dec 99.9, del interior 99.8)
    b1 = {100.0: 7.0, 99.9: 1.5, 99.7: 2.0, 99.6: 8.0}
    # Add 100.5, inc 100.1, dec 100.2, del interior 100.3
    a1 = {100.1: 9.0, 100.2: 1.0, 100.4: 2.0, 100.5: 6.0}
    bu, au, st = diff_books50_snapshot(b0, a0, b1, a1)
    assert _apply_delta_book(b0, bu) == b1
    assert _apply_delta_book(a0, au) == a1
    assert st["bid_added"] == 1 and st["bid_qty_increased"] == 1 and st["bid_qty_decreased"] == 1
    assert st["bid_removed"] == 1 and st["interior_zeros_bid"] == 1 and st["boundary_exit_zeros_bid"] == 0
    assert st["ask_added"] == 1 and st["ask_qty_increased"] == 1 and st["ask_qty_decreased"] == 1
    assert st["ask_removed"] == 1 and st["interior_zeros_ask"] == 1 and st["boundary_exit_zeros_ask"] == 0
    # Unchanged levels (99.7 and 100.4) must NOT appear in updates
    assert all(px != 99.7 for px, _ in bu)
    assert all(px != 100.4 for px, _ in au)
    return {"bid_updates": len(bu), "ask_updates": len(au)}


def test_04_50level_boundary_exit_and_reentry() -> dict[str, Any]:
    # 50 bid levels: 60000.0 down to 59995.1; 50 ask levels: 60000.1 up to 60005.0
    b0 = {round(60000.0 - 0.1 * i, 1): 1.0 for i in range(50)}
    a0 = {round(60000.1 + 0.1 * i, 1): 1.0 for i in range(50)}
    # Price shifts UP by 2 ticks: 60000.2, 60000.1 enter top bids; 59995.2, 59995.1 EXIT bottom 50-level boundary
    b1 = {round(60000.2 - 0.1 * i, 1): 1.0 for i in range(50)}
    a1 = {round(60000.3 + 0.1 * i, 1): 1.0 for i in range(50)}

    exited_b: set[float] = set()
    exited_a: set[float] = set()
    bu1, au1, st1 = diff_books50_snapshot(b0, a0, b1, a1, exited_bid_prices=exited_b, exited_ask_prices=exited_a)
    assert _apply_delta_book(b0, bu1) == b1
    assert _apply_delta_book(a0, au1) == a1
    assert st1["boundary_exit_zeros_bid"] == 2 and st1["interior_zeros_bid"] == 0
    assert st1["interior_zeros_ask"] == 2 and st1["boundary_exit_zeros_ask"] == 0
    assert exited_b == {59995.1, 59995.2}

    # Price shifts BACK DOWN by 2 ticks: 59995.2, 59995.1 RE-ENTER bid 50-level boundary;
    # 60005.1, 60005.2 EXIT top ask 50-level boundary
    bu2, au2, st2 = diff_books50_snapshot(b1, a1, b0, a0, exited_bid_prices=exited_b, exited_ask_prices=exited_a)
    assert _apply_delta_book(b1, bu2) == b0
    assert _apply_delta_book(a1, au2) == a0
    assert st2["boundary_reentry_bid"] == 2
    assert st2["boundary_exit_zeros_ask"] == 2
    assert len(exited_b) == 0 and exited_a == {60005.1, 60005.2}
    return {"exit_reentry_verified": True}


def test_05_invalid_books50_and_books1_guardrails() -> dict[str, Any]:
    # books50 invalid cases
    assert validate_bitget_books50_snapshot([], [["100.1", "1"]])[2] == "bids:empty_side"
    assert validate_bitget_books50_snapshot([["100.0", "1"]], [])[2] == "asks:empty_side"
    assert validate_bitget_books50_snapshot([["100.0", "0"]], [["100.1", "1"]])[2] == "bids:zero_qty_in_snapshot"
    assert validate_bitget_books50_snapshot([["-1", "1"]], [["100.1", "1"]])[2] == "bids:price_non_positive_value"
    assert validate_bitget_books50_snapshot([["100.1", "1"]], [["100.1", "1"]])[2] == "crossed_snapshot_book"
    assert validate_bitget_books50_snapshot([["100.2", "1"]], [["100.1", "1"]])[2] == "crossed_snapshot_book"
    assert validate_bitget_books50_snapshot([["NaN", "1"]], [["100.1", "1"]])[2] == "bids:price_non_finite"
    b_ok, a_ok, err_ok = validate_bitget_books50_snapshot([["100.0", "2.5"]], [["100.1", "3.0"]])
    assert err_ok is None and b_ok == {100.0: 2.5} and a_ok == {100.1: 3.0}

    # books1 invalid cases (§3.2)
    assert validate_bitget_books1_item({"b": [], "a": [["100.1", "1"]]}, 1000)[1] == "empty_bid_side"
    assert validate_bitget_books1_item({"b": [["100.0", "0"]], "a": [["100.1", "1"]]}, 1000)[1] == "bid_qty_non_positive_value"
    assert validate_bitget_books1_item({"b": [["100.0", "1"]], "a": [["100.1", "0"]]}, 1000)[1] == "ask_qty_non_positive_value"
    assert validate_bitget_books1_item({"b": [["0", "1"]], "a": [["100.1", "1"]]}, 1000)[1] == "bid_px_non_positive_value"
    assert validate_bitget_books1_item({"b": [["100.1", "1"]], "a": [["100.1", "1"]]}, 1000)[1] == "crossed_bbo"
    assert validate_bitget_books1_item({"b": [["100.2", "1"]], "a": [["100.1", "1"]]}, 1000)[1] == "crossed_bbo"
    p_ok, e_ok = validate_bitget_books1_item({"b": [["100.0", "1.5"]], "a": [["100.1", "2.0"]], "ts": "12345"}, 1000)
    assert e_ok is None and p_ok is not None and p_ok["mid_px"] == 100.05 and p_ok["exch_ts_ns"] == 12345 * MS
    return {"guardrails_verified": True}


def test_06_switch_continuity_policy() -> dict[str, Any]:
    prev = {"boot_id": "b1", "conn_id": "A", "epoch": 1, "seq": 100, "last_exch_ts_ns": 10 * NS, "last_local_ts_ns": 10 * NS}
    # Planned switch with monotonic exch_ts/seq and 50ms gap -> continuity preserved
    ok1, r1 = evaluate_switch_continuity(
        prev, next_boot="b1", next_conn="B", next_epoch=2, next_seq=101,
        next_exch_ts_ns=10 * NS + 50 * MS, next_local_ts_ns=10 * NS + 50 * MS,
        pending_switch_meta={"wall_ns": 10 * NS + 20 * MS, "planned": True, "reason": "planned_rotation"},
    )
    assert ok1 is True and r1 == "planned_switch_continuity_verified"
    # Unplanned switch -> re-anchor
    ok2, _ = evaluate_switch_continuity(
        prev, next_boot="b1", next_conn="B", next_epoch=2, next_seq=101,
        next_exch_ts_ns=10 * NS + 50 * MS, next_local_ts_ns=10 * NS + 50 * MS,
        pending_switch_meta={"wall_ns": 10 * NS + 20 * MS, "planned": False, "reason": "ws_read_error"},
    )
    assert ok2 is False
    # Planned switch but gap > 500ms -> re-anchor
    ok3, _ = evaluate_switch_continuity(
        prev, next_boot="b1", next_conn="B", next_epoch=2, next_seq=101,
        next_exch_ts_ns=10 * NS + 800 * MS, next_local_ts_ns=10 * NS + 800 * MS,
        pending_switch_meta={"wall_ns": 10 * NS + 20 * MS, "planned": True, "reason": "planned_rotation"},
    )
    assert ok3 is False
    # Sequence regression -> re-anchor
    ok4, _ = evaluate_switch_continuity(
        prev, next_boot="b1", next_conn="B", next_epoch=2, next_seq=99,
        next_exch_ts_ns=10 * NS + 50 * MS, next_local_ts_ns=10 * NS + 50 * MS,
        pending_switch_meta={"wall_ns": 10 * NS + 20 * MS, "planned": True, "reason": "planned_rotation"},
    )
    assert ok4 is False
    # Unannounced connection change -> re-anchor
    ok5, _ = evaluate_switch_continuity(
        prev, next_boot="b1", next_conn="B", next_epoch=2, next_seq=101,
        next_exch_ts_ns=10 * NS + 50 * MS, next_local_ts_ns=10 * NS + 50 * MS,
        pending_switch_meta=None,
    )
    assert ok5 is False
    return {"switch_policy_cases_passed": 5}


def test_07_public_trade_special_flag_fail_closed() -> dict[str, Any]:
    clean_obj = {
        "ts": "10000",
        "data": [
            {"i": "1", "T": "10000", "S": "buy", "p": "60000.1", "v": "0.01", "isRPI": False},
            {"i": "2", "T": "10001", "S": "sell", "p": "60000.0", "v": "0.02", "isRPI": "no"},
        ],
    }
    p, v = parse_and_validate_bitget_trades(clean_obj, 10_050 * MS, "BTCUSDT")
    assert len(p) == 2 and len(v) == 0

    bad_obj = {
        "ts": "10000",
        "data": [
            {"i": "3", "T": "10000", "S": "buy", "p": "60000.1", "v": "0.01", "isRPI": True},
            {"i": "4", "T": "10001", "S": "sell", "p": "60000.0", "v": "0.02"},  # missing isRPI
        ],
    }
    p2, v2 = parse_and_validate_bitget_trades(bad_obj, 10_050 * MS, "BTCUSDT")
    assert len(p2) == 0 and len(v2) == 2
    return {"special_trade_guard_verified": True}


def test_08_and_09_causal_prefix_invariance_and_silent_timeout() -> dict[str, Any]:
    t0 = 1_795_824_000 * NS
    t1 = t0 + 120 * NS
    events: list[dict[str, Any]] = []

    # Normal startup ticks 0..10s every 100ms for both books50 and books1
    for i in range(100):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})

    # Scenario 1 (§10.2): books1 keeps updating every 100ms during [10s, 14s], while books50 is SILENT!
    # At timeout = 1500ms, Class A MUST trigger at EXACTLY last_books50 (9.9s) + 1.5s = 11.4s!
    for i in range(100, 140):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
    # books50 resumes fresh at 14.0s -> recovery buffer 1000ms -> ends at 15.0s
    for i in range(140, 250):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})

    # Scenario 2 (§10.2): during [25s, 45s], books50 updates normally, while books1 is silent AND publicTrade is silent!
    # MUST NOT trigger execution isolation!
    events.append({"kind": "publicTrade", "wall_ns": t0 + 24_900 * MS, "exch_ts_ns": t0 + 24_880 * MS})
    for i in range(250, 450):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
    # Resume books1 & publicTrade at 45s
    events.append({"kind": "publicTrade", "wall_ns": t0 + 45_000 * MS, "exch_ts_ns": t0 + 44_980 * MS})
    for i in range(450, 550):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})

    # Scenario 3: Stale burst at 55.0s (lag = 2500ms), draining until 58.0s (fresh lag = 30ms) -> ends at 59.0s
    events.append({"kind": "books50", "wall_ns": t0 + 55_000 * MS, "exch_ts_ns": t0 + 52_500 * MS, "valid": True})
    events.append({"kind": "books1", "wall_ns": t0 + 55_000 * MS, "exch_ts_ns": t0 + 52_500 * MS, "valid": True})
    events.append({"kind": "books50", "wall_ns": t0 + 56_000 * MS, "exch_ts_ns": t0 + 54_800 * MS, "valid": True})
    events.append({"kind": "books1", "wall_ns": t0 + 56_000 * MS, "exch_ts_ns": t0 + 54_800 * MS, "valid": True})
    events.append({"kind": "books50", "wall_ns": t0 + 57_000 * MS, "exch_ts_ns": t0 + 56_800 * MS, "valid": True})  # lag 200ms > 100ms fresh
    events.append({"kind": "books1", "wall_ns": t0 + 57_000 * MS, "exch_ts_ns": t0 + 56_800 * MS, "valid": True})
    events.append({"kind": "books50", "wall_ns": t0 + 58_000 * MS, "exch_ts_ns": t0 + 57_970 * MS, "valid": True})  # lag 30ms <= 100ms fresh!
    events.append({"kind": "books1", "wall_ns": t0 + 58_000 * MS, "exch_ts_ns": t0 + 57_970 * MS, "valid": True})
    for i in range(581, 800):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})

    # Scenario 4: Planned DEPTH_UNAVAILABLE at 80.0s, recovered at 80.08s -> 500ms planned buffer -> ends at 80.58s
    events.append({"kind": "bitget_meta", "wall_ns": t0 + 80_000 * MS, "event": "DEPTH_UNAVAILABLE", "planned": True, "reason": "planned_rotation"})
    events.append({"kind": "books50", "wall_ns": t0 + 80_080 * MS, "exch_ts_ns": t0 + 80_060 * MS, "valid": True, "is_reanchor": True})
    for i in range(802, 1200):
        ts = t0 + i * 100 * MS
        events.append({"kind": "books50", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})
        events.append({"kind": "books1", "wall_ns": ts, "exch_ts_ns": ts - 20 * MS, "valid": True})

    tuples, recs, iso = replay_causal_event_stream(
        events,
        day_start_ns=t0,
        day_end_ns=t1,
        books50_silent_timeout_ns=1_500 * MS,
        stale_lag_ns=1_000 * MS,
        fresh_lag_ns=100 * MS,
        unplanned_recovery_ns=1_000 * MS,
        planned_recovery_ns=500 * MS,
    )
    assert len(tuples) == 3, f"expected exactly 3 Class A windows, got {len(tuples)}: {recs}"
    # Window 0: books50-only silent timeout at 9.9s + 1.5s = 11.4s -> recovers at 14.0s + 1.0s = 15.0s
    assert recs[0]["start_ns"] == t0 + 11_400 * MS
    assert recs[0]["end_ns"] == t0 + 15_000 * MS
    assert recs[0]["joint_silence_diag"] == "books50_only_silent_while_books1_live"
    assert recs[0]["books50_silent_timeout_triggered"] is True
    # Window 1: stale burst at 55.0s -> fresh at 58.0s + 1.0s = 59.0s
    assert recs[1]["start_ns"] == t0 + 55_000 * MS
    assert recs[1]["end_ns"] == t0 + 59_000 * MS
    # Window 2: planned rotation at 80.0s -> fresh at 80.08s + 0.5s = 80.58s
    assert recs[2]["start_ns"] == t0 + 80_000 * MS
    assert recs[2]["end_ns"] == t0 + 80_580 * MS
    assert recs[2]["only_planned"] is True
    # books1-only silence during [25s, 45s] did NOT trigger any window, only diagnostic counter
    assert iso.diagnostic_books1_only_silences == 1

    # Strict prefix-invariance test across 40 dense cutoffs spanning before/during/after every window
    cutoffs = [t0 + k * 2_000 * MS for k in range(1, 60)] + [
        t0 + 11_399 * MS, t0 + 11_400 * MS, t0 + 11_401 * MS,
        t0 + 14_000 * MS, t0 + 14_999 * MS, t0 + 15_000 * MS,
        t0 + 55_000 * MS, t0 + 57_999 * MS, t0 + 58_000 * MS, t0 + 59_000 * MS,
        t0 + 80_000 * MS, t0 + 80_080 * MS, t0 + 80_580 * MS,
    ]
    pi = verify_causal_prefix_invariance(
        events, cutoffs, day_start_ns=t0, day_end_ns=t1,
        books50_silent_timeout_ns=1_500 * MS,
        stale_lag_ns=1_000 * MS,
        fresh_lag_ns=100 * MS,
        unplanned_recovery_ns=1_000 * MS,
        planned_recovery_ns=500 * MS,
    )
    assert pi["prefix_invariance_verified"] is True
    return {"class_a_windows": len(tuples), "prefix_cutoffs_checked": pi["cutoffs_checked"]}


def test_10_union_coverage_and_class_b_backdating() -> dict[str, Any]:
    t0 = 1_795_824_000 * NS
    t1 = t0 + 100 * NS
    # Overlapping intervals: [10s, 20s) and [15s, 25s) -> union MUST be 15s, NOT 20s!
    ov = [(t0 + 10 * NS, t0 + 20 * NS), (t0 + 15 * NS, t0 + 25 * NS)]
    st = compute_union_coverage_stats(ov, day_start_ns=t0, day_end_ns=t1, session_start_ns=t0, session_end_ns=t1)
    assert st["disjoint_window_count_day"] == 1
    assert math.isclose(st["union_isolated_s_day"], 15.0, abs_tol=1e-9)
    assert math.isclose(st["effective_coverage_day"], 0.85, abs_tol=1e-9)

    # Class B back-dates silent stall start to prev_wall_ns (9.9s) while Class A started at 11.4s
    class_a_recs = [{
        "index": 0, "start_ns": t0 + 11_400 * MS, "end_ns": t0 + 15_000 * MS,
        "channels": ["bitget_v3:books50"], "sources": ["causal:bitget_v3:books50:silent_timeout"],
        "any_unplanned": True,
    }]
    sr = {
        "causal_feed_telemetry": {
            "books50_gaps_ge_500ms": [{
                "prev_wall_ns": t0 + 9_900 * MS,
                "wall_ns": t0 + 14_000 * MS,
                "dt_ms": 4100.0,
            }]
        },
        "depth_unavailable_intervals": [],
        "books1_guardrail_audit": {"invalid_intervals": []},
    }
    b_tup, b_recs = build_class_b_eval_isolation_windows(
        class_a_records=class_a_recs,
        stream_report=sr,
        audit_gap_rows=[],
        date_utc="2026-11-28",
        base_symbol="BTC",
        day_start_ns=t0,
        day_end_ns=t1,
        books50_silent_timeout_ns=1_500 * MS,
    )
    assert len(b_tup) == 1
    assert b_tup[0] == (t0 + 9_900 * MS, t0 + 15_000 * MS)
    assert b_tup[0][0] < class_a_recs[0]["start_ns"]  # Class B strictly back-dated relative to causal Class A
    return {"union_coverage_verified": True, "class_b_backdate_ms": round((class_a_recs[0]["start_ns"] - b_tup[0][0]) / 1e6, 1)}


def test_11_dual_version_cache_keys_and_pilot_admission_gate() -> dict[str, Any]:
    frozen_sha = verify_original_frozen_converter_sha256(SCRIPTS_DIR)
    v3_sha = bitget_v3_converter_sha256(SCRIPTS_DIR)
    k_bin = compute_exchange_cache_key(
        exchange="binance_futures", cache_role="signal_bbo", base_symbol="BTC", date_utc="2026-11-28",
        source_sha256="a" * 64, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
        contract_spec_sha256="", tier="formal",
    )
    k_bg_v3 = compute_exchange_cache_key(
        exchange="bitget_v3", cache_role="maker_market", base_symbol="BTC", date_utc="2026-11-28",
        source_sha256="b" * 64, converter_sha256=v3_sha, converter_version=CONVERTER_VERSION,
        contract_spec_sha256="c" * 64, tier="formal",
    )
    k_bg_old = compute_exchange_cache_key(
        exchange="bitget_v3", cache_role="maker_market", base_symbol="BTC", date_utc="2026-11-28",
        source_sha256="b" * 64, converter_sha256=frozen_sha, converter_version="stream_convert_v3_v2",
        contract_spec_sha256="c" * 64, tier="formal",
    )
    assert k_bg_v3 != k_bg_old and k_bg_v3 != k_bin

    cand_manifest = {
        "exchange": "bitget_v3",
        "cache_role": "maker_market",
        "converter_version": CONVERTER_VERSION,
        "date_utc": "2026-11-28",
        "cache_key": k_bg_v3,
        "eligibility_status": PILOT_CANDIDATE_STATUS,
    }
    adm_manifest = {
        "admission_state": PILOT_CANDIDATE_STATUS,
        "formal_batch_allowed": False,
        "date_utc": "2026-11-28",
        "cache_key": k_bg_v3,
        "authorized_entrypoints": ["kaggle/tasks/bitget_pilot_replay.py"],
    }
    # Formal batch entry point MUST reject unapproved pilot candidate (§10.4)
    ok_formal, r_formal = verify_bitget_cache_admission(cand_manifest, allow_pilot_candidate=False)
    assert ok_formal is False and "rejected_by_formal_batch" in r_formal
    # Pilot entry with wrong entrypoint MUST reject
    ok_wrong_ep, _ = verify_bitget_cache_admission(
        cand_manifest, allow_pilot_candidate=True, admission_manifest=adm_manifest,
        entrypoint_name="kaggle/tasks/bybit_empirical_batch.py",
    )
    assert ok_wrong_ep is False
    # Pilot entry with exact authorized manifest & entrypoint MUST pass
    ok_pilot, r_pilot = verify_bitget_cache_admission(
        cand_manifest, allow_pilot_candidate=True, admission_manifest=adm_manifest,
        entrypoint_name="kaggle/tasks/bitget_pilot_replay.py",
    )
    assert ok_pilot is True and r_pilot == "bitget_pilot_candidate_explicitly_authorized"
    return {"formal_rejection_verified": True, "pilot_auth_verified": True}


# ==============================================================================
# Part B: Real hftbacktest==2.4.4 Queue, Matching, Streaming & Replay Tests
# ==============================================================================

def _has_hft_env() -> bool:
    try:
        import hftbacktest  # noqa: F401
        import numpy  # noqa: F401
        import zstandard  # noqa: F401
        return True
    except ImportError:
        return False


def _make_hbt_asset(hbt_path: Path, *, tick: float = 0.1, lot: float = 0.0001, ctval: float = 1.0,
                    entry_lat_ns: int = 1_000_000, resp_lat_ns: int = 1_000_000,
                    roi_low: float = 59900.0, roi_high: float = 60100.0):
    from hftbacktest import BacktestAsset
    return (
        BacktestAsset()
        .data([str(hbt_path)])
        .linear_asset(ctval)
        .constant_order_latency(entry_lat_ns, resp_lat_ns)
        .power_prob_queue_model(2.0)
        .no_partial_fill_exchange()
        .trading_value_fee_model(0.0, 0.0)
        .tick_size(tick)
        .lot_size(lot)
        .roi_lb(roi_low)
        .roi_ub(roi_high)
        .last_trades_capacity(20_000)
    )


def test_12_hbt_streaming_converter_and_book_parity() -> dict[str, Any]:
    """End-to-end `.tsv.zst` -> `BitgetSnapshotDiffStreamConverter` -> real HBT book parity check."""
    import numpy as np
    import zstandard as zstd
    from hftbacktest import ROIVectorMarketDepthBacktest
    from hftbacktest.data.validation import validate_event_order
    from tokyo_l2_bitget_stream_convert_v3 import BitgetSnapshotDiffStreamConverter

    base_wall = 1_795_824_000 * NS  # 2026-11-28T00:00:00Z
    rows_tsv: list[tuple[int, int, str, int, int, str, str]] = []
    rx = 1
    expected_books: list[tuple[int, dict[float, float], dict[float, float]]] = []

    def add_line(wall_ns: int, conn: str, epoch: int, kind: str, payload: dict[str, Any]) -> None:
        nonlocal rx
        rows_tsv.append((wall_ns, wall_ns - base_wall + 1000, conn, epoch, rx, kind, json.dumps(payload, separators=(",", ":"))))
        rx += 1

    def snap_payload(ts_ms: int, seq: int, bids: list[list[str]], asks: list[list[str]]) -> dict[str, Any]:
        return {
            "action": "snapshot",
            "arg": {"topic": "books50", "symbol": "BTCUSDT"},
            "ts": str(ts_ms),
            "data": [{"ts": str(ts_ms), "seq": seq, "b": bids, "a": asks}],
        }

    # 1. Initial 50-level snapshot
    b0 = [[f"{60000.0 - 0.1 * i:.1f}", f"{1.0 + 0.1 * (i % 5):.2f}"] for i in range(50)]
    a0 = [[f"{60000.1 + 0.1 * i:.1f}", f"{1.0 + 0.1 * (i % 5):.2f}"] for i in range(50)]
    t = base_wall + 10 * MS
    add_line(t, "A", 1, "DATA", snap_payload((t - 5 * MS) // MS, 100, b0, a0))
    expected_books.append((t, {float(p): float(q) for p, q in b0}, {float(p): float(q) for p, q in a0}))

    # 2. Identical consecutive snapshot -> 0 diff events
    t = base_wall + 100 * MS
    add_line(t, "A", 1, "DATA", snap_payload((t - 5 * MS) // MS, 101, b0, a0))
    expected_books.append((t, {float(p): float(q) for p, q in b0}, {float(p): float(q) for p, q in a0}))

    # 3. Duplicate seq & out-of-order exch_ts snapshot -> skipped cleanly
    add_line(base_wall + 110 * MS, "A", 1, "DATA", snap_payload((t - 5 * MS) // MS, 101, b0, a0))
    add_line(base_wall + 120 * MS, "A", 1, "DATA", snap_payload((t - 50 * MS) // MS, 102, b0, a0))

    # 4. Level add/inc/dec/del + 50-level boundary shift up 1 tick
    b1 = [[f"{60000.1 - 0.1 * i:.1f}", f"{2.0 if i == 1 else (1.0 + 0.1 * (i % 5)):.2f}"] for i in range(50)]
    a1 = [[f"{60000.2 + 0.1 * i:.1f}", f"{1.5 if i == 0 else (1.0 + 0.1 * (i % 5)):.2f}"] for i in range(50)]
    t = base_wall + 200 * MS
    add_line(t, "A", 1, "DATA", snap_payload((t - 5 * MS) // MS, 103, b1, a1))
    expected_books.append((t, {float(p): float(q) for p, q in b1}, {float(p): float(q) for p, q in a1}))

    # 5. Valid books1, then invalid zero-qty books1, then crossed books1, then valid recovery books1
    add_line(base_wall + 210 * MS, "A", 1, "DATA", {"arg": {"topic": "books1", "symbol": "BTCUSDT"}, "data": [{"ts": str((base_wall + 205 * MS) // MS), "b": [["60000.1", "1.0"]], "a": [["60000.2", "1.0"]]}]})
    add_line(base_wall + 220 * MS, "A", 1, "DATA", {"arg": {"topic": "books1", "symbol": "BTCUSDT"}, "data": [{"ts": str((base_wall + 215 * MS) // MS), "b": [["60000.1", "0"]], "a": [["60000.2", "1.0"]]}]})
    add_line(base_wall + 230 * MS, "A", 1, "DATA", {"arg": {"topic": "books1", "symbol": "BTCUSDT"}, "data": [{"ts": str((base_wall + 225 * MS) // MS), "b": [["60000.3", "1.0"]], "a": [["60000.2", "1.0"]]}]})
    add_line(base_wall + 240 * MS, "A", 1, "DATA", {"arg": {"topic": "books1", "symbol": "BTCUSDT"}, "data": [{"ts": str((base_wall + 235 * MS) // MS), "b": [["60000.1", "1.5"]], "a": [["60000.2", "1.2"]]}]})

    # 6. Clean trades + duplicate trade + late post-reconnect backfill trade (exch_ts reversal)
    add_line(base_wall + 250 * MS, "A", 1, "DATA", {"arg": {"topic": "publicTrade", "symbol": "BTCUSDT"}, "data": [{"i": "T1", "T": str((base_wall + 245 * MS) // MS), "S": "buy", "p": "60000.2", "v": "0.01", "isRPI": False}]})
    add_line(base_wall + 260 * MS, "A", 1, "DATA", {"arg": {"topic": "publicTrade", "symbol": "BTCUSDT"}, "data": [{"i": "T2", "T": str((base_wall + 255 * MS) // MS), "S": "sell", "p": "60000.1", "v": "0.02", "isRPI": False}]})

    # 7. Planned switch WITH continuity (no DEPTH_UNAVAILABLE, gap 50ms) -> preserves continuous book
    add_line(base_wall + 270 * MS, "B", 2, "META", {"event": "SWITCH", "symbol": "ALL", "planned": True, "reason": "planned_rotation", "from": "A", "to": "B"})
    t = base_wall + 300 * MS
    add_line(t, "B", 2, "DATA", snap_payload((t - 5 * MS) // MS, 104, b0, a0))
    expected_books.append((t, {float(p): float(q) for p, q in b0}, {float(p): float(q) for p, q in a0}))

    # 8. Unplanned DEPTH_UNAVAILABLE + recovery snapshot + post-reconnect backfill trade
    add_line(base_wall + 400 * MS, "B", 2, "META", {"event": "DEPTH_UNAVAILABLE", "symbol": "BTCUSDT", "planned": False, "reason": "ws_read_error"})
    t = base_wall + 600 * MS
    add_line(t, "A", 3, "DATA", snap_payload((t - 5 * MS) // MS, 200, b1, a1))
    expected_books.append((t, {float(p): float(q) for p, q in b1}, {float(p): float(q) for p, q in a1}))
    # Post-reconnect backfill trade (earlier exch_ts = base_wall + 550ms)
    add_line(base_wall + 620 * MS, "A", 3, "DATA", {"arg": {"topic": "publicTrade", "symbol": "BTCUSDT"}, "data": [{"i": "T3", "T": str((base_wall + 550 * MS) // MS), "S": "buy", "p": "60000.2", "v": "0.01", "isRPI": False}]})

    with tempfile.TemporaryDirectory(prefix="bitget_v3_test_") as td:
        tdir = Path(td)
        dpath = tdir / "2026-11-28T0000Z__boot1__part0.tsv.zst"
        mpath = tdir / "2026-11-28T0000Z__boot1__part0.manifest.json"
        raw_bytes = ("\n".join("\t".join(map(str, r)) for r in rows_tsv) + "\n").encode("utf-8")
        cctx = zstd.ZstdCompressor()
        comp = cctx.compress(raw_bytes)
        dpath.write_bytes(comp)
        mf = {
            "exchange": "bitget_v3",
            "date_utc": "2026-11-28",
            "hour_utc": "00",
            "minute_utc": "00",
            "partition_minutes": 15,
            "window_id": "2026-11-28T00:00Z",
            "planned_start_wall_ns": base_wall,
            "planned_end_wall_ns": base_wall + 15 * 60 * NS,
            "start_wall_ns": rows_tsv[0][0],
            "end_wall_ns": rows_tsv[-1][0],
            "boot_id": "boot1",
            "file_name": dpath.name,
            "bytes": len(comp),
            "sha256": hashlib.sha256(comp).hexdigest(),
            "lines": len(rows_tsv),
            "first_rx_seq": 1,
            "last_rx_seq": len(rows_tsv),
            "late_frames_accepted": 0,
            "local_loss_lines": 0,
            "late_frames_rejected": 0,
        }
        mpath.write_text(json.dumps(mf), encoding="utf-8")

        conv = BitgetSnapshotDiffStreamConverter("BTC")
        conv.process_partition(dpath, mpath, tdir / "parts")
        rep = conv.finalize(tdir / "parts", tdir / "out", None, "2026-11-28")
        assert rep["status"] == "ok", f"expected ok, got {rep['status']} failed={rep['failed_items']}"
        assert rep["snapshot_diff_audit"]["books50_anchor_snapshots"] == 2
        assert rep["snapshot_diff_audit"]["books50_identical_frames_zero_diff"] == 1
        assert rep["snapshot_diff_audit"]["switch_continuity_preserved"] == 1
        assert rep["snapshot_diff_audit"]["books50_parity_checks_failed"] == 0
        assert rep["books1_guardrail_audit"]["valid_frames"] == 2
        assert rep["books1_guardrail_audit"]["invalid_frames"] == 2
        assert len(rep["books1_guardrail_audit"]["invalid_intervals"]) == 1
        assert rep["trade_audit"]["trades_emitted"] == 3

        hbt_npz = tdir / "out" / "bitget_v3_l2_BTC_20261128.npz"
        with np.load(hbt_npz, allow_pickle=False) as zh:
            validate_event_order(zh["data"])

        # Replay in REAL hftbacktest 2.4.4 and assert EXACT level-by-level parity at EVERY snapshot boundary!
        engine = ROIVectorMarketDepthBacktest([_make_hbt_asset(hbt_npz)])
        try:
            assert engine.elapse(0) == 0
            for snap_ts, exp_b, exp_a in expected_books:
                dt = snap_ts - engine.current_timestamp
                if dt > 0:
                    assert engine.elapse(dt) == 0
                d = engine.depth(0)
                assert d.best_bid_tick == round(max(exp_b) / 0.1)
                assert d.best_ask_tick == round(min(exp_a) / 0.1)
                for px, qty in exp_b.items():
                    got = d.bid_qty_at_tick(round(px / 0.1))
                    assert math.isclose(got, qty, abs_tol=1e-9), f"bid mismatch at {px}: {got} != {qty}"
                for px, qty in exp_a.items():
                    got = d.ask_qty_at_tick(round(px / 0.1))
                    assert math.isclose(got, qty, abs_tol=1e-9), f"ask mismatch at {px}: {got} != {qty}"
                # Check NO stale residual levels outside exp_b/exp_a
                min_b_tick = round(min(exp_b) / 0.1)
                for t_out in range(min_b_tick - 5, min_b_tick):
                    assert d.bid_qty_at_tick(t_out) == 0.0, f"stale residual bid at tick {t_out}"
                max_a_tick = round(max(exp_a) / 0.1)
                for t_out in range(max_a_tick + 1, max_a_tick + 6):
                    assert d.ask_qty_at_tick(t_out) == 0.0, f"stale residual ask at tick {t_out}"
        finally:
            engine.close()

    return {"hbt_streaming_parity_snapshots_verified": len(expected_books)}


def test_13_hbt_queue_matching_and_boundary_semantics() -> dict[str, Any]:
    """Real `hftbacktest==2.4.4` `PowerProbQueueModel(2.0)` + `NoPartialFillExchange` queue tests (§5 & §10.3)."""
    import numpy as np
    from hftbacktest import (
        BUY,
        BUY_EVENT,
        DEPTH_CLEAR_EVENT,
        DEPTH_EVENT,
        DEPTH_SNAPSHOT_EVENT,
        EXCH_EVENT,
        FILLED,
        GTX,
        LIMIT,
        LOCAL_EVENT,
        ROIVectorMarketDepthBacktest,
        SELL_EVENT,
        TRADE_EVENT,
        event_dtype,
    )
    from qa_convert import _order_and_validate_hbt_events

    t0 = 1_795_824_000 * NS

    def _run_queue_probe(raw_rows: list[tuple], submit_at_ns: int, submit_px: float,
                         cancel_at_ns: int | None = None, end_at_ns: int = 0) -> dict[str, Any]:
        # Trailing sentinel after end_at_ns ensures elapse(end_at_ns) returns 0 (not EndOfData=1)
        # while allowing all in-flight exchange order responses (1ms latency) to settle cleanly.
        sentinel_ts = end_at_ns + 50 * MS
        rows_with_sentinel = list(raw_rows) + [
            (DEPTH_EVENT | SELL_EVENT, sentinel_ts, sentinel_ts, 60000.1, 10.0, 0, 0, 0.0)
        ]
        arr = np.array(rows_with_sentinel, dtype=event_dtype)
        ordered, _ = _order_and_validate_hbt_events(
            arr, exchange="bitget_v3", symbol="BTC", date_utc="2026-11-28", stream_kind="test",
        )
        with tempfile.TemporaryDirectory(prefix="hbt_qtest_") as td:
            p = Path(td) / "test.npz"
            np.savez_compressed(p, data=ordered)
            eng = ROIVectorMarketDepthBacktest([_make_hbt_asset(p, entry_lat_ns=1 * MS, resp_lat_ns=1 * MS)])
            try:
                assert eng.elapse(0) == 0
                assert eng.elapse(submit_at_ns - eng.current_timestamp) == 0
                eng.submit_buy_order(0, 1001, submit_px, 0.001, GTX, LIMIT, False)
                if cancel_at_ns is not None:
                    assert eng.elapse(cancel_at_ns - eng.current_timestamp) == 0
                    eng.cancel(0, 1001, False)
                rc_end = eng.elapse(end_at_ns - eng.current_timestamp)
                assert rc_end == 0, f"unexpected elapse rc={rc_end} at end_at_ns={end_at_ns}"
                st = eng.state_values(0)
                filled = int(st.num_trades)
                fill_exch_ts = None
                it = eng.orders(0).values()
                while it.has_next():
                    o = it.get()
                    if o.status == FILLED:
                        fill_exch_ts = int(o.exch_timestamp)
                return {"filled": filled, "position": float(eng.position(0)), "fill_exch_ts": fill_exch_ts}
            finally:
                eng.close()

    # Sub-test A: Steady-state identical snapshots (0 diff rows) vs repeated cancels
    # Place buy order at 60000.0 with 10.0 BTC ahead; send 50 identical snapshots (0 diff rows), then 1.0 BTC sell trade -> MUST NOT fill!
    rows_steady = [
        (DEPTH_CLEAR_EVENT, t0, t0, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 60000.0, 10.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0, t0, 60000.1, 10.0, 0, 0, 0.0),
        # No events for identical snapshots -> trade of 1.0 BTC at 60000.0 should NOT fill (10.0 ahead)
        (TRADE_EVENT | SELL_EVENT, t0 + 100 * MS, t0 + 100 * MS, 60000.0, 1.0, 0, 0, 0.0),
    ]
    res_steady = _run_queue_probe(rows_steady, submit_at_ns=t0 + 10 * MS, submit_px=60000.0, end_at_ns=t0 + 150 * MS)
    assert res_steady["filled"] == 0, f"Steady-state false fill: {res_steady}"

    # Sub-test B: Interior qty decrease advances queue properly under Diff (10.0 -> 0.5 -> trade 1.0 fills!),
    # while naive DEPTH_CLEAR+SNAPSHOT loses prev_qty=10.0!
    rows_diff_cancel = [
        (DEPTH_CLEAR_EVENT, t0, t0, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 60000.0, 10.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0, t0, 60000.1, 10.0, 0, 0, 0.0),
        # Order acks at t0+11ms with front=10.0; then qty drops 10.0 -> 0.5 at t0+50ms
        (DEPTH_EVENT | BUY_EVENT, t0 + 50 * MS, t0 + 50 * MS, 60000.0, 0.5, 0, 0, 0.0),
        # Trade of 1.0 BTC at t0+100ms MUST fill because front <= 0.5
        (TRADE_EVENT | SELL_EVENT, t0 + 100 * MS, t0 + 100 * MS, 60000.0, 1.0, 0, 0, 0.0),
    ]
    res_diff_cancel = _run_queue_probe(rows_diff_cancel, submit_at_ns=t0 + 10 * MS, submit_px=60000.0, end_at_ns=t0 + 150 * MS)
    assert res_diff_cancel["filled"] == 1

    # Sub-test C (§10.3): Empirical confirmation of 50-level boundary exit (qty=0) -> re-entry (qty=10.0)
    # Order rests at 59995.0 with 10.0 BTC ahead; level exits visible 50 levels (qty=0.0 at t0+30ms)
    # then re-enters (qty=10.0 at t0+60ms); a tiny 0.01 BTC trade (<< 10.0 BTC) at t0+100ms fills it
    # because qty=0 clamped front_q_qty -> 0.0 in hftbacktest 2.4.4 ProbQueueModel::depth!
    rows_boundary = [
        (DEPTH_CLEAR_EVENT, t0, t0, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 60000.0, 10.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 59995.0, 10.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0, t0, 60000.1, 10.0, 0, 0, 0.0),
        (DEPTH_EVENT | BUY_EVENT, t0 + 30 * MS, t0 + 30 * MS, 59995.0, 0.0, 0, 0, 0.0),
        (DEPTH_EVENT | BUY_EVENT, t0 + 60 * MS, t0 + 60 * MS, 59995.0, 10.0, 0, 0, 0.0),
        (TRADE_EVENT | SELL_EVENT, t0 + 100 * MS, t0 + 100 * MS, 59995.0, 0.01, 0, 0, 0.0),
    ]
    res_boundary = _run_queue_probe(rows_boundary, submit_at_ns=t0 + 10 * MS, submit_px=59995.0, end_at_ns=t0 + 150 * MS)
    assert res_boundary["filled"] == 1, "Expected hftbacktest 2.4.4 front_q_qty clamp to 0 on qty=0 boundary exit"

    # Sub-test D (§4): In-flight fill during causal isolation with realistic 1ms cancel latency
    # Cancel requested at t0+50.0ms (reaches exchange at t0+51.0ms); sweep trade at t0+50.5ms MUST fill!
    rows_inflight = [
        (DEPTH_CLEAR_EVENT, t0, t0, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 60000.0, 0.001, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0, t0, 60000.1, 10.0, 0, 0, 0.0),
        (TRADE_EVENT | SELL_EVENT, t0 + 50_500_000, t0 + 50_500_000, 59999.9, 1.0, 0, 0, 0.0),
    ]
    res_inflight = _run_queue_probe(
        rows_inflight, submit_at_ns=t0 + 10 * MS, submit_px=60000.0,
        cancel_at_ns=t0 + 50 * MS, end_at_ns=t0 + 100 * MS,
    )
    assert res_inflight["filled"] == 1 and res_inflight["fill_exch_ts"] == t0 + 50_500_000

    # Same cancel at t0+50.0ms, but sweep trade at t0+52.0ms (AFTER 1ms cancel arrival at t0+51.0ms) -> MUST NOT fill!
    rows_cancelled = [
        (DEPTH_CLEAR_EVENT, t0, t0, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0, t0, 60000.0, 0.001, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0, t0, 60000.1, 10.0, 0, 0, 0.0),
        (TRADE_EVENT | SELL_EVENT, t0 + 52 * MS, t0 + 52 * MS, 59999.9, 1.0, 0, 0, 0.0),
    ]
    res_cancelled = _run_queue_probe(
        rows_cancelled, submit_at_ns=t0 + 10 * MS, submit_px=60000.0,
        cancel_at_ns=t0 + 50 * MS, end_at_ns=t0 + 100 * MS,
    )
    assert res_cancelled["filled"] == 0

    return {
        "steady_state_no_false_fill": True,
        "interior_cancel_queue_advance": True,
        "boundary_exit_qty0_front_clamp_confirmed": True,
        "inflight_fill_before_1ms_cancel_preserved": True,
        "cancelled_before_sweep_zero_fill": True,
    }


def test_11b_bitget_formal_admission_manifest_gate() -> dict[str, Any]:
    """Verify dedicated Bitget formal admission manifest authorizes 2026-11-28 without altering remote cache_manifest.json."""
    v3_sha = bitget_v3_converter_sha256(SCRIPTS_DIR)
    cand_manifest = {
        "exchange": "bitget_v3",
        "cache_role": "maker_market",
        "base_symbol": "BTC",
        "converter_version": CONVERTER_VERSION,
        "converter_sha256": v3_sha,
        "date_utc": "2026-11-28",
        "cache_key": "1561f1ae8e21513b6db3d27a",
        "eligibility_status": PILOT_CANDIDATE_STATUS,
    }
    formal_adm = {
        "schema": "bitget_formal_cache_admission_manifest_v1",
        "admission_state": "bitget_formal_approved",
        "formal_batch_allowed": True,
        "authorized_entrypoints": ["kaggle/tasks/bitget_7day_formal_replay.py"],
        "approved_caches": [{
            "exchange": "bitget_v3",
            "base_symbol": "BTC",
            "date_utc": "2026-11-28",
            "cache_key": "1561f1ae8e21513b6db3d27a",
            "converter_version": CONVERTER_VERSION,
            "converter_sha256": v3_sha,
        }],
    }
    # Without manifest, formal batch MUST still reject
    ok_no_man, _ = verify_bitget_cache_admission(cand_manifest, allow_pilot_candidate=False)
    assert ok_no_man is False
    # Wrong entrypoint MUST reject
    ok_bad_ep, _ = verify_bitget_cache_admission(
        cand_manifest, allow_pilot_candidate=False, admission_manifest=formal_adm,
        entrypoint_name="kaggle/tasks/bybit_empirical_batch.py",
    )
    assert ok_bad_ep is False
    # Wrong cache key MUST reject
    bad_key_man = dict(cand_manifest, cache_key="000000000000000000000000")
    ok_bad_key, _ = verify_bitget_cache_admission(
        bad_key_man, allow_pilot_candidate=False, admission_manifest=formal_adm,
        entrypoint_name="kaggle/tasks/bitget_7day_formal_replay.py",
    )
    assert ok_bad_key is False
    # Exact match MUST pass
    ok_good, reason = verify_bitget_cache_admission(
        cand_manifest, allow_pilot_candidate=False, admission_manifest=formal_adm,
        entrypoint_name="kaggle/tasks/bitget_7day_formal_replay.py",
    )
    assert ok_good is True and reason == "bitget_formal_approved_via_dedicated_admission_manifest"
    return {"formal_admission_manifest_gate_verified": True}


def test_14_section2_1_end_to_end_causal_scenarios() -> dict[str, Any]:
    """Section 2.1 synthetic suite covering ALL 6 required end-to-end causal scenarios:
      1. Normal books50 frames with 100-500ms lag (neither trigger stale nor falsely clear stale / start recovery!);
      2. Lag worsening again during recovery buffer (cancels countdown & extends window);
      3. books1 re-entering stale state during recovery buffer (cancels countdown until books1 fresh <= 100ms);
      4. Standalone books50 stall while books1 remains live (exact 1500ms timeout);
      5. Binance signal channel outage (GAP_START) & recovery (GAP_END + 1000ms buffer) from binance_stream_report;
      6. Truncate raw cache inputs at cutoff T + append adversarial future market data -> end-to-end invariance!
    """
    t0 = 1_795_824_000 * NS
    t1 = t0 + 120 * NS

    h50_w: list[int] = []
    h50_ex: list[int] = []
    e50_w: list[int] = []
    l1_w: list[int] = []
    l1_ex: list[int] = []
    feed_events: list[dict[str, Any]] = []
    meta_events: list[dict[str, Any]] = []

    def add_b50(w: int, lag_ms: float, *, in_hbt: bool = True, in_telem: bool = False, valid: bool = True, is_reanchor: bool = False) -> None:
        ex = int(w - round(lag_ms * MS))
        if in_telem:
            feed_events.append({
                "channel": "books50", "wall_ns": w, "exch_ts_ns": ex,
                "valid": valid, "is_reanchor": is_reanchor,
            })
        if in_hbt and valid:
            h50_w.append(w)
            h50_ex.append(ex)
        if valid:
            e50_w.append(w)

    def add_b1(w: int, lag_ms: float, *, in_telem: bool = False, valid: bool = True) -> None:
        ex = int(w - round(lag_ms * MS))
        if in_telem or not valid:
            feed_events.append({"channel": "books1", "wall_ns": w, "exch_ts_ns": ex, "valid": valid})
        if valid:
            l1_w.append(w)
            l1_ex.append(ex)

    # Normal baseline [0s, 10s) with normal books50 frames having 100-500ms lag (250ms & 450ms) -> MUST NOT trigger!
    for sec_ms in range(0, 10_000, 100):
        w = t0 + sec_ms * MS
        lag = 250.0 if (sec_ms % 1000 == 0 and sec_ms > 0) else (450.0 if sec_ms == 5_500 else 10.0)
        # Keep 100-500ms frames ONLY in HBT (NOT in causal_feed_events!) to prove true HBT timestamps are used
        add_b50(w, lag, in_hbt=True, in_telem=False)
        add_b1(w + 5 * MS, 10.0)

    # Scenario 1 & 2: Stale burst at 10.0s (lag 1200ms) -> draining at 10.5s with lag 300ms (ONLY in HBT, NOT in telem!)
    # + zero-diff edges-only frame at 10.6s -> NEITHER may start recovery!
    # Then true fresh frame at 11.0s (lag 40ms <= 100ms) starts 1000ms recovery buffer [11.0s, 12.0s).
    # Then at 11.4s (INSIDE recovery buffer!), lag worsens again to 1200ms -> CANCELS recovery countdown!
    # Finally fresh at 12.2s (lag 30ms <= 100ms) -> closes cleanly at 12.2s + 1.0s = 13.2s!
    add_b50(t0 + 10_000 * MS, 1200.0, in_hbt=True, in_telem=True)
    add_b50(t0 + 10_500 * MS, 300.0, in_hbt=True, in_telem=False)   # 100-500ms lag: MUST NOT trigger recovery!
    add_b50(t0 + 10_600 * MS, 250.0, in_hbt=False, in_telem=False)  # edges-only zero-diff: MUST NOT approximate lag=0!
    add_b50(t0 + 11_000 * MS, 40.0, in_hbt=True, in_telem=True)     # starts recovery countdown (end=12.0s)
    add_b50(t0 + 11_400 * MS, 1200.0, in_hbt=True, in_telem=True)   # worsens during recovery -> cancels countdown!
    add_b50(t0 + 11_800 * MS, 350.0, in_hbt=True, in_telem=False)   # still draining 350ms -> MUST NOT recover!
    add_b50(t0 + 12_200 * MS, 30.0, in_hbt=True, in_telem=True)     # fresh -> recovery buffer ends 13.2s
    for sec_ms in range(10_000, 14_000, 100):
        add_b1(t0 + sec_ms * MS + 5 * MS, 10.0)
    for sec_ms in range(12_300, 20_000, 100):
        add_b50(t0 + sec_ms * MS, 10.0)
        if sec_ms >= 14_000:
            add_b1(t0 + sec_ms * MS + 5 * MS, 10.0)

    # Scenario 3: books1 re-entering stale state DURING recovery buffer!
    # At 20.0s books50 stale (1200ms) -> at 20.5s books50 fresh (30ms) starts 1000ms recovery buffer (would end 21.5s).
    # At 20.8s (INSIDE recovery buffer!) books1 goes stale (1300ms) -> CANCELS recovery buffer!
    # At 21.6s books1 returns fresh (20ms <= 100ms) -> restarts 1000ms recovery buffer -> closes at 22.6s!
    add_b50(t0 + 20_000 * MS, 1200.0, in_hbt=True, in_telem=True)
    add_b50(t0 + 20_500 * MS, 30.0, in_hbt=True, in_telem=True)
    for sec_ms in range(20_600, 25_000, 100):
        add_b50(t0 + sec_ms * MS, 15.0)
    add_b1(t0 + 20_005 * MS, 15.0)
    add_b1(t0 + 20_800 * MS, 1300.0)  # books1 stale DURING recovery -> cancels recovery buffer!
    add_b1(t0 + 21_200 * MS, 400.0)   # books1 still 400ms > 100ms -> stays blocked!
    add_b1(t0 + 21_600 * MS, 20.0)    # books1 fresh <= 100ms -> starts 1000ms buffer -> closes at 22.6s!
    for sec_ms in range(21_700, 35_000, 100):
        add_b1(t0 + sec_ms * MS + 5 * MS, 10.0)
    for sec_ms in range(25_000, 35_000, 100):
        add_b50(t0 + sec_ms * MS, 10.0)

    # Scenario 4: Standalone books50 stall (35.0s..38.0s) while books1 stays live every 100ms!
    # Last books50 before stall = 34.9s -> timeout fires at exact 34.9s + 1.5s = 36.4s!
    # Resumes at 38.0s with lag 20ms -> recovery buffer ends 38.0s + 1.0s = 39.0s!
    for sec_ms in range(35_000, 45_000, 100):
        add_b1(t0 + sec_ms * MS + 5 * MS, 10.0)
    for sec_ms in range(38_000, 45_000, 100):
        add_b50(t0 + sec_ms * MS, 20.0, in_telem=(sec_ms == 38_000))

    # Scenario 5: Binance signal outage [50.0s, 52.0s] from binance_stream_report["gaps"] -> closes 53.0s
    for sec_ms in range(45_000, 120_000, 100):
        add_b50(t0 + sec_ms * MS, 10.0)
        add_b1(t0 + sec_ms * MS + 5 * MS, 10.0)

    sr = {"causal_feed_telemetry": {"meta_events": meta_events, "feed_events": feed_events}}
    bin_sr = {
        "gaps": {
            "binance_futures|2026-11-28": [{
                "start_wall_ns": t0 + 50_000 * MS,
                "end_wall_ns": t0 + 52_000 * MS,
                "reason": "watchdog_connection_wedged",
            }]
        }
    }
    audit_rows = [{
        "date_utc": "2026-11-28",
        "exchange": "binance_futures",
        "symbol": "ALL",
        "channel": "ALL",
        "category": "dual_conn_gap",
        "start_wall_ns": str(t0 + 50_000 * MS),
        "end_wall_ns": str(t0 + 52_000 * MS),
        "reason": "watchdog_connection_wedged",
    }]
    bn_obs = compare_binance_causal_vs_audit_gaps(bin_sr, audit_rows, "2026-11-28")
    assert bn_obs["exact_ns_match"] is True and bn_obs["binance_report_gap_count"] == 1

    full_tuples, full_recs, full_iso, full_stats = replay_causal_isolator_from_full_cache(
        stream_report=sr,
        hbt_books50_local_ns=h50_w,
        hbt_books50_exch_ns=h50_ex,
        edges_local_ts_ns=e50_w,
        l1_local_ts_ns=l1_w,
        l1_exch_ts_ns=l1_ex,
        day_start_ns=t0,
        day_end_ns=t1,
        binance_stream_report=bin_sr,
        date_utc="2026-11-28",
    )
    assert len(full_tuples) == 4, f"expected 4 Class A windows, got {len(full_tuples)}: {full_recs}"
    # Window 0: [10.0s, 13.2s) (NOT ended early at 11.5s or 12.0s!)
    assert full_tuples[0] == (t0 + 10_000 * MS, t0 + 13_200 * MS), f"win0={full_recs[0]}"
    assert full_recs[0]["recovery_observed_ns"] == t0 + 12_200 * MS
    # Window 1: [20.0s, 22.6s) (cancelled at 20.8s by books1 stale, restarted at 21.6s!)
    assert full_tuples[1] == (t0 + 20_000 * MS, t0 + 22_600 * MS), f"win1={full_recs[1]}"
    assert full_recs[1]["recovery_observed_ns"] == t0 + 21_600 * MS
    assert "books1_stale_during_recovery" in full_recs[1]["trigger_reasons"]
    # Window 2: [36.4s, 39.0s) (standalone books50 stall while books1 live!)
    assert full_tuples[2] == (t0 + 36_400 * MS, t0 + 39_000 * MS), f"win2={full_recs[2]}"
    assert full_recs[2]["books50_silent_timeout_triggered"] is True
    assert full_recs[2]["joint_silence_diag"] == "books50_only_silent_while_books1_live"
    # Window 3: [50.0s, 53.0s) (Binance signal gap + 1000ms buffer)
    assert full_tuples[3] == (t0 + 50_000 * MS, t0 + 53_000 * MS), f"win3={full_recs[3]}"
    assert full_recs[3]["recovery_observed_ns"] == t0 + 52_000 * MS

    # Verify counters proving each subtle edge case was actually exercised!
    assert full_stats["diagnostic_books50_lag_100_to_500ms_count"] >= 10
    assert full_stats["diagnostic_books50_unknown_exch_in_open_window"] == 1  # the 10.6s edges-only frame did NOT falsely recover!
    assert full_stats["diagnostic_books1_stale_cancelled_recovery"] == 1
    assert full_stats["diagnostic_recovery_cancellations"] == 2

    # Also verify that the OLD compressed path (with exch_ts = wall_ns zero-lag approx) WOULD have failed Scenario 1
    # if 10.5s wasn't in telemetry — proving why the full-cache zero-lookahead path is strictly superior!
    comp_events = build_causal_events_from_bitget_cache(
        stream_report=sr,
        edges_local_ts_ns=e50_w,
        l1_local_ts_ns=l1_w,
        l1_exch_ts_ns=l1_ex,
        binance_audit_gap_rows=audit_rows,
        date_utc="2026-11-28",
    )
    _, comp_recs, comp_iso = replay_causal_event_stream(comp_events, day_start_ns=t0, day_end_ns=t1)
    cmp = compare_full_vs_compressed_class_a(
        full_records=full_recs,
        compressed_records=comp_recs,
        full_stats=full_stats,
        compressed_isolator=comp_iso,
        binance_observability=bn_obs,
    )
    # In this adversarial synthetic test, compressed path falsely approximated 10.5s (300ms lag) as 0ms lag!
    assert cmp["exact_window_boundaries_match"] is False, "Expected legacy compressed path to diverge on unlogged 300ms draining frame"

    # Scenario 6: End-to-end prefix invariance (raw cache truncation + adversarial future market data appended!)
    cutoffs = sorted(set(
        [t0 + k * 5_000 * MS for k in range(1, 24)]
        + [
            t0 + 9_999 * MS, t0 + 10_000 * MS, t0 + 10_500 * MS, t0 + 10_600 * MS,
            t0 + 11_000 * MS, t0 + 11_399 * MS, t0 + 11_400 * MS, t0 + 11_800 * MS,
            t0 + 12_200 * MS, t0 + 13_199 * MS, t0 + 13_200 * MS,
            t0 + 20_000 * MS, t0 + 20_500 * MS, t0 + 20_799 * MS, t0 + 20_800 * MS,
            t0 + 21_200 * MS, t0 + 21_600 * MS, t0 + 22_599 * MS, t0 + 22_600 * MS,
            t0 + 36_399 * MS, t0 + 36_400 * MS, t0 + 38_000 * MS, t0 + 39_000 * MS,
            t0 + 49_999 * MS, t0 + 50_000 * MS, t0 + 52_000 * MS, t0 + 53_000 * MS,
        ]
    ))
    e2e_pi = verify_end_to_end_causal_prefix_invariance(
        stream_report=sr,
        hbt_books50_local_ns=h50_w,
        hbt_books50_exch_ns=h50_ex,
        edges_local_ts_ns=e50_w,
        l1_local_ts_ns=l1_w,
        l1_exch_ts_ns=l1_ex,
        cutoffs_ns=cutoffs,
        day_start_ns=t0,
        day_end_ns=t1,
        binance_stream_report=bin_sr,
        date_utc="2026-11-28",
        test_future_append_perturbation=True,
    )
    assert e2e_pi["end_to_end_prefix_invariance_verified"] is True
    assert e2e_pi["future_perturbation_cutoffs_checked"] == len(cutoffs)
    return {
        "scenarios_verified": 6,
        "class_a_windows": len(full_tuples),
        "end_to_end_cutoffs_checked": e2e_pi["cutoffs_checked"],
        "future_perturbation_cutoffs_checked": e2e_pi["future_perturbation_cutoffs_checked"],
        "legacy_bug_detected_on_300ms_frame": (not cmp["exact_window_boundaries_match"]),
        "numba_parity_verified": e2e_pi["numba_vs_python_exact_parity_verified"],
    }


def test_15_hbt_extract_books50_and_numba_isolator_parity() -> dict[str, Any]:
    """Part B (real hftbacktest==2.4.4): verify `extract_books50_frames_from_hbt` and Python-vs-Numba isolator parity."""
    import numpy as np
    from hftbacktest import (
        BUY_EVENT,
        DEPTH_CLEAR_EVENT,
        DEPTH_EVENT,
        DEPTH_SNAPSHOT_EVENT,
        SELL_EVENT,
        TRADE_EVENT,
        event_dtype,
    )
    from qa_convert import _order_and_validate_hbt_events

    t0 = 1_795_824_000 * NS
    t1 = t0 + 30 * NS
    # Construct raw HBT rows with: initial snapshot, diff frames (including 300ms lag), a trade with exch_ts reversal,
    # and a local-only DEPTH_CLEAR_EVENT (which must be ignored by extract_books50_frames_from_hbt!).
    raw_rows = [
        (DEPTH_CLEAR_EVENT, t0 + 10 * MS, t0 + 20 * MS, 0.0, 0.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | BUY_EVENT, t0 + 10 * MS, t0 + 20 * MS, 60000.0, 5.0, 0, 0, 0.0),
        (DEPTH_SNAPSHOT_EVENT | SELL_EVENT, t0 + 10 * MS, t0 + 20 * MS, 60000.1, 5.0, 0, 0, 0.0),
        (DEPTH_EVENT | BUY_EVENT, t0 + 700 * MS, t0 + 1_000 * MS, 60000.0, 4.0, 0, 0, 0.0),   # 300ms lag
        (DEPTH_EVENT | SELL_EVENT, t0 + 700 * MS, t0 + 1_000 * MS, 60000.1, 6.0, 0, 0, 0.0),  # same frame
        (TRADE_EVENT | SELL_EVENT, t0 + 600 * MS, t0 + 1_050 * MS, 60000.0, 0.1, 0, 0, 0.0),  # exch_ts reversal!
        (DEPTH_EVENT | BUY_EVENT, t0 + 1_000 * MS, t0 + 2_200 * MS, 60000.0, 3.0, 0, 0, 0.0), # 1200ms stale!
        (DEPTH_EVENT | BUY_EVENT, t0 + 2_950 * MS, t0 + 3_000 * MS, 60000.0, 2.0, 0, 0, 0.0), # 50ms fresh!
    ]
    arr = np.array(raw_rows, dtype=event_dtype)
    ordered, _ = _order_and_validate_hbt_events(
        arr, exchange="bitget_v3", symbol="BTC", date_utc="2026-11-28", stream_kind="test_extract",
        local_book_clears=[(t0 + 1_500 * MS, 5)],
    )
    lts, ets = extract_books50_frames_from_hbt(ordered)
    expected_pairs = [
        (t0 + 20 * MS, t0 + 10 * MS),
        (t0 + 1_000 * MS, t0 + 700 * MS),
        (t0 + 2_200 * MS, t0 + 1_000 * MS),
        (t0 + 3_000 * MS, t0 + 2_950 * MS),
    ]
    got_pairs = list(zip(lts.tolist(), ets.tolist()))
    assert got_pairs == expected_pairs, f"extracted={got_pairs} != expected={expected_pairs}"

    # Verify Python vs Numba parity + end-to-end prefix invariance with Numba enabled!
    sr = {"causal_feed_telemetry": {"meta_events": [], "feed_events": []}}
    e2e = verify_end_to_end_causal_prefix_invariance(
        stream_report=sr,
        hbt_books50_local_ns=lts,
        hbt_books50_exch_ns=ets,
        edges_local_ts_ns=lts,
        l1_local_ts_ns=np.array([t0 + 20 * MS, t0 + 1_000 * MS, t0 + 3_000 * MS], dtype=np.int64),
        l1_exch_ts_ns=np.array([t0 + 10 * MS, t0 + 990 * MS, t0 + 2_990 * MS], dtype=np.int64),
        cutoffs_ns=[t0 + 500 * MS, t0 + 1_000 * MS, t0 + 2_199 * MS, t0 + 2_200 * MS, t0 + 3_000 * MS, t0 + 4_000 * MS, t0 + 4_500 * MS],
        day_start_ns=t0,
        day_end_ns=t1,
        use_numba_if_available=True,
    )
    assert e2e["end_to_end_prefix_invariance_verified"] is True
    assert e2e["numba_vs_python_exact_parity_verified"] is True
    return {
        "extracted_frames_exact": len(got_pairs),
        "numba_vs_python_exact_parity": True,
        "end_to_end_cutoffs_checked": e2e["cutoffs_checked"],
    }


def run_all_tests(*, require_hbt: bool = False) -> dict[str, Any]:
    results: dict[str, Any] = {"part_a": {}, "part_b": {}, "hbt_available": _has_hft_env()}
    part_a_tests = [
        ("test_01_frozen_hash_and_v3_hash", test_01_frozen_hash_and_v3_hash),
        ("test_02_identical_snapshots_zero_diff", test_02_identical_snapshots_zero_diff),
        ("test_03_add_inc_dec_del_exact_reconstruction", test_03_add_inc_dec_del_exact_reconstruction),
        ("test_04_50level_boundary_exit_and_reentry", test_04_50level_boundary_exit_and_reentry),
        ("test_05_invalid_books50_and_books1_guardrails", test_05_invalid_books50_and_books1_guardrails),
        ("test_06_switch_continuity_policy", test_06_switch_continuity_policy),
        ("test_07_public_trade_special_flag_fail_closed", test_07_public_trade_special_flag_fail_closed),
        ("test_08_and_09_causal_prefix_invariance_and_silent_timeout", test_08_and_09_causal_prefix_invariance_and_silent_timeout),
        ("test_10_union_coverage_and_class_b_backdating", test_10_union_coverage_and_class_b_backdating),
        ("test_11_dual_version_cache_keys_and_pilot_admission_gate", test_11_dual_version_cache_keys_and_pilot_admission_gate),
        ("test_11b_bitget_formal_admission_manifest_gate", test_11b_bitget_formal_admission_manifest_gate),
        ("test_14_section2_1_end_to_end_causal_scenarios", test_14_section2_1_end_to_end_causal_scenarios),
    ]
    for name, fn in part_a_tests:
        results["part_a"][name] = {"passed": True, "detail": fn()}

    if results["hbt_available"]:
        part_b_tests = [
            ("test_12_hbt_streaming_converter_and_book_parity", test_12_hbt_streaming_converter_and_book_parity),
            ("test_13_hbt_queue_matching_and_boundary_semantics", test_13_hbt_queue_matching_and_boundary_semantics),
            ("test_15_hbt_extract_books50_and_numba_isolator_parity", test_15_hbt_extract_books50_and_numba_isolator_parity),
        ]
        for name, fn in part_b_tests:
            results["part_b"][name] = {"passed": True, "detail": fn()}
    elif require_hbt:
        raise RuntimeError("hftbacktest==2.4.4 environment required for Part B tests but not available")

    results["all_executed_passed"] = True
    return results


if __name__ == "__main__":
    req_hbt = "--require-hbt" in sys.argv
    out = run_all_tests(require_hbt=req_hbt)
    print(json.dumps(out, indent=2, ensure_ascii=False))
