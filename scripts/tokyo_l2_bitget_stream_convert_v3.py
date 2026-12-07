#!/usr/bin/env python3
"""Independent Bitget v3 Snapshot-to-Delta Diff streaming converter (`bitget_snapshot_diff_v3`).

Strictly decoupled from the three frozen converter files:
  - `scripts/tokyo_l2_bt_stream_convert.py`
  - `scripts/tokyo_l2_bt_convert.py`
  - `scripts/tokyo_l2_exchange_adapters.py`
whose joint SHA-256 (`c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`)
remains byte-for-byte untouched, preserving 100% compatibility with all 84 verified
Bybit/Binance caches and the 2 verified 2026-11-30 holdout caches.

Key Bitget v3 design properties (Section 6.2 Phase 2):
  1. `books50` Snapshot-to-Delta Diff:
     - Initial valid snapshot and post-invalidation recovery snapshots emit
       `DEPTH_CLEAR_EVENT` + full `DEPTH_SNAPSHOT_EVENT` levels and immediately
       confirm the book anchor (never waiting for a non-existent delta frame).
     - Consecutive valid snapshots on a verified continuous stream emit ONLY added,
       modified, or removed (`qty=0.0`) price levels as `DEPTH_EVENT`; unchanged
       levels and identical snapshots emit ZERO rows.
     - Explicit continuity evidence check across `SWITCH` events: never assumes all
       switches are continuous and never blindly invalidates without checking
       continuity criteria (`planned`, no `DEPTH_UNAVAILABLE`/`GAP_START`/`LOCAL_LOSS`,
       non-regressing `exch_ts`/`seq`, bounded local gap <= 500 ms).
     - Tracks 50-level visible depth boundary exits (`qty=0` beyond new min-bid /
       max-ask) separately from genuine interior removals and boundary re-entries.
     - Guards against malformed/empty/single-sided/negative/NaN/crossed snapshots,
       duplicate frames, and `exch_ts`/`seq` regressions.
  2. `books1` valid BBO guardrail:
     - Enforces finite `bid_px > 0`, `ask_px > 0`, `bid_qty > 0`, `ask_qty > 0`,
       and `bid_px < ask_px`. Invalid frames never enter `follower_l1_bbo` and
       explicitly record invalidation/recovery intervals.
  3. `publicTrade` fidelity & special-type fail-closed guard:
     - Preserves exact original `exch_ts_ns`, `local_ts_ns`, side, price, qty, and
       trade dedup semantics.
     - Fail-closed guard: Bitget BTC is empirically verified to have zero RPI trades;
       if any non-`explicit_false` `isRPI` or unexpected special trade flag appears,
       the converter flags a blocking error and halts the scenario.
  4. Channel cadence & causal feed-event telemetry:
     - Captures exact normal inter-arrival distributions for `books50`, `books1`,
       and `publicTrade` (for data-quality-driven silent-timeout calibration), plus
       a compact causal event log so Class A/B isolation windows can be computed
       strictly in cache-only mode without re-downloading raw archives.
"""
from __future__ import annotations

from array import array
from collections import Counter
from datetime import datetime, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import time
from typing import Any

from tokyo_l2_bt_cache import converter_code_sha256, sha256_file

CONVERTER_VERSION = "bitget_snapshot_diff_v3"
BITGET_EXCHANGE = "bitget_v3"
ORIGINAL_FROZEN_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
PINNED_COLLECTOR_QA_CONVERT_SHA256 = "8b5d9c6a25e3fb28b7790591bf1cc1f009157e2df82300d4360fbe3262badb0f"
PILOT_CANDIDATE_ELIGIBILITY_STATUS = "bitget_pilot_candidate_pending_approval"

NS = 1_000_000_000
DAY_NS = 86_400 * NS
SWITCH_CONTINUITY_MAX_GAP_NS = 500_000_000  # 500 ms max local gap across planned switch
TELEMETRY_SILENCE_RECORD_NS = 500_000_000   # record every silence >= 500 ms for exact cache-only replay
TELEMETRY_LAG_RECORD_NS = 500_000_000       # record every lag >= 500 ms for exact cache-only replay
TELEMETRY_FRESH_LAG_NS = 100_000_000        # 100 ms fresh recovery reference

CONNECTION_EVENTS = frozenset({"SWITCH", "STANDBY_DISCONNECT", "GAP_START", "GAP_END"})
CADENCE_BIN_EDGES_MS = (
    0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 30.0, 50.0, 75.0, 100.0,
    150.0, 200.0, 300.0, 500.0, 750.0, 1000.0, 1500.0, 2000.0,
    3000.0, 5000.0, 10000.0, 30000.0,
)


def verify_original_frozen_converter_sha256(scripts_dir: Path | None = None) -> str:
    """Verify the three frozen converter scripts remain byte-for-byte untouched."""
    sdir = Path(scripts_dir) if scripts_dir is not None else Path(__file__).resolve().parent
    actual = converter_code_sha256([
        sdir / "tokyo_l2_bt_stream_convert.py",
        sdir / "tokyo_l2_bt_convert.py",
        sdir / "tokyo_l2_exchange_adapters.py",
    ])
    if actual != ORIGINAL_FROZEN_CONVERTER_SHA256:
        raise RuntimeError(
            f"Frozen converter SHA-256 violated: actual={actual} != expected={ORIGINAL_FROZEN_CONVERTER_SHA256}"
        )
    return actual


def bitget_v3_converter_sha256(
    scripts_dir: Path | None = None,
    collector_qa_convert_path: Path | None = None,
) -> str:
    """Deterministic SHA-256 covering ALL code files affecting Bitget v3 conversion output."""
    sdir = Path(scripts_dir) if scripts_dir is not None else Path(__file__).resolve().parent
    # First assert the three original frozen converter scripts are untouched
    verify_original_frozen_converter_sha256(sdir)
    if collector_qa_convert_path is not None:
        qpath = Path(collector_qa_convert_path)
        if not qpath.is_file():
            raise FileNotFoundError(f"collector qa_convert.py not found: {qpath}")
        qa_sha = sha256_file(qpath)
        if qa_sha != PINNED_COLLECTOR_QA_CONVERT_SHA256:
            raise RuntimeError(
                f"collector qa_convert.py SHA-256 mismatch: {qa_sha} != {PINNED_COLLECTOR_QA_CONVERT_SHA256}"
            )
    else:
        qa_sha = PINNED_COLLECTOR_QA_CONVERT_SHA256

    base_files = [
        sdir / "tokyo_l2_bitget_stream_convert_v3.py",
        sdir / "tokyo_l2_bt_stream_convert.py",
        sdir / "tokyo_l2_bt_convert.py",
        sdir / "tokyo_l2_exchange_adapters.py",
    ]
    h = hashlib.sha256()
    for p in sorted(base_files, key=lambda x: x.name):
        if not p.is_file():
            raise FileNotFoundError(f"missing Bitget v3 converter dependency: {p}")
        h.update(p.name.encode("utf-8"))
        h.update(b"\0")
        h.update(sha256_file(p).encode("utf-8"))
        h.update(b"\n")
    h.update(b"collector/python/qa_convert.py\0")
    h.update(qa_sha.encode("utf-8"))
    h.update(b"\n")
    return h.hexdigest()


# ==============================================================================
# Pure-Python validated parsers, diff logic, and switch-continuity rules
# (Directly unit-testable both locally and under hftbacktest 2.4.4 on Kaggle)
# ==============================================================================

def _parse_positive_float(val: Any, *, allow_zero: bool = False) -> tuple[float | None, str | None]:
    if isinstance(val, bool) or val is None:
        return None, "invalid_type"
    try:
        x = float(val)
    except (TypeError, ValueError):
        return None, "non_numeric"
    if not math.isfinite(x):
        return None, "non_finite"
    if allow_zero:
        if x < 0.0:
            return None, "negative_value"
    else:
        if x <= 0.0:
            return None, "non_positive_value"
    return x, None


def validate_bitget_books50_snapshot(
    raw_bids: Any,
    raw_asks: Any,
) -> tuple[dict[float, float] | None, dict[float, float] | None, str | None]:
    """Strictly validate one Bitget `books50` snapshot payload.

    Returns `(bids_dict, asks_dict, error_reason)` where `bids_dict` and `asks_dict`
    contain strictly positive finite prices and strictly positive finite quantities,
    both sides are non-empty, and `max(bids_dict) < min(asks_dict)`.
    """
    if not isinstance(raw_bids, list) or not isinstance(raw_asks, list):
        return None, None, "levels_not_list"

    bids: dict[float, float] = {}
    for entry in raw_bids:
        if not isinstance(entry, (list, tuple)) or len(entry) < 2:
            return None, None, "bids:malformed_level_entry"
        px, err_p = _parse_positive_float(entry[0], allow_zero=False)
        if err_p is not None or px is None:
            return None, None, f"bids:price_{err_p}"
        qty, err_q = _parse_positive_float(entry[1], allow_zero=True)
        if err_q is not None or qty is None:
            return None, None, f"bids:qty_{err_q}"
        if qty == 0.0:
            # Bitget snapshot should not carry zero-qty levels; reject explicitly so
            # malformed/delta-like payloads cannot silently masquerade as clean snapshots.
            return None, None, "bids:zero_qty_in_snapshot"
        if px in bids and bids[px] != qty:
            return None, None, "bids:duplicate_price_conflict"
        bids[px] = qty

    asks: dict[float, float] = {}
    for entry in raw_asks:
        if not isinstance(entry, (list, tuple)) or len(entry) < 2:
            return None, None, "asks:malformed_level_entry"
        px, err_p = _parse_positive_float(entry[0], allow_zero=False)
        if err_p is not None or px is None:
            return None, None, f"asks:price_{err_p}"
        qty, err_q = _parse_positive_float(entry[1], allow_zero=True)
        if err_q is not None or qty is None:
            return None, None, f"asks:qty_{err_q}"
        if qty == 0.0:
            return None, None, "asks:zero_qty_in_snapshot"
        if px in asks and asks[px] != qty:
            return None, None, "asks:duplicate_price_conflict"
        asks[px] = qty

    if not bids:
        return None, None, "bids:empty_side"
    if not asks:
        return None, None, "asks:empty_side"
    best_bid = max(bids)
    best_ask = min(asks)
    if best_bid >= best_ask:
        return None, None, "crossed_snapshot_book"
    return bids, asks, None


def diff_books50_snapshot(
    prev_bids: dict[float, float],
    prev_asks: dict[float, float],
    new_bids: dict[float, float],
    new_asks: dict[float, float],
    *,
    exited_bid_prices: set[float] | None = None,
    exited_ask_prices: set[float] | None = None,
) -> tuple[list[tuple[float, float]], list[tuple[float, float]], dict[str, int]]:
    """Compute exact minimal delta updates transforming `(prev_bids, prev_asks)` -> `(new_bids, new_asks)`.

    Ordering:
      - Bid updates sorted descending by price (best bid first), followed by removed bids (`qty=0.0`)
        sorted descending.
      - Ask updates sorted ascending by price (best ask first), followed by removed asks (`qty=0.0`)
        sorted ascending.
      - Unchanged levels emit ZERO updates.

    Boundary accounting:
      - A removed bid price `px < min(new_bids)` is counted as `boundary_exit_zeros_bid`
        (exited the 50-level visible window); `px >= min(new_bids)` is `interior_zeros_bid`.
      - A removed ask price `px > max(new_asks)` is counted as `boundary_exit_zeros_ask`;
        `px <= max(new_asks)` is `interior_zeros_ask`.
    """
    bid_updates: list[tuple[float, float]] = []
    ask_updates: list[tuple[float, float]] = []
    stats = {
        "bid_added": 0,
        "bid_qty_increased": 0,
        "bid_qty_decreased": 0,
        "bid_removed": 0,
        "boundary_exit_zeros_bid": 0,
        "interior_zeros_bid": 0,
        "boundary_reentry_bid": 0,
        "ask_added": 0,
        "ask_qty_increased": 0,
        "ask_qty_decreased": 0,
        "ask_removed": 0,
        "boundary_exit_zeros_ask": 0,
        "interior_zeros_ask": 0,
        "boundary_reentry_ask": 0,
    }

    min_new_bid = min(new_bids)
    max_new_ask = max(new_asks)
    prev_min_bid = min(prev_bids) if prev_bids else None
    prev_max_ask = max(prev_asks) if prev_asks else None

    for px in sorted(new_bids.keys(), reverse=True):
        nq = new_bids[px]
        pq = prev_bids.get(px)
        if pq is None:
            bid_updates.append((px, nq))
            stats["bid_added"] += 1
            if exited_bid_prices is not None and px in exited_bid_prices:
                stats["boundary_reentry_bid"] += 1
                exited_bid_prices.discard(px)
            elif prev_min_bid is not None and px < prev_min_bid:
                stats["boundary_reentry_bid"] += 1
        elif pq != nq:
            bid_updates.append((px, nq))
            if nq > pq:
                stats["bid_qty_increased"] += 1
            else:
                stats["bid_qty_decreased"] += 1

    for px in sorted(prev_bids.keys(), reverse=True):
        if px not in new_bids:
            bid_updates.append((px, 0.0))
            stats["bid_removed"] += 1
            if px < min_new_bid:
                stats["boundary_exit_zeros_bid"] += 1
                if exited_bid_prices is not None:
                    exited_bid_prices.add(px)
            else:
                stats["interior_zeros_bid"] += 1

    for px in sorted(new_asks.keys()):
        nq = new_asks[px]
        pq = prev_asks.get(px)
        if pq is None:
            ask_updates.append((px, nq))
            stats["ask_added"] += 1
            if exited_ask_prices is not None and px in exited_ask_prices:
                stats["boundary_reentry_ask"] += 1
                exited_ask_prices.discard(px)
            elif prev_max_ask is not None and px > prev_max_ask:
                stats["boundary_reentry_ask"] += 1
        elif pq != nq:
            ask_updates.append((px, nq))
            if nq > pq:
                stats["ask_qty_increased"] += 1
            else:
                stats["ask_qty_decreased"] += 1

    for px in sorted(prev_asks.keys()):
        if px not in new_asks:
            ask_updates.append((px, 0.0))
            stats["ask_removed"] += 1
            if px > max_new_ask:
                stats["boundary_exit_zeros_ask"] += 1
                if exited_ask_prices is not None:
                    exited_ask_prices.add(px)
            else:
                stats["interior_zeros_ask"] += 1

    return bid_updates, ask_updates, stats


def validate_bitget_books1_item(item: Any, fallback_exch_ms: int) -> tuple[dict[str, Any] | None, str | None]:
    """Bitget-specific `books1` valid BBO guardrail (§3.2).

    Enforces:
      - non-empty bid and ask arrays;
      - finite `bid_px > 0`, `ask_px > 0`;
      - finite `bid_qty > 0`, `ask_qty > 0`;
      - strictly uncrossed `bid_px < ask_px`.
    """
    if not isinstance(item, dict):
        return None, "malformed_item"
    raw_bids = item.get("b") if "b" in item else item.get("bids")
    raw_asks = item.get("a") if "a" in item else item.get("asks")
    if not isinstance(raw_bids, list) or not raw_bids:
        return None, "empty_bid_side"
    if not isinstance(raw_asks, list) or not raw_asks:
        return None, "empty_ask_side"
    b0 = raw_bids[0]
    a0 = raw_asks[0]
    if not isinstance(b0, (list, tuple)) or len(b0) < 2:
        return None, "malformed_bid_level"
    if not isinstance(a0, (list, tuple)) or len(a0) < 2:
        return None, "malformed_ask_level"

    bid_px, err = _parse_positive_float(b0[0], allow_zero=False)
    if err or bid_px is None:
        return None, f"bid_px_{err}"
    bid_qty, err = _parse_positive_float(b0[1], allow_zero=False)
    if err or bid_qty is None:
        return None, f"bid_qty_{err}"
    ask_px, err = _parse_positive_float(a0[0], allow_zero=False)
    if err or ask_px is None:
        return None, f"ask_px_{err}"
    ask_qty, err = _parse_positive_float(a0[1], allow_zero=False)
    if err or ask_qty is None:
        return None, f"ask_qty_{err}"
    if bid_px >= ask_px:
        return None, "crossed_bbo"

    ts_raw = item.get("ts")
    try:
        exch_ms = int(ts_raw) if ts_raw is not None else int(fallback_exch_ms)
    except (TypeError, ValueError):
        return None, "invalid_exch_ts"

    return {
        "exch_ts_ns": exch_ms * 1_000_000,
        "bid_px": bid_px,
        "bid_qty": bid_qty,
        "ask_px": ask_px,
        "ask_qty": ask_qty,
        "mid_px": 0.5 * (bid_px + ask_px),
    }, None


def parse_and_validate_bitget_trades(
    obj: dict[str, Any],
    wall_ns: int,
    inst_id: str,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Parse Bitget `publicTrade` records while enforcing the §3.3 fail-closed special-type guard.

    Bitget BTC is audited to have 100% explicit `isRPI == false` (0 RPI trades).
    Any trade with `isRPI != explicit_false` or unrecognized special flag is returned
    in `special_violations` so the converter fails closed and reports it.
    """
    data_list = obj.get("data")
    if not isinstance(data_list, list):
        return [], []
    parsed: list[dict[str, Any]] = []
    violations: list[dict[str, Any]] = []
    fallback_ms = int(obj.get("ts") or (wall_ns // 1_000_000))
    for tr in data_list:
        if not isinstance(tr, dict):
            continue
        tid = str(tr.get("i") or tr.get("tradeId") or "").strip()
        if not tid:
            continue
        ts_raw = tr.get("T") if tr.get("T") is not None else (tr.get("ts") if tr.get("ts") is not None else fallback_ms)
        exch_ms = int(ts_raw)
        side_str = str(tr.get("S") or tr.get("side") or "").strip().lower()
        if side_str not in ("buy", "sell"):
            violations.append({
                "reason": "unexpected_trade_side",
                "trade_id": tid,
                "side": side_str,
                "wall_ns": wall_ns,
            })
            continue
        px_raw = tr["p"] if "p" in tr else (tr["P"] if "P" in tr else tr.get("px"))
        qty_raw = tr["v"] if "v" in tr else tr.get("sz")
        px, err_p = _parse_positive_float(px_raw, allow_zero=False)
        qty, err_q = _parse_positive_float(qty_raw, allow_zero=False)
        if err_p or err_q or px is None or qty is None:
            violations.append({
                "reason": f"invalid_trade_px_qty:{err_p or err_q}",
                "trade_id": tid,
                "wall_ns": wall_ns,
            })
            continue

        # §3.3 Fail-closed special-trade guard on isRPI
        if "isRPI" not in tr:
            violations.append({
                "reason": "missing_isRPI_field",
                "trade_id": tid,
                "wall_ns": wall_ns,
                "raw_trade": tr,
            })
            continue
        is_rpi = tr.get("isRPI")
        if is_rpi is False or (isinstance(is_rpi, str) and is_rpi.strip().lower() in {"no", "false", "0"}):
            pass
        else:
            violations.append({
                "reason": f"unexpected_isRPI_value:{is_rpi!r}",
                "trade_id": tid,
                "wall_ns": wall_ns,
                "raw_trade": tr,
            })
            continue

        parsed.append({
            "dedup_key": f"{inst_id}:{tid}",
            "trade_id": tid,
            "raw_trade": tr,
            "exch_ts_ns": exch_ms * 1_000_000,
            "is_buy": side_str == "buy",
            "price": px,
            "qty": qty,
            "flags": 0,
        })
    return parsed, violations


def evaluate_switch_continuity(
    prev_anchor: dict[str, Any] | None,
    *,
    next_boot: str,
    next_conn: str,
    next_epoch: int,
    next_seq: int | None,
    next_exch_ts_ns: int,
    next_local_ts_ns: int,
    pending_switch_meta: dict[str, Any] | None,
    max_gap_ns: int = SWITCH_CONTINUITY_MAX_GAP_NS,
) -> tuple[bool, str]:
    """Explicit continuity decision when `(boot, conn, epoch)` changes on `books50` (§3.1).

    Never blindly assumes continuous and never blindly invalidates:
      - Requires an explicit planned handover (`pending_switch_meta.planned == True`)
        with NO intervening `DEPTH_UNAVAILABLE` / `GAP_START` / `LOCAL_LOSS` (which
        already clear `prev_anchor` to None).
      - Requires same `boot_id`.
      - Requires non-regressing `exch_ts_ns >= prev_anchor.last_exch_ts_ns`.
      - Requires bounded local receive gap `0 <= dt_local <= max_gap_ns`.
      - If sequence numbers are present on both frames, requires `next_seq >= prev_seq`.
    """
    if prev_anchor is None:
        return False, "no_active_anchor"
    if pending_switch_meta is None:
        return False, "unannounced_connection_change"
    if not bool(pending_switch_meta.get("planned", False)):
        return False, f"unplanned_switch:{pending_switch_meta.get('reason', '')}"
    if str(prev_anchor.get("boot_id") or "") != str(next_boot):
        return False, "boot_id_changed"
    prev_exch = int(prev_anchor.get("last_exch_ts_ns") or 0)
    if next_exch_ts_ns < prev_exch:
        return False, f"exch_ts_regressed:{next_exch_ts_ns}<{prev_exch}"
    prev_local = int(prev_anchor.get("last_local_ts_ns") or 0)
    dt_local = int(next_local_ts_ns) - prev_local
    if dt_local < 0 or dt_local > int(max_gap_ns):
        return False, f"switch_local_gap_exceeded_ms:{round(dt_local / 1e6, 3)}"
    prev_seq = prev_anchor.get("seq")
    if prev_seq is not None and next_seq is not None and int(next_seq) < int(prev_seq):
        return False, f"seq_regressed:{next_seq}<{prev_seq}"
    return True, "planned_switch_continuity_verified"


class _ChannelCadenceTracker:
    """Memory-bounded exact histogram + tail tracker for channel inter-arrival intervals (§10.2)."""

    def __init__(self, channel: str) -> None:
        self.channel = channel
        self.edges_ms = CADENCE_BIN_EDGES_MS
        # len(edges) + 1 histogram buckets: <=e0, (e0,e1], ..., >e_last
        self.all_counts = [0] * (len(self.edges_ms) + 1)
        self.clean_counts = [0] * (len(self.edges_ms) + 1)
        self.total_gaps = 0
        self.clean_gaps = 0
        self.max_all_ms = 0.0
        self.max_clean_ms = 0.0
        self.prev_wall_ns: int | None = None
        self.prev_exch_ns: int | None = None
        self.top_clean_gaps: list[dict[str, Any]] = []
        self.all_ge_500ms: list[dict[str, Any]] = []

    def _bin_index(self, dt_ms: float) -> int:
        for i, edge in enumerate(self.edges_ms):
            if dt_ms <= edge:
                return i
        return len(self.edges_ms)

    def observe(self, wall_ns: int, exch_ns: int, *, in_meta_window: bool) -> float | None:
        if self.prev_wall_ns is None:
            self.prev_wall_ns = wall_ns
            self.prev_exch_ns = exch_ns
            return None
        dt_ns = int(wall_ns) - int(self.prev_wall_ns)
        dt_ms = dt_ns / 1e6
        bidx = self._bin_index(dt_ms)
        self.all_counts[bidx] += 1
        self.total_gaps += 1
        if dt_ms > self.max_all_ms:
            self.max_all_ms = dt_ms
        if not in_meta_window:
            self.clean_counts[bidx] += 1
            self.clean_gaps += 1
            if dt_ms > self.max_clean_ms:
                self.max_clean_ms = dt_ms
            if dt_ms >= 200.0:
                entry = {
                    "prev_wall_ns": int(self.prev_wall_ns),
                    "wall_ns": int(wall_ns),
                    "dt_ms": round(dt_ms, 3),
                    "prev_exch_ns": int(self.prev_exch_ns or 0),
                    "curr_exch_ns": int(exch_ns),
                    "curr_lag_ms": round((wall_ns - exch_ns) / 1e6, 3),
                }
                self.top_clean_gaps.append(entry)
                if len(self.top_clean_gaps) > 200:
                    self.top_clean_gaps.sort(key=lambda x: x["dt_ms"], reverse=True)
                    self.top_clean_gaps = self.top_clean_gaps[:100]
        if dt_ns >= TELEMETRY_SILENCE_RECORD_NS and len(self.all_ge_500ms) < 5000:
            self.all_ge_500ms.append({
                "prev_wall_ns": int(self.prev_wall_ns),
                "wall_ns": int(wall_ns),
                "dt_ms": round(dt_ms, 3),
                "in_meta_window": bool(in_meta_window),
                "prev_exch_ns": int(self.prev_exch_ns or 0),
                "curr_exch_ns": int(exch_ns),
                "curr_lag_ms": round((wall_ns - exch_ns) / 1e6, 3),
            })
        self.prev_wall_ns = wall_ns
        self.prev_exch_ns = exch_ns
        return dt_ms

    def _approx_quantiles(self, counts: list[int], total: int, max_ms: float) -> dict[str, float | None]:
        if total <= 0:
            return {k: None for k in ("p50", "p90", "p95", "p99", "p99_9", "p99_99", "max")}
        out: dict[str, float | None] = {}
        for label, q in (("p50", 0.50), ("p90", 0.90), ("p95", 0.95), ("p99", 0.99), ("p99_9", 0.999), ("p99_99", 0.9999)):
            target = q * total
            cum = 0
            val = max_ms
            for i, c in enumerate(counts):
                cum += c
                if cum >= target:
                    val = self.edges_ms[i] if i < len(self.edges_ms) else max_ms
                    break
            out[label] = round(float(val), 3)
        out["max"] = round(float(max_ms), 3)
        return out

    def summary(self) -> dict[str, Any]:
        top_sorted = sorted(self.top_clean_gaps, key=lambda x: x["dt_ms"], reverse=True)[:30]
        edges_labels = (
            [f"<={self.edges_ms[0]}ms"]
            + [f"({self.edges_ms[i-1]},{self.edges_ms[i]}]ms" for i in range(1, len(self.edges_ms))]
            + [f">{self.edges_ms[-1]}ms"]
        )
        def _count_gt(counts: list[int], thresh_ms: float) -> int:
            idx = self.edges_ms.index(thresh_ms) + 1
            return int(sum(counts[idx:]))
        return {
            "channel": self.channel,
            "total_intervals": int(self.total_gaps),
            "clean_non_meta_intervals": int(self.clean_gaps),
            "all_quantiles_upper_bound_ms": self._approx_quantiles(self.all_counts, self.total_gaps, self.max_all_ms),
            "clean_quantiles_upper_bound_ms": self._approx_quantiles(self.clean_counts, self.clean_gaps, self.max_clean_ms),
            "clean_counts_gt_ms": {
                "gt_200ms": _count_gt(self.clean_counts, 200.0),
                "gt_500ms": _count_gt(self.clean_counts, 500.0),
                "gt_1000ms": _count_gt(self.clean_counts, 1000.0),
                "gt_1500ms": _count_gt(self.clean_counts, 1500.0),
                "gt_2000ms": _count_gt(self.clean_counts, 2000.0),
                "gt_5000ms": _count_gt(self.clean_counts, 5000.0),
            },
            "all_counts_gt_ms": {
                "gt_500ms": _count_gt(self.all_counts, 500.0),
                "gt_1000ms": _count_gt(self.all_counts, 1000.0),
                "gt_1500ms": _count_gt(self.all_counts, 1500.0),
                "gt_2000ms": _count_gt(self.all_counts, 2000.0),
                "gt_5000ms": _count_gt(self.all_counts, 5000.0),
            },
            "histogram_buckets": edges_labels,
            "clean_histogram_counts": list(self.clean_counts),
            "all_histogram_counts": list(self.all_counts),
            "top_clean_gaps_ge_200ms": top_sorted,
            "all_gaps_ge_500ms_count": len(self.all_ge_500ms),
        }


# ==============================================================================
# Full Streaming Bitget v3 Snapshot-to-Delta Diff Converter
# ==============================================================================

class BitgetSnapshotDiffStreamConverter:
    """Streaming single-symbol Bitget v3 -> hftbacktest 2.4.4 converter (`bitget_snapshot_diff_v3`).

    Outputs the exact decoupled v2 `maker_market` artifact schema:
      - `bitget_v3_l2_<BASE>_<YYYYMMDD>.npz` (`data`: HBT `event_dtype`)
      - `bitget_v3_l1_<BASE>_<YYYYMMDD>.npz` (`BBO_DTYPE` arrays)
      - `bitget_v3_l2_edges_<BASE>_<YYYYMMDD>.npz` (`EDGE_DTYPE` arrays)
      - `stream_report.json` (extended with snapshot-diff stats, `books1` guardrails,
        channel cadence quantiles, and exact causal feed telemetry for cache-only isolation)
    """

    def __init__(
        self,
        base_symbol: str,
        config: dict[str, Any] | None = None,
        coverage_date: str | None = None,
        *,
        switch_continuity_max_gap_ns: int = SWITCH_CONTINUITY_MAX_GAP_NS,
    ) -> None:
        import numpy as np
        from data_coverage import CompleteDayCoverage
        from hftbacktest import event_dtype
        from qa_convert import AssetDayBuffers
        from tokyo_l2_bt_convert import base_asset, narrowed_config
        from tokyo_l2_bt_stream_convert import (
            BBO_DTYPE,
            EDGE_DTYPE,
            ExchangeState,
            RowSink,
            TradeDedup,
        )
        from tokyo_l2_exchange_adapters import to_native_symbol, trade_compare_fields

        self._np = np
        self.making_exchange = BITGET_EXCHANGE
        self.base = base_asset(base_symbol)
        self.follower_symbol = to_native_symbol(BITGET_EXCHANGE, self.base)
        self.gate_symbol = self.follower_symbol
        self.coverage_date = coverage_date
        self.switch_continuity_max_gap_ns = int(switch_continuity_max_gap_ns)
        if coverage_date is not None and config is None:
            raise ValueError("complete-day coverage needs the collector config")
        self.coverage = (
            CompleteDayCoverage(
                narrowed_config(config, self.follower_symbol, making_exchange=BITGET_EXCHANGE, include_leader=False),
                coverage_date,
            )
            if coverage_date else None
        )
        self.ex_state = ExchangeState(BITGET_EXCHANGE)
        buf = AssetDayBuffers(BITGET_EXCHANGE, self.base, "bitget_snapshot_diff_v3")
        buf.hbt_rows = RowSink(event_dtype)
        buf.edge_samples = RowSink(EDGE_DTYPE)
        buf.bbo_rows = RowSink(BBO_DTYPE)
        self.buf = buf
        self.trades = TradeDedup(
            compare_fields=trade_compare_fields(BITGET_EXCHANGE),
            strict_handover_only=False,
        )
        self.anchor: dict[str, Any] | None = None
        self.pending_switch_meta: dict[str, Any] | None = None
        self.exited_bid_prices: set[float] = set()
        self.exited_ask_prices: set[float] = set()

        # Book / initialization / execution-unavailability tracking
        self.initial_window: str | None = None
        self.current_window: str | None = None
        self.initial_exemption_closed = False
        self.execution_unavailable_intervals: list[dict[str, Any]] = []
        self.open_exec_unavail: dict[str, Any] | None = None
        self.first_real_snapshot_wall_ns: int | None = None
        self.last_book_exch_ts: int = 0
        self.meta_outage_active: bool = False

        # Snapshot-diff & books1 guardrail & trade counters
        self.diff_stats: Counter = Counter()
        self.switch_events_log: list[dict[str, Any]] = []
        self.books1_state_valid: bool = False
        self.books1_ever_valid: bool = False
        self.books1_invalid_counts: Counter = Counter()
        self.books1_invalid_intervals: list[dict[str, Any]] = []
        self.books1_open_invalid: dict[str, Any] | None = None
        self.books1_exch_ahead_of_local: int = 0
        self.books1_exch_non_mono: int = 0
        self._last_books1_exch_ns: int = -1
        self.trade_notional_emitted_usdt: float = 0.0
        self.trade_raw_seen: int = 0
        self.trade_rpi_explicit_false_raw: int = 0
        self.trade_rpi_explicit_false_emitted: int = 0
        self.special_trade_violations: list[dict[str, Any]] = []
        self.books50_non_snapshot_frames: int = 0
        self.books50_parity_checks_passed: int = 0
        self.books50_parity_checks_failed: int = 0

        # Channel cadence & causal feed-event telemetry for Class A/B isolation
        self.cadence = {
            "books50": _ChannelCadenceTracker("books50"),
            "books1": _ChannelCadenceTracker("books1"),
            "publicTrade": _ChannelCadenceTracker("publicTrade"),
        }
        self.meta_events_timeline: list[dict[str, Any]] = []
        self.causal_feed_events: list[dict[str, Any]] = []
        self._channel_in_excursion: dict[str, bool] = {"books50": False, "books1": False}
        self._last_ch_frame: dict[str, tuple[int, int] | None] = {"books50": None, "books1": None}

        # Standard StreamConverter diagnostics
        self.failed: Counter = Counter()
        self.failed_samples: list[str] = []
        self.day_gaps: dict[str, list[dict[str, Any]]] = {}
        self.day_local_loss: dict[str, list[dict[str, Any]]] = {}
        self.day_switches: Counter = Counter()
        self.local_loss_partitions: list[dict[str, Any]] = []
        self.other_symbol_meta: Counter = Counter()
        self.dates_seen: set[tuple[str, str]] = set()
        self.parts: list[dict[str, Any]] = []
        self._day_lo: int | None = None
        self._day_hi: int | None = None
        self._day: str = ""

    def _fail(self, code: str, detail: str) -> None:
        self.failed[code] += 1
        if len(self.failed_samples) < 50:
            self.failed_samples.append(f"{code}:{detail}")

    def _date(self, wall: int) -> str:
        if self._day_lo is None or not (self._day_lo <= wall < self._day_hi):
            day = datetime.fromtimestamp(wall // NS, tz=timezone.utc).strftime("%Y-%m-%d")
            start = int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()) * NS
            self._day_lo, self._day_hi, self._day = start, start + DAY_NS, day
        return self._day

    def _open_exec_block(self, wall: int, reason: str, planned: bool = False) -> dict[str, Any]:
        if self.open_exec_unavail is not None and self.open_exec_unavail.get("end_wall_ns") is None:
            if reason not in self.open_exec_unavail["reasons"]:
                self.open_exec_unavail["reasons"].append(reason)
            self.open_exec_unavail["planned"] = bool(self.open_exec_unavail["planned"]) and bool(planned)
            return self.open_exec_unavail
        iv = {
            "start_wall_ns": int(wall),
            "end_wall_ns": None,
            "reason": str(reason),
            "reasons": [str(reason)],
            "planned": bool(planned),
        }
        self.execution_unavailable_intervals.append(iv)
        self.open_exec_unavail = iv
        return iv

    def _close_exec_block(self, wall: int, recovery_reason: str) -> None:
        if self.open_exec_unavail is not None and self.open_exec_unavail.get("end_wall_ns") is None:
            self.open_exec_unavail["end_wall_ns"] = int(wall)
            self.open_exec_unavail["recovery_reason"] = str(recovery_reason)
            self.open_exec_unavail["duration_ms"] = round((int(wall) - int(self.open_exec_unavail["start_wall_ns"])) / 1e6, 3)
            self.open_exec_unavail = None

    def _record_causal_telemetry_frame(
        self,
        channel: str,
        wall_ns: int,
        exch_ts_ns: int,
        *,
        valid: bool,
        is_reanchor: bool = False,
        dt_ms: float | None = None,
    ) -> None:
        lag_ns = int(wall_ns) - int(exch_ts_ns)
        is_excursion = (
            (not valid)
            or is_reanchor
            or lag_ns >= TELEMETRY_LAG_RECORD_NS
            or (dt_ms is not None and dt_ms * 1e6 >= TELEMETRY_SILENCE_RECORD_NS)
        )
        was_in = self._channel_in_excursion[channel]
        if is_excursion:
            if not was_in and self._last_ch_frame[channel] is not None:
                pw, pe = self._last_ch_frame[channel]
                self.causal_feed_events.append({
                    "channel": channel,
                    "wall_ns": int(pw),
                    "exch_ts_ns": int(pe),
                    "valid": True,
                    "tag": "pre_excursion_fresh",
                })
            self.causal_feed_events.append({
                "channel": channel,
                "wall_ns": int(wall_ns),
                "exch_ts_ns": int(exch_ts_ns),
                "valid": bool(valid),
                "is_reanchor": bool(is_reanchor),
                "lag_ms": round(lag_ns / 1e6, 3),
                "dt_ms": round(dt_ms, 3) if dt_ms is not None else None,
                "tag": "excursion_or_reanchor",
            })
            self._channel_in_excursion[channel] = True
        elif was_in:
            # Record every frame after an excursion until lag returns <= 100 ms (fresh recovery)
            self.causal_feed_events.append({
                "channel": channel,
                "wall_ns": int(wall_ns),
                "exch_ts_ns": int(exch_ts_ns),
                "valid": bool(valid),
                "lag_ms": round(lag_ns / 1e6, 3),
                "dt_ms": round(dt_ms, 3) if dt_ms is not None else None,
                "tag": "post_excursion_recovery" if lag_ns <= TELEMETRY_FRESH_LAG_NS else "post_excursion_draining",
            })
            if valid and lag_ns <= TELEMETRY_FRESH_LAG_NS:
                self._channel_in_excursion[channel] = False
        self._last_ch_frame[channel] = (int(wall_ns), int(exch_ts_ns))

    def _invalidate_depth_state(self, wall: int, reason: str, *, planned: bool = False) -> None:
        self.anchor = None
        self.pending_switch_meta = None
        self.exited_bid_prices.clear()
        self.exited_ask_prices.clear()
        self.buf.follower_depth_anchor = None
        self.buf.emit_book_clear_if_active(wall)
        self._open_exec_block(wall, reason, planned=planned)

    def _ingest_meta(self, obj: dict[str, Any], wall: int, boot: str, conn: str, epoch: int) -> tuple[int, int]:
        from tokyo_l2_bt_convert import base_asset

        ev = str(obj.get("event") or "")
        sym = str(obj.get("symbol") or "ALL").strip()
        is_all = not sym or sym.upper() == "ALL"
        if ev in CONNECTION_EVENTS:
            self.trades.add_event(wall)
        if not (is_all or base_asset(sym) == self.base):
            self.other_symbol_meta[f"{BITGET_EXCHANGE}:{ev}"] += 1
            return 0, 0

        recorded_local_loss = dropped_frames = 0
        date = self._date(wall)
        gk = f"{BITGET_EXCHANGE}|{date}"
        reason_str = str(obj.get("reason") or "")
        planned = bool(obj.get("planned")) or ("planned" in reason_str.lower())

        self.meta_events_timeline.append({
            "wall_ns": int(wall),
            "event": ev,
            "symbol": sym,
            "planned": planned,
            "reason": reason_str,
            "unavailable_since_wall_ns": int(obj["unavailable_since_wall_ns"]) if obj.get("unavailable_since_wall_ns") is not None else None,
            "boot_id": str(obj.get("boot_id") or boot or ""),
            "conn_id": str(obj.get("conn_id") or conn or ""),
            "epoch": int(obj["epoch"]) if obj.get("epoch") is not None else int(epoch),
            "from_conn": obj.get("from"),
            "to_conn": obj.get("to"),
        })

        if ev == "GAP_START":
            self.meta_outage_active = True
            self.day_gaps.setdefault(gk, []).append(
                {"start_wall_ns": wall, "end_wall_ns": None, "reason": reason_str}
            )
            self.initial_exemption_closed = True
            self._invalidate_depth_state(wall, f"GAP_START:{reason_str}", planned=False)
        elif ev == "GAP_END":
            self.meta_outage_active = False
            gaps = self.day_gaps.setdefault(gk, [])
            if gaps and gaps[-1]["end_wall_ns"] is None:
                gaps[-1]["end_wall_ns"] = wall
            else:
                gaps.append({"start_wall_ns": None, "end_wall_ns": wall, "reason": "gap_end_cross_day"})
        elif ev == "LOCAL_LOSS":
            dropped = int(obj.get("dropped_frames", obj.get("dropped", 1)))
            recorded_local_loss += 1
            dropped_frames += dropped
            self.day_local_loss.setdefault(gk, []).append(
                {"wall_ns": wall, "dropped": dropped, "reason": reason_str}
            )
            self.initial_exemption_closed = True
            self._invalidate_depth_state(wall, f"LOCAL_LOSS:{reason_str}", planned=False)
        elif ev == "LATE_FRAME_REJECTED":
            dropped = int(obj.get("dropped_frames", 1))
            wid = str(obj.get("target_window_id") or obj.get("loss_attributed_window_id") or "")
            recorded_local_loss += 1
            dropped_frames += dropped
            self.day_local_loss.setdefault(f"{BITGET_EXCHANGE}|{wid[:10] if len(wid) >= 10 else date}", []).append(
                {"wall_ns": int(obj.get("orig_recv_wall_ns") or wall), "dropped": dropped,
                 "reason": f"late_frame_rejected_for_{wid or 'prior_window'}"}
            )
        elif ev == "SWITCH":
            self.day_switches[gk] += 1
            self.initial_exemption_closed = True
            if not planned:
                # Unplanned failover (e.g., ws_read_error / connection reset): no continuity evidence!
                self.meta_outage_active = True
                self._invalidate_depth_state(wall, f"SWITCH_UNPLANNED:{reason_str}", planned=False)
                self.switch_events_log.append({
                    "wall_ns": int(wall), "planned": False, "reason": reason_str,
                    "action": "invalidated_immediately",
                })
            else:
                # Planned switch: defer continuity judgment until next frame (or DEPTH_UNAVAILABLE)
                self.pending_switch_meta = {
                    "wall_ns": int(wall),
                    "planned": True,
                    "reason": reason_str,
                    "from": obj.get("from"),
                    "to": obj.get("to"),
                }
        elif ev == "DEPTH_UNAVAILABLE":
            self.meta_outage_active = True
            self.initial_exemption_closed = True
            since_ns = int(obj.get("unavailable_since_wall_ns") or wall)
            self._invalidate_depth_state(wall, f"DEPTH_UNAVAILABLE:{reason_str}", planned=planned)
            ivs = self.buf.depth_unavailable_intervals
            if not ivs or ivs[-1].get("end_wall_ns") is not None:
                ivs.append({
                    "start_wall_ns": since_ns,
                    "meta_recv_wall_ns": int(wall),
                    "end_wall_ns": None,
                    "reason": reason_str or ev,
                    "planned": planned,
                    "boot_id": str(obj.get("boot_id") or boot or ""),
                    "conn_id": str(obj.get("conn_id") or conn or ""),
                    "epoch": int(obj["epoch"]) if obj.get("epoch") is not None else int(epoch),
                })
            else:
                iv = ivs[-1]
                iv["planned"] = bool(iv.get("planned")) and planned
                iv["boot_id"] = str(obj.get("boot_id") or boot or iv.get("boot_id") or "")
                iv["conn_id"] = str(obj.get("conn_id") or conn or iv.get("conn_id") or "")
                iv["epoch"] = int(obj["epoch"]) if obj.get("epoch") is not None else int(epoch)
        elif ev == "DEPTH_RECOVERED" and not is_all:
            self.meta_outage_active = False
            self.buf.depth_recovered_count += 1

        return recorded_local_loss, dropped_frames

    def _emit_full_snapshot_anchor(
        self,
        *,
        bids: dict[float, float],
        asks: dict[float, float],
        exch_ts_ns: int,
        local_ts_ns: int,
        boot: str,
        conn: str,
        epoch: int,
        seq: int | None,
        reason: str,
    ) -> None:
        from hftbacktest import BUY_EVENT, DEPTH_CLEAR_EVENT, DEPTH_SNAPSHOT_EVENT, SELL_EVENT

        buf = self.buf
        if exch_ts_ns > local_ts_ns:
            buf.exch_ahead_of_local_count += 1
        buf.close_unavailable_interval_on_snapshot(
            boot_id=boot, conn_id=conn, epoch=epoch, recovered_wall_ns=local_ts_ns,
        )
        self.meta_outage_active = False
        buf.hbt_rows.append((DEPTH_CLEAR_EVENT, exch_ts_ns, local_ts_ns, 0.0, 0.0, 0, 0, 0.0))
        bid_items = sorted(bids.items(), key=lambda x: x[0], reverse=True)
        ask_items = sorted(asks.items(), key=lambda x: x[0])
        for px, qty in bid_items:
            buf.hbt_rows.append((DEPTH_SNAPSHOT_EVENT | BUY_EVENT, exch_ts_ns, local_ts_ns, px, qty, 0, 0, 0.0))
        for px, qty in ask_items:
            buf.hbt_rows.append((DEPTH_SNAPSHOT_EVENT | SELL_EVENT, exch_ts_ns, local_ts_ns, px, qty, 0, 0, 0.0))
        buf.last_exch_ts = max(buf.last_exch_ts, exch_ts_ns)
        buf.last_local_ts = max(buf.last_local_ts, local_ts_ns)
        buf.apply_levels(True, bid_items, ask_items, local_ts_ns)
        self.exited_bid_prices.clear()
        self.exited_ask_prices.clear()
        self.anchor = {
            "boot_id": boot,
            "conn_id": conn,
            "epoch": epoch,
            "seq": seq,
            "last_exch_ts_ns": exch_ts_ns,
            "last_local_ts_ns": local_ts_ns,
            "confirmed": True,
        }
        buf.follower_depth_anchor = {
            "boot_id": boot,
            "conn_id": conn,
            "epoch": epoch,
            "seq": seq,
            "awaiting_delta": False,
        }
        self.pending_switch_meta = None
        self.initial_exemption_closed = True
        self.last_book_exch_ts = max(self.last_book_exch_ts, exch_ts_ns)
        if self.first_real_snapshot_wall_ns is None:
            self.first_real_snapshot_wall_ns = local_ts_ns
        # Valid full snapshot self-confirms immediately (§3.1)
        self._close_exec_block(local_ts_ns, f"valid_snapshot_anchor:{reason}")
        self.diff_stats["books50_anchor_snapshots"] += 1
        self.diff_stats["books50_anchor_hbt_rows"] += 1 + len(bid_items) + len(ask_items)

    def _apply_books50_item(
        self,
        *,
        is_snapshot: bool,
        seq: int | None,
        exch_ts_ns: int,
        local_ts_ns: int,
        raw_bids: Any,
        raw_asks: Any,
        boot: str,
        conn: str,
        epoch: int,
        c: Counter,
    ) -> None:
        from hftbacktest import BUY_EVENT, DEPTH_EVENT, SELL_EVENT

        dt_ms = self.cadence["books50"].observe(
            local_ts_ns, exch_ts_ns, in_meta_window=(self.meta_outage_active or self.anchor is None),
        )
        self.diff_stats["books50_frames_total"] += 1
        if not is_snapshot:
            self.books50_non_snapshot_frames += 1
            self.diff_stats["books50_unexpected_update_frames"] += 1
            # Fail-closed if an unexpected delta frame arrives without anchor or violates protocol
            self._invalidate_depth_state(local_ts_ns, "unexpected_books50_non_snapshot_frame", planned=False)
            self.buf.record_unrebuildable_depth(
                reason="unexpected_books50_non_snapshot_frame", wall_ns=local_ts_ns, conn_id=conn, epoch=epoch,
            )
            self._record_causal_telemetry_frame("books50", local_ts_ns, exch_ts_ns, valid=False, dt_ms=dt_ms)
            return

        c["books50_snapshot_frames"] += 1
        bids, asks, err = validate_bitget_books50_snapshot(raw_bids, raw_asks)
        if err is not None or bids is None or asks is None:
            self.diff_stats["books50_invalid_snapshots"] += 1
            self.diff_stats[f"books50_invalid_reason:{err}"] += 1
            self._invalidate_depth_state(local_ts_ns, f"invalid_books50_snapshot:{err}", planned=False)
            self.buf.record_unrebuildable_depth(
                reason=f"invalid_books50_snapshot:{err}", wall_ns=local_ts_ns, conn_id=conn, epoch=epoch,
            )
            self._record_causal_telemetry_frame("books50", local_ts_ns, exch_ts_ns, valid=False, dt_ms=dt_ms)
            return

        self.diff_stats["books50_raw_naive_hbt_rows"] += 1 + len(bids) + len(asks)

        # Case A: No active anchor (day start, or after invalidation / outage)
        if self.anchor is None:
            reason = "initial_day_snapshot" if self.first_real_snapshot_wall_ns is None else "post_invalidation_recovery"
            self._emit_full_snapshot_anchor(
                bids=bids, asks=asks, exch_ts_ns=exch_ts_ns, local_ts_ns=local_ts_ns,
                boot=boot, conn=conn, epoch=epoch, seq=seq, reason=reason,
            )
            self._record_causal_telemetry_frame("books50", local_ts_ns, exch_ts_ns, valid=True, is_reanchor=True, dt_ms=dt_ms)
            return

        # Case B: Connection identity changed -> evaluate continuity evidence (§3.1)
        same_conn = (
            self.anchor["boot_id"] == boot
            and self.anchor["conn_id"] == conn
            and self.anchor["epoch"] == epoch
        )
        if not same_conn:
            cont_ok, cont_reason = evaluate_switch_continuity(
                self.anchor,
                next_boot=boot, next_conn=conn, next_epoch=epoch,
                next_seq=seq, next_exch_ts_ns=exch_ts_ns, next_local_ts_ns=local_ts_ns,
                pending_switch_meta=self.pending_switch_meta,
                max_gap_ns=self.switch_continuity_max_gap_ns,
            )
            self.switch_events_log.append({
                "wall_ns": int(local_ts_ns),
                "from_anchor": {k: self.anchor.get(k) for k in ("boot_id", "conn_id", "epoch", "seq")},
                "to_conn": {"boot_id": boot, "conn_id": conn, "epoch": epoch, "seq": seq},
                "continuity_preserved": cont_ok,
                "reason": cont_reason,
            })
            if not cont_ok:
                self.diff_stats["switch_reanchored"] += 1
                self._invalidate_depth_state(
                    int((self.pending_switch_meta or {}).get("wall_ns") or local_ts_ns),
                    f"switch_no_continuity:{cont_reason}",
                    planned=bool((self.pending_switch_meta or {}).get("planned", False)),
                )
                self._emit_full_snapshot_anchor(
                    bids=bids, asks=asks, exch_ts_ns=exch_ts_ns, local_ts_ns=local_ts_ns,
                    boot=boot, conn=conn, epoch=epoch, seq=seq, reason=f"switch_reanchor:{cont_reason}",
                )
                self._record_causal_telemetry_frame("books50", local_ts_ns, exch_ts_ns, valid=True, is_reanchor=True, dt_ms=dt_ms)
                return
            self.diff_stats["switch_continuity_preserved"] += 1
            self.anchor["boot_id"] = boot
            self.anchor["conn_id"] = conn
            self.anchor["epoch"] = epoch
            self.pending_switch_meta = None

        # Case C: Same verified continuous stream -> guard against stale/out-of-order/duplicate frames
        prev_seq = self.anchor.get("seq")
        if prev_seq is not None and seq is not None and seq < prev_seq:
            self.diff_stats["books50_seq_regression_skipped"] += 1
            return
        if exch_ts_ns < int(self.anchor["last_exch_ts_ns"]):
            self.diff_stats["books50_exch_ts_regression_skipped"] += 1
            return
        if prev_seq is not None and seq is not None and seq == prev_seq and bids == self.buf.bids and asks == self.buf.asks:
            self.diff_stats["books50_duplicate_frames_skipped"] += 1
            return

        # Compute exact Snapshot-to-Delta Diff
        bid_updates, ask_updates, dstats = diff_books50_snapshot(
            self.buf.bids, self.buf.asks, bids, asks,
            exited_bid_prices=self.exited_bid_prices,
            exited_ask_prices=self.exited_ask_prices,
        )
        for k, v in dstats.items():
            self.diff_stats[k] += v

        buf = self.buf
        if exch_ts_ns > local_ts_ns:
            buf.exch_ahead_of_local_count += 1
        n_emitted = len(bid_updates) + len(ask_updates)
        if n_emitted == 0:
            self.diff_stats["books50_identical_frames_zero_diff"] += 1
            # Keep edge_samples cadence synchronized with every valid books50 frame
            buf.apply_levels(False, [], [], local_ts_ns)
        else:
            self.diff_stats["books50_diff_frames_with_changes"] += 1
            self.diff_stats["books50_diff_events_emitted"] += n_emitted
            for px, qty in bid_updates:
                buf.hbt_rows.append((DEPTH_EVENT | BUY_EVENT, exch_ts_ns, local_ts_ns, px, qty, 0, 0, 0.0))
            for px, qty in ask_updates:
                buf.hbt_rows.append((DEPTH_EVENT | SELL_EVENT, exch_ts_ns, local_ts_ns, px, qty, 0, 0, 0.0))
            buf.apply_levels(False, bid_updates, ask_updates, local_ts_ns)
            # Invariant self-check: diff-rebuilt book MUST match full snapshot identically
            if buf.bids == bids and buf.asks == asks:
                self.books50_parity_checks_passed += 1
            else:
                self.books50_parity_checks_failed += 1
                self._fail("books50_diff_book_parity_mismatch", f"wall={local_ts_ns}")

        buf.last_exch_ts = max(buf.last_exch_ts, exch_ts_ns)
        buf.last_local_ts = max(buf.last_local_ts, local_ts_ns)
        self.anchor["seq"] = seq
        self.anchor["last_exch_ts_ns"] = exch_ts_ns
        self.anchor["last_local_ts_ns"] = local_ts_ns
        self.buf.follower_depth_anchor = {
            "boot_id": boot, "conn_id": conn, "epoch": epoch, "seq": seq, "awaiting_delta": False,
        }
        self.last_book_exch_ts = max(self.last_book_exch_ts, exch_ts_ns)
        self._record_causal_telemetry_frame("books50", local_ts_ns, exch_ts_ns, valid=True, is_reanchor=False, dt_ms=dt_ms)

    def _apply_books1_batch(self, obj: dict[str, Any], wall_ns: int, c: Counter) -> None:
        data_list = obj.get("data") or []
        fallback_ms = int(obj.get("ts") or (wall_ns // 1_000_000))
        for item in data_list:
            parsed, err = validate_bitget_books1_item(item, fallback_ms)
            if err is not None or parsed is None:
                self.books1_invalid_counts[err or "unknown"] += 1
                self.diff_stats["books1_invalid_frames"] += 1
                if self.books1_state_valid or not self.books1_ever_valid:
                    if self.books1_open_invalid is None:
                        self.books1_open_invalid = {
                            "start_wall_ns": int(wall_ns),
                            "end_wall_ns": None,
                            "reasons": [err or "unknown"],
                            "invalid_frames": 1,
                        }
                        self.books1_invalid_intervals.append(self.books1_open_invalid)
                    else:
                        self.books1_open_invalid["invalid_frames"] += 1
                        if (err or "unknown") not in self.books1_open_invalid["reasons"]:
                            self.books1_open_invalid["reasons"].append(err or "unknown")
                self.books1_state_valid = False
                self._record_causal_telemetry_frame("books1", wall_ns, fallback_ms * 1_000_000, valid=False)
                continue

            exch_ts = int(parsed["exch_ts_ns"])
            dt_ms = self.cadence["books1"].observe(
                wall_ns, exch_ts, in_meta_window=(self.meta_outage_active or self.anchor is None),
            )
            if exch_ts > wall_ns:
                self.books1_exch_ahead_of_local += 1
            if self._last_books1_exch_ns >= 0 and exch_ts < self._last_books1_exch_ns:
                self.books1_exch_non_mono += 1
            self._last_books1_exch_ns = exch_ts

            if self.books1_open_invalid is not None:
                self.books1_open_invalid["end_wall_ns"] = int(wall_ns)
                self.books1_open_invalid["duration_ms"] = round(
                    (int(wall_ns) - int(self.books1_open_invalid["start_wall_ns"])) / 1e6, 3
                )
                self.books1_open_invalid = None
            self.books1_state_valid = True
            self.books1_ever_valid = True
            self.buf.bbo_rows.append((
                wall_ns, exch_ts,
                parsed["bid_px"], parsed["bid_qty"],
                parsed["ask_px"], parsed["ask_qty"],
                parsed["mid_px"],
            ))
            c["l1"] += 1
            self.diff_stats["books1_valid_frames"] += 1
            self._record_causal_telemetry_frame("books1", wall_ns, exch_ts, valid=True, dt_ms=dt_ms)

    def _apply_trades(self, obj: dict[str, Any], inst_id: str, wall: int, boot: str, conn: str, epoch: int, c: Counter) -> None:
        from hftbacktest import BUY_EVENT, SELL_EVENT, TRADE_EVENT

        parsed, violations = parse_and_validate_bitget_trades(obj, wall, inst_id)
        for v in violations:
            self._fail("unexpected_bitget_special_trade_type", f"{v['reason']}:tid={v.get('trade_id')}")
            if len(self.special_trade_violations) < 50:
                self.special_trade_violations.append(v)
        if not parsed:
            return
        c["trade_frames"] += 1
        buf = self.buf
        for tr in parsed:
            self.trade_raw_seen += 1
            self.trade_rpi_explicit_false_raw += 1
            if not self.trades.observe(tr["dedup_key"], tr["raw_trade"], (boot, conn, epoch), wall):
                c["trade_duplicate_copies"] += 1
                continue
            exch_ts = int(tr["exch_ts_ns"])
            self.cadence["publicTrade"].observe(
                wall, exch_ts, in_meta_window=(self.meta_outage_active or self.anchor is None),
            )
            if exch_ts > wall:
                buf.exch_ahead_of_local_count += 1
            side_flag = BUY_EVENT if tr["is_buy"] else SELL_EVENT
            px, qty = float(tr["price"]), float(tr["qty"])
            buf.hbt_rows.append((TRADE_EVENT | side_flag, exch_ts, wall, px, qty, 0, 0, 0.0))
            buf.last_exch_ts = max(buf.last_exch_ts, exch_ts)
            buf.last_local_ts = max(buf.last_local_ts, wall)
            self.trade_rpi_explicit_false_emitted += 1
            self.trade_notional_emitted_usdt += px * qty
            c["trades_emitted"] += 1
        self.trades.resolve(wall)

    def process_partition(
        self,
        data_path: Path,
        manifest_path: Path,
        parts_dir: Path,
        progress_every: int = 2_000_000,
    ) -> dict[str, Any]:
        import zstandard as zstd
        from archive_sync import verify_local_partition
        from data_coverage import normalize_manifest_window, record_monotonic_producer_key
        from tokyo_l2_bt_stream_convert import _decode, _rx_dups_against, event_histogram, frozen_sort_key, peak_rss_mb
        from tokyo_l2_exchange_adapters import to_base_symbol

        data_path, manifest_path, parts_dir = Path(data_path), Path(manifest_path), Path(parts_dir)
        t0 = time.time()
        checked = verify_local_partition(data_path, manifest_path)
        t_verify = time.time() - t0
        mf = checked["manifest"]
        exchange = str(mf["exchange"])
        if exchange != BITGET_EXCHANGE:
            raise ValueError(f"BitgetSnapshotDiffStreamConverter only accepts {BITGET_EXCHANGE}, got {exchange}")

        norm = normalize_manifest_window(mf, fallback_file_name=data_path.name)
        st = self.ex_state
        key = frozen_sort_key(mf, data_path)
        if st.last_sort_key is not None and key <= st.last_sort_key:
            raise ValueError(f"{exchange}: partition {data_path.name} is not after the previous one")
        in_cov = self.coverage is not None and norm["date_utc"] == self.coverage.date
        if in_cov:
            self.coverage.observe_partition(mf)

        boot = norm["boot_id"]
        self.current_window = norm["window_id"]
        if self.initial_window is None:
            self.initial_window = self.current_window
            if not self.buf.seen_snapshot:
                self._open_exec_block(int(norm["planned_start_wall_ns"]), "sample_initialization", planned=False)
        if boot != st.prev_boot:
            st.prev_boot, st.prev_file_last_rx_seq, st.prev_file_had_late_frames = boot, None, False
            st.boot_rx_blocks, st.producer_prev_mono = [], {}

        before_hbt_rows = len(self.buf.hbt_rows)
        c: Counter = Counter()
        rxs = array("q")
        recorded_local_loss = dropped_frames = 0
        needle = self.follower_symbol
        base = self.base
        prev_mono = st.producer_prev_mono
        coverage = self.coverage if in_cov else None

        dctx = zstd.ZstdDecompressor()
        with data_path.open("rb") as fh, dctx.stream_reader(fh) as reader:
            text = io.TextIOWrapper(reader, encoding="utf-8", errors="strict")
            for line_no, line in enumerate(text, start=1):
                trimmed = line.rstrip("\n")
                if not trimmed:
                    continue
                parts = trimmed.split("\t", 6)
                if len(parts) != 7:
                    raise ValueError(f"{data_path.name}:{line_no}: expected 7 TSV columns, got {len(parts)}")
                wall, mono, conn, epoch, rx = int(parts[0]), int(parts[1]), parts[2], int(parts[3]), int(parts[4])
                kind, raw = parts[5], parts[6]
                rxs.append(rx)
                c["lines"] += 1
                if progress_every and c["lines"] % progress_every == 0:
                    print(
                        f"PROGRESS {exchange} {norm['window_id']} lines={c['lines']} "
                        f"elapsed={time.time() - t0:.1f}s peak_rss={peak_rss_mb()}MB",
                        flush=True,
                    )

                obj = None
                if kind == "META":
                    obj = json.loads(raw)
                    c["decoded"] += 1
                    pkey = record_monotonic_producer_key(exchange, kind, conn, epoch, obj)
                else:
                    pkey = (f"{exchange}_ws", conn, epoch)
                pm = prev_mono.get(pkey)
                if pm is not None and mono < pm:
                    self._fail("recv_mono_ns_regressed", f"{exchange}:{data_path.name}:{pkey}:prev={pm},curr={mono}")
                prev_mono[pkey] = mono

                if kind == "META":
                    c["meta"] += 1
                    if not isinstance(obj, dict):
                        self._fail("meta_not_object", f"{exchange}:{data_path.name}:{line_no}")
                        continue
                    rl, df = self._ingest_meta(obj, wall, boot, conn, epoch)
                    recorded_local_loss += rl
                    dropped_frames += df
                    continue

                c["data"] += 1
                if "publicTrade" in raw:
                    self.trades.conn_first_trade.setdefault((boot, conn, epoch), wall)
                if needle not in raw:
                    c["dropped_prefilter"] += 1
                    continue
                obj = _decode(kind, raw)
                c["decoded"] += 1
                if not isinstance(obj, dict):
                    c["dropped_after_decode"] += 1
                    continue
                arg = obj.get("arg")
                data_list = obj.get("data")
                if not isinstance(arg, dict) or not isinstance(data_list, list):
                    c["dropped_after_decode"] += 1
                    continue
                channel = str(arg.get("topic") or arg.get("channel") or "")
                inst_id = str(arg.get("symbol") or arg.get("instId") or "")
                if not inst_id or to_base_symbol(inst_id) != base:
                    c["dropped_after_decode"] += 1
                    continue

                if coverage is not None:
                    coverage.observe_record(exchange, {"kind": kind, "recv_wall_ns": wall, "payload": obj})
                self.dates_seen.add((exchange, self._date(wall)))

                if channel == "books50":
                    is_snap = str(obj.get("action") or "") == "snapshot"
                    for item in data_list:
                        if not isinstance(item, dict):
                            continue
                        exch_ms = int(item.get("ts") or obj.get("ts") or (wall // 1_000_000))
                        raw_bids = item["b"] if "b" in item else item.get("bids")
                        raw_asks = item["a"] if "a" in item else item.get("asks")
                        seq_val = int(item["seq"]) if item.get("seq") is not None else None
                        self._apply_books50_item(
                            is_snapshot=is_snap,
                            seq=seq_val,
                            exch_ts_ns=exch_ms * 1_000_000,
                            local_ts_ns=wall,
                            raw_bids=raw_bids,
                            raw_asks=raw_asks,
                            boot=boot, conn=conn, epoch=epoch, c=c,
                        )
                elif channel == "books1":
                    self._apply_books1_batch(obj, wall, c)
                elif channel == "publicTrade":
                    self._apply_trades(obj, inst_id, wall, boot, conn, epoch, c)
                else:
                    c["dropped_after_decode"] += 1

        # rx_seq monotonic & duplicate check (exact parity with StreamConverter._finish_rx_seq)
        np = self._np
        arr = np.frombuffer(rxs, dtype=np.int64).copy() if len(rxs) else np.empty(0, dtype=np.int64)
        if len(arr):
            first = int(arr[0])
            if st.prev_file_last_rx_seq is not None and not st.prev_file_had_late_frames and first <= st.prev_file_last_rx_seq:
                self._fail("rx_seq_non_monotonic", f"{exchange}:{data_path.name}:prev={st.prev_file_last_rx_seq},curr={first}")
            bad = np.flatnonzero(np.diff(arr) <= 0)
            for i in bad[:5].tolist():
                self._fail("rx_seq_non_monotonic", f"{exchange}:{data_path.name}:prev={int(arr[i])},curr={int(arr[i + 1])}")
            if len(bad) > 5:
                self.failed["rx_seq_non_monotonic"] += len(bad) - 5
            uniq = np.unique(arr)
            dups = len(arr) - len(uniq) + _rx_dups_against(st.boot_rx_blocks, uniq)
            if dups:
                self.failed["rx_seq_duplicate_in_boot"] += dups
                self.failed_samples.append(f"rx_seq_duplicate_in_boot:{exchange}:{data_path.name}:count={dups}")
            contiguous = int(uniq[-1]) - int(uniq[0]) + 1 == len(uniq)
            st.boot_rx_blocks.append(("range", int(uniq[0]), int(uniq[-1])) if contiguous else ("array", uniq))
            last = int(arr[-1])
            st.prev_file_last_rx_seq = last if st.prev_file_last_rx_seq is None else max(st.prev_file_last_rx_seq, last)
        st.prev_file_had_late_frames = int(norm["late_frames_accepted"]) > 0

        manifest_local_loss = int(mf.get("local_loss_lines") or 0) + int(mf.get("late_frames_rejected") or 0)
        if recorded_local_loss or manifest_local_loss:
            self.local_loss_partitions.append({
                "exchange": exchange, "date_utc": mf["date_utc"], "window_id": norm["window_id"], "boot_id": boot,
                "data_file": data_path.name, "manifest_local_loss_lines": manifest_local_loss,
                "recorded_local_loss_lines": recorded_local_loss, "recorded_dropped_frames": dropped_frames,
            })
        st.last_sort_key = key
        st.counts.update(c)

        # Drain partition outputs to compressed temporary NPZ part
        parts_dir.mkdir(parents=True, exist_ok=True)
        pname = f"{exchange}_{norm['window_id'].replace(':', '')}_{len(self.parts):04d}"
        tmp = parts_dir / f"{pname}.tmp.npz"
        hbt = self.buf.hbt_rows.drain()
        l1 = self.buf.bbo_rows.drain()
        edges = self.buf.edge_samples.drain()
        if before_hbt_rows + len(hbt) != len(self.buf.hbt_rows):
            raise AssertionError("HBT row offsets are not contiguous")
        np.savez_compressed(
            tmp, hbt_raw=hbt, l1=l1, edges=edges,
            hbt_offset=np.array([before_hbt_rows], dtype=np.int64),
        )
        ppath = parts_dir / f"{pname}.npz"
        tmp.replace(ppath)
        summary = {
            "exchange": exchange,
            "window_id": norm["window_id"],
            "date_utc": norm["date_utc"],
            "boot_id": boot,
            "data_file": data_path.name,
            "data_sha256": mf["sha256"],
            "data_bytes": int(mf["bytes"]),
            "part_file": ppath.name,
            "part_sha256": sha256_file(ppath),
            "rows": {
                "hbt_raw": int(len(hbt)),
                "l1": int(len(l1)),
                "edges": int(len(edges)),
                "hbt_offset": before_hbt_rows,
                "hbt_types": event_histogram(hbt) if len(hbt) else {},
            },
            "counts": dict(c),
            "verify_s": round(t_verify, 2),
            "elapsed_s": round(time.time() - t0, 2),
            "peak_rss_mb": peak_rss_mb(),
        }
        self.parts.append(summary)
        return summary

    def gate_report(self, meta_dir: Path | None) -> tuple[list[str], dict[str, Any]]:
        from qa_convert import load_chrony_uncertified_intervals, load_spec_change_isolations

        self.trades.resolve(None)
        buf = self.buf
        for iv in [iv for iv in buf.depth_unavailable_intervals if iv.get("end_wall_ns") is None]:
            buf.record_unrebuildable_depth(
                reason="depth_unavailable_unrecovered",
                wall_ns=int(iv.get("start_wall_ns") or 0),
                conn_id=str(iv.get("conn_id") or ""),
                epoch=int(iv.get("epoch") or 0),
            )
            iv["end_wall_ns"] = -1

        failed = [f"{k}:{n}" for k, n in sorted(self.failed.items())]
        coverage_report = self.coverage.report(meta_dir) if self.coverage is not None else {"status": "not_assessed"}
        chrony = load_chrony_uncertified_intervals(meta_dir)
        specs = load_spec_change_isolations(meta_dir)

        if self.coverage is not None and coverage_report["status"] != "complete":
            failed.append("incomplete_utc_day_coverage")
        if self.local_loss_partitions:
            failed.append("local_loss_detected_under_strict_zero_loss_gate")
        if self.coverage is not None and (any(self.day_gaps.values()) or chrony.get(self.coverage.date)):
            failed.append("complete_day_gap_or_uncertified_clock")
        if self.trades.issues():
            failed.append(f"{BITGET_EXCHANGE}_unexplained_duplicate_trades:{self.trades.issues()}")
        if not buf.seen_snapshot:
            failed.append("missing_l2_snapshot_anchor")
        if buf.unrebuildable_depth_reasons:
            failed.append(f"{BITGET_EXCHANGE}_depth_unrebuildable:" + ",".join(buf.unrebuildable_depth_reasons))
        if self.books50_parity_checks_failed > 0:
            failed.append(f"books50_diff_parity_failed:{self.books50_parity_checks_failed}")
        if self.special_trade_violations:
            failed.append(f"bitget_unexpected_special_trades:{len(self.special_trade_violations)}")

        raw_naive = int(self.diff_stats.get("books50_raw_naive_hbt_rows", 0))
        emitted_depth = int(self.diff_stats.get("books50_anchor_hbt_rows", 0)) + int(
            self.diff_stats.get("books50_diff_events_emitted", 0)
        )
        comp_ratio = round(emitted_depth / raw_naive, 6) if raw_naive > 0 else None
        reduction_pct = round(100.0 * (1.0 - emitted_depth / raw_naive), 3) if raw_naive > 0 else None

        diag = {
            "coverage": coverage_report,
            "chrony_uncertified_samples": {d: len(v) for d, v in chrony.items()},
            "spec_changes": {f"{ex}|{d}": v for (ex, d), v in specs.items()},
            "gaps": self.day_gaps,
            "local_loss": self.day_local_loss,
            "local_loss_partitions": self.local_loss_partitions,
            "switches": dict(self.day_switches),
            "switch_events_log": self.switch_events_log,
            "failed_samples": self.failed_samples,
            "trade_dedup": {
                **dict(self.trades.counts),
                "issue_samples": self.trades.samples,
                "connection_events": len(self.trades.conn_events),
                "connections_with_trades": len(self.trades.conn_first_trade),
            },
            "trade_audit": {
                "trades_raw_seen": int(self.trade_raw_seen),
                "trades_emitted": int(self.trades.counts.get("trades_emitted", 0)),
                "trades_duplicate_dropped": int(self.trade_raw_seen - self.trades.counts.get("trades_emitted", 0)),
                "trade_notional_emitted_usdt": round(float(self.trade_notional_emitted_usdt), 4),
                "isRPI_explicit_false_raw": int(self.trade_rpi_explicit_false_raw),
                "isRPI_explicit_false_emitted": int(self.trade_rpi_explicit_false_emitted),
                "special_trade_violations_count": len(self.special_trade_violations),
                "special_trade_violation_samples": self.special_trade_violations[:20],
            },
            "snapshot_diff_audit": {
                **dict(self.diff_stats),
                "books50_emitted_depth_hbt_rows": emitted_depth,
                "books50_diff_to_raw_ratio": comp_ratio,
                "books50_row_reduction_pct": reduction_pct,
                "books50_non_snapshot_frames": int(self.books50_non_snapshot_frames),
                "books50_parity_checks_passed": int(self.books50_parity_checks_passed),
                "books50_parity_checks_failed": int(self.books50_parity_checks_failed),
            },
            "books1_guardrail_audit": {
                "valid_frames": int(self.diff_stats.get("books1_valid_frames", 0)),
                "invalid_frames": int(self.diff_stats.get("books1_invalid_frames", 0)),
                "invalid_counts_by_reason": dict(self.books1_invalid_counts),
                "invalid_intervals": self.books1_invalid_intervals,
                "exch_ahead_of_local": int(self.books1_exch_ahead_of_local),
                "exch_ts_non_mono": int(self.books1_exch_non_mono),
            },
            "execution_unavailable_intervals": self.execution_unavailable_intervals,
            "depth_unavailable_intervals": buf.depth_unavailable_intervals,
            "unrebuildable_depth_intervals": buf.unrebuildable_depth_intervals,
            "other_symbol_meta": dict(self.other_symbol_meta),
            "exch_ahead_of_local": {BITGET_EXCHANGE: int(buf.exch_ahead_of_local_count)},
            "channel_cadence": {ch: tr.summary() for ch, tr in self.cadence.items()},
            "causal_feed_telemetry": {
                "meta_events": self.meta_events_timeline,
                "feed_events": self.causal_feed_events,
                "books50_gaps_ge_500ms": self.cadence["books50"].all_ge_500ms,
                "books1_gaps_ge_500ms": self.cadence["books1"].all_ge_500ms,
            },
            "records": {BITGET_EXCHANGE: dict(self.ex_state.counts)},
        }
        return failed, diag

    def _load_parts(self, parts_dir: Path, key: str, dtype: Any) -> Any:
        np = self._np
        arrays = []
        for p in self.parts:
            f = parts_dir / p["part_file"]
            if sha256_file(f) != p["part_sha256"]:
                raise ValueError(f"part output changed: {f.name}")
            with np.load(f) as z:
                arr = z[key]
            if arr.dtype.fields != dtype.fields or arr.dtype.itemsize != dtype.itemsize:
                raise ValueError(f"part {f.name}:{key} dtype {arr.dtype} != {dtype}")
            arrays.append(arr.view(dtype))
        return np.concatenate(arrays) if arrays else np.empty(0, dtype=dtype)

    def finalize(
        self,
        parts_dir: Path,
        out_dir: Path,
        meta_dir: Path | None,
        label_date: str,
        *,
        allow_known_gaps: bool = False,
    ) -> dict[str, Any]:
        from hftbacktest import EXCH_EVENT, event_dtype
        from qa_convert import _order_and_validate_hbt_events
        from tokyo_l2_bt_stream_convert import (
            BBO_DTYPE,
            EDGE_DTYPE,
            dir_bytes,
            event_histogram,
            only_known_gap_failures,
            peak_rss_mb,
        )

        np = self._np
        t0 = time.time()
        out_dir = Path(out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        failed, diag = self.gate_report(meta_dir)
        report: dict[str, Any] = {
            "converter": "scripts/tokyo_l2_bitget_stream_convert_v3.py",
            "converter_version": CONVERTER_VERSION,
            "making_exchange": BITGET_EXCHANGE,
            "base_symbol": self.base,
            "native_symbol": self.follower_symbol,
            "label_date": label_date,
            "mode": "complete_day" if self.coverage is not None else "sample_no_coverage",
            "first_real_snapshot_wall_ns": self.first_real_snapshot_wall_ns,
            "failed_items": failed,
            "parts": self.parts,
            **diag,
            "artifacts": [],
        }

        can_write = (not failed) or (bool(allow_known_gaps) and only_known_gap_failures(failed))
        if not can_write:
            report["status"] = "blocked"
        else:
            ymd = label_date.replace("-", "")
            base = self.base

            def save(kind: str, path: Path, rows: int, **arrays: Any) -> None:
                np.savez_compressed(path, **arrays)
                report["artifacts"].append({
                    "kind": kind,
                    "path": path.name,
                    "rows": int(rows),
                    "bytes": int(path.stat().st_size),
                    "sha256": sha256_file(path),
                })

            raw = self._load_parts(Path(parts_dir), "hbt_raw", event_dtype)
            if len(raw) != len(self.buf.hbt_rows):
                raise AssertionError(f"HBT rows {len(raw)} != emitted {len(self.buf.hbt_rows)}")
            ordered, order_diag = _order_and_validate_hbt_events(
                raw,
                exchange=BITGET_EXCHANGE,
                symbol=base,
                date_utc=label_date,
                stream_kind="follower_l2_hbt",
                local_book_clears=self.buf.local_book_clears,
            )
            del raw

            # Same-timestamp diagnostics (explicitly required by §6)
            n_ord = int(len(ordered))
            same_local_ts_pairs = int(np.sum(np.diff(ordered["local_ts"]) == 0)) if n_ord > 1 else 0
            exch_mask = (ordered["ev"] & np.uint64(EXCH_EVENT)) != 0
            exch_ts_arr = ordered["exch_ts"][exch_mask]
            same_exch_ts_pairs = int(np.sum(np.diff(exch_ts_arr) == 0)) if len(exch_ts_arr) > 1 else 0
            order_diag["same_local_ts_adjacent_pairs"] = same_local_ts_pairs
            order_diag["same_exch_ts_adjacent_pairs"] = same_exch_ts_pairs

            save("follower_l2_hbt", out_dir / f"{BITGET_EXCHANGE}_l2_{base}_{ymd}.npz", n_ord, data=ordered)
            report["order_diagnostics"] = order_diag
            report["hbt_event_types"] = event_histogram(ordered)
            report["hbt_time_range"] = {
                "first_local_ts": int(ordered["local_ts"].min()) if n_ord else None,
                "last_local_ts": int(ordered["local_ts"].max()) if n_ord else None,
            }
            del ordered

            edges = self._load_parts(Path(parts_dir), "edges", EDGE_DTYPE)
            save(
                "follower_l2_edges",
                out_dir / f"{BITGET_EXCHANGE}_l2_edges_{base}_{ymd}.npz",
                len(edges),
                **{name: edges[name] for name in EDGE_DTYPE.names},
            )
            del edges

            l1 = self._load_parts(Path(parts_dir), "l1", BBO_DTYPE)
            l1 = l1[np.argsort(l1["local_ts_ns"], kind="mergesort")]
            save(
                "follower_l1_bbo",
                out_dir / f"{BITGET_EXCHANGE}_l1_{base}_{ymd}.npz",
                len(l1),
                **{name: l1[name] for name in BBO_DTYPE.names},
            )
            del l1
            report["status"] = "ok_with_known_gaps" if failed else "ok"

        report.update(
            finalize_s=round(time.time() - t0, 2),
            peak_rss_mb=peak_rss_mb(),
            out_bytes=dir_bytes(out_dir),
        )
        (out_dir / "stream_report.json").write_text(
            json.dumps(report, indent=2, default=str, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )
        return report
