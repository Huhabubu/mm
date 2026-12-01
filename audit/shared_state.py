"""Shared per-exchange and per-symbol market state for single-pass incremental auditing.

Reuses verified primitives from `scripts/tokyo_l2_raw_audit.py`:
  - `FastDepthBook`
  - `FastHistogram`
  - `ChannelStats`
  - `day_bounds_ns`, `norm_base_symbol`, `ALL_EXCHANGES`, `ALL_SYMBOLS`, `CHANNEL_ROLE_MAP`

Maintains a single authoritative BBO, L2 orderbook (`FastDepthBook`), connection/gap
state, and deterministic trade-deduplication state per `(exchange, symbol)` so all
enabled check modules read consistent state from a single JSON parse.
"""
from __future__ import annotations

from collections import Counter, deque
import hashlib
import math
from typing import Any

from scripts.tokyo_l2_raw_audit import (
    ALL_EXCHANGES,
    ALL_SYMBOLS,
    BINANCE,
    BITGET,
    BYBIT,
    CHANNEL_ROLE_MAP,
    ChannelStats,
    FastDepthBook,
    FastHistogram,
    GATE,
    MS,
    NS,
    TRADE_OVERLAP_NS,
    day_bounds_ns,
)

_INF = math.inf

SPECIAL_FLAG_STATES = ("absent", "explicit_false", "explicit_true", "invalid_value")

# Official exchange wire protocol documentation for special trade flags (Requirement 6).
# Absent fields are NEVER silently merged into explicit_false in counters; default semantics
# are explicitly documented here.
PROTOCOL_SPECIAL_FLAG_SPECS: dict[str, dict[str, dict[str, str]]] = {
    GATE: {
        "is_internal": {
            "wire_field": "is_internal",
            "expected_type": "bool (optional; omitted on normal public trades)",
            "absent_default_semantics": "normal_external_trade_per_gate_v4_ws_spec",
        },
    },
    BYBIT: {
        "BT": {
            "wire_field": "BT",
            "expected_type": "bool (required block-trade indicator in Bybit v5 publicTrade)",
            "absent_default_semantics": "treat_non_bt_note_bybit_v5_spec_expects_bool",
        },
        "RPI": {
            "wire_field": "RPI",
            "expected_type": "bool (optional retail price improvement flag in Bybit v5 publicTrade)",
            "absent_default_semantics": "normal_non_rpi_trade_per_bybit_v5_rpi_spec",
        },
    },
    BITGET: {
        "isRPI": {
            "wire_field": "isRPI",
            "expected_type": "bool or string ('yes'/'no'/'true'/'false'; optional per symbol)",
            "absent_default_semantics": "normal_non_rpi_trade_per_bitget_v3_spec",
        },
    },
}

# Exact planned-rotation reason tokens emitted by deployed Rust collector
# (`78f7a69ac070cdb1d823e93a871b0801c4a1e3b7:collector/src/causal_selector.rs`).
PLANNED_ROTATION_REASONS = frozenset({
    "planned_rotation",
    "planned_depth_refresh",
    "planned_standby_rotation",
    "cmd_reconnect: planned_rotation",
    "cmd_reconnect: planned_standby_rotation",
})


def classify_flag_4state(
    obj: dict[str, Any],
    key: str,
    *,
    allow_string_bool: bool = False,
    allow_yes_no: bool = False,
) -> tuple[bool, str]:
    """Classify a wire-protocol boolean flag into `(effective_bool, state_4)`.

    The 4 states are strictly separated:
      - `"absent"`: key missing from payload or value is `None` (effective_bool=False)
      - `"explicit_false"`: explicitly false in wire format (effective_bool=False)
      - `"explicit_true"`: explicitly true in wire format (effective_bool=True)
      - `"invalid_value"`: unexpected type or unrecognized token (effective_bool=False)
    """
    if key not in obj or obj[key] is None:
        return False, "absent"
    val = obj[key]
    if isinstance(val, bool):
        return val, ("explicit_true" if val else "explicit_false")
    if isinstance(val, str):
        low = val.strip().lower()
        if allow_yes_no and low == "yes":
            return True, "explicit_true"
        if allow_yes_no and low == "no":
            return False, "explicit_false"
        if allow_string_bool and low == "true":
            return True, "explicit_true"
        if allow_string_bool and low == "false":
            return False, "explicit_false"
    return False, "invalid_value"


def classify_collector_planned_event(event_name: str, obj: dict[str, Any]) -> tuple[bool, str]:
    """Classify deployed collector (`78f7a69a`) META events into `(is_planned, event_class)`.

    Covers ALL planned rotation event types emitted by `collector/src/causal_selector.rs`:
      1. `SWITCH` with `reason == "planned_rotation"` or `planned == true`
      2. `DEPTH_UNAVAILABLE` with `planned == true` or `reason in ("planned_rotation", "planned_depth_refresh")`
      3. `STANDBY_DISCONNECT` with `reason` in `("planned_rotation", "planned_standby_rotation",
         "cmd_reconnect: planned_rotation", "cmd_reconnect: planned_standby_rotation")` or `planned == true`
      4. `ROTATION_DEFERRED` (safe scheduled-rotation deferral when standby is not Live)
    """
    reason = str(obj.get("reason") or "").strip()
    planned_flag = obj.get("planned") is True
    if event_name == "SWITCH":
        if planned_flag or reason == "planned_rotation":
            return True, "planned_rotation_switch"
        return False, "unplanned_switch"
    if event_name == "DEPTH_UNAVAILABLE":
        if planned_flag or reason in ("planned_rotation", "planned_depth_refresh"):
            return True, "depth_unavailable_planned"
        return False, "depth_unavailable_unplanned"
    if event_name == "STANDBY_DISCONNECT":
        if planned_flag or reason in PLANNED_ROTATION_REASONS:
            return True, "planned_standby_disconnect"
        return False, "unplanned_standby_disconnect"
    if event_name == "ROTATION_DEFERRED":
        return True, "planned_rotation_deferred"
    return False, event_name.lower() or "unknown"


def det_hash64(text: str) -> int:
    """Process-independent deterministic 64-bit digest (safe across checkpoint/resume)."""
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "little")


def fast_histogram_to_dict(hist: FastHistogram) -> dict[str, Any]:
    """Lossless compact serialization of `FastHistogram` (stores only non-zero bins)."""
    nz = [[idx, c] for idx, c in enumerate(hist.counts) if c]
    return {
        "signed": hist.signed,
        "n": hist.n,
        "total": hist.total,
        "min_val": None if math.isinf(hist.min_val) else hist.min_val,
        "max_val": None if math.isinf(hist.max_val) else hist.max_val,
        "neg_count": hist.neg_count,
        "neg_min": None if math.isinf(hist.neg_min) else hist.neg_min,
        "neg_max": None if math.isinf(hist.neg_max) else hist.neg_max,
        "neg_sum": hist.neg_sum,
        "nz_counts": nz,
    }


def fast_histogram_from_dict(data: dict[str, Any]) -> FastHistogram:
    """Restore `FastHistogram` losslessly from `fast_histogram_to_dict`."""
    h = FastHistogram(signed=bool(data.get("signed", False)))
    h.n = int(data.get("n", 0))
    h.total = float(data.get("total", 0.0))
    h.min_val = _INF if data.get("min_val") is None else float(data["min_val"])
    h.max_val = -_INF if data.get("max_val") is None else float(data["max_val"])
    h.neg_count = int(data.get("neg_count", 0))
    h.neg_min = _INF if data.get("neg_min") is None else float(data["neg_min"])
    h.neg_max = -_INF if data.get("neg_max") is None else float(data["neg_max"])
    h.neg_sum = float(data.get("neg_sum", 0.0))
    counts = h.counts
    for idx, c in data.get("nz_counts") or ():
        counts[int(idx)] = int(c)
    return h


def channel_stats_to_dict(ch: ChannelStats) -> dict[str, Any]:
    return {
        "exchange": ch.exchange,
        "symbol": ch.symbol,
        "channel": ch.channel,
        "role": ch.role,
        "msg_count": ch.msg_count,
        "first_wall_ns": ch.first_wall_ns,
        "last_wall_ns": ch.last_wall_ns,
        "prev_wall_ns": ch.prev_wall_ns,
        "prev_valid_wall_ns": ch.prev_valid_wall_ns,
        "interarrival_hist": fast_histogram_to_dict(ch.interarrival_hist),
        "latency_hist": fast_histogram_to_dict(ch.latency_hist),
        "invalid_ts_count": ch.invalid_ts_count,
        "out_of_order_exch_ts_count": ch.out_of_order_exch_ts_count,
        "unverified_open_ns": ch.unverified_open_ns,
        "unverified_reason": ch.unverified_reason,
        "unverified_planned": ch.unverified_planned,
        "gap_open_ns": ch.gap_open_ns,
        "gap_reason": ch.gap_reason,
        "gap_planned": ch.gap_planned,
        "unavailable_intervals": [[s, e] for s, e in ch.unavailable_intervals],
        "detail_intervals": list(ch.detail_intervals),
    }


def channel_stats_from_dict(data: dict[str, Any]) -> ChannelStats:
    ch = ChannelStats(
        str(data["exchange"]),
        str(data["symbol"]),
        str(data["channel"]),
        str(data["role"]),
    )
    ch.msg_count = int(data["msg_count"])
    ch.first_wall_ns = data.get("first_wall_ns")
    ch.last_wall_ns = data.get("last_wall_ns")
    ch.prev_wall_ns = data.get("prev_wall_ns")
    ch.prev_valid_wall_ns = data.get("prev_valid_wall_ns")
    ch.interarrival_hist = fast_histogram_from_dict(data["interarrival_hist"])
    ch.latency_hist = fast_histogram_from_dict(data["latency_hist"])
    ch.invalid_ts_count = int(data.get("invalid_ts_count", 0))
    ch.out_of_order_exch_ts_count = int(data.get("out_of_order_exch_ts_count", 0))
    ch.unverified_open_ns = data.get("unverified_open_ns")
    ch.unverified_reason = str(data.get("unverified_reason") or "")
    ch.unverified_planned = bool(data.get("unverified_planned", False))
    ch.gap_open_ns = data.get("gap_open_ns")
    ch.gap_reason = str(data.get("gap_reason") or "")
    ch.gap_planned = bool(data.get("gap_planned", False))
    ch.unavailable_intervals = [(int(s), int(e)) for s, e in data.get("unavailable_intervals") or ()]
    ch.detail_intervals = [dict(x) for x in data.get("detail_intervals") or ()]
    return ch


def depth_book_to_dict(book: FastDepthBook) -> dict[str, Any]:
    return {
        "multiplier": book.multiplier,
        "bids": sorted([[px, qty] for px, qty in book.bids.items()], reverse=True),
        "asks": sorted([[px, qty] for px, qty in book.asks.items()]),
    }


def depth_book_from_dict(data: dict[str, Any]) -> FastDepthBook:
    book = FastDepthBook(multiplier=float(data.get("multiplier", 1.0)))
    for px, qty in data.get("bids") or ():
        book.bids[float(px)] = float(qty)
    for px, qty in data.get("asks") or ():
        book.asks[float(px)] = float(qty)
    book._dirty_bid = True
    book._dirty_ask = True
    book._floor_bid = -_INF
    book._ceil_ask = _INF
    book.refresh_top10()
    return book


class SharedSymbolState:
    """Authoritative shared orderbook, BBO, connection, and trade-dedup state for one (exchange, symbol)."""

    def __init__(
        self,
        exchange: str,
        symbol: str,
        day_start_ns: int,
        day_end_ns: int,
        *,
        multiplier: float = 1.0,
        price_tick: float | None = None,
        enable_full_trade_dedup: bool = True,
        bbo_ring_enabled: bool = True,
    ) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.day_start_ns = day_start_ns
        self.day_end_ns = day_end_ns
        self.multiplier = float(multiplier)
        self.price_tick = float(price_tick) if price_tick is not None and price_tick > 0 else None
        self.enable_full_trade_dedup = bool(enable_full_trade_dedup)
        self.bbo_ring_enabled = bool(bbo_ring_enabled)

        bbo_ch, l2_ch, tr_ch = CHANNEL_ROLE_MAP[exchange]
        self.bbo_channel = bbo_ch
        self.l2_channel = l2_ch
        self.trade_channel = tr_ch

        # BBO shared state
        self.bbo_bids: dict[float, float] = {}
        self.bbo_asks: dict[float, float] = {}
        self.bbo_valid = False
        self.bbo_bid = 0.0
        self.bbo_ask = 0.0
        self.bbo_bid_qty = 0.0
        self.bbo_ask_qty = 0.0
        self.bbo_last_valid_ns: int | None = None
        self.bbo_last_exch_ns: int | None = None
        self.bbo_seq_prev: int | None = None
        self.bbo_gap_open = False
        self.bbo_unverified_open = False

        # Compact 200ms-bucket historical BBO ring (last 150s) for delayed-trade alignment
        self.bbo_ring: deque[tuple[int, float, float]] = deque()
        self._bbo_ring_last_bucket = -1
        # Fine-grained recent BBO window (wall_ns, bid, ask) for cadence-compensated BBO vs L2 checks
        self.bbo_recent_window: deque[tuple[int, float, float]] = deque()
        self._bbo_recent_window_ns = 500 * MS if exchange == BINANCE else 250 * MS
        # Fine-grained event-time BBO window (exch_ms, bid_px, bid_qty, ask_px, ask_qty) for event-time BBO vs L2
        self.bbo_exch_window: deque[tuple[int, float, float, float, float]] = deque()

        # L2 orderbook shared state (reuses verified FastDepthBook verbatim)
        self.subscribed_depth: int | None = None if exchange == BINANCE else 50
        self.book = FastDepthBook(multiplier=self.multiplier)
        self.depth_conn: tuple[str, str, int] | None = None
        self.depth_seq: int | None = None
        self.depth_awaiting_delta = False
        self.depth_anchored = False
        self.depth_valid = False
        self.depth_last_valid_ns: int | None = None
        self.depth_last_exch_ns: int | None = None
        self.depth_initial_unverified_open_ns: int | None = day_start_ns
        self.depth_unavail_open_ns: int | None = None
        self.depth_unavail_planned = False
        self.depth_unavail_reason = ""
        self.depth_gap_open = False
        self.depth_unverified_open = False

        # Always-on lightweight book/BBO legality & full subscribed-depth boundary counters
        self.core_bbo_crossed = 0
        self.core_bbo_invalid = 0
        self.core_l2_crossed = 0
        self.core_l2_chain_breaks = 0
        self.core_l2_missing_anchor = 0
        self.core_l2_depth_collapse = 0
        self.l2_max_bid_levels = 0
        self.l2_max_ask_levels = 0
        self.l2_min_bid_levels: int | None = None
        self.l2_min_ask_levels: int | None = None
        self.l2_exceeds_subscribed_depth = 0
        self.l2_depth_below_10 = 0
        self.l2_depth_below_50 = 0
        self.l2_nonpositive_qty_in_book = 0

        # All-snapshot comparable book diff tracking (Review Item 3: not only cross-day first snapshot!)
        self.snapshot_comp_total = 0
        self.snapshot_comp_by_status: Counter[str] = Counter()
        self.snapshot_comp_exact_seq_full_match = 0
        self.snapshot_comp_exact_seq_mismatch = 0
        self.snapshot_comp_near_time_top1_match = 0
        self.snapshot_comp_samples: list[dict[str, Any]] = []

        # Cross-day seed metadata (optional, populated when seeded from day D-1 checkpoint)
        self.seeded_from_prior_day = False
        self.seed_trusted = False
        self.seed_rejected_reason: str | None = None
        self.seed_prior_date: str | None = None
        self.seed_conn: tuple[str, str, int] | None = None
        self.seed_seq: int | None = None
        self.seed_first_delta_checked = False
        self.seed_first_delta_chained: bool | None = None
        self.seed_deltas_applied = 0
        self.seed_chain_breaks = 0
        self.stitched_last_delta_wall_ns: int | None = None
        self.seed_first_snapshot_diff: dict[str, Any] | None = None

        # Trade shared dedup & connection tracking
        # Keyed by deterministic 64-bit digest -> (conn_idx, first_wall_ns, payload_sig_64)
        self.seen_trades: dict[int, tuple[int, int, int]] = {}
        self.trade_conn_ids: dict[tuple[str, str, int], int] = {}
        self.trade_conn_first_ns: dict[int, int] = {}
        self.recent_conn_event_ns: list[int] = []
        self.trade_gap_open = False
        self.trade_unverified_open = False
        # Zero-allocation 4-state flag snapshot for current trade: (is_internal_state, bt_state, rpi_state)
        self.last_trade_flag_states: tuple[str, str, str] = ("absent", "absent", "absent")
        # Zero-allocation Binance aggTrade (f, l) raw trade ID bounds for current trade
        self.last_agg_fl: tuple[int | None, int | None] = (None, None)

    def _conn_idx(self, conn_key: tuple[str, str, int], wall_ns: int) -> int:
        idx = self.trade_conn_ids.get(conn_key)
        if idx is None:
            idx = len(self.trade_conn_ids)
            self.trade_conn_ids[conn_key] = idx
            self.trade_conn_first_ns[idx] = wall_ns
        return idx

    def record_bbo_ring(
        self,
        exch_ns: int | None,
        wall_ns: int,
        bid: float,
        ask: float,
        bid_qty: float = 0.0,
        ask_qty: float = 0.0,
    ) -> None:
        # Maintain recent fine-grained BBO bracket window (bounded to <= 64 entries)
        rw = self.bbo_recent_window
        cutoff_w = wall_ns - self._bbo_recent_window_ns
        while len(rw) > 1 and rw[0][0] < cutoff_w:
            rw.popleft()
        if not rw or rw[-1][1] != bid or rw[-1][2] != ask:
            rw.append((wall_ns, bid, ask))
            if len(rw) > 64:
                rw.popleft()
        else:
            rw[-1] = (wall_ns, bid, ask)

        if not self.bbo_ring_enabled:
            return
        if exch_ns is not None and exch_ns > 0:
            ex_ms = exch_ns // MS
            ew = self.bbo_exch_window
            cutoff_e = ex_ms - 2_000
            while len(ew) > 1 and ew[0][0] < cutoff_e:
                ew.popleft()
            if ew and ew[-1][0] == ex_ms:
                ew[-1] = (ex_ms, bid, bid_qty, ask, ask_qty)
            else:
                ew.append((ex_ms, bid, bid_qty, ask, ask_qty))
                if len(ew) > 256:
                    ew.popleft()

        ref_ms = (exch_ns if (exch_ns is not None and exch_ns > 0) else wall_ns) // MS
        bucket = ref_ms // 200
        ring = self.bbo_ring
        if bucket != self._bbo_ring_last_bucket:
            self._bbo_ring_last_bucket = bucket
            ring.append((ref_ms, bid, ask))
            cutoff = ref_ms - 150_000
            while ring and ring[0][0] < cutoff:
                ring.popleft()
        elif ring:
            ring[-1] = (ref_ms, bid, ask)

    def lookup_event_time_bbo(
        self, target_exch_ms: int, max_delta_ms: int
    ) -> tuple[float, float, float, float, int] | None:
        """Return nearest `(bid, bid_qty, ask, ask_qty, delta_ms)` within `max_delta_ms` of `target_exch_ms`."""
        ew = self.bbo_exch_window
        if not ew:
            return None
        best_idx = -1
        best_abs = max_delta_ms + 1
        # Reverse linear scan is O(1) amortized because target_exch_ms is near the tail
        for i in range(len(ew) - 1, -1, -1):
            d = abs(target_exch_ms - ew[i][0])
            if d < best_abs:
                best_abs = d
                best_idx = i
            elif ew[i][0] < target_exch_ms and d > best_abs:
                break
        if best_idx >= 0 and best_abs <= max_delta_ms:
            t_ms, b, bq, a, aq = ew[best_idx]
            return (b, bq, a, aq, target_exch_ms - t_ms)
        return None

    def record_book_depth_bounds(self) -> tuple[bool, int, int]:
        """Audit full subscribed depth boundaries on current L2 book; returns `(exceeded_cap, nb, na)`."""
        nb = len(self.book.bids)
        na = len(self.book.asks)
        if nb > self.l2_max_bid_levels:
            self.l2_max_bid_levels = nb
        if na > self.l2_max_ask_levels:
            self.l2_max_ask_levels = na
        if self.l2_min_bid_levels is None or nb < self.l2_min_bid_levels:
            self.l2_min_bid_levels = nb
        if self.l2_min_ask_levels is None or na < self.l2_min_ask_levels:
            self.l2_min_ask_levels = na
        if nb < 10 or na < 10:
            self.l2_depth_below_10 += 1
        exceeded = False
        cap = self.subscribed_depth
        if cap is not None:
            if nb < cap or na < cap:
                self.l2_depth_below_50 += 1
            if nb > cap or na > cap:
                self.l2_exceeds_subscribed_depth += 1
                exceeded = True
        return exceeded, nb, na

    def recent_bbo_bounds(self, wall_ns: int) -> tuple[float, float, float, float] | None:
        """Return (min_bid, max_bid, min_ask, max_ask) over the cadence tolerance window."""
        rw = self.bbo_recent_window
        if not rw:
            return None
        cutoff_w = wall_ns - self._bbo_recent_window_ns
        while len(rw) > 1 and rw[0][0] < cutoff_w:
            rw.popleft()
        min_b = max_b = rw[0][1]
        min_a = max_a = rw[0][2]
        for _, b, a in rw:
            if b < min_b:
                min_b = b
            if b > max_b:
                max_b = b
            if a < min_a:
                min_a = a
            if a > max_a:
                max_a = a
        return (min_b, max_b, min_a, max_a)

    def lookup_hist_bbo(self, target_ms: int, max_stale_ms: int = 5000) -> tuple[float, float] | None:
        ring = self.bbo_ring
        if not ring:
            return None
        lo, hi = 0, len(ring) - 1
        best = -1
        while lo <= hi:
            mid = (lo + hi) >> 1
            if ring[mid][0] <= target_ms:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best >= 0 and (target_ms - ring[best][0]) <= max_stale_ms:
            return (ring[best][1], ring[best][2])
        if best + 1 < len(ring) and (ring[best + 1][0] - target_ms) <= 1000:
            return (ring[best + 1][1], ring[best + 1][2])
        return None

    def check_delta_seq(self, seq: int, parent: int | None, first_u: int | None, awaiting_first: bool) -> bool:
        prev = self.depth_seq
        if prev is None:
            return True
        if self.exchange == BINANCE:
            if first_u is None:
                return False
            if awaiting_first:
                return first_u <= prev <= seq and first_u <= seq and seq >= prev
            return parent == prev and first_u <= seq and seq >= prev
        if self.exchange == GATE:
            return parent is not None and parent == prev + 1 and seq >= parent
        if self.exchange == BITGET:
            if parent is None:
                return False
            if awaiting_first:
                return parent <= prev <= seq and parent < seq
            return parent == prev and parent < seq
        # Bybit: monotonic u >= prev_u
        return seq >= prev

    def compare_book_against_snapshot(
        self,
        raw_bids: list | None,
        raw_asks: list | None,
        *,
        snapshot_wall_ns: int | None = None,
        snapshot_exch_ns: int | None = None,
        snapshot_seq: int | None = None,
        window_id: str = "",
    ) -> dict[str, Any]:
        """Compare current reconstructed book against an incoming snapshot BEFORE overwriting.

        Respects actual snapshot-vs-delta event ordering (Review Item 3) and compares across
        the full subscribed depth (`top_k = subscribed_depth or 50`, not only top-10).
        """
        snap_bids: dict[float, float] = {}
        snap_asks: dict[float, float] = {}
        for lv in raw_bids or ():
            try:
                px, qty = float(lv[0]), float(lv[1])
                if px > 0.0 and qty > 0.0:
                    snap_bids[px] = qty
            except (ValueError, TypeError, IndexError):
                continue
        for lv in raw_asks or ():
            try:
                px, qty = float(lv[0]), float(lv[1])
                if px > 0.0 and qty > 0.0:
                    snap_asks[px] = qty
            except (ValueError, TypeError, IndexError):
                continue

        cur_b = sorted(self.book.bids.items(), reverse=True)
        cur_a = sorted(self.book.asks.items())
        new_b = sorted(snap_bids.items(), reverse=True)
        new_a = sorted(snap_asks.items())

        top_k = self.subscribed_depth if self.subscribed_depth is not None else 50

        def _top_match(a: list[tuple[float, float]], b: list[tuple[float, float]], k: int) -> bool:
            ak = a[:k]
            bk = b[:k]
            if len(ak) != len(bk):
                return False
            for (p1, q1), (p2, q2) in zip(ak, bk):
                if abs(p1 - p2) > 1e-12 or abs(q1 - q2) > 1e-9:
                    return False
            return True

        def _matched_count(a: list[tuple[float, float]], b: list[tuple[float, float]], k: int) -> tuple[int, float, float]:
            n = min(len(a), len(b), k)
            matched = 0
            max_px_diff = 0.0
            max_rel_qty = 0.0
            for i in range(n):
                p1, q1 = a[i]
                p2, q2 = b[i]
                pd = abs(p1 - p2)
                if pd > max_px_diff:
                    max_px_diff = pd
                rq = abs(q1 - q2) / max(1e-12, abs(q2))
                if rq > max_rel_qty:
                    max_rel_qty = rq
                if pd <= 1e-12 and abs(q1 - q2) <= 1e-9:
                    matched += 1
            return matched, max_px_diff, max_rel_qty

        mb_k, max_b_px_d, max_b_rq = _matched_count(cur_b, new_b, top_k)
        ma_k, max_a_px_d, max_a_rq = _matched_count(cur_a, new_a, top_k)

        cur_bb = cur_b[0][0] if cur_b else None
        cur_ba = cur_a[0][0] if cur_a else None
        new_bb = new_b[0][0] if new_b else None
        new_ba = new_a[0][0] if new_a else None
        tick = self.price_tick

        bb_diff_ticks = (
            round((cur_bb - new_bb) / tick, 4)
            if (cur_bb is not None and new_bb is not None and tick)
            else None
        )
        ba_diff_ticks = (
            round((cur_ba - new_ba) / tick, 4)
            if (cur_ba is not None and new_ba is not None and tick)
            else None
        )
        max_px_d_full = max(max_b_px_d, max_a_px_d)
        max_px_diff_ticks_full = round(max_px_d_full / tick, 4) if tick else None

        cur_b5 = sum(px * qty * self.multiplier for px, qty in cur_b[:5])
        new_b5 = sum(px * qty * self.multiplier for px, qty in new_b[:5])
        cur_a5 = sum(px * qty * self.multiplier for px, qty in cur_a[:5])
        new_a5 = sum(px * qty * self.multiplier for px, qty in new_a[:5])

        # Event-order comparability classification
        seq_gap = (snapshot_seq - self.depth_seq) if (snapshot_seq is not None and self.depth_seq is not None) else None
        exch_ts_delta_ms = (
            round((snapshot_exch_ns - self.depth_last_exch_ns) / MS, 3)
            if (snapshot_exch_ns is not None and self.depth_last_exch_ns is not None)
            else None
        )
        prev_wall = self.stitched_last_delta_wall_ns if self.seeded_from_prior_day and self.stitched_last_delta_wall_ns is not None else self.depth_last_valid_ns
        wall_gap_ms = (
            round((snapshot_wall_ns - prev_wall) / MS, 3)
            if (snapshot_wall_ns is not None and prev_wall is not None)
            else None
        )

        if not self.depth_anchored or not (cur_b and cur_a):
            comp_status = "prior_book_unanchored"
        elif (seq_gap is not None and seq_gap < 0) or (exch_ts_delta_ms is not None and exch_ts_delta_ms < -1.0):
            comp_status = "snapshot_older_than_book"
        elif seq_gap == 0:
            comp_status = "exact_same_seq"
        elif (exch_ts_delta_ms is not None and abs(exch_ts_delta_ms) <= 250.0) or (
            wall_gap_ms is not None and 0.0 <= wall_gap_ms <= 250.0
        ):
            comp_status = "comparable_near_time"
        else:
            comp_status = "not_comparable_time_gap"

        exact_top1 = _top_match(cur_b, new_b, 1) and _top_match(cur_a, new_a, 1)
        exact_top5 = _top_match(cur_b, new_b, 5) and _top_match(cur_a, new_a, 5)
        exact_top10 = _top_match(cur_b, new_b, 10) and _top_match(cur_a, new_a, 10)
        exact_full = _top_match(cur_b, new_b, top_k) and _top_match(cur_a, new_a, top_k)

        return {
            "window_id": window_id,
            "comparability_status": comp_status,
            "compared_depth_k": top_k,
            "prior_bid_levels": len(cur_b),
            "prior_ask_levels": len(cur_a),
            "snapshot_bid_levels": len(new_b),
            "snapshot_ask_levels": len(new_a),
            "exact_top1_match": exact_top1,
            "exact_top5_match": exact_top5,
            "exact_top10_match": exact_top10,
            "exact_full_depth_match": exact_full,
            "matched_bid_levels_of_k": mb_k,
            "matched_ask_levels_of_k": ma_k,
            "max_abs_px_diff_ticks_full": max_px_diff_ticks_full,
            "max_rel_qty_diff_full": round(max(max_b_rq, max_a_rq), 6),
            "stitched_best_bid": cur_bb,
            "snapshot_best_bid": new_bb,
            "stitched_best_ask": cur_ba,
            "snapshot_best_ask": new_ba,
            "best_bid_diff_ticks": bb_diff_ticks,
            "best_ask_diff_ticks": ba_diff_ticks,
            "bid_top5_notional_rel_diff": round(abs(cur_b5 - new_b5) / max(1e-9, new_b5), 6) if new_b5 > 0 else None,
            "ask_top5_notional_rel_diff": round(abs(cur_a5 - new_a5) / max(1e-9, new_a5), 6) if new_a5 > 0 else None,
            "snapshot_seq_gap": seq_gap,
            "snapshot_exch_ts_delta_ms": exch_ts_delta_ms,
            "snapshot_wall_gap_ms": wall_gap_ms,
            "stitched_deltas_applied": self.seed_deltas_applied,
            "stitched_chain_breaks": self.seed_chain_breaks,
            "snapshot_gap_since_last_stitched_delta_ms": (
                round(max(0, snapshot_wall_ns - self.stitched_last_delta_wall_ns) / MS, 3)
                if (snapshot_wall_ns is not None and self.stitched_last_delta_wall_ns is not None)
                else None
            ),
        }

    def record_snapshot_comparison(self, diff: dict[str, Any]) -> None:
        self.snapshot_comp_total += 1
        st = str(diff["comparability_status"])
        self.snapshot_comp_by_status[st] += 1
        if st == "exact_same_seq":
            if diff["exact_full_depth_match"]:
                self.snapshot_comp_exact_seq_full_match += 1
            else:
                self.snapshot_comp_exact_seq_mismatch += 1
        elif st == "comparable_near_time":
            if diff["exact_top1_match"]:
                self.snapshot_comp_near_time_top1_match += 1
        if len(self.snapshot_comp_samples) < 20:
            self.snapshot_comp_samples.append(diff)

    def snapshot_comparison_summary(self) -> dict[str, Any]:
        return {
            "total_snapshots_checked": self.snapshot_comp_total,
            "by_comparability_status": dict(sorted(self.snapshot_comp_by_status.items())),
            "exact_same_seq_full_depth_match": self.snapshot_comp_exact_seq_full_match,
            "exact_same_seq_mismatch": self.snapshot_comp_exact_seq_mismatch,
            "near_time_top1_match": self.snapshot_comp_near_time_top1_match,
            "samples": list(self.snapshot_comp_samples),
        }

    def classify_trade_dedup(
        self,
        wall_ns: int,
        exch_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        dedup_key: str,
        price: float,
        qty: float,
        is_buy: bool,
        is_internal: bool,
    ) -> str:
        """Deterministic trade deduplication returning 'new' or dup category."""
        cidx = self._conn_idx(conn_key, wall_ns)
        key_h = det_hash64(dedup_key)
        val_sig = det_hash64(f"{price:.10f}|{qty:.10f}|{int(is_buy)}|{int(is_internal)}|{exch_ts_ns}")
        prev = self.seen_trades.get(key_h)
        if prev is not None:
            p_cidx, _p_wall, p_sig = prev
            if p_sig != val_sig:
                return "dup_conflict"
            if p_cidx == cidx:
                return "dup_same_conn"
            first_t = self.trade_conn_first_ns.get(cidx, wall_ns)
            near_ev = any(abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS for ev_ns in self.recent_conn_event_ns[-8:])
            if (wall_ns - first_t) <= TRADE_OVERLAP_NS and near_ev:
                return "dup_handover"
            return "dup_other_conn_late"
        if self.enable_full_trade_dedup:
            self.seen_trades[key_h] = (cidx, wall_ns, val_sig)
        return "new"

    def to_checkpoint(self, include_seen_trades: bool = True) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "multiplier": self.multiplier,
            "price_tick": self.price_tick,
            "bbo_bids": [[px, qty] for px, qty in self.bbo_bids.items()],
            "bbo_asks": [[px, qty] for px, qty in self.bbo_asks.items()],
            "bbo_valid": self.bbo_valid,
            "bbo_bid": self.bbo_bid,
            "bbo_ask": self.bbo_ask,
            "bbo_bid_qty": self.bbo_bid_qty,
            "bbo_ask_qty": self.bbo_ask_qty,
            "bbo_last_valid_ns": self.bbo_last_valid_ns,
            "bbo_last_exch_ns": self.bbo_last_exch_ns,
            "bbo_seq_prev": self.bbo_seq_prev,
            "bbo_gap_open": self.bbo_gap_open,
            "bbo_unverified_open": self.bbo_unverified_open,
            "bbo_ring": [[t, b, a] for t, b, a in self.bbo_ring],
            "bbo_ring_last_bucket": self._bbo_ring_last_bucket,
            "bbo_recent_window": [[t, b, a] for t, b, a in self.bbo_recent_window],
            "bbo_exch_window": [[t, b, bq, a, aq] for t, b, bq, a, aq in self.bbo_exch_window],
            "book": depth_book_to_dict(self.book),
            "depth_conn": list(self.depth_conn) if self.depth_conn is not None else None,
            "depth_seq": self.depth_seq,
            "depth_awaiting_delta": self.depth_awaiting_delta,
            "depth_anchored": self.depth_anchored,
            "depth_valid": self.depth_valid,
            "depth_last_valid_ns": self.depth_last_valid_ns,
            "depth_last_exch_ns": self.depth_last_exch_ns,
            "depth_initial_unverified_open_ns": self.depth_initial_unverified_open_ns,
            "depth_unavail_open_ns": self.depth_unavail_open_ns,
            "depth_unavail_planned": self.depth_unavail_planned,
            "depth_unavail_reason": self.depth_unavail_reason,
            "depth_gap_open": self.depth_gap_open,
            "depth_unverified_open": self.depth_unverified_open,
            "core_bbo_crossed": self.core_bbo_crossed,
            "core_bbo_invalid": self.core_bbo_invalid,
            "core_l2_crossed": self.core_l2_crossed,
            "core_l2_chain_breaks": self.core_l2_chain_breaks,
            "core_l2_missing_anchor": self.core_l2_missing_anchor,
            "core_l2_depth_collapse": self.core_l2_depth_collapse,
            "l2_max_bid_levels": self.l2_max_bid_levels,
            "l2_max_ask_levels": self.l2_max_ask_levels,
            "l2_min_bid_levels": self.l2_min_bid_levels,
            "l2_min_ask_levels": self.l2_min_ask_levels,
            "l2_exceeds_subscribed_depth": self.l2_exceeds_subscribed_depth,
            "l2_depth_below_10": self.l2_depth_below_10,
            "l2_depth_below_50": self.l2_depth_below_50,
            "l2_nonpositive_qty_in_book": self.l2_nonpositive_qty_in_book,
            "snapshot_comp_total": self.snapshot_comp_total,
            "snapshot_comp_by_status": dict(self.snapshot_comp_by_status),
            "snapshot_comp_exact_seq_full_match": self.snapshot_comp_exact_seq_full_match,
            "snapshot_comp_exact_seq_mismatch": self.snapshot_comp_exact_seq_mismatch,
            "snapshot_comp_near_time_top1_match": self.snapshot_comp_near_time_top1_match,
            "snapshot_comp_samples": list(self.snapshot_comp_samples),
            "seeded_from_prior_day": self.seeded_from_prior_day,
            "seed_trusted": self.seed_trusted,
            "seed_rejected_reason": self.seed_rejected_reason,
            "seed_prior_date": self.seed_prior_date,
            "seed_conn": list(self.seed_conn) if self.seed_conn is not None else None,
            "seed_seq": self.seed_seq,
            "seed_first_delta_checked": self.seed_first_delta_checked,
            "seed_first_delta_chained": self.seed_first_delta_chained,
            "seed_deltas_applied": self.seed_deltas_applied,
            "seed_chain_breaks": self.seed_chain_breaks,
            "stitched_last_delta_wall_ns": self.stitched_last_delta_wall_ns,
            "seed_first_snapshot_diff": self.seed_first_snapshot_diff,
            "trade_conn_ids": [[list(k), v] for k, v in self.trade_conn_ids.items()],
            "trade_conn_first_ns": {str(k): v for k, v in self.trade_conn_first_ns.items()},
            "recent_conn_event_ns": list(self.recent_conn_event_ns[-32:]),
            "trade_gap_open": self.trade_gap_open,
            "trade_unverified_open": self.trade_unverified_open,
            "seen_trades": (
                [[k, v[0], v[1], v[2]] for k, v in self.seen_trades.items()]
                if include_seen_trades
                else []
            ),
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        self.bbo_bids = {float(px): float(qty) for px, qty in data.get("bbo_bids") or ()}
        self.bbo_asks = {float(px): float(qty) for px, qty in data.get("bbo_asks") or ()}
        self.bbo_valid = bool(data.get("bbo_valid", False))
        self.bbo_bid = float(data.get("bbo_bid", 0.0))
        self.bbo_ask = float(data.get("bbo_ask", 0.0))
        self.bbo_bid_qty = float(data.get("bbo_bid_qty", 0.0))
        self.bbo_ask_qty = float(data.get("bbo_ask_qty", 0.0))
        self.bbo_last_valid_ns = data.get("bbo_last_valid_ns")
        self.bbo_last_exch_ns = data.get("bbo_last_exch_ns")
        self.bbo_seq_prev = data.get("bbo_seq_prev")
        self.bbo_gap_open = bool(data.get("bbo_gap_open", False))
        self.bbo_unverified_open = bool(data.get("bbo_unverified_open", False))
        self.bbo_ring = deque((int(t), float(b), float(a)) for t, b, a in data.get("bbo_ring") or ())
        self._bbo_ring_last_bucket = int(data.get("bbo_ring_last_bucket", -1))
        self.bbo_recent_window = deque(
            (int(t), float(b), float(a)) for t, b, a in data.get("bbo_recent_window") or ()
        )
        self.bbo_exch_window = deque(
            (int(t), float(b), float(bq), float(a), float(aq))
            for t, b, bq, a, aq in data.get("bbo_exch_window") or ()
        )

        self.book = depth_book_from_dict(data["book"])
        dc = data.get("depth_conn")
        self.depth_conn = (str(dc[0]), str(dc[1]), int(dc[2])) if dc is not None else None
        self.depth_seq = data.get("depth_seq")
        self.depth_awaiting_delta = bool(data.get("depth_awaiting_delta", False))
        self.depth_anchored = bool(data.get("depth_anchored", False))
        self.depth_valid = bool(data.get("depth_valid", False))
        self.depth_last_valid_ns = data.get("depth_last_valid_ns")
        self.depth_last_exch_ns = data.get("depth_last_exch_ns")
        self.depth_initial_unverified_open_ns = data.get("depth_initial_unverified_open_ns")
        self.depth_unavail_open_ns = data.get("depth_unavail_open_ns")
        self.depth_unavail_planned = bool(data.get("depth_unavail_planned", False))
        self.depth_unavail_reason = str(data.get("depth_unavail_reason") or "")
        self.depth_gap_open = bool(data.get("depth_gap_open", False))
        self.depth_unverified_open = bool(data.get("depth_unverified_open", False))

        self.core_bbo_crossed = int(data.get("core_bbo_crossed", 0))
        self.core_bbo_invalid = int(data.get("core_bbo_invalid", 0))
        self.core_l2_crossed = int(data.get("core_l2_crossed", 0))
        self.core_l2_chain_breaks = int(data.get("core_l2_chain_breaks", 0))
        self.core_l2_missing_anchor = int(data.get("core_l2_missing_anchor", 0))
        self.core_l2_depth_collapse = int(data.get("core_l2_depth_collapse", 0))
        self.l2_max_bid_levels = int(data.get("l2_max_bid_levels", 0))
        self.l2_max_ask_levels = int(data.get("l2_max_ask_levels", 0))
        self.l2_min_bid_levels = data.get("l2_min_bid_levels")
        self.l2_min_ask_levels = data.get("l2_min_ask_levels")
        self.l2_exceeds_subscribed_depth = int(data.get("l2_exceeds_subscribed_depth", 0))
        self.l2_depth_below_10 = int(data.get("l2_depth_below_10", 0))
        self.l2_depth_below_50 = int(data.get("l2_depth_below_50", 0))
        self.l2_nonpositive_qty_in_book = int(data.get("l2_nonpositive_qty_in_book", 0))
        self.snapshot_comp_total = int(data.get("snapshot_comp_total", 0))
        self.snapshot_comp_by_status = Counter(
            {str(k): int(v) for k, v in (data.get("snapshot_comp_by_status") or {}).items()}
        )
        self.snapshot_comp_exact_seq_full_match = int(data.get("snapshot_comp_exact_seq_full_match", 0))
        self.snapshot_comp_exact_seq_mismatch = int(data.get("snapshot_comp_exact_seq_mismatch", 0))
        self.snapshot_comp_near_time_top1_match = int(data.get("snapshot_comp_near_time_top1_match", 0))
        self.snapshot_comp_samples = list(data.get("snapshot_comp_samples") or ())

        self.seeded_from_prior_day = bool(data.get("seeded_from_prior_day", False))
        self.seed_trusted = bool(data.get("seed_trusted", False))
        self.seed_rejected_reason = data.get("seed_rejected_reason")
        self.seed_prior_date = data.get("seed_prior_date")
        sc = data.get("seed_conn")
        self.seed_conn = (str(sc[0]), str(sc[1]), int(sc[2])) if sc is not None else None
        self.seed_seq = data.get("seed_seq")
        self.seed_first_delta_checked = bool(data.get("seed_first_delta_checked", False))
        self.seed_first_delta_chained = data.get("seed_first_delta_chained")
        self.seed_deltas_applied = int(data.get("seed_deltas_applied", 0))
        self.seed_chain_breaks = int(data.get("seed_chain_breaks", 0))
        self.stitched_last_delta_wall_ns = data.get("stitched_last_delta_wall_ns")
        self.seed_first_snapshot_diff = data.get("seed_first_snapshot_diff")

        self.trade_conn_ids = {
            (str(k[0]), str(k[1]), int(k[2])): int(v) for k, v in data.get("trade_conn_ids") or ()
        }
        self.trade_conn_first_ns = {
            int(k): int(v) for k, v in (data.get("trade_conn_first_ns") or {}).items()
        }
        self.recent_conn_event_ns = [int(x) for x in data.get("recent_conn_event_ns") or ()]
        self.trade_gap_open = bool(data.get("trade_gap_open", False))
        self.trade_unverified_open = bool(data.get("trade_unverified_open", False))
        self.seen_trades = {
            int(k): (int(cidx), int(w), int(sig)) for k, cidx, w, sig in data.get("seen_trades") or ()
        }

    def apply_cross_day_seed(self, prior_date: str, seed_data: dict[str, Any]) -> bool:
        """Strictly validate and seed book + sequence from prior UTC day end checkpoint.

        Rejects untrusted seeds (unanchored, invalid, crossed, empty side, open depth_unavail,
        missing sequence) so corrupted prior-day state is never used as a trusted initial book.
        Preserves `depth_initial_unverified_open_ns` for reporting parity.
        """
        self.seed_prior_date = prior_date
        if not seed_data.get("depth_anchored") or seed_data.get("depth_seq") is None:
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_unanchored_or_missing_seq"
            return False
        if not seed_data.get("depth_valid", False):
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_not_valid"
            return False
        if seed_data.get("depth_unavail_open_ns") is not None:
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_day_ended_with_open_depth_unavail"
            return False
        book_dict = seed_data.get("book")
        if not isinstance(book_dict, dict):
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_payload_missing"
            return False
        candidate_book = depth_book_from_dict(book_dict)
        if not candidate_book.bids or not candidate_book.asks:
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_empty_side"
            return False
        if any(qty <= 0.0 for qty in candidate_book.bids.values()) or any(
            qty <= 0.0 for qty in candidate_book.asks.values()
        ):
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_nonpositive_qty"
            return False
        if not candidate_book.refresh_top10() or candidate_book.best_bid <= 0.0 or candidate_book.best_ask <= candidate_book.best_bid:
            self.seed_trusted = False
            self.seed_rejected_reason = "prior_book_crossed_or_invalid_top"
            return False

        self.book = candidate_book
        dc = seed_data.get("depth_conn")
        self.depth_conn = (str(dc[0]), str(dc[1]), int(dc[2])) if dc is not None else None
        self.depth_seq = int(seed_data["depth_seq"])
        self.depth_awaiting_delta = False
        self.depth_anchored = True
        self.depth_valid = True
        self.depth_last_valid_ns = self.day_start_ns
        self.seeded_from_prior_day = True
        self.seed_trusted = True
        self.seed_rejected_reason = None
        self.seed_conn = self.depth_conn
        self.seed_seq = self.depth_seq
        return True


class SharedExchangeState:
    """Shared exchange-day state coordinating all 6 symbols + archive/connection integrity."""

    def __init__(
        self,
        exchange: str,
        date_utc: str,
        *,
        multipliers: dict[str, float] | None = None,
        contract_specs: dict[str, dict[str, Any]] | None = None,
        chrony_info: dict[str, Any] | None = None,
        spec_isolations: dict[str, list[tuple[int, int]]] | None = None,
        enable_full_trade_dedup: bool = True,
        bbo_ring_enabled: bool = True,
    ) -> None:
        if exchange not in ALL_EXCHANGES:
            raise ValueError(f"Unsupported exchange: {exchange!r}")
        self.exchange = exchange
        self.date_utc = date_utc
        self.day_start_ns, self.day_end_ns = day_bounds_ns(date_utc)
        self.multipliers = {s: float((multipliers or {}).get(s, 1.0)) for s in ALL_SYMBOLS}
        self.contract_specs = dict(contract_specs or {})
        self.chrony_info = dict(chrony_info or {})
        self.spec_isolations = dict(spec_isolations or {})

        self.symbols: dict[str, SharedSymbolState] = {}
        for s in ALL_SYMBOLS:
            tick = (self.contract_specs.get(s) or {}).get("price_tick")
            self.symbols[s] = SharedSymbolState(
                exchange,
                s,
                self.day_start_ns,
                self.day_end_ns,
                multiplier=self.multipliers[s],
                price_tick=float(tick) if tick is not None else None,
                enable_full_trade_dedup=enable_full_trade_dedup,
                bbo_ring_enabled=bbo_ring_enabled,
            )

        # Archive / stream continuity
        self.partitions_scanned = 0
        self.completed_windows: list[str] = []
        self.window_scan_counts: Counter[str] = Counter()
        self.total_compressed_bytes = 0
        self.total_lines = 0
        self.total_data_lines = 0
        self.total_data_escaped_lines = 0
        self.total_meta_lines = 0
        self.json_parse_errors = 0
        self.first_rx_seq: int | None = None
        self.last_rx_seq: int | None = None
        self.prev_rx_seq: int | None = None
        self.prev_boot_id: str | None = None
        self.boot_ids_seen: list[str] = []
        self.rx_seq_non_monotonic = 0
        self.rx_seq_duplicates = 0
        self.cross_window_seq_gaps: list[dict[str, Any]] = []
        self.mono_regressions = 0
        self.outside_window_timestamps = 0
        self.manifest_mismatches: list[dict[str, Any]] = []
        self.sha256_failures: list[str] = []
        self.decompress_failures: list[str] = []
        self.partition_summaries: list[dict[str, Any]] = []
        self._prev_mono: dict[tuple[str, str, int], int] = {}

        # Cross-day rx_seq stitching & strict validation metadata
        self.seed_prior_date: str | None = None
        self.seed_last_rx_seq: int | None = None
        self.seed_last_boot_id: str | None = None
        self.cross_day_rx_seq_continuous: bool | None = None
        self.cross_day_rx_seq_delta: int | None = None
        self.cross_day_seed_validation: dict[str, Any] = {}

        # Connection / META shared state
        self.meta_event_counts: Counter[str] = Counter()
        self.open_dual_gap: dict[str, tuple[int, str, str]] = {}
        self.meta_ring: deque[dict[str, Any]] = deque(maxlen=80)

    def effective_scan_end_ns(self) -> int:
        """Latest observed wall_ns across scanned partitions (prevents artificial midnight tail on partial-day runs)."""
        for ps in reversed(self.partition_summaries):
            w = ps.get("last_wall_ns")
            if w is not None:
                return min(self.day_end_ns, int(w))
        return self.day_end_ns

    def endpoint_of_meta(self, obj: dict[str, Any]) -> str:
        ep = str(obj.get("endpoint") or "").strip()
        return ep if ep else "public"

    def affected_roles_for_endpoint(self, endpoint: str) -> tuple[str, ...]:
        if self.exchange == BINANCE:
            if "market" in endpoint:
                return ("trade",)
            if "public" in endpoint:
                return ("bbo", "l2")
        return ("bbo", "l2", "trade")

    def to_day_end_stitch_checkpoint(
        self,
        *,
        complete_96_windows: bool = False,
        contract_specs_sha256: str = "",
        code_version: str = "",
    ) -> dict[str, Any]:
        """End-of-day checkpoint with completeness & version provenance for strict Day D+1 validation."""
        archive_errors = (
            len(self.sha256_failures)
            + len(self.decompress_failures)
            + len(self.manifest_mismatches)
        )
        return {
            "schema": "tokyo_l2_day_end_stitch_v2",
            "exchange": self.exchange,
            "date_utc": self.date_utc,
            "complete_96_windows": bool(complete_96_windows),
            "partitions_scanned": self.partitions_scanned,
            "unique_windows_scanned": len(self.window_scan_counts),
            "archive_error_count": archive_errors,
            "contract_specs_sha256": contract_specs_sha256,
            "code_version": code_version,
            "last_rx_seq": self.last_rx_seq,
            "last_boot_id": self.prev_boot_id,
            "symbols": {
                s: {
                    "depth_anchored": st.depth_anchored,
                    "depth_valid": st.depth_valid,
                    "depth_unavail_open_ns": st.depth_unavail_open_ns,
                    "depth_seq": st.depth_seq,
                    "depth_conn": list(st.depth_conn) if st.depth_conn is not None else None,
                    "book": depth_book_to_dict(st.book),
                    "bbo_valid": st.bbo_valid,
                    "bbo_bid": st.bbo_bid,
                    "bbo_ask": st.bbo_ask,
                }
                for s, st in self.symbols.items()
            },
        }

    def revoke_cross_day_seed(self, reason: str) -> None:
        """Immediately invalidate any trusted cross-day seeded book before Day D+1 first snapshot."""
        revoked_syms: list[str] = []
        for s, st in self.symbols.items():
            if st.seeded_from_prior_day and st.seed_trusted and st.seed_first_snapshot_diff is None:
                st.seed_trusted = False
                st.seed_rejected_reason = reason
                st.depth_anchored = False
                st.depth_valid = False
                st.depth_seq = None
                st.depth_last_valid_ns = None
                st.book = FastDepthBook(multiplier=st.multiplier)
                revoked_syms.append(s)
        self.cross_day_seed_validation["revoked_at_stream_start"] = True
        self.cross_day_seed_validation["revocation_reason"] = reason
        self.cross_day_seed_validation["revoked_symbols"] = revoked_syms

    def apply_cross_day_seed(
        self,
        seed_ckpt: dict[str, Any],
        *,
        validation_result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if seed_ckpt.get("exchange") != self.exchange:
            raise ValueError(
                f"Seed checkpoint exchange {seed_ckpt.get('exchange')!r} != {self.exchange!r}"
            )
        prior_date = str(seed_ckpt.get("date_utc") or "unknown")
        self.seed_prior_date = prior_date
        val = dict(validation_result or {"accepted": True, "errors": []})
        self.cross_day_seed_validation = val
        if not val.get("accepted", False):
            reason = "; ".join(val.get("errors") or ("seed_validation_rejected",))
            for st in self.symbols.values():
                st.seed_prior_date = prior_date
                st.seed_trusted = False
                st.seed_rejected_reason = reason
            return val

        self.seed_last_rx_seq = seed_ckpt.get("last_rx_seq")
        self.seed_last_boot_id = seed_ckpt.get("last_boot_id")
        per_sym_status: dict[str, dict[str, Any]] = {}
        for s, sdata in (seed_ckpt.get("symbols") or {}).items():
            if s in self.symbols:
                ok = self.symbols[s].apply_cross_day_seed(prior_date, sdata)
                per_sym_status[s] = {
                    "trusted": ok,
                    "rejected_reason": self.symbols[s].seed_rejected_reason,
                }
        self.cross_day_seed_validation["per_symbol"] = per_sym_status
        return self.cross_day_seed_validation

    def to_checkpoint(self, include_seen_trades: bool = True) -> dict[str, Any]:
        return {
            "exchange": self.exchange,
            "date_utc": self.date_utc,
            "partitions_scanned": self.partitions_scanned,
            "completed_windows": list(self.completed_windows),
            "window_scan_counts": dict(self.window_scan_counts),
            "total_compressed_bytes": self.total_compressed_bytes,
            "total_lines": self.total_lines,
            "total_data_lines": self.total_data_lines,
            "total_data_escaped_lines": self.total_data_escaped_lines,
            "total_meta_lines": self.total_meta_lines,
            "json_parse_errors": self.json_parse_errors,
            "first_rx_seq": self.first_rx_seq,
            "last_rx_seq": self.last_rx_seq,
            "prev_rx_seq": self.prev_rx_seq,
            "prev_boot_id": self.prev_boot_id,
            "boot_ids_seen": list(self.boot_ids_seen),
            "rx_seq_non_monotonic": self.rx_seq_non_monotonic,
            "rx_seq_duplicates": self.rx_seq_duplicates,
            "cross_window_seq_gaps": list(self.cross_window_seq_gaps),
            "mono_regressions": self.mono_regressions,
            "outside_window_timestamps": self.outside_window_timestamps,
            "manifest_mismatches": list(self.manifest_mismatches),
            "sha256_failures": list(self.sha256_failures),
            "decompress_failures": list(self.decompress_failures),
            "partition_summaries": list(self.partition_summaries),
            "prev_mono": [[list(k), v] for k, v in self._prev_mono.items()],
            "seed_prior_date": self.seed_prior_date,
            "seed_last_rx_seq": self.seed_last_rx_seq,
            "seed_last_boot_id": self.seed_last_boot_id,
            "cross_day_rx_seq_continuous": self.cross_day_rx_seq_continuous,
            "cross_day_rx_seq_delta": self.cross_day_rx_seq_delta,
            "cross_day_seed_validation": dict(self.cross_day_seed_validation),
            "meta_event_counts": dict(self.meta_event_counts),
            "open_dual_gap": {k: list(v) for k, v in self.open_dual_gap.items()},
            "meta_ring": list(self.meta_ring),
            "symbols": {
                s: st.to_checkpoint(include_seen_trades=include_seen_trades)
                for s, st in self.symbols.items()
            },
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        if data["exchange"] != self.exchange or data["date_utc"] != self.date_utc:
            raise ValueError(
                f"Checkpoint mismatch: expected ({self.exchange}, {self.date_utc}), "
                f"got ({data['exchange']}, {data['date_utc']})"
            )
        self.partitions_scanned = int(data["partitions_scanned"])
        self.completed_windows = list(data.get("completed_windows") or ())
        self.window_scan_counts = Counter({str(k): int(v) for k, v in (data.get("window_scan_counts") or {}).items()})
        self.total_compressed_bytes = int(data["total_compressed_bytes"])
        self.total_lines = int(data["total_lines"])
        self.total_data_lines = int(data["total_data_lines"])
        self.total_data_escaped_lines = int(data["total_data_escaped_lines"])
        self.total_meta_lines = int(data["total_meta_lines"])
        self.json_parse_errors = int(data.get("json_parse_errors", 0))
        self.first_rx_seq = data.get("first_rx_seq")
        self.last_rx_seq = data.get("last_rx_seq")
        self.prev_rx_seq = data.get("prev_rx_seq")
        self.prev_boot_id = data.get("prev_boot_id")
        self.boot_ids_seen = list(data.get("boot_ids_seen") or ())
        self.rx_seq_non_monotonic = int(data["rx_seq_non_monotonic"])
        self.rx_seq_duplicates = int(data["rx_seq_duplicates"])
        self.cross_window_seq_gaps = list(data.get("cross_window_seq_gaps") or ())
        self.mono_regressions = int(data["mono_regressions"])
        self.outside_window_timestamps = int(data["outside_window_timestamps"])
        self.manifest_mismatches = list(data.get("manifest_mismatches") or ())
        self.sha256_failures = list(data.get("sha256_failures") or ())
        self.decompress_failures = list(data.get("decompress_failures") or ())
        self.partition_summaries = list(data.get("partition_summaries") or ())
        self._prev_mono = {
            (str(k[0]), str(k[1]), int(k[2])): int(v) for k, v in data.get("prev_mono") or ()
        }
        self.seed_prior_date = data.get("seed_prior_date")
        self.seed_last_rx_seq = data.get("seed_last_rx_seq")
        self.seed_last_boot_id = data.get("seed_last_boot_id")
        self.cross_day_rx_seq_continuous = data.get("cross_day_rx_seq_continuous")
        self.cross_day_rx_seq_delta = data.get("cross_day_rx_seq_delta")
        self.cross_day_seed_validation = dict(data.get("cross_day_seed_validation") or {})
        self.meta_event_counts = Counter({str(k): int(v) for k, v in (data.get("meta_event_counts") or {}).items()})
        self.open_dual_gap = {
            str(k): (int(v[0]), str(v[1]), str(v[2])) for k, v in (data.get("open_dual_gap") or {}).items()
        }
        self.meta_ring = deque(data.get("meta_ring") or (), maxlen=80)
        for s, sdata in (data.get("symbols") or {}).items():
            if s in self.symbols:
                self.symbols[s].restore_from_checkpoint(sdata)
