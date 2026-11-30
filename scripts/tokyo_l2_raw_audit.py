#!/usr/bin/env python3
"""Independent, full-EOF streaming auditor for Tokyo L2 raw archives.

Scans every archived `.tsv.zst` partition from line 1 to EOF (never stopping early on
problem count caps such as `hourly_incremental_qa.py`'s `len(problems) >= 20`),
verifies file integrity/SHA-256/sequence continuity, tracks A/B connection faults,
planned/unplanned switches, dual-connection gaps, depth anchor/recovery intervals,
exchange-specific sequence & trade rules, and computes Chapter 4 descriptive statistics.

Memory is strictly bounded O(1) per channel via multi-resolution histograms and
streaming accumulators; no raw message payloads are retained in outputs.
"""
from __future__ import annotations

from bisect import bisect_right as _bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
from heapq import nlargest as _nlargest, nsmallest as _nsmallest
import io
import json
import math
from pathlib import Path
import resource
import time
from typing import Any

_INF = math.inf

import zstandard as zstd

try:
    import orjson

    def _loads_bytes(raw: bytes) -> Any:
        return orjson.loads(raw)

    JSON_BACKEND = "orjson"
except ImportError:
    _json_loads = json.loads

    def _loads_bytes(raw: bytes) -> Any:
        return _json_loads(raw.decode("utf-8"))

    JSON_BACKEND = "json"

NS = 1_000_000_000
MS = 1_000_000
DAY_NS = 86_400 * NS
WARMUP_NS = 600 * NS  # 00:00:00 - 00:10:00 UTC

BINANCE = "binance_futures"
GATE = "gate_futures"
BYBIT = "bybit_linear"
BITGET = "bitget_v3"

ALL_EXCHANGES = (BINANCE, GATE, BYBIT, BITGET)
ALL_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")

_SYM_LOOKUP: dict[str, str] = {}
for _b in ALL_SYMBOLS:
    _SYM_LOOKUP[_b] = _b
    _SYM_LOOKUP[f"{_b}USDT"] = _b
    _SYM_LOOKUP[f"{_b.lower()}usdt"] = _b
    _SYM_LOOKUP[f"{_b}_USDT"] = _b
    _SYM_LOOKUP[f"ob.{_b}_USDT.50"] = _b
    _SYM_LOOKUP[f"OB.{_b}_USDT.50"] = _b

CHANNELS_BY_EXCHANGE: dict[str, tuple[str, str, str]] = {
    BINANCE: ("bookTicker", "depth@100ms", "aggTrade"),
    GATE: ("futures.book_ticker", "futures.obu", "futures.trades"),
    BYBIT: ("orderbook.1", "orderbook.50", "publicTrade"),
    BITGET: ("books1", "books50", "publicTrade"),
}

CHANNEL_ROLE_MAP: dict[str, tuple[str, str, str]] = {
    # canonical roles: (bbo, l2, trade)
    BINANCE: ("bookTicker", "depth@100ms", "aggTrade"),
    GATE: ("futures.book_ticker", "futures.obu", "futures.trades"),
    BYBIT: ("orderbook.1", "orderbook.50", "publicTrade"),
    BITGET: ("books1", "books50", "publicTrade"),
}

TIMESTAMP_SEMANTICS: dict[tuple[str, str], str] = {
    (BINANCE, "bookTicker"): "recv_wall_ns - E*1e6 (event time ms, fallback T)",
    (BINANCE, "depth@100ms"): "recv_wall_ns - (T or E)*1e6 (transaction/event time ms)",
    (BINANCE, "aggTrade"): "recv_wall_ns - (T or E)*1e6 (trade time ms; 100ms aggTrade)",
    (GATE, "futures.book_ticker"): "recv_wall_ns - (result.t or time_ms)*1e6 (ms)",
    (GATE, "futures.obu"): "recv_wall_ns - (result.t or time_ms)*1e6 (ms)",
    (GATE, "futures.trades"): "recv_wall_ns - (create_time_ms or time_ms)*1e6 (ms)",
    (BYBIT, "orderbook.1"): "recv_wall_ns - (cts or ts)*1e6 (ms)",
    (BYBIT, "orderbook.50"): "recv_wall_ns - (cts or ts)*1e6 (ms)",
    (BYBIT, "publicTrade"): "recv_wall_ns - (T or ts)*1e6 (ms)",
    (BITGET, "books1"): "recv_wall_ns - (item.ts or ts)*1e6 (ms)",
    (BITGET, "books50"): "recv_wall_ns - (item.ts or ts)*1e6 (ms)",
    (BITGET, "publicTrade"): "recv_wall_ns - (T or ts)*1e6 (ms)",
}

TRADE_OVERLAP_NS = 5 * NS
MAX_STORED_SAMPLE_ISSUES = 100  # Diagnostic text samples only; NEVER stops scanning!


def peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def day_bounds_ns(date_utc: str) -> tuple[int, int]:
    dt = datetime.strptime(date_utc, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_ns = int(dt.timestamp()) * NS
    return start_ns, start_ns + DAY_NS


def norm_base_symbol(raw: str | None) -> str | None:
    if not raw:
        return None
    hit = _SYM_LOOKUP.get(raw)
    if hit is not None:
        return hit
    s = str(raw).strip().upper()
    hit = _SYM_LOOKUP.get(s)
    if hit is not None:
        return hit
    if s.startswith("OB."):
        parts = s.split(".")
        if len(parts) >= 2:
            s = parts[1]
    if s.endswith("_USDT"):
        s = s[:-5]
    elif s.endswith("USDT") and len(s) > 4:
        s = s[:-4]
    return s if s in ALL_SYMBOLS else None


# ---------------------------------------------------------------------------
# O(1)-memory multi-resolution histograms for inter-arrival & propagation latency
# ---------------------------------------------------------------------------

def _build_positive_edges_ms() -> tuple[float, ...]:
    """Fine-grained edges (in ms) from 0 to 1,000,000 ms for inter-arrival quantiles."""
    edges: list[float] = [0.0]
    # 0..1 ms: 0.01 ms (10 us) steps -> 100 bins
    for i in range(1, 101):
        edges.append(round(i * 0.01, 6))
    # 1..10 ms: 0.1 ms steps -> 90 bins
    for i in range(11, 101):
        edges.append(round(i * 0.1, 6))
    # 10..100 ms: 0.5 ms steps -> 180 bins
    for i in range(21, 201):
        edges.append(round(i * 0.5, 6))
    # 100..1000 ms: 2 ms steps -> 450 bins
    for i in range(51, 501):
        edges.append(float(i * 2))
    # 1000..10000 ms: 20 ms steps -> 450 bins
    for i in range(51, 501):
        edges.append(float(i * 20))
    # 10000..100000 ms: 200 ms steps -> 450 bins
    for i in range(51, 501):
        edges.append(float(i * 200))
    # 100000..1000000 ms: 5000 ms steps -> 180 bins
    for i in range(21, 201):
        edges.append(float(i * 5000))
    return tuple(edges)


def _build_signed_edges_ms() -> tuple[float, ...]:
    """Symmetric fine-grained edges (in ms) for propagation latency (supports negative values)."""
    pos: list[float] = []
    # 0..50 ms: 0.25 ms steps -> 200 bins
    for i in range(1, 201):
        pos.append(round(i * 0.25, 6))
    # 50..500 ms: 1 ms steps -> 450 bins
    for i in range(51, 501):
        pos.append(float(i))
    # 500..5000 ms: 10 ms steps -> 450 bins
    for i in range(51, 501):
        pos.append(float(i * 10))
    # 5000..60000 ms: 250 ms steps -> 220 bins
    for i in range(21, 241):
        pos.append(float(i * 250))
    # 60000..600000 ms: 5000 ms steps -> 108 bins
    for i in range(13, 121):
        pos.append(float(i * 5000))
    neg = [-x for x in reversed(pos)]
    return tuple(neg + [0.0] + pos)


POS_EDGES_MS = _build_positive_edges_ms()
SIGNED_EDGES_MS = _build_signed_edges_ms()


class FastHistogram:
    """Bounded-memory multi-resolution histogram with exact min/max/sum/count/negative tracking."""

    __slots__ = (
        "edges", "counts", "n", "total", "min_val", "max_val",
        "neg_count", "neg_min", "neg_max", "neg_sum", "signed",
    )

    def __init__(self, signed: bool = False) -> None:
        self.signed = signed
        self.edges = SIGNED_EDGES_MS if signed else POS_EDGES_MS
        self.counts = [0] * (len(self.edges) + 1)
        self.n = 0
        self.total = 0.0
        self.min_val = math.inf
        self.max_val = -math.inf
        self.neg_count = 0
        self.neg_min = math.inf
        self.neg_max = -math.inf
        self.neg_sum = 0.0

    def add(self, val_ms: float) -> None:
        self.n += 1
        self.total += val_ms
        if val_ms < self.min_val:
            self.min_val = val_ms
        if val_ms > self.max_val:
            self.max_val = val_ms
        if val_ms < 0.0:
            self.neg_count += 1
            self.neg_sum += val_ms
            if val_ms < self.neg_min:
                self.neg_min = val_ms
            if val_ms > self.neg_max:
                self.neg_max = val_ms
        idx = _bisect_right(self.edges, val_ms)
        self.counts[idx] += 1

    def quantile(self, q: float) -> float | None:
        if self.n == 0:
            return None
        target = max(1, min(self.n, int(math.ceil(q * self.n))))
        acc = 0
        edges = self.edges
        n_edges = len(edges)
        for idx, c in enumerate(self.counts):
            if c == 0:
                continue
            acc += c
            if acc >= target:
                if idx == 0:
                    return round(self.min_val, 4)
                if idx >= n_edges:
                    return round(self.max_val, 4)
                lo = edges[idx - 1]
                hi = edges[idx]
                prev_acc = acc - c
                frac = (target - prev_acc) / c
                est = lo + frac * (hi - lo)
                if est < self.min_val:
                    est = self.min_val
                if est > self.max_val:
                    est = self.max_val
                return round(est, 4)
        return round(self.max_val, 4)

    def negative_quantile(self, q: float) -> float | None:
        if self.neg_count == 0 or not self.signed:
            return None
        target = max(1, min(self.neg_count, int(math.ceil(q * self.neg_count))))
        acc = 0
        edges = self.edges
        for idx, c in enumerate(self.counts):
            if c == 0:
                continue
            # bin idx corresponds to [edges[idx-1], edges[idx])
            if idx > 0 and edges[idx - 1] >= 0.0:
                break
            acc += c
            if acc >= target:
                if idx == 0:
                    return round(self.neg_min, 4)
                lo = edges[idx - 1]
                hi = min(0.0, edges[idx])
                prev_acc = acc - c
                frac = (target - prev_acc) / c
                est = lo + frac * (hi - lo)
                return round(max(self.neg_min, min(self.neg_max, est)), 4)
        return round(self.neg_max, 4)

    def summary(self) -> dict[str, Any]:
        if self.n == 0:
            return {
                "count": 0, "mean_ms": None, "min_ms": None, "p50_ms": None,
                "p95_ms": None, "p99_ms": None, "max_ms": None,
                "neg_count": 0, "neg_ratio": None,
            }
        out: dict[str, Any] = {
            "count": self.n,
            "mean_ms": round(self.total / self.n, 4),
            "min_ms": round(self.min_val, 4),
            "p50_ms": self.quantile(0.50),
            "p95_ms": self.quantile(0.95),
            "p99_ms": self.quantile(0.99),
            "max_ms": round(self.max_val, 4),
            "neg_count": self.neg_count,
            "neg_ratio": round(self.neg_count / self.n, 6),
        }
        if self.signed and self.neg_count > 0:
            out["neg_mean_ms"] = round(self.neg_sum / self.neg_count, 4)
            out["neg_min_ms"] = round(self.neg_min, 4)
            out["neg_p05_ms"] = self.negative_quantile(0.05)
            out["neg_p50_ms"] = self.negative_quantile(0.50)
            out["neg_p95_ms"] = self.negative_quantile(0.95)
            out["neg_max_ms"] = round(self.neg_max, 4)
        return out


# ---------------------------------------------------------------------------
# Interval merging & UTC day-boundary clipping utilities
# ---------------------------------------------------------------------------

def clip_and_merge_intervals(
    intervals: list[tuple[int, int]],
    start_bound_ns: int,
    end_bound_ns: int,
) -> list[tuple[int, int]]:
    """Clip intervals to [start_bound_ns, end_bound_ns) and merge any overlapping/touching spans."""
    clipped: list[tuple[int, int]] = []
    for s, e in intervals:
        cs = max(start_bound_ns, int(s))
        ce = min(end_bound_ns, int(e))
        if ce > cs:
            clipped.append((cs, ce))
    if not clipped:
        return []
    clipped.sort()
    merged: list[tuple[int, int]] = [clipped[0]]
    for s, e in clipped[1:]:
        prev_s, prev_e = merged[-1]
        if s <= prev_e:
            if e > prev_e:
                merged[-1] = (prev_s, e)
        else:
            merged.append((s, e))
    return merged


def total_and_max_duration_ns(merged: list[tuple[int, int]]) -> tuple[int, int]:
    total = 0
    longest = 0
    for s, e in merged:
        d = e - s
        total += d
        if d > longest:
            longest = d
    return total, longest


def compute_effective_coverage(
    unavailable_intervals: list[tuple[int, int]],
    day_start_ns: int,
    day_end_ns: int,
) -> dict[str, Any]:
    """Compute merged unavailable duration & effective coverage for full day, warmup, and trading."""
    warmup_end = day_start_ns + WARMUP_NS
    full_m = clip_and_merge_intervals(unavailable_intervals, day_start_ns, day_end_ns)
    warm_m = clip_and_merge_intervals(unavailable_intervals, day_start_ns, warmup_end)
    trade_m = clip_and_merge_intervals(unavailable_intervals, warmup_end, day_end_ns)

    full_tot, full_max = total_and_max_duration_ns(full_m)
    warm_tot, warm_max = total_and_max_duration_ns(warm_m)
    trade_tot, trade_max = total_and_max_duration_ns(trade_m)

    full_span = day_end_ns - day_start_ns
    warm_span = warmup_end - day_start_ns
    trade_span = day_end_ns - warmup_end

    return {
        "unavailable_interval_count": len(full_m),
        "unavailable_ms_total": round(full_tot / MS, 4),
        "unavailable_ms_max": round(full_max / MS, 4),
        "effective_coverage_full": round(max(0.0, 1.0 - full_tot / full_span), 8),
        "effective_valid_seconds_full": round(max(0.0, (full_span - full_tot) / NS), 4),
        "warmup_unavailable_ms": round(warm_tot / MS, 4),
        "warmup_unavailable_max_ms": round(warm_max / MS, 4),
        "effective_coverage_warmup": round(max(0.0, 1.0 - warm_tot / warm_span), 8),
        "trading_unavailable_ms": round(trade_tot / MS, 4),
        "trading_unavailable_max_ms": round(trade_max / MS, 4),
        "effective_coverage_trading": round(max(0.0, 1.0 - trade_tot / trade_span), 8),
    }


# ---------------------------------------------------------------------------
# Fast orderbook with cached top-10 notional depth
# ---------------------------------------------------------------------------

class FastDepthBook:
    """Full orderbook dict with exact incremental top-24 cache for O(1) top-10 notional updates."""

    __slots__ = (
        "bids", "asks", "multiplier",
        "_dirty_bid", "_dirty_ask",
        "_top_bid_map", "_top_ask_map",
        "_floor_bid", "_ceil_ask",
        "best_bid", "best_ask",
        "bid_notional_1", "bid_notional_5", "bid_notional_10",
        "ask_notional_1", "ask_notional_5", "ask_notional_10",
    )

    def __init__(self, multiplier: float = 1.0) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.multiplier = float(multiplier)
        self._dirty_bid = True
        self._dirty_ask = True
        self._top_bid_map: dict[float, float] = {}
        self._top_ask_map: dict[float, float] = {}
        self._floor_bid = -_INF
        self._ceil_ask = _INF
        self.best_bid = 0.0
        self.best_ask = 0.0
        self.bid_notional_1 = 0.0
        self.bid_notional_5 = 0.0
        self.bid_notional_10 = 0.0
        self.ask_notional_1 = 0.0
        self.ask_notional_5 = 0.0
        self.ask_notional_10 = 0.0

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self._top_bid_map.clear()
        self._top_ask_map.clear()
        self._dirty_bid = True
        self._dirty_ask = True
        self._floor_bid = -_INF
        self._ceil_ask = _INF
        self.best_bid = 0.0
        self.best_ask = 0.0

    def apply(self, is_snapshot: bool, raw_bids: list | None, raw_asks: list | None) -> tuple[int, int]:
        """Apply snapshot or delta levels. Returns (invalid_price_count, invalid_qty_count)."""
        invalid_px = 0
        invalid_qty = 0
        bids = self.bids
        asks = self.asks
        top_b = self._top_bid_map
        top_a = self._top_ask_map
        if is_snapshot:
            bids.clear()
            asks.clear()
            top_b.clear()
            top_a.clear()
            self._dirty_bid = True
            self._dirty_ask = True
            # Sentinel bounds: refill top-24 cache once in refresh_top10() instead of touching top maps during snapshot
            self._floor_bid = _INF
            self._ceil_ask = -_INF

        floor_b = self._floor_bid
        dirty_b = self._dirty_bid
        if raw_bids:
            for lv in raw_bids:
                try:
                    px = float(lv[0])
                    qty = float(lv[1])
                except (ValueError, TypeError, IndexError):
                    invalid_px += 1
                    continue
                if not (0.0 < px < _INF):
                    invalid_px += 1
                    continue
                if not (0.0 <= qty < _INF):
                    invalid_qty += 1
                    continue
                if qty == 0.0:
                    if bids.pop(px, None) is not None and px >= floor_b:
                        top_b.pop(px, None)
                        dirty_b = True
                else:
                    bids[px] = qty
                    if px >= floor_b:
                        top_b[px] = qty
                        dirty_b = True
        self._dirty_bid = dirty_b

        ceil_a = self._ceil_ask
        dirty_a = self._dirty_ask
        if raw_asks:
            for lv in raw_asks:
                try:
                    px = float(lv[0])
                    qty = float(lv[1])
                except (ValueError, TypeError, IndexError):
                    invalid_px += 1
                    continue
                if not (0.0 < px < _INF):
                    invalid_px += 1
                    continue
                if not (0.0 <= qty < _INF):
                    invalid_qty += 1
                    continue
                if qty == 0.0:
                    if asks.pop(px, None) is not None and px <= ceil_a:
                        top_a.pop(px, None)
                        dirty_a = True
                else:
                    asks[px] = qty
                    if px <= ceil_a:
                        top_a[px] = qty
                        dirty_a = True
        self._dirty_ask = dirty_a
        return invalid_px, invalid_qty

    def refresh_top10(self) -> bool:
        """Recompute top-10 bid/ask notional if dirty. Returns True iff valid uncrossed book."""
        mult = self.multiplier
        if self._dirty_bid:
            bids = self.bids
            if not bids:
                self._top_bid_map.clear()
                self._floor_bid = -_INF
                self.best_bid = 0.0
                self.bid_notional_1 = self.bid_notional_5 = self.bid_notional_10 = 0.0
            else:
                top_b = self._top_bid_map
                if len(top_b) < 10 and len(bids) > len(top_b):
                    if len(bids) <= 32:
                        self._top_bid_map = bids.copy()
                        self._floor_bid = -_INF
                        top = sorted(self._top_bid_map.items(), reverse=True)[:10]
                    else:
                        top24 = _nlargest(24, bids.items())
                        self._top_bid_map = dict(top24)
                        self._floor_bid = top24[-1][0]
                        top = top24[:10]
                else:
                    sorted_top = sorted(top_b.items(), reverse=True)
                    if len(sorted_top) > 32:
                        sorted_top = sorted_top[:24]
                        self._top_bid_map = dict(sorted_top)
                        self._floor_bid = sorted_top[-1][0]
                    top = sorted_top[:10]
                self.best_bid = top[0][0]
                s1 = top[0][0] * top[0][1] * mult
                s5 = s1
                s10 = s1
                for i in range(1, len(top)):
                    v = top[i][0] * top[i][1] * mult
                    if i < 5:
                        s5 += v
                    s10 += v
                self.bid_notional_1 = s1
                self.bid_notional_5 = s5
                self.bid_notional_10 = s10
            self._dirty_bid = False

        if self._dirty_ask:
            asks = self.asks
            if not asks:
                self._top_ask_map.clear()
                self._ceil_ask = _INF
                self.best_ask = 0.0
                self.ask_notional_1 = self.ask_notional_5 = self.ask_notional_10 = 0.0
            else:
                top_a = self._top_ask_map
                if len(top_a) < 10 and len(asks) > len(top_a):
                    if len(asks) <= 32:
                        self._top_ask_map = asks.copy()
                        self._ceil_ask = _INF
                        top = sorted(self._top_ask_map.items())[:10]
                    else:
                        top24 = _nsmallest(24, asks.items())
                        self._top_ask_map = dict(top24)
                        self._ceil_ask = top24[-1][0]
                        top = top24[:10]
                else:
                    sorted_top = sorted(top_a.items())
                    if len(sorted_top) > 32:
                        sorted_top = sorted_top[:24]
                        self._top_ask_map = dict(sorted_top)
                        self._ceil_ask = sorted_top[-1][0]
                    top = sorted_top[:10]
                self.best_ask = top[0][0]
                s1 = top[0][0] * top[0][1] * mult
                s5 = s1
                s10 = s1
                for i in range(1, len(top)):
                    v = top[i][0] * top[i][1] * mult
                    if i < 5:
                        s5 += v
                    s10 += v
                self.ask_notional_1 = s1
                self.ask_notional_5 = s5
                self.ask_notional_10 = s10
            self._dirty_ask = False

        return self.best_bid > 0.0 and self.best_ask > 0.0 and self.best_bid < self.best_ask


# ---------------------------------------------------------------------------
# Per-channel & per-symbol streaming state
# ---------------------------------------------------------------------------

class ChannelStats:
    __slots__ = (
        "exchange", "symbol", "channel", "role",
        "msg_count", "first_wall_ns", "last_wall_ns",
        "prev_wall_ns", "prev_valid_wall_ns",
        "interarrival_hist", "latency_hist",
        "invalid_ts_count", "out_of_order_exch_ts_count",
        "unverified_open_ns", "unverified_reason", "unverified_planned",
        "gap_open_ns", "gap_reason", "gap_planned",
        "unavailable_intervals",
        "detail_intervals",
    )

    def __init__(self, exchange: str, symbol: str, channel: str, role: str) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.channel = channel
        self.role = role
        self.msg_count = 0
        self.first_wall_ns: int | None = None
        self.last_wall_ns: int | None = None
        self.prev_wall_ns: int | None = None
        self.prev_valid_wall_ns: int | None = None
        self.interarrival_hist = FastHistogram(signed=False)
        self.latency_hist = FastHistogram(signed=True)
        self.invalid_ts_count = 0
        self.out_of_order_exch_ts_count = 0
        self.unverified_open_ns: int | None = None
        self.unverified_reason: str = ""
        self.unverified_planned: bool = False
        self.gap_open_ns: int | None = None
        self.gap_reason: str = ""
        self.gap_planned: bool = False
        self.unavailable_intervals: list[tuple[int, int]] = []
        self.detail_intervals: list[dict[str, Any]] = []

    def observe_message(self, wall_ns: int, exch_ts_ns: int | None) -> None:
        self.msg_count += 1
        if self.first_wall_ns is None:
            self.first_wall_ns = wall_ns
        self.last_wall_ns = wall_ns
        if self.prev_wall_ns is not None and wall_ns >= self.prev_wall_ns:
            # Record inter-arrival only when not crossing an active gap
            if self.gap_open_ns is None:
                self.interarrival_hist.add((wall_ns - self.prev_wall_ns) / MS)
        self.prev_wall_ns = wall_ns

        if exch_ts_ns is not None and exch_ts_ns > 0:
            lat_ms = (wall_ns - exch_ts_ns) / MS
            if abs(lat_ms) > 86_400_000.0:
                self.invalid_ts_count += 1
            else:
                self.latency_hist.add(lat_ms)
        else:
            self.invalid_ts_count += 1

    def open_unverified(self, wall_ns: int, reason: str, planned: bool, window_id: str) -> None:
        if self.unverified_open_ns is None:
            self.unverified_open_ns = wall_ns
            self.unverified_reason = reason
            self.unverified_planned = planned

    def close_unverified(self, wall_ns: int, window_id: str, category: str = "continuity_unverified") -> None:
        if self.unverified_open_ns is not None:
            s = self.unverified_open_ns
            e = max(s, wall_ns)
            if e > s:
                self.unavailable_intervals.append((s, e))
                self.detail_intervals.append({
                    "exchange": self.exchange,
                    "symbol": self.symbol,
                    "channel": self.channel,
                    "category": category,
                    "start_wall_ns": s,
                    "end_wall_ns": e,
                    "duration_ms": round((e - s) / MS, 4),
                    "recovery_known": True,
                    "planned": self.unverified_planned,
                    "reason": self.unverified_reason,
                    "window_id": window_id,
                })
            self.unverified_open_ns = None
            self.unverified_reason = ""
            self.unverified_planned = False

    def open_gap(self, wall_ns: int, reason: str, planned: bool) -> None:
        if self.gap_open_ns is None:
            self.gap_open_ns = wall_ns
            self.gap_reason = reason
            self.gap_planned = planned

    def close_gap(self, wall_ns: int, window_id: str, category: str) -> None:
        if self.gap_open_ns is not None:
            s = self.gap_open_ns
            e = max(s, wall_ns)
            if e > s:
                self.unavailable_intervals.append((s, e))
                self.detail_intervals.append({
                    "exchange": self.exchange,
                    "symbol": self.symbol,
                    "channel": self.channel,
                    "category": category,
                    "start_wall_ns": s,
                    "end_wall_ns": e,
                    "duration_ms": round((e - s) / MS, 4),
                    "recovery_known": True,
                    "planned": self.gap_planned,
                    "reason": self.gap_reason,
                    "window_id": window_id,
                })
            self.gap_open_ns = None
            self.gap_reason = ""
            self.gap_planned = False


class SymbolAuditState:
    """Full-day continuous state for one (exchange, symbol) across all 96 windows."""

    def __init__(self, exchange: str, symbol: str, day_start_ns: int, day_end_ns: int, multiplier: float = 1.0) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.day_start_ns = day_start_ns
        self.day_end_ns = day_end_ns
        self.multiplier = float(multiplier)
        bbo_ch, l2_ch, tr_ch = CHANNEL_ROLE_MAP[exchange]
        self.ch_bbo = ChannelStats(exchange, symbol, bbo_ch, "bbo")
        self.ch_l2 = ChannelStats(exchange, symbol, l2_ch, "l2")
        self.ch_trade = ChannelStats(exchange, symbol, tr_ch, "trade")

        # BBO tracking & time-weighted spread + 1s mid-price sampling
        self.bbo_bids: dict[float, float] = {}
        self.bbo_asks: dict[float, float] = {}
        self.bbo_valid = False
        self.bbo_bid = 0.0
        self.bbo_ask = 0.0
        self.bbo_last_valid_ns: int | None = None
        self.bbo_invalid_px_qty = 0
        self.bbo_crossed_count = 0
        self.bbo_seq_prev: int | None = None
        self.bbo_seq_regressions = 0
        self.tw_spread_bps_num = 0.0
        self.tw_spread_den_ns = 0
        # 1-second grid mid-price sampling (86,400 slots); NaN where invalid
        self.sec_mid: list[float] = [math.nan] * 86_400
        self.sec_gap_flag: list[bool] = [False] * 86_400  # True if gap/unverified occurred during second
        self._last_filled_sec = -1

        # L2 orderbook & protocol chain tracking
        self.book = FastDepthBook(multiplier=self.multiplier)
        self.depth_conn: tuple[str, str, int] | None = None
        self.depth_seq: int | None = None
        self.depth_awaiting_delta = False
        self.depth_anchored = False
        self.depth_valid = False
        self.depth_last_valid_ns: int | None = None
        self.depth_snapshot_count = 0
        self.depth_delta_count = 0
        self.depth_initial_unanchored_deltas = 0
        self.depth_chain_breaks = 0
        self.depth_missing_anchor = 0
        self.depth_invalid_px = 0
        self.depth_invalid_qty = 0
        self.depth_crossed_count = 0
        self.depth_non_decimal_size_count = 0
        self.depth_initial_unverified_open_ns: int | None = day_start_ns
        # Time-weighted L2 depth accumulators (notional USDT * ns)
        self.tw_depth_den_ns = 0
        self.tw_bid1_num = 0.0
        self.tw_bid5_num = 0.0
        self.tw_bid10_num = 0.0
        self.tw_ask1_num = 0.0
        self.tw_ask5_num = 0.0
        self.tw_ask10_num = 0.0
        # Track open depth_unavailable (from META or chain break) until valid on-disk snapshot
        self.depth_unavail_open_ns: int | None = None
        self.depth_unavail_planned = False
        self.depth_unavail_reason = ""

        # Trade tracking
        self.trade_valid_count = 0
        self.trade_buy_count = 0
        self.trade_sell_count = 0
        self.trade_notional_usdt = 0.0
        self.trade_qty_total = 0.0
        self.trade_internal_count = 0
        self.trade_internal_notional_usdt = 0.0
        self.trade_external_count = 0
        self.trade_external_notional_usdt = 0.0
        self.trade_bt_count = 0
        self.trade_rpi_count = 0
        self.trade_invalid_count = 0
        # Deduplication (bounded ring + exact set per day per symbol; ~100k-2M trade IDs/day -> < 150MB if hashed!)
        # Store 64-bit blake2b int digest of trade_id -> (conn_idx, first_wall_ns, payload_hash) to keep memory tiny!
        self.seen_trades: dict[int, tuple[int, int, int]] = {}
        self.trade_conn_ids: dict[tuple[str, str, int], int] = {}
        self.trade_conn_first_ns: dict[int, int] = {}
        self.trade_dup_handover = 0
        self.trade_dup_same_conn = 0
        self.trade_dup_other_conn_late = 0
        self.trade_dup_conflict = 0
        self.recent_conn_event_ns: list[int] = []

    def _conn_idx(self, conn_key: tuple[str, str, int], wall_ns: int) -> int:
        idx = self.trade_conn_ids.get(conn_key)
        if idx is None:
            idx = len(self.trade_conn_ids)
            self.trade_conn_ids[conn_key] = idx
            self.trade_conn_first_ns[idx] = wall_ns
        return idx

    def _advance_bbo_tw(self, to_ns: int, mark_gap: bool = False) -> None:
        """Advance time-weighted spread and 1-second mid-price grid up to `to_ns`."""
        ds = self.day_start_ns
        de = self.day_end_ns
        to_clamped = ds if to_ns < ds else (de if to_ns > de else to_ns)
        last_ns = self.bbo_last_valid_ns
        if self.bbo_valid and last_ns is not None and to_clamped > last_ns:
            s_ns = ds if last_ns < ds else last_ns
            dt = to_clamped - s_ns
            if dt > 0:
                bb = self.bbo_bid
                ba = self.bbo_ask
                mid = 0.5 * (bb + ba)
                if mid > 0.0 and ba > bb:
                    self.tw_spread_bps_num += (10000.0 * (ba - bb) / mid) * dt
                    self.tw_spread_den_ns += dt
                    # Fill integer grid timestamps t_k = day_start_ns + k*NS where s_ns <= t_k < to_clamped
                    s_off = s_ns - ds
                    e_off = to_clamped - ds - 1
                    if (s_off // NS) != (e_off // NS) or (s_off % NS) == 0:
                        first_k = (s_off + NS - 1) // NS
                        last_k = e_off // NS
                        if last_k > 86_399:
                            last_k = 86_399
                        if first_k <= last_k:
                            sm = self.sec_mid
                            for k in range(first_k, last_k + 1):
                                sm[k] = mid
        if mark_gap:
            sec_idx = (to_clamped - ds) // NS
            if 0 <= sec_idx < 86_400:
                self.sec_gap_flag[sec_idx] = True
            self.bbo_valid = False
            self.bbo_last_valid_ns = None

    def _advance_depth_tw(self, to_ns: int, invalidate: bool = False) -> None:
        """Advance time-weighted top-1/5/10 L2 depth accumulators up to `to_ns`."""
        to_clamped = min(self.day_end_ns, max(self.day_start_ns, to_ns))
        if self.depth_valid and self.depth_last_valid_ns is not None and to_clamped > self.depth_last_valid_ns:
            s_ns = max(self.day_start_ns, self.depth_last_valid_ns)
            dt = to_clamped - s_ns
            if dt > 0:
                bk = self.book
                self.tw_depth_den_ns += dt
                self.tw_bid1_num += bk.bid_notional_1 * dt
                self.tw_bid5_num += bk.bid_notional_5 * dt
                self.tw_bid10_num += bk.bid_notional_10 * dt
                self.tw_ask1_num += bk.ask_notional_1 * dt
                self.tw_ask5_num += bk.ask_notional_5 * dt
                self.tw_ask10_num += bk.ask_notional_10 * dt
        if invalidate:
            self.depth_valid = False
            self.depth_last_valid_ns = None

    def on_bbo(
        self,
        wall_ns: int,
        exch_ts_ns: int | None,
        bid_px: float,
        bid_qty: float,
        ask_px: float,
        ask_qty: float,
        window_id: str,
        seq: int | None = None,
    ) -> None:
        ch = self.ch_bbo
        if ch.unverified_open_ns is not None:
            ch.close_unverified(wall_ns, window_id)
        ch.observe_message(wall_ns, exch_ts_ns)
        if seq is not None:
            if self.bbo_seq_prev is not None and seq < self.bbo_seq_prev:
                self.bbo_seq_regressions += 1
            self.bbo_seq_prev = seq

        if self.bbo_valid and self.bbo_last_valid_ns is not None:
            self._advance_bbo_tw(wall_ns, mark_gap=False)
        if not (0.0 < bid_px < _INF and 0.0 < ask_px < _INF and 0.0 <= bid_qty < _INF and 0.0 <= ask_qty < _INF):
            self.bbo_invalid_px_qty += 1
            self.bbo_valid = False
            self.bbo_last_valid_ns = None
            return
        if bid_px >= ask_px:
            self.bbo_crossed_count += 1
            self.bbo_valid = False
            self.bbo_last_valid_ns = None
            return

        if ch.gap_open_ns is None:
            self.bbo_bid = bid_px
            self.bbo_ask = ask_px
            self.bbo_valid = True
            self.bbo_last_valid_ns = wall_ns
            # Also capture exact second boundary if wall_ns lands right on it
            if wall_ns >= self.day_start_ns and (wall_ns - self.day_start_ns) % NS == 0:
                k = (wall_ns - self.day_start_ns) // NS
                if 0 <= k < 86_400:
                    self.sec_mid[k] = 0.5 * (bid_px + ask_px)

    def mark_depth_unavailable(self, wall_ns: int, reason: str, planned: bool, window_id: str) -> None:
        self._advance_depth_tw(wall_ns, invalidate=True)
        self.depth_anchored = False
        self.depth_seq = None
        if self.depth_unavail_open_ns is None:
            self.depth_unavail_open_ns = wall_ns
            self.depth_unavail_planned = planned
            self.depth_unavail_reason = reason
        self.ch_l2.open_gap(wall_ns, reason, planned)

    def on_depth(
        self,
        wall_ns: int,
        exch_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        is_snapshot: bool,
        seq: int | None,
        parent: int | None,
        first_u: int | None,
        raw_bids: list | None,
        raw_asks: list | None,
        window_id: str,
        check_gate_str_sizes: bool = False,
    ) -> None:
        self.ch_l2.observe_message(wall_ns, exch_ts_ns)
        if check_gate_str_sizes:
            for levels in (raw_bids or (), raw_asks or ()):
                for lv in levels:
                    if len(lv) >= 2 and not isinstance(lv[1], str):
                        self.depth_non_decimal_size_count += 1
                        break

        self._advance_depth_tw(wall_ns, invalidate=False)

        if is_snapshot:
            self.depth_snapshot_count += 1
            self.depth_conn = conn_key
            self.depth_seq = seq
            self.depth_awaiting_delta = self.exchange in (BINANCE, BITGET)
            self.depth_anchored = True
            inv_px, inv_qty = self.book.apply(True, raw_bids, raw_asks)
            self.depth_invalid_px += inv_px
            self.depth_invalid_qty += inv_qty
            ok = self.book.refresh_top10()
            if not ok and self.book.bids and self.book.asks:
                self.depth_crossed_count += 1
            # Close initial unverified interval on first real snapshot
            if self.depth_initial_unverified_open_ns is not None:
                s = self.depth_initial_unverified_open_ns
                e = max(s, wall_ns)
                if e > s:
                    self.ch_l2.unavailable_intervals.append((s, e))
                    self.ch_l2.detail_intervals.append({
                        "exchange": self.exchange,
                        "symbol": self.symbol,
                        "channel": self.ch_l2.channel,
                        "category": "initial_state_unverified",
                        "start_wall_ns": s,
                        "end_wall_ns": e,
                        "duration_ms": round((e - s) / MS, 4),
                        "recovery_known": True,
                        "planned": False,
                        "reason": "before_first_day_snapshot",
                        "window_id": window_id,
                    })
                self.depth_initial_unverified_open_ns = None
            # Close open depth_unavailable on valid on-disk snapshot!
            if ok and self.depth_unavail_open_ns is not None:
                cat = "depth_unavailable_planned" if self.depth_unavail_planned else "depth_unavailable_unplanned"
                self.ch_l2.close_gap(wall_ns, window_id, cat)
                self.depth_unavail_open_ns = None
                self.depth_unavail_planned = False
                self.depth_unavail_reason = ""
            self.ch_l2.close_unverified(wall_ns, window_id)
            self.depth_valid = ok and (self.depth_unavail_open_ns is None)
            self.depth_last_valid_ns = wall_ns if self.depth_valid else None
            return

        # Delta / update frame
        self.depth_delta_count += 1
        if not self.depth_anchored:
            if self.depth_initial_unverified_open_ns is not None:
                self.depth_initial_unanchored_deltas += 1
                # Validate delta-to-delta continuity even before first day snapshot
                if self.depth_conn is None:
                    self.depth_conn = conn_key
                    self.depth_seq = seq
                elif self.depth_conn != conn_key:
                    self.depth_missing_anchor += 1
                    self.depth_conn = conn_key
                    self.depth_seq = seq
                elif seq is not None and self.depth_seq is not None:
                    ok_seq = self._check_delta_seq(seq, parent, first_u, awaiting_first=False)
                    if not ok_seq:
                        self.depth_chain_breaks += 1
                    self.depth_seq = seq
            else:
                # Unanchored after a gap/break -> waiting for snapshot recovery
                self.depth_missing_anchor += 1
            return

        if self.depth_conn != conn_key:
            self.depth_missing_anchor += 1
            self.mark_depth_unavailable(wall_ns, "missing_same_connection_anchor", False, window_id)
            return

        if seq is not None and self.depth_seq is not None:
            ok_seq = self._check_delta_seq(seq, parent, first_u, awaiting_first=self.depth_awaiting_delta)
            if not ok_seq:
                self.depth_chain_breaks += 1
                self.mark_depth_unavailable(wall_ns, "exchange_update_chain_break", False, window_id)
                return
            self.depth_seq = seq
            self.depth_awaiting_delta = False

        inv_px, inv_qty = self.book.apply(False, raw_bids, raw_asks)
        self.depth_invalid_px += inv_px
        self.depth_invalid_qty += inv_qty
        ok = self.book.refresh_top10()
        if not ok and self.book.bids and self.book.asks:
            self.depth_crossed_count += 1
        self.depth_valid = ok and (self.depth_unavail_open_ns is None)
        self.depth_last_valid_ns = wall_ns if self.depth_valid else None

    def _check_delta_seq(self, seq: int, parent: int | None, first_u: int | None, awaiting_first: bool) -> bool:
        prev = self.depth_seq
        if prev is None:
            return True
        if self.exchange == BINANCE:
            if first_u is None:
                return False
            if awaiting_first:
                # Drop stale deltas with u < lastUpdateId handled before calling; here check U <= S <= u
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
        # Bybit: monotonic u >= prev_u (jumps permitted within 20ms aggregation)
        return seq >= prev

    def on_trade(
        self,
        wall_ns: int,
        exch_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        dedup_key: str,
        price: float,
        qty: float,
        is_buy: bool,
        is_internal: bool,
        is_bt: bool,
        is_rpi: bool,
        window_id: str,
    ) -> None:
        self.ch_trade.close_unverified(wall_ns, window_id)
        self.ch_trade.observe_message(wall_ns, exch_ts_ns)

        if not (math.isfinite(price) and math.isfinite(qty) and price > 0.0 and qty > 0.0):
            self.trade_invalid_count += 1
            return

        cidx = self._conn_idx(conn_key, wall_ns)
        key_h = hash(dedup_key)
        val_sig = hash((round(price, 10), round(qty, 10), is_buy, is_internal, exch_ts_ns))
        prev = self.seen_trades.get(key_h)
        if prev is not None:
            p_cidx, p_wall, p_sig = prev
            if p_sig != val_sig:
                self.trade_dup_conflict += 1
            elif p_cidx == cidx:
                self.trade_dup_same_conn += 1
            else:
                # PR #30 rule: new connection within 5s of its first trade & of a connection event
                first_t = self.trade_conn_first_ns.get(cidx, wall_ns)
                near_ev = any(abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS for ev_ns in self.recent_conn_event_ns[-8:])
                if (wall_ns - first_t) <= TRADE_OVERLAP_NS and near_ev:
                    self.trade_dup_handover += 1
                else:
                    self.trade_dup_other_conn_late += 1
            return
        self.seen_trades[key_h] = (cidx, wall_ns, val_sig)

        notional = price * qty * self.multiplier
        self.trade_valid_count += 1
        if is_buy:
            self.trade_buy_count += 1
        else:
            self.trade_sell_count += 1
        self.trade_notional_usdt += notional
        self.trade_qty_total += qty
        if is_internal:
            self.trade_internal_count += 1
            self.trade_internal_notional_usdt += notional
        else:
            self.trade_external_count += 1
            self.trade_external_notional_usdt += notional
        if is_bt:
            self.trade_bt_count += 1
        if is_rpi:
            self.trade_rpi_count += 1

    def finalize_day(self, chrony_intervals: list[tuple[int, int]], spec_intervals: list[tuple[int, int]]) -> dict[str, Any]:
        """Close any open intervals at day_end_ns, compute volatility, coverage, and stats."""
        self._advance_bbo_tw(self.day_end_ns, mark_gap=False)
        self._advance_depth_tw(self.day_end_ns, invalidate=False)

        # Close open intervals at day boundary
        if self.depth_initial_unverified_open_ns is not None:
            s = self.depth_initial_unverified_open_ns
            if self.day_end_ns > s:
                self.ch_l2.unavailable_intervals.append((s, self.day_end_ns))
                self.ch_l2.detail_intervals.append({
                    "exchange": self.exchange, "symbol": self.symbol, "channel": self.ch_l2.channel,
                    "category": "initial_state_unverified", "start_wall_ns": s, "end_wall_ns": self.day_end_ns,
                    "duration_ms": round((self.day_end_ns - s) / MS, 4),
                    "recovery_known": False, "planned": False, "reason": "no_snapshot_entire_day", "window_id": "DAY_END",
                })
        if self.depth_unavail_open_ns is not None:
            cat = "depth_unavailable_planned" if self.depth_unavail_planned else "depth_unavailable_unplanned"
            self.ch_l2.close_gap(self.day_end_ns, "DAY_END", cat)
            if self.ch_l2.detail_intervals:
                self.ch_l2.detail_intervals[-1]["recovery_known"] = False
                self.ch_l2.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"

        for ch in (self.ch_bbo, self.ch_l2, self.ch_trade):
            if ch.unverified_open_ns is not None:
                ch.close_unverified(self.day_end_ns, "DAY_END")
                if ch.detail_intervals:
                    ch.detail_intervals[-1]["recovery_known"] = False
                    ch.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"
            if ch.gap_open_ns is not None:
                ch.close_gap(self.day_end_ns, "DAY_END", "dual_conn_gap")
                if ch.detail_intervals:
                    ch.detail_intervals[-1]["recovery_known"] = False
                    ch.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"

        # Mark seconds affected by BBO unavailable intervals so volatility NEVER crosses gaps
        bbo_all_unavail = list(self.ch_bbo.unavailable_intervals) + list(chrony_intervals) + list(spec_intervals)
        bbo_merged = clip_and_merge_intervals(bbo_all_unavail, self.day_start_ns, self.day_end_ns)
        for s_ns, e_ns in bbo_merged:
            k0 = max(0, (s_ns - self.day_start_ns) // NS)
            k1 = min(86_399, (e_ns - self.day_start_ns) // NS)
            for k in range(k0, k1 + 1):
                self.sec_gap_flag[k] = True

        # 1-second mid-price log-return volatility (strictly no gap crossing)
        n_ret = 0
        mean_r = 0.0
        m2_r = 0.0
        valid_secs = 0
        for k in range(86_400):
            mk = self.sec_mid[k]
            if not math.isnan(mk) and not self.sec_gap_flag[k]:
                valid_secs += 1
                if k > 0:
                    mp = self.sec_mid[k - 1]
                    if not math.isnan(mp) and not self.sec_gap_flag[k - 1] and mp > 0.0 and mk > 0.0:
                        r = math.log(mk / mp)
                        n_ret += 1
                        delta = r - mean_r
                        mean_r += delta / n_ret
                        m2_r += delta * (r - mean_r)
        vol_1s_std = math.sqrt(m2_r / (n_ret - 1)) if n_ret > 1 else None
        vol_1s_bps = round(vol_1s_std * 10000.0, 6) if vol_1s_std is not None else None

        # Per-channel summaries
        ch_summaries: dict[str, Any] = {}
        for ch in (self.ch_bbo, self.ch_l2, self.ch_trade):
            all_iv = list(ch.unavailable_intervals) + list(chrony_intervals) + list(spec_intervals)
            cov = compute_effective_coverage(all_iv, self.day_start_ns, self.day_end_ns)
            eff_s = cov["effective_valid_seconds_full"]
            ch_summaries[ch.role] = {
                "channel": ch.channel,
                "role": ch.role,
                "timestamp_semantics": TIMESTAMP_SEMANTICS.get((self.exchange, ch.channel), ""),
                "msg_count": ch.msg_count,
                "first_wall_ns": ch.first_wall_ns,
                "last_wall_ns": ch.last_wall_ns,
                "update_rate_hz": round(ch.msg_count / eff_s, 4) if eff_s > 0 else None,
                "invalid_ts_count": ch.invalid_ts_count,
                "interarrival": ch.interarrival_hist.summary(),
                "latency": ch.latency_hist.summary(),
                "coverage": cov,
                "detail_intervals": ch.detail_intervals,
            }

        # Strategy-channel union coverage:
        # Binance strategy dependency = BBO only; target exchanges = BBO + L2 + Trade
        if self.exchange == BINANCE:
            strat_unavail = list(self.ch_bbo.unavailable_intervals) + list(chrony_intervals) + list(spec_intervals)
        else:
            strat_unavail = (
                list(self.ch_bbo.unavailable_intervals)
                + list(self.ch_l2.unavailable_intervals)
                + list(self.ch_trade.unavailable_intervals)
                + list(chrony_intervals)
                + list(spec_intervals)
            )
        strat_cov = compute_effective_coverage(strat_unavail, self.day_start_ns, self.day_end_ns)

        # Free memory of seen_trades before returning
        self.seen_trades.clear()

        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "contract_multiplier": self.multiplier,
            "channels": ch_summaries,
            "strategy_coverage": strat_cov,
            "bbo_quality": {
                "invalid_px_qty": self.bbo_invalid_px_qty,
                "crossed_count": self.bbo_crossed_count,
                "seq_regressions": self.bbo_seq_regressions,
                "tw_spread_bps": round(self.tw_spread_bps_num / self.tw_spread_den_ns, 6) if self.tw_spread_den_ns > 0 else None,
                "tw_spread_valid_seconds": round(self.tw_spread_den_ns / NS, 4),
            },
            "l2_quality": {
                "snapshot_count": self.depth_snapshot_count,
                "delta_count": self.depth_delta_count,
                "initial_unanchored_deltas": self.depth_initial_unanchored_deltas,
                "chain_breaks": self.depth_chain_breaks,
                "missing_anchor": self.depth_missing_anchor,
                "invalid_px": self.depth_invalid_px,
                "invalid_qty": self.depth_invalid_qty,
                "crossed_count": self.depth_crossed_count,
                "non_decimal_size_count": self.depth_non_decimal_size_count,
                "tw_depth_valid_seconds": round(self.tw_depth_den_ns / NS, 4),
                "tw_bid_notional_top1_usdt": round(self.tw_bid1_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
                "tw_bid_notional_top5_usdt": round(self.tw_bid5_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
                "tw_bid_notional_top10_usdt": round(self.tw_bid10_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
                "tw_ask_notional_top1_usdt": round(self.tw_ask1_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
                "tw_ask_notional_top5_usdt": round(self.tw_ask5_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
                "tw_ask_notional_top10_usdt": round(self.tw_ask10_num / self.tw_depth_den_ns, 2) if self.tw_depth_den_ns > 0 else None,
            },
            "trade_quality": {
                "is_agg_trade": self.exchange == BINANCE,
                "valid_count": self.trade_valid_count,
                "buy_count": self.trade_buy_count,
                "sell_count": self.trade_sell_count,
                "notional_usdt": round(self.trade_notional_usdt, 2),
                "qty_total": round(self.trade_qty_total, 6),
                "external_count": self.trade_external_count,
                "external_notional_usdt": round(self.trade_external_notional_usdt, 2),
                "internal_count": self.trade_internal_count,
                "internal_notional_usdt": round(self.trade_internal_notional_usdt, 2),
                "bt_count": self.trade_bt_count,
                "rpi_count": self.trade_rpi_count,
                "invalid_count": self.trade_invalid_count,
                "dup_handover": self.trade_dup_handover,
                "dup_same_conn": self.trade_dup_same_conn,
                "dup_other_conn_late": self.trade_dup_other_conn_late,
                "dup_conflict": self.trade_dup_conflict,
            },
            "volatility_1s": {
                "valid_seconds": valid_secs,
                "valid_second_coverage": round(valid_secs / 86_400.0, 6),
                "valid_return_count": n_ret,
                "log_return_std": round(vol_1s_std, 10) if vol_1s_std is not None else None,
                "log_return_std_bps": vol_1s_bps,
            },
        }


# ---------------------------------------------------------------------------
# Exchange-day streaming auditor (all 96 partitions, all 6 symbols, all 3 channels)
# ---------------------------------------------------------------------------

def parse_binance_exchange_info(raw_payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for row in raw_payload.get("symbols") or ():
        sym = str(row.get("symbol") or "")
        base = norm_base_symbol(sym)
        if not base or row.get("quoteAsset") != "USDT" or row.get("contractType") != "PERPETUAL":
            continue
        tick = None
        step = None
        min_qty = None
        for flt in row.get("filters") or ():
            ft = flt.get("filterType")
            if ft == "PRICE_FILTER":
                tick = float(flt["tickSize"])
            elif ft == "LOT_SIZE":
                step = float(flt["stepSize"])
                min_qty = float(flt["minQty"])
        out[base] = {
            "native_symbol": sym,
            "price_tick": tick,
            "qty_step": step,
            "min_qty": min_qty,
            "contract_multiplier": 1.0,
            "status": row.get("status"),
        }
    return out


def load_chrony_day_summary(chrony_csv: Path | None, date_utc: str) -> dict[str, Any]:
    """Parse meta/chrony/chrony_YYYYMMDD.csv into clock bias summary & uncertified intervals."""
    import csv

    day_s, day_e = day_bounds_ns(date_utc)
    if chrony_csv is None or not Path(chrony_csv).is_file():
        return {
            "present": False,
            "samples": 0,
            "certified_count": 0,
            "uncertified_count": 0,
            "passed": False,
            "error_ms_p50": None,
            "error_ms_p95": None,
            "error_ms_p99": None,
            "error_ms_max": None,
            "uncertified_intervals": [],
        }
    errors_ms: list[float] = []
    offsets_ms: list[float] = []
    certified_n = 0
    uncertified_n = 0
    uncert_ivs: list[list[int]] = []
    with Path(chrony_csv).open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            cert_raw = row.get("certified_le_1ms")
            if cert_raw is None:
                cert_raw = row.get("certified_under_1ms", "")
            certified = str(cert_raw).strip().lower() == "true"
            err_s = row.get("estimated_error_ms") or row.get("root_bound_ms") or ""
            if err_s:
                try:
                    errors_ms.append(float(err_s))
                except ValueError:
                    pass
            off_s = row.get("system_time_ms") or row.get("last_offset_ms") or row.get("offset_ms") or ""
            if off_s:
                try:
                    offsets_ms.append(float(off_s))
                except ValueError:
                    pass
            if certified:
                certified_n += 1
            else:
                uncertified_n += 1
                ts_ns = int(row.get("wall_ns") or row.get("ts_utc_ns") or 0)
                if ts_ns > 0:
                    s_ns = max(day_s, ts_ns)
                    e_ns = min(day_e, ts_ns + 60 * NS)
                    if e_ns > s_ns:
                        uncert_ivs.append([s_ns, e_ns])

    def _pct(vals: list[float], q: float) -> float | None:
        if not vals:
            return None
        sv = sorted(vals)
        idx = min(len(sv) - 1, max(0, int(math.ceil(q * len(sv))) - 1))
        return round(sv[idx], 6)

    total = certified_n + uncertified_n
    return {
        "present": True,
        "samples": total,
        "certified_count": certified_n,
        "uncertified_count": uncertified_n,
        "passed": total > 0 and uncertified_n == 0,
        "error_ms_p50": _pct(errors_ms, 0.50),
        "error_ms_p95": _pct(errors_ms, 0.95),
        "error_ms_p99": _pct(errors_ms, 0.99),
        "error_ms_max": round(max(errors_ms), 6) if errors_ms else None,
        "offset_ms_p50": _pct(offsets_ms, 0.50),
        "offset_ms_max_abs": round(max(abs(x) for x in offsets_ms), 6) if offsets_ms else None,
        "uncertified_intervals": uncert_ivs,
    }


class ExchangeDayAuditor:
    """Streams an entire UTC day (96 partitions) of ONE exchange across ALL 6 symbols."""

    def __init__(
        self,
        exchange: str,
        date_utc: str,
        *,
        multipliers: dict[str, float] | None = None,
        contract_specs: dict[str, dict[str, Any]] | None = None,
        chrony_info: dict[str, Any] | None = None,
        spec_isolations: dict[str, list[tuple[int, int]]] | None = None,
    ) -> None:
        if exchange not in ALL_EXCHANGES:
            raise ValueError(f"unsupported exchange: {exchange!r}")
        self.exchange = exchange
        self.date_utc = date_utc
        self.day_start_ns, self.day_end_ns = day_bounds_ns(date_utc)
        self.multipliers = {s: float((multipliers or {}).get(s, 1.0)) for s in ALL_SYMBOLS}
        self.contract_specs = dict(contract_specs or {})
        self.chrony_info = dict(chrony_info or {})
        self.spec_isolations = dict(spec_isolations or {})

        self.symbols: dict[str, SymbolAuditState] = {
            s: SymbolAuditState(exchange, s, self.day_start_ns, self.day_end_ns, self.multipliers[s])
            for s in ALL_SYMBOLS
        }

        # Archive / file-level integrity
        self.partitions_scanned = 0
        self.total_compressed_bytes = 0
        self.total_lines = 0
        self.total_data_lines = 0
        self.total_data_escaped_lines = 0
        self.total_meta_lines = 0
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

        # Connection & META event tracking (per endpoint: binance_public/binance_market or default)
        self.meta_event_counts: Counter = Counter()
        self.standby_disconnects: Counter = Counter()  # (endpoint, conn_id) -> count
        self.standby_invalids: Counter = Counter()
        self.switches_total = 0
        self.switches_planned = 0
        self.switches_unplanned = 0
        self.local_loss_events = 0
        self.local_loss_dropped_frames = 0
        self.connection_events_log: list[dict[str, Any]] = []
        # Active dual-outage GAP_START per endpoint
        self._open_dual_gap: dict[str, tuple[int, str, str]] = {}  # endpoint -> (start_ns, reason, window_id)
        self.dual_gap_intervals: list[dict[str, Any]] = []

        # Monotonic clock per producer (endpoint_group, conn, epoch)
        self._prev_mono: dict[tuple[str, str, int], int] = {}

    def _endpoint_of_meta(self, obj: dict[str, Any]) -> str:
        ep = str(obj.get("endpoint") or "").strip()
        if ep:
            return ep
        return "public"

    def _affected_roles_for_endpoint(self, endpoint: str) -> tuple[str, ...]:
        if self.exchange == BINANCE:
            if "market" in endpoint:
                return ("trade",)
            if "public" in endpoint:
                return ("bbo", "l2")
        return ("bbo", "l2", "trade")

    def _handle_meta(
        self,
        wall_ns: int,
        boot_id: str,
        conn: str,
        epoch: int,
        obj: dict[str, Any],
        window_id: str,
    ) -> None:
        ev = str(obj.get("event") or "")
        self.meta_event_counts[ev] += 1
        ep = self._endpoint_of_meta(obj)
        roles = self._affected_roles_for_endpoint(ep)

        # Binance depth snapshot / bridged delta META events
        if self.exchange == BINANCE and ev in ("REST_SNAPSHOT", "REST_SNAPSHOT_ANCHOR", "DEPTH_BRIDGED_DELTA"):
            key_conn = str(obj.get("conn_id") or conn)
            key_epoch = int(obj["epoch"]) if obj.get("epoch") is not None else epoch
            conn_key = (boot_id, key_conn, key_epoch)
            if ev in ("REST_SNAPSHOT", "REST_SNAPSHOT_ANCHOR"):
                base = norm_base_symbol(obj.get("symbol"))
                if base:
                    snap = obj.get("snapshot") or obj.get("raw") or {}
                    if isinstance(snap, str):
                        snap = _loads_bytes(snap.encode("utf-8"))
                    exch_ms = snap.get("T") or snap.get("E")
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else wall_ns
                    self.symbols[base].on_depth(
                        wall_ns, exch_ns, conn_key, True, int(snap["lastUpdateId"]),
                        None, None, snap.get("bids") or [], snap.get("asks") or [], window_id,
                    )
                return
            # DEPTH_BRIDGED_DELTA
            raw_inner = obj.get("raw")
            if isinstance(raw_inner, str):
                raw_inner = _loads_bytes(raw_inner.encode("utf-8"))
            if isinstance(raw_inner, dict):
                data = raw_inner.get("data", raw_inner)
                if data.get("e") == "depthUpdate":
                    base = norm_base_symbol(data.get("s"))
                    if base:
                        exch_ms = data.get("T") or data.get("E")
                        exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                        self.symbols[base].on_depth(
                            wall_ns, exch_ns, conn_key, False, int(data["u"]),
                            int(data["pu"]) if data.get("pu") is not None else None,
                            int(data["U"]) if data.get("U") is not None else None,
                            data.get("b"), data.get("a"), window_id,
                        )
            return

        if ev == "STANDBY_DISCONNECT":
            c_id = str(obj.get("conn") or obj.get("conn_id") or conn)
            self.standby_disconnects[(ep, c_id)] += 1
            self.connection_events_log.append({
                "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "single_conn_disconnect", "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False,
                "planned": bool(obj.get("planned") or obj.get("reason") == "planned_rotation"),
                "conn_id": c_id, "from_conn": c_id, "to_conn": "",
                "reason": str(obj.get("reason") or "standby_disconnect"), "window_id": window_id,
            })
            return

        if ev == "STANDBY_INVALID":
            c_id = str(obj.get("conn") or obj.get("conn_id") or conn)
            self.standby_invalids[(ep, c_id)] += 1
            self.connection_events_log.append({
                "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "single_conn_invalid", "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False, "planned": False,
                "conn_id": c_id, "from_conn": c_id, "to_conn": "",
                "reason": str(obj.get("reason") or "standby_invalid"), "window_id": window_id,
            })
            return

        if ev == "SWITCH":
            planned = bool(obj.get("planned") is True or obj.get("reason") == "planned_rotation")
            from_c = str(obj.get("from") or "")
            to_c = str(obj.get("to") or "")
            reason = str(obj.get("reason") or "switch")
            self.switches_total += 1
            if planned:
                self.switches_planned += 1
            else:
                self.switches_unplanned += 1
            cat = "planned_rotation_switch" if planned else "unplanned_switch"
            self.connection_events_log.append({
                "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": cat, "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False, "planned": planned,
                "conn_id": from_c or conn, "from_conn": from_c, "to_conn": to_c,
                "reason": reason, "window_id": window_id,
            })
            for sym_st in self.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st._advance_bbo_tw(wall_ns, mark_gap=True)
                    sym_st.ch_bbo.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
                if "trade" in roles:
                    sym_st.ch_trade.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
                if "l2" in roles:
                    # Only mark unverified if depth is not already in explicit depth_unavailable
                    sym_st._advance_depth_tw(wall_ns, invalidate=False)
                    sym_st.ch_l2.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
            return

        if ev == "GAP_START":
            reason = str(obj.get("reason") or "dual_outage")
            if ep not in self._open_dual_gap:
                self._open_dual_gap[ep] = (wall_ns, reason, window_id)
            for sym_st in self.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st._advance_bbo_tw(wall_ns, mark_gap=True)
                    sym_st.ch_bbo.open_gap(wall_ns, f"gap_start:{reason}", False)
                if "l2" in roles:
                    sym_st.mark_depth_unavailable(wall_ns, f"gap_start:{reason}", False, window_id)
                if "trade" in roles:
                    sym_st.ch_trade.open_gap(wall_ns, f"gap_start:{reason}", False)
            return

        if ev == "GAP_END":
            open_g = self._open_dual_gap.pop(ep, None)
            if open_g is not None:
                gs_ns, g_reason, g_win = open_g
                self.dual_gap_intervals.append({
                    "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                    "category": "dual_conn_gap", "start_wall_ns": gs_ns, "end_wall_ns": max(gs_ns, wall_ns),
                    "duration_ms": round(max(0, wall_ns - gs_ns) / MS, 4),
                    "recovery_known": True, "planned": False,
                    "conn_id": conn, "from_conn": "", "to_conn": str(obj.get("to") or conn),
                    "reason": g_reason, "window_id": g_win,
                })
            for sym_st in self.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st.ch_bbo.close_gap(wall_ns, window_id, "dual_conn_gap")
                    sym_st.ch_bbo.open_unverified(wall_ns, "post_gap_end_awaiting_frame", False, window_id)
                if "trade" in roles:
                    sym_st.ch_trade.close_gap(wall_ns, window_id, "dual_conn_gap")
                    sym_st.ch_trade.open_unverified(wall_ns, "post_gap_end_awaiting_frame", False, window_id)
                # Note: L2 depth remains unavailable until an actual valid on-disk snapshot arrives!
            return

        if ev == "LOCAL_LOSS":
            dropped = int(obj.get("dropped") or obj.get("count") or 0)
            self.local_loss_events += 1
            self.local_loss_dropped_frames += dropped
            reason = str(obj.get("reason") or "local_loss")
            self.connection_events_log.append({
                "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "local_loss", "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False, "planned": False,
                "conn_id": conn, "from_conn": "", "to_conn": "",
                "reason": f"{reason}:dropped={dropped}", "window_id": window_id,
            })
            for sym_st in self.symbols.values():
                sym_st._advance_bbo_tw(wall_ns, mark_gap=True)
                sym_st.ch_bbo.open_unverified(wall_ns, f"local_loss:{reason}", False, window_id)
                sym_st.mark_depth_unavailable(wall_ns, f"local_loss:{reason}", False, window_id)
                sym_st.ch_trade.open_unverified(wall_ns, f"local_loss:{reason}", False, window_id)
            return

        if ev in ("DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            planned = bool(obj.get("planned") is True and obj.get("reason") == "planned_rotation")
            reason = str(obj.get("reason") or ev.lower())
            base = norm_base_symbol(obj.get("symbol"))
            targets = [self.symbols[base]] if base else list(self.symbols.values())
            for sym_st in targets:
                sym_st.mark_depth_unavailable(wall_ns, reason, planned, window_id)
            return

    def _dispatch_data(
        self,
        wall_ns: int,
        boot_id: str,
        conn: str,
        epoch: int,
        obj: dict[str, Any],
        window_id: str,
    ) -> None:
        ex = self.exchange

        if ex == BINANCE:
            data = obj.get("data")
            if data is None:
                data = obj
                stream = None
            else:
                stream = obj.get("stream")
                if not isinstance(data, dict):
                    return
            ev_t = data.get("e")
            if ev_t == "bookTicker" or (stream and "@bookTicker" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                exch_ms = data.get("E") or data.get("T")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                u_raw = data.get("u")
                self.symbols[base].on_bbo(
                    wall_ns, exch_ns,
                    float(data["b"]), float(data["B"]), float(data["a"]), float(data["A"]),
                    window_id, seq=int(u_raw) if u_raw is not None else None,
                )
            elif ev_t == "depthUpdate" or (stream and "@depth" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                sym_st = self.symbols[base]
                u_val = int(data["u"])
                # Binance rule: drop stale buffered deltas with u < snapshot lastUpdateId
                if sym_st.depth_anchored and sym_st.depth_awaiting_delta and sym_st.depth_seq is not None and u_val < sym_st.depth_seq:
                    return
                exch_ms = data.get("T") or data.get("E")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                pu_raw = data.get("pu")
                fu_raw = data.get("U")
                sym_st.on_depth(
                    wall_ns, exch_ns, (boot_id, conn, epoch), False, u_val,
                    int(pu_raw) if pu_raw is not None else None,
                    int(fu_raw) if fu_raw is not None else None,
                    data.get("b"), data.get("a"), window_id,
                )
            elif ev_t == "aggTrade" or (stream and "@aggTrade" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                exch_ms = data.get("T") or data.get("E")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                raw_s = str(s_raw or base)
                self.symbols[base].on_trade(
                    wall_ns, exch_ns, (boot_id, conn, epoch), f"{raw_s}:{data['a']}",
                    float(data["p"]), float(data["q"]),
                    is_buy=not bool(data.get("m", False)),
                    is_internal=False, is_bt=False, is_rpi=False, window_id=window_id,
                )
            return

        conn_key = (boot_id, conn, epoch)

        if ex == GATE:
            ch = obj.get("channel")
            if obj.get("event") != "update":
                return
            res = obj.get("result")
            if ch == "futures.book_ticker" and isinstance(res, dict):
                base = norm_base_symbol(res.get("s"))
                if not base:
                    return
                exch_ms = res.get("t") or obj.get("time_ms")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                self.symbols[base].on_bbo(
                    wall_ns, exch_ns,
                    float(res["b"]), float(res["B"]), float(res["a"]), float(res["A"]),
                    window_id,
                )
            elif ch == "futures.obu" and isinstance(res, dict):
                s_raw = str(res.get("s") or "")
                base = norm_base_symbol(s_raw)
                if not base:
                    return
                exch_ms = res.get("t") or obj.get("time_ms")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                is_snap = bool(res.get("full", False))
                self.symbols[base].on_depth(
                    wall_ns, exch_ns, conn_key, is_snap,
                    int(res["u"]) if res.get("u") is not None else None,
                    None if is_snap else (int(res["U"]) if res.get("U") is not None else None),
                    None, res.get("b"), res.get("a"), window_id,
                    check_gate_str_sizes=True,
                )
            elif ch == "futures.trades":
                trades = res if isinstance(res, list) else ([res] if isinstance(res, dict) else ())
                outer_ms = obj.get("time_ms")
                for tr in trades:
                    if not isinstance(tr, dict):
                        continue
                    contract = tr.get("contract")
                    base = norm_base_symbol(contract)
                    if not base:
                        continue
                    exch_ms = tr.get("create_time_ms") or outer_ms
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    sz = float(tr["size"])
                    self.symbols[base].on_trade(
                        wall_ns, exch_ns, conn_key, f"{contract}:{tr['id']}",
                        float(tr["price"]), abs(sz),
                        is_buy=(sz >= 0.0),
                        is_internal=bool(tr.get("is_internal", False)),
                        is_bt=False, is_rpi=False, window_id=window_id,
                    )
            return

        if ex == BYBIT:
            topic = obj.get("topic")
            if not topic:
                return
            if topic.startswith("orderbook.1."):
                data = obj.get("data")
                if not isinstance(data, dict):
                    return
                base = norm_base_symbol(data.get("s") or topic.split(".")[-1])
                if not base:
                    return
                sym_st = self.symbols[base]
                is_snap = obj.get("type") == "snapshot" or data.get("u") == 1
                if is_snap:
                    sym_st.bbo_bids.clear()
                    sym_st.bbo_asks.clear()
                for lv in data.get("b") or ():
                    px, qty = float(lv[0]), float(lv[1])
                    if qty == 0.0:
                        sym_st.bbo_bids.pop(px, None)
                    else:
                        sym_st.bbo_bids[px] = qty
                for lv in data.get("a") or ():
                    px, qty = float(lv[0]), float(lv[1])
                    if qty == 0.0:
                        sym_st.bbo_asks.pop(px, None)
                    else:
                        sym_st.bbo_asks[px] = qty
                if sym_st.bbo_bids and sym_st.bbo_asks:
                    bb_px = max(sym_st.bbo_bids)
                    ba_px = min(sym_st.bbo_asks)
                    exch_ms = obj.get("cts") or obj.get("ts")
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    sym_st.on_bbo(
                        wall_ns, exch_ns, bb_px, sym_st.bbo_bids[bb_px], ba_px, sym_st.bbo_asks[ba_px],
                        window_id, seq=int(data["u"]) if data.get("u") is not None else None,
                    )
            elif topic.startswith("orderbook.50."):
                data = obj.get("data")
                if not isinstance(data, dict):
                    return
                base = norm_base_symbol(data.get("s") or topic.split(".")[-1])
                if not base:
                    return
                exch_ms = obj.get("cts") or obj.get("ts")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                seq = int(data["u"]) if data.get("u") is not None else None
                is_snap = (obj.get("type") == "snapshot") or (seq == 1)
                self.symbols[base].on_depth(
                    wall_ns, exch_ns, conn_key, is_snap, seq, None, None,
                    data.get("b"), data.get("a"), window_id,
                )
            elif topic.startswith("publicTrade."):
                trades = obj.get("data")
                if not isinstance(trades, list):
                    return
                outer_ms = obj.get("ts")
                fallback_sym = topic.split(".")[-1]
                for tr in trades:
                    if not isinstance(tr, dict):
                        continue
                    raw_s = str(tr.get("s") or fallback_sym)
                    base = norm_base_symbol(raw_s)
                    if not base:
                        continue
                    exch_ms = tr.get("T") or outer_ms
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    self.symbols[base].on_trade(
                        wall_ns, exch_ns, conn_key, f"{raw_s}:{tr['i']}",
                        float(tr["p"]), float(tr["v"]),
                        is_buy=(str(tr.get("S") or "").lower() == "buy"),
                        is_internal=False,
                        is_bt=bool(tr.get("BT", False)),
                        is_rpi=bool(tr.get("RPI", False)),
                        window_id=window_id,
                    )
            return

        if ex == BITGET:
            arg = obj.get("arg")
            data_list = obj.get("data")
            if not isinstance(arg, dict) or not isinstance(data_list, list):
                return
            ch = str(arg.get("topic") or arg.get("channel") or "")
            inst = str(arg.get("symbol") or arg.get("instId") or "")
            base = norm_base_symbol(inst)
            if not base:
                return
            action = str(obj.get("action") or "")
            outer_ms = obj.get("ts")
            sym_st = self.symbols[base]

            if ch == "books1":
                for item in data_list:
                    if not isinstance(item, dict):
                        continue
                    if action == "snapshot" or not action:
                        sym_st.bbo_bids.clear()
                        sym_st.bbo_asks.clear()
                    for lv in (item.get("b") or item.get("bids") or ()):
                        px, qty = float(lv[0]), float(lv[1])
                        if qty == 0.0:
                            sym_st.bbo_bids.pop(px, None)
                        else:
                            sym_st.bbo_bids[px] = qty
                    for lv in (item.get("a") or item.get("asks") or ()):
                        px, qty = float(lv[0]), float(lv[1])
                        if qty == 0.0:
                            sym_st.bbo_asks.pop(px, None)
                        else:
                            sym_st.bbo_asks[px] = qty
                    if sym_st.bbo_bids and sym_st.bbo_asks:
                        bb_px = max(sym_st.bbo_bids)
                        ba_px = min(sym_st.bbo_asks)
                        exch_ms = item.get("ts") or outer_ms
                        exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                        sym_st.on_bbo(
                            wall_ns, exch_ns, bb_px, sym_st.bbo_bids[bb_px], ba_px, sym_st.bbo_asks[ba_px],
                            window_id,
                        )
            elif ch == "books50":
                is_snap = action == "snapshot"
                for item in data_list:
                    if not isinstance(item, dict):
                        continue
                    exch_ms = item.get("ts") or outer_ms
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    raw_b = item["b"] if "b" in item else item.get("bids")
                    raw_a = item["a"] if "a" in item else item.get("asks")
                    sym_st.on_depth(
                        wall_ns, exch_ns, conn_key, is_snap,
                        int(item["seq"]) if item.get("seq") is not None else None,
                        None if is_snap else (int(item["pseq"]) if item.get("pseq") is not None else None),
                        None, raw_b, raw_a, window_id,
                    )
            elif ch == "publicTrade":
                for tr in data_list:
                    if not isinstance(tr, dict):
                        continue
                    tid = str(tr.get("i") or tr.get("tradeId") or "")
                    if not tid:
                        continue
                    exch_ms = tr.get("T") or tr.get("ts") or outer_ms
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    px = tr["p"] if "p" in tr else (tr["P"] if "P" in tr else tr["px"])
                    qty = tr["v"] if "v" in tr else tr["sz"]
                    is_rpi_raw = tr.get("isRPI")
                    is_rpi = is_rpi_raw is True or str(is_rpi_raw).strip().lower() in ("yes", "true", "1")
                    sym_st.on_trade(
                        wall_ns, exch_ns, conn_key, f"{inst}:{tid}",
                        float(px), float(qty),
                        is_buy=(str(tr.get("S") or tr.get("side") or "").lower() == "buy"),
                        is_internal=False, is_bt=False, is_rpi=is_rpi, window_id=window_id,
                    )

    def scan_partition(self, data_path: Path, manifest: dict[str, Any], window_id: str) -> dict[str, Any]:
        """Stream one `.tsv.zst` partition from line 1 to EOF with SHA-256 verification."""
        t0 = time.time()
        data_path = Path(data_path)
        boot_id = str(manifest.get("boot_id") or "")
        if boot_id and boot_id not in self.boot_ids_seen:
            self.boot_ids_seen.append(boot_id)
        p_start_ns = int(manifest.get("planned_start_wall_ns") or self.day_start_ns)
        p_end_ns = int(manifest.get("planned_end_wall_ns") or self.day_end_ns)

        # Verify file size and SHA-256 while streaming through a hashing reader wrapper
        hasher = hashlib.sha256()
        byte_count = 0

        class _HashReader:
            __slots__ = ("_fh",)

            def __init__(self, fh):
                self._fh = fh

            def read(self, size=-1):
                nonlocal byte_count
                chunk = self._fh.read(size)
                if chunk:
                    hasher.update(chunk)
                    byte_count += len(chunk)
                return chunk

            def readinto(self, b):
                nonlocal byte_count
                n = self._fh.readinto(b)
                if n:
                    view = memoryview(b)[:n]
                    hasher.update(view)
                    byte_count += n
                return n

        p_data = 0
        p_data_escaped = 0
        p_meta = 0
        p_first_seq: int | None = None
        p_last_seq: int | None = None
        p_first_wall: int | None = None
        p_last_wall: int | None = None
        p_non_mono = 0
        p_dup_seq = 0
        p_outside_ts = 0
        p_malformed = 0

        conn_map = {b"A": "A", b"B": "B", b"a": "a", b"b": "b"}
        loads_b = _loads_bytes
        dispatch_data = self._dispatch_data
        handle_meta = self._handle_meta
        prev_mono_map = self._prev_mono
        is_binance = self.exchange == BINANCE

        try:
            with data_path.open("rb") as raw_fh:
                hreader = _HashReader(raw_fh)
                dctx = zstd.ZstdDecompressor()
                with dctx.stream_reader(hreader, read_size=1 << 20) as zreader:
                    buf_reader = io.BufferedReader(zreader, buffer_size=1 << 20)
                    for raw_line in buf_reader:
                        line = raw_line.rstrip(b"\r\n")
                        if not line:
                            continue
                        parts = line.split(b"\t", 6)
                        if len(parts) != 7:
                            p_malformed += 1
                            continue
                        wall_ns = int(parts[0])
                        mono_ns = int(parts[1])
                        cb = parts[2]
                        conn = conn_map.get(cb)
                        if conn is None:
                            conn = cb.decode("ascii")
                            conn_map[cb] = conn
                        epoch = int(parts[3])
                        rx_seq = int(parts[4])
                        kind_b = parts[5]
                        payload_b = parts[6]

                        if p_first_wall is None:
                            p_first_wall = wall_ns
                        p_last_wall = wall_ns
                        if not (p_start_ns <= wall_ns < p_end_ns):
                            p_outside_ts += 1

                        if p_first_seq is None:
                            p_first_seq = rx_seq
                            if self.first_rx_seq is None:
                                self.first_rx_seq = rx_seq
                            # Cross-window continuity check (same boot_id)
                            if (
                                self.prev_rx_seq is not None
                                and self.prev_boot_id == boot_id
                                and rx_seq != self.prev_rx_seq + 1
                            ):
                                self.cross_window_seq_gaps.append({
                                    "window_id": window_id,
                                    "prev_last_rx_seq": self.prev_rx_seq,
                                    "curr_first_rx_seq": rx_seq,
                                    "delta": rx_seq - self.prev_rx_seq - 1,
                                })
                        else:
                            if rx_seq == p_last_seq:
                                p_dup_seq += 1
                            elif rx_seq < p_last_seq:
                                p_non_mono += 1
                        p_last_seq = rx_seq

                        if kind_b == b"DATA":
                            p_data += 1
                            obj = loads_b(payload_b)
                            prod_ep = "market" if (is_binance and payload_b.find(b"aggTrade", 0, 80) != -1) else "public"
                            pk = (prod_ep, conn, epoch)
                            pm = prev_mono_map.get(pk)
                            if pm is not None and mono_ns < pm:
                                self.mono_regressions += 1
                            prev_mono_map[pk] = mono_ns
                            if isinstance(obj, dict):
                                dispatch_data(wall_ns, boot_id, conn, epoch, obj, window_id)
                        elif kind_b == b"DATA_ESCAPED":
                            p_data_escaped += 1
                            obj = loads_b(payload_b)
                            if isinstance(obj, str):
                                obj = loads_b(obj.encode("utf-8"))
                            if isinstance(obj, dict):
                                dispatch_data(wall_ns, boot_id, conn, epoch, obj, window_id)
                        elif kind_b == b"META":
                            p_meta += 1
                            obj = loads_b(payload_b)
                            if isinstance(obj, dict):
                                handle_meta(wall_ns, boot_id, conn, epoch, obj, window_id)
                        else:
                            p_malformed += 1
                    # Drain any trailing bytes through hreader so full compressed file is hashed
                    while hreader.read(1 << 20):
                        pass
        except Exception as exc:
            self.decompress_failures.append(f"{window_id}: {type(exc).__name__}: {exc}")

        actual_sha = hasher.hexdigest()
        exp_sha = str(manifest.get("sha256") or "")
        sha_ok = bool(exp_sha and actual_sha == exp_sha)
        if not sha_ok:
            self.sha256_failures.append(f"{window_id}: actual={actual_sha} != manifest={exp_sha}")

        exp_bytes = manifest.get("bytes")
        exp_data = manifest.get("data_records")
        exp_meta = manifest.get("meta_records")
        exp_first = manifest.get("first_rx_seq")
        exp_last = manifest.get("last_rx_seq")

        mismatches: list[str] = []
        if exp_bytes is not None and int(exp_bytes) != byte_count:
            mismatches.append(f"bytes:{byte_count}!={exp_bytes}")
        if exp_data is not None and int(exp_data) != (p_data + p_data_escaped):
            mismatches.append(f"data:{p_data + p_data_escaped}!={exp_data}")
        if exp_meta is not None and int(exp_meta) != p_meta:
            mismatches.append(f"meta:{p_meta}!={exp_meta}")
        if exp_first is not None and p_first_seq is not None and int(exp_first) != p_first_seq:
            mismatches.append(f"first_rx_seq:{p_first_seq}!={exp_first}")
        if exp_last is not None and p_last_seq is not None and int(exp_last) != p_last_seq:
            mismatches.append(f"last_rx_seq:{p_last_seq}!={exp_last}")
        if mismatches:
            self.manifest_mismatches.append({"window_id": window_id, "mismatches": mismatches})

        self.partitions_scanned += 1
        self.total_compressed_bytes += byte_count
        self.total_data_lines += p_data
        self.total_data_escaped_lines += p_data_escaped
        self.total_meta_lines += p_meta
        self.total_lines += p_data + p_data_escaped + p_meta
        self.rx_seq_non_monotonic += p_non_mono
        self.rx_seq_duplicates += p_dup_seq
        self.outside_window_timestamps += p_outside_ts
        if p_last_seq is not None:
            self.prev_rx_seq = p_last_seq
            self.last_rx_seq = p_last_seq
            self.prev_boot_id = boot_id

        summary = {
            "window_id": window_id,
            "sha256_ok": sha_ok,
            "bytes": byte_count,
            "data_lines": p_data,
            "data_escaped_lines": p_data_escaped,
            "meta_lines": p_meta,
            "first_rx_seq": p_first_seq,
            "last_rx_seq": p_last_seq,
            "first_wall_ns": p_first_wall,
            "last_wall_ns": p_last_wall,
            "head_gap_ms": round((p_first_wall - p_start_ns) / MS, 3) if p_first_wall is not None else None,
            "tail_gap_ms": round((p_end_ns - p_last_wall) / MS, 3) if p_last_wall is not None else None,
            "non_mono_seq": p_non_mono,
            "dup_seq": p_dup_seq,
            "outside_ts": p_outside_ts,
            "malformed_lines": p_malformed,
            "manifest_mismatches": mismatches,
            "scan_s": round(time.time() - t0, 2),
        }
        self.partition_summaries.append(summary)
        return summary

    def finalize(self) -> dict[str, Any]:
        # Close any open dual-connection gaps at UTC day end
        for ep, (gs_ns, g_reason, g_win) in list(self._open_dual_gap.items()):
            self.dual_gap_intervals.append({
                "exchange": self.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "dual_conn_gap", "start_wall_ns": gs_ns, "end_wall_ns": self.day_end_ns,
                "duration_ms": round(max(0, self.day_end_ns - gs_ns) / MS, 4),
                "recovery_known": False, "planned": False,
                "conn_id": "", "from_conn": "", "to_conn": "",
                "reason": f"{g_reason}|unclosed_at_day_end", "window_id": g_win,
            })
        self._open_dual_gap.clear()

        chrony_ivs = [
            (int(iv[0]), int(iv[1]))
            for iv in (self.chrony_info.get("uncertified_intervals") or ())
        ]

        sym_reports: dict[str, Any] = {}
        for s in ALL_SYMBOLS:
            sp_ivs = self.spec_isolations.get(s) or []
            sym_reports[s] = self.symbols[s].finalize_day(chrony_ivs, sp_ivs)

        return {
            "schema": "tokyo_l2_independent_raw_audit_v1",
            "json_backend": JSON_BACKEND,
            "exchange": self.exchange,
            "date_utc": self.date_utc,
            "day_start_ns": self.day_start_ns,
            "day_end_ns": self.day_end_ns,
            "archive_integrity": {
                "partitions_scanned": self.partitions_scanned,
                "expected_partitions": 96,
                "complete_96_windows": self.partitions_scanned == 96,
                "total_compressed_bytes": self.total_compressed_bytes,
                "total_compressed_gib": round(self.total_compressed_bytes / (2 ** 30), 4),
                "total_lines": self.total_lines,
                "total_data_lines": self.total_data_lines,
                "total_data_escaped_lines": self.total_data_escaped_lines,
                "total_meta_lines": self.total_meta_lines,
                "first_rx_seq": self.first_rx_seq,
                "last_rx_seq": self.last_rx_seq,
                "boot_ids": self.boot_ids_seen,
                "rx_seq_non_monotonic": self.rx_seq_non_monotonic,
                "rx_seq_duplicates": self.rx_seq_duplicates,
                "cross_window_seq_gaps": self.cross_window_seq_gaps,
                "mono_regressions": self.mono_regressions,
                "outside_window_timestamps": self.outside_window_timestamps,
                "sha256_failures": self.sha256_failures,
                "decompress_failures": self.decompress_failures,
                "manifest_mismatches": self.manifest_mismatches,
            },
            "connection_summary": {
                "meta_event_counts": dict(sorted(self.meta_event_counts.items())),
                "standby_disconnects": {f"{ep}:{c}": n for (ep, c), n in sorted(self.standby_disconnects.items())},
                "standby_invalids": {f"{ep}:{c}": n for (ep, c), n in sorted(self.standby_invalids.items())},
                "switches_total": self.switches_total,
                "switches_planned": self.switches_planned,
                "switches_unplanned": self.switches_unplanned,
                "local_loss_events": self.local_loss_events,
                "local_loss_dropped_frames": self.local_loss_dropped_frames,
                "dual_gap_count": len(self.dual_gap_intervals),
                "dual_gap_intervals": self.dual_gap_intervals,
                "connection_events": self.connection_events_log,
            },
            "chrony": self.chrony_info,
            "contract_specs": self.contract_specs,
            "symbols": sym_reports,
            "partition_summaries": self.partition_summaries,
            "peak_rss_mb": peak_rss_mb(),
        }
