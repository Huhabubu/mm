#!/usr/bin/env python3
"""Read-only single-pass Kaggle diagnostic task for Section 6.2 Cross-Exchange Admission (Phase 1).

Covers Gate (`gate_futures`) and Bitget (`bitget_v3`) BTC perpetual markets over
2026-11-23..2026-11-29 UTC ONLY (strictly blocking >= 2026-11-30 holdout data).

For each `(exchange, date_utc)`, streams each of the 96 `.tsv.zst` partitions ONCE
(zero duplicate raw downloads, immediate file deletion after scanning) and computes:
  1. Gate BTC backlog episodes (3.1): event/local time bounds, latency decomposition
     (total / exch_internal / net_recv), trade count & notional USDT, integer trade ID
     gap linkage, and drain/backfill/recovery traces.
  2. Independent zero-order-submission GLFT trade-intensity contamination diagnostic
     (3.2 for Gate, 4.2 for Bitget): exact `core_glft_engine.py` + `glft_calibration.py`
     `physical_1tick_poisson` 100ms sampling & 600s/5s rolling calibration comparing:
       - A_existing_engine      (actual local receipt time + prior-tick local L2 mid)
       - B_expost_event_time_ref (ex-post event-time reference, diagnostic ONLY)
       - C1_drop_250ms / C1_drop_500ms / C1_drop_1000ms (strictly causal late-trade filters)
       - C2_causal_rebucket     (strictly causal in-window re-bucketing vs stored past local mid)
  3. Bitget BTC network/RPI/wire-semantics audit (4.1, 4.2, VI(a)(b)):
       - `isRPI` 4-state verification (`absent`, `explicit_false`, `explicit_true`, `invalid_value`)
       - Multi-channel (`books1`, `books50`, `publicTrade`) latency burst episodes,
         post-reconnect trade backfill, META switch/gap timelines & channel recovery order
       - `books1` zero-qty audit & `books50` snapshot-vs-diff HBT row explosion quantification
  4. BBO vs Reconstructed L2 `>=1s` sustained divergence forensics (Section 5, zero truncation):
       - Replicates `CrossChannelConsistencyCheck` cadence-compensated 250ms bracket for BTC
       - Captures onset/peak/recovery BBO & L2 prices, exchange vs local clocks, update cadence,
         recovery mover, and root-cause classification.

Strict boundaries:
  - Read-only raw Drive `[qa]` ONLY. Zero cache writes, zero strategy orders/PnL backtests.
  - Hard-blocks dates outside 2026-11-23..2026-11-29 UTC.
  - Never modifies frozen converters, adapters, GLFT engine, or eligibility gates.
"""
from __future__ import annotations

import argparse
from collections import Counter, deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import io
import json
import math
import multiprocessing
import os
from pathlib import Path
import resource
import shutil
import sys
import time
import traceback
from typing import Any

import numpy as np

WORK = Path("/kaggle/working")
REMOTE = "qa:"
CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
DEFAULT_COLLECTOR_CONFIG = CODE / "collector" / "specs" / "config.trial_15m.json"
DIAG_SCRATCH = Path("/tmp/tokyo_l2_cross_ex_6_2_diag")

ALLOWED_DATES = frozenset({
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
})
ALLOWED_EXCHANGES = frozenset({"gate_futures", "bitget_v3"})

MS_NS = 1_000_000
NS = 1_000_000_000
STEP_NS = 100_000_000       # 100 ms (matches glft_calibration.STEP_NS)
TRAIN_STEPS = 6000          # 600 s  (matches glft_calibration.TRAIN)
UPDATE_EVERY_STEPS = 50     # 5 s    (matches glft_calibration.UPDATE_EVERY_STEPS)
STEPS_PER_DAY = 864_000     # 86400s / 0.1s
CAL_TICKS_PER_DAY = (STEPS_PER_DAY - TRAIN_STEPS) // UPDATE_EVERY_STEPS + 1  # 17,161
TICK_SIZE = 0.1
CADENCE_BRACKET_NS = 250 * MS_NS
SUSTAINED_DIV_MS = 1000.0
EPISODE_MERGE_NS = 15 * NS

BTC_CONTRACT_SPECS: dict[str, dict[str, Any]] = {
    "gate_futures": {
        "exchange": "gate_futures",
        "native_symbol": "BTC_USDT",
        "base_symbol": "BTC",
        "tick_size": 0.1,
        "legal_quote_tick": 0.1,
        "quote_tick_mult": 1,
        "lot_size": 1.0,
        "min_order_size": 1.0,
        "contract_value": 0.0001,
        "api_maker_fee_rate": -0.0001,
        "api_taker_fee_rate": 0.00075,
    },
    "bitget_v3": {
        "exchange": "bitget_v3",
        "native_symbol": "BTCUSDT",
        "base_symbol": "BTC",
        "tick_size": 0.1,
        "legal_quote_tick": 0.1,
        "quote_tick_mult": 1,
        "lot_size": 0.0001,
        "min_order_size": 0.0001,
        "contract_value": 1.0,
        "api_maker_fee_rate": 0.0002,
        "api_taker_fee_rate": 0.0006,
    },
}


def _ensure_sys_path() -> None:
    for p in (
        CODE / "repo" / "scripts",
        CODE / "collector" / "python",
        Path(__file__).resolve().parents[2] / "scripts",
        Path(__file__).resolve().parents[2] / "kaggle" / "tasks",
    ):
        s = str(p)
        if p.exists() and s not in sys.path:
            sys.path.insert(0, s)


def _peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def _ns_to_utc(ns: int | None) -> str | None:
    if ns is None:
        return None
    sec, rem = divmod(int(ns), NS)
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{rem:09d}Z"


def _ms_to_utc(ms: int | None) -> str | None:
    if ms is None:
        return None
    return _ns_to_utc(int(ms) * MS_NS)


def _classify_rpi_4state(tr: dict[str, Any]) -> tuple[bool, str]:
    if "isRPI" not in tr:
        return False, "absent"
    v = tr["isRPI"]
    if v is None:
        return False, "absent"
    if isinstance(v, bool):
        return v, ("explicit_true" if v else "explicit_false")
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        if v == 1:
            return True, "explicit_true"
        if v == 0:
            return False, "explicit_false"
        return False, "invalid_value"
    s = str(v).strip().lower()
    if s in ("true", "yes", "1"):
        return True, "explicit_true"
    if s in ("false", "no", "0"):
        return False, "explicit_false"
    return False, "invalid_value"


class StreamingHist:
    """Compact piecewise-linear streaming quantile tracker (ms or ticks)."""

    EDGES = (
        -10000.0, -1000.0, -100.0, -10.0, -1.0, 0.0,
        0.5, 1.0, 2.0, 3.0, 5.0, 8.0, 10.0, 15.0, 20.0, 30.0, 50.0, 75.0, 100.0,
        150.0, 200.0, 250.0, 300.0, 500.0, 750.0, 1000.0,
        1500.0, 2000.0, 3000.0, 5000.0, 7500.0, 10000.0,
        15000.0, 20000.0, 30000.0, 45000.0, 60000.0, 90000.0, 120000.0, 300000.0,
    )

    def __init__(self) -> None:
        self.count = 0
        self.total = 0.0
        self.min_v = math.inf
        self.max_v = -math.inf
        self.ge_250 = 0
        self.ge_500 = 0
        self.ge_1000 = 0
        self.ge_5000 = 0
        self.ge_10000 = 0
        self.ge_30000 = 0
        self.bins = [0] * (len(self.EDGES) + 1)

    def add(self, v: float) -> None:
        self.count += 1
        self.total += v
        if v < self.min_v:
            self.min_v = v
        if v > self.max_v:
            self.max_v = v
        if v >= 250.0:
            self.ge_250 += 1
            if v >= 500.0:
                self.ge_500 += 1
                if v >= 1000.0:
                    self.ge_1000 += 1
                    if v >= 5000.0:
                        self.ge_5000 += 1
                        if v >= 10000.0:
                            self.ge_10000 += 1
                            if v >= 30000.0:
                                self.ge_30000 += 1
        lo = 0
        hi = len(self.EDGES)
        edges = self.EDGES
        while lo < hi:
            mid = (lo + hi) >> 1
            if v < edges[mid]:
                hi = mid
            else:
                lo = mid + 1
        self.bins[lo] += 1

    def quantile(self, q: float) -> float | None:
        if self.count == 0:
            return None
        target = q * self.count
        cum = 0
        edges = self.EDGES
        for idx, c in enumerate(self.bins):
            if c == 0:
                continue
            if cum + c >= target:
                frac = (target - cum) / c
                if idx == 0:
                    lo = self.min_v
                    hi = min(edges[0], self.max_v)
                elif idx == len(edges):
                    lo = max(edges[-1], self.min_v)
                    hi = self.max_v
                else:
                    lo = max(edges[idx - 1], self.min_v)
                    hi = min(edges[idx], self.max_v)
                return round(lo + frac * max(0.0, hi - lo), 3)
            cum += c
        return round(self.max_v, 3)

    def summary(self) -> dict[str, Any]:
        if self.count == 0:
            return {"count": 0}
        c = self.count
        return {
            "count": c,
            "mean": round(self.total / c, 3),
            "min": round(self.min_v, 3),
            "p50": self.quantile(0.50),
            "p95": self.quantile(0.95),
            "p99": self.quantile(0.99),
            "max": round(self.max_v, 3),
            "ge_250ms": self.ge_250,
            "ge_500ms": self.ge_500,
            "ge_1s": self.ge_1000,
            "ge_5s": self.ge_5000,
            "ge_10s": self.ge_10000,
            "ge_30s": self.ge_30000,
            "ge_1s_ratio": round(self.ge_1000 / c, 6),
        }


class BboL2ForensicTracker:
    """BTC-only cadence-compensated BBO vs L2 divergence tracker (zero truncation)."""

    def __init__(self, tick_size: float = TICK_SIZE) -> None:
        self.tick_size = float(tick_size)
        self.tol = 0.25 * self.tick_size
        # Recent 250ms BBO ring: (wall_ns, bid, ask)
        self.bbo_recent: deque[tuple[int, float, float]] = deque()
        self.prev_bbo: tuple[float, float] | None = None
        self.prev_l2: tuple[float, float] | None = None

        self.open_ep: dict[str, Any] | None = None
        self.episodes_ge_1s: list[dict[str, Any]] = []
        self.episodes_ge_250ms_count = 0
        self.ghost_cross_ge_250ms_count = 0

    def record_bbo_state(self, wall_ns: int, bid: float, ask: float) -> None:
        self.bbo_recent.append((wall_ns, bid, ask))
        cutoff = wall_ns - CADENCE_BRACKET_NS
        while len(self.bbo_recent) > 1 and self.bbo_recent[0][0] < cutoff:
            self.bbo_recent.popleft()

    def _recent_bounds(self, wall_ns: int) -> tuple[float, float, float, float] | None:
        cutoff = wall_ns - CADENCE_BRACKET_NS
        while len(self.bbo_recent) > 1 and self.bbo_recent[0][0] < cutoff:
            self.bbo_recent.popleft()
        if not self.bbo_recent:
            return None
        min_b = min(x[1] for x in self.bbo_recent)
        max_b = max(x[1] for x in self.bbo_recent)
        min_a = min(x[2] for x in self.bbo_recent)
        max_a = max(x[2] for x in self.bbo_recent)
        return (min_b, max_b, min_a, max_a)

    def close(
        self,
        wall_ns: int,
        reason: str,
        *,
        bbo: tuple[float, float] | None = None,
        l2: tuple[float, float] | None = None,
        bbo_exch_ms: int | None = None,
        l2_exch_ms: int | None = None,
        bbo_lat_ms: float | None = None,
        l2_lat_ms: float | None = None,
    ) -> None:
        ep = self.open_ep
        if ep is None:
            return
        self.open_ep = None
        dur_ms = max(0.0, (wall_ns - ep["start_wall_ns"]) / MS_NS)
        if dur_ms >= 250.0:
            self.episodes_ge_250ms_count += 1
            if ep["ghost_crossed"]:
                self.ghost_cross_ge_250ms_count += 1
        if dur_ms < SUSTAINED_DIV_MS:
            return

        # Determine recovery mover by comparing onset -> recovery BBO & L2 prices
        onset_bbo = ep["onset_bbo"]
        onset_l2 = ep["onset_l2"]
        rec_mover = "channel_invalidated"
        if reason == "realigned" and bbo is not None and l2 is not None:
            bbo_moved_end = abs(0.5 * (bbo[0] + bbo[1]) - 0.5 * (onset_bbo[0] + onset_bbo[1])) > self.tol
            l2_moved_end = abs(0.5 * (l2[0] + l2[1]) - 0.5 * (onset_l2[0] + onset_l2[1])) > self.tol
            if l2_moved_end and not bbo_moved_end:
                rec_mover = "l2_caught_up"
            elif bbo_moved_end and not l2_moved_end:
                rec_mover = "bbo_caught_up"
            elif l2_moved_end and bbo_moved_end:
                # Check which moved closer to the other's peak/onset
                d_l2 = abs(0.5 * (l2[0] + l2[1]) - 0.5 * (onset_l2[0] + onset_l2[1]))
                d_bbo = abs(0.5 * (bbo[0] + bbo[1]) - 0.5 * (onset_bbo[0] + onset_bbo[1]))
                rec_mover = "l2_dominant_catchup" if d_l2 >= 1.5 * d_bbo else (
                    "bbo_dominant_catchup" if d_bbo >= 1.5 * d_l2 else "both_converged"
                )
            else:
                rec_mover = "bracket_realigned"

        # Classify root cause from update cadence, exchange clock offset, and recovery mover
        l2_upd = ep["l2_updates"]
        bbo_upd = ep["bbo_updates"]
        peak_clock_diff = ep["peak_bbo_minus_l2_exch_ms"]
        if reason == "channel_invalidated":
            cls = "channel_interruption_or_switch"
        elif l2_upd <= 2 and bbo_upd >= 10:
            cls = "stale_l2_catchup"
        elif bbo_upd <= 2 and l2_upd >= 10:
            cls = "stale_bbo_catchup"
        elif peak_clock_diff is not None and abs(peak_clock_diff) >= 200.0:
            cls = "stale_l2_catchup" if peak_clock_diff > 0 else "stale_bbo_catchup"
        elif ep["l2_px_changes"] > 0 and ep["bbo_px_changes"] > 0:
            cls = "cadence_async_high_vol"
        else:
            cls = "real_book_state_fault_candidate"

        self.episodes_ge_1s.append({
            "start_wall_ns": ep["start_wall_ns"],
            "start_utc": _ns_to_utc(ep["start_wall_ns"]),
            "end_wall_ns": wall_ns,
            "end_utc": _ns_to_utc(wall_ns),
            "duration_ms": round(dur_ms, 2),
            "window_id": ep["window_id"],
            "max_diff_ticks": round(ep["max_diff_ticks"], 2),
            "max_diff_bps": round(ep["max_diff_bps"], 4),
            "ghost_crossed": ep["ghost_crossed"],
            "close_reason": reason,
            "onset_mover": ep["onset_mover"],
            "recovery_mover": rec_mover,
            "classification": cls,
            "bbo_updates_during": bbo_upd,
            "l2_updates_during": l2_upd,
            "bbo_px_changes_during": ep["bbo_px_changes"],
            "l2_px_changes_during": ep["l2_px_changes"],
            "onset_bbo": list(onset_bbo),
            "onset_l2": list(onset_l2),
            "onset_bbo_exch_ms": ep["onset_bbo_exch_ms"],
            "onset_l2_exch_ms": ep["onset_l2_exch_ms"],
            "onset_bbo_minus_l2_exch_ms": (
                (ep["onset_bbo_exch_ms"] - ep["onset_l2_exch_ms"])
                if (ep["onset_bbo_exch_ms"] is not None and ep["onset_l2_exch_ms"] is not None) else None
            ),
            "peak_bbo": list(ep["peak_bbo"]),
            "peak_l2": list(ep["peak_l2"]),
            "peak_bbo_exch_ms": ep["peak_bbo_exch_ms"],
            "peak_l2_exch_ms": ep["peak_l2_exch_ms"],
            "peak_bbo_minus_l2_exch_ms": peak_clock_diff,
            "peak_bbo_lat_ms": round(ep["peak_bbo_lat_ms"], 2) if ep["peak_bbo_lat_ms"] is not None else None,
            "peak_l2_lat_ms": round(ep["peak_l2_lat_ms"], 2) if ep["peak_l2_lat_ms"] is not None else None,
            "recovery_bbo": list(bbo) if bbo is not None else None,
            "recovery_l2": list(l2) if l2 is not None else None,
            "recovery_bbo_exch_ms": bbo_exch_ms,
            "recovery_l2_exch_ms": l2_exch_ms,
            "recovery_bbo_lat_ms": round(bbo_lat_ms, 2) if bbo_lat_ms is not None else None,
            "recovery_l2_lat_ms": round(l2_lat_ms, 2) if l2_lat_ms is not None else None,
        })

    def evaluate(
        self,
        *,
        wall_ns: int,
        window_id: str,
        trigger: str,  # "bbo" or "l2"
        bbo: tuple[float, float] | None,
        l2: tuple[float, float] | None,
        bbo_exch_ms: int | None,
        l2_exch_ms: int | None,
        bbo_lat_ms: float | None,
        l2_lat_ms: float | None,
        valid: bool,
    ) -> None:
        if not valid or bbo is None or l2 is None:
            self.close(wall_ns, "channel_invalidated")
            return
        bb, ba = bbo
        lb, la = l2
        if bb <= 0.0 or ba <= bb or lb <= 0.0 or la <= lb:
            return

        tol = self.tol
        bounds = self._recent_bounds(wall_ns)
        if bounds is not None:
            min_b, max_b, min_a, max_a = bounds
            in_bracket = ((min_b - tol) <= lb <= (max_b + tol)) and ((min_a - tol) <= la <= (max_a + tol))
            ghost_cross = (lb > max_a + tol) or (la < min_b - tol)
        else:
            in_bracket = (abs(lb - bb) <= tol) and (abs(la - ba) <= tol)
            ghost_cross = (lb > ba + tol) or (la < bb - tol)

        if in_bracket:
            self.close(
                wall_ns, "realigned",
                bbo=bbo, l2=l2, bbo_exch_ms=bbo_exch_ms, l2_exch_ms=l2_exch_ms,
                bbo_lat_ms=bbo_lat_ms, l2_lat_ms=l2_lat_ms,
            )
        else:
            mid_bbo = 0.5 * (bb + ba)
            diff_px = max(abs(lb - bb), abs(la - ba))
            diff_ticks = diff_px / self.tick_size
            diff_bps = (diff_px / mid_bbo * 10000.0) if mid_bbo > 0 else 0.0
            clock_diff = (bbo_exch_ms - l2_exch_ms) if (bbo_exch_ms is not None and l2_exch_ms is not None) else None

            if self.open_ep is None:
                onset_mover = trigger + "_moved"
                if self.prev_bbo is not None and self.prev_l2 is not None:
                    bm = (abs(bb - self.prev_bbo[0]) > tol) or (abs(ba - self.prev_bbo[1]) > tol)
                    lm = (abs(lb - self.prev_l2[0]) > tol) or (abs(la - self.prev_l2[1]) > tol)
                    if bm and not lm:
                        onset_mover = "bbo_moved"
                    elif lm and not bm:
                        onset_mover = "l2_moved"
                    elif bm and lm:
                        onset_mover = "both_moved"
                self.open_ep = {
                    "start_wall_ns": wall_ns,
                    "window_id": window_id,
                    "max_diff_ticks": diff_ticks,
                    "max_diff_bps": diff_bps,
                    "ghost_crossed": ghost_cross,
                    "onset_mover": onset_mover,
                    "onset_bbo": bbo,
                    "onset_l2": l2,
                    "onset_bbo_exch_ms": bbo_exch_ms,
                    "onset_l2_exch_ms": l2_exch_ms,
                    "peak_bbo": bbo,
                    "peak_l2": l2,
                    "peak_bbo_exch_ms": bbo_exch_ms,
                    "peak_l2_exch_ms": l2_exch_ms,
                    "peak_bbo_minus_l2_exch_ms": clock_diff,
                    "peak_bbo_lat_ms": bbo_lat_ms,
                    "peak_l2_lat_ms": l2_lat_ms,
                    "bbo_updates": 1 if trigger == "bbo" else 0,
                    "l2_updates": 1 if trigger == "l2" else 0,
                    "bbo_px_changes": 0,
                    "l2_px_changes": 0,
                    "last_bbo": bbo,
                    "last_l2": l2,
                }
            else:
                ep = self.open_ep
                if trigger == "bbo":
                    ep["bbo_updates"] += 1
                    if abs(bb - ep["last_bbo"][0]) > tol or abs(ba - ep["last_bbo"][1]) > tol:
                        ep["bbo_px_changes"] += 1
                        ep["last_bbo"] = bbo
                else:
                    ep["l2_updates"] += 1
                    if abs(lb - ep["last_l2"][0]) > tol or abs(la - ep["last_l2"][1]) > tol:
                        ep["l2_px_changes"] += 1
                        ep["last_l2"] = l2
                if ghost_cross:
                    ep["ghost_crossed"] = True
                if diff_ticks > ep["max_diff_ticks"]:
                    ep["max_diff_ticks"] = diff_ticks
                    ep["max_diff_bps"] = diff_bps
                    ep["peak_bbo"] = bbo
                    ep["peak_l2"] = l2
                    ep["peak_bbo_exch_ms"] = bbo_exch_ms
                    ep["peak_l2_exch_ms"] = l2_exch_ms
                    ep["peak_bbo_minus_l2_exch_ms"] = clock_diff
                    ep["peak_bbo_lat_ms"] = bbo_lat_ms
                    ep["peak_l2_lat_ms"] = l2_lat_ms

        self.prev_bbo = bbo
        self.prev_l2 = l2


class SinglePassAdmissionScanner:
    """Single-pass streaming scanner for one `(exchange, date_utc)` BTC market-day."""

    def __init__(self, exchange: str, date_utc: str) -> None:
        if exchange not in ALLOWED_EXCHANGES:
            raise ValueError(f"Unsupported exchange: {exchange}")
        if date_utc not in ALLOWED_DATES:
            raise ValueError(f"Forbidden/unsupported date: {date_utc}")
        self.exchange = exchange
        self.date_utc = date_utc
        self.spec = BTC_CONTRACT_SPECS[exchange]
        self.ctval = float(self.spec["contract_value"])
        self.needle_bytes = b"BTC_USDT" if exchange == "gate_futures" else b"BTCUSDT"

        dt0 = datetime.strptime(date_utc, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        self.day_start_ns = int(dt0.timestamp()) * NS
        self.day_end_ns = self.day_start_ns + 86_400 * NS

        # Resource accounting
        self.partitions_scanned = 0
        self.bytes_downloaded = 0
        self.total_lines = 0
        self.meta_lines = 0
        self.btc_data_lines = 0

        # Order book & BBO state (BTC only)
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.best_bid: float = 0.0
        self.best_ask: float = 0.0
        self.depth_valid = False
        self.l2_exch_ms: int | None = None
        self.l2_lat_ms: float | None = None

        self.bbo_bids: dict[float, float] = {}
        self.bbo_asks: dict[float, float] = {}
        self.bbo_bid: float = 0.0
        self.bbo_ask: float = 0.0
        self.bbo_valid = False
        self.bbo_exch_ms: int | None = None
        self.bbo_lat_ms: float | None = None

        # L2 100ms time series (local & exch)
        self.local_l2_mid = np.full(STEPS_PER_DAY, np.nan, dtype=np.float64)
        self.exch_l2_mid = np.full(STEPS_PER_DAY, np.nan, dtype=np.float64)
        self._last_local_step_filled = -1
        self._last_exch_step_filled = -1
        self._cur_local_mid_tick = math.nan
        self._cur_exch_mid_tick = math.nan

        # Trade 100ms extrema per path (max buy px, min sell px)
        self.a_buy_max = np.full(STEPS_PER_DAY, -np.inf, dtype=np.float64)
        self.a_sell_min = np.full(STEPS_PER_DAY, np.inf, dtype=np.float64)
        self.c250_buy_max = np.full(STEPS_PER_DAY, -np.inf, dtype=np.float64)
        self.c250_sell_min = np.full(STEPS_PER_DAY, np.inf, dtype=np.float64)
        self.c500_buy_max = np.full(STEPS_PER_DAY, -np.inf, dtype=np.float64)
        self.c500_sell_min = np.full(STEPS_PER_DAY, np.inf, dtype=np.float64)
        self.c1000_buy_max = np.full(STEPS_PER_DAY, -np.inf, dtype=np.float64)
        self.c1000_sell_min = np.full(STEPS_PER_DAY, np.inf, dtype=np.float64)
        self.b_exch_buy_max = np.full(STEPS_PER_DAY, -np.inf, dtype=np.float64)
        self.b_exch_sell_min = np.full(STEPS_PER_DAY, np.inf, dtype=np.float64)

        # Causal C2 late-trade buffer: list of (arrival_step, target_slot, side_int, px)
        # side_int: 1=buy (ask_furthest), -1=sell (bid_furthest)
        self.c2_late_arrival: list[int] = []
        self.c2_late_target: list[int] = []
        self.c2_late_side: list[int] = []
        self.c2_late_px: list[float] = []

        # Per-100ms delayed trade counts (for exact regime tagging & 600s rolling persistence!)
        self.step_delayed_ge_1s = np.zeros(STEPS_PER_DAY, dtype=np.int32)
        self.step_trade_count = np.zeros(STEPS_PER_DAY, dtype=np.int32)
        self.step_max_lat_ms = np.zeros(STEPS_PER_DAY, dtype=np.float32)

        # Latency histograms (BTC)
        self.trade_tot_hist = StreamingHist()
        self.trade_exch_hist = StreamingHist()
        self.trade_net_hist = StreamingHist()
        self.bbo_tot_hist = StreamingHist()
        self.l2_tot_hist = StreamingHist()

        # Trade integrity & dedup & monotonicity
        self.valid_trades = 0
        self.total_notional_usdt = 0.0
        self.seen_trade_keys: set[str] = set()
        self.dup_trades_skipped = 0
        self.prev_tid: int | None = None
        self.prev_exch_ms: int | None = None
        self.tid_non_mono = 0
        self.exch_ms_non_mono = 0
        self.trade_id_gaps: list[dict[str, Any]] = []

        # Bitget-specific wire audits
        self.rpi_4state = Counter({"absent": 0, "explicit_false": 0, "explicit_true": 0, "invalid_value": 0})
        self.books1_audit = {
            "total_frames": 0,
            "snapshot_frames": 0,
            "update_frames": 0,
            "frames_any_bid_qty_zero": 0,
            "frames_any_ask_qty_zero": 0,
            "top1_bid_qty_zero": 0,
            "top1_ask_qty_zero": 0,
            "empty_side_after_apply": 0,
            "crossed_after_apply": 0,
            "samples_qty_zero": [],
        }
        self.books50_audit = {
            "total_frames": 0,
            "snapshot_frames": 0,
            "update_frames": 0,
            "raw_hbt_rows_clear_plus_snap": 0,
            "diff_hbt_rows_if_delta": 0,
            "total_bid_levels_in_frames": 0,
            "total_ask_levels_in_frames": 0,
        }

        # META events & Bitget post-reconnect backfill tracking
        self.meta_events: list[dict[str, Any]] = []
        self.depth_unavail_windows: list[dict[str, Any]] = []
        self._open_depth_unavail: dict[str, Any] | None = None
        self._last_reconnect_wall_ns: int = -1
        self._last_reconnect_event: str = ""
        self.post_reconnect_backfill = {
            "reconnect_events_count": 0,
            "trades_within_5s": 0,
            "trades_within_5s_ge_500ms": 0,
            "trades_within_5s_ge_1s": 0,
            "trades_within_5s_exch_non_mono": 0,
            "max_lat_within_5s_ms": 0.0,
            "max_batch_within_5s": 0,
            "dup_trades_within_5s": 0,
            "notable_reconnect_bursts": [],
        }

        # Episodes (Gate: trade >= 1s; Bitget: any channel >= 1s + trade >= 1s)
        self.trade_episodes: list[dict[str, Any]] = []
        self._cur_trade_ep: dict[str, Any] | None = None
        self.multi_ch_episodes: list[dict[str, Any]] = []
        self._cur_multi_ep: dict[str, Any] | None = None

        # Per-second ring for episode trace (compact dict for seconds that have lat >= 500ms or near episodes)
        self.sec_buckets: dict[int, dict[str, Any]] = {}

        # BBO/L2 >=1s forensic tracker
        self.bbo_l2_tracker = BboL2ForensicTracker(TICK_SIZE)

    # ------------------------------------------------------------------ 100ms book fill helpers
    def _advance_local_mid(self, up_to_step: int) -> None:
        if up_to_step > STEPS_PER_DAY - 1:
            up_to_step = STEPS_PER_DAY - 1
        prev = self._last_local_step_filled
        if up_to_step > prev:
            if not math.isnan(self._cur_local_mid_tick):
                self.local_l2_mid[prev + 1 : up_to_step + 1] = self._cur_local_mid_tick
            self._last_local_step_filled = up_to_step

    def _advance_exch_mid(self, up_to_step: int) -> None:
        if up_to_step < 0:
            return
        if up_to_step > STEPS_PER_DAY - 1:
            up_to_step = STEPS_PER_DAY - 1
        prev = self._last_exch_step_filled
        if up_to_step > prev:
            if not math.isnan(self._cur_exch_mid_tick):
                self.exch_l2_mid[prev + 1 : up_to_step + 1] = self._cur_exch_mid_tick
            self._last_exch_step_filled = up_to_step

    def _set_book_invalid(self, wall_ns: int) -> None:
        step = (wall_ns - self.day_start_ns) // STEP_NS
        self._advance_local_mid(step)
        self._cur_local_mid_tick = math.nan
        self._cur_exch_mid_tick = math.nan
        self.bids.clear()
        self.asks.clear()
        self.best_bid = 0.0
        self.best_ask = 0.0
        self.depth_valid = False
        self.bbo_l2_tracker.close(wall_ns, "channel_invalidated")

    def _update_sec_bucket(
        self,
        wall_ns: int,
        *,
        ch: str,
        tot_ms: float,
        exch_ms_lag: float | None,
        net_ms_lag: float | None,
        notional: float = 0.0,
        batch_len: int = 0,
        is_gap: bool = False,
    ) -> None:
        # Record per-second telemetry whenever high latency or inside an open episode
        if tot_ms < 500.0 and self._cur_trade_ep is None and self._cur_multi_ep is None and not is_gap:
            return
        sec = int((wall_ns - self.day_start_ns) // NS)
        if sec < 0 or sec >= 86400:
            return
        b = self.sec_buckets.get(sec)
        if b is None:
            b = {
                "tr_n": 0, "tr_notional": 0.0, "tr_tot_max": 0.0, "tr_exch_max": -1e9,
                "tr_net_max": -1e9, "tr_batch_max": 0, "tid_gaps": 0,
                "bbo_max": 0.0, "l2_max": 0.0,
            }
            self.sec_buckets[sec] = b
        if is_gap:
            b["tid_gaps"] += 1
            return
        if ch == "trade":
            b["tr_n"] += 1
            b["tr_notional"] += notional
            if tot_ms > b["tr_tot_max"]:
                b["tr_tot_max"] = tot_ms
            if exch_ms_lag is not None and exch_ms_lag > b["tr_exch_max"]:
                b["tr_exch_max"] = exch_ms_lag
            if net_ms_lag is not None and net_ms_lag > b["tr_net_max"]:
                b["tr_net_max"] = net_ms_lag
            if batch_len > b["tr_batch_max"]:
                b["tr_batch_max"] = batch_len
        elif ch == "bbo":
            if tot_ms > b["bbo_max"]:
                b["bbo_max"] = tot_ms
        elif ch == "l2":
            if tot_ms > b["l2_max"]:
                b["l2_max"] = tot_ms

    # ------------------------------------------------------------------ Episode trackers
    def _close_trade_ep_if_stale(self, wall_ns: int, tot_ms: float) -> None:
        ep = self._cur_trade_ep
        if ep is None:
            return
        if tot_ms < 100.0 and ep["first_lt100_after_ns"] is None and wall_ns > ep["end_wall_ns"]:
            ep["first_lt100_after_ns"] = wall_ns
        if wall_ns - ep["end_wall_ns"] > EPISODE_MERGE_NS:
            self.trade_episodes.append(ep)
            self._cur_trade_ep = None

    def _update_trade_ep(
        self,
        *,
        wall_ns: int,
        exch_ms: int,
        tot_ms: float,
        exch_lag: float | None,
        net_lag: float | None,
        notional: float,
        batch_len: int,
        is_tid_non_mono: bool,
        is_exch_non_mono: bool,
    ) -> None:
        ep = self._cur_trade_ep
        if tot_ms >= 1000.0:
            if ep is not None and (wall_ns - ep["end_wall_ns"]) <= EPISODE_MERGE_NS:
                ep["end_wall_ns"] = wall_ns
                ep["first_lt100_after_ns"] = None
                if exch_ms < ep["event_start_ms"]:
                    ep["event_start_ms"] = exch_ms
                if exch_ms > ep["event_end_ms"]:
                    ep["event_end_ms"] = exch_ms
                ep["trades_ge_1s"] += 1
                ep["trades_all"] += 1
                ep["notional_ge_1s"] += notional
                ep["notional_all"] += notional
                ep["tot_hist"].add(tot_ms)
                if exch_lag is not None:
                    ep["exch_hist"].add(exch_lag)
                if net_lag is not None:
                    ep["net_hist"].add(net_lag)
                if tot_ms > ep["peak_total_ms"]:
                    ep["peak_total_ms"] = tot_ms
                    ep["peak_wall_ns"] = wall_ns
                    ep["peak_exch_ms"] = exch_lag
                    ep["peak_net_ms"] = net_lag
                if batch_len > ep["max_batch_len"]:
                    ep["max_batch_len"] = batch_len
                if is_tid_non_mono:
                    ep["tid_non_mono"] += 1
                if is_exch_non_mono:
                    ep["exch_non_mono"] += 1
                sec = int((wall_ns - self.day_start_ns) // NS)
                ep["sec_counts"][sec] += 1
            else:
                if ep is not None:
                    self.trade_episodes.append(ep)
                sec = int((wall_ns - self.day_start_ns) // NS)
                th = StreamingHist()
                eh = StreamingHist()
                nh = StreamingHist()
                th.add(tot_ms)
                if exch_lag is not None:
                    eh.add(exch_lag)
                if net_lag is not None:
                    nh.add(net_lag)
                self._cur_trade_ep = {
                    "start_wall_ns": wall_ns,
                    "end_wall_ns": wall_ns,
                    "first_lt100_after_ns": None,
                    "event_start_ms": exch_ms,
                    "event_end_ms": exch_ms,
                    "peak_wall_ns": wall_ns,
                    "peak_total_ms": tot_ms,
                    "peak_exch_ms": exch_lag,
                    "peak_net_ms": net_lag,
                    "trades_ge_1s": 1,
                    "trades_all": 1,
                    "notional_ge_1s": notional,
                    "notional_all": notional,
                    "tot_hist": th,
                    "exch_hist": eh,
                    "net_hist": nh,
                    "max_batch_len": batch_len,
                    "tid_non_mono": 1 if is_tid_non_mono else 0,
                    "exch_non_mono": 1 if is_exch_non_mono else 0,
                    "sec_counts": Counter({sec: 1}),
                }
        else:
            if ep is not None:
                if (wall_ns - ep["end_wall_ns"]) <= EPISODE_MERGE_NS:
                    ep["trades_all"] += 1
                    ep["notional_all"] += notional
                self._close_trade_ep_if_stale(wall_ns, tot_ms)

    def _update_multi_ep(
        self,
        *,
        ch: str,
        wall_ns: int,
        tot_ms: float,
        exch_lag: float | None,
        net_lag: float | None,
    ) -> None:
        ep = self._cur_multi_ep
        if tot_ms >= 1000.0:
            if ep is not None and (wall_ns - ep["end_wall_ns"]) <= EPISODE_MERGE_NS:
                ep["end_wall_ns"] = wall_ns
                ep["msgs_ge_1s"][ch] += 1
                if tot_ms > ep["peak_by_ch"][ch]:
                    ep["peak_by_ch"][ch] = tot_ms
                if exch_lag is not None and exch_lag > ep["exch_max_by_ch"][ch]:
                    ep["exch_max_by_ch"][ch] = exch_lag
                if net_lag is not None and net_lag > ep["net_max_by_ch"][ch]:
                    ep["net_max_by_ch"][ch] = net_lag
                if tot_ms > ep["peak_total_ms"]:
                    ep["peak_total_ms"] = tot_ms
                    ep["peak_ch"] = ch
                    ep["peak_wall_ns"] = wall_ns
                    ep["peak_exch_ms"] = exch_lag
                    ep["peak_net_ms"] = net_lag
                ep["recovered_ns"][ch] = None
            else:
                if ep is not None:
                    self.multi_ch_episodes.append(ep)
                self._cur_multi_ep = {
                    "start_wall_ns": wall_ns,
                    "end_wall_ns": wall_ns,
                    "peak_wall_ns": wall_ns,
                    "peak_ch": ch,
                    "peak_total_ms": tot_ms,
                    "peak_exch_ms": exch_lag,
                    "peak_net_ms": net_lag,
                    "msgs_ge_1s": Counter({ch: 1}),
                    "peak_by_ch": {"bbo": 0.0, "l2": 0.0, "trade": 0.0, ch: tot_ms},
                    "exch_max_by_ch": {"bbo": -1e9, "l2": -1e9, "trade": -1e9, ch: (exch_lag if exch_lag is not None else -1e9)},
                    "net_max_by_ch": {"bbo": -1e9, "l2": -1e9, "trade": -1e9, ch: (net_lag if net_lag is not None else -1e9)},
                    "recovered_ns": {"bbo": None, "l2": None, "trade": None},
                }
        elif ep is not None:
            if tot_ms < 100.0 and ep["recovered_ns"][ch] is None and wall_ns > ep["peak_wall_ns"]:
                ep["recovered_ns"][ch] = wall_ns
            if wall_ns - ep["end_wall_ns"] > EPISODE_MERGE_NS:
                self.multi_ch_episodes.append(ep)
                self._cur_multi_ep = None

    # ------------------------------------------------------------------ META ingestion
    def _on_meta(self, wall_ns: int, conn_id: str, window_id: str, obj: dict[str, Any]) -> None:
        ev = str(obj.get("event") or obj.get("type") or "")
        sym = str(obj.get("symbol") or "ALL").strip().upper()
        if sym not in ("", "ALL", "BTC", "BTCUSDT", "BTC_USDT"):
            return
        if ev in ("SWITCH", "GAP_START", "GAP_END", "LOCAL_LOSS", "DEPTH_UNAVAILABLE", "DEPTH_RECOVERED", "STANDBY_DISCONNECT"):
            self.meta_events.append({
                "wall_ns": wall_ns,
                "utc": _ns_to_utc(wall_ns),
                "event": ev,
                "symbol": sym or "ALL",
                "conn": conn_id,
                "planned": bool(obj.get("planned", False)),
                "reason": str(obj.get("reason") or obj.get("detail") or "")[:160],
                "window_id": window_id,
            })
        if ev in ("SWITCH", "GAP_START", "LOCAL_LOSS", "DEPTH_UNAVAILABLE"):
            self._set_book_invalid(wall_ns)
            if ev in ("SWITCH", "GAP_START"):
                self.bbo_valid = False
                self.bbo_bids.clear()
                self.bbo_asks.clear()
            if ev == "DEPTH_UNAVAILABLE" and self._open_depth_unavail is None:
                self._open_depth_unavail = {
                    "start_wall_ns": int(obj.get("unavailable_since_wall_ns") or wall_ns),
                    "planned": bool(obj.get("planned", False)),
                    "reason": str(obj.get("reason") or ev)[:120],
                    "window_id": window_id,
                }
        if ev in ("SWITCH", "GAP_END"):
            self._last_reconnect_wall_ns = wall_ns
            self._last_reconnect_event = f"{ev}:{obj.get('reason', '')}"[:80]
            self.post_reconnect_backfill["reconnect_events_count"] += 1

    # ------------------------------------------------------------------ Trade ingestion
    def _on_trade(
        self,
        *,
        wall_ns: int,
        exch_ms: int,
        outer_ms: int | None,
        dedup_key: str,
        tid_int: int | None,
        px: float,
        qty: float,
        is_buy: bool,
        batch_len: int,
        window_id: str,
        conn_id: str,
    ) -> None:
        in_post_reconn = (
            self._last_reconnect_wall_ns > 0
            and 0 <= (wall_ns - self._last_reconnect_wall_ns) <= 5 * NS
        )
        if dedup_key in self.seen_trade_keys:
            self.dup_trades_skipped += 1
            if in_post_reconn:
                self.post_reconnect_backfill["dup_trades_within_5s"] += 1
            return
        self.seen_trade_keys.add(dedup_key)

        self.valid_trades += 1
        notional = qty * self.ctval * px
        self.total_notional_usdt += notional

        exch_ns = exch_ms * MS_NS
        tot_ms = (wall_ns - exch_ns) / MS_NS
        exch_lag = float(outer_ms - exch_ms) if outer_ms is not None else None
        net_lag = ((wall_ns - outer_ms * MS_NS) / MS_NS) if outer_ms is not None else None

        self.trade_tot_hist.add(tot_ms)
        if exch_lag is not None:
            self.trade_exch_hist.add(exch_lag)
        if net_lag is not None:
            self.trade_net_hist.add(net_lag)

        # Monotonicity & Gate integer trade ID gaps
        is_tid_non_mono = False
        if tid_int is not None:
            if self.prev_tid is not None:
                if tid_int <= self.prev_tid:
                    self.tid_non_mono += 1
                    is_tid_non_mono = True
                elif tid_int > self.prev_tid + 1:
                    missing = tid_int - self.prev_tid - 1
                    self.trade_id_gaps.append({
                        "left_id": self.prev_tid,
                        "right_id": tid_int,
                        "missing_slots": missing,
                        "wall_ns": wall_ns,
                        "utc": _ns_to_utc(wall_ns),
                        "exch_ms": exch_ms,
                        "exch_utc": _ms_to_utc(exch_ms),
                        "lat_ms_at_gap": round(tot_ms, 2),
                        "exch_lag_ms_at_gap": round(exch_lag, 2) if exch_lag is not None else None,
                        "window_id": window_id,
                        "conn_id": conn_id,
                    })
                    self._update_sec_bucket(wall_ns, ch="trade", tot_ms=tot_ms, exch_ms_lag=exch_lag, net_ms_lag=net_lag, is_gap=True)
            self.prev_tid = tid_int

        is_exch_non_mono = False
        if self.prev_exch_ms is not None and exch_ms < self.prev_exch_ms:
            self.exch_ms_non_mono += 1
            is_exch_non_mono = True
        self.prev_exch_ms = exch_ms

        # Post-reconnect backfill telemetry (especially relevant for Bitget)
        if in_post_reconn:
            prb = self.post_reconnect_backfill
            prb["trades_within_5s"] += 1
            if tot_ms >= 500.0:
                prb["trades_within_5s_ge_500ms"] += 1
            if tot_ms >= 1000.0:
                prb["trades_within_5s_ge_1s"] += 1
                if len(prb["notable_reconnect_bursts"]) < 30:
                    prb["notable_reconnect_bursts"].append({
                        "utc": _ns_to_utc(wall_ns),
                        "since_reconnect_ms": round((wall_ns - self._last_reconnect_wall_ns) / MS_NS, 2),
                        "reconnect_event": self._last_reconnect_event,
                        "tot_lat_ms": round(tot_ms, 2),
                        "exch_lag_ms": round(exch_lag, 2) if exch_lag is not None else None,
                        "net_lag_ms": round(net_lag, 2) if net_lag is not None else None,
                        "batch_len": batch_len,
                        "exch_non_mono": is_exch_non_mono,
                    })
            if is_exch_non_mono:
                prb["trades_within_5s_exch_non_mono"] += 1
            if tot_ms > prb["max_lat_within_5s_ms"]:
                prb["max_lat_within_5s_ms"] = round(tot_ms, 2)
            if batch_len > prb["max_batch_within_5s"]:
                prb["max_batch_within_5s"] = batch_len

        # Episode tracking
        self._update_trade_ep(
            wall_ns=wall_ns, exch_ms=exch_ms, tot_ms=tot_ms, exch_lag=exch_lag,
            net_lag=net_lag, notional=notional, batch_len=batch_len,
            is_tid_non_mono=is_tid_non_mono, is_exch_non_mono=is_exch_non_mono,
        )
        self._update_multi_ep(ch="trade", wall_ns=wall_ns, tot_ms=tot_ms, exch_lag=exch_lag, net_lag=net_lag)
        self._update_sec_bucket(
            wall_ns, ch="trade", tot_ms=tot_ms, exch_ms_lag=exch_lag, net_ms_lag=net_lag,
            notional=notional, batch_len=batch_len,
        )

        # GLFT 100ms bin accumulation
        s_loc = int((wall_ns - self.day_start_ns) // STEP_NS)
        if 0 <= s_loc < STEPS_PER_DAY:
            self.step_trade_count[s_loc] += 1
            if tot_ms > self.step_max_lat_ms[s_loc]:
                self.step_max_lat_ms[s_loc] = tot_ms
            if tot_ms >= 1000.0:
                self.step_delayed_ge_1s[s_loc] += 1

            if is_buy:
                if px > self.a_buy_max[s_loc]:
                    self.a_buy_max[s_loc] = px
                if tot_ms <= 250.0:
                    if px > self.c250_buy_max[s_loc]:
                        self.c250_buy_max[s_loc] = px
                    if px > self.c500_buy_max[s_loc]:
                        self.c500_buy_max[s_loc] = px
                    if px > self.c1000_buy_max[s_loc]:
                        self.c1000_buy_max[s_loc] = px
                elif tot_ms <= 500.0:
                    if px > self.c500_buy_max[s_loc]:
                        self.c500_buy_max[s_loc] = px
                    if px > self.c1000_buy_max[s_loc]:
                        self.c1000_buy_max[s_loc] = px
                elif tot_ms <= 1000.0:
                    if px > self.c1000_buy_max[s_loc]:
                        self.c1000_buy_max[s_loc] = px
            else:
                if px < self.a_sell_min[s_loc]:
                    self.a_sell_min[s_loc] = px
                if tot_ms <= 250.0:
                    if px < self.c250_sell_min[s_loc]:
                        self.c250_sell_min[s_loc] = px
                    if px < self.c500_sell_min[s_loc]:
                        self.c500_sell_min[s_loc] = px
                    if px < self.c1000_sell_min[s_loc]:
                        self.c1000_sell_min[s_loc] = px
                elif tot_ms <= 500.0:
                    if px < self.c500_sell_min[s_loc]:
                        self.c500_sell_min[s_loc] = px
                    if px < self.c1000_sell_min[s_loc]:
                        self.c1000_sell_min[s_loc] = px
                elif tot_ms <= 1000.0:
                    if px < self.c1000_sell_min[s_loc]:
                        self.c1000_sell_min[s_loc] = px

            # Causal C2: trades with 250ms < lag <= 600s re-bucketed into past already-elapsed slot
            if 250.0 < tot_ms <= 600_000.0:
                s_past = int((exch_ns - self.day_start_ns) // STEP_NS)
                if 1 <= s_past < s_loc:
                    self.c2_late_arrival.append(s_loc)
                    self.c2_late_target.append(s_past)
                    self.c2_late_side.append(1 if is_buy else -1)
                    self.c2_late_px.append(px)

        # Ex-Post Reference B (exchange-time bucket)
        s_exch = int((exch_ns - self.day_start_ns) // STEP_NS)
        if 0 <= s_exch < STEPS_PER_DAY:
            if is_buy:
                if px > self.b_exch_buy_max[s_exch]:
                    self.b_exch_buy_max[s_exch] = px
            else:
                if px < self.b_exch_sell_min[s_exch]:
                    self.b_exch_sell_min[s_exch] = px

    # ------------------------------------------------------------------ L2 / BBO ingestion
    def _on_l2_update(
        self,
        *,
        wall_ns: int,
        exch_ms: int,
        outer_ms: int | None,
        is_snap: bool,
        raw_bids: Any,
        raw_asks: Any,
        window_id: str,
    ) -> None:
        tot_ms = (wall_ns - exch_ms * MS_NS) / MS_NS
        exch_lag = float(outer_ms - exch_ms) if outer_ms is not None else None
        net_lag = ((wall_ns - outer_ms * MS_NS) / MS_NS) if outer_ms is not None else None
        self.l2_tot_hist.add(tot_ms)
        self._update_multi_ep(ch="l2", wall_ns=wall_ns, tot_ms=tot_ms, exch_lag=exch_lag, net_lag=net_lag)
        self._update_sec_bucket(wall_ns, ch="l2", tot_ms=tot_ms, exch_ms_lag=exch_lag, net_ms_lag=net_lag)

        # Bitget books50 wire & converter row-explosion audit
        if self.exchange == "bitget_v3":
            ba = self.books50_audit
            ba["total_frames"] += 1
            nb = len(raw_bids) if isinstance(raw_bids, list) else 0
            na = len(raw_asks) if isinstance(raw_asks, list) else 0
            ba["total_bid_levels_in_frames"] += nb
            ba["total_ask_levels_in_frames"] += na
            if is_snap:
                ba["snapshot_frames"] += 1
                ba["raw_hbt_rows_clear_plus_snap"] += 1 + nb + na
                # Compute exact diff rows vs previous book state
                if not self.depth_valid:
                    ba["diff_hbt_rows_if_delta"] += 1 + nb + na
                else:
                    diff_cnt = 0
                    new_b: dict[float, float] = {}
                    for lv in (raw_bids or ()):
                        p, q = float(lv[0]), float(lv[1])
                        if q > 0.0:
                            new_b[p] = q
                            if self.bids.get(p) != q:
                                diff_cnt += 1
                    for p in self.bids:
                        if p not in new_b:
                            diff_cnt += 1
                    new_a: dict[float, float] = {}
                    for lv in (raw_asks or ()):
                        p, q = float(lv[0]), float(lv[1])
                        if q > 0.0:
                            new_a[p] = q
                            if self.asks.get(p) != q:
                                diff_cnt += 1
                    for p in self.asks:
                        if p not in new_a:
                            diff_cnt += 1
                    ba["diff_hbt_rows_if_delta"] += diff_cnt
            else:
                ba["update_frames"] += 1
                ba["raw_hbt_rows_clear_plus_snap"] += nb + na
                ba["diff_hbt_rows_if_delta"] += nb + na

        step_loc = int((wall_ns - self.day_start_ns) // STEP_NS)
        self._advance_local_mid(step_loc - 1)

        if is_snap:
            self.bids.clear()
            self.asks.clear()
            self.depth_valid = True
            if self._open_depth_unavail is not None:
                u = self._open_depth_unavail
                u["end_wall_ns"] = wall_ns
                u["duration_ms"] = round((wall_ns - u["start_wall_ns"]) / MS_NS, 2)
                u["start_utc"] = _ns_to_utc(u["start_wall_ns"])
                u["end_utc"] = _ns_to_utc(wall_ns)
                self.depth_unavail_windows.append(u)
                self._open_depth_unavail = None
        elif not self.depth_valid:
            return

        if isinstance(raw_bids, list):
            for lv in raw_bids:
                if isinstance(lv, dict):
                    p, q = float(lv.get("p", lv.get("price"))), float(lv.get("s", lv.get("size", 0)))
                else:
                    p, q = float(lv[0]), float(lv[1])
                if q <= 0.0:
                    self.bids.pop(p, None)
                else:
                    self.bids[p] = q
        if isinstance(raw_asks, list):
            for lv in raw_asks:
                if isinstance(lv, dict):
                    p, q = float(lv.get("p", lv.get("price"))), float(lv.get("s", lv.get("size", 0)))
                else:
                    p, q = float(lv[0]), float(lv[1])
                if q <= 0.0:
                    self.asks.pop(p, None)
                else:
                    self.asks[p] = q

        if self.bids and self.asks:
            bb = max(self.bids)
            ba = min(self.asks)
            self.best_bid = bb
            self.best_ask = ba
            self.l2_exch_ms = exch_ms
            self.l2_lat_ms = tot_ms
            if bb > 0.0 and ba > bb:
                mid_tick = (bb + ba) / (2.0 * TICK_SIZE)
                self._cur_local_mid_tick = mid_tick
                if 0 <= step_loc < STEPS_PER_DAY:
                    self.local_l2_mid[step_loc] = mid_tick
                    self._last_local_step_filled = max(self._last_local_step_filled, step_loc)

                step_exch = int((exch_ms * MS_NS - self.day_start_ns) // STEP_NS)
                if 0 <= step_exch < STEPS_PER_DAY:
                    self._advance_exch_mid(step_exch - 1)
                    self._cur_exch_mid_tick = mid_tick
                    self.exch_l2_mid[step_exch] = mid_tick
                    self._last_exch_step_filled = max(self._last_exch_step_filled, step_exch)

                self.bbo_l2_tracker.evaluate(
                    wall_ns=wall_ns, window_id=window_id, trigger="l2",
                    bbo=(self.bbo_bid, self.bbo_ask) if self.bbo_valid else None,
                    l2=(bb, ba), bbo_exch_ms=self.bbo_exch_ms, l2_exch_ms=exch_ms,
                    bbo_lat_ms=self.bbo_lat_ms, l2_lat_ms=tot_ms,
                    valid=(self.depth_valid and self.bbo_valid),
                )

    def _on_bbo_update(
        self,
        *,
        wall_ns: int,
        exch_ms: int,
        outer_ms: int | None,
        bid: float,
        ask: float,
        window_id: str,
    ) -> None:
        tot_ms = (wall_ns - exch_ms * MS_NS) / MS_NS
        exch_lag = float(outer_ms - exch_ms) if outer_ms is not None else None
        net_lag = ((wall_ns - outer_ms * MS_NS) / MS_NS) if outer_ms is not None else None
        self.bbo_tot_hist.add(tot_ms)
        self._update_multi_ep(ch="bbo", wall_ns=wall_ns, tot_ms=tot_ms, exch_lag=exch_lag, net_lag=net_lag)
        self._update_sec_bucket(wall_ns, ch="bbo", tot_ms=tot_ms, exch_ms_lag=exch_lag, net_ms_lag=net_lag)

        if bid > 0.0 and ask > bid:
            self.bbo_bid = bid
            self.bbo_ask = ask
            self.bbo_valid = True
            self.bbo_exch_ms = exch_ms
            self.bbo_lat_ms = tot_ms
            self.bbo_l2_tracker.record_bbo_state(wall_ns, bid, ask)
            self.bbo_l2_tracker.evaluate(
                wall_ns=wall_ns, window_id=window_id, trigger="bbo",
                bbo=(bid, ask),
                l2=(self.best_bid, self.best_ask) if (self.depth_valid and self.best_bid > 0 and self.best_ask > self.best_bid) else None,
                bbo_exch_ms=exch_ms, l2_exch_ms=self.l2_exch_ms,
                bbo_lat_ms=tot_ms, l2_lat_ms=self.l2_lat_ms,
                valid=(self.depth_valid and self.bbo_valid),
            )

    # ------------------------------------------------------------------ Line dispatcher
    def on_line(self, line: bytes, window_id: str, loads_fn: Any) -> None:
        self.total_lines += 1
        parts = line.rstrip(b"\r\n").split(b"\t", 6)
        if len(parts) != 7:
            return
        kind_b = parts[5]
        payload_b = parts[6]

        if kind_b == b"META":
            self.meta_lines += 1
            try:
                mobj = loads_fn(payload_b)
            except Exception:
                return
            if isinstance(mobj, dict):
                self._on_meta(int(parts[0]), parts[2].decode("ascii", errors="replace"), window_id, mobj)
            return

        # Fast BTC pre-filter BEFORE JSON decoding (skips ~80% non-BTC lines!)
        if self.needle_bytes not in payload_b:
            return

        if kind_b == b"DATA":
            try:
                obj = loads_fn(payload_b)
            except Exception:
                return
        elif kind_b == b"DATA_ESCAPED":
            try:
                obj = loads_fn(payload_b)
                if isinstance(obj, str):
                    obj = loads_fn(obj.encode("utf-8"))
            except Exception:
                return
        else:
            return

        if not isinstance(obj, dict):
            return
        self.btc_data_lines += 1
        wall_ns = int(parts[0])
        conn_id = parts[2].decode("ascii", errors="replace")

        if self.exchange == "gate_futures":
            self._dispatch_gate(wall_ns, conn_id, window_id, obj)
        else:
            self._dispatch_bitget(wall_ns, conn_id, window_id, obj)

    def _dispatch_gate(self, wall_ns: int, conn_id: str, window_id: str, obj: dict[str, Any]) -> None:
        if obj.get("event") != "update":
            return
        ch = obj.get("channel")
        res = obj.get("result")
        outer_raw = obj.get("time_ms")
        outer_ms = int(outer_raw) if outer_raw is not None else None

        if ch == "futures.book_ticker" and isinstance(res, dict):
            if str(res.get("s") or "").upper() != "BTC_USDT":
                return
            t_raw = res.get("t")
            exch_ms = int(t_raw) if t_raw is not None else (outer_ms if outer_ms is not None else wall_ns // MS_NS)
            self._on_bbo_update(
                wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                bid=float(res["b"]), ask=float(res["a"]), window_id=window_id,
            )
            return

        if ch == "futures.obu" and isinstance(res, dict):
            s_raw = str(res.get("s") or "")
            if "BTC_USDT" not in s_raw.upper():
                return
            t_raw = res.get("t")
            exch_ms = int(t_raw) if t_raw is not None else (outer_ms if outer_ms is not None else wall_ns // MS_NS)
            self._on_l2_update(
                wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                is_snap=bool(res.get("full", False)),
                raw_bids=res.get("b"), raw_asks=res.get("a"),
                window_id=window_id,
            )
            return

        if ch == "futures.trades":
            trades = res if isinstance(res, list) else ([res] if isinstance(res, dict) else ())
            btc_trades = [t for t in trades if isinstance(t, dict) and str(t.get("contract") or "").upper() == "BTC_USDT"]
            if not btc_trades:
                return
            blen = len(btc_trades)
            for tr in btc_trades:
                ct_raw = tr.get("create_time_ms")
                exch_ms = int(ct_raw) if ct_raw is not None else (outer_ms if outer_ms is not None else wall_ns // MS_NS)
                tid_raw = tr.get("id")
                tid_int = int(tid_raw) if tid_raw is not None else None
                raw_size = float(tr["size"])
                self._on_trade(
                    wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                    dedup_key=f"BTC_USDT:{tid_raw}", tid_int=tid_int,
                    px=float(tr["price"]), qty=abs(raw_size), is_buy=(raw_size >= 0.0),
                    batch_len=blen, window_id=window_id, conn_id=conn_id,
                )

    def _dispatch_bitget(self, wall_ns: int, conn_id: str, window_id: str, obj: dict[str, Any]) -> None:
        arg = obj.get("arg")
        data_list = obj.get("data")
        if not isinstance(arg, dict) or not isinstance(data_list, list):
            return
        inst = str(arg.get("symbol") or arg.get("instId") or "").upper()
        if inst != "BTCUSDT":
            return
        ch = str(arg.get("topic") or arg.get("channel") or "")
        action = str(obj.get("action") or "")
        outer_raw = obj.get("ts")
        outer_ms = int(outer_raw) if outer_raw is not None else None

        if ch == "books1":
            b1a = self.books1_audit
            for item in data_list:
                if not isinstance(item, dict):
                    continue
                b1a["total_frames"] += 1
                if action == "snapshot" or not action:
                    b1a["snapshot_frames"] += 1
                    self.bbo_bids.clear()
                    self.bbo_asks.clear()
                else:
                    b1a["update_frames"] += 1
                raw_b = item.get("b") or item.get("bids") or ()
                raw_a = item.get("a") or item.get("asks") or ()
                any_bz = any(float(lv[1]) <= 0.0 for lv in raw_b)
                any_az = any(float(lv[1]) <= 0.0 for lv in raw_a)
                top1_bz = bool(raw_b) and float(raw_b[0][1]) <= 0.0
                top1_az = bool(raw_a) and float(raw_a[0][1]) <= 0.0
                if any_bz:
                    b1a["frames_any_bid_qty_zero"] += 1
                if any_az:
                    b1a["frames_any_ask_qty_zero"] += 1
                if top1_bz:
                    b1a["top1_bid_qty_zero"] += 1
                if top1_az:
                    b1a["top1_ask_qty_zero"] += 1
                if (any_bz or any_az) and len(b1a["samples_qty_zero"]) < 10:
                    b1a["samples_qty_zero"].append({
                        "utc": _ns_to_utc(wall_ns), "action": action,
                        "b": raw_b[:3], "a": raw_a[:3],
                    })

                for lv in raw_b:
                    p, q = float(lv[0]), float(lv[1])
                    if q <= 0.0:
                        self.bbo_bids.pop(p, None)
                    else:
                        self.bbo_bids[p] = q
                for lv in raw_a:
                    p, q = float(lv[0]), float(lv[1])
                    if q <= 0.0:
                        self.bbo_asks.pop(p, None)
                    else:
                        self.bbo_asks[p] = q
                if not self.bbo_bids or not self.bbo_asks:
                    b1a["empty_side_after_apply"] += 1
                    continue
                bb = max(self.bbo_bids)
                ba = min(self.bbo_asks)
                if bb >= ba:
                    b1a["crossed_after_apply"] += 1
                    continue
                exch_raw = item.get("ts") or outer_raw
                exch_ms = int(exch_raw) if exch_raw is not None else wall_ns // MS_NS
                self._on_bbo_update(
                    wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                    bid=bb, ask=ba, window_id=window_id,
                )
            return

        if ch == "books50":
            is_snap = action == "snapshot"
            for item in data_list:
                if not isinstance(item, dict):
                    continue
                exch_raw = item.get("ts") or outer_raw
                exch_ms = int(exch_raw) if exch_raw is not None else wall_ns // MS_NS
                raw_b = item["b"] if "b" in item else item.get("bids")
                raw_a = item["a"] if "a" in item else item.get("asks")
                self._on_l2_update(
                    wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                    is_snap=is_snap, raw_bids=raw_b, raw_asks=raw_a,
                    window_id=window_id,
                )
            return

        if ch == "publicTrade":
            blen = len(data_list)
            for tr in data_list:
                if not isinstance(tr, dict):
                    continue
                tid = str(tr.get("i") or tr.get("tradeId") or "")
                if not tid:
                    continue
                _, rpi_state = _classify_rpi_4state(tr)
                self.rpi_4state[rpi_state] += 1
                exch_raw = tr.get("T") or tr.get("ts") or outer_raw
                exch_ms = int(exch_raw) if exch_raw is not None else wall_ns // MS_NS
                side_str = str(tr.get("S") or tr.get("side") or "").lower()
                px = float(tr["p"] if "p" in tr else (tr["P"] if "P" in tr else tr["px"]))
                qty = float(tr["v"] if "v" in tr else tr["sz"])
                self._on_trade(
                    wall_ns=wall_ns, exch_ms=exch_ms, outer_ms=outer_ms,
                    dedup_key=f"BTCUSDT:{tid}", tid_int=None,
                    px=px, qty=qty, is_buy=(side_str == "buy"),
                    batch_len=blen, window_id=window_id, conn_id=conn_id,
                )

    def scan_partition(self, zst_path: Path, window_id: str) -> None:
        import zstandard as zstd
        try:
            import orjson
            loads_fn = orjson.loads
        except ImportError:
            loads_fn = json.loads

        self.partitions_scanned += 1
        self.bytes_downloaded += int(zst_path.stat().st_size)
        dctx = zstd.ZstdDecompressor()
        with zst_path.open("rb") as fh, dctx.stream_reader(fh, read_size=1 << 20) as zreader:
            buf_reader = io.BufferedReader(zreader, buffer_size=1 << 20)
            for raw_line in buf_reader:
                if raw_line:
                    self.on_line(raw_line, window_id, loads_fn)

    # ------------------------------------------------------------------ GLFT A/B/C replay
    def _run_glft_contamination_diag(self) -> dict[str, Any]:
        """Run exact frozen `fit_physical_1tick_poisson` + `glft_coefficients` across A, B, C1, C2."""
        from numba import njit
        from glft_calibration import fit_physical_1tick_poisson, glft_coefficients
        from tokyo_l2_exchange_adapters import compute_strategy_scenario

        # Finish filling trailing mid steps
        self._advance_local_mid(STEPS_PER_DAY - 1)
        self._advance_exch_mid(STEPS_PER_DAY - 1)

        # Compute pretrade_mid (first 10 min valid local L2 mid, matching frozen workflow)
        pretrade_slice = self.local_l2_mid[:TRAIN_STEPS]
        valid_pre = pretrade_slice[np.isfinite(pretrade_slice)]
        if len(valid_pre) == 0:
            valid_pre = self.local_l2_mid[np.isfinite(self.local_l2_mid)]
        pretrade_mid_usdt = float(np.median(valid_pre) * TICK_SIZE) if len(valid_pre) > 0 else 60000.0
        scenario = compute_strategy_scenario(
            pretrade_mid_usdt, self.spec,
            target_notional_usdt=80.0, risk_aversion_per_usdt=50.0, inventory_multiple=20,
        )
        gamma_code = float(scenario["gamma_code"])
        order_qty = float(scenario["qty"])

        # Compute 100ms prev_mid & changes (local & exch)
        local_mid = self.local_l2_mid
        exch_mid = self.exch_l2_mid

        def _make_jumps(buy_max: np.ndarray, sell_min: np.ndarray, mid_arr: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
            prev_m = np.empty(STEPS_PER_DAY, dtype=np.float64)
            prev_m[0] = np.nan
            prev_m[1:] = mid_arr[:-1]
            changes = mid_arr - prev_m
            ask_j = np.where(np.isfinite(prev_m) & np.isfinite(buy_max), buy_max / TICK_SIZE - prev_m, -np.inf)
            bid_j = np.where(np.isfinite(prev_m) & np.isfinite(sell_min), prev_m - sell_min / TICK_SIZE, -np.inf)
            return bid_j, ask_j, changes

        a_bid, a_ask, loc_chg = _make_jumps(self.a_buy_max, self.a_sell_min, local_mid)
        c250_bid, c250_ask, _ = _make_jumps(self.c250_buy_max, self.c250_sell_min, local_mid)
        c500_bid, c500_ask, _ = _make_jumps(self.c500_buy_max, self.c500_sell_min, local_mid)
        c1000_bid, c1000_ask, _ = _make_jumps(self.c1000_buy_max, self.c1000_sell_min, local_mid)
        b_bid, b_ask, exch_chg = _make_jumps(self.b_exch_buy_max, self.b_exch_sell_min, exch_mid)

        @njit
        def _sweep_static(bid_arr, ask_arr, chg_arr, g_code, o_qty):
            n_cal = (STEPS_PER_DAY - TRAIN_STEPS) // UPDATE_EVERY_STEPS + 1
            out = np.full((n_cal, 9), np.nan, dtype=np.float64)
            # cols: valid, A, k, sigma, half, skew, fit_levels, crossed, extreme
            for ci in range(n_cal):
                end = TRAIN_STEPS + ci * UPDATE_EVERY_STEPS
                start = end - TRAIN_STEPS
                valid, a, k, sigma, fit_lv, crossed, extreme = fit_physical_1tick_poisson(
                    bid_arr[start:end], ask_arr[start:end], chg_arr[start:end]
                )
                out[ci, 0] = float(valid)
                out[ci, 6] = float(fit_lv)
                out[ci, 7] = float(crossed)
                out[ci, 8] = float(extreme)
                if valid == 1:
                    half, skew = glft_coefficients(a, k, sigma, g_code, o_qty)
                    if np.isfinite(half) and np.isfinite(skew) and half > 0.0 and skew > 0.0:
                        out[ci, 1] = a
                        out[ci, 2] = k
                        out[ci, 3] = sigma
                        out[ci, 4] = half
                        out[ci, 5] = skew
                    else:
                        out[ci, 0] = 0.0
            return out

        @njit
        def _sweep_causal_c2(base_bid, base_ask, chg_arr, mid_arr, late_arr, late_tgt, late_side, late_px, g_code, o_qty):
            # Strictly causal: late trade at `late_arr[j]` updates `cur_bid/cur_ask[late_tgt[j]]`
            # ONLY once calibration boundary `end > late_arr[j]`, referencing already-observed `mid_arr[tgt - 1]`.
            cur_bid = base_bid.copy()
            cur_ask = base_ask.copy()
            n_cal = (STEPS_PER_DAY - TRAIN_STEPS) // UPDATE_EVERY_STEPS + 1
            out = np.full((n_cal, 9), np.nan, dtype=np.float64)
            j = 0
            n_late = len(late_arr)
            for ci in range(n_cal):
                end = TRAIN_STEPS + ci * UPDATE_EVERY_STEPS
                start = end - TRAIN_STEPS
                while j < n_late and late_arr[j] < end:
                    tgt = late_tgt[j]
                    if tgt >= 1:
                        pm = mid_arr[tgt - 1]
                        if np.isfinite(pm):
                            ptick = late_px[j] / TICK_SIZE
                            if late_side[j] == 1:
                                jmp = ptick - pm
                                if jmp > cur_ask[tgt]:
                                    cur_ask[tgt] = jmp
                            else:
                                jmp = pm - ptick
                                if jmp > cur_bid[tgt]:
                                    cur_bid[tgt] = jmp
                    j += 1
                valid, a, k, sigma, fit_lv, crossed, extreme = fit_physical_1tick_poisson(
                    cur_bid[start:end], cur_ask[start:end], chg_arr[start:end]
                )
                out[ci, 0] = float(valid)
                out[ci, 6] = float(fit_lv)
                out[ci, 7] = float(crossed)
                out[ci, 8] = float(extreme)
                if valid == 1:
                    half, skew = glft_coefficients(a, k, sigma, g_code, o_qty)
                    if np.isfinite(half) and np.isfinite(skew) and half > 0.0 and skew > 0.0:
                        out[ci, 1] = a
                        out[ci, 2] = k
                        out[ci, 3] = sigma
                        out[ci, 4] = half
                        out[ci, 5] = skew
                    else:
                        out[ci, 0] = 0.0
            return out, cur_bid, cur_ask

        late_arr_np = np.array(self.c2_late_arrival, dtype=np.int64)
        late_tgt_np = np.array(self.c2_late_target, dtype=np.int64)
        late_side_np = np.array(self.c2_late_side, dtype=np.int8)
        late_px_np = np.array(self.c2_late_px, dtype=np.float64)
        if len(late_arr_np) > 1:
            order = np.argsort(late_arr_np, kind="mergesort")
            late_arr_np = late_arr_np[order]
            late_tgt_np = late_tgt_np[order]
            late_side_np = late_side_np[order]
            late_px_np = late_px_np[order]

        res_a = _sweep_static(a_bid, a_ask, loc_chg, gamma_code, order_qty)
        res_b = _sweep_static(b_bid, b_ask, exch_chg, gamma_code, order_qty)
        res_c250 = _sweep_static(c250_bid, c250_ask, loc_chg, gamma_code, order_qty)
        res_c500 = _sweep_static(c500_bid, c500_ask, loc_chg, gamma_code, order_qty)
        res_c1000 = _sweep_static(c1000_bid, c1000_ask, loc_chg, gamma_code, order_qty)
        res_c2, c2_bid_final, c2_ask_final = _sweep_causal_c2(
            c250_bid, c250_ask, loc_chg, local_mid,
            late_arr_np, late_tgt_np, late_side_np, late_px_np,
            gamma_code, order_qty,
        )

        # Build exact regime masks over the 17,161 5s calibration ticks
        n_cal = res_a.shape[0]
        # Track last step with delayed_ge_1s > 0
        last_del_step = -10**9
        cal_regime = np.zeros(n_cal, dtype=np.int8)
        # 0=normal_clean_600s, 1=active_backlog (delayed in last 5s),
        # 2=post_0_60s, 3=post_60_180s, 4=post_180_300s, 5=post_300_600s
        step_del = self.step_delayed_ge_1s
        del_steps = np.flatnonzero(step_del > 0)
        di = 0
        n_del = len(del_steps)
        for ci in range(n_cal):
            end = TRAIN_STEPS + ci * UPDATE_EVERY_STEPS
            while di < n_del and del_steps[di] < end:
                last_del_step = int(del_steps[di])
                di += 1
            age_steps = end - last_del_step
            if age_steps <= 50:            # <= 5s
                cal_regime[ci] = 1
            elif age_steps <= 600:         # 5..60s
                cal_regime[ci] = 2
            elif age_steps <= 1800:        # 60..180s
                cal_regime[ci] = 3
            elif age_steps <= 3000:        # 180..300s
                cal_regime[ci] = 4
            elif age_steps <= TRAIN_STEPS: # 300..600s (still inside 600s window!)
                cal_regime[ci] = 5
            else:
                cal_regime[ci] = 0

        regime_masks = {
            "all_day": np.ones(n_cal, dtype=bool),
            "normal_clean_600s": cal_regime == 0,
            "active_backlog": cal_regime == 1,
            "post_backlog_0_60s": cal_regime == 2,
            "post_backlog_60_180s": cal_regime == 3,
            "post_backlog_180_300s": cal_regime == 4,
            "post_backlog_300_600s": cal_regime == 5,
            "any_backlog_in_600s": cal_regime >= 1,
        }

        def _qstats(arr: np.ndarray) -> dict[str, Any]:
            v = arr[np.isfinite(arr)]
            if len(v) == 0:
                return {"n": 0}
            qs = np.quantile(v, [0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99])
            return {
                "n": int(len(v)),
                "mean": round(float(np.mean(v)), 6),
                "p10": round(float(qs[0]), 6),
                "p25": round(float(qs[1]), 6),
                "p50": round(float(qs[2]), 6),
                "p75": round(float(qs[3]), 6),
                "p90": round(float(qs[4]), 6),
                "p95": round(float(qs[5]), 6),
                "p99": round(float(qs[6]), 6),
            }

        def _jump_summary(bid_j: np.ndarray, ask_j: np.ndarray, mask_step: np.ndarray) -> dict[str, Any]:
            out_j: dict[str, Any] = {}
            for name, arr in (("bid_side_sell_trades", bid_j), ("ask_side_buy_trades", ask_j)):
                sub = arr[mask_step]
                fin = sub[np.isfinite(sub)]
                ge_half = fin[fin >= 0.5 - 1e-7]
                in_grid = ge_half[ge_half < 34.5]
                out_grid = ge_half[ge_half >= 34.5]
                n_ge = int(len(ge_half))
                if n_ge > 0:
                    qs = np.quantile(ge_half, [0.50, 0.90, 0.95, 0.99])
                    qdict = {
                        "p50": round(float(qs[0]), 3),
                        "p90": round(float(qs[1]), 3),
                        "p95": round(float(qs[2]), 3),
                        "p99": round(float(qs[3]), 3),
                        "max": round(float(np.max(ge_half)), 3),
                    }
                else:
                    qdict = {}
                out_j[name] = {
                    "bins_with_trade": int(len(fin)),
                    "bins_ge_0_5_ticks": n_ge,
                    "in_grid_0_5_to_34_5": int(len(in_grid)),
                    "out_of_grid_ge_34_5": int(len(out_grid)),
                    "in_grid_share": round(len(in_grid) / max(1, n_ge), 6),
                    "out_of_grid_share": round(len(out_grid) / max(1, n_ge), 6),
                    "jump_ticks_ge_0_5": qdict,
                }
            return out_j

        # Step-level masks for jump distributions (all_day, normal_step, active_backlog_step)
        step_all = np.ones(STEPS_PER_DAY, dtype=bool)
        step_backlog = step_del > 0
        step_normal = ~step_backlog

        paths_cal = {
            "A_existing_engine": res_a,
            "B_expost_event_time_ref": res_b,
            "C1_drop_250ms": res_c250,
            "C1_drop_500ms": res_c500,
            "C1_drop_1000ms": res_c1000,
            "C2_causal_rebucket": res_c2,
        }
        paths_jumps = {
            "A_existing_engine": (a_bid, a_ask),
            "B_expost_event_time_ref": (b_bid, b_ask),
            "C1_drop_250ms": (c250_bid, c250_ask),
            "C1_drop_500ms": (c500_bid, c500_ask),
            "C1_drop_1000ms": (c1000_bid, c1000_ask),
            "C2_causal_rebucket": (c2_bid_final, c2_ask_final),
        }

        jump_distributions: dict[str, Any] = {}
        for pname, (bj, aj) in paths_jumps.items():
            jump_distributions[pname] = {
                "all_day": _jump_summary(bj, aj, step_all),
                "normal_steps": _jump_summary(bj, aj, step_normal),
                "delayed_ge_1s_steps": _jump_summary(bj, aj, step_backlog),
            }

        calibration_by_path_and_regime: dict[str, Any] = {}
        for pname, mat in paths_cal.items():
            p_out: dict[str, Any] = {}
            for rname, rmask in regime_masks.items():
                n_att = int(np.sum(rmask))
                if n_att == 0:
                    p_out[rname] = {"attempts": 0}
                    continue
                sub = mat[rmask]
                sub_b = res_b[rmask]
                v_mask = sub[:, 0] == 1.0
                n_val = int(np.sum(v_mask))
                crossed = sub[:, 7]
                extreme = sub[:, 8]
                ext_share = np.where(crossed > 0, extreme / crossed, np.nan)
                entry: dict[str, Any] = {
                    "attempts": n_att,
                    "valid_count": n_val,
                    "reject_count": n_att - n_val,
                    "valid_rate": round(n_val / n_att, 6),
                    "fit_levels_mean": round(float(np.nanmean(sub[:, 6])), 3),
                    "crossed_mean": round(float(np.nanmean(crossed)), 2),
                    "extreme_mean": round(float(np.nanmean(extreme)), 2),
                    "extreme_share_mean": round(float(np.nanmean(ext_share)), 6) if np.any(np.isfinite(ext_share)) else None,
                    "A": _qstats(sub[v_mask, 1]),
                    "k": _qstats(sub[v_mask, 2]),
                    "sigma": _qstats(sub[v_mask, 3]),
                    "half_spread_ticks": _qstats(sub[v_mask, 4]),
                    "skew_ticks": _qstats(sub[v_mask, 5]),
                }
                # Paired distortion vs Ex-Post Reference B
                if pname != "B_expost_event_time_ref":
                    both = v_mask & (sub_b[:, 0] == 1.0)
                    nb = int(np.sum(both))
                    if nb > 0:
                        dist_dict: dict[str, Any] = {"paired_valid_n": nb}
                        for col_i, cname in ((1, "A"), (2, "k"), (3, "sigma"), (4, "half_spread_ticks"), (5, "skew_ticks")):
                            xv = sub[both, col_i]
                            bv = sub_b[both, col_i]
                            rel = (xv - bv) / np.where(np.abs(bv) > 1e-12, bv, np.nan)
                            abs_rel = np.abs(rel)
                            fin = np.isfinite(rel)
                            if np.any(fin):
                                rv = rel[fin]
                                av = abs_rel[fin]
                                dist_dict[cname] = {
                                    "signed_rel_median": round(float(np.median(rv)), 5),
                                    "signed_rel_mean": round(float(np.mean(rv)), 5),
                                    "abs_rel_median": round(float(np.median(av)), 5),
                                    "abs_rel_p90": round(float(np.quantile(av, 0.90)), 5),
                                    "share_abs_gt_10pct": round(float(np.mean(av > 0.10)), 5),
                                    "share_abs_gt_25pct": round(float(np.mean(av > 0.25)), 5),
                                    "share_abs_gt_50pct": round(float(np.mean(av > 0.50)), 5),
                                }
                        entry["distortion_vs_B_expost"] = dist_dict
                p_out[rname] = entry
            calibration_by_path_and_regime[pname] = p_out

        # Compact 1-minute time series (1430 minutes from 00:10Z..24:00Z, 12 calib ticks/min)
        # Stores median per minute for A, B, C1_500ms, C2 so figures can plot exact intraday dynamics
        min_series = {
            "minute_utc_idx": [],
            "delayed_trades_ge_1s": [],
            "max_lat_ms": [],
            "A_half": [], "B_half": [], "C1_500_half": [], "C2_half": [],
            "A_k": [], "B_k": [], "C1_500_k": [], "C2_k": [],
            "A_A": [], "B_A": [], "C1_500_A": [], "C2_A": [],
            "A_extreme": [], "B_extreme": [], "A_valid_rate": [], "B_valid_rate": [],
        }
        for m in range(10, 1440):
            s0 = m * 600
            s1 = min(STEPS_PER_DAY, (m + 1) * 600)
            c0 = max(0, (s0 - TRAIN_STEPS) // UPDATE_EVERY_STEPS)
            c1 = min(n_cal, (s1 - TRAIN_STEPS) // UPDATE_EVERY_STEPS)
            if c1 <= c0:
                continue
            min_series["minute_utc_idx"].append(m)
            min_series["delayed_trades_ge_1s"].append(int(np.sum(step_del[s0:s1])))
            min_series["max_lat_ms"].append(round(float(np.max(self.step_max_lat_ms[s0:s1])), 1))

            def _med(mat: np.ndarray, col: int) -> float | None:
                v = mat[c0:c1, col]
                v = v[np.isfinite(v)]
                return round(float(np.median(v)), 4) if len(v) > 0 else None

            min_series["A_half"].append(_med(res_a, 4))
            min_series["B_half"].append(_med(res_b, 4))
            min_series["C1_500_half"].append(_med(res_c500, 4))
            min_series["C2_half"].append(_med(res_c2, 4))
            min_series["A_k"].append(_med(res_a, 2))
            min_series["B_k"].append(_med(res_b, 2))
            min_series["C1_500_k"].append(_med(res_c500, 2))
            min_series["C2_k"].append(_med(res_c2, 2))
            min_series["A_A"].append(_med(res_a, 1))
            min_series["B_A"].append(_med(res_b, 1))
            min_series["C1_500_A"].append(_med(res_c500, 1))
            min_series["C2_A"].append(_med(res_c2, 1))
            min_series["A_extreme"].append(_med(res_a, 8))
            min_series["B_extreme"].append(_med(res_b, 8))
            min_series["A_valid_rate"].append(round(float(np.mean(res_a[c0:c1, 0] == 1.0)), 4))
            min_series["B_valid_rate"].append(round(float(np.mean(res_b[c0:c1, 0] == 1.0)), 4))

        return {
            "scenario": scenario,
            "c2_late_trades_rebucketed": int(len(late_arr_np)),
            "regime_tick_counts": {k: int(np.sum(m)) for k, m in regime_masks.items()},
            "jump_distributions": jump_distributions,
            "calibration_by_path_and_regime": calibration_by_path_and_regime,
            "minute_series": min_series,
        }

    # ------------------------------------------------------------------ Finalize day report
    def finalize(self) -> dict[str, Any]:
        # Flush open states
        if self._cur_trade_ep is not None:
            self.trade_episodes.append(self._cur_trade_ep)
            self._cur_trade_ep = None
        if self._cur_multi_ep is not None:
            self.multi_ch_episodes.append(self._cur_multi_ep)
            self._cur_multi_ep = None
        self.bbo_l2_tracker.close(self.day_end_ns, "end_of_day")
        if self._open_depth_unavail is not None:
            u = self._open_depth_unavail
            u["end_wall_ns"] = self.day_end_ns
            u["duration_ms"] = round((self.day_end_ns - u["start_wall_ns"]) / MS_NS, 2)
            u["start_utc"] = _ns_to_utc(u["start_wall_ns"])
            u["end_utc"] = _ns_to_utc(self.day_end_ns)
            u["unclosed_at_eod"] = True
            self.depth_unavail_windows.append(u)
            self._open_depth_unavail = None

        t_cal = time.time()
        glft_diag = self._run_glft_contamination_diag()
        cal_elapsed_s = round(time.time() - t_cal, 2)

        # Link Gate trade ID gaps to trade backlog episodes
        ep_gaps: list[list[dict[str, Any]]] = [[] for _ in self.trade_episodes]
        gaps_inside_ep = 0
        gaps_near_30s = 0
        gaps_outside = 0
        slots_inside_ep = 0
        slots_near_30s = 0
        slots_outside = 0
        for g in self.trade_id_gaps:
            w = g["wall_ns"]
            best_i = -1
            best_dist = math.inf
            inside = False
            for idx, ep in enumerate(self.trade_episodes):
                if ep["start_wall_ns"] <= w <= ep["end_wall_ns"]:
                    best_i = idx
                    best_dist = 0.0
                    inside = True
                    break
                d = min(abs(w - ep["start_wall_ns"]), abs(w - ep["end_wall_ns"])) / NS
                if d < best_dist:
                    best_dist = d
                    best_i = idx
            g["in_backlog_episode"] = inside
            g["nearest_episode_idx"] = best_i if best_i >= 0 else None
            g["dist_to_nearest_episode_s"] = round(best_dist, 3) if math.isfinite(best_dist) else None
            if inside:
                gaps_inside_ep += 1
                slots_inside_ep += g["missing_slots"]
                ep = self.trade_episodes[best_i]
                span = max(1, ep["end_wall_ns"] - ep["start_wall_ns"])
                g["phase_in_episode"] = round((w - ep["start_wall_ns"]) / span, 4)
                ep_gaps[best_i].append(g)
            elif best_dist <= 30.0:
                gaps_near_30s += 1
                slots_near_30s += g["missing_slots"]
                g["phase_in_episode"] = None
            else:
                gaps_outside += 1
                slots_outside += g["missing_slots"]
                g["phase_in_episode"] = None

        # Format BTC trade episodes (3.1)
        formatted_trade_eps: list[dict[str, Any]] = []
        for idx, ep in enumerate(self.trade_episodes):
            s_sec = max(0, int((ep["start_wall_ns"] - self.day_start_ns) // NS))
            e_sec = min(86399, int((ep["end_wall_ns"] - self.day_start_ns) // NS))
            conc_bbo_max = max((self.sec_buckets[s]["bbo_max"] for s in range(s_sec, e_sec + 1) if s in self.sec_buckets), default=0.0)
            conc_l2_max = max((self.sec_buckets[s]["l2_max"] for s in range(s_sec, e_sec + 1) if s in self.sec_buckets), default=0.0)
            rec_s = (
                round((ep["first_lt100_after_ns"] - ep["end_wall_ns"]) / NS, 3)
                if ep["first_lt100_after_ns"] is not None else None
            )
            linked = ep_gaps[idx]
            formatted_trade_eps.append({
                "episode_idx": idx,
                "start_wall_ns": ep["start_wall_ns"],
                "start_utc": _ns_to_utc(ep["start_wall_ns"]),
                "end_wall_ns": ep["end_wall_ns"],
                "end_utc": _ns_to_utc(ep["end_wall_ns"]),
                "local_duration_s": round((ep["end_wall_ns"] - ep["start_wall_ns"]) / NS, 3),
                "event_start_ms": ep["event_start_ms"],
                "event_start_utc": _ms_to_utc(ep["event_start_ms"]),
                "event_end_ms": ep["event_end_ms"],
                "event_end_utc": _ms_to_utc(ep["event_end_ms"]),
                "event_span_s": round((ep["event_end_ms"] - ep["event_start_ms"]) / 1000.0, 3),
                "peak_utc": _ns_to_utc(ep["peak_wall_ns"]),
                "onset_to_peak_s": round((ep["peak_wall_ns"] - ep["start_wall_ns"]) / NS, 3),
                "peak_to_end_s": round((ep["end_wall_ns"] - ep["peak_wall_ns"]) / NS, 3),
                "recovery_to_lt100ms_s": rec_s,
                "peak_total_ms": round(ep["peak_total_ms"], 2),
                "peak_exch_internal_ms": round(ep["peak_exch_ms"], 2) if ep["peak_exch_ms"] is not None else None,
                "peak_net_recv_ms": round(ep["peak_net_ms"], 2) if ep["peak_net_ms"] is not None else None,
                "trades_ge_1s": ep["trades_ge_1s"],
                "trades_all_during_window": ep["trades_all"],
                "notional_ge_1s_usdt": round(ep["notional_ge_1s"], 2),
                "notional_all_usdt": round(ep["notional_all"], 2),
                "total_lat_dist": ep["tot_hist"].summary(),
                "exch_lag_dist": ep["exch_hist"].summary(),
                "net_lag_dist": ep["net_hist"].summary(),
                "max_batch_len": ep["max_batch_len"],
                "peak_trades_per_sec": max(ep["sec_counts"].values()) if ep["sec_counts"] else 0,
                "tid_non_mono": ep["tid_non_mono"],
                "exch_ms_non_mono": ep["exch_non_mono"],
                "concurrent_bbo_max_ms": round(conc_bbo_max, 2),
                "concurrent_l2_max_ms": round(conc_l2_max, 2),
                "linked_tid_gap_events": len(linked),
                "linked_tid_missing_slots": sum(g["missing_slots"] for g in linked),
                "linked_tid_gap_phases": [g["phase_in_episode"] for g in linked[:20]],
            })

        # Top-5 severest trade episodes 1-second drain/recovery traces
        top5_eps = sorted(formatted_trade_eps, key=lambda x: x["peak_total_ms"], reverse=True)[:5]
        top5_traces: list[dict[str, Any]] = []
        for ep in top5_eps:
            s0 = max(0, int((ep["start_wall_ns"] - self.day_start_ns) // NS) - 5)
            s1 = min(86399, int((ep["end_wall_ns"] - self.day_start_ns) // NS) + 15)
            rows = []
            for s in range(s0, s1 + 1):
                b = self.sec_buckets.get(s)
                if b is not None:
                    rows.append({
                        "sec_utc": _ns_to_utc(self.day_start_ns + s * NS),
                        "rel_s": s - int((ep["start_wall_ns"] - self.day_start_ns) // NS),
                        "tr_n": b["tr_n"],
                        "tr_notional_usdt": round(b["tr_notional"], 1),
                        "tr_tot_max_ms": round(b["tr_tot_max"], 1),
                        "tr_exch_max_ms": round(b["tr_exch_max"], 1) if b["tr_exch_max"] > -1e8 else None,
                        "tr_net_max_ms": round(b["tr_net_max"], 1) if b["tr_net_max"] > -1e8 else None,
                        "tr_batch_max": b["tr_batch_max"],
                        "tid_gaps": b["tid_gaps"],
                        "bbo_max_ms": round(b["bbo_max"], 1),
                        "l2_max_ms": round(b["l2_max"], 1),
                    })
            top5_traces.append({
                "episode_idx": ep["episode_idx"],
                "start_utc": ep["start_utc"],
                "peak_total_ms": ep["peak_total_ms"],
                "sec_trace": rows[:300],
            })

        # Format multi-channel latency episodes (especially for Bitget 4.2)
        formatted_multi_eps: list[dict[str, Any]] = []
        for idx, ep in enumerate(self.multi_ch_episodes):
            s_ns = ep["start_wall_ns"]
            e_ns = ep["end_wall_ns"]
            near_meta = [
                m for m in self.meta_events
                if (s_ns - 10 * NS) <= m["wall_ns"] <= (e_ns + 10 * NS)
            ]
            # Channel recovery ordering
            rec_pairs = [
                (ch, t_ns) for ch, t_ns in ep["recovered_ns"].items() if t_ns is not None
            ]
            rec_pairs.sort(key=lambda x: x[1])
            rec_order = [ch for ch, _ in rec_pairs]
            rec_offsets_ms = {
                ch: round((t_ns - ep["peak_wall_ns"]) / MS_NS, 2) for ch, t_ns in rec_pairs
            }
            p_ex = ep["peak_exch_ms"]
            p_net = ep["peak_net_ms"]
            if p_ex is not None and p_net is not None:
                dom = "exchange_internal_push_lag" if p_ex > p_net else "network_or_recv_lag"
            else:
                dom = "unknown"
            formatted_multi_eps.append({
                "episode_idx": idx,
                "start_wall_ns": s_ns,
                "start_utc": _ns_to_utc(s_ns),
                "end_wall_ns": e_ns,
                "end_utc": _ns_to_utc(e_ns),
                "duration_s": round((e_ns - s_ns) / NS, 3),
                "peak_utc": _ns_to_utc(ep["peak_wall_ns"]),
                "peak_ch": ep["peak_ch"],
                "peak_total_ms": round(ep["peak_total_ms"], 2),
                "peak_exch_internal_ms": round(p_ex, 2) if p_ex is not None else None,
                "peak_net_recv_ms": round(p_net, 2) if p_net is not None else None,
                "dominant_cause": dom,
                "peak_by_ch_ms": {k: round(v, 2) for k, v in ep["peak_by_ch"].items()},
                "exch_max_by_ch_ms": {k: (round(v, 2) if v > -1e8 else None) for k, v in ep["exch_max_by_ch"].items()},
                "net_max_by_ch_ms": {k: (round(v, 2) if v > -1e8 else None) for k, v in ep["net_max_by_ch"].items()},
                "msgs_ge_1s_by_ch": dict(ep["msgs_ge_1s"]),
                "recovery_order": rec_order,
                "recovery_after_peak_ms": rec_offsets_ms,
                "near_meta_count": len(near_meta),
                "near_meta_events": near_meta[:10],
            })

        # Annotate BBO/L2 >=1s episodes with backlog & META overlap
        div_eps = self.bbo_l2_tracker.episodes_ge_1s
        for dep in div_eps:
            ds, de = dep["start_wall_ns"], dep["end_wall_ns"]
            dep["overlaps_trade_backlog_ge_1s"] = any(
                not (ep["end_wall_ns"] < ds or ep["start_wall_ns"] > de)
                for ep in formatted_trade_eps
            )
            dep["near_meta_10s"] = [
                f"{m['event']}:{m['reason']}" for m in self.meta_events
                if (ds - 10 * NS) <= m["wall_ns"] <= (de + 10 * NS)
            ][:5]

        return {
            "schema": "tokyo_l2_cross_exchange_6_2_admission_diag_v1",
            "exchange": self.exchange,
            "date_utc": self.date_utc,
            "symbol": "BTC",
            "backtest_executed": False,
            "readonly_raw_archive": True,
            "resource_accounting": {
                "partitions_scanned": self.partitions_scanned,
                "compressed_bytes_downloaded": self.bytes_downloaded,
                "total_lines_scanned": self.total_lines,
                "meta_lines_decoded": self.meta_lines,
                "btc_data_lines_decoded": self.btc_data_lines,
                "calib_elapsed_s": cal_elapsed_s,
                "peak_rss_mb": _peak_rss_mb(),
            },
            "btc_trade_summary": {
                "valid_trades": self.valid_trades,
                "dup_trades_skipped": self.dup_trades_skipped,
                "total_notional_usdt": round(self.total_notional_usdt, 2),
                "total_lat_ms": self.trade_tot_hist.summary(),
                "exch_internal_lag_ms": self.trade_exch_hist.summary(),
                "net_recv_lag_ms": self.trade_net_hist.summary(),
                "bbo_total_lat_ms": self.bbo_tot_hist.summary(),
                "l2_total_lat_ms": self.l2_tot_hist.summary(),
                "tid_non_mono": self.tid_non_mono,
                "exch_ms_non_mono": self.exch_ms_non_mono,
            },
            "trade_backlog_episodes": {
                "count": len(formatted_trade_eps),
                "total_delayed_trades_ge_1s": sum(e["trades_ge_1s"] for e in formatted_trade_eps),
                "total_delayed_notional_ge_1s_usdt": round(sum(e["notional_ge_1s_usdt"] for e in formatted_trade_eps), 2),
                "total_local_duration_s": round(sum(e["local_duration_s"] for e in formatted_trade_eps), 2),
                "episodes": formatted_trade_eps,
                "top5_drain_traces": top5_traces,
            },
            "trade_id_gap_linkage": {
                "total_gap_events": len(self.trade_id_gaps),
                "total_missing_slots": sum(g["missing_slots"] for g in self.trade_id_gaps),
                "inside_backlog_episode_events": gaps_inside_ep,
                "inside_backlog_episode_slots": slots_inside_ep,
                "near_30s_backlog_events": gaps_near_30s,
                "near_30s_backlog_slots": slots_near_30s,
                "outside_backlog_events": gaps_outside,
                "outside_backlog_slots": slots_outside,
                "gap_events": self.trade_id_gaps,
            },
            "multi_channel_latency_episodes": {
                "count": len(formatted_multi_eps),
                "episodes": formatted_multi_eps,
            },
            "post_reconnect_backfill": self.post_reconnect_backfill,
            "depth_unavailable_windows": self.depth_unavail_windows,
            "meta_events_count": len(self.meta_events),
            "meta_events": self.meta_events,
            "bitget_wire_audit": {
                "rpi_4state": dict(self.rpi_4state),
                "books1_audit": self.books1_audit,
                "books50_audit": {
                    **self.books50_audit,
                    "delta_to_raw_row_ratio": (
                        round(
                            self.books50_audit["diff_hbt_rows_if_delta"]
                            / max(1, self.books50_audit["raw_hbt_rows_clear_plus_snap"]),
                            4,
                        )
                        if self.exchange == "bitget_v3" else None
                    ),
                },
            },
            "bbo_l2_divergence_forensics": {
                "episodes_ge_250ms_count": self.bbo_l2_tracker.episodes_ge_250ms_count,
                "ghost_cross_ge_250ms_count": self.bbo_l2_tracker.ghost_cross_ge_250ms_count,
                "episodes_ge_1s_count": len(div_eps),
                "episodes_ge_1s": div_eps,
            },
            "glft_intensity_contamination": glft_diag,
        }


def _run_one_day(task_spec: dict[str, Any]) -> dict[str, Any]:
    _ensure_sys_path()
    import hourly_incremental_qa as archive
    from tokyo_l2_bt_fetch import _safe_rel, day_start_s

    exchange = str(task_spec["exchange"])
    date_utc = str(task_spec["date_utc"])
    out_dir = Path(task_spec["out_dir"])
    collector_cfg = json.loads(Path(task_spec["collector_config"]).read_text(encoding="utf-8"))
    run_id = str(task_spec.get("run_id") or "")
    batch_windows = int(task_spec.get("batch_windows", 8))
    download_workers = int(task_spec.get("download_workers", 4))

    t0 = time.time()
    work_dir = DIAG_SCRATCH / f"{exchange}_{date_utc}_{os.getpid()}"
    raw_stage = work_dir / "raw_stage"
    raw_stage.mkdir(parents=True, exist_ok=True)

    try:
        d_start_s = day_start_s(date_utc)
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            REMOTE, collector_cfg, since_date=date_utc, since_start_s=d_start_s,
            run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
        chosen = sorted(
            [c for c in candidates if c["exchange"] == exchange and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )
        if len(chosen) != 96:
            raise RuntimeError(f"expected 96 {exchange} partitions for {date_utc}, found {len(chosen)}")

        scanner = SinglePassAdmissionScanner(exchange, date_utc)
        dl_s = 0.0
        sc_s = 0.0

        def download_one(c: dict[str, Any]) -> tuple[dict[str, Any], Path]:
            rel_d = _safe_rel(c["source_data"], "raw")
            dpath = raw_stage / rel_d
            dpath.parent.mkdir(parents=True, exist_ok=True)
            archive._download_with_retry(REMOTE, str(rel_d), dpath, retries=3, sleeper=time.sleep)
            return c, dpath

        for b_idx in range(0, len(chosen), batch_windows):
            batch = chosen[b_idx : b_idx + batch_windows]
            t_dl = time.time()
            with ThreadPoolExecutor(max_workers=download_workers) as pool:
                downloaded = list(pool.map(download_one, batch))
            dl_s += time.time() - t_dl
            downloaded.sort(key=lambda x: str(x[0]["window_id"]))

            t_sc = time.time()
            for cand, dpath in downloaded:
                try:
                    scanner.scan_partition(dpath, str(cand["window_id"]))
                finally:
                    if dpath.exists():
                        dpath.unlink()
            sc_s += time.time() - t_sc
            done_n = b_idx + len(batch)
            if done_n % 24 == 0 or done_n == len(chosen):
                print(
                    f"DIAG_6_2_PROGRESS {exchange} {date_utc} windows={done_n}/{len(chosen)} "
                    f"dl_s={dl_s:.1f} scan_s={sc_s:.1f} lines={scanner.total_lines:,} "
                    f"btc_lines={scanner.btc_data_lines:,} trades={scanner.valid_trades:,}",
                    flush=True,
                )

        report = scanner.finalize()
        report["run_id"] = run_id or index_run_id
        report["timing"] = {
            "download_elapsed_s": round(dl_s, 2),
            "scan_elapsed_s": round(sc_s, 2),
            "calib_elapsed_s": report["resource_accounting"]["calib_elapsed_s"],
            "total_elapsed_s": round(time.time() - t0, 2),
        }
        out_path = out_dir / f"cross_ex_6_2_{exchange}_{date_utc}.json"
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return {
            "exchange": exchange,
            "date_utc": date_utc,
            "status": "ok",
            "report_file": out_path.name,
            "partitions_scanned": report["resource_accounting"]["partitions_scanned"],
            "compressed_bytes_downloaded": report["resource_accounting"]["compressed_bytes_downloaded"],
            "total_lines_scanned": report["resource_accounting"]["total_lines_scanned"],
            "btc_valid_trades": report["btc_trade_summary"]["valid_trades"],
            "trade_backlog_episodes": report["trade_backlog_episodes"]["count"],
            "multi_ch_latency_episodes": report["multi_channel_latency_episodes"]["count"],
            "bbo_l2_div_ge_1s": report["bbo_l2_divergence_forensics"]["episodes_ge_1s_count"],
            "tid_gap_events": report["trade_id_gap_linkage"]["total_gap_events"],
            "elapsed_s": report["timing"]["total_elapsed_s"],
            "peak_rss_mb": report["resource_accounting"]["peak_rss_mb"],
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only Section 6.2 cross-exchange BTC admission diagnostic")
    ap.add_argument("--exchange", required=True, choices=sorted(ALLOWED_EXCHANGES))
    ap.add_argument("--dates", nargs="+", required=True)
    ap.add_argument("--collector-config", default=str(DEFAULT_COLLECTOR_CONFIG))
    ap.add_argument("--run-id", default="trial15_20261122T0745Z")
    ap.add_argument("--out-dir", default=str(WORK))
    ap.add_argument("--day-workers", type=int, default=2)
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=4)
    args = ap.parse_args(argv)

    bad_dates = [d for d in args.dates if d not in ALLOWED_DATES]
    if bad_dates:
        raise SystemExit(f"Forbidden/unsupported dates {bad_dates}; allowed: {sorted(ALLOWED_DATES)}")

    _ensure_sys_path()
    from raw_data_audit import setup_audit_env

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary: dict[str, Any] = {
        "task": "tokyo_l2_cross_exchange_6_2_admission_diag",
        "exchange": args.exchange,
        "backtest_executed": False,
        "readonly_raw_archive": True,
        "holdout_2026_11_30_blocked": True,
        "dates": list(args.dates),
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "items": [],
        "failed_items": [],
    }
    summary["setup"] = setup_audit_env()

    specs = [
        {
            "exchange": args.exchange,
            "date_utc": d,
            "out_dir": str(out_dir),
            "collector_config": args.collector_config,
            "run_id": args.run_id,
            "batch_windows": args.batch_windows,
            "download_workers": args.download_workers,
        }
        for d in args.dates
    ]

    ctx = multiprocessing.get_context("spawn")
    with ProcessPoolExecutor(max_workers=min(args.day_workers, len(specs)), mp_context=ctx) as pool:
        futs = {pool.submit(_run_one_day, sp): sp["date_utc"] for sp in specs}
        for fut in as_completed(futs):
            d = futs[fut]
            try:
                res = fut.result()
                summary["items"].append(res)
            except Exception as exc:
                summary["failed_items"].append({
                    "date_utc": d,
                    "error": f"{type(exc).__name__}: {exc}",
                    "trace": traceback.format_exc()[-1500:],
                })

    summary["items"].sort(key=lambda x: x["date_utc"])
    summary["total_compressed_bytes_downloaded"] = sum(
        int(x.get("compressed_bytes_downloaded") or 0) for x in summary["items"]
    )
    summary["total_partitions_scanned"] = sum(
        int(x.get("partitions_scanned") or 0) for x in summary["items"]
    )
    summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    summary["status"] = "complete" if not summary["failed_items"] else "failed"
    summary_path = out_dir / f"cross_ex_6_2_{args.exchange}_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
    return 0 if not summary["failed_items"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
