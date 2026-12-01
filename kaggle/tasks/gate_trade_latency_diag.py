#!/usr/bin/env python3
"""Read-only diagnostic Kaggle task for Gate `futures.trades` long-tail latency.

Downloads and streams Gate `.tsv.zst` partitions for specified dates (within
2026-11-23..2026-11-29 UTC only), decomposes latency into:
  - total_lat_ms         = (recv_wall_ns - create_time_ms * 1e6) / 1e6
  - exch_internal_lag_ms = outer_time_ms - create_time_ms
  - net_recv_lag_ms      = (recv_wall_ns - outer_time_ms * 1e6) / 1e6
compares concurrent `futures.book_ticker` (BBO) and `futures.obu` (L2) latency
in the same 1-minute UTC buckets, detects high-latency episodes, checks batch
size / trade_id / timestamp monotonicity, and tests whether delayed trade prices
align with the BBO at `create_time_ms` vs `recv_wall_ns`.

Strict boundaries:
  - Read-only access to raw archive (`[qa]` / `scope=drive.readonly`).
  - Hard-blocks dates >= 2026-11-30.
  - Deletes each `.tsv.zst` immediately after scanning.
  - Writes compact diagnostic JSON summaries only (no raw dumps, no credentials).
  - Never modifies QA rules, cache storage, or executes any strategy backtest.
"""
from __future__ import annotations

import argparse
from collections import deque
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time
import traceback
from typing import Any

WORK = Path("/kaggle/working")
REMOTE = "qa:"
CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
DEFAULT_COLLECTOR_CONFIG = CODE / "collector" / "specs" / "config.trial_15m.json"
DIAG_SCRATCH = Path("/tmp/tokyo_l2_gate_latency_diag")

ALLOWED_DATES = frozenset({
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
})
ALL_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")
MS_NS = 1_000_000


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
    sec, rem = divmod(int(ns), 1_000_000_000)
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{rem:09d}Z"


def _norm_gate_symbol(raw: Any) -> str | None:
    if not raw:
        return None
    s = str(raw).upper()
    if s.startswith("OB."):
        parts = s.split(".")
        if len(parts) >= 2:
            s = parts[1]
    if s.endswith("_USDT"):
        s = s[:-5]
    elif s.endswith("USDT"):
        s = s[:-4]
    return s if s in ALL_SYMBOLS else None


class CompactQuantileTracker:
    """Exact-range piecewise linear histogram for fast streaming quantiles (ms)."""

    # Piecewise edges (ms): negative bucket + dense near 0 + wider up to 300s
    EDGES = (
        -10000.0, -1000.0, -100.0, -10.0, -1.0, 0.0,
        1.0, 2.0, 3.0, 5.0, 8.0, 10.0, 15.0, 20.0, 30.0, 50.0, 75.0, 100.0,
        150.0, 200.0, 300.0, 500.0, 750.0, 1000.0,
        1500.0, 2000.0, 3000.0, 5000.0, 7500.0, 10000.0,
        15000.0, 20000.0, 30000.0, 45000.0, 60000.0, 90000.0, 120000.0, 300000.0,
    )

    def __init__(self) -> None:
        self.count = 0
        self.total = 0.0
        self.min_v = math.inf
        self.max_v = -math.inf
        self.neg_count = 0
        self.ge_100 = 0
        self.ge_1000 = 0
        self.ge_5000 = 0
        self.ge_10000 = 0
        self.ge_30000 = 0
        self.ge_60000 = 0
        self.bins = [0] * (len(self.EDGES) + 1)

    def add(self, v: float) -> None:
        self.count += 1
        self.total += v
        if v < self.min_v:
            self.min_v = v
        if v > self.max_v:
            self.max_v = v
        if v < 0.0:
            self.neg_count += 1
        if v >= 100.0:
            self.ge_100 += 1
            if v >= 1000.0:
                self.ge_1000 += 1
                if v >= 5000.0:
                    self.ge_5000 += 1
                    if v >= 10000.0:
                        self.ge_10000 += 1
                        if v >= 30000.0:
                            self.ge_30000 += 1
                            if v >= 60000.0:
                                self.ge_60000 += 1
        # Binary search bin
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
            "mean_ms": round(self.total / c, 3),
            "min_ms": round(self.min_v, 3),
            "p50_ms": self.quantile(0.50),
            "p95_ms": self.quantile(0.95),
            "p99_ms": self.quantile(0.99),
            "max_ms": round(self.max_v, 3),
            "neg_count": self.neg_count,
            "ge_100ms": self.ge_100,
            "ge_1s": self.ge_1000,
            "ge_5s": self.ge_5000,
            "ge_10s": self.ge_10000,
            "ge_30s": self.ge_30000,
            "ge_60s": self.ge_60000,
            "ge_1s_ratio": round(self.ge_1000 / c, 6),
            "ge_10s_ratio": round(self.ge_10000 / c, 6),
        }


class PriceAlignStats:
    """Track trade price alignment against BBO at recv_wall_ns vs create_time_ms."""

    def __init__(self) -> None:
        self.n = 0
        self.hist_available = 0
        self.inside_recv_bbo = 0
        self.inside_hist_bbo = 0
        self.closer_to_hist = 0
        self.closer_to_recv = 0
        self.equal_dist = 0
        self.recv_bps = CompactQuantileTracker()
        self.hist_bps = CompactQuantileTracker()

    def record(
        self,
        trade_px: float,
        recv_bbo: tuple[float, float] | None,
        hist_bbo: tuple[float, float] | None,
    ) -> tuple[float | None, float | None]:
        self.n += 1
        d_recv: float | None = None
        d_hist: float | None = None
        if recv_bbo is not None:
            rb, ra = recv_bbo
            rmid = 0.5 * (rb + ra)
            if rmid > 0:
                d_recv = abs(trade_px - rmid) / rmid * 10000.0
                self.recv_bps.add(d_recv)
            if rb <= trade_px <= ra:
                self.inside_recv_bbo += 1
        if hist_bbo is not None:
            self.hist_available += 1
            hb, ha = hist_bbo
            hmid = 0.5 * (hb + ha)
            if hmid > 0:
                d_hist = abs(trade_px - hmid) / hmid * 10000.0
                self.hist_bps.add(d_hist)
            if hb <= trade_px <= ha:
                self.inside_hist_bbo += 1
        if d_recv is not None and d_hist is not None:
            if d_hist + 1e-6 < d_recv:
                self.closer_to_hist += 1
            elif d_recv + 1e-6 < d_hist:
                self.closer_to_recv += 1
            else:
                self.equal_dist += 1
        return d_recv, d_hist

    def summary(self) -> dict[str, Any]:
        if self.n == 0:
            return {"count": 0}
        both = self.closer_to_hist + self.closer_to_recv + self.equal_dist
        return {
            "count": self.n,
            "hist_bbo_available": self.hist_available,
            "inside_recv_bbo_ratio": round(self.inside_recv_bbo / self.n, 5),
            "inside_hist_bbo_ratio": round(self.inside_hist_bbo / max(1, self.hist_available), 5),
            "closer_to_create_time_bbo_ratio": round(self.closer_to_hist / max(1, both), 5),
            "closer_to_recv_time_bbo_ratio": round(self.closer_to_recv / max(1, both), 5),
            "equal_dist_ratio": round(self.equal_dist / max(1, both), 5),
            "dist_to_recv_bbo_bps": {
                "mean": self.recv_bps.summary().get("mean_ms"),
                "p50": self.recv_bps.quantile(0.50),
                "p95": self.recv_bps.quantile(0.95),
                "p99": self.recv_bps.quantile(0.99),
                "max": self.recv_bps.summary().get("max_ms"),
            },
            "dist_to_create_time_bbo_bps": {
                "mean": self.hist_bps.summary().get("mean_ms"),
                "p50": self.hist_bps.quantile(0.50),
                "p95": self.hist_bps.quantile(0.95),
                "p99": self.hist_bps.quantile(0.99),
                "max": self.hist_bps.summary().get("max_ms"),
            },
        }


class GateDayLatencyDiagnostic:
    """Single-day streaming diagnostic for Gate futures.trades latency root cause."""

    def __init__(self, date_utc: str) -> None:
        self.date_utc = date_utc
        dt0 = datetime.strptime(date_utc, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        self.day_start_ns = int(dt0.timestamp()) * 1_000_000_000
        self.day_end_ns = self.day_start_ns + 86_400 * 1_000_000_000

        self.partitions_scanned = 0
        self.total_lines = 0
        self.meta_events: list[dict[str, Any]] = []

        # Per-symbol trackers
        self.trade_total = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.trade_exch_internal = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.trade_net_recv = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}

        self.bbo_total = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.bbo_exch_internal = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.bbo_net_recv = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}

        self.l2_total = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.l2_exch_internal = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}
        self.l2_net_recv = {s: CompactQuantileTracker() for s in ALL_SYMBOLS}

        # Field / schema diagnostics
        self.trade_frames_count = 0
        self.trade_missing_create_time_ms = 0
        self.trade_missing_outer_time_ms = 0
        self.trade_has_create_time_sec = 0
        self.trade_create_sec_vs_ms_mismatch = 0
        self.trade_is_internal_counts = {"true": 0, "false": 0, "absent": 0}
        self.batch_len_normal = CompactQuantileTracker()   # max trade total_lat < 100ms
        self.batch_len_ge_1s = CompactQuantileTracker()    # max trade total_lat >= 1000ms
        self.batch_len_ge_10s = CompactQuantileTracker()   # max trade total_lat >= 10000ms

        # Monotonicity per symbol
        self.prev_tid: dict[str, int | None] = {s: None for s in ALL_SYMBOLS}
        self.prev_create_ms: dict[str, int | None] = {s: None for s in ALL_SYMBOLS}
        self.prev_outer_ms: dict[str, int | None] = {s: None for s in ALL_SYMBOLS}
        self.tid_non_mono = {s: 0 for s in ALL_SYMBOLS}
        self.tid_non_mono_delayed = {s: 0 for s in ALL_SYMBOLS}
        self.tid_gap_gt_1 = {s: 0 for s in ALL_SYMBOLS}
        self.create_ms_non_mono = {s: 0 for s in ALL_SYMBOLS}
        self.create_ms_non_mono_delayed = {s: 0 for s in ALL_SYMBOLS}
        self.outer_ms_non_mono = {s: 0 for s in ALL_SYMBOLS}

        # Price alignment against BBO (ring buffer of 200ms buckets covering last 150s)
        self.latest_bbo: dict[str, tuple[float, float] | None] = {s: None for s in ALL_SYMBOLS}
        self.bbo_ring: dict[str, deque[tuple[int, float, float]]] = {s: deque() for s in ALL_SYMBOLS}
        self.bbo_ring_last_bucket: dict[str, int] = {s: -1 for s in ALL_SYMBOLS}
        self.align_normal = {s: PriceAlignStats() for s in ALL_SYMBOLS}
        self.align_ge_1s = {s: PriceAlignStats() for s in ALL_SYMBOLS}
        self.align_ge_10s = {s: PriceAlignStats() for s in ALL_SYMBOLS}

        # Per-minute buckets (0..1439) aggregated across all 6 symbols + BTC/ETH
        self.minute_stats: list[dict[str, Any]] = [
            {
                "minute_idx": m,
                "trade_count": 0,
                "trade_ge_1s": 0,
                "trade_ge_10s": 0,
                "trade_total_max_ms": 0.0,
                "trade_exch_max_ms": 0.0,
                "trade_net_max_ms": 0.0,
                "trade_total_sum_ms": 0.0,
                "trade_exch_sum_ms": 0.0,
                "trade_net_sum_ms": 0.0,
                "max_batch_len": 0,
                "bbo_count": 0,
                "bbo_total_max_ms": 0.0,
                "bbo_exch_max_ms": 0.0,
                "bbo_net_max_ms": 0.0,
                "l2_count": 0,
                "l2_total_max_ms": 0.0,
                "l2_exch_max_ms": 0.0,
                "l2_net_max_ms": 0.0,
                "delayed_syms": set(),
            }
            for m in range(1440)
        ]

        # Contiguous high-latency episodes (any trade total_lat >= 1000ms; merged if gap <= 15s)
        self.episodes: list[dict[str, Any]] = []
        self._cur_ep: dict[str, Any] | None = None

        # Representative high-latency frame samples (top 15 highest total_lat frames, deduplicated by minute)
        self.sample_frames_by_min: dict[int, dict[str, Any]] = {}

    def _lookup_hist_bbo(self, sym: str, target_ms: int) -> tuple[float, float] | None:
        ring = self.bbo_ring[sym]
        if not ring:
            return None
        # Binary search latest BBO with exch_ms <= target_ms (within 5s tolerance)
        lo, hi = 0, len(ring) - 1
        best = -1
        while lo <= hi:
            mid = (lo + hi) >> 1
            if ring[mid][0] <= target_ms:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        if best >= 0 and (target_ms - ring[best][0]) <= 5000:
            return (ring[best][1], ring[best][2])
        if best + 1 < len(ring) and (ring[best + 1][0] - target_ms) <= 1000:
            return (ring[best + 1][1], ring[best + 1][2])
        return None

    def _record_bbo_ring(self, sym: str, exch_ms: int, bid: float, ask: float) -> None:
        self.latest_bbo[sym] = (bid, ask)
        bucket = exch_ms // 200  # 200ms resolution -> 750 entries for 150s
        if bucket != self.bbo_ring_last_bucket[sym]:
            self.bbo_ring_last_bucket[sym] = bucket
            ring = self.bbo_ring[sym]
            ring.append((exch_ms, bid, ask))
            cutoff = exch_ms - 150_000
            while ring and ring[0][0] < cutoff:
                ring.popleft()
        else:
            ring = self.bbo_ring[sym]
            if ring:
                ring[-1] = (exch_ms, bid, ask)

    def _update_episode(
        self,
        wall_ns: int,
        sym: str,
        total_ms: float,
        exch_ms_lag: float | None,
        net_ms_lag: float | None,
        batch_len: int,
    ) -> None:
        ep = self._cur_ep
        if ep is not None and (wall_ns - ep["end_wall_ns"]) <= 15_000_000_000:
            ep["end_wall_ns"] = wall_ns
            ep["delayed_trades"] += 1
            ep["syms"].add(sym)
            if total_ms > ep["peak_total_ms"]:
                ep["peak_total_ms"] = total_ms
                ep["peak_wall_ns"] = wall_ns
                ep["peak_sym"] = sym
                ep["peak_exch_ms"] = exch_ms_lag
                ep["peak_net_ms"] = net_ms_lag
            if exch_ms_lag is not None and exch_ms_lag > ep["max_exch_ms"]:
                ep["max_exch_ms"] = exch_ms_lag
            if net_ms_lag is not None and net_ms_lag > ep["max_net_ms"]:
                ep["max_net_ms"] = net_ms_lag
            if batch_len > ep["max_batch_len"]:
                ep["max_batch_len"] = batch_len
        else:
            if ep is not None:
                self.episodes.append(ep)
            self._cur_ep = {
                "start_wall_ns": wall_ns,
                "end_wall_ns": wall_ns,
                "peak_wall_ns": wall_ns,
                "peak_sym": sym,
                "peak_total_ms": total_ms,
                "peak_exch_ms": exch_ms_lag,
                "peak_net_ms": net_ms_lag,
                "max_exch_ms": exch_ms_lag if exch_ms_lag is not None else -1e9,
                "max_net_ms": net_ms_lag if net_ms_lag is not None else -1e9,
                "delayed_trades": 1,
                "max_batch_len": batch_len,
                "syms": {sym},
            }

    def on_line(self, line: bytes, window_id: str, loads_fn: Any) -> None:
        self.total_lines += 1
        parts = line.rstrip(b"\r\n").split(b"\t", 6)
        if len(parts) != 7:
            return
        wall_ns = int(parts[0])
        conn_id = parts[2].decode("ascii", errors="replace")
        kind_b = parts[5]
        payload_b = parts[6]

        if kind_b == b"META":
            try:
                mobj = loads_fn(payload_b)
            except Exception:
                return
            if isinstance(mobj, dict):
                ev = str(mobj.get("event") or mobj.get("type") or "")
                if ev in ("SWITCH", "GAP_START", "GAP_END", "STANDBY_DISCONNECT", "STANDBY_INVALID"):
                    self.meta_events.append({
                        "wall_ns": wall_ns,
                        "utc": _ns_to_utc(wall_ns),
                        "event": ev,
                        "conn": conn_id,
                        "detail": str(mobj.get("reason") or mobj.get("detail") or "")[:200],
                        "window_id": window_id,
                    })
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

        if not isinstance(obj, dict) or obj.get("event") != "update":
            return

        ch = obj.get("channel")
        res = obj.get("result")
        outer_ms_raw = obj.get("time_ms")
        outer_ms = int(outer_ms_raw) if outer_ms_raw is not None else None
        m_idx = (wall_ns - self.day_start_ns) // 60_000_000_000
        if m_idx < 0:
            m_idx = 0
        elif m_idx >= 1440:
            m_idx = 1439
        mstat = self.minute_stats[m_idx]

        if ch == "futures.book_ticker" and isinstance(res, dict):
            sym = _norm_gate_symbol(res.get("s"))
            if not sym:
                return
            t_raw = res.get("t")
            exch_ms = int(t_raw) if t_raw is not None else outer_ms
            if exch_ms is not None:
                tot = (wall_ns - exch_ms * MS_NS) / 1e6
                self.bbo_total[sym].add(tot)
                mstat["bbo_count"] += 1
                if tot > mstat["bbo_total_max_ms"]:
                    mstat["bbo_total_max_ms"] = tot
                if outer_ms is not None:
                    ex_lag = float(outer_ms - exch_ms)
                    net_lag = (wall_ns - outer_ms * MS_NS) / 1e6
                    self.bbo_exch_internal[sym].add(ex_lag)
                    self.bbo_net_recv[sym].add(net_lag)
                    if ex_lag > mstat["bbo_exch_max_ms"]:
                        mstat["bbo_exch_max_ms"] = ex_lag
                    if net_lag > mstat["bbo_net_max_ms"]:
                        mstat["bbo_net_max_ms"] = net_lag
                try:
                    self._record_bbo_ring(sym, exch_ms, float(res["b"]), float(res["a"]))
                except Exception:
                    pass
            return

        if ch == "futures.obu" and isinstance(res, dict):
            sym = _norm_gate_symbol(res.get("s"))
            if not sym:
                return
            t_raw = res.get("t")
            exch_ms = int(t_raw) if t_raw is not None else outer_ms
            if exch_ms is not None:
                tot = (wall_ns - exch_ms * MS_NS) / 1e6
                self.l2_total[sym].add(tot)
                mstat["l2_count"] += 1
                if tot > mstat["l2_total_max_ms"]:
                    mstat["l2_total_max_ms"] = tot
                if outer_ms is not None:
                    ex_lag = float(outer_ms - exch_ms)
                    net_lag = (wall_ns - outer_ms * MS_NS) / 1e6
                    self.l2_exch_internal[sym].add(ex_lag)
                    self.l2_net_recv[sym].add(net_lag)
                    if ex_lag > mstat["l2_exch_max_ms"]:
                        mstat["l2_exch_max_ms"] = ex_lag
                    if net_lag > mstat["l2_net_max_ms"]:
                        mstat["l2_net_max_ms"] = net_lag
            return

        if ch == "futures.trades":
            trades = res if isinstance(res, list) else ([res] if isinstance(res, dict) else ())
            if not trades:
                return
            self.trade_frames_count += 1
            batch_len = len(trades)
            if batch_len > mstat["max_batch_len"]:
                mstat["max_batch_len"] = batch_len
            if outer_ms is None:
                self.trade_missing_outer_time_ms += 1

            frame_max_tot = -1e9
            for tr in trades:
                if not isinstance(tr, dict):
                    continue
                sym = _norm_gate_symbol(tr.get("contract"))
                if not sym:
                    continue
                if "is_internal" not in tr:
                    self.trade_is_internal_counts["absent"] += 1
                elif bool(tr["is_internal"]):
                    self.trade_is_internal_counts["true"] += 1
                else:
                    self.trade_is_internal_counts["false"] += 1

                ct_ms_raw = tr.get("create_time_ms")
                if ct_ms_raw is None:
                    self.trade_missing_create_time_ms += 1
                    exch_ms = outer_ms
                else:
                    exch_ms = int(ct_ms_raw)
                if "create_time" in tr and ct_ms_raw is not None:
                    self.trade_has_create_time_sec += 1
                    try:
                        if abs(int(tr["create_time"]) - (exch_ms // 1000)) > 1:
                            self.trade_create_sec_vs_ms_mismatch += 1
                    except Exception:
                        pass
                if exch_ms is None:
                    continue

                tot = (wall_ns - exch_ms * MS_NS) / 1e6
                if tot > frame_max_tot:
                    frame_max_tot = tot
                ex_lag = float(outer_ms - exch_ms) if outer_ms is not None else None
                net_lag = ((wall_ns - outer_ms * MS_NS) / 1e6) if outer_ms is not None else None

                self.trade_total[sym].add(tot)
                if ex_lag is not None:
                    self.trade_exch_internal[sym].add(ex_lag)
                if net_lag is not None:
                    self.trade_net_recv[sym].add(net_lag)

                # Monotonicity checks
                tid_raw = tr.get("id")
                if tid_raw is not None:
                    tid = int(tid_raw)
                    pt = self.prev_tid[sym]
                    if pt is not None:
                        if tid <= pt:
                            self.tid_non_mono[sym] += 1
                            if tot >= 1000.0:
                                self.tid_non_mono_delayed[sym] += 1
                        elif tid > pt + 1:
                            self.tid_gap_gt_1[sym] += 1
                    self.prev_tid[sym] = tid
                pc = self.prev_create_ms[sym]
                if pc is not None and exch_ms < pc:
                    self.create_ms_non_mono[sym] += 1
                    if tot >= 1000.0:
                        self.create_ms_non_mono_delayed[sym] += 1
                self.prev_create_ms[sym] = exch_ms
                if outer_ms is not None:
                    po = self.prev_outer_ms[sym]
                    if po is not None and outer_ms < po:
                        self.outer_ms_non_mono[sym] += 1
                    self.prev_outer_ms[sym] = outer_ms

                # Minute aggregation
                mstat["trade_count"] += 1
                mstat["trade_total_sum_ms"] += tot
                if tot > mstat["trade_total_max_ms"]:
                    mstat["trade_total_max_ms"] = tot
                if ex_lag is not None:
                    mstat["trade_exch_sum_ms"] += ex_lag
                    if ex_lag > mstat["trade_exch_max_ms"]:
                        mstat["trade_exch_max_ms"] = ex_lag
                if net_lag is not None:
                    mstat["trade_net_sum_ms"] += net_lag
                    if net_lag > mstat["trade_net_max_ms"]:
                        mstat["trade_net_max_ms"] = net_lag

                # Price alignment & episode tracking
                px = float(tr["price"])
                recv_bbo = self.latest_bbo[sym]
                if tot >= 1000.0:
                    mstat["trade_ge_1s"] += 1
                    mstat["delayed_syms"].add(sym)
                    hist_bbo = self._lookup_hist_bbo(sym, exch_ms)
                    d_recv, d_hist = self.align_ge_1s[sym].record(px, recv_bbo, hist_bbo)
                    if tot >= 10000.0:
                        mstat["trade_ge_10s"] += 1
                        self.align_ge_10s[sym].record(px, recv_bbo, hist_bbo)
                    self._update_episode(wall_ns, sym, tot, ex_lag, net_lag, batch_len)
                    prev_s = self.sample_frames_by_min.get(m_idx)
                    if prev_s is None or tot > prev_s["total_lat_ms"]:
                        self.sample_frames_by_min[m_idx] = {
                            "utc": _ns_to_utc(wall_ns),
                            "window_id": window_id,
                            "conn_id": conn_id,
                            "symbol": sym,
                            "trade_id": int(tid_raw) if tid_raw is not None else None,
                            "batch_len": batch_len,
                            "create_time_ms": exch_ms,
                            "outer_time_ms": outer_ms,
                            "recv_wall_ns": wall_ns,
                            "total_lat_ms": round(tot, 3),
                            "exch_internal_lag_ms": round(ex_lag, 3) if ex_lag is not None else None,
                            "net_recv_lag_ms": round(net_lag, 3) if net_lag is not None else None,
                            "trade_px": px,
                            "recv_bbo": list(recv_bbo) if recv_bbo else None,
                            "create_time_bbo": list(hist_bbo) if hist_bbo else None,
                            "dist_to_recv_bbo_bps": round(d_recv, 3) if d_recv is not None else None,
                            "dist_to_create_time_bbo_bps": round(d_hist, 3) if d_hist is not None else None,
                        }
                elif tot < 100.0 and (self.trade_total[sym].count % 20 == 0):
                    hist_bbo = self._lookup_hist_bbo(sym, exch_ms)
                    self.align_normal[sym].record(px, recv_bbo, hist_bbo)

            if frame_max_tot < 100.0:
                self.batch_len_normal.add(float(batch_len))
            else:
                if frame_max_tot >= 1000.0:
                    self.batch_len_ge_1s.add(float(batch_len))
                if frame_max_tot >= 10000.0:
                    self.batch_len_ge_10s.add(float(batch_len))

    def scan_partition(self, zst_path: Path, window_id: str) -> None:
        import io
        import zstandard as zstd
        try:
            import orjson
            loads_fn = orjson.loads
        except ImportError:
            loads_fn = json.loads

        self.partitions_scanned += 1
        dctx = zstd.ZstdDecompressor()
        with zst_path.open("rb") as fh, dctx.stream_reader(fh, read_size=1 << 20) as zreader:
            buf_reader = io.BufferedReader(zreader, buffer_size=1 << 20)
            for raw_line in buf_reader:
                if raw_line:
                    self.on_line(raw_line, window_id, loads_fn)

    def finalize(self) -> dict[str, Any]:
        if self._cur_ep is not None:
            self.episodes.append(self._cur_ep)
            self._cur_ep = None

        # Format episodes (sorted by peak_total_ms desc, plus chronological count)
        ep_list = []
        for ep in self.episodes:
            s_m = max(0, min(1439, (ep["start_wall_ns"] - self.day_start_ns) // 60_000_000_000))
            e_m = max(0, min(1439, (ep["end_wall_ns"] - self.day_start_ns) // 60_000_000_000))
            conc_bbo_max = max(self.minute_stats[m]["bbo_total_max_ms"] for m in range(s_m, e_m + 1))
            conc_l2_max = max(self.minute_stats[m]["l2_total_max_ms"] for m in range(s_m, e_m + 1))
            ep_list.append({
                "start_utc": _ns_to_utc(ep["start_wall_ns"]),
                "end_utc": _ns_to_utc(ep["end_wall_ns"]),
                "duration_s": round((ep["end_wall_ns"] - ep["start_wall_ns"]) / 1e9, 3),
                "peak_utc": _ns_to_utc(ep["peak_wall_ns"]),
                "peak_sym": ep["peak_sym"],
                "peak_total_ms": round(ep["peak_total_ms"], 3),
                "peak_exch_internal_ms": round(ep["peak_exch_ms"], 3) if ep["peak_exch_ms"] is not None else None,
                "peak_net_recv_ms": round(ep["peak_net_ms"], 3) if ep["peak_net_ms"] is not None else None,
                "max_exch_internal_ms": round(ep["max_exch_ms"], 3) if ep["max_exch_ms"] > -1e8 else None,
                "max_net_recv_ms": round(ep["max_net_ms"], 3) if ep["max_net_ms"] > -1e8 else None,
                "delayed_trades_ge_1s": ep["delayed_trades"],
                "max_batch_len": ep["max_batch_len"],
                "affected_symbols": sorted(ep["syms"]),
                "concurrent_bbo_max_ms": round(conc_bbo_max, 3),
                "concurrent_l2_max_ms": round(conc_l2_max, 3),
            })

        # Format high-latency minutes (>= 1s)
        delayed_minutes = []
        for m in self.minute_stats:
            if m["trade_ge_1s"] > 0:
                hh, mm = divmod(m["minute_idx"], 60)
                tc = max(1, m["trade_count"])
                delayed_minutes.append({
                    "minute_utc": f"{self.date_utc}T{hh:02d}:{mm:02d}Z",
                    "trade_count": m["trade_count"],
                    "trade_ge_1s": m["trade_ge_1s"],
                    "trade_ge_10s": m["trade_ge_10s"],
                    "trade_total_mean_ms": round(m["trade_total_sum_ms"] / tc, 2),
                    "trade_exch_mean_ms": round(m["trade_exch_sum_ms"] / tc, 2),
                    "trade_net_mean_ms": round(m["trade_net_sum_ms"] / tc, 2),
                    "trade_total_max_ms": round(m["trade_total_max_ms"], 2),
                    "trade_exch_max_ms": round(m["trade_exch_max_ms"], 2),
                    "trade_net_max_ms": round(m["trade_net_max_ms"], 2),
                    "max_batch_len": m["max_batch_len"],
                    "bbo_total_max_ms": round(m["bbo_total_max_ms"], 2),
                    "bbo_exch_max_ms": round(m["bbo_exch_max_ms"], 2),
                    "bbo_net_max_ms": round(m["bbo_net_max_ms"], 2),
                    "l2_total_max_ms": round(m["l2_total_max_ms"], 2),
                    "l2_exch_max_ms": round(m["l2_exch_max_ms"], 2),
                    "l2_net_max_ms": round(m["l2_net_max_ms"], 2),
                    "delayed_symbols": sorted(m["delayed_syms"]),
                })

        top_samples = sorted(
            self.sample_frames_by_min.values(),
            key=lambda x: x["total_lat_ms"],
            reverse=True,
        )[:25]

        per_symbol = {}
        for s in ALL_SYMBOLS:
            per_symbol[s] = {
                "trades_total_lat": self.trade_total[s].summary(),
                "trades_exch_internal_lag": self.trade_exch_internal[s].summary(),
                "trades_net_recv_lag": self.trade_net_recv[s].summary(),
                "bbo_total_lat": self.bbo_total[s].summary(),
                "bbo_exch_internal_lag": self.bbo_exch_internal[s].summary(),
                "bbo_net_recv_lag": self.bbo_net_recv[s].summary(),
                "l2_total_lat": self.l2_total[s].summary(),
                "l2_exch_internal_lag": self.l2_exch_internal[s].summary(),
                "l2_net_recv_lag": self.l2_net_recv[s].summary(),
                "ordering": {
                    "tid_non_monotonic": self.tid_non_mono[s],
                    "tid_non_monotonic_while_ge_1s": self.tid_non_mono_delayed[s],
                    "tid_gap_gt_1": self.tid_gap_gt_1[s],
                    "create_ms_non_monotonic": self.create_ms_non_mono[s],
                    "create_ms_non_monotonic_while_ge_1s": self.create_ms_non_mono_delayed[s],
                    "outer_ms_non_monotonic": self.outer_ms_non_mono[s],
                },
                "price_alignment": {
                    "normal_lt_100ms_subsample": self.align_normal[s].summary(),
                    "delayed_ge_1s": self.align_ge_1s[s].summary(),
                    "delayed_ge_10s": self.align_ge_10s[s].summary(),
                },
            }

        return {
            "schema": "tokyo_l2_gate_trade_latency_diag_v1",
            "exchange": "gate_futures",
            "date_utc": self.date_utc,
            "partitions_scanned": self.partitions_scanned,
            "total_lines": self.total_lines,
            "peak_rss_mb": _peak_rss_mb(),
            "field_diagnostics": {
                "trade_ws_frames_total": self.trade_frames_count,
                "missing_create_time_ms": self.trade_missing_create_time_ms,
                "missing_outer_time_ms": self.trade_missing_outer_time_ms,
                "has_create_time_sec": self.trade_has_create_time_sec,
                "create_sec_vs_ms_mismatch_gt_1s": self.trade_create_sec_vs_ms_mismatch,
                "is_internal_counts": self.trade_is_internal_counts,
                "batch_len_when_lt_100ms": self.batch_len_normal.summary(),
                "batch_len_when_ge_1s": self.batch_len_ge_1s.summary(),
                "batch_len_when_ge_10s": self.batch_len_ge_10s.summary(),
            },
            "meta_events": self.meta_events,
            "per_symbol": per_symbol,
            "episodes_total_count": len(ep_list),
            "episodes_top_30_by_peak": sorted(ep_list, key=lambda x: x["peak_total_ms"], reverse=True)[:30],
            "episodes_chronological": ep_list[:100],
            "delayed_minutes_count": len(delayed_minutes),
            "delayed_minutes_top_40_by_peak": sorted(delayed_minutes, key=lambda x: x["trade_total_max_ms"], reverse=True)[:40],
            "delayed_minutes_chronological": delayed_minutes[:240],
            "representative_peak_samples": top_samples,
        }


def _run_one_day(task_spec: dict[str, Any]) -> dict[str, Any]:
    _ensure_sys_path()
    import hourly_incremental_qa as archive
    from tokyo_l2_bt_fetch import _safe_rel, day_start_s

    date_utc = str(task_spec["date_utc"])
    out_dir = Path(task_spec["out_dir"])
    collector_cfg = json.loads(Path(task_spec["collector_config"]).read_text(encoding="utf-8"))
    run_id = str(task_spec.get("run_id") or "")
    batch_windows = int(task_spec.get("batch_windows", 8))
    download_workers = int(task_spec.get("download_workers", 4))

    t0 = time.time()
    work_dir = DIAG_SCRATCH / f"{date_utc}_{os.getpid()}"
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
            [c for c in candidates if c["exchange"] == "gate_futures" and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )
        if len(chosen) != 96:
            raise RuntimeError(f"expected 96 gate_futures partitions for {date_utc}, found {len(chosen)}")

        diag = GateDayLatencyDiagnostic(date_utc)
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
                    diag.scan_partition(dpath, str(cand["window_id"]))
                finally:
                    if dpath.exists():
                        dpath.unlink()
            sc_s += time.time() - t_sc
            done_n = b_idx + len(batch)
            if done_n % 24 == 0 or done_n == len(chosen):
                print(
                    f"GATE_DIAG_PROGRESS {date_utc} windows={done_n}/{len(chosen)} "
                    f"dl_s={dl_s:.1f} scan_s={sc_s:.1f} lines={diag.total_lines:,}",
                    flush=True,
                )

        report = diag.finalize()
        report["run_id"] = run_id or index_run_id
        report["timing"] = {
            "download_elapsed_s": round(dl_s, 2),
            "scan_elapsed_s": round(sc_s, 2),
            "total_elapsed_s": round(time.time() - t0, 2),
        }
        out_path = out_dir / f"gate_trade_latency_diag_{date_utc}.json"
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        return {
            "date_utc": date_utc,
            "status": "ok",
            "report_file": out_path.name,
            "partitions_scanned": report["partitions_scanned"],
            "total_lines": report["total_lines"],
            "episodes_total_count": report["episodes_total_count"],
            "delayed_minutes_count": report["delayed_minutes_count"],
            "elapsed_s": report["timing"]["total_elapsed_s"],
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only Gate futures.trades latency diagnostic")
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
        "task": "tokyo_l2_gate_trade_latency_diag",
        "backtest_executed": False,
        "readonly_raw_archive": True,
        "dates": list(args.dates),
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "items": [],
        "failed_items": [],
    }
    summary["setup"] = setup_audit_env()

    specs = [
        {
            "date_utc": d,
            "out_dir": str(out_dir),
            "collector_config": args.collector_config,
            "run_id": args.run_id,
            "batch_windows": args.batch_windows,
            "download_workers": args.download_workers,
        }
        for d in args.dates
    ]

    with ProcessPoolExecutor(max_workers=min(args.day_workers, len(specs))) as pool:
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
    summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    summary["status"] = "complete" if not summary["failed_items"] else "failed"
    (out_dir / "gate_trade_latency_diag_summary.json").write_text(
        json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False), flush=True)
    return 0 if not summary["failed_items"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
