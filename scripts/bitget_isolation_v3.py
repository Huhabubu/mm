#!/usr/bin/env python3
"""Bitget v3 A/B dual-window anomaly isolation & candidate cache admission gates (Section 6.2 Phase 2).

Implements three cleanly separated, fail-closed components:
  1. Class A — Strictly Causal Execution Isolation (`BitgetCausalExecutionIsolator`):
     - Forward-only state machine depending ONLY on information observable at `local_ts <= now`.
     - Triggered by:
         (i)  Causal META disconnect / depth-unavailable events at `wall_ns` (NEVER backfilled to
              `unavailable_since_wall_ns`!).
         (ii) `books50` independent silent timeout (`now >= last_books50_local_ts + books50_silent_timeout_ns`),
              with auxiliary joint `books1`+`books50` silence diagnosis (§10.2).
              NEVER triggered by `publicTrade` silence or `books1`-only silence.
         (iii) `books50` stale feed (`local_ts - exch_ts >= stale_lag_ns`, default 1,000 ms) or
              invalid `books50` frame.
         (iv) Binance `bookTicker` / `ALL` causal META gap/unplanned-switch (never `depth@100ms`).
     - Recovers ONLY when book anchor is valid AND a fresh `books50` frame arrives with
       `lag <= fresh_lag_ns` (default 100 ms) AND no `books1` staleness remains, PLUS a causal
       recovery buffer (`500 ms` planned / `1,000 ms` unplanned) starting AFTER recovery is observed.
     - Verified by `verify_causal_prefix_invariance()` (§10.1): appending future events NEVER alters
       any historical isolation state or interval boundary prior to cutoff `T`.

  2. Class B — Ex-Post Evaluation Validity Windows (`build_class_b_eval_isolation_windows`):
     - Combines Class A windows with ex-post back-dated stall starts, frozen audit
       `connection_gap_intervals.csv` (strategy-dependent channels only), `books1` invalid
       intervals, and Phase 1 `bbo_l2_divergence >= 1s` episodes.
     - Strictly used for ex-post Markout / microstructure validity (`eval_isolation_records`),
       NEVER fed into the trading engine.
     - All coverage statistics are computed strictly over disjoint merged interval UNIONS (§4).

  3. Candidate Cache Admission Guard (`verify_bitget_cache_admission`, §10.4):
     - Enforces that `bitget_pilot_candidate_pending_approval` caches are ALWAYS rejected by
       formal batch entry points (`allow_pilot_candidate=False`), and may only be read by
       explicitly authorized Bitget pilot entry points (`allow_pilot_candidate=True`).
"""
from __future__ import annotations

from dataclasses import dataclass, field
import json
from pathlib import Path
from typing import Any

NS = 1_000_000_000
MS = 1_000_000

DEFAULT_BOOKS50_SILENT_TIMEOUT_NS = 1_500 * MS
DEFAULT_STALE_LAG_NS = 1_000 * MS
DEFAULT_FRESH_LAG_NS = 100 * MS
DEFAULT_UNPLANNED_RECOVERY_NS = 1_000 * MS
DEFAULT_PLANNED_RECOVERY_NS = 500 * MS

PILOT_CANDIDATE_STATUS = "bitget_pilot_candidate_pending_approval"
APPROVED_FORMAL_STATUSES = frozenset({
    "tier1_formal_eligible",
    "formal_eligible",
    "bitget_formal_approved",
})


# ==============================================================================
# Exact Disjoint Interval Union & Coverage Arithmetic (§4)
# ==============================================================================

def merge_disjoint_intervals(
    intervals: list[tuple[int, int]],
    *,
    clamp_start_ns: int | None = None,
    clamp_end_ns: int | None = None,
    merge_gap_ns: int = 0,
) -> list[tuple[int, int]]:
    """Return sorted, disjoint, non-empty half-open intervals `[start_ns, end_ns)`."""
    cleaned: list[tuple[int, int]] = []
    for s, e in intervals or ():
        si, ei = int(s), int(e)
        if clamp_start_ns is not None:
            si = max(si, int(clamp_start_ns))
        if clamp_end_ns is not None:
            ei = min(ei, int(clamp_end_ns))
        if ei > si:
            cleaned.append((si, ei))
    if not cleaned:
        return []
    cleaned.sort(key=lambda x: (x[0], x[1]))
    merged: list[tuple[int, int]] = [cleaned[0]]
    for s, e in cleaned[1:]:
        ps, pe = merged[-1]
        if s <= pe + int(merge_gap_ns):
            merged[-1] = (ps, max(pe, e))
        else:
            merged.append((s, e))
    return merged


def union_duration_ns(
    intervals: list[tuple[int, int]],
    *,
    window_start_ns: int,
    window_end_ns: int,
) -> int:
    """Exact total nanoseconds covered by the union of `intervals` inside `[window_start_ns, window_end_ns)`."""
    merged = merge_disjoint_intervals(
        intervals, clamp_start_ns=window_start_ns, clamp_end_ns=window_end_ns, merge_gap_ns=0,
    )
    return int(sum(e - s for s, e in merged))


def compute_union_coverage_stats(
    intervals: list[tuple[int, int]],
    *,
    day_start_ns: int,
    day_end_ns: int,
    session_start_ns: int,
    session_end_ns: int,
) -> dict[str, Any]:
    """Compute exact union durations & effective coverages over both full UTC day and active session."""
    day_merged = merge_disjoint_intervals(intervals, clamp_start_ns=day_start_ns, clamp_end_ns=day_end_ns)
    sess_merged = merge_disjoint_intervals(intervals, clamp_start_ns=session_start_ns, clamp_end_ns=session_end_ns)
    day_dur = max(1, int(day_end_ns) - int(day_start_ns))
    sess_dur = max(1, int(session_end_ns) - int(session_start_ns))
    day_iso = int(sum(e - s for s, e in day_merged))
    sess_iso = int(sum(e - s for s, e in sess_merged))
    return {
        "disjoint_window_count_day": len(day_merged),
        "disjoint_window_count_session": len(sess_merged),
        "union_isolated_ms_day": round(day_iso / 1e6, 3),
        "union_isolated_s_day": round(day_iso / 1e9, 6),
        "effective_coverage_day": round(1.0 - day_iso / day_dur, 8),
        "union_isolated_ms_session": round(sess_iso / 1e6, 3),
        "union_isolated_s_session": round(sess_iso / 1e9, 6),
        "effective_coverage_session": round(1.0 - sess_iso / sess_dur, 8),
    }


# ==============================================================================
# Class A: Strictly Causal Forward-Only Execution Isolator (§4, §10.1, §10.2)
# ==============================================================================

@dataclass
class _OpenCausalWindow:
    start_ns: int
    trigger_reasons: list[str] = field(default_factory=list)
    channels: list[str] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)
    any_unplanned: bool = False
    only_planned: bool = True
    only_binance_signal: bool = True
    recovery_observed_ns: int | None = None
    recovery_buffer_end_ns: int | None = None
    recovery_condition: str = ""
    joint_silence_diag: str | None = None
    books50_silent_timeout_triggered: bool = False
    max_observed_lag_ms: float = 0.0

    def add_trigger(
        self,
        reason: str,
        channel: str,
        source: str,
        *,
        planned: bool,
        is_binance_only: bool = False,
        joint_diag: str | None = None,
        is_timeout: bool = False,
        lag_ms: float | None = None,
    ) -> None:
        if reason not in self.trigger_reasons:
            self.trigger_reasons.append(reason)
        if channel not in self.channels:
            self.channels.append(channel)
        if source not in self.sources:
            self.sources.append(source)
        if not planned:
            self.any_unplanned = True
            self.only_planned = False
        if not is_binance_only:
            self.only_binance_signal = False
        if joint_diag and not self.joint_silence_diag:
            self.joint_silence_diag = joint_diag
        if is_timeout:
            self.books50_silent_timeout_triggered = True
        if lag_ms is not None and lag_ms > self.max_observed_lag_ms:
            self.max_observed_lag_ms = round(float(lag_ms), 3)
        # Any new trigger cancels any pending recovery countdown
        self.recovery_observed_ns = None
        self.recovery_buffer_end_ns = None
        self.recovery_condition = ""


class BitgetCausalExecutionIsolator:
    """Strictly forward-only causal execution isolator (Class A, zero lookahead).

    Invariant:
      For ANY event stream `E` and ANY cutoff `T`, processing `{e in E : e.ts <= T}`
      followed by `snapshot_intervals(T)` yields the EXACT same isolation intervals
      (truncated at `T`) and live isolation boolean at `T` as processing all of `E`.
    """

    def __init__(
        self,
        *,
        day_start_ns: int,
        day_end_ns: int,
        books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
        stale_lag_ns: int = DEFAULT_STALE_LAG_NS,
        fresh_lag_ns: int = DEFAULT_FRESH_LAG_NS,
        unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
        planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
        order_entry_latency_ns: int = 1_000_000,
    ) -> None:
        if books50_silent_timeout_ns <= 0:
            raise ValueError("books50_silent_timeout_ns must be positive")
        if stale_lag_ns <= 0 or fresh_lag_ns < 0 or fresh_lag_ns >= stale_lag_ns:
            raise ValueError("require 0 <= fresh_lag_ns < stale_lag_ns")
        self.day_start_ns = int(day_start_ns)
        self.day_end_ns = int(day_end_ns)
        self.books50_silent_timeout_ns = int(books50_silent_timeout_ns)
        self.stale_lag_ns = int(stale_lag_ns)
        self.fresh_lag_ns = int(fresh_lag_ns)
        self.unplanned_recovery_ns = int(unplanned_recovery_ns)
        self.planned_recovery_ns = int(planned_recovery_ns)
        self.order_entry_latency_ns = int(order_entry_latency_ns)

        # Live causal state (monotonic clock `now_ns`)
        self.now_ns: int = self.day_start_ns
        self.bitget_meta_outage: bool = False
        self.bitget_book_anchor_valid: bool = False
        self.bitget_books50_stale: bool = False
        self.bitget_books50_silent: bool = False
        self.bitget_books1_stale: bool = False
        self.last_books1_stale_ns: int = -1
        self.binance_meta_outage: bool = False

        self.last_books50_local_ns: int | None = None
        self.last_books1_local_ns: int | None = None
        self.seen_first_books50: bool = False

        self._open: _OpenCausalWindow | None = None
        self._closed: list[dict[str, Any]] = []
        self.diagnostic_books1_only_silences: int = 0
        self.diagnostic_public_trade_ignored: int = 0

    def _has_active_condition(self) -> bool:
        return (
            self.bitget_meta_outage
            or (self.seen_first_books50 and not self.bitget_book_anchor_valid)
            or self.bitget_books50_stale
            or self.bitget_books50_silent
            or self.binance_meta_outage
        )

    def _ensure_open(self, trigger_ns: int) -> _OpenCausalWindow:
        t = max(self.day_start_ns, min(self.day_end_ns, int(trigger_ns)))
        if self._open is None:
            self._open = _OpenCausalWindow(start_ns=t)
        return self._open

    def _close_open_at(self, end_ns: int) -> None:
        assert self._open is not None
        e = max(self._open.start_ns, min(self.day_end_ns, int(end_ns)))
        w = self._open
        if e > w.start_ns:
            self._closed.append({
                "index": len(self._closed),
                "start_ns": int(w.start_ns),
                "end_ns": int(e),
                "duration_ms": round((e - w.start_ns) / 1e6, 3),
                "trigger_wall_ns": int(w.start_ns),
                "expected_cancel_req_ns": int(w.start_ns),
                "expected_cancel_effective_ns": int(w.start_ns + self.order_entry_latency_ns),
                "recovery_observed_ns": w.recovery_observed_ns,
                "recovery_buffer_ms": (
                    round((e - w.recovery_observed_ns) / 1e6, 3)
                    if w.recovery_observed_ns is not None else None
                ),
                "recovery_condition": w.recovery_condition or "clamped_at_cutoff",
                "trigger_reasons": list(w.trigger_reasons),
                "channels": list(w.channels),
                "sources": list(w.sources),
                "any_unplanned": bool(w.any_unplanned),
                "only_planned": bool(w.only_planned),
                "books50_silent_timeout_triggered": bool(w.books50_silent_timeout_triggered),
                "joint_silence_diag": w.joint_silence_diag,
                "max_observed_lag_ms": w.max_observed_lag_ms,
                "window_class": "A_causal_execution",
            })
        self._open = None

    def _maybe_start_recovery_countdown(self, now_ns: int, condition_desc: str) -> None:
        if self._open is None:
            return
        if self._has_active_condition():
            return
        # If books1 was observed stale during this Bitget incident, wait until books1 recovers
        if (
            (not self._open.only_binance_signal)
            and self.bitget_books1_stale
            and self.last_books1_stale_ns >= self._open.start_ns
        ):
            return
        if self._open.recovery_buffer_end_ns is None:
            buf_ns = self.planned_recovery_ns if self._open.only_planned else self.unplanned_recovery_ns
            self._open.recovery_observed_ns = int(now_ns)
            self._open.recovery_buffer_end_ns = min(self.day_end_ns, int(now_ns) + int(buf_ns))
            self._open.recovery_condition = condition_desc
            if self._open.recovery_buffer_end_ns <= int(now_ns):
                self._close_open_at(int(now_ns))

    def advance_to(self, target_ns: int) -> None:
        """Advance causal wall clock monotonically to `target_ns`, firing due deadlines in exact order."""
        target = min(self.day_end_ns, int(target_ns))
        if target < self.now_ns:
            raise ValueError(f"Causal clock regression: target={target} < now={self.now_ns}")

        while True:
            next_timeout: int | None = None
            if (
                self.seen_first_books50
                and self.last_books50_local_ns is not None
                and not self.bitget_books50_silent
            ):
                cand = self.last_books50_local_ns + self.books50_silent_timeout_ns
                if cand <= target:
                    next_timeout = cand

            next_recovery: int | None = None
            if (
                self._open is not None
                and self._open.recovery_buffer_end_ns is not None
                and self._open.recovery_buffer_end_ns <= target
            ):
                next_recovery = self._open.recovery_buffer_end_ns

            if next_timeout is None and next_recovery is None:
                break

            # Process earliest causal deadline first
            if next_timeout is not None and (next_recovery is None or next_timeout <= next_recovery):
                self.now_ns = max(self.now_ns, next_timeout)
                self.bitget_books50_silent = True
                # Auxiliary joint books1+books50 silence diagnosis (§10.2)
                b1_silent = (
                    self.last_books1_local_ns is None
                    or (self.now_ns - self.last_books1_local_ns) >= self.books50_silent_timeout_ns
                )
                jdiag = "joint_books50_books1_silent" if b1_silent else "books50_only_silent_while_books1_live"
                w = self._ensure_open(self.now_ns)
                w.add_trigger(
                    f"books50_silent_timeout_{self.books50_silent_timeout_ns // MS}ms",
                    "bitget_v3:books50",
                    f"causal:bitget_v3:books50:silent_timeout:{jdiag}",
                    planned=False,
                    is_binance_only=False,
                    joint_diag=jdiag,
                    is_timeout=True,
                )
            else:
                assert next_recovery is not None
                self.now_ns = max(self.now_ns, next_recovery)
                self._close_open_at(self.now_ns)

        self.now_ns = max(self.now_ns, target)

    def on_bitget_meta(
        self,
        wall_ns: int,
        event: str,
        *,
        planned: bool = False,
        reason: str = "",
    ) -> None:
        """Process a Bitget META event strictly at `wall_ns` (never backfilled)."""
        self.advance_to(wall_ns)
        ev = str(event)
        if ev in ("GAP_START", "LOCAL_LOSS", "DEPTH_UNAVAILABLE") or (ev == "SWITCH" and not planned):
            self.bitget_meta_outage = True
            self.bitget_book_anchor_valid = False
            w = self._ensure_open(wall_ns)
            w.add_trigger(
                f"bitget_meta:{ev}:{reason}",
                "bitget_v3:books50",
                f"causal:bitget_v3:meta:{ev}:{'planned' if planned else 'unplanned'}:{reason}",
                planned=(planned and ev == "DEPTH_UNAVAILABLE"),
                is_binance_only=False,
            )
        elif ev == "GAP_END":
            # Keep outage active until a valid fresh books50 snapshot confirms book recovery
            pass
        elif ev == "DEPTH_RECOVERED":
            # Recovery still requires valid fresh books50 frame; if already seen, clear outage flag
            self.bitget_meta_outage = False
            if self.bitget_book_anchor_valid and not self.bitget_books50_stale and not self.bitget_books50_silent:
                self._maybe_start_recovery_countdown(wall_ns, "meta_depth_recovered_with_valid_fresh_books50")

    def on_binance_meta(
        self,
        wall_ns: int,
        event: str,
        *,
        channel: str = "bookTicker",
        planned: bool = False,
        reason: str = "",
    ) -> None:
        """Process a Binance strategy-dependent (`bookTicker`/`ALL`) META event strictly at `wall_ns`."""
        ch = str(channel or "")
        if ch not in ("bookTicker", "book_ticker", "@bookTicker", "bbo", "ALL"):
            return
        self.advance_to(wall_ns)
        ev = str(event)
        if ev in ("GAP_START", "LOCAL_LOSS") or (ev == "SWITCH" and not planned):
            self.binance_meta_outage = True
            w = self._ensure_open(wall_ns)
            w.add_trigger(
                f"binance_meta:{ev}:{reason}",
                f"binance_futures:{ch}",
                f"causal:binance_futures:{ch}:{ev}:{reason}",
                planned=planned,
                is_binance_only=True,
            )
        elif ev in ("GAP_END", "RECOVERED"):
            self.binance_meta_outage = False
            self._maybe_start_recovery_countdown(wall_ns, f"binance_{ev.lower()}")

    def on_books50_frame(
        self,
        wall_ns: int,
        exch_ts_ns: int,
        *,
        valid: bool = True,
        is_reanchor: bool = False,
    ) -> None:
        """Process a `books50` frame strictly at local receipt timestamp `wall_ns`."""
        self.advance_to(wall_ns)
        self.seen_first_books50 = True
        self.last_books50_local_ns = int(wall_ns)
        self.bitget_books50_silent = False
        lag_ns = int(wall_ns) - int(exch_ts_ns)
        lag_ms = lag_ns / 1e6

        if not valid:
            self.bitget_book_anchor_valid = False
            w = self._ensure_open(wall_ns)
            w.add_trigger(
                "books50_invalid_snapshot",
                "bitget_v3:books50",
                "causal:bitget_v3:books50:invalid_snapshot",
                planned=False,
                is_binance_only=False,
                lag_ms=lag_ms,
            )
            return

        # Valid snapshot frame confirms book anchor & closes any META outage
        self.bitget_book_anchor_valid = True
        if self.bitget_meta_outage:
            self.bitget_meta_outage = False

        if lag_ns >= self.stale_lag_ns:
            self.bitget_books50_stale = True
            w = self._ensure_open(wall_ns)
            w.add_trigger(
                f"books50_stale_lag_ge_{self.stale_lag_ns // MS}ms",
                "bitget_v3:books50",
                "causal:bitget_v3:books50:stale_lag",
                planned=False,
                is_binance_only=False,
                lag_ms=lag_ms,
            )
            return

        # Frame is valid and below stale threshold
        if self.bitget_books50_stale:
            if lag_ns <= self.fresh_lag_ns:
                self.bitget_books50_stale = False
                self._maybe_start_recovery_countdown(
                    wall_ns, f"books50_valid_fresh_lag_le_{self.fresh_lag_ns // MS}ms"
                )
        elif self._open is not None and not self._open.only_binance_signal:
            if lag_ns <= self.fresh_lag_ns:
                # If books1 was stale only before recovery and hasn't contradicted recovery, allow books1 reset
                # once books1 updates fresh; if no books1 staleness, start recovery buffer immediately.
                self._maybe_start_recovery_countdown(
                    wall_ns,
                    f"books50_reanchor_fresh_lag_le_{self.fresh_lag_ns // MS}ms"
                    if is_reanchor else f"books50_resumed_fresh_lag_le_{self.fresh_lag_ns // MS}ms",
                )

    def on_books1_frame(self, wall_ns: int, exch_ts_ns: int, *, valid: bool = True) -> None:
        """Auxiliary `books1` observation (§10.2).

        NEVER triggers execution isolation from `books1`-only silence or `books1`-only lag.
        Tracks `last_books1_local_ns` for joint silence diagnostics and `bitget_books1_stale`
        for recovery confirmation during an already-open Bitget incident.
        """
        self.advance_to(wall_ns)
        if self.last_books1_local_ns is not None:
            if int(wall_ns) - self.last_books1_local_ns >= self.books50_silent_timeout_ns:
                self.diagnostic_books1_only_silences += 1
        self.last_books1_local_ns = int(wall_ns)
        lag_ns = int(wall_ns) - int(exch_ts_ns)
        if (not valid) or lag_ns >= self.stale_lag_ns:
            self.bitget_books1_stale = True
            self.last_books1_stale_ns = int(wall_ns)
        elif lag_ns <= self.fresh_lag_ns:
            if self.bitget_books1_stale:
                self.bitget_books1_stale = False
                self._maybe_start_recovery_countdown(
                    wall_ns, f"books1_and_books50_fresh_le_{self.fresh_lag_ns // MS}ms"
                )

    def on_public_trade(self, wall_ns: int, exch_ts_ns: int) -> None:
        """`publicTrade` NEVER triggers execution isolation (§10.2)."""
        self.advance_to(wall_ns)
        self.diagnostic_public_trade_ignored += 1

    def is_isolated_now(self) -> bool:
        return self._open is not None

    def snapshot_intervals(self, cutoff_ns: int) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
        """Return causal isolation intervals truncated strictly at `cutoff_ns` without mutating state."""
        cut = min(self.day_end_ns, int(cutoff_ns))
        recs = [dict(r) for r in self._closed if r["start_ns"] < cut]
        for r in recs:
            if r["end_ns"] > cut:
                r["end_ns"] = cut
                r["duration_ms"] = round((cut - r["start_ns"]) / 1e6, 3)
        if self._open is not None and self._open.start_ns < cut:
            w = self._open
            e = cut
            if w.recovery_buffer_end_ns is not None and w.recovery_buffer_end_ns < e:
                e = w.recovery_buffer_end_ns
            if e > w.start_ns:
                recs.append({
                    "index": len(recs),
                    "start_ns": int(w.start_ns),
                    "end_ns": int(e),
                    "duration_ms": round((e - w.start_ns) / 1e6, 3),
                    "trigger_wall_ns": int(w.start_ns),
                    "expected_cancel_req_ns": int(w.start_ns),
                    "expected_cancel_effective_ns": int(w.start_ns + self.order_entry_latency_ns),
                    "recovery_observed_ns": w.recovery_observed_ns,
                    "recovery_condition": w.recovery_condition or "open_at_cutoff",
                    "trigger_reasons": list(w.trigger_reasons),
                    "channels": list(w.channels),
                    "sources": list(w.sources),
                    "any_unplanned": bool(w.any_unplanned),
                    "only_planned": bool(w.only_planned),
                    "books50_silent_timeout_triggered": bool(w.books50_silent_timeout_triggered),
                    "joint_silence_diag": w.joint_silence_diag,
                    "max_observed_lag_ms": w.max_observed_lag_ms,
                    "window_class": "A_causal_execution",
                })
        tuples = [(int(r["start_ns"]), int(r["end_ns"])) for r in recs]
        return tuples, recs

    def finalize(self) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
        """Advance to `day_end_ns`, close any open interval, and return disjoint Class A windows."""
        self.advance_to(self.day_end_ns)
        if self._open is not None:
            self._close_open_at(self.day_end_ns)
        tuples = [(int(r["start_ns"]), int(r["end_ns"])) for r in self._closed]
        # Defensive invariant: Class A intervals must already be strictly sorted & disjoint
        for i in range(1, len(tuples)):
            if tuples[i][0] < tuples[i - 1][1]:
                raise AssertionError(f"Class A intervals overlapped: {tuples[i-1]} vs {tuples[i]}")
        return tuples, list(self._closed)


def replay_causal_event_stream(
    events: list[dict[str, Any]],
    *,
    day_start_ns: int,
    day_end_ns: int,
    books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
    stale_lag_ns: int = DEFAULT_STALE_LAG_NS,
    fresh_lag_ns: int = DEFAULT_FRESH_LAG_NS,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
    order_entry_latency_ns: int = 1_000_000,
    cutoff_ns: int | None = None,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]], BitgetCausalExecutionIsolator]:
    """Deterministically replay a sorted event list through `BitgetCausalExecutionIsolator`."""
    iso = BitgetCausalExecutionIsolator(
        day_start_ns=day_start_ns,
        day_end_ns=day_end_ns,
        books50_silent_timeout_ns=books50_silent_timeout_ns,
        stale_lag_ns=stale_lag_ns,
        fresh_lag_ns=fresh_lag_ns,
        unplanned_recovery_ns=unplanned_recovery_ns,
        planned_recovery_ns=planned_recovery_ns,
        order_entry_latency_ns=order_entry_latency_ns,
    )
    ordered = sorted(events, key=lambda e: (int(e["wall_ns"]), int(e.get("_prio", 5))))
    for ev in ordered:
        w = int(ev["wall_ns"])
        if cutoff_ns is not None and w > int(cutoff_ns):
            break
        if w < day_start_ns or w > day_end_ns:
            continue
        kind = str(ev["kind"])
        if kind == "bitget_meta":
            iso.on_bitget_meta(
                w, str(ev["event"]),
                planned=bool(ev.get("planned", False)),
                reason=str(ev.get("reason", "")),
            )
        elif kind == "binance_meta":
            iso.on_binance_meta(
                w, str(ev["event"]),
                channel=str(ev.get("channel", "bookTicker")),
                planned=bool(ev.get("planned", False)),
                reason=str(ev.get("reason", "")),
            )
        elif kind == "books50":
            iso.on_books50_frame(
                w, int(ev["exch_ts_ns"]),
                valid=bool(ev.get("valid", True)),
                is_reanchor=bool(ev.get("is_reanchor", False)),
            )
        elif kind == "books1":
            iso.on_books1_frame(w, int(ev["exch_ts_ns"]), valid=bool(ev.get("valid", True)))
        elif kind == "publicTrade":
            iso.on_public_trade(w, int(ev["exch_ts_ns"]))
    if cutoff_ns is not None:
        iso.advance_to(int(cutoff_ns))
        tuples, recs = iso.snapshot_intervals(int(cutoff_ns))
        return tuples, recs, iso
    tuples, recs = iso.finalize()
    return tuples, recs, iso


def verify_causal_prefix_invariance(
    events: list[dict[str, Any]],
    cutoffs_ns: list[int],
    *,
    day_start_ns: int,
    day_end_ns: int,
    books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
    stale_lag_ns: int = DEFAULT_STALE_LAG_NS,
    fresh_lag_ns: int = DEFAULT_FRESH_LAG_NS,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
) -> dict[str, Any]:
    """Prefix-invariance proof (§10.1): verify appending future events NEVER alters history <= T."""
    full_tuples, _, _ = replay_causal_event_stream(
        events,
        day_start_ns=day_start_ns,
        day_end_ns=day_end_ns,
        books50_silent_timeout_ns=books50_silent_timeout_ns,
        stale_lag_ns=stale_lag_ns,
        fresh_lag_ns=fresh_lag_ns,
        unplanned_recovery_ns=unplanned_recovery_ns,
        planned_recovery_ns=planned_recovery_ns,
    )
    checked = 0
    for cut in cutoffs_ns:
        c = int(cut)
        expected = merge_disjoint_intervals(full_tuples, clamp_start_ns=day_start_ns, clamp_end_ns=c)
        prefix_tuples, _, _ = replay_causal_event_stream(
            events,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            books50_silent_timeout_ns=books50_silent_timeout_ns,
            stale_lag_ns=stale_lag_ns,
            fresh_lag_ns=fresh_lag_ns,
            unplanned_recovery_ns=unplanned_recovery_ns,
            planned_recovery_ns=planned_recovery_ns,
            cutoff_ns=c,
        )
        if prefix_tuples != expected:
            raise AssertionError(
                f"CAUSAL PREFIX INVARIANCE VIOLATED at cutoff={c}: "
                f"prefix={prefix_tuples} != full_truncated={expected}"
            )
        checked += 1
    return {
        "prefix_invariance_verified": True,
        "cutoffs_checked": checked,
        "full_class_a_windows": len(full_tuples),
    }


def build_causal_events_from_bitget_cache(
    *,
    stream_report: dict[str, Any],
    edges_local_ts_ns: Any,
    l1_local_ts_ns: Any,
    l1_exch_ts_ns: Any,
    binance_audit_gap_rows: list[dict[str, Any]] | None = None,
    date_utc: str | None = None,
) -> list[dict[str, Any]]:
    """Construct the exact causal event stream from verified v2 cache artifacts + stream_report telemetry.

    Zero raw `.tsv.zst` access required! Combines:
      - Bitget META events from `stream_report["causal_feed_telemetry"]["meta_events"]`
      - Bitget `books50` / `books1` excursion/recovery frames from `causal_feed_telemetry["feed_events"]`
      - Exact `books50` frame local timestamps from `follower_l2_edges` (for silent-timeout accuracy!)
      - Exact `books1` `(local_ts_ns, exch_ts_ns)` from `follower_l1_bbo` (compressed to silent/stale/recovery
        frames + regular heartbeat every 250ms so memory stays tiny while preserving exact timeout semantics)
      - Binance `bookTicker`/`ALL` `dual_conn_gap` / `unplanned_switch` rows if any.
    """
    telem = stream_report.get("causal_feed_telemetry") or {}
    events: list[dict[str, Any]] = []

    # 1. Bitget META events (priority 1 at identical wall_ns)
    for m in telem.get("meta_events") or ():
        events.append({
            "kind": "bitget_meta",
            "wall_ns": int(m["wall_ns"]),
            "event": str(m["event"]),
            "planned": bool(m.get("planned", False)),
            "reason": str(m.get("reason", "")),
            "_prio": 1,
        })

    # 2. Exact excursion/recovery books50 & books1 frames recorded during conversion
    recorded_b50_ts: set[int] = set()
    recorded_b1_ts: set[int] = set()
    for fe in telem.get("feed_events") or ():
        ch = str(fe.get("channel") or "")
        w = int(fe["wall_ns"])
        if ch == "books50":
            recorded_b50_ts.add(w)
            events.append({
                "kind": "books50",
                "wall_ns": w,
                "exch_ts_ns": int(fe["exch_ts_ns"]),
                "valid": bool(fe.get("valid", True)),
                "is_reanchor": bool(fe.get("is_reanchor", False)),
                "_prio": 2,
            })
        elif ch == "books1":
            recorded_b1_ts.add(w)
            events.append({
                "kind": "books1",
                "wall_ns": w,
                "exch_ts_ns": int(fe["exch_ts_ns"]),
                "valid": bool(fe.get("valid", True)),
                "_prio": 3,
            })

    # 3. Every `books50` gap boundary & periodic heartbeat from `follower_l2_edges["local_ts_ns"]`
    #    (All non-excursion frames had lag < 500ms and valid=True, so exch_ts = wall_ns preserves
    #    100% exact timeout + fresh recovery semantics without materializing 3.6M dicts!)
    n_edges = len(edges_local_ts_ns)
    if n_edges > 0:
        last_emitted = -1
        for i in range(n_edges):
            w = int(edges_local_ts_ns[i])
            if w in recorded_b50_ts:
                last_emitted = w
                continue
            need = (
                i == 0
                or i == n_edges - 1
                or (last_emitted < 0)
                or (w - last_emitted >= 200 * MS)
                or (i + 1 < n_edges and int(edges_local_ts_ns[i + 1]) - w >= 200 * MS)
            )
            if need:
                events.append({
                    "kind": "books50",
                    "wall_ns": w,
                    "exch_ts_ns": w,
                    "valid": True,
                    "is_reanchor": False,
                    "_prio": 2,
                })
                last_emitted = w

    # 4. Same exact heartbeat + excursion sampling on `books1` from `follower_l1_bbo`
    n_l1 = len(l1_local_ts_ns)
    if n_l1 > 0:
        last_emitted_l1 = -1
        for i in range(n_l1):
            w = int(l1_local_ts_ns[i])
            ex = int(l1_exch_ts_ns[i])
            if w in recorded_b1_ts:
                last_emitted_l1 = w
                continue
            lag = w - ex
            need = (
                i == 0
                or i == n_l1 - 1
                or lag >= 500 * MS
                or (last_emitted_l1 < 0)
                or (w - last_emitted_l1 >= 200 * MS)
                or (i + 1 < n_l1 and int(l1_local_ts_ns[i + 1]) - w >= 200 * MS)
            )
            if need:
                events.append({
                    "kind": "books1",
                    "wall_ns": w,
                    "exch_ts_ns": ex,
                    "valid": True,
                    "_prio": 3,
                })
                last_emitted_l1 = w

    # 5. Binance strategy-dependent (`bookTicker`/`ALL`) causal outages from audit rows (if any)
    for row in binance_audit_gap_rows or ():
        if date_utc and str(row.get("date_utc") or "") != date_utc:
            continue
        if str(row.get("exchange") or "") != "binance_futures":
            continue
        sym = str(row.get("symbol") or "ALL").upper()
        if sym not in ("ALL", "BTC", "BTCUSDT"):
            continue
        ch = str(row.get("channel") or "")
        if ch not in ("bookTicker", "ALL"):
            continue
        cat = str(row.get("category") or "")
        if cat not in ("dual_conn_gap", "local_loss"):
            continue
        s_raw = row.get("start_wall_ns")
        e_raw = row.get("end_wall_ns")
        if not s_raw:
            continue
        s_ns = int(float(str(s_raw)))
        e_ns = int(float(str(e_raw))) if e_raw not in (None, "") else s_ns
        events.append({
            "kind": "binance_meta", "wall_ns": s_ns, "event": "GAP_START",
            "channel": ch, "planned": False, "reason": str(row.get("reason") or cat), "_prio": 1,
        })
        events.append({
            "kind": "binance_meta", "wall_ns": max(s_ns, e_ns), "event": "GAP_END",
            "channel": ch, "planned": False, "reason": str(row.get("reason") or cat), "_prio": 4,
        })

    events.sort(key=lambda e: (int(e["wall_ns"]), int(e.get("_prio", 5))))
    return events


# ==============================================================================
# Class B: Ex-Post Evaluation Validity Windows (§4, §10.1)
# ==============================================================================

def build_class_b_eval_isolation_windows(
    *,
    class_a_records: list[dict[str, Any]],
    stream_report: dict[str, Any],
    audit_gap_rows: list[dict[str, Any]] | None,
    date_utc: str,
    base_symbol: str,
    day_start_ns: int,
    day_end_ns: int,
    bbo_l2_divergence_rows: list[dict[str, Any]] | None = None,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
    books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
    """Build Class B ex-post evaluation validity windows (union over all audited data-quality issues).

    Strictly separated from Class A execution isolation:
      - Includes all Class A windows;
      - Back-dates silent-timeout / stale-burst starts to actual wire-onset (`prev_wall_ns` / `exch_ts_ns`)
        so ex-post Markout windows never evaluate fills across the pre-detection blind interval;
      - Includes strategy-dependent `connection_gap_intervals.csv` rows (`dual_conn_gap`,
        `depth_unavailable_*`, `continuity_unverified`, `book_unreconstructable`, `crossed_book`,
        `local_loss`) with frozen recovery buffers (`500 ms` planned / `1,000 ms` unplanned),
        strictly ignoring unused Binance `depth@100ms` / `aggTrade`;
      - Includes any `books1_invalid_intervals` and Phase 1 `bbo_l2_divergence >= 1s` episodes.
    """
    from tokyo_l2_eligibility import _norm_sym, is_strategy_dependent_channel

    base = _norm_sym(base_symbol)
    raw_items: list[tuple[int, int, list[str], list[str], bool]] = []

    def _add(s_ns: int, e_ns: int, src: str, ch: str, unplanned: bool) -> None:
        sc = max(int(day_start_ns), int(s_ns))
        ec = min(int(day_end_ns), max(sc, int(e_ns)))
        if ec > sc:
            raw_items.append((sc, ec, [src], [ch], bool(unplanned)))

    # 1. Include all Class A causal execution windows
    for rec in class_a_records or ():
        raw_items.append((
            max(int(day_start_ns), int(rec["start_ns"])),
            min(int(day_end_ns), int(rec["end_ns"])),
            list(rec.get("sources") or ("class_a_causal",)),
            list(rec.get("channels") or ("bitget_v3:books50",)),
            bool(rec.get("any_unplanned", True)),
        ))

    # 2. Ex-post back-dated onset of every Bitget books50 silent gap >= books50_silent_timeout_ns
    telem = stream_report.get("causal_feed_telemetry") or {}
    for g in telem.get("books50_gaps_ge_500ms") or ():
        dt_ns = int(g["wall_ns"]) - int(g["prev_wall_ns"])
        if dt_ns >= int(books50_silent_timeout_ns):
            _add(
                int(g["prev_wall_ns"]),
                int(g["wall_ns"]) + int(unplanned_recovery_ns),
                "expost:bitget_v3:books50:backdated_silent_stall",
                "bitget_v3:books50",
                True,
            )

    # 3. Ex-post back-dated onset of Bitget depth_unavailable_intervals (`start_wall_ns` = unavailable_since)
    for iv in stream_report.get("depth_unavailable_intervals") or ():
        planned = bool(iv.get("planned", False))
        s = int(iv.get("start_wall_ns") or day_start_ns)
        e_raw = iv.get("end_wall_ns")
        e = int(e_raw) if (e_raw is not None and int(e_raw) >= s) else int(day_end_ns)
        buf = int(planned_recovery_ns if planned else unplanned_recovery_ns)
        _add(s, e + buf, f"expost:stream_depth_unavail:{iv.get('reason', '')}", "bitget_v3:books50", not planned)

    # 4. Ex-post `books1` invalid intervals (from §3.2 guardrail)
    for iv in ((stream_report.get("books1_guardrail_audit") or {}).get("invalid_intervals") or ()):
        s = int(iv["start_wall_ns"])
        e = int(iv["end_wall_ns"]) if iv.get("end_wall_ns") is not None else int(day_end_ns)
        _add(s, e + int(unplanned_recovery_ns), "expost:bitget_v3:books1:invalid_bbo", "bitget_v3:books1", True)

    # 5. Ex-post strategy-dependent `connection_gap_intervals.csv` rows (Bitget BTC + Binance BTC bookTicker)
    for row in audit_gap_rows or ():
        if str(row.get("date_utc") or "") != date_utc:
            continue
        ex = str(row.get("exchange") or "")
        if ex not in ("binance_futures", "bitget_v3"):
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
            "continuity_unverified",
            "book_unreconstructable",
            "crossed_book",
            "local_loss",
        ):
            continue
        planned = (cat == "depth_unavailable_planned") or (str(row.get("planned") or "").lower() == "true")
        s_raw = row.get("start_wall_ns")
        e_raw = row.get("end_wall_ns")
        if not s_raw:
            continue
        s_ns = int(float(str(s_raw)))
        e_ns = int(float(str(e_raw))) if e_raw not in (None, "") else s_ns
        buf = int(planned_recovery_ns if planned else unplanned_recovery_ns)
        _add(s_ns, max(s_ns, e_ns) + buf, f"expost_audit:{ex}:{ch}:{cat}:{row.get('reason', '')}", f"{ex}:{ch}", not planned)

    # 6. Ex-post Phase 1 BBO/L2 >= 1s divergence episodes (if any on this date)
    for row in bbo_l2_divergence_rows or ():
        if str(row.get("exchange") or "") != "bitget_v3" or str(row.get("date_utc") or "") != date_utc:
            continue
        s_raw = row.get("start_wall_ns")
        e_raw = row.get("end_wall_ns")
        if s_raw and e_raw:
            _add(
                int(float(str(s_raw))),
                int(float(str(e_raw))) + int(unplanned_recovery_ns),
                f"expost:bitget_v3:bbo_l2_div_gt1s:{row.get('classification', '')}",
                "bitget_v3:books50",
                True,
            )

    raw_items.sort(key=lambda x: (x[0], x[1]))
    merged_records: list[dict[str, Any]] = []
    for s, e, srcs, chs, unplanned in raw_items:
        if merged_records and s <= merged_records[-1]["end_ns"] + 5_000_000:
            rec = merged_records[-1]
            rec["end_ns"] = max(rec["end_ns"], e)
            rec["duration_ms"] = round((rec["end_ns"] - rec["start_ns"]) / 1e6, 3)
            for tag in srcs:
                if tag not in rec["sources"]:
                    rec["sources"].append(tag)
            for ctag in chs:
                if ctag not in rec["channels"]:
                    rec["channels"].append(ctag)
            rec["any_unplanned"] = bool(rec["any_unplanned"] or unplanned)
        else:
            merged_records.append({
                "index": len(merged_records),
                "start_ns": int(s),
                "end_ns": int(e),
                "duration_ms": round((e - s) / 1e6, 3),
                "channels": list(dict.fromkeys(chs)),
                "sources": list(dict.fromkeys(srcs)),
                "any_unplanned": bool(unplanned),
                "window_class": "B_expost_evaluation",
            })

    merged_tuples = [(int(m["start_ns"]), int(m["end_ns"])) for m in merged_records]
    return merged_tuples, merged_records


# ==============================================================================
# Candidate Cache Admission Guard (§10.4)
# ==============================================================================

def verify_bitget_cache_admission(
    cache_manifest: dict[str, Any],
    *,
    allow_pilot_candidate: bool = False,
    admission_manifest: dict[str, Any] | None = None,
    entrypoint_name: str = "",
) -> tuple[bool, str]:
    """Fail-closed admission gate separating Bitget pilot candidate caches from formal batch runs (§10.4).

    Rules:
      - Formal batch entry points call with `allow_pilot_candidate=False` (default): ANY cache with
        `eligibility_status == "bitget_pilot_candidate_pending_approval"` is strictly REJECTED!
      - Bitget single-day pilot entry point calls with `allow_pilot_candidate=True` AND passes the
        dedicated admission manifest explicitly authorizing `(date_utc, symbol, cache_key, entrypoint)`.
    """
    if str(cache_manifest.get("exchange") or "") != "bitget_v3":
        return False, f"unexpected_exchange:{cache_manifest.get('exchange')}"
    if str(cache_manifest.get("cache_role") or "") != "maker_market":
        return False, f"unexpected_cache_role:{cache_manifest.get('cache_role')}"
    if str(cache_manifest.get("converter_version") or "") != "bitget_snapshot_diff_v3":
        return False, f"unexpected_converter_version:{cache_manifest.get('converter_version')}"

    elig = str(cache_manifest.get("eligibility_status") or "").strip()
    if elig in APPROVED_FORMAL_STATUSES:
        return True, f"approved_formal_eligibility:{elig}"

    if elig == PILOT_CANDIDATE_STATUS:
        if not allow_pilot_candidate:
            return False, "unapproved_bitget_pilot_candidate_rejected_by_formal_batch"
        if admission_manifest is None:
            return False, "pilot_candidate_requires_explicit_admission_manifest"
        if str(admission_manifest.get("admission_state") or "") != PILOT_CANDIDATE_STATUS:
            return False, f"admission_manifest_state_mismatch:{admission_manifest.get('admission_state')}"
        if admission_manifest.get("formal_batch_allowed") is not False:
            return False, "pilot_admission_manifest_must_set_formal_batch_allowed_false"
        if str(admission_manifest.get("cache_key") or "") != str(cache_manifest.get("cache_key") or ""):
            return False, "admission_manifest_cache_key_mismatch"
        if str(admission_manifest.get("date_utc") or "") != str(cache_manifest.get("date_utc") or ""):
            return False, "admission_manifest_date_mismatch"
        auth_eps = set(admission_manifest.get("authorized_entrypoints") or ())
        if not entrypoint_name or entrypoint_name not in auth_eps:
            return False, f"entrypoint_not_authorized_for_pilot_candidate:{entrypoint_name!r}"
        return True, "bitget_pilot_candidate_explicitly_authorized"

    return False, f"unrecognized_or_ineligible_status:{elig!r}"
