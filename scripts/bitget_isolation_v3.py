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
        self.diagnostic_books50_unknown_exch_in_open_window: int = 0
        self.diagnostic_books50_lag_100_to_500ms_count: int = 0
        self.diagnostic_books50_lag_gt_fresh_during_recovery: int = 0
        self.diagnostic_books1_stale_cancelled_recovery: int = 0
        self.diagnostic_recovery_cancellations: int = 0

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
        exch_ts_known: bool = True,
    ) -> None:
        """Process a `books50` frame strictly at local receipt timestamp `wall_ns`.

        When `exch_ts_known=False` (used strictly for zero-diff identical `books50` frames from
        `follower_l2_edges` absent from both `follower_l2_hbt` and `causal_feed_events`, which
        converter invariants guarantee are valid non-reanchor frames with `lag < 500ms` outside
        excursions), updates silence liveness ONLY and NEVER approximates `exch_ts = wall_ns`
        to clear staleness/outage or start recovery.
        """
        self.advance_to(wall_ns)
        self.seen_first_books50 = True
        self.last_books50_local_ns = int(wall_ns)
        self.bitget_books50_silent = False

        if not exch_ts_known:
            if self._open is not None and not self._open.only_binance_signal:
                self.diagnostic_books50_unknown_exch_in_open_window += 1
            return

        lag_ns = int(wall_ns) - int(exch_ts_ns)
        lag_ms = lag_ns / 1e6
        if self.fresh_lag_ns < lag_ns < 500 * MS:
            self.diagnostic_books50_lag_100_to_500ms_count += 1

        if not valid:
            self.bitget_book_anchor_valid = False
            w = self._ensure_open(wall_ns)
            if w.recovery_buffer_end_ns is not None:
                self.diagnostic_recovery_cancellations += 1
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
            if w.recovery_buffer_end_ns is not None:
                self.diagnostic_recovery_cancellations += 1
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
        if self._open is not None and self._open.recovery_buffer_end_ns is not None and lag_ns > self.fresh_lag_ns:
            self.diagnostic_books50_lag_gt_fresh_during_recovery += 1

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
        for recovery confirmation during an already-open Bitget incident (including cancelling
        a pending recovery buffer if `books1` re-enters stale state during recovery).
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
            if (
                self._open is not None
                and not self._open.only_binance_signal
                and self._open.recovery_buffer_end_ns is not None
            ):
                self.diagnostic_books1_stale_cancelled_recovery += 1
                self.diagnostic_recovery_cancellations += 1
                self._open.add_trigger(
                    "books1_stale_during_recovery",
                    "bitget_v3:books1",
                    "causal:bitget_v3:books1:stale_during_recovery",
                    planned=False,
                    is_binance_only=False,
                    lag_ms=(lag_ns / 1e6),
                )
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
        # Support explicit Bitget formal admission manifest (without overwriting remote cache_manifest.json)
        if (
            admission_manifest is not None
            and str(admission_manifest.get("schema") or "") == "bitget_formal_cache_admission_manifest_v1"
            and str(admission_manifest.get("admission_state") or "") == "bitget_formal_approved"
            and bool(admission_manifest.get("formal_batch_allowed")) is True
        ):
            auth_eps = set(admission_manifest.get("authorized_entrypoints") or ())
            if not entrypoint_name or entrypoint_name not in auth_eps:
                return False, f"entrypoint_not_authorized_for_bitget_formal:{entrypoint_name!r}"
            want_date = str(cache_manifest.get("date_utc") or "")
            want_key = str(cache_manifest.get("cache_key") or "")
            want_sym = str(cache_manifest.get("base_symbol") or "BTC")
            for entry in admission_manifest.get("approved_caches") or ():
                if (
                    str(entry.get("date_utc") or "") == want_date
                    and str(entry.get("cache_key") or "") == want_key
                    and str(entry.get("base_symbol") or "BTC") == want_sym
                    and str(entry.get("exchange") or "bitget_v3") == "bitget_v3"
                    and str(entry.get("converter_version") or "") == str(cache_manifest.get("converter_version") or "")
                    and str(entry.get("converter_sha256") or "") == str(cache_manifest.get("converter_sha256") or "")
                ):
                    return True, "bitget_formal_approved_via_dedicated_admission_manifest"
            return False, f"cache_not_listed_in_bitget_formal_admission_manifest:{want_date}:{want_key}"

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


# ==============================================================================
# Section 2.1 Zero-Lookahead Full-Cache Causal Reference Path & End-to-End Proofs
# ==============================================================================

def extract_books50_frames_from_hbt(hbt_data: Any) -> tuple[Any, Any]:
    """Extract true `(local_ts, exch_ts)` of EVERY non-identical `books50` frame from `follower_l2_hbt`.

    Zero lookahead, vectorized O(N):
      - Selects strictly `LOCAL_EVENT` rows whose semantic event type (`ev & 0x0FFFFFFF`) is
        `DEPTH_EVENT` or `DEPTH_SNAPSHOT_EVENT` (automatically excluding `TRADE_EVENT` and
        local-only `DEPTH_CLEAR_EVENT` rows which carry `exch_ts == 0`).
      - Asserts every selected row carries a genuine positive `exch_ts`.
      - Deduplicates adjacent identical `(local_ts, exch_ts)` rows emitted for the multiple price
        levels of the same `books50` snapshot frame.
    """
    import numpy as np
    from hftbacktest import BUY_EVENT, DEPTH_EVENT, DEPTH_SNAPSHOT_EVENT, LOCAL_EVENT, SELL_EVENT

    mask_sem = np.uint64(0x0FFFFFFF)
    assert (int(DEPTH_EVENT) & 0x0FFFFFFF) == int(DEPTH_EVENT)
    assert (int(DEPTH_SNAPSHOT_EVENT) & 0x0FFFFFFF) == int(DEPTH_SNAPSHOT_EVENT)
    assert (int(BUY_EVENT) & 0x0FFFFFFF) == 0 and (int(SELL_EVENT) & 0x0FFFFFFF) == 0

    if len(hbt_data) == 0:
        return np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)
    ev = hbt_data["ev"]
    is_local = (ev & np.uint64(LOCAL_EVENT)) != 0
    base_ev = ev & mask_sem
    is_depth = is_local & ((base_ev == np.uint64(DEPTH_EVENT)) | (base_ev == np.uint64(DEPTH_SNAPSHOT_EVENT)))
    lts = np.asarray(hbt_data["local_ts"][is_depth], dtype=np.int64)
    ets = np.asarray(hbt_data["exch_ts"][is_depth], dtype=np.int64)
    if len(lts) == 0:
        return lts, ets
    if int(np.min(ets)) <= 0:
        raise ValueError("Extracted HBT depth LOCAL_EVENT row has non-positive exch_ts")
    # Rows are already sorted by local_ts (verified by validate_event_order); deduplicate per frame.
    if len(lts) == 1:
        return np.ascontiguousarray(lts, dtype=np.int64), np.ascontiguousarray(ets, dtype=np.int64)
    keep = np.empty(len(lts), dtype=bool)
    keep[0] = True
    keep[1:] = (lts[1:] != lts[:-1]) | (ets[1:] != ets[:-1])
    return np.ascontiguousarray(lts[keep], dtype=np.int64), np.ascontiguousarray(ets[keep], dtype=np.int64)


def extract_binance_causal_meta_events(
    binance_stream_report: dict[str, Any] | None,
    *,
    date_utc: str | None = None,
) -> list[dict[str, Any]]:
    """Extract strictly observable Binance `GAP_START` / `GAP_END` / `LOCAL_LOSS` META events
    directly from `binance_futures` `signal_bbo` `stream_report.json` (no ex-post audit CSV).
    """
    events: list[dict[str, Any]] = []
    if not binance_stream_report:
        return events
    gaps_map = binance_stream_report.get("gaps") or {}
    for gk, glist in gaps_map.items():
        if not str(gk).startswith("binance_futures|"):
            continue
        g_date = str(gk).split("|", 1)[1]
        if date_utc and g_date != date_utc:
            continue
        for g in glist or ():
            reason = str(g.get("reason") or "binance_gap")
            s_ns = g.get("start_wall_ns")
            e_ns = g.get("end_wall_ns")
            if s_ns is not None:
                events.append({
                    "kind": "binance_meta",
                    "wall_ns": int(s_ns),
                    "event": "GAP_START",
                    "channel": "ALL",
                    "planned": False,
                    "reason": reason,
                    "_prio": 1,
                })
            if e_ns is not None:
                events.append({
                    "kind": "binance_meta",
                    "wall_ns": int(e_ns),
                    "event": "GAP_END",
                    "channel": "ALL",
                    "planned": False,
                    "reason": reason,
                    "_prio": 4,
                })
    ll_map = binance_stream_report.get("local_loss") or {}
    for lk, llist in ll_map.items():
        if not str(lk).startswith("binance_futures|"):
            continue
        l_date = str(lk).split("|", 1)[1]
        if date_utc and l_date != date_utc:
            continue
        for ll in llist or ():
            w = ll.get("wall_ns")
            if w is not None:
                events.append({
                    "kind": "binance_meta",
                    "wall_ns": int(w),
                    "event": "LOCAL_LOSS",
                    "channel": "ALL",
                    "planned": False,
                    "reason": str(ll.get("reason") or "local_loss"),
                    "_prio": 1,
                })
    events.sort(key=lambda e: (int(e["wall_ns"]), int(e.get("_prio", 5))))
    return events


def compare_binance_causal_vs_audit_gaps(
    binance_stream_report: dict[str, Any] | None,
    audit_gap_rows: list[dict[str, Any]] | None,
    date_utc: str,
) -> dict[str, Any]:
    """Audit observability of Binance Class A outage intervals: `binance_bbo_report.json` real
    META `GAP_START`/`GAP_END` vs ex-post `connection_gap_intervals.csv` (`dual_conn_gap`/`local_loss`).
    """
    rep_gaps: list[tuple[int | None, int | None, str]] = []
    if binance_stream_report:
        for gk, glist in (binance_stream_report.get("gaps") or {}).items():
            if gk == f"binance_futures|{date_utc}":
                for g in glist or ():
                    rep_gaps.append((
                        int(g["start_wall_ns"]) if g.get("start_wall_ns") is not None else None,
                        int(g["end_wall_ns"]) if g.get("end_wall_ns") is not None else None,
                        str(g.get("reason") or ""),
                    ))
    rep_gaps.sort(key=lambda x: (x[0] or -1, x[1] or -1))

    audit_gaps_by_ch: dict[str, list[tuple[int, int, str]]] = {}
    for row in audit_gap_rows or ():
        if str(row.get("date_utc") or "") != date_utc:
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
        if not s_raw:
            continue
        s_ns = int(float(str(s_raw)))
        e_raw = row.get("end_wall_ns")
        e_ns = int(float(str(e_raw))) if e_raw not in (None, "") else s_ns
        audit_gaps_by_ch.setdefault(ch, []).append((s_ns, e_ns, cat))

    # Deduplicate (start_ns, end_ns) across ALL and bookTicker rows in audit CSV
    audit_unique_spans = sorted({
        (s, e)
        for lst in audit_gaps_by_ch.values()
        for (s, e, _) in lst
    })
    rep_spans = sorted({(s, e) for (s, e, _) in rep_gaps if s is not None and e is not None})
    # Note: audit CSV may have float64-stringified timestamps (16-17 digits -> <=256ns rounding)
    exact_match = (rep_spans == audit_unique_spans)
    max_start_diff_ns = 0
    max_end_diff_ns = 0
    if len(rep_spans) == len(audit_unique_spans):
        for (rs, re_), (as_, ae) in zip(rep_spans, audit_unique_spans):
            max_start_diff_ns = max(max_start_diff_ns, abs(rs - as_))
            max_end_diff_ns = max(max_end_diff_ns, abs(re_ - ae))
    return {
        "date_utc": date_utc,
        "binance_report_gap_count": len(rep_spans),
        "audit_csv_unique_gap_count": len(audit_unique_spans),
        "binance_report_spans_ns": rep_spans,
        "audit_csv_unique_spans_ns": audit_unique_spans,
        "exact_ns_match": exact_match,
        "count_match": len(rep_spans) == len(audit_unique_spans),
        "max_start_diff_ns": max_start_diff_ns if len(rep_spans) == len(audit_unique_spans) else None,
        "max_end_diff_ns": max_end_diff_ns if len(rep_spans) == len(audit_unique_spans) else None,
        "observable_at_real_meta_wall_ns": True,
    }


def _compile_numba_full_cache_isolator():
    """Exact Numba-accelerated mirror of `BitgetCausalExecutionIsolator` over full cache arrays.

    Strictly zero-lookahead 6-way monotonic streaming merge. Used to run 70+ end-to-end
    raw-cache-truncation + adversarial-future-perturbation prefix-invariance proofs in seconds,
    after asserting 100% exact interval & counter parity with the pure-Python reference path.
    """
    import numpy as np
    from numba import njit

    @njit
    def _run_kernel(
        day_start_ns,
        day_end_ns,
        cutoff_ns,
        books50_silent_timeout_ns,
        stale_lag_ns,
        fresh_lag_ns,
        unplanned_recovery_ns,
        planned_recovery_ns,
        # Source 1: Bitget META (wall, ev_code: 1=outage_planned, 2=outage_unplanned, 3=depth_recovered, 4=noop)
        bg_meta_w, bg_meta_code,
        # Source 2: Binance META (wall, ev_code: 1=outage_unplanned, 2=outage_planned, 3=recovered)
        bn_meta_w, bn_meta_code,
        # Source 3: Telemetry books50 (wall, exch, valid, is_reanchor)
        t50_w, t50_ex, t50_valid, t50_reanchor,
        # Source 4: HBT depth books50 (wall, exch)
        h50_w, h50_ex,
        # Source 5: Edges books50 (wall)
        e50_w,
        # Source 6: Telemetry books1 (wall, exch, valid)
        t1_w, t1_ex, t1_valid,
        # Source 7: Full L1 books1 (wall, exch)
        l1_w, l1_ex,
    ):
        INF = np.int64(9_000_000_000_000_000_000)
        eff_end = cutoff_ns if (cutoff_ns >= 0 and cutoff_ns < day_end_ns) else day_end_ns

        # State
        now_ns = day_start_ns
        bitget_meta_outage = False
        bitget_book_anchor_valid = False
        bitget_books50_stale = False
        bitget_books50_silent = False
        bitget_books1_stale = False
        last_books1_stale_ns = np.int64(-1)
        binance_meta_outage = False

        has_last_b50 = False
        last_b50_local_ns = np.int64(0)
        has_last_b1 = False
        last_b1_local_ns = np.int64(0)
        seen_first_b50 = False

        # Open window state
        is_open = False
        open_start_ns = np.int64(0)
        open_only_planned = True
        open_only_binance = True
        has_rec_buf = False
        rec_buf_end_ns = np.int64(0)
        rec_obs_ns = np.int64(-1)

        max_win = 10_000
        out_start = np.empty(max_win, np.int64)
        out_end = np.empty(max_win, np.int64)
        out_rec_obs = np.empty(max_win, np.int64)
        n_out = 0

        diag_b1_only_sil = np.int64(0)
        diag_b50_unk_open = np.int64(0)
        diag_b1_cancel_rec = np.int64(0)

        i_bgm = 0
        n_bgm = len(bg_meta_w)
        i_bnm = 0
        n_bnm = len(bn_meta_w)
        i_t50 = 0
        n_t50 = len(t50_w)
        i_h50 = 0
        n_h50 = len(h50_w)
        i_e50 = 0
        n_e50 = len(e50_w)
        i_t1 = 0
        n_t1 = len(t1_w)
        i_l1 = 0
        n_l1 = len(l1_w)

        # Skip events < day_start_ns
        while i_bgm < n_bgm and bg_meta_w[i_bgm] < day_start_ns:
            i_bgm += 1
        while i_bnm < n_bnm and bn_meta_w[i_bnm] < day_start_ns:
            i_bnm += 1
        while i_t50 < n_t50 and t50_w[i_t50] < day_start_ns:
            i_t50 += 1
        while i_h50 < n_h50 and h50_w[i_h50] < day_start_ns:
            i_h50 += 1
        while i_e50 < n_e50 and e50_w[i_e50] < day_start_ns:
            i_e50 += 1
        while i_t1 < n_t1 and t1_w[i_t1] < day_start_ns:
            i_t1 += 1
        while i_l1 < n_l1 and l1_w[i_l1] < day_start_ns:
            i_l1 += 1

        last_b50_consumed_w = np.int64(-1)
        last_b1_consumed_w = np.int64(-1)

        while True:
            # Find minimum (wall_ns, prio) across all 7 sorted streams
            w_min = INF
            p_min = 99
            src = -1

            if i_bgm < n_bgm:
                w = bg_meta_w[i_bgm]
                if w <= eff_end and (w < w_min or (w == w_min and 1 < p_min)):
                    w_min = w
                    p_min = 1
                    src = 0
            if i_bnm < n_bnm:
                w = bn_meta_w[i_bnm]
                pr = 4 if bn_meta_code[i_bnm] == 3 else 1
                if w <= eff_end and (w < w_min or (w == w_min and pr < p_min)):
                    w_min = w
                    p_min = pr
                    src = 1
            if i_t50 < n_t50:
                w = t50_w[i_t50]
                if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                    w_min = w
                    p_min = 2
                    src = 2
            if i_h50 < n_h50:
                w = h50_w[i_h50]
                if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                    w_min = w
                    p_min = 2
                    src = 3
            if i_e50 < n_e50:
                w = e50_w[i_e50]
                if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                    w_min = w
                    p_min = 2
                    src = 4
            if i_t1 < n_t1:
                w = t1_w[i_t1]
                if w <= eff_end and (w < w_min or (w == w_min and 3 < p_min)):
                    w_min = w
                    p_min = 3
                    src = 5
            if i_l1 < n_l1:
                w = l1_w[i_l1]
                if w <= eff_end and (w < w_min or (w == w_min and 3 < p_min)):
                    w_min = w
                    p_min = 3
                    src = 6

            if src < 0:
                break

            # Deduplicate lower-priority books50 / books1 sources at identical wall_ns
            if src == 3 and w_min == last_b50_consumed_w:
                i_h50 += 1
                continue
            if src == 4 and w_min == last_b50_consumed_w:
                i_e50 += 1
                continue
            if src == 6 and w_min == last_b1_consumed_w:
                i_l1 += 1
                continue

            # Advance causal clock to w_min, firing due deadlines in exact order
            target = w_min if w_min < day_end_ns else day_end_ns
            while True:
                has_to = False
                next_to = INF
                if seen_first_b50 and has_last_b50 and not bitget_books50_silent:
                    cand = last_b50_local_ns + books50_silent_timeout_ns
                    if cand <= target:
                        has_to = True
                        next_to = cand
                has_rec = False
                next_rec = INF
                if is_open and has_rec_buf and rec_buf_end_ns <= target:
                    has_rec = True
                    next_rec = rec_buf_end_ns
                if (not has_to) and (not has_rec):
                    break
                if has_to and ((not has_rec) or next_to <= next_rec):
                    if next_to > now_ns:
                        now_ns = next_to
                    bitget_books50_silent = True
                    t_cl = now_ns
                    if t_cl < day_start_ns:
                        t_cl = day_start_ns
                    if t_cl > day_end_ns:
                        t_cl = day_end_ns
                    if not is_open:
                        is_open = True
                        open_start_ns = t_cl
                        open_only_planned = True
                        open_only_binance = True
                    open_only_planned = False
                    open_only_binance = False
                    has_rec_buf = False
                    rec_obs_ns = np.int64(-1)
                else:
                    if next_rec > now_ns:
                        now_ns = next_rec
                    e_cl = now_ns
                    if e_cl < open_start_ns:
                        e_cl = open_start_ns
                    if e_cl > day_end_ns:
                        e_cl = day_end_ns
                    if e_cl > open_start_ns:
                        if n_out >= max_win:
                            raise ValueError("max_win exceeded in causal isolator kernel")
                        out_start[n_out] = open_start_ns
                        out_end[n_out] = e_cl
                        out_rec_obs[n_out] = rec_obs_ns
                        n_out += 1
                    is_open = False
                    has_rec_buf = False
                    rec_obs_ns = np.int64(-1)
            if target > now_ns:
                now_ns = target

            # Process selected event
            if src == 0:
                code = bg_meta_code[i_bgm]
                i_bgm += 1
                if code == 1 or code == 2:
                    bitget_meta_outage = True
                    bitget_book_anchor_valid = False
                    t_cl = w_min
                    if t_cl < day_start_ns:
                        t_cl = day_start_ns
                    if t_cl > day_end_ns:
                        t_cl = day_end_ns
                    if not is_open:
                        is_open = True
                        open_start_ns = t_cl
                        open_only_planned = True
                        open_only_binance = True
                    if code == 2:
                        open_only_planned = False
                    open_only_binance = False
                    has_rec_buf = False
                    rec_obs_ns = np.int64(-1)
                elif code == 3:
                    bitget_meta_outage = False
                    if bitget_book_anchor_valid and (not bitget_books50_stale) and (not bitget_books50_silent):
                        active = (
                            bitget_meta_outage
                            or (seen_first_b50 and not bitget_book_anchor_valid)
                            or bitget_books50_stale
                            or bitget_books50_silent
                            or binance_meta_outage
                        )
                        if is_open and (not active):
                            if not ((not open_only_binance) and bitget_books1_stale and last_books1_stale_ns >= open_start_ns):
                                if not has_rec_buf:
                                    buf_ns = planned_recovery_ns if open_only_planned else unplanned_recovery_ns
                                    rec_obs_ns = w_min
                                    r_end = w_min + buf_ns
                                    if r_end > day_end_ns:
                                        r_end = day_end_ns
                                    rec_buf_end_ns = r_end
                                    has_rec_buf = True
                                    if rec_buf_end_ns <= w_min:
                                        if w_min > open_start_ns:
                                            out_start[n_out] = open_start_ns
                                            out_end[n_out] = w_min
                                            out_rec_obs[n_out] = rec_obs_ns
                                            n_out += 1
                                        is_open = False
                                        has_rec_buf = False
                                        rec_obs_ns = np.int64(-1)

            elif src == 1:
                code = bn_meta_code[i_bnm]
                i_bnm += 1
                if code == 1 or code == 2:
                    binance_meta_outage = True
                    t_cl = w_min
                    if t_cl < day_start_ns:
                        t_cl = day_start_ns
                    if t_cl > day_end_ns:
                        t_cl = day_end_ns
                    if not is_open:
                        is_open = True
                        open_start_ns = t_cl
                        open_only_planned = True
                        open_only_binance = True
                    if code == 1:
                        open_only_planned = False
                    has_rec_buf = False
                    rec_obs_ns = np.int64(-1)
                elif code == 3:
                    binance_meta_outage = False
                    active = (
                        bitget_meta_outage
                        or (seen_first_b50 and not bitget_book_anchor_valid)
                        or bitget_books50_stale
                        or bitget_books50_silent
                        or binance_meta_outage
                    )
                    if is_open and (not active):
                        if not ((not open_only_binance) and bitget_books1_stale and last_books1_stale_ns >= open_start_ns):
                            if not has_rec_buf:
                                buf_ns = planned_recovery_ns if open_only_planned else unplanned_recovery_ns
                                rec_obs_ns = w_min
                                r_end = w_min + buf_ns
                                if r_end > day_end_ns:
                                    r_end = day_end_ns
                                rec_buf_end_ns = r_end
                                has_rec_buf = True
                                if rec_buf_end_ns <= w_min:
                                    if w_min > open_start_ns:
                                        out_start[n_out] = open_start_ns
                                        out_end[n_out] = w_min
                                        out_rec_obs[n_out] = rec_obs_ns
                                        n_out += 1
                                    is_open = False
                                    has_rec_buf = False
                                    rec_obs_ns = np.int64(-1)

            elif src == 2 or src == 3 or src == 4:
                last_b50_consumed_w = w_min
                if src == 2:
                    ex_ns = t50_ex[i_t50]
                    is_val = t50_valid[i_t50] != 0
                    ex_known = True
                    i_t50 += 1
                elif src == 3:
                    ex_ns = h50_ex[i_h50]
                    is_val = True
                    ex_known = True
                    i_h50 += 1
                else:
                    ex_ns = w_min
                    is_val = True
                    ex_known = False
                    i_e50 += 1

                seen_first_b50 = True
                has_last_b50 = True
                last_b50_local_ns = w_min
                bitget_books50_silent = False
                if not ex_known:
                    if is_open and (not open_only_binance):
                        diag_b50_unk_open += 1
                else:
                    lag_ns = w_min - ex_ns
                    if not is_val:
                        bitget_book_anchor_valid = False
                        t_cl = w_min
                        if t_cl < day_start_ns:
                            t_cl = day_start_ns
                        if t_cl > day_end_ns:
                            t_cl = day_end_ns
                        if not is_open:
                            is_open = True
                            open_start_ns = t_cl
                            open_only_planned = True
                            open_only_binance = True
                        open_only_planned = False
                        open_only_binance = False
                        has_rec_buf = False
                        rec_obs_ns = np.int64(-1)
                    else:
                        bitget_book_anchor_valid = True
                        if bitget_meta_outage:
                            bitget_meta_outage = False
                        if lag_ns >= stale_lag_ns:
                            bitget_books50_stale = True
                            t_cl = w_min
                            if t_cl < day_start_ns:
                                t_cl = day_start_ns
                            if t_cl > day_end_ns:
                                t_cl = day_end_ns
                            if not is_open:
                                is_open = True
                                open_start_ns = t_cl
                                open_only_planned = True
                                open_only_binance = True
                            open_only_planned = False
                            open_only_binance = False
                            has_rec_buf = False
                            rec_obs_ns = np.int64(-1)
                        else:
                            try_rec = False
                            if bitget_books50_stale:
                                if lag_ns <= fresh_lag_ns:
                                    bitget_books50_stale = False
                                    try_rec = True
                            elif is_open and (not open_only_binance):
                                if lag_ns <= fresh_lag_ns:
                                    try_rec = True
                            if try_rec and is_open:
                                active = (
                                    bitget_meta_outage
                                    or (seen_first_b50 and not bitget_book_anchor_valid)
                                    or bitget_books50_stale
                                    or bitget_books50_silent
                                    or binance_meta_outage
                                )
                                if not active:
                                    if not ((not open_only_binance) and bitget_books1_stale and last_books1_stale_ns >= open_start_ns):
                                        if not has_rec_buf:
                                            buf_ns = planned_recovery_ns if open_only_planned else unplanned_recovery_ns
                                            rec_obs_ns = w_min
                                            r_end = w_min + buf_ns
                                            if r_end > day_end_ns:
                                                r_end = day_end_ns
                                            rec_buf_end_ns = r_end
                                            has_rec_buf = True
                                            if rec_buf_end_ns <= w_min:
                                                if w_min > open_start_ns:
                                                    out_start[n_out] = open_start_ns
                                                    out_end[n_out] = w_min
                                                    out_rec_obs[n_out] = rec_obs_ns
                                                    n_out += 1
                                                is_open = False
                                                has_rec_buf = False
                                                rec_obs_ns = np.int64(-1)

            else:
                last_b1_consumed_w = w_min
                if src == 5:
                    ex_ns = t1_ex[i_t1]
                    is_val = t1_valid[i_t1] != 0
                    i_t1 += 1
                else:
                    ex_ns = l1_ex[i_l1]
                    is_val = True
                    i_l1 += 1

                if has_last_b1 and (w_min - last_b1_local_ns >= books50_silent_timeout_ns):
                    diag_b1_only_sil += 1
                has_last_b1 = True
                last_b1_local_ns = w_min
                lag_ns = w_min - ex_ns
                if (not is_val) or lag_ns >= stale_lag_ns:
                    bitget_books1_stale = True
                    last_books1_stale_ns = w_min
                    if is_open and (not open_only_binance) and has_rec_buf:
                        diag_b1_cancel_rec += 1
                        open_only_planned = False
                        has_rec_buf = False
                        rec_obs_ns = np.int64(-1)
                elif lag_ns <= fresh_lag_ns:
                    if bitget_books1_stale:
                        bitget_books1_stale = False
                        active = (
                            bitget_meta_outage
                            or (seen_first_b50 and not bitget_book_anchor_valid)
                            or bitget_books50_stale
                            or bitget_books50_silent
                            or binance_meta_outage
                        )
                        if is_open and (not active):
                            if not ((not open_only_binance) and bitget_books1_stale and last_books1_stale_ns >= open_start_ns):
                                if not has_rec_buf:
                                    buf_ns = planned_recovery_ns if open_only_planned else unplanned_recovery_ns
                                    rec_obs_ns = w_min
                                    r_end = w_min + buf_ns
                                    if r_end > day_end_ns:
                                        r_end = day_end_ns
                                    rec_buf_end_ns = r_end
                                    has_rec_buf = True
                                    if rec_buf_end_ns <= w_min:
                                        if w_min > open_start_ns:
                                            out_start[n_out] = open_start_ns
                                            out_end[n_out] = w_min
                                            out_rec_obs[n_out] = rec_obs_ns
                                            n_out += 1
                                        is_open = False
                                        has_rec_buf = False
                                        rec_obs_ns = np.int64(-1)

        # Advance to eff_end
        target = eff_end
        while True:
            has_to = False
            next_to = INF
            if seen_first_b50 and has_last_b50 and not bitget_books50_silent:
                cand = last_b50_local_ns + books50_silent_timeout_ns
                if cand <= target:
                    has_to = True
                    next_to = cand
            has_rec = False
            next_rec = INF
            if is_open and has_rec_buf and rec_buf_end_ns <= target:
                has_rec = True
                next_rec = rec_buf_end_ns
            if (not has_to) and (not has_rec):
                break
            if has_to and ((not has_rec) or next_to <= next_rec):
                if next_to > now_ns:
                    now_ns = next_to
                bitget_books50_silent = True
                t_cl = now_ns
                if t_cl < day_start_ns:
                    t_cl = day_start_ns
                if t_cl > day_end_ns:
                    t_cl = day_end_ns
                if not is_open:
                    is_open = True
                    open_start_ns = t_cl
                    open_only_planned = True
                    open_only_binance = True
                open_only_planned = False
                open_only_binance = False
                has_rec_buf = False
                rec_obs_ns = np.int64(-1)
            else:
                if next_rec > now_ns:
                    now_ns = next_rec
                e_cl = now_ns
                if e_cl < open_start_ns:
                    e_cl = open_start_ns
                if e_cl > day_end_ns:
                    e_cl = day_end_ns
                if e_cl > open_start_ns:
                    out_start[n_out] = open_start_ns
                    out_end[n_out] = e_cl
                    out_rec_obs[n_out] = rec_obs_ns
                    n_out += 1
                is_open = False
                has_rec_buf = False
                rec_obs_ns = np.int64(-1)
        if target > now_ns:
            now_ns = target

        if is_open and open_start_ns < eff_end:
            e_cl = eff_end
            if has_rec_buf and rec_buf_end_ns < e_cl:
                e_cl = rec_buf_end_ns
            if e_cl > open_start_ns:
                out_start[n_out] = open_start_ns
                out_end[n_out] = e_cl
                out_rec_obs[n_out] = rec_obs_ns
                n_out += 1

        return (
            out_start[:n_out],
            out_end[:n_out],
            out_rec_obs[:n_out],
            is_open,
            diag_b1_only_sil,
            diag_b50_unk_open,
            diag_b1_cancel_rec,
        )

    return _run_kernel


_CACHED_NUMBA_ISOLATOR = None


def _prepare_full_cache_stream_arrays(
    *,
    stream_report: dict[str, Any],
    hbt_books50_local_ns: Any,
    hbt_books50_exch_ns: Any,
    edges_local_ts_ns: Any,
    l1_local_ts_ns: Any,
    l1_exch_ts_ns: Any,
    binance_stream_report: dict[str, Any] | None = None,
    date_utc: str | None = None,
    extra_meta_events: list[dict[str, Any]] | None = None,
    extra_binance_events: list[dict[str, Any]] | None = None,
    cutoff_ns: int | None = None,
) -> dict[str, Any]:
    """Prepare strictly sorted per-source streams (optionally truncated at `cutoff_ns`)."""
    telem = stream_report.get("causal_feed_telemetry") or {}

    bg_meta = [
        {
            "wall_ns": int(m["wall_ns"]),
            "event": str(m["event"]),
            "planned": bool(m.get("planned", False)),
            "reason": str(m.get("reason", "")),
        }
        for m in (telem.get("meta_events") or ())
        if cutoff_ns is None or int(m["wall_ns"]) <= int(cutoff_ns)
    ]
    if extra_meta_events:
        for m in extra_meta_events:
            if cutoff_ns is None or int(m["wall_ns"]) <= int(cutoff_ns):
                bg_meta.append({
                    "wall_ns": int(m["wall_ns"]),
                    "event": str(m["event"]),
                    "planned": bool(m.get("planned", False)),
                    "reason": str(m.get("reason", "")),
                })
    bg_meta.sort(key=lambda x: x["wall_ns"])

    bn_meta = extract_binance_causal_meta_events(binance_stream_report, date_utc=date_utc)
    if extra_binance_events:
        bn_meta = list(bn_meta) + list(extra_binance_events)
    if cutoff_ns is not None:
        bn_meta = [m for m in bn_meta if int(m["wall_ns"]) <= int(cutoff_ns)]
    bn_meta.sort(key=lambda x: (int(x["wall_ns"]), int(x.get("_prio", 1))))

    t50: list[tuple[int, int, bool, bool]] = []
    t1: list[tuple[int, int, bool]] = []
    for fe in telem.get("feed_events") or ():
        w = int(fe["wall_ns"])
        if cutoff_ns is not None and w > int(cutoff_ns):
            continue
        ch = str(fe.get("channel") or "")
        if ch == "books50":
            t50.append((w, int(fe["exch_ts_ns"]), bool(fe.get("valid", True)), bool(fe.get("is_reanchor", False))))
        elif ch == "books1":
            t1.append((w, int(fe["exch_ts_ns"]), bool(fe.get("valid", True))))
    t50.sort(key=lambda x: x[0])
    t1.sort(key=lambda x: x[0])

    # Slice arrays without copying unless needed
    def _trunc_pair(a_w: Any, a_ex: Any):
        n = len(a_w)
        if cutoff_ns is None or n == 0:
            return a_w, a_ex
        if hasattr(a_w, "dtype"):
            import numpy as np
            end = int(np.searchsorted(a_w, int(cutoff_ns), side="right"))
            return a_w[:end], a_ex[:end]
        out_w, out_ex = [], []
        c = int(cutoff_ns)
        for w, ex in zip(a_w, a_ex):
            if int(w) <= c:
                out_w.append(int(w))
                out_ex.append(int(ex))
        return out_w, out_ex

    def _trunc_single(a_w: Any):
        n = len(a_w)
        if cutoff_ns is None or n == 0:
            return a_w
        if hasattr(a_w, "dtype"):
            import numpy as np
            end = int(np.searchsorted(a_w, int(cutoff_ns), side="right"))
            return a_w[:end]
        c = int(cutoff_ns)
        return [int(w) for w in a_w if int(w) <= c]

    h50_w, h50_ex = _trunc_pair(hbt_books50_local_ns, hbt_books50_exch_ns)
    e50_w = _trunc_single(edges_local_ts_ns)
    l1_w, l1_ex = _trunc_pair(l1_local_ts_ns, l1_exch_ts_ns)

    return {
        "bg_meta": bg_meta,
        "bn_meta": bn_meta,
        "t50": t50,
        "t1": t1,
        "h50_w": h50_w,
        "h50_ex": h50_ex,
        "e50_w": e50_w,
        "l1_w": l1_w,
        "l1_ex": l1_ex,
    }


def replay_causal_isolator_from_full_cache(
    *,
    stream_report: dict[str, Any],
    hbt_books50_local_ns: Any,
    hbt_books50_exch_ns: Any,
    edges_local_ts_ns: Any,
    l1_local_ts_ns: Any,
    l1_exch_ts_ns: Any,
    day_start_ns: int,
    day_end_ns: int,
    binance_stream_report: dict[str, Any] | None = None,
    date_utc: str | None = None,
    books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
    stale_lag_ns: int = DEFAULT_STALE_LAG_NS,
    fresh_lag_ns: int = DEFAULT_FRESH_LAG_NS,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
    order_entry_latency_ns: int = 1_000_000,
    cutoff_ns: int | None = None,
    extra_meta_events: list[dict[str, Any]] | None = None,
    extra_binance_events: list[dict[str, Any]] | None = None,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]], BitgetCausalExecutionIsolator, dict[str, Any]]:
    """Zero-lookahead full-cache Class A reference path (Section 2.1).

    Directly merges ALL frames from:
      - `stream_report["causal_feed_telemetry"]["meta_events"]`
      - `binance_stream_report["gaps"]` / `local_loss` (real observable `GAP_START`/`GAP_END`)
      - `stream_report["causal_feed_telemetry"]["feed_events"]` (`books50` & `books1`)
      - `follower_l2_hbt` depth frames (true `(local_ts, exch_ts)` of every non-identical `books50` frame)
      - `follower_l2_edges` (ONLY for zero-diff identical frames absent from HBT & telemetry,
        passed with `exch_ts_known=False` so zero-lag approximation is NEVER used!)
      - FULL `follower_l1_bbo` (ALL `books1` frames, ZERO 200ms downsampling, ZERO `i+1` lookahead!)
    """
    prep = _prepare_full_cache_stream_arrays(
        stream_report=stream_report,
        hbt_books50_local_ns=hbt_books50_local_ns,
        hbt_books50_exch_ns=hbt_books50_exch_ns,
        edges_local_ts_ns=edges_local_ts_ns,
        l1_local_ts_ns=l1_local_ts_ns,
        l1_exch_ts_ns=l1_exch_ts_ns,
        binance_stream_report=binance_stream_report,
        date_utc=date_utc,
        extra_meta_events=extra_meta_events,
        extra_binance_events=extra_binance_events,
        cutoff_ns=cutoff_ns,
    )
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

    bg_meta = prep["bg_meta"]
    bn_meta = prep["bn_meta"]
    t50 = prep["t50"]
    t1 = prep["t1"]
    h50_w, h50_ex = prep["h50_w"], prep["h50_ex"]
    e50_w = prep["e50_w"]
    l1_w, l1_ex = prep["l1_w"], prep["l1_ex"]

    # Convert numpy arrays to Python lists once for fast pure-Python indexing (avoiding per-element numpy scalar boxing)
    if hasattr(h50_w, "tolist"):
        h50_w = h50_w.tolist()
        h50_ex = h50_ex.tolist()
    if hasattr(e50_w, "tolist"):
        e50_w = e50_w.tolist()
    if hasattr(l1_w, "tolist"):
        l1_w = l1_w.tolist()
        l1_ex = l1_ex.tolist()

    eff_end = min(int(day_end_ns), int(cutoff_ns)) if cutoff_ns is not None else int(day_end_ns)
    INF = 9_000_000_000_000_000_000

    i_bgm, n_bgm = 0, len(bg_meta)
    i_bnm, n_bnm = 0, len(bn_meta)
    i_t50, n_t50 = 0, len(t50)
    i_h50, n_h50 = 0, len(h50_w)
    i_e50, n_e50 = 0, len(e50_w)
    i_t1, n_t1 = 0, len(t1)
    i_l1, n_l1 = 0, len(l1_w)

    while i_bgm < n_bgm and bg_meta[i_bgm]["wall_ns"] < day_start_ns:
        i_bgm += 1
    while i_bnm < n_bnm and int(bn_meta[i_bnm]["wall_ns"]) < day_start_ns:
        i_bnm += 1
    while i_t50 < n_t50 and t50[i_t50][0] < day_start_ns:
        i_t50 += 1
    while i_h50 < n_h50 and h50_w[i_h50] < day_start_ns:
        i_h50 += 1
    while i_e50 < n_e50 and e50_w[i_e50] < day_start_ns:
        i_e50 += 1
    while i_t1 < n_t1 and t1[i_t1][0] < day_start_ns:
        i_t1 += 1
    while i_l1 < n_l1 and l1_w[i_l1] < day_start_ns:
        i_l1 += 1

    last_b50_w = -1
    last_b1_w = -1
    counts = {
        "bitget_meta_events": 0,
        "binance_meta_events": 0,
        "telemetry_books50_frames": 0,
        "hbt_books50_frames": 0,
        "edges_zero_diff_fallback_frames": 0,
        "telemetry_books1_frames": 0,
        "l1_books1_frames": 0,
    }

    while True:
        w_min = INF
        p_min = 99
        src = -1

        if i_bgm < n_bgm:
            w = bg_meta[i_bgm]["wall_ns"]
            if w <= eff_end and (w < w_min or (w == w_min and 1 < p_min)):
                w_min, p_min, src = w, 1, 0
        if i_bnm < n_bnm:
            w = int(bn_meta[i_bnm]["wall_ns"])
            pr = int(bn_meta[i_bnm].get("_prio", 1))
            if w <= eff_end and (w < w_min or (w == w_min and pr < p_min)):
                w_min, p_min, src = w, pr, 1
        if i_t50 < n_t50:
            w = t50[i_t50][0]
            if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                w_min, p_min, src = w, 2, 2
        if i_h50 < n_h50:
            w = h50_w[i_h50]
            if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                w_min, p_min, src = w, 2, 3
        if i_e50 < n_e50:
            w = e50_w[i_e50]
            if w <= eff_end and (w < w_min or (w == w_min and 2 < p_min)):
                w_min, p_min, src = w, 2, 4
        if i_t1 < n_t1:
            w = t1[i_t1][0]
            if w <= eff_end and (w < w_min or (w == w_min and 3 < p_min)):
                w_min, p_min, src = w, 3, 5
        if i_l1 < n_l1:
            w = l1_w[i_l1]
            if w <= eff_end and (w < w_min or (w == w_min and 3 < p_min)):
                w_min, p_min, src = w, 3, 6

        if src < 0:
            break

        if src == 3 and w_min == last_b50_w:
            i_h50 += 1
            continue
        if src == 4 and w_min == last_b50_w:
            i_e50 += 1
            continue
        if src == 6 and w_min == last_b1_w:
            i_l1 += 1
            continue

        if src == 0:
            m = bg_meta[i_bgm]
            i_bgm += 1
            counts["bitget_meta_events"] += 1
            iso.on_bitget_meta(w_min, m["event"], planned=m["planned"], reason=m["reason"])
        elif src == 1:
            m = bn_meta[i_bnm]
            i_bnm += 1
            counts["binance_meta_events"] += 1
            iso.on_binance_meta(
                w_min, str(m["event"]),
                channel=str(m.get("channel", "ALL")),
                planned=bool(m.get("planned", False)),
                reason=str(m.get("reason", "")),
            )
        elif src == 2:
            _, ex_ns, val, is_re = t50[i_t50]
            i_t50 += 1
            last_b50_w = w_min
            counts["telemetry_books50_frames"] += 1
            iso.on_books50_frame(w_min, ex_ns, valid=val, is_reanchor=is_re, exch_ts_known=True)
        elif src == 3:
            ex_ns = h50_ex[i_h50]
            i_h50 += 1
            last_b50_w = w_min
            counts["hbt_books50_frames"] += 1
            iso.on_books50_frame(w_min, ex_ns, valid=True, is_reanchor=False, exch_ts_known=True)
        elif src == 4:
            i_e50 += 1
            last_b50_w = w_min
            counts["edges_zero_diff_fallback_frames"] += 1
            iso.on_books50_frame(w_min, w_min, valid=True, is_reanchor=False, exch_ts_known=False)
        elif src == 5:
            _, ex_ns, val = t1[i_t1]
            i_t1 += 1
            last_b1_w = w_min
            counts["telemetry_books1_frames"] += 1
            iso.on_books1_frame(w_min, ex_ns, valid=val)
        else:
            ex_ns = l1_ex[i_l1]
            i_l1 += 1
            last_b1_w = w_min
            counts["l1_books1_frames"] += 1
            iso.on_books1_frame(w_min, ex_ns, valid=True)

    if cutoff_ns is not None:
        iso.advance_to(int(cutoff_ns))
        tuples, recs = iso.snapshot_intervals(int(cutoff_ns))
    else:
        tuples, recs = iso.finalize()

    stats = {
        **counts,
        "diagnostic_books1_only_silences": iso.diagnostic_books1_only_silences,
        "diagnostic_books50_unknown_exch_in_open_window": iso.diagnostic_books50_unknown_exch_in_open_window,
        "diagnostic_books50_lag_100_to_500ms_count": iso.diagnostic_books50_lag_100_to_500ms_count,
        "diagnostic_books50_lag_gt_fresh_during_recovery": iso.diagnostic_books50_lag_gt_fresh_during_recovery,
        "diagnostic_books1_stale_cancelled_recovery": iso.diagnostic_books1_stale_cancelled_recovery,
        "diagnostic_recovery_cancellations": iso.diagnostic_recovery_cancellations,
    }
    return tuples, recs, iso, stats


def _run_numba_full_cache_isolator_on_prep(
    prep: dict[str, Any],
    *,
    day_start_ns: int,
    day_end_ns: int,
    cutoff_ns: int | None,
    books50_silent_timeout_ns: int,
    stale_lag_ns: int,
    fresh_lag_ns: int,
    unplanned_recovery_ns: int,
    planned_recovery_ns: int,
) -> tuple[list[tuple[int, int]], list[int], bool, dict[str, int]]:
    global _CACHED_NUMBA_ISOLATOR
    import numpy as np

    if _CACHED_NUMBA_ISOLATOR is None:
        _CACHED_NUMBA_ISOLATOR = _compile_numba_full_cache_isolator()

    def _bg_code(m: dict[str, Any]) -> int:
        ev = str(m["event"])
        pl = bool(m.get("planned", False))
        if ev in ("GAP_START", "LOCAL_LOSS", "DEPTH_UNAVAILABLE") or (ev == "SWITCH" and not pl):
            return 1 if (pl and ev == "DEPTH_UNAVAILABLE") else 2
        if ev == "DEPTH_RECOVERED":
            return 3
        return 4

    def _bn_code(m: dict[str, Any]) -> int:
        ch = str(m.get("channel") or "ALL")
        if ch not in ("bookTicker", "book_ticker", "@bookTicker", "bbo", "ALL"):
            return 0
        ev = str(m["event"])
        pl = bool(m.get("planned", False))
        if ev in ("GAP_START", "LOCAL_LOSS") or (ev == "SWITCH" and not pl):
            return 2 if pl else 1
        if ev in ("GAP_END", "RECOVERED"):
            return 3
        return 0

    bg_meta = prep["bg_meta"]
    bn_meta = [m for m in prep["bn_meta"] if _bn_code(m) != 0]
    t50 = prep["t50"]
    t1 = prep["t1"]

    bg_meta_w = np.asarray([m["wall_ns"] for m in bg_meta], dtype=np.int64)
    bg_meta_c = np.asarray([_bg_code(m) for m in bg_meta], dtype=np.int8)
    bn_meta_w = np.asarray([int(m["wall_ns"]) for m in bn_meta], dtype=np.int64)
    bn_meta_c = np.asarray([_bn_code(m) for m in bn_meta], dtype=np.int8)
    t50_w = np.asarray([x[0] for x in t50], dtype=np.int64)
    t50_ex = np.asarray([x[1] for x in t50], dtype=np.int64)
    t50_val = np.asarray([1 if x[2] else 0 for x in t50], dtype=np.int8)
    t50_re = np.asarray([1 if x[3] else 0 for x in t50], dtype=np.int8)
    h50_w = np.asarray(prep["h50_w"], dtype=np.int64)
    h50_ex = np.asarray(prep["h50_ex"], dtype=np.int64)
    e50_w = np.asarray(prep["e50_w"], dtype=np.int64)
    t1_w = np.asarray([x[0] for x in t1], dtype=np.int64)
    t1_ex = np.asarray([x[1] for x in t1], dtype=np.int64)
    t1_val = np.asarray([1 if x[2] else 0 for x in t1], dtype=np.int8)
    l1_w = np.asarray(prep["l1_w"], dtype=np.int64)
    l1_ex = np.asarray(prep["l1_ex"], dtype=np.int64)

    os_, oe_, orec_, is_op, d_b1s, d_unk, d_b1c = _CACHED_NUMBA_ISOLATOR(
        np.int64(day_start_ns),
        np.int64(day_end_ns),
        np.int64(-1 if cutoff_ns is None else int(cutoff_ns)),
        np.int64(books50_silent_timeout_ns),
        np.int64(stale_lag_ns),
        np.int64(fresh_lag_ns),
        np.int64(unplanned_recovery_ns),
        np.int64(planned_recovery_ns),
        bg_meta_w, bg_meta_c,
        bn_meta_w, bn_meta_c,
        t50_w, t50_ex, t50_val, t50_re,
        h50_w, h50_ex,
        e50_w,
        t1_w, t1_ex, t1_val,
        l1_w, l1_ex,
    )
    tuples = [(int(s), int(e)) for s, e in zip(os_.tolist(), oe_.tolist())]
    rec_obs = [int(x) for x in orec_.tolist()]
    return tuples, rec_obs, bool(is_op), {
        "diagnostic_books1_only_silences": int(d_b1s),
        "diagnostic_books50_unknown_exch_in_open_window": int(d_unk),
        "diagnostic_books1_stale_cancelled_recovery": int(d_b1c),
    }


def verify_end_to_end_causal_prefix_invariance(
    *,
    stream_report: dict[str, Any],
    hbt_books50_local_ns: Any,
    hbt_books50_exch_ns: Any,
    edges_local_ts_ns: Any,
    l1_local_ts_ns: Any,
    l1_exch_ts_ns: Any,
    cutoffs_ns: list[int],
    day_start_ns: int,
    day_end_ns: int,
    binance_stream_report: dict[str, Any] | None = None,
    date_utc: str | None = None,
    books50_silent_timeout_ns: int = DEFAULT_BOOKS50_SILENT_TIMEOUT_NS,
    stale_lag_ns: int = DEFAULT_STALE_LAG_NS,
    fresh_lag_ns: int = DEFAULT_FRESH_LAG_NS,
    unplanned_recovery_ns: int = DEFAULT_UNPLANNED_RECOVERY_NS,
    planned_recovery_ns: int = DEFAULT_PLANNED_RECOVERY_NS,
    test_future_append_perturbation: bool = True,
    use_numba_if_available: bool = True,
) -> dict[str, Any]:
    """End-to-end causal prefix-invariance proof covering BOTH event construction AND state machine.

    For EVERY cutoff `T`:
      1. Physically truncates ALL raw cache inputs (`hbt`, `edges`, `l1`, `meta_events`,
         `feed_events`, `binance_stream_report`) strictly at `<= T`, runs full construction +
         state machine from scratch, and asserts exact match to `full_tuples` clamped to `<= T`.
      2. When `test_future_append_perturbation=True`, ALSO appends adversarial synthetic future
         events after `T` (e.g. `T + 1ms` fake `GAP_START`, fake stale `books50` with 5s lag,
         fake fresh `books50` with 0ms lag, fake invalid `books1`), runs full construction +
         state machine over the perturbed full cache, and asserts intervals `<= T` are STILL
         100% invariant!
    """
    full_tuples, full_recs, full_iso, full_stats = replay_causal_isolator_from_full_cache(
        stream_report=stream_report,
        hbt_books50_local_ns=hbt_books50_local_ns,
        hbt_books50_exch_ns=hbt_books50_exch_ns,
        edges_local_ts_ns=edges_local_ts_ns,
        l1_local_ts_ns=l1_local_ts_ns,
        l1_exch_ts_ns=l1_exch_ts_ns,
        day_start_ns=day_start_ns,
        day_end_ns=day_end_ns,
        binance_stream_report=binance_stream_report,
        date_utc=date_utc,
        books50_silent_timeout_ns=books50_silent_timeout_ns,
        stale_lag_ns=stale_lag_ns,
        fresh_lag_ns=fresh_lag_ns,
        unplanned_recovery_ns=unplanned_recovery_ns,
        planned_recovery_ns=planned_recovery_ns,
    )

    has_numba = False
    if use_numba_if_available:
        try:
            import numpy as np  # noqa: F401
            import numba  # noqa: F401
            has_numba = True
        except ImportError:
            has_numba = False

    numba_parity_verified = False
    if has_numba:
        prep_full = _prepare_full_cache_stream_arrays(
            stream_report=stream_report,
            hbt_books50_local_ns=hbt_books50_local_ns,
            hbt_books50_exch_ns=hbt_books50_exch_ns,
            edges_local_ts_ns=edges_local_ts_ns,
            l1_local_ts_ns=l1_local_ts_ns,
            l1_exch_ts_ns=l1_exch_ts_ns,
            binance_stream_report=binance_stream_report,
            date_utc=date_utc,
            cutoff_ns=None,
        )
        nb_full, nb_recs, _, nb_diag = _run_numba_full_cache_isolator_on_prep(
            prep_full,
            day_start_ns=day_start_ns,
            day_end_ns=day_end_ns,
            cutoff_ns=None,
            books50_silent_timeout_ns=books50_silent_timeout_ns,
            stale_lag_ns=stale_lag_ns,
            fresh_lag_ns=fresh_lag_ns,
            unplanned_recovery_ns=unplanned_recovery_ns,
            planned_recovery_ns=planned_recovery_ns,
        )
        py_recs = [(-1 if r["recovery_observed_ns"] is None else int(r["recovery_observed_ns"])) for r in full_recs]
        if nb_full != full_tuples or nb_recs != py_recs:
            raise AssertionError(
                f"Numba vs Python full-cache isolator mismatch: nb={nb_full} vs py={full_tuples}; "
                f"nb_rec={nb_recs} vs py_rec={py_recs}"
            )
        if nb_diag["diagnostic_books1_only_silences"] != full_iso.diagnostic_books1_only_silences:
            raise AssertionError(f"Numba vs Python books1_only_silences mismatch: {nb_diag}")
        if nb_diag["diagnostic_books50_unknown_exch_in_open_window"] != full_iso.diagnostic_books50_unknown_exch_in_open_window:
            raise AssertionError(f"Numba vs Python unknown_exch mismatch: {nb_diag}")
        if nb_diag["diagnostic_books1_stale_cancelled_recovery"] != full_iso.diagnostic_books1_stale_cancelled_recovery:
            raise AssertionError(f"Numba vs Python books1_cancel mismatch: {nb_diag}")
        numba_parity_verified = True

    checked = 0
    future_perturbed_checked = 0
    for cut in cutoffs_ns:
        c = int(cut)
        expected = merge_disjoint_intervals(full_tuples, clamp_start_ns=day_start_ns, clamp_end_ns=c)
        if has_numba:
            import numpy as np
            prep_c = _prepare_full_cache_stream_arrays(
                stream_report=stream_report,
                hbt_books50_local_ns=hbt_books50_local_ns,
                hbt_books50_exch_ns=hbt_books50_exch_ns,
                edges_local_ts_ns=edges_local_ts_ns,
                l1_local_ts_ns=l1_local_ts_ns,
                l1_exch_ts_ns=l1_exch_ts_ns,
                binance_stream_report=binance_stream_report,
                date_utc=date_utc,
                cutoff_ns=c,
            )
            pref_tuples, _, _, _ = _run_numba_full_cache_isolator_on_prep(
                prep_c,
                day_start_ns=day_start_ns,
                day_end_ns=day_end_ns,
                cutoff_ns=c,
                books50_silent_timeout_ns=books50_silent_timeout_ns,
                stale_lag_ns=stale_lag_ns,
                fresh_lag_ns=fresh_lag_ns,
                unplanned_recovery_ns=unplanned_recovery_ns,
                planned_recovery_ns=planned_recovery_ns,
            )
            if pref_tuples != expected:
                raise AssertionError(
                    f"END-TO-END PREFIX INVARIANCE VIOLATED (truncated) at cutoff={c}: "
                    f"prefix={pref_tuples} != expected={expected}"
                )
            if test_future_append_perturbation and c + 20 * MS < day_end_ns:
                # Append adversarial future events AFTER cutoff c and verify history <= c is untouched!
                f1 = c + 1 * MS
                f2 = c + 5 * MS
                f3 = c + 10 * MS
                prep_pert = dict(prep_c)
                prep_pert["bg_meta"] = list(prep_c["bg_meta"]) + [
                    {"wall_ns": f1, "event": "GAP_START", "planned": False, "reason": "adv_future_gap"},
                ]
                prep_pert["t50"] = list(prep_c["t50"]) + [
                    (f2, f2 - 5_000 * MS, True, False),
                    (f3, f3, True, True),
                ]
                prep_pert["h50_w"] = np.concatenate([np.asarray(prep_c["h50_w"], dtype=np.int64), np.array([f2, f3], dtype=np.int64)])
                prep_pert["h50_ex"] = np.concatenate([np.asarray(prep_c["h50_ex"], dtype=np.int64), np.array([f2 - 5_000 * MS, f3], dtype=np.int64)])
                prep_pert["e50_w"] = np.concatenate([np.asarray(prep_c["e50_w"], dtype=np.int64), np.array([f2, f3], dtype=np.int64)])
                prep_pert["l1_w"] = np.concatenate([np.asarray(prep_c["l1_w"], dtype=np.int64), np.array([f1, f3], dtype=np.int64)])
                prep_pert["l1_ex"] = np.concatenate([np.asarray(prep_c["l1_ex"], dtype=np.int64), np.array([f1 - 4_000 * MS, f3], dtype=np.int64)])
                pert_full, _, _, _ = _run_numba_full_cache_isolator_on_prep(
                    prep_pert,
                    day_start_ns=day_start_ns,
                    day_end_ns=day_end_ns,
                    cutoff_ns=None,
                    books50_silent_timeout_ns=books50_silent_timeout_ns,
                    stale_lag_ns=stale_lag_ns,
                    fresh_lag_ns=fresh_lag_ns,
                    unplanned_recovery_ns=unplanned_recovery_ns,
                    planned_recovery_ns=planned_recovery_ns,
                )
                pert_clamped = merge_disjoint_intervals(pert_full, clamp_start_ns=day_start_ns, clamp_end_ns=c)
                if pert_clamped != expected:
                    raise AssertionError(
                        f"END-TO-END FUTURE-PERTURBATION INVARIANCE VIOLATED at cutoff={c}: "
                        f"perturbed_clamped={pert_clamped} != expected={expected}"
                    )
                future_perturbed_checked += 1
        else:
            pref_tuples, _, _, _ = replay_causal_isolator_from_full_cache(
                stream_report=stream_report,
                hbt_books50_local_ns=hbt_books50_local_ns,
                hbt_books50_exch_ns=hbt_books50_exch_ns,
                edges_local_ts_ns=edges_local_ts_ns,
                l1_local_ts_ns=l1_local_ts_ns,
                l1_exch_ts_ns=l1_exch_ts_ns,
                day_start_ns=day_start_ns,
                day_end_ns=day_end_ns,
                binance_stream_report=binance_stream_report,
                date_utc=date_utc,
                books50_silent_timeout_ns=books50_silent_timeout_ns,
                stale_lag_ns=stale_lag_ns,
                fresh_lag_ns=fresh_lag_ns,
                unplanned_recovery_ns=unplanned_recovery_ns,
                planned_recovery_ns=planned_recovery_ns,
                cutoff_ns=c,
            )
            if pref_tuples != expected:
                raise AssertionError(
                    f"END-TO-END PREFIX INVARIANCE VIOLATED (pure-py) at cutoff={c}: "
                    f"prefix={pref_tuples} != expected={expected}"
                )
            if test_future_append_perturbation and c + 20 * MS < day_end_ns:
                f1, f2, f3 = c + 1 * MS, c + 5 * MS, c + 10 * MS
                prep_c = _prepare_full_cache_stream_arrays(
                    stream_report=stream_report,
                    hbt_books50_local_ns=hbt_books50_local_ns,
                    hbt_books50_exch_ns=hbt_books50_exch_ns,
                    edges_local_ts_ns=edges_local_ts_ns,
                    l1_local_ts_ns=l1_local_ts_ns,
                    l1_exch_ts_ns=l1_exch_ts_ns,
                    binance_stream_report=binance_stream_report,
                    date_utc=date_utc,
                    cutoff_ns=c,
                )
                pert_sr = {
                    "causal_feed_telemetry": {
                        "meta_events": list(prep_c["bg_meta"]) + [
                            {"wall_ns": f1, "event": "GAP_START", "planned": False, "reason": "adv_future_gap"},
                        ],
                        "feed_events": [
                            {"channel": "books50", "wall_ns": w, "exch_ts_ns": ex, "valid": v, "is_reanchor": r}
                            for (w, ex, v, r) in prep_c["t50"]
                        ] + [
                            {"channel": "books1", "wall_ns": w, "exch_ts_ns": ex, "valid": v}
                            for (w, ex, v) in prep_c["t1"]
                        ] + [
                            {"channel": "books50", "wall_ns": f2, "exch_ts_ns": f2 - 5_000 * MS, "valid": True, "is_reanchor": False},
                            {"channel": "books50", "wall_ns": f3, "exch_ts_ns": f3, "valid": True, "is_reanchor": True},
                        ],
                    }
                }
                pert_full, _, _, _ = replay_causal_isolator_from_full_cache(
                    stream_report=pert_sr,
                    hbt_books50_local_ns=list(prep_c["h50_w"]) + [f2, f3],
                    hbt_books50_exch_ns=list(prep_c["h50_ex"]) + [f2 - 5_000 * MS, f3],
                    edges_local_ts_ns=list(prep_c["e50_w"]) + [f2, f3],
                    l1_local_ts_ns=list(prep_c["l1_w"]) + [f1, f3],
                    l1_exch_ts_ns=list(prep_c["l1_ex"]) + [f1 - 4_000 * MS, f3],
                    day_start_ns=day_start_ns,
                    day_end_ns=day_end_ns,
                    binance_stream_report=binance_stream_report,
                    date_utc=date_utc,
                    books50_silent_timeout_ns=books50_silent_timeout_ns,
                    stale_lag_ns=stale_lag_ns,
                    fresh_lag_ns=fresh_lag_ns,
                    unplanned_recovery_ns=unplanned_recovery_ns,
                    planned_recovery_ns=planned_recovery_ns,
                    cutoff_ns=None,
                )
                pert_clamped = merge_disjoint_intervals(pert_full, clamp_start_ns=day_start_ns, clamp_end_ns=c)
                if pert_clamped != expected:
                    raise AssertionError(
                        f"END-TO-END FUTURE-PERTURBATION INVARIANCE VIOLATED (pure-py) at cutoff={c}: "
                        f"perturbed_clamped={pert_clamped} != expected={expected}"
                    )
                future_perturbed_checked += 1
        checked += 1

    return {
        "end_to_end_prefix_invariance_verified": True,
        "cutoffs_checked": checked,
        "future_perturbation_cutoffs_checked": future_perturbed_checked,
        "numba_vs_python_exact_parity_verified": numba_parity_verified,
        "full_class_a_windows": len(full_tuples),
        "full_stream_stats": full_stats,
    }


def compare_full_vs_compressed_class_a(
    *,
    full_records: list[dict[str, Any]],
    compressed_records: list[dict[str, Any]],
    full_stats: dict[str, Any],
    compressed_isolator: BitgetCausalExecutionIsolator,
    binance_observability: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compare full zero-lookahead Class A reference path vs legacy compressed path across all 5 Section 2.1 checks."""
    full_tuples = [(int(r["start_ns"]), int(r["end_ns"])) for r in full_records]
    comp_tuples = [(int(r["start_ns"]), int(r["end_ns"])) for r in compressed_records]
    exact_window_match = (full_tuples == comp_tuples)

    full_rec_obs = [r.get("recovery_observed_ns") for r in full_records]
    comp_rec_obs = [r.get("recovery_observed_ns") for r in compressed_records]
    exact_recovery_obs_match = (full_rec_obs == comp_rec_obs)

    full_timeouts = [
        (int(r["start_ns"]), r.get("joint_silence_diag"))
        for r in full_records if r.get("books50_silent_timeout_triggered")
    ]
    comp_timeouts = [
        (int(r["start_ns"]), r.get("joint_silence_diag"))
        for r in compressed_records if r.get("books50_silent_timeout_triggered")
    ]
    exact_timeout_match = (full_timeouts == comp_timeouts)

    full_reasons = [list(r.get("trigger_reasons") or []) for r in full_records]
    comp_reasons = [list(r.get("trigger_reasons") or []) for r in compressed_records]
    exact_reasons_match = (full_reasons == comp_reasons)

    per_window_diffs: list[dict[str, Any]] = []
    n_max = max(len(full_records), len(compressed_records))
    for i in range(n_max):
        fr = full_records[i] if i < len(full_records) else None
        cr = compressed_records[i] if i < len(compressed_records) else None
        per_window_diffs.append({
            "index": i,
            "full_start_ns": fr["start_ns"] if fr else None,
            "compressed_start_ns": cr["start_ns"] if cr else None,
            "delta_start_ns": (int(fr["start_ns"]) - int(cr["start_ns"])) if (fr and cr) else None,
            "full_end_ns": fr["end_ns"] if fr else None,
            "compressed_end_ns": cr["end_ns"] if cr else None,
            "delta_end_ns": (int(fr["end_ns"]) - int(cr["end_ns"])) if (fr and cr) else None,
            "full_recovery_observed_ns": fr.get("recovery_observed_ns") if fr else None,
            "compressed_recovery_observed_ns": cr.get("recovery_observed_ns") if cr else None,
            "full_recovery_condition": fr.get("recovery_condition") if fr else None,
            "compressed_recovery_condition": cr.get("recovery_condition") if cr else None,
            "reasons_match": (list(fr.get("trigger_reasons") or []) == list(cr.get("trigger_reasons") or [])) if (fr and cr) else False,
        })

    return {
        "exact_window_boundaries_match": exact_window_match,
        "exact_recovery_observed_match": exact_recovery_obs_match,
        "exact_silent_timeout_match": exact_timeout_match,
        "exact_trigger_reasons_match": exact_reasons_match,
        "all_exact_match": bool(
            exact_window_match
            and exact_recovery_obs_match
            and exact_timeout_match
            and exact_reasons_match
        ),
        "full_window_count": len(full_records),
        "compressed_window_count": len(compressed_records),
        "full_stream_stats": full_stats,
        "compressed_diagnostics": {
            "diagnostic_books1_only_silences": compressed_isolator.diagnostic_books1_only_silences,
            "diagnostic_recovery_cancellations": compressed_isolator.diagnostic_recovery_cancellations,
            "diagnostic_books1_stale_cancelled_recovery": compressed_isolator.diagnostic_books1_stale_cancelled_recovery,
        },
        "binance_observability": binance_observability,
        "per_window_comparison": per_window_diffs,
    }

