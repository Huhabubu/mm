"""Cross-channel consistency check (D03 Black Box #1, Review Item 4).

Checks BBO vs Reconstructed L2 Top-of-Book and Trade Price vs Active Book using shared state:
  1. BBO vs Reconstructed L2 Top-of-Book (Dual Time Bases + Top-1 Quantity + Coverage):
     - Receive-time (`recv_time`) basis: instantaneous top-1 price match & bps diff histograms,
       cadence-compensated sliding BBO bracket `[min_recent_bid, max_recent_bid]`,
       `[min_recent_ask, max_recent_ask]` to detect persistent ghost levels/crosses.
     - Event-time (`event_time`) basis: aligns L2 `exch_ts_ns` against nearest BBO `exch_ts_ns`
       within exchange-specific tolerance (`100ms` Binance, `25ms` Gate/Bybit/Bitget).
     - Top-1 quantity consistency: whenever L2 and BBO top-1 prices agree, compares
       `bbo_bid_qty` vs `book.bids[best_bid]` and `bbo_ask_qty` vs `book.asks[best_ask]` and
       flags sustained (`>= 1s`, `> 10%`) top-1 quantity divergence.
     - Explicit valid comparison coverage (frame coverage & second-level time coverage) plus
       explicit documentation of recent-BBO-bracket detection blind spots.
  2. Trade Price vs Active BBO / Reconstructed L2 Book:
     - Tracks all valid trades AND timely trades (`total_lat < 500ms`) separately against BBO
       and L2 (`inside_spread`, `at_touch`, `<=1 tick`, `<=5 bps`, `>5/20/50 bps`).
     - For delayed trades (`>= 500ms`), compares trade price against historical BBO at `exch_ts`.
"""
from __future__ import annotations

import base64
from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.checks import BaseAuditCheck
from audit.shared_state import (
    SharedExchangeState,
    SharedSymbolState,
    fast_histogram_from_dict,
    fast_histogram_to_dict,
)
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, FastHistogram, MS, NS

SUSTAINED_WARN_MS = 1000.0          # >= 1s persistent cadence-compensated divergence -> anomaly index
SUSTAINED_QTY_WARN_MS = 1000.0      # >= 1s persistent same-price >10% top-1 qty divergence -> anomaly index
QTY_DIV_REL_THRESHOLD_PCT = 10.0    # >10% relative qty diff at matching top-1 price
GHOST_CROSS_WARN_MS = 250.0         # >= 250ms cadence-compensated ghost-level cross -> anomaly index
EXTREME_OFFBOOK_BPS = 50.0          # > 50 bps outside both recv BBO and hist BBO -> anomaly index
_SEC_BITSET_BYTES = 10800           # 86400 / 8 bytes


def _set_sec_bit(buf: bytearray, sec: int) -> None:
    if 0 <= sec < 86400:
        buf[sec >> 3] |= 1 << (sec & 7)


def _count_sec_bits(buf: bytearray) -> int:
    return sum(b.bit_count() for b in buf)


def _encode_bits(buf: bytearray) -> str:
    return base64.b64encode(bytes(buf)).decode("ascii")


def _decode_bits(s: str | None) -> bytearray:
    if not s:
        return bytearray(_SEC_BITSET_BYTES)
    raw = base64.b64decode(s.encode("ascii"))
    if len(raw) != _SEC_BITSET_BYTES:
        return bytearray(_SEC_BITSET_BYTES)
    return bytearray(raw)


class _TradeBookAlignBuckets:
    __slots__ = (
        "total", "inside_spread", "at_touch",
        "outside_le_1tick", "outside_gt_1tick_le_5bps",
        "outside_gt_5bps", "outside_gt_20bps", "outside_gt_50bps",
        "outside_bps_hist",
    )

    def __init__(self) -> None:
        self.total = 0
        self.inside_spread = 0
        self.at_touch = 0
        self.outside_le_1tick = 0
        self.outside_gt_1tick_le_5bps = 0
        self.outside_gt_5bps = 0
        self.outside_gt_20bps = 0
        self.outside_gt_50bps = 0
        self.outside_bps_hist = FastHistogram(signed=False)

    def record(self, px: float, bid: float, ask: float, tick: float | None) -> float:
        self.total += 1
        tol = 1e-9 * max(1.0, px)
        if abs(px - bid) <= tol or abs(px - ask) <= tol:
            self.at_touch += 1
            self.outside_bps_hist.add(0.0)
            return 0.0
        if bid < px < ask:
            self.inside_spread += 1
            self.outside_bps_hist.add(0.0)
            return 0.0
        dist_px = (bid - px) if px < bid else (px - ask)
        mid = 0.5 * (bid + ask)
        dist_bps = (dist_px / mid * 10000.0) if mid > 0.0 else 0.0
        self.outside_bps_hist.add(dist_bps)
        if tick is not None and dist_px <= tick * 1.01:
            self.outside_le_1tick += 1
        elif dist_bps <= 5.0:
            self.outside_gt_1tick_le_5bps += 1
        else:
            self.outside_gt_5bps += 1
            if dist_bps > 20.0:
                self.outside_gt_20bps += 1
            if dist_bps > 50.0:
                self.outside_gt_50bps += 1
        return dist_bps

    def summary(self) -> dict[str, Any]:
        t = self.total
        if t == 0:
            return {"total": 0}
        return {
            "total": t,
            "inside_spread_count": self.inside_spread,
            "inside_spread_ratio": round(self.inside_spread / t, 6),
            "at_touch_count": self.at_touch,
            "at_touch_ratio": round(self.at_touch / t, 6),
            "outside_le_1tick_count": self.outside_le_1tick,
            "outside_gt_1tick_le_5bps_count": self.outside_gt_1tick_le_5bps,
            "outside_gt_5bps_count": self.outside_gt_5bps,
            "outside_gt_20bps_count": self.outside_gt_20bps,
            "outside_gt_50bps_count": self.outside_gt_50bps,
            "outside_bps": self.outside_bps_hist.summary(),
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "inside_spread": self.inside_spread,
            "at_touch": self.at_touch,
            "outside_le_1tick": self.outside_le_1tick,
            "outside_gt_1tick_le_5bps": self.outside_gt_1tick_le_5bps,
            "outside_gt_5bps": self.outside_gt_5bps,
            "outside_gt_20bps": self.outside_gt_20bps,
            "outside_gt_50bps": self.outside_gt_50bps,
            "outside_bps_hist": fast_histogram_to_dict(self.outside_bps_hist),
        }

    def restore(self, data: dict[str, Any]) -> None:
        self.total = int(data["total"])
        self.inside_spread = int(data["inside_spread"])
        self.at_touch = int(data["at_touch"])
        self.outside_le_1tick = int(data["outside_le_1tick"])
        self.outside_gt_1tick_le_5bps = int(data["outside_gt_1tick_le_5bps"])
        self.outside_gt_5bps = int(data["outside_gt_5bps"])
        self.outside_gt_20bps = int(data["outside_gt_20bps"])
        self.outside_gt_50bps = int(data["outside_gt_50bps"])
        self.outside_bps_hist = fast_histogram_from_dict(data["outside_bps_hist"])


class _CrossChannelSymbolState:
    __slots__ = (
        "l2_total_frames_seen", "l2_frames_skipped_depth_invalid", "l2_frames_skipped_bbo_invalid",
        "seen_sec_bits", "compared_sec_bits",
        "l2_compared_total", "l2_exact_both_match", "l2_exact_bid_match", "l2_exact_ask_match",
        "l2_within_cadence_bracket", "l2_outside_cadence_bracket",
        "l2_bid_diff_bps_hist", "l2_ask_diff_bps_hist", "l2_abs_mid_diff_bps_hist",
        # Top-1 quantity consistency at matching top-1 price (Review Item 4)
        "l2_qty_bid_compared", "l2_qty_bid_exact_match",
        "l2_qty_ask_compared", "l2_qty_ask_exact_match",
        "l2_qty_both_compared", "l2_qty_both_exact_match",
        "l2_qty_rel_diff_pct_hist",
        "qty_div_open_ns", "qty_div_max_rel_pct", "qty_div_window_id", "qty_div_sample",
        "sustained_top1_qty_div_gt_1s", "max_qty_div_duration_ms",
        # Event-time BBO vs L2 basis (Review Item 4)
        "et_compared_total", "et_unmatched_no_nearby_bbo",
        "et_exact_both_px_match", "et_qty_both_compared", "et_qty_both_exact_match",
        "et_abs_mid_diff_bps_hist", "et_abs_time_delta_ms_hist",
        # Sustained price divergence tracker
        "div_open_ns", "div_max_bps", "div_max_ticks", "div_ghost_crossed",
        "div_sample_bbo", "div_sample_l2", "div_window_id",
        "sustained_div_gt_250ms", "sustained_div_gt_1s", "sustained_div_gt_5s",
        "ghost_cross_episodes", "max_div_duration_ms",
        "trade_vs_bbo", "trade_vs_bbo_timely", "trade_vs_l2",
        "delayed_trades_checked", "delayed_closer_to_hist_bbo", "delayed_closer_to_recv_bbo",
        "extreme_offbook_trades",
    )

    def __init__(self) -> None:
        self.l2_total_frames_seen = 0
        self.l2_frames_skipped_depth_invalid = 0
        self.l2_frames_skipped_bbo_invalid = 0
        self.seen_sec_bits = bytearray(_SEC_BITSET_BYTES)
        self.compared_sec_bits = bytearray(_SEC_BITSET_BYTES)

        self.l2_compared_total = 0
        self.l2_exact_both_match = 0
        self.l2_exact_bid_match = 0
        self.l2_exact_ask_match = 0
        self.l2_within_cadence_bracket = 0
        self.l2_outside_cadence_bracket = 0
        self.l2_bid_diff_bps_hist = FastHistogram(signed=True)
        self.l2_ask_diff_bps_hist = FastHistogram(signed=True)
        self.l2_abs_mid_diff_bps_hist = FastHistogram(signed=False)

        self.l2_qty_bid_compared = 0
        self.l2_qty_bid_exact_match = 0
        self.l2_qty_ask_compared = 0
        self.l2_qty_ask_exact_match = 0
        self.l2_qty_both_compared = 0
        self.l2_qty_both_exact_match = 0
        self.l2_qty_rel_diff_pct_hist = FastHistogram(signed=False)
        self.qty_div_open_ns: int | None = None
        self.qty_div_max_rel_pct = 0.0
        self.qty_div_window_id = ""
        self.qty_div_sample: dict[str, Any] | None = None
        self.sustained_top1_qty_div_gt_1s = 0
        self.max_qty_div_duration_ms = 0.0

        self.et_compared_total = 0
        self.et_unmatched_no_nearby_bbo = 0
        self.et_exact_both_px_match = 0
        self.et_qty_both_compared = 0
        self.et_qty_both_exact_match = 0
        self.et_abs_mid_diff_bps_hist = FastHistogram(signed=False)
        self.et_abs_time_delta_ms_hist = FastHistogram(signed=False)

        self.div_open_ns: int | None = None
        self.div_max_bps = 0.0
        self.div_max_ticks = 0.0
        self.div_ghost_crossed = False
        self.div_sample_bbo: list[float] | None = None
        self.div_sample_l2: list[float] | None = None
        self.div_window_id = ""

        self.sustained_div_gt_250ms = 0
        self.sustained_div_gt_1s = 0
        self.sustained_div_gt_5s = 0
        self.ghost_cross_episodes = 0
        self.max_div_duration_ms = 0.0

        self.trade_vs_bbo = _TradeBookAlignBuckets()
        self.trade_vs_bbo_timely = _TradeBookAlignBuckets()
        self.trade_vs_l2 = _TradeBookAlignBuckets()
        self.delayed_trades_checked = 0
        self.delayed_closer_to_hist_bbo = 0
        self.delayed_closer_to_recv_bbo = 0
        self.extreme_offbook_trades = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "l2_total_frames_seen": self.l2_total_frames_seen,
            "l2_frames_skipped_depth_invalid": self.l2_frames_skipped_depth_invalid,
            "l2_frames_skipped_bbo_invalid": self.l2_frames_skipped_bbo_invalid,
            "seen_sec_bits": _encode_bits(self.seen_sec_bits),
            "compared_sec_bits": _encode_bits(self.compared_sec_bits),
            "l2_compared_total": self.l2_compared_total,
            "l2_exact_both_match": self.l2_exact_both_match,
            "l2_exact_bid_match": self.l2_exact_bid_match,
            "l2_exact_ask_match": self.l2_exact_ask_match,
            "l2_within_cadence_bracket": self.l2_within_cadence_bracket,
            "l2_outside_cadence_bracket": self.l2_outside_cadence_bracket,
            "l2_bid_diff_bps_hist": fast_histogram_to_dict(self.l2_bid_diff_bps_hist),
            "l2_ask_diff_bps_hist": fast_histogram_to_dict(self.l2_ask_diff_bps_hist),
            "l2_abs_mid_diff_bps_hist": fast_histogram_to_dict(self.l2_abs_mid_diff_bps_hist),
            "l2_qty_bid_compared": self.l2_qty_bid_compared,
            "l2_qty_bid_exact_match": self.l2_qty_bid_exact_match,
            "l2_qty_ask_compared": self.l2_qty_ask_compared,
            "l2_qty_ask_exact_match": self.l2_qty_ask_exact_match,
            "l2_qty_both_compared": self.l2_qty_both_compared,
            "l2_qty_both_exact_match": self.l2_qty_both_exact_match,
            "l2_qty_rel_diff_pct_hist": fast_histogram_to_dict(self.l2_qty_rel_diff_pct_hist),
            "qty_div_open_ns": self.qty_div_open_ns,
            "qty_div_max_rel_pct": self.qty_div_max_rel_pct,
            "qty_div_window_id": self.qty_div_window_id,
            "qty_div_sample": self.qty_div_sample,
            "sustained_top1_qty_div_gt_1s": self.sustained_top1_qty_div_gt_1s,
            "max_qty_div_duration_ms": self.max_qty_div_duration_ms,
            "et_compared_total": self.et_compared_total,
            "et_unmatched_no_nearby_bbo": self.et_unmatched_no_nearby_bbo,
            "et_exact_both_px_match": self.et_exact_both_px_match,
            "et_qty_both_compared": self.et_qty_both_compared,
            "et_qty_both_exact_match": self.et_qty_both_exact_match,
            "et_abs_mid_diff_bps_hist": fast_histogram_to_dict(self.et_abs_mid_diff_bps_hist),
            "et_abs_time_delta_ms_hist": fast_histogram_to_dict(self.et_abs_time_delta_ms_hist),
            "div_open_ns": self.div_open_ns,
            "div_max_bps": self.div_max_bps,
            "div_max_ticks": self.div_max_ticks,
            "div_ghost_crossed": self.div_ghost_crossed,
            "div_sample_bbo": self.div_sample_bbo,
            "div_sample_l2": self.div_sample_l2,
            "div_window_id": self.div_window_id,
            "sustained_div_gt_250ms": self.sustained_div_gt_250ms,
            "sustained_div_gt_1s": self.sustained_div_gt_1s,
            "sustained_div_gt_5s": self.sustained_div_gt_5s,
            "ghost_cross_episodes": self.ghost_cross_episodes,
            "max_div_duration_ms": self.max_div_duration_ms,
            "trade_vs_bbo": self.trade_vs_bbo.to_dict(),
            "trade_vs_bbo_timely": self.trade_vs_bbo_timely.to_dict(),
            "trade_vs_l2": self.trade_vs_l2.to_dict(),
            "delayed_trades_checked": self.delayed_trades_checked,
            "delayed_closer_to_hist_bbo": self.delayed_closer_to_hist_bbo,
            "delayed_closer_to_recv_bbo": self.delayed_closer_to_recv_bbo,
            "extreme_offbook_trades": self.extreme_offbook_trades,
        }

    def restore(self, data: dict[str, Any]) -> None:
        self.l2_total_frames_seen = int(data.get("l2_total_frames_seen", 0))
        self.l2_frames_skipped_depth_invalid = int(data.get("l2_frames_skipped_depth_invalid", 0))
        self.l2_frames_skipped_bbo_invalid = int(data.get("l2_frames_skipped_bbo_invalid", 0))
        self.seen_sec_bits = _decode_bits(data.get("seen_sec_bits"))
        self.compared_sec_bits = _decode_bits(data.get("compared_sec_bits"))
        self.l2_compared_total = int(data["l2_compared_total"])
        self.l2_exact_both_match = int(data["l2_exact_both_match"])
        self.l2_exact_bid_match = int(data["l2_exact_bid_match"])
        self.l2_exact_ask_match = int(data["l2_exact_ask_match"])
        self.l2_within_cadence_bracket = int(data.get("l2_within_cadence_bracket", 0))
        self.l2_outside_cadence_bracket = int(data.get("l2_outside_cadence_bracket", 0))
        self.l2_bid_diff_bps_hist = fast_histogram_from_dict(data["l2_bid_diff_bps_hist"])
        self.l2_ask_diff_bps_hist = fast_histogram_from_dict(data["l2_ask_diff_bps_hist"])
        self.l2_abs_mid_diff_bps_hist = fast_histogram_from_dict(data["l2_abs_mid_diff_bps_hist"])

        self.l2_qty_bid_compared = int(data.get("l2_qty_bid_compared", 0))
        self.l2_qty_bid_exact_match = int(data.get("l2_qty_bid_exact_match", 0))
        self.l2_qty_ask_compared = int(data.get("l2_qty_ask_compared", 0))
        self.l2_qty_ask_exact_match = int(data.get("l2_qty_ask_exact_match", 0))
        self.l2_qty_both_compared = int(data.get("l2_qty_both_compared", 0))
        self.l2_qty_both_exact_match = int(data.get("l2_qty_both_exact_match", 0))
        if "l2_qty_rel_diff_pct_hist" in data:
            self.l2_qty_rel_diff_pct_hist = fast_histogram_from_dict(data["l2_qty_rel_diff_pct_hist"])
        self.qty_div_open_ns = data.get("qty_div_open_ns")
        self.qty_div_max_rel_pct = float(data.get("qty_div_max_rel_pct", 0.0))
        self.qty_div_window_id = str(data.get("qty_div_window_id") or "")
        self.qty_div_sample = data.get("qty_div_sample")
        self.sustained_top1_qty_div_gt_1s = int(data.get("sustained_top1_qty_div_gt_1s", 0))
        self.max_qty_div_duration_ms = float(data.get("max_qty_div_duration_ms", 0.0))

        self.et_compared_total = int(data.get("et_compared_total", 0))
        self.et_unmatched_no_nearby_bbo = int(data.get("et_unmatched_no_nearby_bbo", 0))
        self.et_exact_both_px_match = int(data.get("et_exact_both_px_match", 0))
        self.et_qty_both_compared = int(data.get("et_qty_both_compared", 0))
        self.et_qty_both_exact_match = int(data.get("et_qty_both_exact_match", 0))
        if "et_abs_mid_diff_bps_hist" in data:
            self.et_abs_mid_diff_bps_hist = fast_histogram_from_dict(data["et_abs_mid_diff_bps_hist"])
        if "et_abs_time_delta_ms_hist" in data:
            self.et_abs_time_delta_ms_hist = fast_histogram_from_dict(data["et_abs_time_delta_ms_hist"])

        self.div_open_ns = data.get("div_open_ns")
        self.div_max_bps = float(data["div_max_bps"])
        self.div_max_ticks = float(data["div_max_ticks"])
        self.div_ghost_crossed = bool(data["div_ghost_crossed"])
        self.div_sample_bbo = data.get("div_sample_bbo")
        self.div_sample_l2 = data.get("div_sample_l2")
        self.div_window_id = str(data.get("div_window_id") or "")
        self.sustained_div_gt_250ms = int(data["sustained_div_gt_250ms"])
        self.sustained_div_gt_1s = int(data["sustained_div_gt_1s"])
        self.sustained_div_gt_5s = int(data["sustained_div_gt_5s"])
        self.ghost_cross_episodes = int(data["ghost_cross_episodes"])
        self.max_div_duration_ms = float(data["max_div_duration_ms"])
        self.trade_vs_bbo.restore(data["trade_vs_bbo"])
        self.trade_vs_bbo_timely.restore(data.get("trade_vs_bbo_timely") or data["trade_vs_bbo"])
        self.trade_vs_l2.restore(data["trade_vs_l2"])
        self.delayed_trades_checked = int(data["delayed_trades_checked"])
        self.delayed_closer_to_hist_bbo = int(data["delayed_closer_to_hist_bbo"])
        self.delayed_closer_to_recv_bbo = int(data["delayed_closer_to_recv_bbo"])
        self.extreme_offbook_trades = int(data["extreme_offbook_trades"])


class CrossChannelConsistencyCheck(BaseAuditCheck):
    """Detects BBO vs L2 price/qty divergences on dual time bases, coverage ratios, and off-book trades."""

    name = "cross_channel"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.syms = {s: _CrossChannelSymbolState() for s in ALL_SYMBOLS}
        self._event_time_tol_ms = 100 if state.exchange == BINANCE else 25
        self._cadence_bracket_ms = 500 if state.exchange == BINANCE else 250

    def _close_qty_divergence(self, sym: str, end_wall_ns: int, reason: str) -> None:
        cs = self.syms[sym]
        if cs.qty_div_open_ns is None:
            return
        dur_ms = max(0.0, (end_wall_ns - cs.qty_div_open_ns) / MS)
        if dur_ms > cs.max_qty_div_duration_ms:
            cs.max_qty_div_duration_ms = dur_ms
        if dur_ms >= SUSTAINED_QTY_WARN_MS:
            cs.sustained_top1_qty_div_gt_1s += 1
            self.anomalies.add(
                check_name=self.name,
                severity="warning",
                category="sustained_bbo_l2_top1_qty_divergence",
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=sym,
                channel=self.state.symbols[sym].l2_channel,
                window_id=cs.qty_div_window_id,
                start_wall_ns=cs.qty_div_open_ns,
                end_wall_ns=end_wall_ns,
                duration_ms=dur_ms,
                root_cause_status="unconfirmed",
                summary=(
                    f"BBO vs L2 top-1 qty diverged >{QTY_DIV_REL_THRESHOLD_PCT:.0f}% at matching price "
                    f"for {dur_ms:.1f}ms (max_rel_diff={cs.qty_div_max_rel_pct:.2f}%, closed={reason})"
                ),
                evidence={
                    "max_rel_diff_pct": round(cs.qty_div_max_rel_pct, 4),
                    "sample": cs.qty_div_sample,
                    "close_reason": reason,
                },
            )
        cs.qty_div_open_ns = None
        cs.qty_div_max_rel_pct = 0.0
        cs.qty_div_window_id = ""
        cs.qty_div_sample = None

    def _close_divergence(self, sym: str, end_wall_ns: int, reason: str) -> None:
        cs = self.syms[sym]
        if cs.div_open_ns is None:
            return
        dur_ms = max(0.0, (end_wall_ns - cs.div_open_ns) / MS)
        if dur_ms > cs.max_div_duration_ms:
            cs.max_div_duration_ms = dur_ms
        if dur_ms >= 250.0:
            cs.sustained_div_gt_250ms += 1
        if dur_ms >= 1000.0:
            cs.sustained_div_gt_1s += 1
        if dur_ms >= 5000.0:
            cs.sustained_div_gt_5s += 1
        if cs.div_ghost_crossed and dur_ms >= GHOST_CROSS_WARN_MS:
            cs.ghost_cross_episodes += 1

        if dur_ms >= SUSTAINED_WARN_MS or (cs.div_ghost_crossed and dur_ms >= GHOST_CROSS_WARN_MS):
            cat = "ghost_level_bbo_l2_cross" if cs.div_ghost_crossed else "sustained_bbo_l2_divergence"
            sev = "error" if (cs.div_ghost_crossed or dur_ms >= 5000.0) else "warning"
            self.anomalies.add(
                check_name=self.name,
                severity=sev,
                category=cat,
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=sym,
                channel=self.state.symbols[sym].l2_channel,
                window_id=cs.div_window_id,
                start_wall_ns=cs.div_open_ns,
                end_wall_ns=end_wall_ns,
                duration_ms=dur_ms,
                root_cause_status="unconfirmed",
                summary=(
                    f"BBO vs L2 top-of-book diverged outside cadence bracket for {dur_ms:.1f}ms "
                    f"(max_diff={cs.div_max_bps:.2f}bps, ghost_cross={cs.div_ghost_crossed}, closed={reason})"
                ),
                evidence={
                    "max_diff_bps": round(cs.div_max_bps, 4),
                    "max_diff_ticks": round(cs.div_max_ticks, 2),
                    "ghost_crossed": cs.div_ghost_crossed,
                    "sample_bbo": cs.div_sample_bbo,
                    "sample_l2": cs.div_sample_l2,
                    "close_reason": reason,
                },
            )
        cs.div_open_ns = None
        cs.div_max_bps = 0.0
        cs.div_max_ticks = 0.0
        cs.div_ghost_crossed = False
        cs.div_sample_bbo = None
        cs.div_sample_l2 = None
        cs.div_window_id = ""

    def _evaluate_bbo_vs_l2(
        self,
        sym_st: SharedSymbolState,
        wall_ns: int,
        window_id: str,
        *,
        record_snapshot_hist: bool,
        l2_exch_ts_ns: int | None = None,
    ) -> None:
        cs = self.syms[sym_st.symbol]
        sec_idx = int((wall_ns - self.state.day_start_ns) // NS)
        if record_snapshot_hist:
            cs.l2_total_frames_seen += 1
            _set_sec_bit(cs.seen_sec_bits, sec_idx)

        depth_bad = (
            not sym_st.depth_valid
            or sym_st.depth_gap_open
            or sym_st.depth_unverified_open
        )
        bbo_bad = (
            not sym_st.bbo_valid
            or sym_st.bbo_gap_open
            or sym_st.bbo_unverified_open
        )
        if depth_bad or bbo_bad:
            if record_snapshot_hist:
                if depth_bad:
                    cs.l2_frames_skipped_depth_invalid += 1
                else:
                    cs.l2_frames_skipped_bbo_invalid += 1
            self._close_divergence(sym_st.symbol, wall_ns, "channel_invalidated")
            self._close_qty_divergence(sym_st.symbol, wall_ns, "channel_invalidated")
            return

        bb = sym_st.bbo_bid
        ba = sym_st.bbo_ask
        lb = sym_st.book.best_bid
        la = sym_st.book.best_ask
        if bb <= 0.0 or ba <= 0.0 or lb <= 0.0 or la <= 0.0:
            return

        tol = (0.25 * sym_st.price_tick) if sym_st.price_tick else (1e-9 * max(1.0, bb))
        bid_eq = abs(lb - bb) <= tol
        ask_eq = abs(la - ba) <= tol
        mid_bbo = 0.5 * (bb + ba)
        mid_l2 = 0.5 * (lb + la)
        bid_diff_bps = (lb - bb) / mid_bbo * 10000.0
        ask_diff_bps = (la - ba) / mid_bbo * 10000.0
        abs_mid_diff_bps = abs(mid_l2 - mid_bbo) / mid_bbo * 10000.0

        # Top-1 quantities
        bbo_bq = sym_st.bbo_bid_qty
        bbo_aq = sym_st.bbo_ask_qty
        l2_bq = sym_st.book.bids.get(lb, 0.0)
        l2_aq = sym_st.book.asks.get(la, 0.0)

        # Cadence-compensated bracket check
        bounds = sym_st.recent_bbo_bounds(wall_ns)
        if bounds is not None:
            min_b, max_b, min_a, max_a = bounds
            bid_in_bracket = (min_b - tol) <= lb <= (max_b + tol)
            ask_in_bracket = (min_a - tol) <= la <= (max_a + tol)
            in_bracket = bid_in_bracket and ask_in_bracket
            ghost_cross = (lb > max_a + tol) or (la < min_b - tol)
        else:
            in_bracket = bid_eq and ask_eq
            ghost_cross = (lb > ba + tol) or (la < bb - tol)

        if record_snapshot_hist:
            _set_sec_bit(cs.compared_sec_bits, sec_idx)
            cs.l2_compared_total += 1
            if bid_eq:
                cs.l2_exact_bid_match += 1
            if ask_eq:
                cs.l2_exact_ask_match += 1
            if bid_eq and ask_eq:
                cs.l2_exact_both_match += 1
            if in_bracket:
                cs.l2_within_cadence_bracket += 1
            else:
                cs.l2_outside_cadence_bracket += 1
            cs.l2_bid_diff_bps_hist.add(bid_diff_bps)
            cs.l2_ask_diff_bps_hist.add(ask_diff_bps)
            cs.l2_abs_mid_diff_bps_hist.add(abs_mid_diff_bps)

            # Top-1 qty consistency on receive-time basis when top-1 price matches
            bq_eq = False
            aq_eq = False
            rel_pcts: list[float] = []
            if bid_eq and bbo_bq > 0.0 and l2_bq > 0.0:
                cs.l2_qty_bid_compared += 1
                qtol = max(1e-9, 1e-6 * max(bbo_bq, l2_bq))
                bq_eq = abs(l2_bq - bbo_bq) <= qtol
                if bq_eq:
                    cs.l2_qty_bid_exact_match += 1
                rel_pcts.append(abs(l2_bq - bbo_bq) / max(1e-12, bbo_bq) * 100.0)
            if ask_eq and bbo_aq > 0.0 and l2_aq > 0.0:
                cs.l2_qty_ask_compared += 1
                qtol = max(1e-9, 1e-6 * max(bbo_aq, l2_aq))
                aq_eq = abs(l2_aq - bbo_aq) <= qtol
                if aq_eq:
                    cs.l2_qty_ask_exact_match += 1
                rel_pcts.append(abs(l2_aq - bbo_aq) / max(1e-12, bbo_aq) * 100.0)
            if bid_eq and ask_eq and bbo_bq > 0.0 and l2_bq > 0.0 and bbo_aq > 0.0 and l2_aq > 0.0:
                cs.l2_qty_both_compared += 1
                if bq_eq and aq_eq:
                    cs.l2_qty_both_exact_match += 1
            if rel_pcts:
                cs.l2_qty_rel_diff_pct_hist.add(max(rel_pcts))

            # Event-time BBO vs L2 comparison basis (Review Item 4)
            if l2_exch_ts_ns is not None and l2_exch_ts_ns > 0:
                et_match = sym_st.lookup_event_time_bbo(l2_exch_ts_ns // MS, self._event_time_tol_ms)
                if et_match is None:
                    cs.et_unmatched_no_nearby_bbo += 1
                else:
                    eb, ebq, ea, eaq, dt_ms = et_match
                    cs.et_compared_total += 1
                    cs.et_abs_time_delta_ms_hist.add(float(abs(dt_ms)))
                    e_mid = 0.5 * (eb + ea)
                    if e_mid > 0.0:
                        cs.et_abs_mid_diff_bps_hist.add(abs(mid_l2 - e_mid) / e_mid * 10000.0)
                    eb_eq = abs(lb - eb) <= tol
                    ea_eq = abs(la - ea) <= tol
                    if eb_eq and ea_eq:
                        cs.et_exact_both_px_match += 1
                        if ebq > 0.0 and l2_bq > 0.0 and eaq > 0.0 and l2_aq > 0.0:
                            cs.et_qty_both_compared += 1
                            ebq_eq = abs(l2_bq - ebq) <= max(1e-9, 1e-6 * max(ebq, l2_bq))
                            eaq_eq = abs(l2_aq - eaq) <= max(1e-9, 1e-6 * max(eaq, l2_aq))
                            if ebq_eq and eaq_eq:
                                cs.et_qty_both_exact_match += 1

        # Track sustained same-price top-1 quantity divergence across both BBO & L2 updates
        if bid_eq and ask_eq and bbo_bq > 0.0 and l2_bq > 0.0 and bbo_aq > 0.0 and l2_aq > 0.0:
            rel_b = abs(l2_bq - bbo_bq) / max(1e-12, bbo_bq) * 100.0
            rel_a = abs(l2_aq - bbo_aq) / max(1e-12, bbo_aq) * 100.0
            max_rel = max(rel_b, rel_a)
            if max_rel > QTY_DIV_REL_THRESHOLD_PCT:
                if cs.qty_div_open_ns is None:
                    cs.qty_div_open_ns = wall_ns
                    cs.qty_div_window_id = window_id
                    cs.qty_div_max_rel_pct = max_rel
                    cs.qty_div_sample = {
                        "bid_px": bb, "bbo_bid_qty": bbo_bq, "l2_bid_qty": l2_bq,
                        "ask_px": ba, "bbo_ask_qty": bbo_aq, "l2_ask_qty": l2_aq,
                    }
                elif max_rel > cs.qty_div_max_rel_pct:
                    cs.qty_div_max_rel_pct = max_rel
                    cs.qty_div_sample = {
                        "bid_px": bb, "bbo_bid_qty": bbo_bq, "l2_bid_qty": l2_bq,
                        "ask_px": ba, "bbo_ask_qty": bbo_aq, "l2_ask_qty": l2_aq,
                    }
            else:
                self._close_qty_divergence(sym_st.symbol, wall_ns, "qty_realigned")
        else:
            self._close_qty_divergence(sym_st.symbol, wall_ns, "price_changed")

        # Track sustained cadence-compensated price divergence
        if in_bracket:
            self._close_divergence(sym_st.symbol, wall_ns, "realigned")
        else:
            max_side_bps = max(abs(bid_diff_bps), abs(ask_diff_bps))
            max_side_ticks = (
                max(abs(lb - bb), abs(la - ba)) / sym_st.price_tick
                if sym_st.price_tick
                else 0.0
            )
            if cs.div_open_ns is None:
                cs.div_open_ns = wall_ns
                cs.div_window_id = window_id
                cs.div_max_bps = max_side_bps
                cs.div_max_ticks = max_side_ticks
                cs.div_ghost_crossed = ghost_cross
                cs.div_sample_bbo = [bb, ba]
                cs.div_sample_l2 = [lb, la]
            else:
                if max_side_bps > cs.div_max_bps:
                    cs.div_max_bps = max_side_bps
                    cs.div_sample_bbo = [bb, ba]
                    cs.div_sample_l2 = [lb, la]
                if max_side_ticks > cs.div_max_ticks:
                    cs.div_max_ticks = max_side_ticks
                if ghost_cross:
                    cs.div_ghost_crossed = True

    def on_meta(
        self,
        wall_ns: int,
        boot_id: str,
        conn: str,
        epoch: int,
        obj: dict[str, Any],
        window_id: str,
        event_name: str,
        endpoint: str,
        roles: tuple[str, ...],
        pre_snapshots: dict[str, dict[str, Any]],
    ) -> None:
        if event_name in ("SWITCH", "GAP_START", "LOCAL_LOSS", "DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            for s in ALL_SYMBOLS:
                self._close_divergence(s, wall_ns, f"meta:{event_name}")
                self._close_qty_divergence(s, wall_ns, f"meta:{event_name}")

    def on_bbo(
        self,
        sym_st: SharedSymbolState,
        wall_ns: int,
        exch_ts_ns: int | None,
        outer_ts_ns: int | None,
        bid_px: float,
        bid_qty: float,
        ask_px: float,
        ask_qty: float,
        window_id: str,
        seq: int | None,
        bbo_ok: bool,
        crossed: bool,
        invalid_px_qty: bool,
        seq_regression: bool,
        prev_valid: bool,
        prev_bid: float,
        prev_ask: float,
        prev_valid_ns: int | None,
    ) -> None:
        self._evaluate_bbo_vs_l2(sym_st, wall_ns, window_id, record_snapshot_hist=False)

    def on_depth(
        self,
        sym_st: SharedSymbolState,
        wall_ns: int,
        exch_ts_ns: int | None,
        outer_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        is_snapshot: bool,
        seq: int | None,
        window_id: str,
        outcome: dict[str, Any],
    ) -> None:
        self._evaluate_bbo_vs_l2(
            sym_st, wall_ns, window_id, record_snapshot_hist=True, l2_exch_ts_ns=exch_ts_ns
        )

    def on_trade(
        self,
        sym_st: SharedSymbolState,
        wall_ns: int,
        exch_ts_ns: int | None,
        outer_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        dedup_key: str,
        raw_trade_id: str,
        price: float,
        qty: float,
        is_buy: bool,
        is_internal: bool,
        is_bt: bool,
        is_rpi: bool,
        dedup_status: str,
        invalid_trade: bool,
        window_id: str,
    ) -> None:
        if invalid_trade or dedup_status != "new":
            return
        cs = self.syms[sym_st.symbol]
        is_delayed = exch_ts_ns is not None and exch_ts_ns > 0 and (wall_ns - exch_ts_ns) >= 500 * MS
        dist_bbo_bps: float | None = None
        if sym_st.bbo_valid and not sym_st.bbo_gap_open:
            dist_bbo_bps = cs.trade_vs_bbo.record(price, sym_st.bbo_bid, sym_st.bbo_ask, sym_st.price_tick)
            if not is_delayed:
                cs.trade_vs_bbo_timely.record(price, sym_st.bbo_bid, sym_st.bbo_ask, sym_st.price_tick)
        if sym_st.depth_valid and not sym_st.depth_gap_open:
            cs.trade_vs_l2.record(price, sym_st.book.best_bid, sym_st.book.best_ask, sym_st.price_tick)

        hist_dist_bps: float | None = None
        if is_delayed and exch_ts_ns is not None:
            hist_bbo = sym_st.lookup_hist_bbo(exch_ts_ns // MS)
            if hist_bbo is not None and dist_bbo_bps is not None:
                cs.delayed_trades_checked += 1
                hb, ha = hist_bbo
                hmid = 0.5 * (hb + ha)
                if hb <= price <= ha:
                    hist_dist_bps = 0.0
                else:
                    hdist_px = (hb - price) if price < hb else (price - ha)
                    hist_dist_bps = (hdist_px / hmid * 10000.0) if hmid > 0 else 0.0
                if hist_dist_bps + 1e-6 < dist_bbo_bps:
                    cs.delayed_closer_to_hist_bbo += 1
                elif dist_bbo_bps + 1e-6 < hist_dist_bps:
                    cs.delayed_closer_to_recv_bbo += 1

        if dist_bbo_bps is not None and dist_bbo_bps > EXTREME_OFFBOOK_BPS:
            if hist_dist_bps is None or hist_dist_bps > EXTREME_OFFBOOK_BPS:
                cs.extreme_offbook_trades += 1
                self.anomalies.add(
                    check_name=self.name,
                    severity="warning",
                    category="extreme_offbook_trade",
                    exchange=self.state.exchange,
                    date_utc=self.state.date_utc,
                    symbol=sym_st.symbol,
                    channel=sym_st.trade_channel,
                    window_id=window_id,
                    start_wall_ns=wall_ns,
                    end_wall_ns=wall_ns,
                    duration_ms=0.0,
                    root_cause_status="unconfirmed",
                    summary=f"Trade px={price} deviates {dist_bbo_bps:.2f}bps outside active BBO [{sym_st.bbo_bid}, {sym_st.bbo_ask}]",
                    evidence={
                        "trade_id": raw_trade_id,
                        "trade_px": price,
                        "trade_qty": qty,
                        "is_rpi": is_rpi,
                        "recv_bbo": [sym_st.bbo_bid, sym_st.bbo_ask],
                        "dist_recv_bbo_bps": round(dist_bbo_bps, 4),
                        "dist_hist_bbo_bps": round(hist_dist_bps, 4) if hist_dist_bps is not None else None,
                    },
                )

    def finalize(self) -> dict[str, Any]:
        end_ns = self.state.effective_scan_end_ns()
        for s in ALL_SYMBOLS:
            self._close_divergence(s, end_ns, "scan_end")
            self._close_qty_divergence(s, end_ns, "scan_end")
        out: dict[str, Any] = {}
        for s in ALL_SYMBOLS:
            cs = self.syms[s]
            tot = cs.l2_compared_total
            seen = cs.l2_total_frames_seen
            seen_secs = _count_sec_bits(cs.seen_sec_bits)
            comp_secs = _count_sec_bits(cs.compared_sec_bits)
            et_tot = cs.et_compared_total

            out[s] = {
                "valid_comparison_coverage": {
                    "l2_total_frames_seen": seen,
                    "l2_frames_compared": tot,
                    "l2_frames_skipped_depth_invalid": cs.l2_frames_skipped_depth_invalid,
                    "l2_frames_skipped_bbo_invalid": cs.l2_frames_skipped_bbo_invalid,
                    "l2_comparison_frame_coverage_ratio": round(tot / seen, 6) if seen else None,
                    "l2_seen_seconds": seen_secs,
                    "compared_valid_seconds": comp_secs,
                    "comparison_time_coverage_ratio": round(comp_secs / seen_secs, 6) if seen_secs else None,
                },
                "bbo_vs_l2": {
                    "comparison_basis": "recv_time",
                    "l2_frames_compared": tot,
                    "exact_both_match_count": cs.l2_exact_both_match,
                    "exact_both_match_ratio": round(cs.l2_exact_both_match / tot, 6) if tot else None,
                    "exact_bid_match_ratio": round(cs.l2_exact_bid_match / tot, 6) if tot else None,
                    "exact_ask_match_ratio": round(cs.l2_exact_ask_match / tot, 6) if tot else None,
                    "within_cadence_bracket_count": cs.l2_within_cadence_bracket,
                    "within_cadence_bracket_ratio": round(cs.l2_within_cadence_bracket / tot, 6) if tot else None,
                    "outside_cadence_bracket_count": cs.l2_outside_cadence_bracket,
                    "bid_diff_bps": cs.l2_bid_diff_bps_hist.summary(),
                    "ask_diff_bps": cs.l2_ask_diff_bps_hist.summary(),
                    "abs_mid_diff_bps": cs.l2_abs_mid_diff_bps_hist.summary(),
                    "sustained_div_gt_250ms": cs.sustained_div_gt_250ms,
                    "sustained_div_gt_1s": cs.sustained_div_gt_1s,
                    "sustained_div_gt_5s": cs.sustained_div_gt_5s,
                    "ghost_cross_episodes": cs.ghost_cross_episodes,
                    "max_div_duration_ms": round(cs.max_div_duration_ms, 3),
                    "top1_qty_consistency": {
                        "bid_qty_compared_when_px_match": cs.l2_qty_bid_compared,
                        "bid_qty_exact_match_ratio": (
                            round(cs.l2_qty_bid_exact_match / cs.l2_qty_bid_compared, 6)
                            if cs.l2_qty_bid_compared
                            else None
                        ),
                        "ask_qty_compared_when_px_match": cs.l2_qty_ask_compared,
                        "ask_qty_exact_match_ratio": (
                            round(cs.l2_qty_ask_exact_match / cs.l2_qty_ask_compared, 6)
                            if cs.l2_qty_ask_compared
                            else None
                        ),
                        "both_qty_compared_when_px_match": cs.l2_qty_both_compared,
                        "both_qty_exact_match_ratio": (
                            round(cs.l2_qty_both_exact_match / cs.l2_qty_both_compared, 6)
                            if cs.l2_qty_both_compared
                            else None
                        ),
                        "rel_qty_diff_pct": cs.l2_qty_rel_diff_pct_hist.summary(),
                        "sustained_top1_qty_div_gt_1s": cs.sustained_top1_qty_div_gt_1s,
                        "max_qty_div_duration_ms": round(cs.max_qty_div_duration_ms, 3),
                    },
                },
                "event_time_bbo_vs_l2": {
                    "comparison_basis": "event_time",
                    "max_exch_ts_delta_ms": self._event_time_tol_ms,
                    "compared_total": et_tot,
                    "unmatched_no_nearby_bbo": cs.et_unmatched_no_nearby_bbo,
                    "event_time_match_coverage_ratio": (
                        round(et_tot / (et_tot + cs.et_unmatched_no_nearby_bbo), 6)
                        if (et_tot + cs.et_unmatched_no_nearby_bbo) > 0
                        else None
                    ),
                    "exact_both_px_match_ratio": round(cs.et_exact_both_px_match / et_tot, 6) if et_tot else None,
                    "both_qty_compared_when_px_match": cs.et_qty_both_compared,
                    "both_qty_exact_match_ratio": (
                        round(cs.et_qty_both_exact_match / cs.et_qty_both_compared, 6)
                        if cs.et_qty_both_compared
                        else None
                    ),
                    "abs_mid_diff_bps": cs.et_abs_mid_diff_bps_hist.summary(),
                    "abs_exch_ts_delta_ms": cs.et_abs_time_delta_ms_hist.summary(),
                },
                "trade_vs_bbo": cs.trade_vs_bbo.summary(),
                "trade_vs_bbo_timely_lt_500ms": cs.trade_vs_bbo_timely.summary(),
                "trade_vs_l2": cs.trade_vs_l2.summary(),
                "delayed_trade_hist_bbo_alignment": {
                    "checked_ge_500ms": cs.delayed_trades_checked,
                    "closer_to_hist_bbo": cs.delayed_closer_to_hist_bbo,
                    "closer_to_recv_bbo": cs.delayed_closer_to_recv_bbo,
                    "closer_to_hist_ratio": (
                        round(cs.delayed_closer_to_hist_bbo / cs.delayed_trades_checked, 5)
                        if cs.delayed_trades_checked > 0
                        else None
                    ),
                },
                "extreme_offbook_trades": cs.extreme_offbook_trades,
            }
        return {
            "detection_boundaries": {
                "recv_time_cadence_bracket_window_ms": self._cadence_bracket_ms,
                "event_time_matching_tolerance_ms": self._event_time_tol_ms,
                "top1_qty_divergence_threshold_pct": QTY_DIV_REL_THRESHOLD_PCT,
                "what_recent_bbo_bracket_detects": (
                    "Persistent stale/ghost top-of-book prices outside recent BBO [min, max] range, "
                    "ghost-level crosses (L2 bid > max recent BBO ask or L2 ask < min recent BBO bid), "
                    "and sustained divergences >= 250ms / 1s / 5s without false positives from normal L2 push cadence."
                ),
                "known_blind_spots": [
                    (
                        f"Oscillation/mean-reversion inside the {self._cadence_bracket_ms}ms recent-BBO bracket: "
                        "a briefly stale L2 top price that still lies inside [min_recent_bbo, max_recent_bbo] will not "
                        "open a bracket divergence episode (inspect raw exact_both_match_ratio & event_time_bbo_vs_l2)."
                    ),
                    (
                        "Same-price stale quantity drift is invisible to price-only brackets "
                        "(explicitly monitored instead by top1_qty_consistency and sustained_top1_qty_div_gt_1s)."
                    ),
                    (
                        "Depth levels 2..50 stale or ghost resting quotes cannot be detected by top-1 BBO "
                        "comparisons (monitored instead by core_book_integrity.snapshot_comparisons and subscribed_depth bounds)."
                    ),
                ],
            },
            "symbols": out,
        }

    def to_checkpoint(self) -> dict[str, Any]:
        return {"syms": {s: cs.to_dict() for s, cs in self.syms.items()}}

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s, sdata in (data.get("syms") or {}).items():
            if s in self.syms:
                self.syms[s].restore(sdata)
