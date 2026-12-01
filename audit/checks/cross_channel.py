"""Cross-channel consistency check (D03 Black Box #1).

Checks two previously unaudited cross-channel invariants using shared BBO + L2 + Trade state:
  1. BBO vs Reconstructed L2 Top-of-Book (Cadence-Compensated):
     - Records raw instantaneous L2-vs-BBO match rate & signed bps diff histograms.
     - Separates normal L2 cadence lag (e.g., Binance depth@100ms vs ~1ms bookTicker) from
       genuine ghost levels / Bybit silent dropped frames using the shared sliding recent
       BBO bracket window `[min_recent_bid, max_recent_bid]`, `[min_recent_ask, max_recent_ask]`.
     - Only opens a sustained divergence / ghost-level episode when L2 best bid or ask falls
       OUTSIDE the entire recent BBO bracket window (250ms for 20ms feeds, 500ms for Binance
       100ms feed) — eliminating false positives during fast 1-tick price trends while retaining
       100% sensitivity to stale resting quotes and ghost-level crosses.
  2. Trade Price vs Active BBO / Reconstructed L2 Book:
     - Tracks all valid trades AND timely trades (`total_lat < 500ms`) separately against BBO
       and L2 (`inside_spread`, `at_touch`, `<=1 tick`, `<=5 bps`, `>5/20/50 bps`).
     - For delayed trades (`>= 500ms`), compares trade price against historical BBO at `exch_ts`
       via the shared 200ms BBO ring buffer.
"""
from __future__ import annotations

from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.checks import BaseAuditCheck
from audit.shared_state import (
    SharedExchangeState,
    SharedSymbolState,
    fast_histogram_from_dict,
    fast_histogram_to_dict,
)
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, FastHistogram, MS

SUSTAINED_WARN_MS = 1000.0         # >= 1s persistent cadence-compensated divergence -> anomaly index
GHOST_CROSS_WARN_MS = 250.0        # >= 250ms cadence-compensated ghost-level cross -> anomaly index
EXTREME_OFFBOOK_BPS = 50.0         # > 50 bps outside both recv BBO and hist BBO -> anomaly index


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
        "l2_compared_total", "l2_exact_both_match", "l2_exact_bid_match", "l2_exact_ask_match",
        "l2_within_cadence_bracket", "l2_outside_cadence_bracket",
        "l2_bid_diff_bps_hist", "l2_ask_diff_bps_hist", "l2_abs_mid_diff_bps_hist",
        "div_open_ns", "div_max_bps", "div_max_ticks", "div_ghost_crossed",
        "div_sample_bbo", "div_sample_l2", "div_window_id",
        "sustained_div_gt_250ms", "sustained_div_gt_1s", "sustained_div_gt_5s",
        "ghost_cross_episodes", "max_div_duration_ms",
        "trade_vs_bbo", "trade_vs_bbo_timely", "trade_vs_l2",
        "delayed_trades_checked", "delayed_closer_to_hist_bbo", "delayed_closer_to_recv_bbo",
        "extreme_offbook_trades",
    )

    def __init__(self) -> None:
        self.l2_compared_total = 0
        self.l2_exact_both_match = 0
        self.l2_exact_bid_match = 0
        self.l2_exact_ask_match = 0
        self.l2_within_cadence_bracket = 0
        self.l2_outside_cadence_bracket = 0
        self.l2_bid_diff_bps_hist = FastHistogram(signed=True)
        self.l2_ask_diff_bps_hist = FastHistogram(signed=True)
        self.l2_abs_mid_diff_bps_hist = FastHistogram(signed=False)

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
            "l2_compared_total": self.l2_compared_total,
            "l2_exact_both_match": self.l2_exact_both_match,
            "l2_exact_bid_match": self.l2_exact_bid_match,
            "l2_exact_ask_match": self.l2_exact_ask_match,
            "l2_within_cadence_bracket": self.l2_within_cadence_bracket,
            "l2_outside_cadence_bracket": self.l2_outside_cadence_bracket,
            "l2_bid_diff_bps_hist": fast_histogram_to_dict(self.l2_bid_diff_bps_hist),
            "l2_ask_diff_bps_hist": fast_histogram_to_dict(self.l2_ask_diff_bps_hist),
            "l2_abs_mid_diff_bps_hist": fast_histogram_to_dict(self.l2_abs_mid_diff_bps_hist),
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
        self.l2_compared_total = int(data["l2_compared_total"])
        self.l2_exact_both_match = int(data["l2_exact_both_match"])
        self.l2_exact_bid_match = int(data["l2_exact_bid_match"])
        self.l2_exact_ask_match = int(data["l2_exact_ask_match"])
        self.l2_within_cadence_bracket = int(data.get("l2_within_cadence_bracket", 0))
        self.l2_outside_cadence_bracket = int(data.get("l2_outside_cadence_bracket", 0))
        self.l2_bid_diff_bps_hist = fast_histogram_from_dict(data["l2_bid_diff_bps_hist"])
        self.l2_ask_diff_bps_hist = fast_histogram_from_dict(data["l2_ask_diff_bps_hist"])
        self.l2_abs_mid_diff_bps_hist = fast_histogram_from_dict(data["l2_abs_mid_diff_bps_hist"])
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
    """Detects cadence-compensated BBO vs L2 ghost levels/divergences and off-book trades."""

    name = "cross_channel"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.syms = {s: _CrossChannelSymbolState() for s in ALL_SYMBOLS}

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
    ) -> None:
        cs = self.syms[sym_st.symbol]
        if (
            not sym_st.bbo_valid
            or not sym_st.depth_valid
            or sym_st.bbo_gap_open
            or sym_st.bbo_unverified_open
            or sym_st.depth_gap_open
            or sym_st.depth_unverified_open
        ):
            self._close_divergence(sym_st.symbol, wall_ns, "channel_invalidated")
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

        # Cadence-compensated bracket check: has L2 best_bid/best_ask appeared in BBO within recent cadence window?
        bounds = sym_st.recent_bbo_bounds(wall_ns)
        if bounds is not None:
            min_b, max_b, min_a, max_a = bounds
            bid_in_bracket = (min_b - tol) <= lb <= (max_b + tol)
            ask_in_bracket = (min_a - tol) <= la <= (max_a + tol)
            in_bracket = bid_in_bracket and ask_in_bracket
            # Ghost cross: L2 bid strictly above ALL recent BBO asks, or L2 ask strictly below ALL recent BBO bids
            ghost_cross = (lb > max_a + tol) or (la < min_b - tol)
        else:
            in_bracket = bid_eq and ask_eq
            ghost_cross = (lb > ba + tol) or (la < bb - tol)

        if record_snapshot_hist:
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
        self._evaluate_bbo_vs_l2(sym_st, wall_ns, window_id, record_snapshot_hist=True)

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

        # For delayed trades (>=500ms), compare against historical BBO at exch_ts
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
        out: dict[str, Any] = {}
        for s in ALL_SYMBOLS:
            cs = self.syms[s]
            tot = cs.l2_compared_total
            out[s] = {
                "bbo_vs_l2": {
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
        return {"symbols": out}

    def to_checkpoint(self) -> dict[str, Any]:
        return {"syms": {s: cs.to_dict() for s, cs in self.syms.items()}}

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s, sdata in (data.get("syms") or {}).items():
            if s in self.syms:
                self.syms[s].restore(sdata)
