"""Parity check module matching `scripts/tokyo_l2_raw_audit.py` metrics verbatim.

Reuses `ChannelStats`, `FastHistogram`, `clip_and_merge_intervals`, and
`compute_effective_coverage` directly from `scripts/tokyo_l2_raw_audit.py`.

Enable in Phase 2 to prove 100% numeric equivalence between the old `ExchangeDayAuditor`
and the new unified architecture; optionally disable in Phase 3 incremental scans
when reusing the already-verified 28 authoritative raw audit JSONs.
"""
from __future__ import annotations

from collections import Counter
import math
from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.checks import BaseAuditCheck
from audit.shared_state import (
    SharedExchangeState,
    SharedSymbolState,
    channel_stats_from_dict,
    channel_stats_to_dict,
)
from scripts.tokyo_l2_raw_audit import (
    ALL_SYMBOLS,
    BINANCE,
    CHANNEL_ROLE_MAP,
    ChannelStats,
    MS,
    NS,
    TIMESTAMP_SEMANTICS,
    clip_and_merge_intervals,
    compute_effective_coverage,
)


class _ParitySymbolCounters:
    __slots__ = (
        "exchange", "symbol", "day_start_ns", "day_end_ns", "multiplier",
        "ch_bbo", "ch_l2", "ch_trade",
        "bbo_invalid_px_qty", "bbo_crossed_count", "bbo_seq_regressions",
        "tw_spread_bps_num", "tw_spread_den_ns",
        "sec_mid", "sec_gap_flag",
        "depth_snapshot_count", "depth_delta_count", "depth_initial_unanchored_deltas",
        "depth_chain_breaks", "depth_missing_anchor", "depth_invalid_px", "depth_invalid_qty",
        "depth_crossed_count", "depth_non_decimal_size_count",
        "tw_depth_den_ns",
        "tw_bid1_num", "tw_bid5_num", "tw_bid10_num",
        "tw_ask1_num", "tw_ask5_num", "tw_ask10_num",
        "trade_valid_count", "trade_buy_count", "trade_sell_count",
        "trade_notional_usdt", "trade_qty_total",
        "trade_internal_count", "trade_internal_notional_usdt",
        "trade_external_count", "trade_external_notional_usdt",
        "trade_bt_count", "trade_rpi_count", "trade_invalid_count",
        "trade_dup_handover", "trade_dup_same_conn", "trade_dup_other_conn_late", "trade_dup_conflict",
    )

    def __init__(self, exchange: str, symbol: str, day_start_ns: int, day_end_ns: int, multiplier: float) -> None:
        self.exchange = exchange
        self.symbol = symbol
        self.day_start_ns = day_start_ns
        self.day_end_ns = day_end_ns
        self.multiplier = multiplier
        bbo_ch, l2_ch, tr_ch = CHANNEL_ROLE_MAP[exchange]
        self.ch_bbo = ChannelStats(exchange, symbol, bbo_ch, "bbo")
        self.ch_l2 = ChannelStats(exchange, symbol, l2_ch, "l2")
        self.ch_trade = ChannelStats(exchange, symbol, tr_ch, "trade")

        self.bbo_invalid_px_qty = 0
        self.bbo_crossed_count = 0
        self.bbo_seq_regressions = 0
        self.tw_spread_bps_num = 0.0
        self.tw_spread_den_ns = 0
        self.sec_mid: list[float] = [math.nan] * 86_400
        self.sec_gap_flag: list[bool] = [False] * 86_400

        self.depth_snapshot_count = 0
        self.depth_delta_count = 0
        self.depth_initial_unanchored_deltas = 0
        self.depth_chain_breaks = 0
        self.depth_missing_anchor = 0
        self.depth_invalid_px = 0
        self.depth_invalid_qty = 0
        self.depth_crossed_count = 0
        self.depth_non_decimal_size_count = 0
        self.tw_depth_den_ns = 0
        self.tw_bid1_num = 0.0
        self.tw_bid5_num = 0.0
        self.tw_bid10_num = 0.0
        self.tw_ask1_num = 0.0
        self.tw_ask5_num = 0.0
        self.tw_ask10_num = 0.0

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
        self.trade_dup_handover = 0
        self.trade_dup_same_conn = 0
        self.trade_dup_other_conn_late = 0
        self.trade_dup_conflict = 0

    def advance_bbo_tw(
        self,
        to_ns: int,
        prev_valid: bool,
        prev_bid: float,
        prev_ask: float,
        prev_valid_ns: int | None,
        *,
        mark_gap: bool = False,
    ) -> None:
        ds = self.day_start_ns
        de = self.day_end_ns
        to_clamped = ds if to_ns < ds else (de if to_ns > de else to_ns)
        if prev_valid and prev_valid_ns is not None and to_clamped > prev_valid_ns:
            s_ns = ds if prev_valid_ns < ds else prev_valid_ns
            dt = to_clamped - s_ns
            if dt > 0:
                mid = 0.5 * (prev_bid + prev_ask)
                if mid > 0.0 and prev_ask > prev_bid:
                    self.tw_spread_bps_num += (10000.0 * (prev_ask - prev_bid) / mid) * dt
                    self.tw_spread_den_ns += dt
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

    def advance_depth_tw(
        self,
        to_ns: int,
        prev_valid: bool,
        prev_valid_ns: int | None,
        prev_notionals: tuple[float, float, float, float, float, float],
    ) -> None:
        to_clamped = min(self.day_end_ns, max(self.day_start_ns, to_ns))
        if prev_valid and prev_valid_ns is not None and to_clamped > prev_valid_ns:
            s_ns = max(self.day_start_ns, prev_valid_ns)
            dt = to_clamped - s_ns
            if dt > 0:
                b1, b5, b10, a1, a5, a10 = prev_notionals
                self.tw_depth_den_ns += dt
                self.tw_bid1_num += b1 * dt
                self.tw_bid5_num += b5 * dt
                self.tw_bid10_num += b10 * dt
                self.tw_ask1_num += a1 * dt
                self.tw_ask5_num += a5 * dt
                self.tw_ask10_num += a10 * dt

    def to_dict(self) -> dict[str, Any]:
        # Sparse encoding of sec_mid and sec_gap_flag for compact checkpoints
        sec_mid_nz = [[k, v] for k, v in enumerate(self.sec_mid) if not math.isnan(v)]
        sec_gap_idx = [k for k, f in enumerate(self.sec_gap_flag) if f]
        return {
            "ch_bbo": channel_stats_to_dict(self.ch_bbo),
            "ch_l2": channel_stats_to_dict(self.ch_l2),
            "ch_trade": channel_stats_to_dict(self.ch_trade),
            "bbo_invalid_px_qty": self.bbo_invalid_px_qty,
            "bbo_crossed_count": self.bbo_crossed_count,
            "bbo_seq_regressions": self.bbo_seq_regressions,
            "tw_spread_bps_num": self.tw_spread_bps_num,
            "tw_spread_den_ns": self.tw_spread_den_ns,
            "sec_mid_nz": sec_mid_nz,
            "sec_gap_idx": sec_gap_idx,
            "depth_snapshot_count": self.depth_snapshot_count,
            "depth_delta_count": self.depth_delta_count,
            "depth_initial_unanchored_deltas": self.depth_initial_unanchored_deltas,
            "depth_chain_breaks": self.depth_chain_breaks,
            "depth_missing_anchor": self.depth_missing_anchor,
            "depth_invalid_px": self.depth_invalid_px,
            "depth_invalid_qty": self.depth_invalid_qty,
            "depth_crossed_count": self.depth_crossed_count,
            "depth_non_decimal_size_count": self.depth_non_decimal_size_count,
            "tw_depth_den_ns": self.tw_depth_den_ns,
            "tw_bid1_num": self.tw_bid1_num,
            "tw_bid5_num": self.tw_bid5_num,
            "tw_bid10_num": self.tw_bid10_num,
            "tw_ask1_num": self.tw_ask1_num,
            "tw_ask5_num": self.tw_ask5_num,
            "tw_ask10_num": self.tw_ask10_num,
            "trade_valid_count": self.trade_valid_count,
            "trade_buy_count": self.trade_buy_count,
            "trade_sell_count": self.trade_sell_count,
            "trade_notional_usdt": self.trade_notional_usdt,
            "trade_qty_total": self.trade_qty_total,
            "trade_internal_count": self.trade_internal_count,
            "trade_internal_notional_usdt": self.trade_internal_notional_usdt,
            "trade_external_count": self.trade_external_count,
            "trade_external_notional_usdt": self.trade_external_notional_usdt,
            "trade_bt_count": self.trade_bt_count,
            "trade_rpi_count": self.trade_rpi_count,
            "trade_invalid_count": self.trade_invalid_count,
            "trade_dup_handover": self.trade_dup_handover,
            "trade_dup_same_conn": self.trade_dup_same_conn,
            "trade_dup_other_conn_late": self.trade_dup_other_conn_late,
            "trade_dup_conflict": self.trade_dup_conflict,
        }

    def restore(self, data: dict[str, Any]) -> None:
        self.ch_bbo = channel_stats_from_dict(data["ch_bbo"])
        self.ch_l2 = channel_stats_from_dict(data["ch_l2"])
        self.ch_trade = channel_stats_from_dict(data["ch_trade"])
        for fld in (
            "bbo_invalid_px_qty", "bbo_crossed_count", "bbo_seq_regressions",
            "tw_spread_den_ns",
            "depth_snapshot_count", "depth_delta_count", "depth_initial_unanchored_deltas",
            "depth_chain_breaks", "depth_missing_anchor", "depth_invalid_px", "depth_invalid_qty",
            "depth_crossed_count", "depth_non_decimal_size_count", "tw_depth_den_ns",
            "trade_valid_count", "trade_buy_count", "trade_sell_count",
            "trade_internal_count", "trade_external_count", "trade_bt_count",
            "trade_rpi_count", "trade_invalid_count", "trade_dup_handover",
            "trade_dup_same_conn", "trade_dup_other_conn_late", "trade_dup_conflict",
        ):
            setattr(self, fld, int(data[fld]))
        for fld in (
            "tw_spread_bps_num",
            "tw_bid1_num", "tw_bid5_num", "tw_bid10_num",
            "tw_ask1_num", "tw_ask5_num", "tw_ask10_num",
            "trade_notional_usdt", "trade_qty_total",
            "trade_internal_notional_usdt", "trade_external_notional_usdt",
        ):
            setattr(self, fld, float(data[fld]))
        self.sec_mid = [math.nan] * 86_400
        for k, v in data.get("sec_mid_nz") or ():
            self.sec_mid[int(k)] = float(v)
        self.sec_gap_flag = [False] * 86_400
        for k in data.get("sec_gap_idx") or ():
            self.sec_gap_flag[int(k)] = True


class BaseParityCheck(BaseAuditCheck):
    """Exact parity implementation matching `scripts/tokyo_l2_raw_audit.py` outputs."""

    name = "base_parity"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.syms: dict[str, _ParitySymbolCounters] = {
            s: _ParitySymbolCounters(
                state.exchange, s, state.day_start_ns, state.day_end_ns, state.multipliers[s]
            )
            for s in ALL_SYMBOLS
        }
        self.standby_disconnects: Counter[tuple[str, str]] = Counter()
        self.standby_invalids: Counter[tuple[str, str]] = Counter()
        self.switches_total = 0
        self.switches_planned = 0
        self.switches_unplanned = 0
        self.local_loss_events = 0
        self.local_loss_dropped_frames = 0
        self.connection_events_log: list[dict[str, Any]] = []
        self.dual_gap_intervals: list[dict[str, Any]] = []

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
        ev = event_name
        ep = endpoint

        if ev == "STANDBY_DISCONNECT":
            c_id = str(obj.get("conn") or obj.get("conn_id") or conn)
            self.standby_disconnects[(ep, c_id)] += 1
            self.connection_events_log.append({
                "exchange": self.state.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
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
                "exchange": self.state.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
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
                "exchange": self.state.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": cat, "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False, "planned": planned,
                "conn_id": from_c or conn, "from_conn": from_c, "to_conn": to_c,
                "reason": reason, "window_id": window_id,
            })
            for sym, pc in self.syms.items():
                snap = pre_snapshots.get(sym) or {}
                if "bbo" in roles:
                    pc.advance_bbo_tw(
                        wall_ns,
                        bool(snap.get("bbo_valid")),
                        float(snap.get("bbo_bid", 0.0)),
                        float(snap.get("bbo_ask", 0.0)),
                        snap.get("bbo_last_valid_ns"),
                        mark_gap=True,
                    )
                    pc.ch_bbo.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
                if "trade" in roles:
                    pc.ch_trade.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
                if "l2" in roles:
                    pc.advance_depth_tw(
                        wall_ns,
                        bool(snap.get("depth_valid")),
                        snap.get("depth_last_valid_ns"),
                        snap.get("depth_notionals", (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)),
                    )
                    pc.ch_l2.open_unverified(wall_ns, f"switch:{reason}", planned, window_id)
            return

        if ev == "GAP_START":
            reason = str(obj.get("reason") or "dual_outage")
            for sym, pc in self.syms.items():
                snap = pre_snapshots.get(sym) or {}
                if "bbo" in roles:
                    pc.advance_bbo_tw(
                        wall_ns,
                        bool(snap.get("bbo_valid")),
                        float(snap.get("bbo_bid", 0.0)),
                        float(snap.get("bbo_ask", 0.0)),
                        snap.get("bbo_last_valid_ns"),
                        mark_gap=True,
                    )
                    pc.ch_bbo.open_gap(wall_ns, f"gap_start:{reason}", False)
                if "l2" in roles:
                    pc.advance_depth_tw(
                        wall_ns,
                        bool(snap.get("depth_valid")),
                        snap.get("depth_last_valid_ns"),
                        snap.get("depth_notionals", (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)),
                    )
                    pc.ch_l2.open_gap(wall_ns, f"gap_start:{reason}", False)
                if "trade" in roles:
                    pc.ch_trade.open_gap(wall_ns, f"gap_start:{reason}", False)
            return

        if ev == "GAP_END":
            closed_gap = pre_snapshots.get("__closed_dual_gap__")
            if closed_gap:
                self.dual_gap_intervals.append(dict(closed_gap))
            for sym, pc in self.syms.items():
                if "bbo" in roles:
                    pc.ch_bbo.close_gap(wall_ns, window_id, "dual_conn_gap")
                    pc.ch_bbo.open_unverified(wall_ns, "post_gap_end_awaiting_frame", False, window_id)
                if "trade" in roles:
                    pc.ch_trade.close_gap(wall_ns, window_id, "dual_conn_gap")
                    pc.ch_trade.open_unverified(wall_ns, "post_gap_end_awaiting_frame", False, window_id)
            return

        if ev == "LOCAL_LOSS":
            dropped = int(obj.get("dropped") or obj.get("count") or 0)
            self.local_loss_events += 1
            self.local_loss_dropped_frames += dropped
            reason = str(obj.get("reason") or "local_loss")
            self.connection_events_log.append({
                "exchange": self.state.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "local_loss", "start_wall_ns": wall_ns, "end_wall_ns": None,
                "duration_ms": None, "recovery_known": False, "planned": False,
                "conn_id": conn, "from_conn": "", "to_conn": "",
                "reason": f"{reason}:dropped={dropped}", "window_id": window_id,
            })
            for sym, pc in self.syms.items():
                snap = pre_snapshots.get(sym) or {}
                pc.advance_bbo_tw(
                    wall_ns,
                    bool(snap.get("bbo_valid")),
                    float(snap.get("bbo_bid", 0.0)),
                    float(snap.get("bbo_ask", 0.0)),
                    snap.get("bbo_last_valid_ns"),
                    mark_gap=True,
                )
                pc.ch_bbo.open_unverified(wall_ns, f"local_loss:{reason}", False, window_id)
                pc.advance_depth_tw(
                    wall_ns,
                    bool(snap.get("depth_valid")),
                    snap.get("depth_last_valid_ns"),
                    snap.get("depth_notionals", (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)),
                )
                pc.ch_l2.open_gap(wall_ns, f"local_loss:{reason}", False)
                pc.ch_trade.open_unverified(wall_ns, f"local_loss:{reason}", False, window_id)
            return

        if ev in ("DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            planned = bool(obj.get("planned") is True and obj.get("reason") == "planned_rotation")
            reason = str(obj.get("reason") or ev.lower())
            targets = pre_snapshots.get("__depth_targets__") or ()
            for sym in targets:
                pc = self.syms[sym]
                snap = pre_snapshots.get(sym) or {}
                pc.advance_depth_tw(
                    wall_ns,
                    bool(snap.get("depth_valid")),
                    snap.get("depth_last_valid_ns"),
                    snap.get("depth_notionals", (0.0, 0.0, 0.0, 0.0, 0.0, 0.0)),
                )
                pc.ch_l2.open_gap(wall_ns, reason, planned)
            return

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
        pc = self.syms[sym_st.symbol]
        ch = pc.ch_bbo
        if ch.unverified_open_ns is not None:
            ch.close_unverified(wall_ns, window_id)
        ch.observe_message(wall_ns, exch_ts_ns)
        if seq_regression:
            pc.bbo_seq_regressions += 1
        if prev_valid and prev_valid_ns is not None:
            pc.advance_bbo_tw(wall_ns, prev_valid, prev_bid, prev_ask, prev_valid_ns, mark_gap=False)
        if invalid_px_qty:
            pc.bbo_invalid_px_qty += 1
            return
        if crossed:
            pc.bbo_crossed_count += 1
            return
        if bbo_ok and ch.gap_open_ns is None:
            if wall_ns >= pc.day_start_ns and (wall_ns - pc.day_start_ns) % NS == 0:
                k = (wall_ns - pc.day_start_ns) // NS
                if 0 <= k < 86_400:
                    pc.sec_mid[k] = 0.5 * (bid_px + ask_px)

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
        pc = self.syms[sym_st.symbol]
        pc.ch_l2.observe_message(wall_ns, exch_ts_ns)
        if outcome["non_decimal_size"]:
            pc.depth_non_decimal_size_count += outcome["non_decimal_size"]
        pc.advance_depth_tw(
            wall_ns,
            bool(outcome["prev_depth_valid"]),
            outcome["prev_depth_last_valid_ns"],
            outcome["prev_notionals"],
        )

        if is_snapshot:
            pc.depth_snapshot_count += 1
            pc.depth_invalid_px += int(outcome["invalid_px"])
            pc.depth_invalid_qty += int(outcome["invalid_qty"])
            if outcome["crossed"]:
                pc.depth_crossed_count += 1
            init_span = outcome.get("closed_initial_unverified_span")
            if init_span is not None:
                s, e = init_span
                if e > s:
                    pc.ch_l2.unavailable_intervals.append((s, e))
                    pc.ch_l2.detail_intervals.append({
                        "exchange": pc.exchange, "symbol": pc.symbol, "channel": pc.ch_l2.channel,
                        "category": "initial_state_unverified",
                        "start_wall_ns": s, "end_wall_ns": e,
                        "duration_ms": round((e - s) / MS, 4),
                        "recovery_known": True, "planned": False,
                        "reason": "before_first_day_snapshot", "window_id": window_id,
                    })
            unavail_cat = outcome.get("closed_depth_unavail_category")
            if unavail_cat is not None:
                pc.ch_l2.close_gap(wall_ns, window_id, unavail_cat)
            pc.ch_l2.close_unverified(wall_ns, window_id)
            return

        pc.depth_delta_count += 1
        if outcome["initial_unanchored_delta"]:
            pc.depth_initial_unanchored_deltas += 1
            if outcome["missing_anchor"]:
                pc.depth_missing_anchor += 1
            if outcome["chain_break"]:
                pc.depth_chain_breaks += 1
            return
        if outcome["missing_anchor"]:
            pc.depth_missing_anchor += 1
            if outcome.get("opened_depth_unavail_reason"):
                pc.ch_l2.open_gap(wall_ns, outcome["opened_depth_unavail_reason"], False)
            return
        if outcome["chain_break"]:
            pc.depth_chain_breaks += 1
            if outcome.get("opened_depth_unavail_reason"):
                pc.ch_l2.open_gap(wall_ns, outcome["opened_depth_unavail_reason"], False)
            return

        pc.depth_invalid_px += int(outcome["invalid_px"])
        pc.depth_invalid_qty += int(outcome["invalid_qty"])
        if outcome["crossed"]:
            pc.depth_crossed_count += 1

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
        pc = self.syms[sym_st.symbol]
        pc.ch_trade.close_unverified(wall_ns, window_id)
        pc.ch_trade.observe_message(wall_ns, exch_ts_ns)
        if invalid_trade:
            pc.trade_invalid_count += 1
            return
        if dedup_status != "new":
            if dedup_status == "dup_conflict":
                pc.trade_dup_conflict += 1
            elif dedup_status == "dup_same_conn":
                pc.trade_dup_same_conn += 1
            elif dedup_status == "dup_handover":
                pc.trade_dup_handover += 1
            elif dedup_status == "dup_other_conn_late":
                pc.trade_dup_other_conn_late += 1
            return

        notional = price * qty * pc.multiplier
        pc.trade_valid_count += 1
        if is_buy:
            pc.trade_buy_count += 1
        else:
            pc.trade_sell_count += 1
        pc.trade_notional_usdt += notional
        pc.trade_qty_total += qty
        if is_internal:
            pc.trade_internal_count += 1
            pc.trade_internal_notional_usdt += notional
        else:
            pc.trade_external_count += 1
            pc.trade_external_notional_usdt += notional
        if is_bt:
            pc.trade_bt_count += 1
        if is_rpi:
            pc.trade_rpi_count += 1

    def finalize(self) -> dict[str, Any]:
        st = self.state
        # Close open dual gaps
        dual_gaps = list(self.dual_gap_intervals)
        for ep, (gs_ns, g_reason, g_win) in list(st.open_dual_gap.items()):
            dual_gaps.append({
                "exchange": st.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                "category": "dual_conn_gap", "start_wall_ns": gs_ns, "end_wall_ns": st.day_end_ns,
                "duration_ms": round(max(0, st.day_end_ns - gs_ns) / MS, 4),
                "recovery_known": False, "planned": False,
                "conn_id": "", "from_conn": "", "to_conn": "",
                "reason": f"{g_reason}|unclosed_at_day_end", "window_id": g_win,
            })

        chrony_ivs = [
            (int(iv[0]), int(iv[1]))
            for iv in (st.chrony_info.get("uncertified_intervals") or ())
        ]

        sym_reports: dict[str, Any] = {}
        for s in ALL_SYMBOLS:
            pc = self.syms[s]
            sym_st = st.symbols[s]
            bk = sym_st.book
            pc.advance_bbo_tw(
                st.day_end_ns, sym_st.bbo_valid, sym_st.bbo_bid, sym_st.bbo_ask, sym_st.bbo_last_valid_ns
            )
            pc.advance_depth_tw(
                st.day_end_ns,
                sym_st.depth_valid,
                sym_st.depth_last_valid_ns,
                (
                    bk.bid_notional_1, bk.bid_notional_5, bk.bid_notional_10,
                    bk.ask_notional_1, bk.ask_notional_5, bk.ask_notional_10,
                ),
            )

            # Close open intervals at UTC day end
            if sym_st.depth_initial_unverified_open_ns is not None:
                s_ns = sym_st.depth_initial_unverified_open_ns
                if st.day_end_ns > s_ns:
                    pc.ch_l2.unavailable_intervals.append((s_ns, st.day_end_ns))
                    pc.ch_l2.detail_intervals.append({
                        "exchange": st.exchange, "symbol": s, "channel": pc.ch_l2.channel,
                        "category": "initial_state_unverified", "start_wall_ns": s_ns, "end_wall_ns": st.day_end_ns,
                        "duration_ms": round((st.day_end_ns - s_ns) / MS, 4),
                        "recovery_known": False, "planned": False,
                        "reason": "no_snapshot_entire_day", "window_id": "DAY_END",
                    })
            if sym_st.depth_unavail_open_ns is not None:
                cat = "depth_unavailable_planned" if sym_st.depth_unavail_planned else "depth_unavailable_unplanned"
                pc.ch_l2.close_gap(st.day_end_ns, "DAY_END", cat)
                if pc.ch_l2.detail_intervals:
                    pc.ch_l2.detail_intervals[-1]["recovery_known"] = False
                    pc.ch_l2.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"

            for ch in (pc.ch_bbo, pc.ch_l2, pc.ch_trade):
                if ch.unverified_open_ns is not None:
                    ch.close_unverified(st.day_end_ns, "DAY_END")
                    if ch.detail_intervals:
                        ch.detail_intervals[-1]["recovery_known"] = False
                        ch.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"
                if ch.gap_open_ns is not None:
                    ch.close_gap(st.day_end_ns, "DAY_END", "dual_conn_gap")
                    if ch.detail_intervals:
                        ch.detail_intervals[-1]["recovery_known"] = False
                        ch.detail_intervals[-1]["reason"] += "|unclosed_at_day_end"

            sp_ivs = st.spec_isolations.get(s) or []
            bbo_all_unavail = list(pc.ch_bbo.unavailable_intervals) + list(chrony_ivs) + list(sp_ivs)
            bbo_merged = clip_and_merge_intervals(bbo_all_unavail, st.day_start_ns, st.day_end_ns)
            for s_ns, e_ns in bbo_merged:
                k0 = max(0, (s_ns - st.day_start_ns) // NS)
                k1 = min(86_399, (e_ns - st.day_start_ns) // NS)
                for k in range(k0, k1 + 1):
                    pc.sec_gap_flag[k] = True

            # 1s log-return volatility
            n_ret = 0
            mean_r = 0.0
            m2_r = 0.0
            valid_secs = 0
            for k in range(86_400):
                mk = pc.sec_mid[k]
                if not math.isnan(mk) and not pc.sec_gap_flag[k]:
                    valid_secs += 1
                    if k > 0:
                        mp = pc.sec_mid[k - 1]
                        if not math.isnan(mp) and not pc.sec_gap_flag[k - 1] and mp > 0.0 and mk > 0.0:
                            r = math.log(mk / mp)
                            n_ret += 1
                            delta = r - mean_r
                            mean_r += delta / n_ret
                            m2_r += delta * (r - mean_r)
            vol_1s_std = math.sqrt(m2_r / (n_ret - 1)) if n_ret > 1 else None
            vol_1s_bps = round(vol_1s_std * 10000.0, 6) if vol_1s_std is not None else None

            ch_summaries: dict[str, Any] = {}
            for ch in (pc.ch_bbo, pc.ch_l2, pc.ch_trade):
                all_iv = list(ch.unavailable_intervals) + list(chrony_ivs) + list(sp_ivs)
                cov = compute_effective_coverage(all_iv, st.day_start_ns, st.day_end_ns)
                eff_s = cov["effective_valid_seconds_full"]
                ch_summaries[ch.role] = {
                    "channel": ch.channel,
                    "role": ch.role,
                    "timestamp_semantics": TIMESTAMP_SEMANTICS.get((st.exchange, ch.channel), ""),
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

            if st.exchange == BINANCE:
                strat_unavail = list(pc.ch_bbo.unavailable_intervals) + list(chrony_ivs) + list(sp_ivs)
            else:
                strat_unavail = (
                    list(pc.ch_bbo.unavailable_intervals)
                    + list(pc.ch_l2.unavailable_intervals)
                    + list(pc.ch_trade.unavailable_intervals)
                    + list(chrony_ivs)
                    + list(sp_ivs)
                )
            strat_cov = compute_effective_coverage(strat_unavail, st.day_start_ns, st.day_end_ns)

            sym_reports[s] = {
                "exchange": st.exchange,
                "symbol": s,
                "contract_multiplier": pc.multiplier,
                "channels": ch_summaries,
                "strategy_coverage": strat_cov,
                "bbo_quality": {
                    "invalid_px_qty": pc.bbo_invalid_px_qty,
                    "crossed_count": pc.bbo_crossed_count,
                    "seq_regressions": pc.bbo_seq_regressions,
                    "tw_spread_bps": round(pc.tw_spread_bps_num / pc.tw_spread_den_ns, 6) if pc.tw_spread_den_ns > 0 else None,
                    "tw_spread_valid_seconds": round(pc.tw_spread_den_ns / NS, 4),
                },
                "l2_quality": {
                    "snapshot_count": pc.depth_snapshot_count,
                    "delta_count": pc.depth_delta_count,
                    "initial_unanchored_deltas": pc.depth_initial_unanchored_deltas,
                    "chain_breaks": pc.depth_chain_breaks,
                    "missing_anchor": pc.depth_missing_anchor,
                    "invalid_px": pc.depth_invalid_px,
                    "invalid_qty": pc.depth_invalid_qty,
                    "crossed_count": pc.depth_crossed_count,
                    "non_decimal_size_count": pc.depth_non_decimal_size_count,
                    "tw_depth_valid_seconds": round(pc.tw_depth_den_ns / NS, 4),
                    "tw_bid_notional_top1_usdt": round(pc.tw_bid1_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                    "tw_bid_notional_top5_usdt": round(pc.tw_bid5_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                    "tw_bid_notional_top10_usdt": round(pc.tw_bid10_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                    "tw_ask_notional_top1_usdt": round(pc.tw_ask1_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                    "tw_ask_notional_top5_usdt": round(pc.tw_ask5_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                    "tw_ask_notional_top10_usdt": round(pc.tw_ask10_num / pc.tw_depth_den_ns, 2) if pc.tw_depth_den_ns > 0 else None,
                },
                "trade_quality": {
                    "is_agg_trade": st.exchange == BINANCE,
                    "valid_count": pc.trade_valid_count,
                    "buy_count": pc.trade_buy_count,
                    "sell_count": pc.trade_sell_count,
                    "notional_usdt": round(pc.trade_notional_usdt, 2),
                    "qty_total": round(pc.trade_qty_total, 6),
                    "external_count": pc.trade_external_count,
                    "external_notional_usdt": round(pc.trade_external_notional_usdt, 2),
                    "internal_count": pc.trade_internal_count,
                    "internal_notional_usdt": round(pc.trade_internal_notional_usdt, 2),
                    "bt_count": pc.trade_bt_count,
                    "rpi_count": pc.trade_rpi_count,
                    "invalid_count": pc.trade_invalid_count,
                    "dup_handover": pc.trade_dup_handover,
                    "dup_same_conn": pc.trade_dup_same_conn,
                    "dup_other_conn_late": pc.trade_dup_other_conn_late,
                    "dup_conflict": pc.trade_dup_conflict,
                },
                "volatility_1s": {
                    "valid_seconds": valid_secs,
                    "valid_second_coverage": round(valid_secs / 86_400.0, 6),
                    "valid_return_count": n_ret,
                    "log_return_std": round(vol_1s_std, 10) if vol_1s_std is not None else None,
                    "log_return_std_bps": vol_1s_bps,
                },
            }

        return {
            "connection_summary": {
                "meta_event_counts": dict(sorted(st.meta_event_counts.items())),
                "standby_disconnects": {f"{ep}:{c}": n for (ep, c), n in sorted(self.standby_disconnects.items())},
                "standby_invalids": {f"{ep}:{c}": n for (ep, c), n in sorted(self.standby_invalids.items())},
                "switches_total": self.switches_total,
                "switches_planned": self.switches_planned,
                "switches_unplanned": self.switches_unplanned,
                "local_loss_events": self.local_loss_events,
                "local_loss_dropped_frames": self.local_loss_dropped_frames,
                "dual_gap_count": len(dual_gaps),
                "dual_gap_intervals": dual_gaps,
                "connection_events": self.connection_events_log,
            },
            "symbols": sym_reports,
        }

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "standby_disconnects": [[list(k), v] for k, v in self.standby_disconnects.items()],
            "standby_invalids": [[list(k), v] for k, v in self.standby_invalids.items()],
            "switches_total": self.switches_total,
            "switches_planned": self.switches_planned,
            "switches_unplanned": self.switches_unplanned,
            "local_loss_events": self.local_loss_events,
            "local_loss_dropped_frames": self.local_loss_dropped_frames,
            "connection_events_log": list(self.connection_events_log),
            "dual_gap_intervals": list(self.dual_gap_intervals),
            "syms": {s: pc.to_dict() for s, pc in self.syms.items()},
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        self.standby_disconnects = Counter({(str(k[0]), str(k[1])): int(v) for k, v in data.get("standby_disconnects") or ()})
        self.standby_invalids = Counter({(str(k[0]), str(k[1])): int(v) for k, v in data.get("standby_invalids") or ()})
        self.switches_total = int(data["switches_total"])
        self.switches_planned = int(data["switches_planned"])
        self.switches_unplanned = int(data["switches_unplanned"])
        self.local_loss_events = int(data["local_loss_events"])
        self.local_loss_dropped_frames = int(data["local_loss_dropped_frames"])
        self.connection_events_log = list(data.get("connection_events_log") or ())
        self.dual_gap_intervals = list(data.get("dual_gap_intervals") or ())
        for s, sdata in (data.get("syms") or {}).items():
            if s in self.syms:
                self.syms[s].restore(sdata)
