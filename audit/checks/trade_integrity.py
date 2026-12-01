"""Trade integrity, lossless ID-gap reconciliation, Binance aggTrade f/l check, and special-trade profiling (D04 & D06).

Capabilities:
  1. Exchange-aware trade ID monotonicity, late-arrival reconciliation & lossless gap indexing:
     - `binance_futures` (`aggTrade.a` + raw `f..l`) & `gate_futures` (`futures.trades.id`):
       strict integer continuity with out-of-order-safe boundary tracking (`max_id_*` is NEVER
       overwritten by late/out-of-order trades) and compact open-gap interval reconciliation
       explicitly separating:
         * `transient_id_gap_events` / `transient_id_missing_slots`
         * `late_reconciled_slots` / `late_fully_reconciled_events`
         * `final_missing_gap_events` / `final_missing_slots`
       All gap open/reconcile lifecycle events stream losslessly per partition, and ALL final
       unresolved gaps are written to `trade_gaps_*.jsonl` without truncation.
     - `binance_futures` additionally validates official `aggTrade` raw trade ID range `f <= l`
       and consecutive `curr.f == prev_l + 1` continuity (Review Item 7).
     - `bybit_linear` & `bitget_v3` (non-sequential trade IDs): emits explicit
       `venue_completeness_verification_protocol` forbidding full-day completeness claims from
       sampling alone and collects stratified control/delayed/rpi/switch_window samples (Review Item 8).
  2. Special trade profiling (Bitget `isRPI`, Bybit `RPI`/`BT`, Gate `is_internal`):
     - 4-state flag accounting (`absent`, `explicit_false`, `explicit_true`, `invalid_value`).
     - Counts, notional USDT, volume share, buy/sell breakdown, hourly (24-bucket) distribution,
       price position relative to active BBO and L2, and `touch_or_through_maker` quantification.
"""
from __future__ import annotations

from bisect import bisect_right
from typing import Any

from audit.anomaly_index import AnomalyIndex, TradeGapRecord
from audit.checks import BaseAuditCheck
from audit.shared_state import (
    PROTOCOL_SPECIAL_FLAG_SPECS,
    SPECIAL_FLAG_STATES,
    SharedExchangeState,
    SharedSymbolState,
)
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, BITGET, BYBIT, GATE, MS, NS, TRADE_OVERLAP_NS

EXACT_SEQ_ID_EXCHANGES = frozenset({BINANCE, GATE})


VENUE_COMPLETENESS_PROTOCOLS: dict[str, dict[str, Any]] = {
    BINANCE: {
        "exchange": BINANCE,
        "exact_integer_id_venue": True,
        "in_stream_completeness_signals": ["aggTrade.a_consecutive_int", "aggTrade.f_to_l_raw_trade_id_continuity"],
        "official_verification_method": "targeted_rest_aggTrades_for_final_missing_gaps_plus_control_samples",
        "official_endpoint_or_archive": "GET /fapi/v1/aggTrades (fromId / startTime..endTime)",
        "sampling_proves_full_day_completeness": True,
        "claim_policy": (
            "Full-day continuity can be verified via exact integer aggTrade.a and raw f..l checks "
            "combined with targeted official REST verification of any unresolved ID gaps."
        ),
    },
    GATE: {
        "exchange": GATE,
        "exact_integer_id_venue": True,
        "in_stream_completeness_signals": ["futures.trades.id_consecutive_int"],
        "official_verification_method": "targeted_rest_trades_for_all_final_missing_gaps_plus_control_samples",
        "official_endpoint_or_archive": "GET /api/v4/futures/usdt/trades (from..to / last_id)",
        "sampling_proves_full_day_completeness": True,
        "claim_policy": (
            "Full-day continuity can be audited via exact sequential trade IDs combined with "
            "official REST verification of every unresolved ID-gap window (never conflate local "
            "collector/archive loss=0 with zero exchange-side trade drops)."
        ),
    },
    BYBIT: {
        "exchange": BYBIT,
        "exact_integer_id_venue": False,
        "in_stream_completeness_signals": ["non_sequential_trade_id_i_cannot_prove_completeness_in_stream"],
        "official_verification_method": "official_daily_bulk_trade_archive_set_comparison_preferred_else_stratified_sampling",
        "official_endpoint_or_archive": (
            "Primary full-day set check: https://public.bybit.com/trading/<SYMBOL>/<SYMBOL>YYYY-MM-DD.csv.gz; "
            "Fallback sampling only: GET /v5/market/recent-trade (recent ~1000 trades only)"
        ),
        "sampling_proves_full_day_completeness": False,
        "required_coverage_disclosure_fields": [
            "verification_mode",
            "verified_windows_count",
            "verified_seconds_of_86400",
            "verified_trade_count_of_total",
            "rpi_included_in_official_source",
        ],
        "claim_policy": (
            "Because Bybit publicTrade.i is non-sequential, full-day trade completeness may ONLY "
            "be claimed after full-day set comparison against official daily bulk archives "
            "(with explicit RPI handling). Stratified REST sampling proves only the sampled windows "
            "and MUST disclose verified time/trade coverage ratios without claiming full-day completeness."
        ),
    },
    BITGET: {
        "exchange": BITGET,
        "exact_integer_id_venue": False,
        "in_stream_completeness_signals": ["snowflake_trade_id_i_cannot_prove_completeness_in_stream"],
        "official_verification_method": "stratified_anomaly_switch_rpi_and_control_window_rest_set_comparison",
        "official_endpoint_or_archive": (
            "GET /api/v2/mix/market/fills-history (paginated/rate-limited; no unauthenticated "
            "bulk daily archive assumed unless separately downloaded & verified)"
        ),
        "sampling_proves_full_day_completeness": False,
        "required_coverage_disclosure_fields": [
            "verification_mode",
            "verified_windows_count",
            "verified_seconds_of_86400",
            "verified_trade_count_of_total",
            "rpi_included_in_official_source",
        ],
        "claim_policy": (
            "Because Bitget publicTrade.i is a non-sequential snowflake ID, paginated REST "
            "fills-history checks on stratified anomaly/switch/RPI/control windows MUST report "
            "exact verified window/time/trade coverage and MUST NOT claim full-day trade completeness "
            "unless 100% of UTC day trade windows are set-compared against official data."
        ),
    },
}


def _empty_4state() -> dict[str, int]:
    return {k: 0 for k in SPECIAL_FLAG_STATES}


class _TradeIntegritySymbolState:
    __slots__ = (
        "total_new", "total_notional",
        "max_num_id", "max_id_wall_ns", "max_id_exch_ns", "max_id_conn_id", "max_id_price", "max_id_qty",
        "prev_exch_ns",
        "id_non_monotonic",
        "transient_id_gap_events", "transient_id_missing_slots", "transient_id_gap_near_conn",
        "late_reconciled_slots", "late_fully_reconciled_events",
        "open_gaps",
        "agg_fl_checked_count", "agg_raw_trades_total",
        "agg_max_l", "agg_max_l_wall_ns", "agg_max_l_exch_ns", "agg_max_l_price", "agg_max_l_qty",
        "agg_fl_invalid_ranges", "agg_fl_overlaps",
        "agg_fl_transient_gap_events", "agg_fl_transient_missing_raw_ids",
        "agg_fl_late_reconciled_raw_ids", "agg_fl_late_fully_reconciled_events",
        "agg_fl_open_gaps",
        "exch_ts_regressions",
        "dup_handover", "dup_same_conn", "dup_other_conn_late", "dup_conflict", "invalid_trades",
        "rpi_count", "rpi_notional", "rpi_buy_count", "rpi_sell_count",
        "rpi_inside_bbo", "rpi_at_touch", "rpi_outside_bbo", "rpi_no_bbo",
        "rpi_touch_or_through_maker_count", "rpi_touch_or_through_maker_notional",
        "rpi_inside_l2", "rpi_at_touch_l2", "rpi_outside_l2",
        "hourly_total_count", "hourly_rpi_count",
        "bt_count", "bt_notional",
        "internal_count", "internal_notional",
        "flag_4state_internal", "flag_4state_bt", "flag_4state_rpi",
    )

    def __init__(self) -> None:
        self.total_new = 0
        self.total_notional = 0.0
        self.max_num_id: int | None = None
        self.max_id_wall_ns: int | None = None
        self.max_id_exch_ns: int | None = None
        self.max_id_conn_id = ""
        self.max_id_price: float | None = None
        self.max_id_qty: float | None = None
        self.prev_exch_ns: int | None = None

        self.id_non_monotonic = 0
        self.transient_id_gap_events = 0
        self.transient_id_missing_slots = 0
        self.transient_id_gap_near_conn = 0
        self.late_reconciled_slots = 0
        self.late_fully_reconciled_events = 0
        # Sorted disjoint closed intervals [lo, hi] of currently unresolved trade IDs
        self.open_gaps: list[dict[str, Any]] = []

        # Binance aggTrade first/last raw trade ID (f..l) continuity tracking
        self.agg_fl_checked_count = 0
        self.agg_raw_trades_total = 0
        self.agg_max_l: int | None = None
        self.agg_max_l_wall_ns: int | None = None
        self.agg_max_l_exch_ns: int | None = None
        self.agg_max_l_price: float | None = None
        self.agg_max_l_qty: float | None = None
        self.agg_fl_invalid_ranges = 0
        self.agg_fl_overlaps = 0
        self.agg_fl_transient_gap_events = 0
        self.agg_fl_transient_missing_raw_ids = 0
        self.agg_fl_late_reconciled_raw_ids = 0
        self.agg_fl_late_fully_reconciled_events = 0
        self.agg_fl_open_gaps: list[dict[str, Any]] = []

        self.exch_ts_regressions = 0

        self.dup_handover = 0
        self.dup_same_conn = 0
        self.dup_other_conn_late = 0
        self.dup_conflict = 0
        self.invalid_trades = 0

        self.rpi_count = 0
        self.rpi_notional = 0.0
        self.rpi_buy_count = 0
        self.rpi_sell_count = 0
        self.rpi_inside_bbo = 0
        self.rpi_at_touch = 0
        self.rpi_outside_bbo = 0
        self.rpi_no_bbo = 0
        self.rpi_touch_or_through_maker_count = 0
        self.rpi_touch_or_through_maker_notional = 0.0
        self.rpi_inside_l2 = 0
        self.rpi_at_touch_l2 = 0
        self.rpi_outside_l2 = 0
        self.hourly_total_count = [0] * 24
        self.hourly_rpi_count = [0] * 24

        self.bt_count = 0
        self.bt_notional = 0.0
        self.internal_count = 0
        self.internal_notional = 0.0
        self.flag_4state_internal = _empty_4state()
        self.flag_4state_bt = _empty_4state()
        self.flag_4state_rpi = _empty_4state()

    def to_dict(self) -> dict[str, Any]:
        d = {k: getattr(self, k) for k in self.__slots__}
        d["open_gaps"] = [dict(g) for g in self.open_gaps]
        d["agg_fl_open_gaps"] = [dict(g) for g in self.agg_fl_open_gaps]
        d["hourly_total_count"] = list(self.hourly_total_count)
        d["hourly_rpi_count"] = list(self.hourly_rpi_count)
        d["flag_4state_internal"] = dict(self.flag_4state_internal)
        d["flag_4state_bt"] = dict(self.flag_4state_bt)
        d["flag_4state_rpi"] = dict(self.flag_4state_rpi)
        return d

    def restore(self, data: dict[str, Any]) -> None:
        for k in self.__slots__:
            if k in data:
                v = data[k]
                if k in ("hourly_total_count", "hourly_rpi_count"):
                    setattr(self, k, [int(x) for x in v])
                elif k in ("open_gaps", "agg_fl_open_gaps"):
                    setattr(self, k, [dict(g) for g in (v or ())])
                elif k in ("flag_4state_internal", "flag_4state_bt", "flag_4state_rpi"):
                    base = _empty_4state()
                    for sk in SPECIAL_FLAG_STATES:
                        base[sk] = int((v or {}).get(sk, 0))
                    setattr(self, k, base)
                else:
                    setattr(self, k, v)


def _find_open_gap_idx(open_gaps: list[dict[str, Any]], val: int) -> int:
    """Return index of open gap containing `val`, or -1 (O(log G) via sorted `lo`)."""
    if not open_gaps:
        return -1
    los = [g["lo"] for g in open_gaps]
    pos = bisect_right(los, val) - 1
    if pos >= 0 and open_gaps[pos]["lo"] <= val <= open_gaps[pos]["hi"]:
        return pos
    return -1


class TradeIntegrityCheck(BaseAuditCheck):
    """Tracks lossless trade ID reconciliation, Binance aggTrade f/l integrity, REST samples, and special trades."""

    name = "trade_integrity"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.syms = {s: _TradeIntegritySymbolState() for s in ALL_SYMBOLS}
        self._exact_seq_ids = state.exchange in EXACT_SEQ_ID_EXCHANGES

    def _reconcile_late_id(
        self,
        ts: _TradeIntegritySymbolState,
        sym_st: SharedSymbolState,
        num_id: int,
        wall_ns: int,
        exch_ts_ns: int | None,
        price: float,
        qty: float,
        conn_id: str,
        window_id: str,
    ) -> bool:
        idx = _find_open_gap_idx(ts.open_gaps, num_id)
        if idx < 0:
            return False
        g = ts.open_gaps[idx]
        prev_lo, prev_hi = g["lo"], g["hi"]
        ts.late_reconciled_slots += 1
        fully_closed = False

        if prev_lo == num_id == prev_hi:
            ts.open_gaps.pop(idx)
            ts.late_fully_reconciled_events += 1
            fully_closed = True
        elif num_id == prev_lo:
            g["lo"] = num_id + 1
            g["left_id"] = num_id
            g["left_wall_ns"] = wall_ns
            g["left_exch_ns"] = exch_ts_ns
            g["left_price"] = price
            g["left_qty"] = qty
        elif num_id == prev_hi:
            g["hi"] = num_id - 1
            g["right_id"] = num_id
            g["right_wall_ns"] = wall_ns
            g["right_exch_ns"] = exch_ts_ns
            g["right_price"] = price
            g["right_qty"] = qty
        else:
            left_part = dict(g)
            left_part["hi"] = num_id - 1
            left_part["right_id"] = num_id
            left_part["right_wall_ns"] = wall_ns
            left_part["right_exch_ns"] = exch_ts_ns
            left_part["right_price"] = price
            left_part["right_qty"] = qty

            right_part = dict(g)
            right_part["lo"] = num_id + 1
            right_part["left_id"] = num_id
            right_part["left_wall_ns"] = wall_ns
            right_part["left_exch_ns"] = exch_ts_ns
            right_part["left_price"] = price
            right_part["left_qty"] = qty
            ts.open_gaps[idx : idx + 1] = [left_part, right_part]

        self.anomalies.record_trade_gap_event({
            "event_type": "late_reconciled",
            "id_kind": "trade_id",
            "exchange": self.state.exchange,
            "date_utc": self.state.date_utc,
            "symbol": sym_st.symbol,
            "window_id": window_id,
            "reconciled_id": num_id,
            "prev_gap_lo": prev_lo,
            "prev_gap_hi": prev_hi,
            "fully_closed_gap": fully_closed,
            "wall_ns": wall_ns,
            "exch_ts_ns": exch_ts_ns,
            "price": price,
            "qty": qty,
            "conn_id": conn_id,
        })
        return True

    def _check_binance_agg_fl(
        self,
        ts: _TradeIntegritySymbolState,
        sym_st: SharedSymbolState,
        f_id: int | None,
        l_id: int | None,
        raw_trade_id: str,
        wall_ns: int,
        exch_ts_ns: int | None,
        price: float,
        qty: float,
        conn_id: str,
        window_id: str,
    ) -> None:
        if f_id is None or l_id is None:
            return
        if f_id <= 0 or l_id < f_id:
            ts.agg_fl_invalid_ranges += 1
            self.anomalies.add(
                check_name=self.name,
                severity="error",
                category="agg_fl_invalid_range",
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=sym_st.symbol,
                channel=sym_st.trade_channel,
                window_id=window_id,
                start_wall_ns=wall_ns,
                end_wall_ns=wall_ns,
                duration_ms=0.0,
                root_cause_status="confirmed",
                summary=f"Invalid Binance aggTrade raw ID range f={f_id}..l={l_id} on agg_id={raw_trade_id}",
                evidence={"agg_id": raw_trade_id, "f": f_id, "l": l_id},
            )
            return

        ts.agg_fl_checked_count += 1
        span_len = l_id - f_id + 1
        ts.agg_raw_trades_total += span_len

        if ts.agg_max_l is None:
            ts.agg_max_l = l_id
            ts.agg_max_l_wall_ns = wall_ns
            ts.agg_max_l_exch_ns = exch_ts_ns
            ts.agg_max_l_price = price
            ts.agg_max_l_qty = qty
            return

        if f_id == ts.agg_max_l + 1:
            ts.agg_max_l = l_id
            ts.agg_max_l_wall_ns = wall_ns
            ts.agg_max_l_exch_ns = exch_ts_ns
            ts.agg_max_l_price = price
            ts.agg_max_l_qty = qty
            return

        if f_id > ts.agg_max_l + 1:
            missing_raw = f_id - ts.agg_max_l - 1
            ts.agg_fl_transient_gap_events += 1
            ts.agg_fl_transient_missing_raw_ids += missing_raw
            near_conn = any(
                abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS
                or (ts.agg_max_l_wall_ns is not None and ts.agg_max_l_wall_ns <= ev_ns <= wall_ns)
                for ev_ns in sym_st.recent_conn_event_ns[-8:]
            )
            gap_entry = {
                "lo": ts.agg_max_l + 1,
                "hi": f_id - 1,
                "left_id": ts.agg_max_l,
                "right_id": f_id,
                "left_wall_ns": ts.agg_max_l_wall_ns or wall_ns,
                "right_wall_ns": wall_ns,
                "left_exch_ns": ts.agg_max_l_exch_ns,
                "right_exch_ns": exch_ts_ns,
                "left_price": ts.agg_max_l_price,
                "right_price": price,
                "left_qty": ts.agg_max_l_qty,
                "right_qty": qty,
                "near_conn_event": near_conn,
                "conn_id": conn_id,
                "window_id": window_id,
            }
            ts.agg_fl_open_gaps.append(gap_entry)
            self.anomalies.record_trade_gap_event({
                "event_type": "transient_opened",
                "id_kind": "agg_raw_fl_id",
                "exchange": self.state.exchange,
                "date_utc": self.state.date_utc,
                "symbol": sym_st.symbol,
                "window_id": window_id,
                "left_id": ts.agg_max_l,
                "right_id": f_id,
                "missing_slots": missing_raw,
                "left_wall_ns": gap_entry["left_wall_ns"],
                "right_wall_ns": wall_ns,
                "near_conn_event": near_conn,
                "conn_id": conn_id,
            })
            self.anomalies.add(
                check_name=self.name,
                severity="warning" if missing_raw < 100 else "error",
                category="agg_fl_raw_id_gap",
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=sym_st.symbol,
                channel=sym_st.trade_channel,
                window_id=window_id,
                start_wall_ns=gap_entry["left_wall_ns"],
                end_wall_ns=wall_ns,
                duration_ms=((wall_ns - gap_entry["left_wall_ns"]) / MS),
                root_cause_status="unconfirmed",
                summary=f"Binance aggTrade raw trade ID jumped l={ts.agg_max_l} -> f={f_id} ({missing_raw} raw IDs)",
                evidence={"prev_l": ts.agg_max_l, "curr_f": f_id, "curr_l": l_id, "missing_raw_ids": missing_raw},
            )
            ts.agg_max_l = l_id
            ts.agg_max_l_wall_ns = wall_ns
            ts.agg_max_l_exch_ns = exch_ts_ns
            ts.agg_max_l_price = price
            ts.agg_max_l_qty = qty
            return

        # f_id <= ts.agg_max_l: check if late arrival reconciles open raw-ID gaps vs overlaps seen raw IDs
        reconciled_here = 0
        new_open: list[dict[str, Any]] = []
        for g in ts.agg_fl_open_gaps:
            if l_id < g["lo"] or f_id > g["hi"]:
                new_open.append(g)
                continue
            ov_lo = max(f_id, g["lo"])
            ov_hi = min(l_id, g["hi"])
            reconciled_here += ov_hi - ov_lo + 1
            if g["lo"] < ov_lo:
                lp = dict(g)
                lp["hi"] = ov_lo - 1
                lp["right_id"] = ov_lo
                lp["right_wall_ns"] = wall_ns
                lp["right_exch_ns"] = exch_ts_ns
                lp["right_price"] = price
                lp["right_qty"] = qty
                new_open.append(lp)
            if ov_hi < g["hi"]:
                rp = dict(g)
                rp["lo"] = ov_hi + 1
                rp["left_id"] = ov_hi
                rp["left_wall_ns"] = wall_ns
                rp["left_exch_ns"] = exch_ts_ns
                rp["left_price"] = price
                rp["left_qty"] = qty
                new_open.append(rp)
            if g["lo"] >= ov_lo and g["hi"] <= ov_hi:
                ts.agg_fl_late_fully_reconciled_events += 1
        ts.agg_fl_open_gaps = new_open
        if reconciled_here > 0:
            ts.agg_fl_late_reconciled_raw_ids += reconciled_here
            self.anomalies.record_trade_gap_event({
                "event_type": "late_reconciled",
                "id_kind": "agg_raw_fl_id",
                "exchange": self.state.exchange,
                "date_utc": self.state.date_utc,
                "symbol": sym_st.symbol,
                "window_id": window_id,
                "reconciled_f": f_id,
                "reconciled_l": l_id,
                "reconciled_raw_ids": reconciled_here,
                "wall_ns": wall_ns,
                "conn_id": conn_id,
            })

        # Any raw IDs <= agg_max_l that were NOT inside an open gap are true overlaps
        covered_in_old = min(l_id, ts.agg_max_l) - f_id + 1
        if covered_in_old > reconciled_here:
            ts.agg_fl_overlaps += 1
            self.anomalies.add(
                check_name=self.name,
                severity="warning",
                category="agg_fl_overlap",
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=sym_st.symbol,
                channel=sym_st.trade_channel,
                window_id=window_id,
                start_wall_ns=wall_ns,
                end_wall_ns=wall_ns,
                duration_ms=0.0,
                root_cause_status="confirmed",
                summary=f"Binance aggTrade raw ID range f={f_id}..l={l_id} overlaps seen max_l={ts.agg_max_l}",
                evidence={"agg_id": raw_trade_id, "f": f_id, "l": l_id, "prev_max_l": ts.agg_max_l},
            )
        if l_id > ts.agg_max_l:
            ts.agg_max_l = l_id
            ts.agg_max_l_wall_ns = wall_ns
            ts.agg_max_l_exch_ns = exch_ts_ns
            ts.agg_max_l_price = price
            ts.agg_max_l_qty = qty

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
        ts = self.syms[sym_st.symbol]
        if invalid_trade:
            ts.invalid_trades += 1
            return
        if dedup_status != "new":
            if dedup_status == "dup_handover":
                ts.dup_handover += 1
            elif dedup_status == "dup_same_conn":
                ts.dup_same_conn += 1
            elif dedup_status == "dup_other_conn_late":
                ts.dup_other_conn_late += 1
            elif dedup_status == "dup_conflict":
                ts.dup_conflict += 1
                self.anomalies.add(
                    check_name=self.name,
                    severity="error",
                    category="trade_dup_conflict",
                    exchange=self.state.exchange,
                    date_utc=self.state.date_utc,
                    symbol=sym_st.symbol,
                    channel=sym_st.trade_channel,
                    window_id=window_id,
                    start_wall_ns=wall_ns,
                    end_wall_ns=wall_ns,
                    duration_ms=0.0,
                    root_cause_status="unconfirmed",
                    summary=f"Conflicting duplicate trade payload for key={dedup_key}",
                    evidence={"trade_id": raw_trade_id, "price": price, "qty": qty},
                )
            return

        notional = price * qty * sym_st.multiplier
        ts.total_new += 1
        ts.total_notional += notional
        hr = int((wall_ns - self.state.day_start_ns) // (3600 * NS))
        if 0 <= hr < 24:
            ts.hourly_total_count[hr] += 1

        if exch_ts_ns is not None and ts.prev_exch_ns is not None and exch_ts_ns < ts.prev_exch_ns:
            ts.exch_ts_regressions += 1
        if exch_ts_ns is not None:
            ts.prev_exch_ns = exch_ts_ns

        # Preserve compact control/delayed/switch_window/rpi trade samples for Phase 4 official verification
        lat_ms = (wall_ns - exch_ts_ns) / MS if (exch_ts_ns is not None and exch_ts_ns > 0) else None
        near_recent_conn = any(abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS for ev_ns in sym_st.recent_conn_event_ns[-8:])
        if ts.total_new in (1, 100, 1000) and (lat_ms is None or lat_ms < 200.0):
            self.anomalies.maybe_add_rest_trade_sample(
                symbol=sym_st.symbol,
                group="control",
                max_per_symbol_group=3,
                sample={
                    "exchange": self.state.exchange, "date_utc": self.state.date_utc,
                    "symbol": sym_st.symbol, "window_id": window_id,
                    "trade_id": raw_trade_id, "price": price, "qty": qty,
                    "side": "buy" if is_buy else "sell",
                    "exch_ts_ms": (exch_ts_ns // MS) if exch_ts_ns else None,
                    "outer_ts_ms": (outer_ts_ns // MS) if outer_ts_ns else None,
                    "recv_wall_ns": wall_ns, "is_rpi": is_rpi, "is_internal": is_internal,
                },
            )
        elif lat_ms is not None and lat_ms >= 5000.0:
            self.anomalies.maybe_add_rest_trade_sample(
                symbol=sym_st.symbol,
                group="delayed",
                max_per_symbol_group=3,
                sample={
                    "exchange": self.state.exchange, "date_utc": self.state.date_utc,
                    "symbol": sym_st.symbol, "window_id": window_id,
                    "trade_id": raw_trade_id, "price": price, "qty": qty,
                    "side": "buy" if is_buy else "sell",
                    "exch_ts_ms": exch_ts_ns // MS,
                    "outer_ts_ms": (outer_ts_ns // MS) if outer_ts_ns else None,
                    "recv_wall_ns": wall_ns, "total_lat_ms": round(lat_ms, 3),
                },
            )
        elif near_recent_conn and self.state.exchange in (BYBIT, BITGET):
            self.anomalies.maybe_add_rest_trade_sample(
                symbol=sym_st.symbol,
                group="switch_window",
                max_per_symbol_group=4,
                sample={
                    "exchange": self.state.exchange, "date_utc": self.state.date_utc,
                    "symbol": sym_st.symbol, "window_id": window_id,
                    "trade_id": raw_trade_id, "price": price, "qty": qty,
                    "side": "buy" if is_buy else "sell",
                    "exch_ts_ms": (exch_ts_ns // MS) if exch_ts_ns else None,
                    "recv_wall_ns": wall_ns, "is_rpi": is_rpi,
                },
            )

        # Numeric ID monotonicity, late-arrival reconciliation & out-of-order-safe boundary tracking (Item 2)
        num_id: int | None = None
        if raw_trade_id and raw_trade_id.isdigit():
            num_id = int(raw_trade_id)
        if num_id is not None:
            if ts.max_num_id is None:
                ts.max_num_id = num_id
                ts.max_id_wall_ns = wall_ns
                ts.max_id_exch_ns = exch_ts_ns
                ts.max_id_conn_id = conn_key[1]
                ts.max_id_price = price
                ts.max_id_qty = qty
            elif num_id <= ts.max_num_id:
                ts.id_non_monotonic += 1
                # Out-of-order arrival: NEVER overwrite max_id_* metadata! Reconcile open gaps instead.
                if self._exact_seq_ids and num_id < ts.max_num_id:
                    self._reconcile_late_id(
                        ts, sym_st, num_id, wall_ns, exch_ts_ns, price, qty, conn_key[1], window_id
                    )
            else:
                if self._exact_seq_ids and num_id > ts.max_num_id + 1:
                    missing = num_id - ts.max_num_id - 1
                    ts.transient_id_gap_events += 1
                    ts.transient_id_missing_slots += missing
                    left_wall = ts.max_id_wall_ns if ts.max_id_wall_ns is not None else wall_ns
                    near_conn = any(
                        abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS
                        or (left_wall <= ev_ns <= wall_ns)
                        for ev_ns in sym_st.recent_conn_event_ns[-8:]
                    )
                    if near_conn:
                        ts.transient_id_gap_near_conn += 1
                    gap_entry = {
                        "lo": ts.max_num_id + 1,
                        "hi": num_id - 1,
                        "left_id": ts.max_num_id,
                        "right_id": num_id,
                        "left_wall_ns": left_wall,
                        "right_wall_ns": wall_ns,
                        "left_exch_ns": ts.max_id_exch_ns,
                        "right_exch_ns": exch_ts_ns,
                        "left_price": ts.max_id_price,
                        "right_price": price,
                        "left_qty": ts.max_id_qty,
                        "right_qty": qty,
                        "near_conn_event": near_conn,
                        "conn_id": conn_key[1],
                        "window_id": window_id,
                    }
                    ts.open_gaps.append(gap_entry)
                    self.anomalies.record_trade_gap_event({
                        "event_type": "transient_opened",
                        "id_kind": "trade_id",
                        "exchange": self.state.exchange,
                        "date_utc": self.state.date_utc,
                        "symbol": sym_st.symbol,
                        "window_id": window_id,
                        "left_id": ts.max_num_id,
                        "right_id": num_id,
                        "missing_slots": missing,
                        "left_wall_ns": left_wall,
                        "right_wall_ns": wall_ns,
                        "left_exch_ns": ts.max_id_exch_ns,
                        "right_exch_ns": exch_ts_ns,
                        "left_price": ts.max_id_price,
                        "right_price": price,
                        "left_qty": ts.max_id_qty,
                        "right_qty": qty,
                        "near_conn_event": near_conn,
                        "conn_id": conn_key[1],
                    })
                    if missing >= 10:
                        self.anomalies.add(
                            check_name=self.name,
                            severity="warning" if missing < 100 else "error",
                            category="trade_id_gap",
                            exchange=self.state.exchange,
                            date_utc=self.state.date_utc,
                            symbol=sym_st.symbol,
                            channel=sym_st.trade_channel,
                            window_id=window_id,
                            start_wall_ns=left_wall,
                            end_wall_ns=wall_ns,
                            duration_ms=((wall_ns - left_wall) / 1_000_000.0),
                            root_cause_status="unconfirmed",
                            summary=f"Trade ID jumped {ts.max_num_id} -> {num_id} ({missing} slots, near_conn={near_conn})",
                            evidence={
                                "left_id": ts.max_num_id,
                                "right_id": num_id,
                                "missing_slots": missing,
                                "near_conn_event": near_conn,
                                "gap_status": "transient_opened",
                            },
                        )
                # Strictly advance max_id_* ONLY on new high-water-mark ID
                ts.max_num_id = num_id
                ts.max_id_wall_ns = wall_ns
                ts.max_id_exch_ns = exch_ts_ns
                ts.max_id_conn_id = conn_key[1]
                ts.max_id_price = price
                ts.max_id_qty = qty

        # Binance aggTrade raw first/last trade ID (f..l) continuity check (Review Item 7)
        if self.state.exchange == BINANCE:
            f_id, l_id = sym_st.last_agg_fl
            self._check_binance_agg_fl(
                ts, sym_st, f_id, l_id, raw_trade_id, wall_ns, exch_ts_ns, price, qty, conn_key[1], window_id
            )

        # Special trade profiling
        if is_rpi:
            ts.rpi_count += 1
            ts.rpi_notional += notional
            if 0 <= hr < 24:
                ts.hourly_rpi_count[hr] += 1
            if is_buy:
                ts.rpi_buy_count += 1
            else:
                ts.rpi_sell_count += 1
            if sym_st.bbo_valid and not sym_st.bbo_gap_open:
                bb, ba = sym_st.bbo_bid, sym_st.bbo_ask
                tol = 1e-9 * max(1.0, price)
                if abs(price - bb) <= tol or abs(price - ba) <= tol:
                    ts.rpi_at_touch += 1
                elif bb < price < ba:
                    ts.rpi_inside_bbo += 1
                else:
                    ts.rpi_outside_bbo += 1
                if (is_buy and price >= ba - tol) or ((not is_buy) and price <= bb + tol):
                    ts.rpi_touch_or_through_maker_count += 1
                    ts.rpi_touch_or_through_maker_notional += notional
            else:
                ts.rpi_no_bbo += 1
            if sym_st.depth_valid and not sym_st.depth_gap_open:
                lb, la = sym_st.book.best_bid, sym_st.book.best_ask
                tol = 1e-9 * max(1.0, price)
                if abs(price - lb) <= tol or abs(price - la) <= tol:
                    ts.rpi_at_touch_l2 += 1
                elif lb < price < la:
                    ts.rpi_inside_l2 += 1
                else:
                    ts.rpi_outside_l2 += 1
            self.anomalies.maybe_add_rest_trade_sample(
                symbol=sym_st.symbol,
                group="rpi",
                max_per_symbol_group=2,
                sample={
                    "exchange": self.state.exchange, "date_utc": self.state.date_utc,
                    "symbol": sym_st.symbol, "window_id": window_id,
                    "trade_id": raw_trade_id, "price": price, "qty": qty,
                    "side": "buy" if is_buy else "sell",
                    "exch_ts_ms": (exch_ts_ns // MS) if exch_ts_ns else None,
                    "bbo": [sym_st.bbo_bid, sym_st.bbo_ask] if sym_st.bbo_valid else None,
                },
            )
        if is_bt:
            ts.bt_count += 1
            ts.bt_notional += notional
        int_st, bt_st, rpi_st = sym_st.last_trade_flag_states
        ex_name = self.state.exchange
        if ex_name == GATE:
            ts.flag_4state_internal[int_st] += 1
            if int_st == "invalid_value":
                self.anomalies.add(
                    check_name=self.name, severity="warning", category="invalid_special_flag_value",
                    exchange=ex_name, date_utc=self.state.date_utc, symbol=sym_st.symbol,
                    channel=sym_st.trade_channel, window_id=window_id,
                    start_wall_ns=wall_ns, end_wall_ns=wall_ns, duration_ms=0.0,
                    root_cause_status="confirmed",
                    summary=f"Invalid Gate is_internal flag value on trade_id={raw_trade_id}",
                    evidence={"field": "is_internal", "trade_id": raw_trade_id},
                )
        elif ex_name == BYBIT:
            ts.flag_4state_bt[bt_st] += 1
            ts.flag_4state_rpi[rpi_st] += 1
            if bt_st == "invalid_value" or rpi_st == "invalid_value":
                self.anomalies.add(
                    check_name=self.name, severity="warning", category="invalid_special_flag_value",
                    exchange=ex_name, date_utc=self.state.date_utc, symbol=sym_st.symbol,
                    channel=sym_st.trade_channel, window_id=window_id,
                    start_wall_ns=wall_ns, end_wall_ns=wall_ns, duration_ms=0.0,
                    root_cause_status="confirmed",
                    summary=f"Invalid Bybit BT/RPI flag value on trade_id={raw_trade_id} (BT={bt_st}, RPI={rpi_st})",
                    evidence={"BT_state": bt_st, "RPI_state": rpi_st, "trade_id": raw_trade_id},
                )
        elif ex_name == BITGET:
            ts.flag_4state_rpi[rpi_st] += 1
            if rpi_st == "invalid_value":
                self.anomalies.add(
                    check_name=self.name, severity="warning", category="invalid_special_flag_value",
                    exchange=ex_name, date_utc=self.state.date_utc, symbol=sym_st.symbol,
                    channel=sym_st.trade_channel, window_id=window_id,
                    start_wall_ns=wall_ns, end_wall_ns=wall_ns, duration_ms=0.0,
                    root_cause_status="confirmed",
                    summary=f"Invalid Bitget isRPI flag value on trade_id={raw_trade_id}",
                    evidence={"field": "isRPI", "trade_id": raw_trade_id},
                )

        if is_internal:
            ts.internal_count += 1
            ts.internal_notional += notional

    def finalize(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        ex_name = self.state.exchange
        flag_specs = PROTOCOL_SPECIAL_FLAG_SPECS.get(ex_name) or {}

        # Materialize ALL remaining unresolved gaps (both trade_id and Binance agg_raw_fl_id) losslessly!
        final_gap_records: list[TradeGapRecord] = []
        for s in ALL_SYMBOLS:
            ts = self.syms[s]
            for g in ts.open_gaps:
                final_gap_records.append(
                    TradeGapRecord(
                        exchange=ex_name,
                        date_utc=self.state.date_utc,
                        symbol=s,
                        window_id=str(g["window_id"]),
                        left_id=int(g["left_id"]),
                        right_id=int(g["right_id"]),
                        missing_slots=int(g["hi"] - g["lo"] + 1),
                        left_wall_ns=int(g["left_wall_ns"]),
                        right_wall_ns=int(g["right_wall_ns"]),
                        left_exch_ns=g["left_exch_ns"],
                        right_exch_ns=g["right_exch_ns"],
                        near_conn_event=bool(g["near_conn_event"]),
                        conn_id=str(g["conn_id"]),
                        left_price=g["left_price"],
                        right_price=g["right_price"],
                        left_qty=g["left_qty"],
                        right_qty=g["right_qty"],
                        gap_status="final_missing",
                        id_kind="trade_id",
                    )
                )
            for g in ts.agg_fl_open_gaps:
                final_gap_records.append(
                    TradeGapRecord(
                        exchange=ex_name,
                        date_utc=self.state.date_utc,
                        symbol=s,
                        window_id=str(g["window_id"]),
                        left_id=int(g["left_id"]),
                        right_id=int(g["right_id"]),
                        missing_slots=int(g["hi"] - g["lo"] + 1),
                        left_wall_ns=int(g["left_wall_ns"]),
                        right_wall_ns=int(g["right_wall_ns"]),
                        left_exch_ns=g["left_exch_ns"],
                        right_exch_ns=g["right_exch_ns"],
                        near_conn_event=bool(g["near_conn_event"]),
                        conn_id=str(g["conn_id"]),
                        left_price=g["left_price"],
                        right_price=g["right_price"],
                        left_qty=g["left_qty"],
                        right_qty=g["right_qty"],
                        gap_status="final_missing",
                        id_kind="agg_raw_fl_id",
                    )
                )
        self.anomalies.set_final_trade_gaps(final_gap_records)

        for s in ALL_SYMBOLS:
            ts = self.syms[s]
            tot_n = max(1, ts.total_new)
            tot_val = max(1e-9, ts.total_notional)
            rpi_bbo_den = max(1, ts.rpi_inside_bbo + ts.rpi_at_touch + ts.rpi_outside_bbo)
            hourly_rpi_pct = {
                f"{h:02d}": round(100.0 * ts.hourly_rpi_count[h] / ts.hourly_total_count[h], 3)
                for h in range(24)
                if ts.hourly_total_count[h] > 0 and ts.hourly_rpi_count[h] > 0
            }
            flag_4state_out: dict[str, dict[str, int]] = {}
            if ex_name == GATE:
                flag_4state_out["is_internal"] = dict(ts.flag_4state_internal)
            elif ex_name == BYBIT:
                flag_4state_out["BT"] = dict(ts.flag_4state_bt)
                flag_4state_out["RPI"] = dict(ts.flag_4state_rpi)
            elif ex_name == BITGET:
                flag_4state_out["isRPI"] = dict(ts.flag_4state_rpi)

            final_gap_events = len(ts.open_gaps)
            final_missing_slots = sum(int(g["hi"] - g["lo"] + 1) for g in ts.open_gaps)
            final_near_conn = sum(1 for g in ts.open_gaps if g["near_conn_event"])

            agg_fl_final_events = len(ts.agg_fl_open_gaps)
            agg_fl_final_missing = sum(int(g["hi"] - g["lo"] + 1) for g in ts.agg_fl_open_gaps)

            id_cont: dict[str, Any] = {
                "exact_integer_id_venue": self._exact_seq_ids,
                "id_non_monotonic": ts.id_non_monotonic,
                # Backward-compatible aliases equal final unresolved gaps
                "id_gap_events": final_gap_events,
                "id_gap_missing_slots": final_missing_slots,
                "id_gap_near_conn_events": final_near_conn,
                # Explicit transient vs late-reconciled vs final-missing breakdown (Review Item 2)
                "transient_id_gap_events": ts.transient_id_gap_events,
                "transient_id_missing_slots": ts.transient_id_missing_slots,
                "transient_id_gap_near_conn_events": ts.transient_id_gap_near_conn,
                "late_reconciled_slots": ts.late_reconciled_slots,
                "late_fully_reconciled_events": ts.late_fully_reconciled_events,
                "final_missing_gap_events": final_gap_events,
                "final_missing_slots": final_missing_slots,
                "exch_ts_regressions": ts.exch_ts_regressions,
            }
            if ex_name == BINANCE:
                id_cont["binance_agg_fl_integrity"] = {
                    "agg_fl_checked_count": ts.agg_fl_checked_count,
                    "agg_raw_trades_total": ts.agg_raw_trades_total,
                    "agg_fl_invalid_ranges": ts.agg_fl_invalid_ranges,
                    "agg_fl_overlaps": ts.agg_fl_overlaps,
                    "agg_fl_transient_gap_events": ts.agg_fl_transient_gap_events,
                    "agg_fl_transient_missing_raw_ids": ts.agg_fl_transient_missing_raw_ids,
                    "agg_fl_late_reconciled_raw_ids": ts.agg_fl_late_reconciled_raw_ids,
                    "agg_fl_late_fully_reconciled_events": ts.agg_fl_late_fully_reconciled_events,
                    "agg_fl_gap_events": agg_fl_final_events,
                    "agg_fl_missing_raw_ids": agg_fl_final_missing,
                }

            out[s] = {
                "total_valid_trades": ts.total_new,
                "total_notional_usdt": round(ts.total_notional, 2),
                "dedup_summary": {
                    "dup_handover": ts.dup_handover,
                    "dup_same_conn": ts.dup_same_conn,
                    "dup_other_conn_late": ts.dup_other_conn_late,
                    "dup_conflict": ts.dup_conflict,
                    "invalid_trades": ts.invalid_trades,
                },
                "id_continuity": id_cont,
                "special_trades": {
                    "rpi_count": ts.rpi_count,
                    "rpi_count_ratio": round(ts.rpi_count / tot_n, 6) if ts.total_new else 0.0,
                    "rpi_notional_usdt": round(ts.rpi_notional, 2),
                    "rpi_notional_ratio": round(ts.rpi_notional / tot_val, 6) if ts.total_notional > 0 else 0.0,
                    "rpi_buy_count": ts.rpi_buy_count,
                    "rpi_sell_count": ts.rpi_sell_count,
                    "rpi_touch_or_through_maker_count": ts.rpi_touch_or_through_maker_count,
                    "rpi_touch_or_through_maker_notional_usdt": round(ts.rpi_touch_or_through_maker_notional, 2),
                    "rpi_touch_or_through_share_of_all_trades": (
                        round(ts.rpi_touch_or_through_maker_count / tot_n, 6) if ts.total_new else 0.0
                    ),
                    "rpi_vs_bbo": {
                        "inside_spread": ts.rpi_inside_bbo,
                        "at_touch": ts.rpi_at_touch,
                        "outside_bbo": ts.rpi_outside_bbo,
                        "no_valid_bbo": ts.rpi_no_bbo,
                        "inside_or_touch_ratio": (
                            round((ts.rpi_inside_bbo + ts.rpi_at_touch) / rpi_bbo_den, 5)
                            if ts.rpi_count > ts.rpi_no_bbo
                            else None
                        ),
                    },
                    "rpi_vs_l2": {
                        "inside_spread": ts.rpi_inside_l2,
                        "at_touch": ts.rpi_at_touch_l2,
                        "outside_l2": ts.rpi_outside_l2,
                    },
                    "hourly_rpi_pct": hourly_rpi_pct,
                    "bt_count": ts.bt_count,
                    "bt_notional_usdt": round(ts.bt_notional, 2),
                    "internal_count": ts.internal_count,
                    "internal_notional_usdt": round(ts.internal_notional, 2),
                    "flag_4state": flag_4state_out,
                },
            }
        return {
            "protocol_flag_specs": flag_specs,
            "venue_completeness_verification_protocol": dict(VENUE_COMPLETENESS_PROTOCOLS.get(ex_name) or {}),
            "symbols": out,
        }

    def to_checkpoint(self) -> dict[str, Any]:
        return {"syms": {s: ts.to_dict() for s, ts in self.syms.items()}}

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s, sdata in (data.get("syms") or {}).items():
            if s in self.syms:
                self.syms[s].restore(sdata)
