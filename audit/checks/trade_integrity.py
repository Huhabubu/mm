"""Trade integrity, ID-gap indexing, Phase-4 REST sampling, and special-trade (RPI/BT/internal) profiling (D04 & D06).

Capabilities:
  1. Exchange-aware trade ID monotonicity & exact gap indexing:
     - `binance_futures` (`aggTrade.a`) & `gate_futures` (`futures.trades.id`): strict integer
       `tid == max_seen_tid + 1` check (using `max_num_id` so out-of-order frames never fabricate
       false gaps), emitting enriched `TradeGapRecord` entries into `AnomalyIndex` for targeted
       Phase 4 official REST verification.
     - Saves bounded control, delayed, and RPI trade samples (`rest_trade_samples_*.jsonl`) so
       Phase 4 can cross-verify price/size/timestamp against official REST APIs without rescanning.
  2. Special trade profiling (Bitget `isRPI`, Bybit `RPI`/`BT`, Gate `is_internal`):
     - Counts, notional USDT, volume share, buy/sell breakdown, hourly (24-bucket) distribution,
       price position relative to active BBO and L2, and `touch_or_through_maker` quantification
       (RPI buy at >= ask or RPI sell at <= bid — directly measuring passive maker fill inflation
       in `hftbacktest` when `TRADE_FLAG_RPI` in `ival` is ignored by the matching engine).
"""
from __future__ import annotations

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


def _empty_4state() -> dict[str, int]:
    return {k: 0 for k in SPECIAL_FLAG_STATES}


class _TradeIntegritySymbolState:
    __slots__ = (
        "total_new", "total_notional",
        "max_num_id", "prev_wall_ns", "prev_exch_ns", "prev_conn_id", "prev_price", "prev_qty",
        "id_non_monotonic", "id_gap_events", "id_gap_missing_slots", "id_gap_near_conn",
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
        self.prev_wall_ns: int | None = None
        self.prev_exch_ns: int | None = None
        self.prev_conn_id = ""
        self.prev_price: float | None = None
        self.prev_qty: float | None = None
        self.id_non_monotonic = 0
        self.id_gap_events = 0
        self.id_gap_missing_slots = 0
        self.id_gap_near_conn = 0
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
                elif k in ("flag_4state_internal", "flag_4state_bt", "flag_4state_rpi"):
                    base = _empty_4state()
                    for sk in SPECIAL_FLAG_STATES:
                        base[sk] = int((v or {}).get(sk, 0))
                    setattr(self, k, base)
                else:
                    setattr(self, k, v)


class TradeIntegrityCheck(BaseAuditCheck):
    """Tracks trade ID continuity/gaps, REST verification samples, and special-trade profiles."""

    name = "trade_integrity"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.syms = {s: _TradeIntegritySymbolState() for s in ALL_SYMBOLS}
        self._exact_seq_ids = state.exchange in EXACT_SEQ_ID_EXCHANGES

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

        # Preserve compact control/delayed/rpi trade samples for Phase 4 official REST verification
        lat_ms = (wall_ns - exch_ts_ns) / MS if (exch_ts_ns is not None and exch_ts_ns > 0) else None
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

        # Numeric ID monotonicity & gap check (track max_num_id so out-of-order IDs never fabricate gaps)
        num_id: int | None = None
        if raw_trade_id and raw_trade_id.isdigit():
            num_id = int(raw_trade_id)
        if num_id is not None:
            if ts.max_num_id is not None:
                if num_id <= ts.max_num_id:
                    ts.id_non_monotonic += 1
                else:
                    if self._exact_seq_ids and num_id > ts.max_num_id + 1:
                        missing = num_id - ts.max_num_id - 1
                        ts.id_gap_events += 1
                        ts.id_gap_missing_slots += missing
                        near_conn = any(
                            abs(wall_ns - ev_ns) <= TRADE_OVERLAP_NS
                            or (ts.prev_wall_ns is not None and ts.prev_wall_ns <= ev_ns <= wall_ns)
                            for ev_ns in sym_st.recent_conn_event_ns[-8:]
                        )
                        if near_conn:
                            ts.id_gap_near_conn += 1
                        self.anomalies.add_trade_gap(
                            TradeGapRecord(
                                exchange=self.state.exchange,
                                date_utc=self.state.date_utc,
                                symbol=sym_st.symbol,
                                window_id=window_id,
                                left_id=ts.max_num_id,
                                right_id=num_id,
                                missing_slots=missing,
                                left_wall_ns=ts.prev_wall_ns or wall_ns,
                                right_wall_ns=wall_ns,
                                left_exch_ns=ts.prev_exch_ns,
                                right_exch_ns=exch_ts_ns,
                                near_conn_event=near_conn,
                                conn_id=conn_key[1],
                                left_price=ts.prev_price,
                                right_price=price,
                                left_qty=ts.prev_qty,
                                right_qty=qty,
                            )
                        )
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
                                start_wall_ns=ts.prev_wall_ns or wall_ns,
                                end_wall_ns=wall_ns,
                                duration_ms=((wall_ns - (ts.prev_wall_ns or wall_ns)) / 1_000_000.0),
                                root_cause_status="unconfirmed",
                                summary=f"Trade ID jumped {ts.max_num_id} -> {num_id} ({missing} slots, near_conn={near_conn})",
                                evidence={
                                    "left_id": ts.max_num_id,
                                    "right_id": num_id,
                                    "missing_slots": missing,
                                    "near_conn_event": near_conn,
                                },
                            )
                    ts.max_num_id = num_id
            else:
                ts.max_num_id = num_id

        ts.prev_wall_ns = wall_ns
        if exch_ts_ns is not None:
            ts.prev_exch_ns = exch_ts_ns
        ts.prev_conn_id = conn_key[1]
        ts.prev_price = price
        ts.prev_qty = qty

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
                # Direct hftbacktest fill-inflation trigger: buy trade >= ask or sell trade <= bid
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
        # 4-state special trade flag accounting (absent / explicit_false / explicit_true / invalid_value)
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
                "id_continuity": {
                    "exact_integer_id_venue": self._exact_seq_ids,
                    "id_non_monotonic": ts.id_non_monotonic,
                    "id_gap_events": ts.id_gap_events,
                    "id_gap_missing_slots": ts.id_gap_missing_slots,
                    "id_gap_near_conn_events": ts.id_gap_near_conn,
                    "exch_ts_regressions": ts.exch_ts_regressions,
                },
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
        return {"protocol_flag_specs": flag_specs, "symbols": out}

    def to_checkpoint(self) -> dict[str, Any]:
        return {"syms": {s: ts.to_dict() for s, ts in self.syms.items()}}

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s, sdata in (data.get("syms") or {}).items():
            if s in self.syms:
                self.syms[s].restore(sdata)
