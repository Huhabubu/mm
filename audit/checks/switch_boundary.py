"""Switch/failover millisecond window profiler, cross-day stitching verifier, and missing-anchor META recorder (D08).

Addresses:
  1. Cross-day stitching (`11-23->11-24` Binance, `11-24->11-25` Bybit):
     Reports `cross_day_rx_seq_continuous`, whether seeded prior-day book & sequence
     chained cleanly into day D+1, and exact top-1/5/10 orderbook diff + switch gap ms
     when the first day-(D+1) snapshot arrived.
  2. Planned rotation & unplanned failover millisecond windows across ALL 3 channels:
     Quantifies BBO mid jump (bps), L2 recovery duration (ms) & top-1 mid jump, and
     trade-ID jumps across every `SWITCH` / `GAP_START` window to support concrete
     backtest exclusion rules.
  3. Long `depth_unavailable_unplanned` (>= 5s or unclosed at day end) META timelines:
     Records the surrounding collector META event sequence (e.g., Binance `11-25 10:46Z` BTC,
     `11-26 03:14Z` SOL, `11-26 12:00Z` BTC) in `AnomalyIndex`.
"""
from __future__ import annotations

from collections import Counter
from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.checks import BaseAuditCheck
from audit.shared_state import (
    SharedExchangeState,
    SharedSymbolState,
    classify_collector_planned_event,
)
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, MS


class SwitchBoundaryCheck(BaseAuditCheck):
    """Profiles switch windows (BBO/L2/Trade), cross-day stitching accuracy, and missing-anchor META sequences."""

    name = "switch_boundary"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self._pending_bbo_switch: dict[str, dict[str, Any]] = {}
        self._pending_l2_switch: dict[str, dict[str, Any]] = {}
        self._pending_trade_switch: dict[str, dict[str, Any]] = {}
        self._last_trade_id: dict[str, int | None] = {s: None for s in ALL_SYMBOLS}
        self.switch_window_records: list[dict[str, Any]] = []
        self._open_unavail_meta_capture: dict[str, dict[str, Any]] = {}
        self.planned_event_counts: Counter[str] = Counter()
        self.unplanned_event_counts: Counter[str] = Counter()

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
        if event_name in ("SWITCH", "DEPTH_UNAVAILABLE", "STANDBY_DISCONNECT", "ROTATION_DEFERRED", "GAP_START", "LOCAL_LOSS"):
            is_pl, ev_cls = classify_collector_planned_event(event_name, obj)
            if is_pl:
                self.planned_event_counts[ev_cls] += 1
            else:
                self.unplanned_event_counts[ev_cls] += 1

        if event_name in ("SWITCH", "GAP_START"):
            planned = classify_collector_planned_event(event_name, obj)[0] if event_name == "SWITCH" else False
            reason = str(obj.get("reason") or event_name.lower())
            for sym in ALL_SYMBOLS:
                snap = pre_snapshots.get(sym) or {}
                if "bbo" in roles and sym not in self._pending_bbo_switch:
                    pre_bid = float(snap.get("bbo_bid", 0.0))
                    pre_ask = float(snap.get("bbo_ask", 0.0))
                    pre_mid = 0.5 * (pre_bid + pre_ask) if (snap.get("bbo_valid") and pre_bid > 0 and pre_ask > 0) else None
                    self._pending_bbo_switch[sym] = {
                        "event": event_name, "planned": planned, "reason": reason,
                        "start_wall_ns": wall_ns, "window_id": window_id, "pre_mid": pre_mid,
                    }
                if "l2" in roles and sym not in self._pending_l2_switch:
                    bk = self.state.symbols[sym].book
                    pre_l2_mid = (
                        0.5 * (bk.best_bid + bk.best_ask)
                        if (snap.get("depth_valid") and bk.best_bid > 0 and bk.best_ask > 0)
                        else None
                    )
                    self._pending_l2_switch[sym] = {
                        "event": event_name, "planned": planned, "reason": reason,
                        "start_wall_ns": wall_ns, "window_id": window_id, "pre_l2_mid": pre_l2_mid,
                    }
                if "trade" in roles and sym not in self._pending_trade_switch:
                    self._pending_trade_switch[sym] = {
                        "event": event_name, "planned": planned, "reason": reason,
                        "start_wall_ns": wall_ns, "window_id": window_id,
                        "pre_trade_id": self._last_trade_id[sym],
                    }

        if event_name in ("GAP_START", "DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            planned = classify_collector_planned_event(event_name, obj)[0] if event_name == "DEPTH_UNAVAILABLE" else False
            if not planned:
                targets = (
                    list(pre_snapshots.get("__depth_targets__") or ())
                    if event_name != "GAP_START"
                    else (list(ALL_SYMBOLS) if "l2" in roles else [])
                )
                for sym in targets:
                    if sym not in self._open_unavail_meta_capture:
                        self._open_unavail_meta_capture[sym] = {
                            "start_wall_ns": wall_ns,
                            "window_id": window_id,
                            "trigger_event": event_name,
                            "reason": str(obj.get("reason") or event_name.lower()),
                            "meta_before": list(self.state.meta_ring)[-15:],
                            "meta_during": [],
                        }

        if self._open_unavail_meta_capture:
            entry = {
                "wall_ns": wall_ns,
                "event": event_name,
                "endpoint": endpoint,
                "conn": conn,
                "symbol": obj.get("symbol"),
                "reason": str(obj.get("reason") or "")[:120],
            }
            for cap in self._open_unavail_meta_capture.values():
                if len(cap["meta_during"]) < 40:
                    cap["meta_during"].append(entry)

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
        if not bbo_ok or sym_st.bbo_gap_open:
            return
        pend = self._pending_bbo_switch.pop(sym_st.symbol, None)
        if pend is None:
            return
        post_mid = 0.5 * (bid_px + ask_px)
        pre_mid = pend.get("pre_mid")
        mid_jump_bps = (
            round(abs(post_mid - pre_mid) / pre_mid * 10000.0, 4)
            if (pre_mid is not None and pre_mid > 0)
            else None
        )
        dur_ms = round(max(0.0, (wall_ns - pend["start_wall_ns"]) / MS), 4)
        if len(self.switch_window_records) < 3000:
            self.switch_window_records.append({
                "role": "bbo",
                "symbol": sym_st.symbol,
                "event": pend["event"],
                "planned": pend["planned"],
                "reason": pend["reason"],
                "window_id": pend["window_id"],
                "start_wall_ns": pend["start_wall_ns"],
                "end_wall_ns": wall_ns,
                "duration_ms": dur_ms,
                "mid_jump_bps": mid_jump_bps,
            })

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
        if sym_st.depth_valid and outcome["book_ok"]:
            pend_l2 = self._pending_l2_switch.pop(sym_st.symbol, None)
            if pend_l2 is not None:
                bk = sym_st.book
                post_mid = 0.5 * (bk.best_bid + bk.best_ask)
                pre_mid = pend_l2.get("pre_l2_mid")
                mid_jump_bps = (
                    round(abs(post_mid - pre_mid) / pre_mid * 10000.0, 4)
                    if (pre_mid is not None and pre_mid > 0)
                    else None
                )
                dur_ms = round(max(0.0, (wall_ns - pend_l2["start_wall_ns"]) / MS), 4)
                if len(self.switch_window_records) < 3000:
                    self.switch_window_records.append({
                        "role": "l2",
                        "symbol": sym_st.symbol,
                        "event": pend_l2["event"],
                        "planned": pend_l2["planned"],
                        "reason": pend_l2["reason"],
                        "window_id": pend_l2["window_id"],
                        "start_wall_ns": pend_l2["start_wall_ns"],
                        "end_wall_ns": wall_ns,
                        "duration_ms": dur_ms,
                        "mid_jump_bps": mid_jump_bps,
                        "recovered_via_snapshot": is_snapshot,
                    })

        if is_snapshot and outcome["book_ok"]:
            cap = self._open_unavail_meta_capture.pop(sym_st.symbol, None)
            if cap is not None:
                dur_ms = max(0.0, (wall_ns - cap["start_wall_ns"]) / MS)
                if dur_ms >= 5000.0:
                    self.anomalies.add(
                        check_name=self.name,
                        severity="error",
                        category="long_depth_unavail_meta_timeline",
                        exchange=self.state.exchange,
                        date_utc=self.state.date_utc,
                        symbol=sym_st.symbol,
                        channel=sym_st.l2_channel,
                        window_id=cap["window_id"],
                        start_wall_ns=cap["start_wall_ns"],
                        end_wall_ns=wall_ns,
                        duration_ms=dur_ms,
                        root_cause_status="unconfirmed",
                        summary=f"Unplanned depth_unavailable lasted {dur_ms:.1f}ms ({cap['reason']}); META timeline captured",
                        evidence={
                            "trigger_event": cap["trigger_event"],
                            "reason": cap["reason"],
                            "meta_before": cap["meta_before"],
                            "meta_during": cap["meta_during"],
                            "recovered_at_window": window_id,
                        },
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
        from scripts.tokyo_l2_raw_audit import BINANCE, GATE
        exact_seq_ids = self.state.exchange in (BINANCE, GATE)
        num_id = int(raw_trade_id) if (exact_seq_ids and raw_trade_id and raw_trade_id.isdigit()) else None
        pend = self._pending_trade_switch.pop(sym_st.symbol, None)
        if pend is not None:
            pre_tid = pend.get("pre_trade_id")
            id_delta = (num_id - pre_tid - 1) if (num_id is not None and pre_tid is not None and num_id > pre_tid) else None
            dur_ms = round(max(0.0, (wall_ns - pend["start_wall_ns"]) / MS), 4)
            if len(self.switch_window_records) < 3000:
                self.switch_window_records.append({
                    "role": "trade",
                    "symbol": sym_st.symbol,
                    "event": pend["event"],
                    "planned": pend["planned"],
                    "reason": pend["reason"],
                    "window_id": pend["window_id"],
                    "start_wall_ns": pend["start_wall_ns"],
                    "end_wall_ns": wall_ns,
                    "duration_ms": dur_ms,
                    "trade_id_skipped_slots": id_delta,
                })
        if num_id is not None:
            if self._last_trade_id[sym_st.symbol] is None or num_id > self._last_trade_id[sym_st.symbol]:
                self._last_trade_id[sym_st.symbol] = num_id

    def finalize(self) -> dict[str, Any]:
        end_ns = self.state.effective_scan_end_ns()
        for sym, cap in list(self._open_unavail_meta_capture.items()):
            dur_ms = max(0.0, (end_ns - cap["start_wall_ns"]) / MS)
            if dur_ms >= 5000.0:
                self.anomalies.add(
                    check_name=self.name,
                    severity="critical",
                    category="unclosed_depth_unavail_meta_timeline",
                    exchange=self.state.exchange,
                    date_utc=self.state.date_utc,
                    symbol=sym,
                    channel=self.state.symbols[sym].l2_channel,
                    window_id=cap["window_id"],
                    start_wall_ns=cap["start_wall_ns"],
                    end_wall_ns=end_ns,
                    duration_ms=dur_ms,
                    root_cause_status="unconfirmed",
                    summary=f"Unplanned depth_unavailable unclosed at SCAN_END ({dur_ms:.1f}ms, {cap['reason']})",
                    evidence={
                        "trigger_event": cap["trigger_event"],
                        "reason": cap["reason"],
                        "meta_before": cap["meta_before"],
                        "meta_during": cap["meta_during"],
                    },
                )

        stitch_summary: dict[str, Any] = {
            "__exchange_rx_seq__": {
                "seed_prior_date": self.state.seed_prior_date,
                "cross_day_rx_seq_continuous": self.state.cross_day_rx_seq_continuous,
                "cross_day_rx_seq_delta": self.state.cross_day_rx_seq_delta,
            }
        }
        for s in ALL_SYMBOLS:
            st = self.state.symbols[s]
            stitch_summary[s] = {
                "seeded_from_prior_day": st.seeded_from_prior_day,
                "seed_prior_date": st.seed_prior_date,
                "first_delta_checked": st.seed_first_delta_checked,
                "first_delta_chained": st.seed_first_delta_chained,
                "deltas_applied_before_first_snapshot": st.seed_deltas_applied,
                "chain_breaks_before_first_snapshot": st.seed_chain_breaks,
                "first_snapshot_book_diff": st.seed_first_snapshot_diff,
            }

        def _agg_mid(rows: list[dict[str, Any]]) -> dict[str, Any]:
            if not rows:
                return {"count": 0}
            durs = [r["duration_ms"] for r in rows]
            jumps = [r["mid_jump_bps"] for r in rows if r.get("mid_jump_bps") is not None]
            return {
                "count": len(rows),
                "max_duration_ms": round(max(durs), 4),
                "max_mid_jump_bps": round(max(jumps), 4) if jumps else None,
                "nonzero_mid_jump_count": sum(1 for j in jumps if j > 0.0),
            }

        def _agg_tr(rows: list[dict[str, Any]]) -> dict[str, Any]:
            if not rows:
                return {"count": 0}
            durs = [r["duration_ms"] for r in rows]
            skips = [r["trade_id_skipped_slots"] for r in rows if r.get("trade_id_skipped_slots") is not None]
            return {
                "count": len(rows),
                "max_duration_ms": round(max(durs), 4),
                "windows_with_trade_id_skip": sum(1 for x in skips if x > 0),
                "total_trade_id_skipped_slots": sum(skips),
            }

        return {
            "cross_day_stitching": stitch_summary,
            "collector_event_classification": {
                "planned_events": dict(sorted(self.planned_event_counts.items())),
                "unplanned_events": dict(sorted(self.unplanned_event_counts.items())),
            },
            "switch_windows_summary": {
                "planned_bbo": _agg_mid([r for r in self.switch_window_records if r["role"] == "bbo" and r["planned"]]),
                "unplanned_bbo": _agg_mid([r for r in self.switch_window_records if r["role"] == "bbo" and not r["planned"]]),
                "planned_l2": _agg_mid([r for r in self.switch_window_records if r["role"] == "l2" and r["planned"]]),
                "unplanned_l2": _agg_mid([r for r in self.switch_window_records if r["role"] == "l2" and not r["planned"]]),
                "planned_trade": _agg_tr([r for r in self.switch_window_records if r["role"] == "trade" and r["planned"]]),
                "unplanned_trade": _agg_tr([r for r in self.switch_window_records if r["role"] == "trade" and not r["planned"]]),
            },
            "switch_window_samples": self.switch_window_records[:200],
        }

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "pending_bbo_switch": dict(self._pending_bbo_switch),
            "pending_l2_switch": dict(self._pending_l2_switch),
            "pending_trade_switch": dict(self._pending_trade_switch),
            "last_trade_id": dict(self._last_trade_id),
            "switch_window_records": list(self.switch_window_records),
            "open_unavail_meta_capture": dict(self._open_unavail_meta_capture),
            "planned_event_counts": dict(self.planned_event_counts),
            "unplanned_event_counts": dict(self.unplanned_event_counts),
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        self._pending_bbo_switch = dict(data.get("pending_bbo_switch") or {})
        self._pending_l2_switch = dict(data.get("pending_l2_switch") or {})
        self._pending_trade_switch = dict(data.get("pending_trade_switch") or {})
        self._last_trade_id = {s: (data.get("last_trade_id") or {}).get(s) for s in ALL_SYMBOLS}
        self.switch_window_records = list(data.get("switch_window_records") or ())
        self._open_unavail_meta_capture = dict(data.get("open_unavail_meta_capture") or {})
        self.planned_event_counts = Counter({str(k): int(v) for k, v in (data.get("planned_event_counts") or {}).items()})
        self.unplanned_event_counts = Counter({str(k): int(v) for k, v in (data.get("unplanned_event_counts") or {}).items()})
