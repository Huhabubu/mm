"""Single-pass unified streaming reader, parser, and dispatcher for Tokyo L2 `.tsv.zst` archives.

Performs ONE streaming read, ONE SHA-256 hash pass, ONE zstd decompression, and
ONE JSON parse (`orjson.loads` when available) per line, updates `SharedExchangeState`
once in strict chronological order, and dispatches to only the check modules that
subscribe to each event type.
"""
from __future__ import annotations

import hashlib
import io
import math
from pathlib import Path
import time
from typing import Any

import zstandard as zstd

from audit.checks import BaseAuditCheck
from audit.shared_state import (
    SharedExchangeState,
    SharedSymbolState,
    classify_collector_planned_event,
    classify_flag_4state,
)
from scripts.tokyo_l2_raw_audit import (
    ALL_SYMBOLS,
    BINANCE,
    BITGET,
    BYBIT,
    GATE,
    JSON_BACKEND,
    MS,
    _SYM_LOOKUP,
    _loads_bytes,
    norm_base_symbol,
)

_INF = math.inf


class UnifiedStreamReader:
    """Single-pass streaming partition scanner updating shared state & active check hooks."""

    def __init__(
        self,
        state: SharedExchangeState,
        checks: list[BaseAuditCheck],
        anomalies: Any | None = None,
    ) -> None:
        self.state = state
        self.checks = list(checks)
        self.anomalies = anomalies
        # Pre-bind ONLY overridden hooks so unsubscribed checks add zero per-message cost
        self._meta_hooks = tuple(
            c.on_meta for c in self.checks if type(c).on_meta is not BaseAuditCheck.on_meta
        )
        self._bbo_hooks = tuple(
            c.on_bbo for c in self.checks if type(c).on_bbo is not BaseAuditCheck.on_bbo
        )
        self._depth_hooks = tuple(
            c.on_depth for c in self.checks if type(c).on_depth is not BaseAuditCheck.on_depth
        )
        self._trade_hooks = tuple(
            c.on_trade for c in self.checks if type(c).on_trade is not BaseAuditCheck.on_trade
        )
        self._part_end_hooks = tuple(
            c.on_partition_end
            for c in self.checks
            if type(c).on_partition_end is not BaseAuditCheck.on_partition_end
        )

    def _emit_core_anomaly(
        self,
        *,
        severity: str,
        category: str,
        symbol: str,
        channel: str,
        window_id: str,
        wall_ns: int,
        summary: str,
        evidence: dict[str, Any] | None = None,
    ) -> None:
        if self.anomalies is not None:
            self.anomalies.add(
                check_name="core_stream",
                severity=severity,
                category=category,
                exchange=self.state.exchange,
                date_utc=self.state.date_utc,
                symbol=symbol,
                channel=channel,
                window_id=window_id,
                start_wall_ns=wall_ns,
                end_wall_ns=wall_ns,
                duration_ms=0.0,
                root_cause_status="unconfirmed",
                summary=summary,
                evidence=evidence,
            )

    def _snapshot_symbol_pre(self, sym_st: SharedSymbolState) -> dict[str, Any]:
        bk = sym_st.book
        return {
            "bbo_valid": sym_st.bbo_valid,
            "bbo_bid": sym_st.bbo_bid,
            "bbo_ask": sym_st.bbo_ask,
            "bbo_last_valid_ns": sym_st.bbo_last_valid_ns,
            "depth_valid": sym_st.depth_valid,
            "depth_last_valid_ns": sym_st.depth_last_valid_ns,
            "depth_notionals": (
                bk.bid_notional_1, bk.bid_notional_5, bk.bid_notional_10,
                bk.ask_notional_1, bk.ask_notional_5, bk.ask_notional_10,
            ),
        }

    def _process_bbo(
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
        seq: int | None = None,
    ) -> None:
        sym_st.bbo_unverified_open = False
        seq_regression = False
        if seq is not None:
            if sym_st.bbo_seq_prev is not None and seq < sym_st.bbo_seq_prev:
                seq_regression = True
            sym_st.bbo_seq_prev = seq

        prev_valid = sym_st.bbo_valid
        prev_bid = sym_st.bbo_bid
        prev_ask = sym_st.bbo_ask
        prev_valid_ns = sym_st.bbo_last_valid_ns

        invalid_px_qty = not (
            0.0 < bid_px < _INF
            and 0.0 < ask_px < _INF
            and 0.0 <= bid_qty < _INF
            and 0.0 <= ask_qty < _INF
        )
        crossed = False
        bbo_ok = False
        if invalid_px_qty:
            sym_st.core_bbo_invalid += 1
            sym_st.bbo_valid = False
            sym_st.bbo_last_valid_ns = None
            self._emit_core_anomaly(
                severity="error", category="bbo_invalid_px_qty",
                symbol=sym_st.symbol, channel=sym_st.bbo_channel, window_id=window_id,
                wall_ns=wall_ns, summary=f"Invalid BBO px/qty: bid={bid_px}({bid_qty}) ask={ask_px}({ask_qty})",
            )
        elif bid_px >= ask_px:
            crossed = True
            sym_st.core_bbo_crossed += 1
            sym_st.bbo_valid = False
            sym_st.bbo_last_valid_ns = None
            self._emit_core_anomaly(
                severity="error", category="bbo_crossed",
                symbol=sym_st.symbol, channel=sym_st.bbo_channel, window_id=window_id,
                wall_ns=wall_ns, summary=f"Crossed BBO: bid={bid_px} >= ask={ask_px}",
                evidence={"bid": bid_px, "ask": ask_px},
            )
        else:
            bbo_ok = True
            if not sym_st.bbo_gap_open:
                sym_st.bbo_bid = bid_px
                sym_st.bbo_ask = ask_px
                sym_st.bbo_bid_qty = bid_qty
                sym_st.bbo_ask_qty = ask_qty
                sym_st.bbo_valid = True
                sym_st.bbo_last_valid_ns = wall_ns
                sym_st.bbo_last_exch_ns = exch_ts_ns
                sym_st.record_bbo_ring(exch_ts_ns, wall_ns, bid_px, ask_px, bid_qty, ask_qty)

        for hook in self._bbo_hooks:
            hook(
                sym_st, wall_ns, exch_ts_ns, outer_ts_ns,
                bid_px, bid_qty, ask_px, ask_qty, window_id, seq,
                bbo_ok, crossed, invalid_px_qty, seq_regression,
                prev_valid, prev_bid, prev_ask, prev_valid_ns,
            )

    def _process_depth(
        self,
        sym_st: SharedSymbolState,
        wall_ns: int,
        exch_ts_ns: int | None,
        outer_ts_ns: int | None,
        conn_key: tuple[str, str, int],
        is_snapshot: bool,
        seq: int | None,
        parent: int | None,
        first_u: int | None,
        raw_bids: list | None,
        raw_asks: list | None,
        window_id: str,
        *,
        check_gate_str_sizes: bool = False,
    ) -> None:
        non_dec = 0
        if check_gate_str_sizes:
            for levels in (raw_bids or (), raw_asks or ()):
                for lv in levels:
                    if len(lv) >= 2 and not isinstance(lv[1], str):
                        non_dec += 1
                        break

        bk = sym_st.book
        prev_depth_valid = sym_st.depth_valid
        prev_depth_last_valid_ns = sym_st.depth_last_valid_ns
        prev_notionals = (
            bk.bid_notional_1, bk.bid_notional_5, bk.bid_notional_10,
            bk.ask_notional_1, bk.ask_notional_5, bk.ask_notional_10,
        )

        outcome: dict[str, Any] = {
            "non_decimal_size": non_dec,
            "prev_depth_valid": prev_depth_valid,
            "prev_depth_last_valid_ns": prev_depth_last_valid_ns,
            "prev_notionals": prev_notionals,
            "invalid_px": 0,
            "invalid_qty": 0,
            "book_ok": False,
            "crossed": False,
            "initial_unanchored_delta": False,
            "missing_anchor": False,
            "chain_break": False,
            "closed_initial_unverified_span": None,
            "closed_depth_unavail_category": None,
            "opened_depth_unavail_reason": None,
        }

        if is_snapshot:
            # Compare reconstructed book against EVERY incoming snapshot BEFORE overwriting (Review Item 3)
            if sym_st.book.bids and sym_st.book.asks:
                diff = sym_st.compare_book_against_snapshot(
                    raw_bids,
                    raw_asks,
                    snapshot_wall_ns=wall_ns,
                    snapshot_exch_ns=exch_ts_ns,
                    snapshot_seq=seq,
                    window_id=window_id,
                )
                sym_st.record_snapshot_comparison(diff)
                if diff["comparability_status"] == "exact_same_seq" and not diff["exact_full_depth_match"]:
                    self._emit_core_anomaly(
                        severity="error",
                        category="l2_exact_seq_snapshot_mismatch",
                        symbol=sym_st.symbol,
                        channel=sym_st.l2_channel,
                        window_id=window_id,
                        wall_ns=wall_ns,
                        summary=(
                            f"L2 snapshot at exact same seq={seq} mismatched reconstructed book "
                            f"(matched bids={diff['matched_bid_levels_of_k']}/{diff['compared_depth_k']}, "
                            f"asks={diff['matched_ask_levels_of_k']}/{diff['compared_depth_k']})"
                        ),
                        evidence=diff,
                    )
                if sym_st.seeded_from_prior_day and sym_st.seed_first_snapshot_diff is None:
                    sym_st.seed_first_snapshot_diff = diff

            sym_st.depth_conn = conn_key
            sym_st.depth_seq = seq
            sym_st.depth_awaiting_delta = self.state.exchange in (BINANCE, BITGET)
            sym_st.depth_anchored = True
            inv_px, inv_qty = bk.apply(True, raw_bids, raw_asks)
            ok = bk.refresh_top10()
            crossed = (not ok) and bool(bk.bids and bk.asks)
            outcome["invalid_px"] = inv_px
            outcome["invalid_qty"] = inv_qty
            outcome["book_ok"] = ok
            outcome["crossed"] = crossed
            if crossed:
                sym_st.core_l2_crossed += 1
                self._emit_core_anomaly(
                    severity="error", category="l2_crossed",
                    symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                    wall_ns=wall_ns, summary=f"Crossed L2 snapshot: bid={bk.best_bid} >= ask={bk.best_ask}",
                    evidence={"best_bid": bk.best_bid, "best_ask": bk.best_ask, "seq": seq},
                )
            elif ok:
                exceeded, nb, na = sym_st.record_book_depth_bounds()
                if exceeded:
                    self._emit_core_anomaly(
                        severity="warning", category="l2_exceeds_subscribed_depth",
                        symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                        wall_ns=wall_ns,
                        summary=f"L2 snapshot exceeded subscribed depth {sym_st.subscribed_depth} (bids={nb}, asks={na})",
                        evidence={"bid_levels": nb, "ask_levels": na, "subscribed_depth": sym_st.subscribed_depth, "seq": seq},
                    )

            if sym_st.depth_initial_unverified_open_ns is not None:
                s = sym_st.depth_initial_unverified_open_ns
                e = max(s, wall_ns)
                outcome["closed_initial_unverified_span"] = (s, e)
                sym_st.depth_initial_unverified_open_ns = None

            if ok and sym_st.depth_unavail_open_ns is not None:
                cat = "depth_unavailable_planned" if sym_st.depth_unavail_planned else "depth_unavailable_unplanned"
                outcome["closed_depth_unavail_category"] = cat
                sym_st.depth_unavail_open_ns = None
                sym_st.depth_unavail_planned = False
                sym_st.depth_unavail_reason = ""
                sym_st.depth_gap_open = False

            sym_st.depth_unverified_open = False
            sym_st.depth_valid = ok and (sym_st.depth_unavail_open_ns is None)
            sym_st.depth_last_valid_ns = wall_ns if sym_st.depth_valid else None
            sym_st.depth_last_exch_ns = exch_ts_ns if sym_st.depth_valid else None
        else:
            # Delta frame
            if not sym_st.depth_anchored:
                if sym_st.depth_initial_unverified_open_ns is not None:
                    outcome["initial_unanchored_delta"] = True
                    if sym_st.depth_conn is None:
                        sym_st.depth_conn = conn_key
                        sym_st.depth_seq = seq
                    elif sym_st.depth_conn != conn_key:
                        outcome["missing_anchor"] = True
                        sym_st.core_l2_missing_anchor += 1
                        sym_st.depth_conn = conn_key
                        sym_st.depth_seq = seq
                    elif seq is not None and sym_st.depth_seq is not None:
                        ok_seq = sym_st.check_delta_seq(seq, parent, first_u, awaiting_first=False)
                        if not ok_seq:
                            outcome["chain_break"] = True
                            sym_st.core_l2_chain_breaks += 1
                            self._emit_core_anomaly(
                                severity="error", category="l2_chain_break",
                                symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                                wall_ns=wall_ns,
                                summary=f"Pre-snapshot L2 delta chain break: prev_seq={sym_st.depth_seq} -> seq={seq} (parent={parent})",
                                evidence={"prev_seq": sym_st.depth_seq, "seq": seq, "parent": parent, "first_u": first_u},
                            )
                        sym_st.depth_seq = seq
                else:
                    outcome["missing_anchor"] = True
                    sym_st.core_l2_missing_anchor += 1
            elif sym_st.depth_conn != conn_key:
                outcome["missing_anchor"] = True
                sym_st.core_l2_missing_anchor += 1
                outcome["opened_depth_unavail_reason"] = "missing_same_connection_anchor"
                if sym_st.seeded_from_prior_day and sym_st.seed_first_snapshot_diff is None:
                    if not sym_st.seed_first_delta_checked:
                        sym_st.seed_first_delta_checked = True
                        sym_st.seed_first_delta_chained = False
                    sym_st.seed_chain_breaks += 1
                sym_st.depth_valid = False
                sym_st.depth_last_valid_ns = None
                sym_st.depth_anchored = False
                sym_st.depth_seq = None
                if sym_st.depth_unavail_open_ns is None:
                    sym_st.depth_unavail_open_ns = wall_ns
                    sym_st.depth_unavail_planned = False
                    sym_st.depth_unavail_reason = "missing_same_connection_anchor"
                sym_st.depth_gap_open = True
            else:
                seq_ok = True
                if seq is not None and sym_st.depth_seq is not None:
                    seq_ok = sym_st.check_delta_seq(seq, parent, first_u, awaiting_first=sym_st.depth_awaiting_delta)
                if not seq_ok:
                    prev_s = sym_st.depth_seq
                    outcome["chain_break"] = True
                    sym_st.core_l2_chain_breaks += 1
                    outcome["opened_depth_unavail_reason"] = "exchange_update_chain_break"
                    self._emit_core_anomaly(
                        severity="error", category="l2_chain_break",
                        symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                        wall_ns=wall_ns,
                        summary=f"L2 delta chain break: prev_seq={prev_s} -> seq={seq} (parent={parent}, first_u={first_u})",
                        evidence={"prev_seq": prev_s, "seq": seq, "parent": parent, "first_u": first_u},
                    )
                    if sym_st.seeded_from_prior_day and sym_st.seed_first_snapshot_diff is None:
                        if not sym_st.seed_first_delta_checked:
                            sym_st.seed_first_delta_checked = True
                            sym_st.seed_first_delta_chained = False
                        sym_st.seed_chain_breaks += 1
                    sym_st.depth_valid = False
                    sym_st.depth_last_valid_ns = None
                    sym_st.depth_anchored = False
                    sym_st.depth_seq = None
                    if sym_st.depth_unavail_open_ns is None:
                        sym_st.depth_unavail_open_ns = wall_ns
                        sym_st.depth_unavail_planned = False
                        sym_st.depth_unavail_reason = "exchange_update_chain_break"
                    sym_st.depth_gap_open = True
                else:
                    if seq is not None:
                        sym_st.depth_seq = seq
                        sym_st.depth_awaiting_delta = False
                    if sym_st.seeded_from_prior_day and sym_st.seed_first_snapshot_diff is None:
                        if not sym_st.seed_first_delta_checked:
                            sym_st.seed_first_delta_checked = True
                            sym_st.seed_first_delta_chained = True
                        sym_st.seed_deltas_applied += 1
                        sym_st.stitched_last_delta_wall_ns = wall_ns
                    inv_px, inv_qty = bk.apply(False, raw_bids, raw_asks)
                    ok = bk.refresh_top10()
                    crossed = (not ok) and bool(bk.bids and bk.asks)
                    outcome["invalid_px"] = inv_px
                    outcome["invalid_qty"] = inv_qty
                    outcome["book_ok"] = ok
                    outcome["crossed"] = crossed
                    if crossed:
                        sym_st.core_l2_crossed += 1
                        self._emit_core_anomaly(
                            severity="error", category="l2_crossed",
                            symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                            wall_ns=wall_ns, summary=f"Crossed L2 book after delta: bid={bk.best_bid} >= ask={bk.best_ask}",
                            evidence={"best_bid": bk.best_bid, "best_ask": bk.best_ask, "seq": seq},
                        )
                    elif not ok:
                        sym_st.core_l2_depth_collapse += 1
                        self._emit_core_anomaly(
                            severity="warning", category="l2_empty_side",
                            symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                            wall_ns=wall_ns, summary=f"L2 book empty side after delta (bids={len(bk.bids)}, asks={len(bk.asks)})",
                            evidence={"bid_levels": len(bk.bids), "ask_levels": len(bk.asks), "seq": seq},
                        )
                    else:
                        exceeded, nb, na = sym_st.record_book_depth_bounds()
                        if exceeded:
                            self._emit_core_anomaly(
                                severity="warning", category="l2_exceeds_subscribed_depth",
                                symbol=sym_st.symbol, channel=sym_st.l2_channel, window_id=window_id,
                                wall_ns=wall_ns,
                                summary=f"L2 book exceeded subscribed depth {sym_st.subscribed_depth} after delta (bids={nb}, asks={na})",
                                evidence={"bid_levels": nb, "ask_levels": na, "subscribed_depth": sym_st.subscribed_depth, "seq": seq},
                            )
                    sym_st.depth_valid = ok and (sym_st.depth_unavail_open_ns is None)
                    sym_st.depth_last_valid_ns = wall_ns if sym_st.depth_valid else None
                    sym_st.depth_last_exch_ns = exch_ts_ns if sym_st.depth_valid else None

        for hook in self._depth_hooks:
            hook(sym_st, wall_ns, exch_ts_ns, outer_ts_ns, conn_key, is_snapshot, seq, window_id, outcome)

    def _process_trade(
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
        window_id: str,
        flag_states: tuple[str, str, str] = ("absent", "absent", "absent"),
        agg_fl: tuple[int | None, int | None] = (None, None),
    ) -> None:
        sym_st.trade_unverified_open = False
        sym_st.last_trade_flag_states = flag_states
        sym_st.last_agg_fl = agg_fl
        invalid_trade = not (math.isfinite(price) and math.isfinite(qty) and price > 0.0 and qty > 0.0)
        dedup_status = "invalid"
        if not invalid_trade:
            dedup_status = sym_st.classify_trade_dedup(
                wall_ns, exch_ts_ns, conn_key, dedup_key, price, qty, is_buy, is_internal
            )
        for hook in self._trade_hooks:
            hook(
                sym_st, wall_ns, exch_ts_ns, outer_ts_ns, conn_key,
                dedup_key, raw_trade_id, price, qty,
                is_buy, is_internal, is_bt, is_rpi,
                dedup_status, invalid_trade, window_id,
            )

    def _handle_meta(
        self,
        wall_ns: int,
        boot_id: str,
        conn: str,
        epoch: int,
        obj: dict[str, Any],
        window_id: str,
    ) -> None:
        st = self.state
        ev = str(obj.get("event") or "")
        st.meta_event_counts[ev] += 1
        ep = st.endpoint_of_meta(obj)
        roles = st.affected_roles_for_endpoint(ep)

        st.meta_ring.append({
            "wall_ns": wall_ns,
            "event": ev,
            "endpoint": ep,
            "conn": conn,
            "symbol": obj.get("symbol"),
            "reason": str(obj.get("reason") or "")[:120],
            "window_id": window_id,
        })

        # Binance depth snapshot & bridged delta route directly into unified _process_depth
        if st.exchange == BINANCE and ev in ("REST_SNAPSHOT", "REST_SNAPSHOT_ANCHOR", "DEPTH_BRIDGED_DELTA"):
            key_conn = str(obj.get("conn_id") or conn)
            key_epoch = int(obj["epoch"]) if obj.get("epoch") is not None else epoch
            conn_key = (boot_id, key_conn, key_epoch)
            if ev in ("REST_SNAPSHOT", "REST_SNAPSHOT_ANCHOR"):
                base = norm_base_symbol(obj.get("symbol"))
                if base:
                    snap = obj.get("snapshot") or obj.get("raw") or {}
                    if isinstance(snap, str):
                        snap = _loads_bytes(snap.encode("utf-8"))
                    exch_ms = snap.get("T") or snap.get("E")
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else wall_ns
                    outer_ms = snap.get("E")
                    outer_ns = int(outer_ms) * MS if outer_ms is not None else None
                    self._process_depth(
                        st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key,
                        True, int(snap["lastUpdateId"]), None, None,
                        snap.get("bids") or [], snap.get("asks") or [], window_id,
                    )
                return
            raw_inner = obj.get("raw")
            if isinstance(raw_inner, str):
                raw_inner = _loads_bytes(raw_inner.encode("utf-8"))
            if isinstance(raw_inner, dict):
                data = raw_inner.get("data", raw_inner)
                if data.get("e") == "depthUpdate":
                    base = norm_base_symbol(data.get("s"))
                    if base:
                        exch_ms = data.get("T") or data.get("E")
                        exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                        outer_ms = data.get("E")
                        outer_ns = int(outer_ms) * MS if outer_ms is not None else None
                        self._process_depth(
                            st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key, False,
                            int(data["u"]),
                            int(data["pu"]) if data.get("pu") is not None else None,
                            int(data["U"]) if data.get("U") is not None else None,
                            data.get("b"), data.get("a"), window_id,
                        )
            return

        # Capture pre-event snapshots before mutating shared state
        pre_snapshots: dict[str, dict[str, Any]] = {}
        if ev in ("SWITCH", "GAP_START", "LOCAL_LOSS"):
            for s, sym_st in st.symbols.items():
                pre_snapshots[s] = self._snapshot_symbol_pre(sym_st)
        elif ev in ("DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            base = norm_base_symbol(obj.get("symbol"))
            targets = (base,) if base else ALL_SYMBOLS
            pre_snapshots["__depth_targets__"] = list(targets)
            for s in targets:
                pre_snapshots[s] = self._snapshot_symbol_pre(st.symbols[s])

        # Mutate shared state according to META event
        if ev == "SWITCH":
            for sym_st in st.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st.bbo_valid = False
                    sym_st.bbo_last_valid_ns = None
                    sym_st.bbo_unverified_open = True
                if "l2" in roles:
                    sym_st.depth_unverified_open = True
                if "trade" in roles:
                    sym_st.trade_unverified_open = True
        elif ev == "GAP_START":
            reason = str(obj.get("reason") or "dual_outage")
            if ep not in st.open_dual_gap:
                st.open_dual_gap[ep] = (wall_ns, reason, window_id)
            for sym_st in st.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st.bbo_valid = False
                    sym_st.bbo_last_valid_ns = None
                    sym_st.bbo_gap_open = True
                if "l2" in roles:
                    sym_st.depth_valid = False
                    sym_st.depth_last_valid_ns = None
                    sym_st.depth_anchored = False
                    sym_st.depth_seq = None
                    if sym_st.depth_unavail_open_ns is None:
                        sym_st.depth_unavail_open_ns = wall_ns
                        sym_st.depth_unavail_planned = False
                        sym_st.depth_unavail_reason = f"gap_start:{reason}"
                    sym_st.depth_gap_open = True
                if "trade" in roles:
                    sym_st.trade_gap_open = True
        elif ev == "GAP_END":
            open_g = st.open_dual_gap.pop(ep, None)
            if open_g is not None:
                gs_ns, g_reason, g_win = open_g
                pre_snapshots["__closed_dual_gap__"] = {
                    "exchange": st.exchange, "endpoint": ep, "symbol": "ALL", "channel": "ALL",
                    "category": "dual_conn_gap", "start_wall_ns": gs_ns, "end_wall_ns": max(gs_ns, wall_ns),
                    "duration_ms": round(max(0, wall_ns - gs_ns) / MS, 4),
                    "recovery_known": True, "planned": False,
                    "conn_id": conn, "from_conn": "", "to_conn": str(obj.get("to") or conn),
                    "reason": g_reason, "window_id": g_win,
                }
            for sym_st in st.symbols.values():
                sym_st.recent_conn_event_ns.append(wall_ns)
                if "bbo" in roles:
                    sym_st.bbo_gap_open = False
                    sym_st.bbo_unverified_open = True
                if "trade" in roles:
                    sym_st.trade_gap_open = False
                    sym_st.trade_unverified_open = True
        elif ev == "LOCAL_LOSS":
            reason = str(obj.get("reason") or "local_loss")
            for sym_st in st.symbols.values():
                sym_st.bbo_valid = False
                sym_st.bbo_last_valid_ns = None
                sym_st.bbo_unverified_open = True
                sym_st.depth_valid = False
                sym_st.depth_last_valid_ns = None
                sym_st.depth_anchored = False
                sym_st.depth_seq = None
                if sym_st.depth_unavail_open_ns is None:
                    sym_st.depth_unavail_open_ns = wall_ns
                    sym_st.depth_unavail_planned = False
                    sym_st.depth_unavail_reason = f"local_loss:{reason}"
                sym_st.depth_gap_open = True
                sym_st.trade_unverified_open = True
        elif ev in ("DEPTH_UNAVAILABLE", "SNAPSHOT_BRIDGE_RETRY"):
            planned, _ = classify_collector_planned_event(ev, obj)
            reason = str(obj.get("reason") or ev.lower())
            for s in pre_snapshots.get("__depth_targets__") or ():
                sym_st = st.symbols[s]
                sym_st.depth_valid = False
                sym_st.depth_last_valid_ns = None
                sym_st.depth_anchored = False
                sym_st.depth_seq = None
                if sym_st.depth_unavail_open_ns is None:
                    sym_st.depth_unavail_open_ns = wall_ns
                    sym_st.depth_unavail_planned = planned
                    sym_st.depth_unavail_reason = reason
                sym_st.depth_gap_open = True

        for hook in self._meta_hooks:
            hook(wall_ns, boot_id, conn, epoch, obj, window_id, ev, ep, roles, pre_snapshots)

    def _dispatch_data(
        self,
        wall_ns: int,
        boot_id: str,
        conn: str,
        epoch: int,
        obj: dict[str, Any],
        window_id: str,
    ) -> None:
        st = self.state
        ex = st.exchange

        if ex == BINANCE:
            data = obj.get("data")
            if data is None:
                data = obj
                stream = None
            else:
                stream = obj.get("stream")
                if not isinstance(data, dict):
                    return
            ev_t = data.get("e")
            if ev_t == "bookTicker" or (stream and "@bookTicker" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                exch_ms = data.get("E") or data.get("T")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                outer_ms = data.get("E")
                outer_ns = int(outer_ms) * MS if outer_ms is not None else None
                u_raw = data.get("u")
                self._process_bbo(
                    st.symbols[base], wall_ns, exch_ns, outer_ns,
                    float(data["b"]), float(data["B"]), float(data["a"]), float(data["A"]),
                    window_id, seq=int(u_raw) if u_raw is not None else None,
                )
            elif ev_t == "depthUpdate" or (stream and "@depth" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                sym_st = st.symbols[base]
                u_val = int(data["u"])
                if sym_st.depth_anchored and sym_st.depth_awaiting_delta and sym_st.depth_seq is not None and u_val < sym_st.depth_seq:
                    return
                exch_ms = data.get("T") or data.get("E")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                outer_ms = data.get("E")
                outer_ns = int(outer_ms) * MS if outer_ms is not None else None
                pu_raw = data.get("pu")
                fu_raw = data.get("U")
                self._process_depth(
                    sym_st, wall_ns, exch_ns, outer_ns, (boot_id, conn, epoch), False, u_val,
                    int(pu_raw) if pu_raw is not None else None,
                    int(fu_raw) if fu_raw is not None else None,
                    data.get("b"), data.get("a"), window_id,
                )
            elif ev_t == "aggTrade" or (stream and "@aggTrade" in stream):
                s_raw = data.get("s")
                base = _SYM_LOOKUP.get(s_raw) if s_raw else None
                if base is None:
                    base = norm_base_symbol(s_raw)
                    if not base:
                        return
                exch_ms = data.get("T") or data.get("E")
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                outer_ms = data.get("E")
                outer_ns = int(outer_ms) * MS if outer_ms is not None else None
                raw_s = str(s_raw or base)
                tid_str = str(data["a"])
                f_raw = data.get("f")
                l_raw = data.get("l")
                agg_fl = (
                    int(f_raw) if f_raw is not None else None,
                    int(l_raw) if l_raw is not None else None,
                )
                self._process_trade(
                    st.symbols[base], wall_ns, exch_ns, outer_ns, (boot_id, conn, epoch),
                    f"{raw_s}:{tid_str}", tid_str,
                    float(data["p"]), float(data["q"]),
                    is_buy=not bool(data.get("m", False)),
                    is_internal=False, is_bt=False, is_rpi=False, window_id=window_id,
                    agg_fl=agg_fl,
                )
            return

        conn_key = (boot_id, conn, epoch)

        if ex == GATE:
            ch = obj.get("channel")
            if obj.get("event") != "update":
                return
            res = obj.get("result")
            outer_ms_raw = obj.get("time_ms")
            outer_ns = int(outer_ms_raw) * MS if outer_ms_raw is not None else None
            if ch == "futures.book_ticker" and isinstance(res, dict):
                base = norm_base_symbol(res.get("s"))
                if not base:
                    return
                exch_ms = res.get("t") or outer_ms_raw
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                self._process_bbo(
                    st.symbols[base], wall_ns, exch_ns, outer_ns,
                    float(res["b"]), float(res["B"]), float(res["a"]), float(res["A"]),
                    window_id,
                )
            elif ch == "futures.obu" and isinstance(res, dict):
                s_raw = str(res.get("s") or "")
                base = norm_base_symbol(s_raw)
                if not base:
                    return
                exch_ms = res.get("t") or outer_ms_raw
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                is_snap = bool(res.get("full", False))
                self._process_depth(
                    st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key, is_snap,
                    int(res["u"]) if res.get("u") is not None else None,
                    None if is_snap else (int(res["U"]) if res.get("U") is not None else None),
                    None, res.get("b"), res.get("a"), window_id,
                    check_gate_str_sizes=True,
                )
            elif ch == "futures.trades":
                trades = res if isinstance(res, list) else ([res] if isinstance(res, dict) else ())
                for tr in trades:
                    if not isinstance(tr, dict):
                        continue
                    contract = tr.get("contract")
                    base = norm_base_symbol(contract)
                    if not base:
                        continue
                    exch_ms = tr.get("create_time_ms") or outer_ms_raw
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    sz = float(tr["size"])
                    tid_str = str(tr["id"])
                    is_int, int_st = classify_flag_4state(tr, "is_internal", allow_string_bool=True)
                    self._process_trade(
                        st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key,
                        f"{contract}:{tid_str}", tid_str,
                        float(tr["price"]), abs(sz),
                        is_buy=(sz >= 0.0),
                        is_internal=is_int,
                        is_bt=False, is_rpi=False, window_id=window_id,
                        flag_states=(int_st, "absent", "absent"),
                    )
            return

        if ex == BYBIT:
            topic = obj.get("topic")
            if not topic:
                return
            outer_ms_raw = obj.get("ts")
            outer_ns = int(outer_ms_raw) * MS if outer_ms_raw is not None else None
            if topic.startswith("orderbook.1."):
                data = obj.get("data")
                if not isinstance(data, dict):
                    return
                base = norm_base_symbol(data.get("s") or topic.split(".")[-1])
                if not base:
                    return
                sym_st = st.symbols[base]
                is_snap = obj.get("type") == "snapshot" or data.get("u") == 1
                if is_snap:
                    sym_st.bbo_bids.clear()
                    sym_st.bbo_asks.clear()
                for lv in data.get("b") or ():
                    px, qty = float(lv[0]), float(lv[1])
                    if qty == 0.0:
                        sym_st.bbo_bids.pop(px, None)
                    else:
                        sym_st.bbo_bids[px] = qty
                for lv in data.get("a") or ():
                    px, qty = float(lv[0]), float(lv[1])
                    if qty == 0.0:
                        sym_st.bbo_asks.pop(px, None)
                    else:
                        sym_st.bbo_asks[px] = qty
                if sym_st.bbo_bids and sym_st.bbo_asks:
                    bb_px = max(sym_st.bbo_bids)
                    ba_px = min(sym_st.bbo_asks)
                    exch_ms = obj.get("cts") or outer_ms_raw
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    self._process_bbo(
                        sym_st, wall_ns, exch_ns, outer_ns,
                        bb_px, sym_st.bbo_bids[bb_px], ba_px, sym_st.bbo_asks[ba_px],
                        window_id, seq=int(data["u"]) if data.get("u") is not None else None,
                    )
            elif topic.startswith("orderbook.50."):
                data = obj.get("data")
                if not isinstance(data, dict):
                    return
                base = norm_base_symbol(data.get("s") or topic.split(".")[-1])
                if not base:
                    return
                exch_ms = obj.get("cts") or outer_ms_raw
                exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                seq = int(data["u"]) if data.get("u") is not None else None
                is_snap = (obj.get("type") == "snapshot") or (seq == 1)
                self._process_depth(
                    st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key, is_snap, seq,
                    None, None, data.get("b"), data.get("a"), window_id,
                )
            elif topic.startswith("publicTrade."):
                trades = obj.get("data")
                if not isinstance(trades, list):
                    return
                fallback_sym = topic.split(".")[-1]
                for tr in trades:
                    if not isinstance(tr, dict):
                        continue
                    raw_s = str(tr.get("s") or fallback_sym)
                    base = norm_base_symbol(raw_s)
                    if not base:
                        continue
                    exch_ms = tr.get("T") or outer_ms_raw
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    tid_str = str(tr["i"])
                    is_bt, bt_st = classify_flag_4state(tr, "BT", allow_string_bool=False)
                    is_rpi, rpi_st = classify_flag_4state(tr, "RPI", allow_string_bool=False)
                    self._process_trade(
                        st.symbols[base], wall_ns, exch_ns, outer_ns, conn_key,
                        f"{raw_s}:{tid_str}", tid_str,
                        float(tr["p"]), float(tr["v"]),
                        is_buy=(str(tr.get("S") or "").lower() == "buy"),
                        is_internal=False,
                        is_bt=is_bt,
                        is_rpi=is_rpi,
                        window_id=window_id,
                        flag_states=("absent", bt_st, rpi_st),
                    )
            return

        if ex == BITGET:
            arg = obj.get("arg")
            data_list = obj.get("data")
            if not isinstance(arg, dict) or not isinstance(data_list, list):
                return
            ch = str(arg.get("topic") or arg.get("channel") or "")
            inst = str(arg.get("symbol") or arg.get("instId") or "")
            base = norm_base_symbol(inst)
            if not base:
                return
            action = str(obj.get("action") or "")
            outer_ms_raw = obj.get("ts")
            outer_ns = int(outer_ms_raw) * MS if outer_ms_raw is not None else None
            sym_st = st.symbols[base]

            if ch == "books1":
                for item in data_list:
                    if not isinstance(item, dict):
                        continue
                    if action == "snapshot" or not action:
                        sym_st.bbo_bids.clear()
                        sym_st.bbo_asks.clear()
                    for lv in (item.get("b") or item.get("bids") or ()):
                        px, qty = float(lv[0]), float(lv[1])
                        if qty == 0.0:
                            sym_st.bbo_bids.pop(px, None)
                        else:
                            sym_st.bbo_bids[px] = qty
                    for lv in (item.get("a") or item.get("asks") or ()):
                        px, qty = float(lv[0]), float(lv[1])
                        if qty == 0.0:
                            sym_st.bbo_asks.pop(px, None)
                        else:
                            sym_st.bbo_asks[px] = qty
                    if sym_st.bbo_bids and sym_st.bbo_asks:
                        bb_px = max(sym_st.bbo_bids)
                        ba_px = min(sym_st.bbo_asks)
                        exch_ms = item.get("ts") or outer_ms_raw
                        exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                        self._process_bbo(
                            sym_st, wall_ns, exch_ns, outer_ns,
                            bb_px, sym_st.bbo_bids[bb_px], ba_px, sym_st.bbo_asks[ba_px],
                            window_id,
                        )
            elif ch == "books50":
                is_snap = action == "snapshot"
                for item in data_list:
                    if not isinstance(item, dict):
                        continue
                    exch_ms = item.get("ts") or outer_ms_raw
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    raw_b = item["b"] if "b" in item else item.get("bids")
                    raw_a = item["a"] if "a" in item else item.get("asks")
                    self._process_depth(
                        sym_st, wall_ns, exch_ns, outer_ns, conn_key, is_snap,
                        int(item["seq"]) if item.get("seq") is not None else None,
                        None if is_snap else (int(item["pseq"]) if item.get("pseq") is not None else None),
                        None, raw_b, raw_a, window_id,
                    )
            elif ch == "publicTrade":
                for tr in data_list:
                    if not isinstance(tr, dict):
                        continue
                    tid = str(tr.get("i") or tr.get("tradeId") or "")
                    if not tid:
                        continue
                    exch_ms = tr.get("T") or tr.get("ts") or outer_ms_raw
                    exch_ns = int(exch_ms) * MS if exch_ms is not None else None
                    px = tr["p"] if "p" in tr else (tr["P"] if "P" in tr else tr["px"])
                    qty = tr["v"] if "v" in tr else tr["sz"]
                    is_rpi, rpi_st = classify_flag_4state(tr, "isRPI", allow_string_bool=True, allow_yes_no=True)
                    self._process_trade(
                        sym_st, wall_ns, exch_ns, outer_ns, conn_key,
                        f"{inst}:{tid}", tid,
                        float(px), float(qty),
                        is_buy=(str(tr.get("S") or tr.get("side") or "").lower() == "buy"),
                        is_internal=False, is_bt=False, is_rpi=is_rpi, window_id=window_id,
                        flag_states=("absent", "absent", rpi_st),
                    )

    def scan_partition(self, data_path: Path, manifest: dict[str, Any], window_id: str) -> dict[str, Any]:
        """Stream one `.tsv.zst` partition from line 1 to EOF with SHA-256 verification."""
        t0 = time.perf_counter()
        st = self.state
        data_path = Path(data_path)
        boot_id = str(manifest.get("boot_id") or "")
        if boot_id and boot_id not in st.boot_ids_seen:
            st.boot_ids_seen.append(boot_id)
        p_start_ns = int(manifest.get("planned_start_wall_ns") or st.day_start_ns)
        p_end_ns = int(manifest.get("planned_end_wall_ns") or st.day_end_ns)

        hasher = hashlib.sha256()
        byte_count = 0

        class _HashReader:
            __slots__ = ("_fh",)

            def __init__(self, fh: Any) -> None:
                self._fh = fh

            def read(self, size: int = -1) -> bytes:
                nonlocal byte_count
                chunk = self._fh.read(size)
                if chunk:
                    hasher.update(chunk)
                    byte_count += len(chunk)
                return chunk

            def readinto(self, b: Any) -> int:
                nonlocal byte_count
                n = self._fh.readinto(b)
                if n:
                    hasher.update(memoryview(b)[:n])
                    byte_count += n
                return n

        p_data = 0
        p_data_escaped = 0
        p_meta = 0
        p_first_seq: int | None = None
        p_last_seq: int | None = None
        p_first_wall: int | None = None
        p_last_wall: int | None = None
        p_non_mono = 0
        p_dup_seq = 0
        p_outside_ts = 0
        p_malformed = 0

        conn_map = {b"A": "A", b"B": "B", b"a": "a", b"b": "b"}
        loads_b = _loads_bytes
        dispatch_data = self._dispatch_data
        handle_meta = self._handle_meta
        prev_mono_map = st._prev_mono
        is_binance = st.exchange == BINANCE

        try:
            with data_path.open("rb") as raw_fh:
                hreader = _HashReader(raw_fh)
                dctx = zstd.ZstdDecompressor()
                with dctx.stream_reader(hreader, read_size=1 << 20) as zreader:
                    buf_reader = io.BufferedReader(zreader, buffer_size=1 << 20)
                    for raw_line in buf_reader:
                        line = raw_line.rstrip(b"\r\n")
                        if not line:
                            continue
                        parts = line.split(b"\t", 6)
                        if len(parts) != 7:
                            p_malformed += 1
                            continue
                        wall_ns = int(parts[0])
                        mono_ns = int(parts[1])
                        cb = parts[2]
                        conn = conn_map.get(cb)
                        if conn is None:
                            conn = cb.decode("ascii")
                            conn_map[cb] = conn
                        epoch = int(parts[3])
                        rx_seq = int(parts[4])
                        kind_b = parts[5]
                        payload_b = parts[6]

                        if p_first_wall is None:
                            p_first_wall = wall_ns
                        p_last_wall = wall_ns
                        if not (p_start_ns <= wall_ns < p_end_ns):
                            p_outside_ts += 1

                        if p_first_seq is None:
                            p_first_seq = rx_seq
                            if st.first_rx_seq is None:
                                st.first_rx_seq = rx_seq
                                if st.seed_last_rx_seq is not None:
                                    if st.seed_last_boot_id != boot_id:
                                        st.cross_day_rx_seq_delta = None
                                        st.cross_day_rx_seq_continuous = False
                                        reason = f"boot_id_changed:{st.seed_last_boot_id}->{boot_id}"
                                        st.revoke_cross_day_seed(reason)
                                        self._emit_core_anomaly(
                                            severity="warning",
                                            category="cross_day_seed_revoked",
                                            symbol="ALL",
                                            channel="ALL",
                                            window_id=window_id,
                                            wall_ns=wall_ns,
                                            summary=f"Cross-day seed revoked at Day D+1 start: {reason}",
                                            evidence={"reason": reason, "first_rx_seq": rx_seq},
                                        )
                                    else:
                                        delta = rx_seq - st.seed_last_rx_seq - 1
                                        st.cross_day_rx_seq_delta = delta
                                        st.cross_day_rx_seq_continuous = (delta == 0)
                                        if delta != 0:
                                            reason = f"rx_seq_discontinuous:delta={delta}"
                                            st.revoke_cross_day_seed(reason)
                                            self._emit_core_anomaly(
                                                severity="warning",
                                                category="cross_day_seed_revoked",
                                                symbol="ALL",
                                                channel="ALL",
                                                window_id=window_id,
                                                wall_ns=wall_ns,
                                                summary=(
                                                    f"Cross-day seed revoked at Day D+1 start: "
                                                    f"seed_last_rx_seq={st.seed_last_rx_seq} -> first_rx_seq={rx_seq} (delta={delta})"
                                                ),
                                                evidence={
                                                    "reason": reason,
                                                    "seed_last_rx_seq": st.seed_last_rx_seq,
                                                    "first_rx_seq": rx_seq,
                                                    "delta": delta,
                                                },
                                            )
                            if (
                                st.prev_rx_seq is not None
                                and st.prev_boot_id == boot_id
                                and rx_seq != st.prev_rx_seq + 1
                            ):
                                st.cross_window_seq_gaps.append({
                                    "window_id": window_id,
                                    "prev_last_rx_seq": st.prev_rx_seq,
                                    "curr_first_rx_seq": rx_seq,
                                    "delta": rx_seq - st.prev_rx_seq - 1,
                                })
                        else:
                            if rx_seq == p_last_seq:
                                p_dup_seq += 1
                            elif rx_seq < p_last_seq:
                                p_non_mono += 1
                        p_last_seq = rx_seq

                        if kind_b == b"DATA":
                            p_data += 1
                            try:
                                obj = loads_b(payload_b)
                            except (ValueError, TypeError) as jexc:
                                p_malformed += 1
                                st.json_parse_errors += 1
                                self._emit_core_anomaly(
                                    severity="error", category="malformed_json_line",
                                    symbol="ALL", channel="ALL", window_id=window_id,
                                    wall_ns=wall_ns,
                                    summary=f"Malformed DATA JSON at rx_seq={rx_seq}: {type(jexc).__name__}",
                                    evidence={"rx_seq": rx_seq, "kind": "DATA"},
                                )
                                continue
                            prod_ep = "market" if (is_binance and payload_b.find(b"aggTrade", 0, 80) != -1) else "public"
                            pk = (prod_ep, conn, epoch)
                            pm = prev_mono_map.get(pk)
                            if pm is not None and mono_ns < pm:
                                st.mono_regressions += 1
                            prev_mono_map[pk] = mono_ns
                            if isinstance(obj, dict):
                                dispatch_data(wall_ns, boot_id, conn, epoch, obj, window_id)
                        elif kind_b == b"DATA_ESCAPED":
                            p_data_escaped += 1
                            try:
                                obj = loads_b(payload_b)
                                if isinstance(obj, str):
                                    obj = loads_b(obj.encode("utf-8"))
                            except (ValueError, TypeError) as jexc:
                                p_malformed += 1
                                st.json_parse_errors += 1
                                self._emit_core_anomaly(
                                    severity="error", category="malformed_json_line",
                                    symbol="ALL", channel="ALL", window_id=window_id,
                                    wall_ns=wall_ns,
                                    summary=f"Malformed DATA_ESCAPED JSON at rx_seq={rx_seq}: {type(jexc).__name__}",
                                    evidence={"rx_seq": rx_seq, "kind": "DATA_ESCAPED"},
                                )
                                continue
                            if isinstance(obj, dict):
                                dispatch_data(wall_ns, boot_id, conn, epoch, obj, window_id)
                        elif kind_b == b"META":
                            p_meta += 1
                            try:
                                obj = loads_b(payload_b)
                            except (ValueError, TypeError) as jexc:
                                p_malformed += 1
                                st.json_parse_errors += 1
                                self._emit_core_anomaly(
                                    severity="error", category="malformed_json_line",
                                    symbol="ALL", channel="ALL", window_id=window_id,
                                    wall_ns=wall_ns,
                                    summary=f"Malformed META JSON at rx_seq={rx_seq}: {type(jexc).__name__}",
                                    evidence={"rx_seq": rx_seq, "kind": "META"},
                                )
                                continue
                            if isinstance(obj, dict):
                                handle_meta(wall_ns, boot_id, conn, epoch, obj, window_id)
                        else:
                            p_malformed += 1
                    while hreader.read(1 << 20):
                        pass
        except Exception as exc:
            st.decompress_failures.append(f"{window_id}: {type(exc).__name__}: {exc}")

        actual_sha = hasher.hexdigest()
        exp_sha = str(manifest.get("sha256") or "")
        sha_ok = bool(exp_sha and actual_sha == exp_sha)
        if not sha_ok:
            st.sha256_failures.append(f"{window_id}: actual={actual_sha} != manifest={exp_sha}")

        mismatches: list[str] = []
        if manifest.get("bytes") is not None and int(manifest["bytes"]) != byte_count:
            mismatches.append(f"bytes:{byte_count}!={manifest['bytes']}")
        if manifest.get("data_records") is not None and int(manifest["data_records"]) != (p_data + p_data_escaped):
            mismatches.append(f"data:{p_data + p_data_escaped}!={manifest['data_records']}")
        if manifest.get("meta_records") is not None and int(manifest["meta_records"]) != p_meta:
            mismatches.append(f"meta:{p_meta}!={manifest['meta_records']}")
        if manifest.get("first_rx_seq") is not None and p_first_seq is not None and int(manifest["first_rx_seq"]) != p_first_seq:
            mismatches.append(f"first_rx_seq:{p_first_seq}!={manifest['first_rx_seq']}")
        if manifest.get("last_rx_seq") is not None and p_last_seq is not None and int(manifest["last_rx_seq"]) != p_last_seq:
            mismatches.append(f"last_rx_seq:{p_last_seq}!={manifest['last_rx_seq']}")
        if mismatches:
            st.manifest_mismatches.append({"window_id": window_id, "mismatches": mismatches})

        st.partitions_scanned += 1
        st.completed_windows.append(window_id)
        st.window_scan_counts[window_id] += 1
        st.total_compressed_bytes += byte_count
        st.total_data_lines += p_data
        st.total_data_escaped_lines += p_data_escaped
        st.total_meta_lines += p_meta
        st.total_lines += p_data + p_data_escaped + p_meta
        st.rx_seq_non_monotonic += p_non_mono
        st.rx_seq_duplicates += p_dup_seq
        st.outside_window_timestamps += p_outside_ts
        if p_last_seq is not None:
            st.prev_rx_seq = p_last_seq
            st.last_rx_seq = p_last_seq
            st.prev_boot_id = boot_id

        summary = {
            "window_id": window_id,
            "sha256_ok": sha_ok,
            "actual_sha256": actual_sha,
            "bytes": byte_count,
            "data_lines": p_data,
            "data_escaped_lines": p_data_escaped,
            "meta_lines": p_meta,
            "first_rx_seq": p_first_seq,
            "last_rx_seq": p_last_seq,
            "first_wall_ns": p_first_wall,
            "last_wall_ns": p_last_wall,
            "head_gap_ms": round((p_first_wall - p_start_ns) / MS, 3) if p_first_wall is not None else None,
            "tail_gap_ms": round((p_end_ns - p_last_wall) / MS, 3) if p_last_wall is not None else None,
            "non_mono_seq": p_non_mono,
            "dup_seq": p_dup_seq,
            "outside_ts": p_outside_ts,
            "malformed_lines": p_malformed,
            "manifest_mismatches": mismatches,
            "scan_s": round(time.perf_counter() - t0, 4),
            "json_backend": JSON_BACKEND,
        }
        st.partition_summaries.append(summary)
        for hook in self._part_end_hooks:
            hook(window_id, summary)
        if self.anomalies is not None:
            self.anomalies.flush_partition_trade_gaps(window_id)
        return summary
