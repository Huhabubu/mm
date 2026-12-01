"""Independently toggleable audit check modules for the unified incremental auditor."""
from __future__ import annotations

from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.shared_state import SharedExchangeState, SharedSymbolState


class BaseAuditCheck:
    """Base interface for pluggable incremental audit checks.

    Subclasses override only the hooks they need; the stream reader inspects
    overridden methods once at startup so disabled/unused hooks incur zero overhead.
    """

    name: str = "base"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        self.state = state
        self.anomalies = anomalies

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
        pass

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
        pass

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
        pass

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
        pass

    def on_partition_end(self, window_id: str, partition_summary: dict[str, Any]) -> None:
        pass

    def finalize(self) -> dict[str, Any]:
        return {}

    def to_checkpoint(self) -> dict[str, Any]:
        return {}

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        pass


def build_check_registry() -> dict[str, type[BaseAuditCheck]]:
    from audit.checks.base_parity import BaseParityCheck
    from audit.checks.cross_channel import CrossChannelConsistencyCheck
    from audit.checks.price_grid import PriceGridCheck
    from audit.checks.switch_boundary import SwitchBoundaryCheck
    from audit.checks.timestamp_decomp import TimestampDecompCheck
    from audit.checks.trade_integrity import TradeIntegrityCheck

    return {
        BaseParityCheck.name: BaseParityCheck,
        CrossChannelConsistencyCheck.name: CrossChannelConsistencyCheck,
        TradeIntegrityCheck.name: TradeIntegrityCheck,
        TimestampDecompCheck.name: TimestampDecompCheck,
        SwitchBoundaryCheck.name: SwitchBoundaryCheck,
        PriceGridCheck.name: PriceGridCheck,
    }


DEFAULT_INCREMENTAL_CHECKS: tuple[str, ...] = (
    "cross_channel",
    "trade_integrity",
    "timestamp_decomp",
    "switch_boundary",
    "price_grid",
)

ALL_CHECKS: tuple[str, ...] = (
    "base_parity",
    "cross_channel",
    "trade_integrity",
    "timestamp_decomp",
    "switch_boundary",
    "price_grid",
)
