"""Timestamp decomposition and multi-exchange latency spike localization (D05).

Decomposes end-to-end latency whenever inner event timestamp and outer wrapper
timestamp are both present:
  - `total_lat_ms         = (recv_wall_ns - inner_ts_ns) / 1e6`
  - `exch_internal_lag_ms = (outer_ts_ns - inner_ts_ns) / 1e6`
  - `net_recv_lag_ms      = (recv_wall_ns - outer_ts_ns) / 1e6`

Detects contiguous high-latency episodes (`>= 1000ms`, merged across <= 15s gaps)
per channel role across all 4 exchanges and correlates them with recent META
connection events (`SWITCH`, `GAP_START`, `STANDBY_DISCONNECT`, `STANDBY_INVALID`).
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
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, FastHistogram, MS, NS

SPIKE_THRESHOLD_MS = 1000.0
EPISODE_MERGE_NS = 15 * NS
META_CORR_NS = 10 * NS


class _RoleLatencyTrackers:
    __slots__ = ("total_lat", "exch_internal", "net_recv", "ge_1s", "ge_5s", "ge_10s")

    def __init__(self) -> None:
        self.total_lat = FastHistogram(signed=True)
        self.exch_internal = FastHistogram(signed=True)
        self.net_recv = FastHistogram(signed=True)
        self.ge_1s = 0
        self.ge_5s = 0
        self.ge_10s = 0

    def record(self, wall_ns: int, inner_ns: int | None, outer_ns: int | None) -> tuple[float | None, float | None, float | None]:
        tot_ms = (wall_ns - inner_ns) / MS if (inner_ns is not None and inner_ns > 0) else None
        if tot_ms is not None and abs(tot_ms) <= 86_400_000.0:
            self.total_lat.add(tot_ms)
        exch_ms: float | None = None
        net_ms: float | None = None
        if outer_ns is not None and outer_ns > 0:
            net_ms = (wall_ns - outer_ns) / MS
            if abs(net_ms) <= 86_400_000.0:
                self.net_recv.add(net_ms)
            if inner_ns is not None and inner_ns > 0:
                exch_ms = (outer_ns - inner_ns) / MS
                if abs(exch_ms) <= 86_400_000.0:
                    self.exch_internal.add(exch_ms)
        if tot_ms is not None and tot_ms >= 1000.0:
            self.ge_1s += 1
            if tot_ms >= 5000.0:
                self.ge_5s += 1
                if tot_ms >= 10000.0:
                    self.ge_10s += 1
        return tot_ms, exch_ms, net_ms

    def summary(self) -> dict[str, Any]:
        return {
            "total_lat_ms": self.total_lat.summary(),
            "exch_internal_lag_ms": self.exch_internal.summary(),
            "net_recv_lag_ms": self.net_recv.summary(),
            "total_ge_1s": self.ge_1s,
            "total_ge_5s": self.ge_5s,
            "total_ge_10s": self.ge_10s,
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_lat": fast_histogram_to_dict(self.total_lat),
            "exch_internal": fast_histogram_to_dict(self.exch_internal),
            "net_recv": fast_histogram_to_dict(self.net_recv),
            "ge_1s": self.ge_1s,
            "ge_5s": self.ge_5s,
            "ge_10s": self.ge_10s,
        }

    def restore(self, data: dict[str, Any]) -> None:
        if "total_lat" in data:
            self.total_lat = fast_histogram_from_dict(data["total_lat"])
        self.exch_internal = fast_histogram_from_dict(data["exch_internal"])
        self.net_recv = fast_histogram_from_dict(data["net_recv"])
        self.ge_1s = int(data["ge_1s"])
        self.ge_5s = int(data["ge_5s"])
        self.ge_10s = int(data["ge_10s"])


class TimestampDecompCheck(BaseAuditCheck):
    """Decomposes inner/outer/recv timestamps and indexes >=1s latency spike episodes."""

    name = "timestamp_decomp"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.trackers: dict[str, dict[str, _RoleLatencyTrackers]] = {
            s: {r: _RoleLatencyTrackers() for r in ("bbo", "l2", "trade")}
            for s in ALL_SYMBOLS
        }
        self._open_episodes: dict[str, dict[str, Any]] = {}
        self.episodes_count: dict[str, int] = {"bbo": 0, "l2": 0, "trade": 0}
        self.recent_meta_events: list[tuple[int, str, str]] = []

    def _nearest_meta(self, start_ns: int, end_ns: int) -> list[dict[str, Any]]:
        hits = []
        for w_ns, ev, reason in self.recent_meta_events:
            if (start_ns - META_CORR_NS) <= w_ns <= (end_ns + META_CORR_NS):
                hits.append({"wall_ns": w_ns, "event": ev, "reason": reason})
        return hits[:5]

    def _flush_episode(self, role: str) -> None:
        ep = self._open_episodes.pop(role, None)
        if ep is None:
            return
        self.episodes_count[role] += 1
        dur_ms = max(0.0, (ep["end_wall_ns"] - ep["start_wall_ns"]) / MS)
        near_meta = self._nearest_meta(ep["start_wall_ns"], ep["end_wall_ns"])
        peak_tot = ep["peak_total_ms"]
        peak_exch = ep["peak_exch_ms"]
        peak_net = ep["peak_net_ms"]
        dominant = "unknown"
        if peak_exch is not None and peak_net is not None:
            dominant = "exchange_internal_push_lag" if peak_exch >= peak_net else "network_or_recv_lag"
        self.anomalies.add(
            check_name=self.name,
            severity="error" if peak_tot >= 5000.0 else "warning",
            category=f"latency_spike_{role}",
            exchange=self.state.exchange,
            date_utc=self.state.date_utc,
            symbol=ep["peak_sym"] if len(ep["syms"]) == 1 else "MULTI",
            channel=role,
            window_id=ep["window_id"],
            start_wall_ns=ep["start_wall_ns"],
            end_wall_ns=ep["end_wall_ns"],
            duration_ms=dur_ms,
            root_cause_status="confirmed" if dominant != "unknown" else "unconfirmed",
            summary=(
                f"{role} latency spike peak={peak_tot:.1f}ms (exch_int={peak_exch}, net_recv={peak_net}, "
                f"dominant={dominant}, msgs={ep['msg_count']}, near_meta={len(near_meta)})"
            ),
            evidence={
                "peak_total_ms": round(peak_tot, 3),
                "peak_exch_internal_ms": round(peak_exch, 3) if peak_exch is not None else None,
                "peak_net_recv_ms": round(peak_net, 3) if peak_net is not None else None,
                "dominant_component": dominant,
                "msg_count": ep["msg_count"],
                "affected_symbols": sorted(ep["syms"]),
                "nearby_meta_events": near_meta,
            },
        )

    def _observe(
        self,
        role: str,
        sym: str,
        wall_ns: int,
        inner_ns: int | None,
        outer_ns: int | None,
        window_id: str,
    ) -> None:
        tot_ms, exch_ms, net_ms = self.trackers[sym][role].record(wall_ns, inner_ns, outer_ns)
        if tot_ms is None or tot_ms < SPIKE_THRESHOLD_MS:
            ep = self._open_episodes.get(role)
            if ep is not None and (wall_ns - ep["end_wall_ns"]) > EPISODE_MERGE_NS:
                self._flush_episode(role)
            return
        ep = self._open_episodes.get(role)
        if ep is not None and (wall_ns - ep["end_wall_ns"]) <= EPISODE_MERGE_NS:
            ep["end_wall_ns"] = wall_ns
            ep["msg_count"] += 1
            ep["syms"].add(sym)
            if tot_ms > ep["peak_total_ms"]:
                ep["peak_total_ms"] = tot_ms
                ep["peak_exch_ms"] = exch_ms
                ep["peak_net_ms"] = net_ms
                ep["peak_sym"] = sym
        else:
            if ep is not None:
                self._flush_episode(role)
            self._open_episodes[role] = {
                "start_wall_ns": wall_ns,
                "end_wall_ns": wall_ns,
                "window_id": window_id,
                "peak_total_ms": tot_ms,
                "peak_exch_ms": exch_ms,
                "peak_net_ms": net_ms,
                "peak_sym": sym,
                "msg_count": 1,
                "syms": {sym},
            }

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
        if event_name in ("SWITCH", "GAP_START", "GAP_END", "STANDBY_DISCONNECT", "STANDBY_INVALID", "LOCAL_LOSS"):
            self.recent_meta_events.append((wall_ns, event_name, str(obj.get("reason") or "")[:120]))
            if len(self.recent_meta_events) > 200:
                self.recent_meta_events = self.recent_meta_events[-100:]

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
        self._observe("bbo", sym_st.symbol, wall_ns, exch_ts_ns, outer_ts_ns, window_id)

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
        self._observe("l2", sym_st.symbol, wall_ns, exch_ts_ns, outer_ts_ns, window_id)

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
        self._observe("trade", sym_st.symbol, wall_ns, exch_ts_ns, outer_ts_ns, window_id)

    def finalize(self) -> dict[str, Any]:
        for role in ("bbo", "l2", "trade"):
            self._flush_episode(role)
        return {
            "episodes_ge_1s_by_role": dict(self.episodes_count),
            "symbols": {
                s: {r: self.trackers[s][r].summary() for r in ("bbo", "l2", "trade")}
                for s in ALL_SYMBOLS
            },
        }

    def to_checkpoint(self) -> dict[str, Any]:
        open_ser = {}
        for role, ep in self._open_episodes.items():
            d = dict(ep)
            d["syms"] = sorted(ep["syms"])
            open_ser[role] = d
        return {
            "trackers": {
                s: {r: self.trackers[s][r].to_dict() for r in ("bbo", "l2", "trade")}
                for s in ALL_SYMBOLS
            },
            "open_episodes": open_ser,
            "episodes_count": dict(self.episodes_count),
            "recent_meta_events": [[w, ev, rs] for w, ev, rs in self.recent_meta_events],
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s, roles_map in (data.get("trackers") or {}).items():
            if s in self.trackers:
                for r, rdata in roles_map.items():
                    if r in self.trackers[s]:
                        self.trackers[s][r].restore(rdata)
        self._open_episodes = {}
        for role, ep in (data.get("open_episodes") or {}).items():
            d = dict(ep)
            d["syms"] = set(ep.get("syms") or ())
            self._open_episodes[role] = d
        self.episodes_count = {str(k): int(v) for k, v in (data.get("episodes_count") or {}).items()}
        self.recent_meta_events = [(int(w), str(ev), str(rs)) for w, ev, rs in data.get("recent_meta_events") or ()]
