"""Compact 1-second UTC integer-grid mid-price & spread exporter (D07).

Captures the exact no-gap-crossing 1-second mid-price grid (`86,400` slots/symbol)
during the single-pass scan and writes a compact `.json.gz` artifact (~150-300 KB
per exchange-day) so `audit/cross_exchange_align.py` can run simultaneous
cross-exchange basis & unit/multiplier verification across all 4 venues with
ZERO additional raw-archive scans.
"""
from __future__ import annotations

import gzip
import json
import math
from pathlib import Path
from typing import Any

from audit.anomaly_index import AnomalyIndex
from audit.checks import BaseAuditCheck
from audit.shared_state import SharedExchangeState, SharedSymbolState
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, NS


class PriceGridCheck(BaseAuditCheck):
    """Records 1-second UTC integer-grid BBO mid-price and spread without crossing gaps."""

    name = "price_grid"

    def __init__(self, state: SharedExchangeState, anomalies: AnomalyIndex) -> None:
        super().__init__(state, anomalies)
        self.sec_mid: dict[str, list[float]] = {s: [math.nan] * 86_400 for s in ALL_SYMBOLS}
        self.sec_gap: dict[str, list[bool]] = {s: [False] * 86_400 for s in ALL_SYMBOLS}

    def _fill_grid(
        self,
        sym: str,
        to_ns: int,
        prev_valid: bool,
        prev_bid: float,
        prev_ask: float,
        prev_valid_ns: int | None,
        *,
        mark_gap: bool = False,
    ) -> None:
        ds = self.state.day_start_ns
        de = self.state.day_end_ns
        to_clamped = ds if to_ns < ds else (de if to_ns > de else to_ns)
        if prev_valid and prev_valid_ns is not None and to_clamped > prev_valid_ns:
            s_ns = ds if prev_valid_ns < ds else prev_valid_ns
            if to_clamped > s_ns and prev_ask > prev_bid and (prev_bid + prev_ask) > 0.0:
                mid = 0.5 * (prev_bid + prev_ask)
                s_off = s_ns - ds
                e_off = to_clamped - ds - 1
                if (s_off // NS) != (e_off // NS) or (s_off % NS) == 0:
                    first_k = (s_off + NS - 1) // NS
                    last_k = min(86_399, e_off // NS)
                    if first_k <= last_k:
                        sm = self.sec_mid[sym]
                        for k in range(first_k, last_k + 1):
                            sm[k] = mid
        if mark_gap:
            sec_idx = (to_clamped - ds) // NS
            if 0 <= sec_idx < 86_400:
                self.sec_gap[sym][sec_idx] = True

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
        if event_name in ("SWITCH", "GAP_START", "LOCAL_LOSS") and ("bbo" in roles or event_name == "LOCAL_LOSS"):
            for sym in ALL_SYMBOLS:
                snap = pre_snapshots.get(sym) or {}
                self._fill_grid(
                    sym,
                    wall_ns,
                    bool(snap.get("bbo_valid")),
                    float(snap.get("bbo_bid", 0.0)),
                    float(snap.get("bbo_ask", 0.0)),
                    snap.get("bbo_last_valid_ns"),
                    mark_gap=True,
                )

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
        if prev_valid and prev_valid_ns is not None:
            self._fill_grid(sym_st.symbol, wall_ns, prev_valid, prev_bid, prev_ask, prev_valid_ns, mark_gap=False)
        if bbo_ok and not sym_st.bbo_gap_open:
            ds = self.state.day_start_ns
            if wall_ns >= ds and (wall_ns - ds) % NS == 0:
                k = (wall_ns - ds) // NS
                if 0 <= k < 86_400:
                    self.sec_mid[sym_st.symbol][k] = 0.5 * (bid_px + ask_px)

    def _mask_external_intervals(self, sym: str) -> None:
        from scripts.tokyo_l2_raw_audit import clip_and_merge_intervals

        chrony_ivs = [
            (int(iv[0]), int(iv[1]))
            for iv in (self.state.chrony_info.get("uncertified_intervals") or ())
        ]
        sp_ivs = self.state.spec_isolations.get(sym) or []
        if not chrony_ivs and not sp_ivs:
            return
        merged = clip_and_merge_intervals(chrony_ivs + list(sp_ivs), self.state.day_start_ns, self.state.day_end_ns)
        sg = self.sec_gap[sym]
        ds = self.state.day_start_ns
        for s_ns, e_ns in merged:
            k0 = max(0, (s_ns - ds) // NS)
            k1 = min(86_399, (e_ns - ds) // NS)
            for k in range(k0, k1 + 1):
                sg[k] = True

    def build_grid_payload(self) -> dict[str, Any]:
        """Build compact sparse/array payload for `mid_grid_<exchange>_<date>.json.gz`."""
        end_ns = self.state.effective_scan_end_ns()
        symbols_out: dict[str, Any] = {}
        for s in ALL_SYMBOLS:
            sym_st = self.state.symbols[s]
            self._fill_grid(
                s, end_ns, sym_st.bbo_valid, sym_st.bbo_bid, sym_st.bbo_ask, sym_st.bbo_last_valid_ns
            )
            self._mask_external_intervals(s)
            sm = self.sec_mid[s]
            sg = self.sec_gap[s]
            vals: list[float | None] = [
                None if (sg[k] or math.isnan(sm[k])) else round(sm[k], 8)
                for k in range(86_400)
            ]
            valid_n = sum(1 for v in vals if v is not None)
            symbols_out[s] = {"valid_seconds": valid_n, "mid_1s": vals}
        return {
            "schema": "tokyo_l2_mid_grid_1s_v1",
            "exchange": self.state.exchange,
            "date_utc": self.state.date_utc,
            "day_start_ns": self.state.day_start_ns,
            "symbols": symbols_out,
        }

    def write_grid(self, path: Path) -> int:
        payload = self.build_grid_payload()
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp")
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        with gzip.open(tmp, "wb", compresslevel=5) as gz:
            gz.write(raw)
        tmp.replace(path)
        return path.stat().st_size

    def finalize(self) -> dict[str, Any]:
        end_ns = self.state.effective_scan_end_ns()
        counts = {}
        for s in ALL_SYMBOLS:
            sym_st = self.state.symbols[s]
            self._fill_grid(
                s, end_ns, sym_st.bbo_valid, sym_st.bbo_bid, sym_st.bbo_ask, sym_st.bbo_last_valid_ns
            )
            self._mask_external_intervals(s)
            sm = self.sec_mid[s]
            sg = self.sec_gap[s]
            valid_n = sum(1 for k in range(86_400) if not sg[k] and not math.isnan(sm[k]))
            counts[s] = {
                "valid_seconds": valid_n,
                "valid_second_coverage": round(valid_n / 86_400.0, 6),
            }
        return {"symbols": counts}

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "sec_mid_nz": {
                s: [[k, v] for k, v in enumerate(self.sec_mid[s]) if not math.isnan(v)]
                for s in ALL_SYMBOLS
            },
            "sec_gap_idx": {
                s: [k for k, f in enumerate(self.sec_gap[s]) if f]
                for s in ALL_SYMBOLS
            },
        }

    def restore_from_checkpoint(self, data: dict[str, Any]) -> None:
        for s in ALL_SYMBOLS:
            sm = [math.nan] * 86_400
            for k, v in (data.get("sec_mid_nz") or {}).get(s) or ():
                sm[int(k)] = float(v)
            self.sec_mid[s] = sm
            sg = [False] * 86_400
            for k in (data.get("sec_gap_idx") or {}).get(s) or ():
                sg[int(k)] = True
            self.sec_gap[s] = sg
