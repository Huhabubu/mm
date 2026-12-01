"""Unified anomaly index, trade-gap index, and Phase-4 official REST verification samples.

Every check module emits structured `AnomalyRecord` entries with explicit input
provenance, time range, affected channels, root-cause status, and whether the
anomaly touches paper-used channels (Binance BBO + target BBO/L2/Trade).
"""
from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any

from scripts.tokyo_l2_raw_audit import BINANCE

# Paper-used strategy channels: Binance uses BBO only; target venues use BBO+L2+Trade.
PAPER_ROLES_BY_EXCHANGE: dict[str, frozenset[str]] = {
    BINANCE: frozenset({"bbo", "bookTicker"}),
    "gate_futures": frozenset({"bbo", "l2", "trade", "futures.book_ticker", "futures.obu", "futures.trades"}),
    "bybit_linear": frozenset({"bbo", "l2", "trade", "orderbook.1", "orderbook.50", "publicTrade"}),
    "bitget_v3": frozenset({"bbo", "l2", "trade", "books1", "books50", "publicTrade"}),
}


def ns_to_utc_iso(wall_ns: int | None) -> str | None:
    if wall_ns is None:
        return None
    sec, rem = divmod(int(wall_ns), 1_000_000_000)
    dt = datetime.fromtimestamp(sec, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S") + f".{rem:09d}Z"


def affects_paper_channels(exchange: str, channel_or_role: str) -> bool:
    if channel_or_role in ("ALL", "all"):
        return True
    allowed = PAPER_ROLES_BY_EXCHANGE.get(exchange, frozenset())
    return channel_or_role in allowed


@dataclass(slots=True)
class AnomalyRecord:
    anomaly_id: str
    check_name: str
    severity: str  # "info" | "warning" | "error" | "critical"
    category: str
    exchange: str
    date_utc: str
    symbol: str
    channel: str
    window_id: str
    start_wall_ns: int
    end_wall_ns: int | None
    duration_ms: float | None
    affects_paper_data: bool
    root_cause_status: str  # "confirmed" | "unconfirmed" | "boundary_limitation"
    summary: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["start_utc"] = ns_to_utc_iso(self.start_wall_ns)
        d["end_utc"] = ns_to_utc_iso(self.end_wall_ns)
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "AnomalyRecord":
        return cls(
            anomaly_id=str(data["anomaly_id"]),
            check_name=str(data["check_name"]),
            severity=str(data["severity"]),
            category=str(data["category"]),
            exchange=str(data["exchange"]),
            date_utc=str(data["date_utc"]),
            symbol=str(data["symbol"]),
            channel=str(data["channel"]),
            window_id=str(data["window_id"]),
            start_wall_ns=int(data["start_wall_ns"]),
            end_wall_ns=int(data["end_wall_ns"]) if data.get("end_wall_ns") is not None else None,
            duration_ms=float(data["duration_ms"]) if data.get("duration_ms") is not None else None,
            affects_paper_data=bool(data["affects_paper_data"]),
            root_cause_status=str(data["root_cause_status"]),
            summary=str(data["summary"]),
            evidence=dict(data.get("evidence") or {}),
        )


@dataclass(slots=True)
class TradeGapRecord:
    exchange: str
    date_utc: str
    symbol: str
    window_id: str
    left_id: int
    right_id: int
    missing_slots: int
    left_wall_ns: int
    right_wall_ns: int
    left_exch_ns: int | None
    right_exch_ns: int | None
    near_conn_event: bool
    conn_id: str
    left_price: float | None = None
    right_price: float | None = None
    left_qty: float | None = None
    right_qty: float | None = None
    gap_status: str = "final_missing"  # "transient_opened" | "late_reconciled" | "final_missing"
    id_kind: str = "trade_id"          # "trade_id" | "agg_raw_fl_id"

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["left_utc"] = ns_to_utc_iso(self.left_wall_ns)
        d["right_utc"] = ns_to_utc_iso(self.right_wall_ns)
        return d

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TradeGapRecord":
        return cls(
            exchange=str(data["exchange"]),
            date_utc=str(data["date_utc"]),
            symbol=str(data["symbol"]),
            window_id=str(data["window_id"]),
            left_id=int(data["left_id"]),
            right_id=int(data["right_id"]),
            missing_slots=int(data["missing_slots"]),
            left_wall_ns=int(data["left_wall_ns"]),
            right_wall_ns=int(data["right_wall_ns"]),
            left_exch_ns=int(data["left_exch_ns"]) if data.get("left_exch_ns") is not None else None,
            right_exch_ns=int(data["right_exch_ns"]) if data.get("right_exch_ns") is not None else None,
            near_conn_event=bool(data["near_conn_event"]),
            conn_id=str(data.get("conn_id") or ""),
            left_price=float(data["left_price"]) if data.get("left_price") is not None else None,
            right_price=float(data["right_price"]) if data.get("right_price") is not None else None,
            left_qty=float(data["left_qty"]) if data.get("left_qty") is not None else None,
            right_qty=float(data["right_qty"]) if data.get("right_qty") is not None else None,
            gap_status=str(data.get("gap_status") or "final_missing"),
            id_kind=str(data.get("id_kind") or "trade_id"),
        )


def _safe_window_fname(window_id: str) -> str:
    return "".join(ch if (ch.isalnum() or ch in ("-", "_", ".")) else "_" for ch in str(window_id))


class AnomalyIndex:
    """Unified anomaly, lossless streaming trade-gap, and REST-crosscheck sample index.

    Guarantees (Review Item 1):
      - Trade gaps & trade-gap lifecycle events are NEVER silently truncated (`trade_gaps_truncated=False`).
      - When a per-partition streaming directory is configured, trade-gap events flush atomically
        after every partition (`<stream_dir>/<window_id>.jsonl`), keeping RAM bounded and making
        crash/resume idempotent.
      - Ordinary `AnomalyRecord` samples remain bounded per `(check_name, category)` to control
        memory/report size, AND any truncation is explicitly disclosed in `summary()` with exact
        `counted`, `stored`, `omitted`, and `limit` per category.
    """

    def __init__(
        self,
        max_records_per_category: int = 500,
        max_rest_samples: int = 300,
    ) -> None:
        self.max_records_per_category = int(max_records_per_category)
        self.max_rest_samples = int(max_rest_samples)
        self._seq = 0
        self.records: list[AnomalyRecord] = []
        self.category_counts: Counter[tuple[str, str]] = Counter()
        self.category_stored_counts: Counter[tuple[str, str]] = Counter()
        self.severity_counts: Counter[str] = Counter()

        # Lossless final trade gaps (NO cap / NO silent truncation!)
        self.trade_gaps: list[TradeGapRecord] = []
        self.trade_gap_total_events = 0
        self.trade_gap_total_missing_slots = 0

        # Per-partition lossless streaming log of all trade-gap lifecycle events (opened / reconciled)
        self._gap_stream_dir: Path | None = None
        self._pending_gap_stream_events: list[dict[str, Any]] = []
        self.flushed_gap_stream_windows: list[str] = []
        self.trade_gap_stream_events_total = 0

        # Compact trade samples (control + delayed + rpi + stratified switch/spike windows)
        self.rest_trade_samples: list[dict[str, Any]] = []
        self._rest_sample_bucket_counts: Counter[tuple[str, str]] = Counter()

    def configure_trade_gap_stream(self, stream_dir: Path) -> None:
        self._gap_stream_dir = Path(stream_dir)
        self._gap_stream_dir.mkdir(parents=True, exist_ok=True)

    def add(
        self,
        *,
        check_name: str,
        severity: str,
        category: str,
        exchange: str,
        date_utc: str,
        symbol: str,
        channel: str,
        window_id: str,
        start_wall_ns: int,
        end_wall_ns: int | None,
        duration_ms: float | None,
        root_cause_status: str,
        summary: str,
        evidence: dict[str, Any] | None = None,
    ) -> AnomalyRecord | None:
        key = (check_name, category)
        self.category_counts[key] += 1
        self.severity_counts[severity] += 1
        if self.category_counts[key] > self.max_records_per_category:
            return None
        self._seq += 1
        self.category_stored_counts[key] += 1
        rec = AnomalyRecord(
            anomaly_id=f"{exchange}:{date_utc}:{check_name}:{self._seq:06d}",
            check_name=check_name,
            severity=severity,
            category=category,
            exchange=exchange,
            date_utc=date_utc,
            symbol=symbol,
            channel=channel,
            window_id=window_id,
            start_wall_ns=int(start_wall_ns),
            end_wall_ns=int(end_wall_ns) if end_wall_ns is not None else None,
            duration_ms=round(float(duration_ms), 4) if duration_ms is not None else None,
            affects_paper_data=affects_paper_channels(exchange, channel),
            root_cause_status=root_cause_status,
            summary=summary,
            evidence=dict(evidence or {}),
        )
        self.records.append(rec)
        return rec

    def record_trade_gap_event(self, event_dict: dict[str, Any]) -> None:
        """Record a lossless trade-gap lifecycle event (transient_opened / late_reconciled / agg_fl_gap)."""
        self.trade_gap_stream_events_total += 1
        self._pending_gap_stream_events.append(dict(event_dict))

    def flush_partition_trade_gaps(self, window_id: str) -> int:
        """Atomically flush all pending trade-gap events for `window_id` to disk and free RAM."""
        n = len(self._pending_gap_stream_events)
        if self._gap_stream_dir is None:
            return 0
        self._gap_stream_dir.mkdir(parents=True, exist_ok=True)
        part_path = self._gap_stream_dir / f"{_safe_window_fname(window_id)}.jsonl"
        tmp = part_path.with_suffix(".jsonl.tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for ev in self._pending_gap_stream_events:
                fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
        tmp.replace(part_path)
        self._pending_gap_stream_events.clear()
        if window_id not in self.flushed_gap_stream_windows:
            self.flushed_gap_stream_windows.append(window_id)
        return n

    def add_trade_gap(self, gap: TradeGapRecord) -> None:
        """Append a trade gap WITHOUT silent truncation."""
        self.trade_gap_total_events += 1
        self.trade_gap_total_missing_slots += gap.missing_slots
        self.trade_gaps.append(gap)

    def set_final_trade_gaps(self, gaps: list[TradeGapRecord]) -> None:
        """Replace final unresolved trade gaps list losslessly (zero cap / zero truncation)."""
        self.trade_gaps = list(gaps)
        self.trade_gap_total_events = len(self.trade_gaps)
        self.trade_gap_total_missing_slots = sum(g.missing_slots for g in self.trade_gaps)

    def maybe_add_rest_trade_sample(
        self,
        *,
        symbol: str,
        group: str,  # "control" | "delayed" | "rpi" | "switch_window"
        max_per_symbol_group: int,
        sample: dict[str, Any],
    ) -> None:
        if len(self.rest_trade_samples) >= self.max_rest_samples:
            return
        k = (symbol, group)
        if self._rest_sample_bucket_counts[k] >= max_per_symbol_group:
            return
        self._rest_sample_bucket_counts[k] += 1
        self.rest_trade_samples.append({"group": group, **sample})

    def summary(self) -> dict[str, Any]:
        truncated_cats: dict[str, dict[str, int]] = {}
        total_omitted = 0
        for (chk, cat), counted in sorted(self.category_counts.items()):
            stored = self.category_stored_counts.get((chk, cat), min(counted, self.max_records_per_category))
            omitted = max(0, counted - stored)
            if omitted > 0:
                total_omitted += omitted
                truncated_cats[f"{chk}.{cat}"] = {
                    "counted": counted,
                    "stored": stored,
                    "omitted": omitted,
                    "limit": self.max_records_per_category,
                }
        return {
            "total_anomalies_counted": sum(self.category_counts.values()),
            "stored_records": len(self.records),
            "max_records_per_category": self.max_records_per_category,
            "any_category_truncated": bool(truncated_cats),
            "total_omitted_records": total_omitted,
            "truncated_categories": truncated_cats,
            "by_severity": dict(sorted(self.severity_counts.items())),
            "by_category": {
                f"{chk}.{cat}": n for (chk, cat), n in sorted(self.category_counts.items())
            },
            "trade_gaps_truncated": False,
            "trade_gaps_total_events": self.trade_gap_total_events,
            "trade_gaps_total_missing_slots": self.trade_gap_total_missing_slots,
            "trade_gaps_stored": len(self.trade_gaps),
            "trade_gap_stream_events_total": self.trade_gap_stream_events_total,
            "trade_gap_stream_partitions_flushed": len(self.flushed_gap_stream_windows),
            "rest_crosscheck_samples_stored": len(self.rest_trade_samples),
        }

    def write_jsonl(
        self,
        anomaly_path: Path,
        trade_gap_path: Path | None = None,
        rest_samples_path: Path | None = None,
        trade_gap_events_path: Path | None = None,
    ) -> None:
        anomaly_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = anomaly_path.with_suffix(anomaly_path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as fh:
            for rec in self.records:
                fh.write(json.dumps(rec.to_dict(), ensure_ascii=False) + "\n")
        tmp.replace(anomaly_path)

        if trade_gap_path is not None:
            trade_gap_path.parent.mkdir(parents=True, exist_ok=True)
            gtmp = trade_gap_path.with_suffix(trade_gap_path.suffix + ".tmp")
            with gtmp.open("w", encoding="utf-8") as fh:
                for g in self.trade_gaps:
                    fh.write(json.dumps(g.to_dict(), ensure_ascii=False) + "\n")
            gtmp.replace(trade_gap_path)

        if trade_gap_events_path is not None:
            trade_gap_events_path.parent.mkdir(parents=True, exist_ok=True)
            etmp = trade_gap_events_path.with_suffix(trade_gap_events_path.suffix + ".tmp")
            with etmp.open("w", encoding="utf-8") as out_fh:
                if self._gap_stream_dir is not None and self._gap_stream_dir.is_dir():
                    for wid in sorted(self.flushed_gap_stream_windows):
                        pp = self._gap_stream_dir / f"{_safe_window_fname(wid)}.jsonl"
                        if pp.is_file():
                            with pp.open("r", encoding="utf-8") as in_fh:
                                for ln in in_fh:
                                    if ln.strip():
                                        out_fh.write(ln)
                for ev in self._pending_gap_stream_events:
                    out_fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
            etmp.replace(trade_gap_events_path)

        if rest_samples_path is not None:
            rest_samples_path.parent.mkdir(parents=True, exist_ok=True)
            stmp = rest_samples_path.with_suffix(rest_samples_path.suffix + ".tmp")
            with stmp.open("w", encoding="utf-8") as fh:
                for s in self.rest_trade_samples:
                    fh.write(json.dumps(s, ensure_ascii=False) + "\n")
            stmp.replace(rest_samples_path)

    def to_checkpoint(self) -> dict[str, Any]:
        return {
            "max_records_per_category": self.max_records_per_category,
            "max_rest_samples": self.max_rest_samples,
            "seq": self._seq,
            "records": [r.to_dict() for r in self.records],
            "category_counts": [[k[0], k[1], v] for k, v in sorted(self.category_counts.items())],
            "category_stored_counts": [[k[0], k[1], v] for k, v in sorted(self.category_stored_counts.items())],
            "severity_counts": dict(self.severity_counts),
            "trade_gaps": [g.to_dict() for g in self.trade_gaps],
            "trade_gap_total_events": self.trade_gap_total_events,
            "trade_gap_total_missing_slots": self.trade_gap_total_missing_slots,
            "pending_gap_stream_events": list(self._pending_gap_stream_events),
            "flushed_gap_stream_windows": list(self.flushed_gap_stream_windows),
            "trade_gap_stream_events_total": self.trade_gap_stream_events_total,
            "rest_trade_samples": list(self.rest_trade_samples),
            "rest_sample_bucket_counts": [
                [k[0], k[1], v] for k, v in sorted(self._rest_sample_bucket_counts.items())
            ],
        }

    @classmethod
    def from_checkpoint(cls, data: dict[str, Any]) -> "AnomalyIndex":
        idx = cls(
            max_records_per_category=int(data.get("max_records_per_category", 500)),
            max_rest_samples=int(data.get("max_rest_samples", 300)),
        )
        idx._seq = int(data.get("seq", 0))
        idx.records = [AnomalyRecord.from_dict(r) for r in data.get("records") or ()]
        idx.category_counts = Counter({(str(a), str(b)): int(v) for a, b, v in data.get("category_counts") or ()})
        if "category_stored_counts" in data:
            idx.category_stored_counts = Counter({
                (str(a), str(b)): int(v) for a, b, v in data.get("category_stored_counts") or ()
            })
        else:
            idx.category_stored_counts = Counter((r.check_name, r.category) for r in idx.records)
        idx.severity_counts = Counter({str(k): int(v) for k, v in (data.get("severity_counts") or {}).items()})
        idx.trade_gaps = [TradeGapRecord.from_dict(g) for g in data.get("trade_gaps") or ()]
        idx.trade_gap_total_events = int(data.get("trade_gap_total_events", 0))
        idx.trade_gap_total_missing_slots = int(data.get("trade_gap_total_missing_slots", 0))
        idx._pending_gap_stream_events = [dict(x) for x in data.get("pending_gap_stream_events") or ()]
        idx.flushed_gap_stream_windows = [str(w) for w in data.get("flushed_gap_stream_windows") or ()]
        idx.trade_gap_stream_events_total = int(data.get("trade_gap_stream_events_total", 0))
        idx.rest_trade_samples = [dict(x) for x in data.get("rest_trade_samples") or ()]
        idx._rest_sample_bucket_counts = Counter({
            (str(a), str(b)): int(v) for a, b, v in data.get("rest_sample_bucket_counts") or ()
        })
        return idx
