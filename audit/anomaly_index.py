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
        )


class AnomalyIndex:
    """Bounded in-memory + JSONL-serializable anomaly, trade-gap, and REST-crosscheck sample index.

    Never stops scanning when `max_records_per_category` is reached; instead keeps
    exact total counts per `(check_name, category)` and retains bounded representative
    evidence records.
    """

    def __init__(
        self,
        max_records_per_category: int = 500,
        max_trade_gaps: int = 10_000,
        max_rest_samples: int = 200,
    ) -> None:
        self.max_records_per_category = int(max_records_per_category)
        self.max_trade_gaps = int(max_trade_gaps)
        self.max_rest_samples = int(max_rest_samples)
        self._seq = 0
        self.records: list[AnomalyRecord] = []
        self.category_counts: Counter[tuple[str, str]] = Counter()
        self.severity_counts: Counter[str] = Counter()
        self.trade_gaps: list[TradeGapRecord] = []
        self.trade_gap_total_events = 0
        self.trade_gap_total_missing_slots = 0
        # Compact trade samples (control + delayed/special) preserved for Phase 4 official REST crosscheck
        self.rest_trade_samples: list[dict[str, Any]] = []
        self._rest_sample_bucket_counts: Counter[tuple[str, str]] = Counter()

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

    def add_trade_gap(self, gap: TradeGapRecord) -> None:
        self.trade_gap_total_events += 1
        self.trade_gap_total_missing_slots += gap.missing_slots
        if len(self.trade_gaps) < self.max_trade_gaps:
            self.trade_gaps.append(gap)

    def maybe_add_rest_trade_sample(
        self,
        *,
        symbol: str,
        group: str,  # "control" | "delayed" | "rpi"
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
        return {
            "total_anomalies_counted": sum(self.category_counts.values()),
            "stored_records": len(self.records),
            "by_severity": dict(sorted(self.severity_counts.items())),
            "by_category": {
                f"{chk}.{cat}": n for (chk, cat), n in sorted(self.category_counts.items())
            },
            "trade_gaps_total_events": self.trade_gap_total_events,
            "trade_gaps_total_missing_slots": self.trade_gap_total_missing_slots,
            "trade_gaps_stored": len(self.trade_gaps),
            "rest_crosscheck_samples_stored": len(self.rest_trade_samples),
        }

    def write_jsonl(
        self,
        anomaly_path: Path,
        trade_gap_path: Path | None = None,
        rest_samples_path: Path | None = None,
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
            "max_trade_gaps": self.max_trade_gaps,
            "max_rest_samples": self.max_rest_samples,
            "seq": self._seq,
            "records": [r.to_dict() for r in self.records],
            "category_counts": [[k[0], k[1], v] for k, v in sorted(self.category_counts.items())],
            "severity_counts": dict(self.severity_counts),
            "trade_gaps": [g.to_dict() for g in self.trade_gaps],
            "trade_gap_total_events": self.trade_gap_total_events,
            "trade_gap_total_missing_slots": self.trade_gap_total_missing_slots,
            "rest_trade_samples": list(self.rest_trade_samples),
            "rest_sample_bucket_counts": [
                [k[0], k[1], v] for k, v in sorted(self._rest_sample_bucket_counts.items())
            ],
        }

    @classmethod
    def from_checkpoint(cls, data: dict[str, Any]) -> "AnomalyIndex":
        idx = cls(
            max_records_per_category=int(data.get("max_records_per_category", 500)),
            max_trade_gaps=int(data.get("max_trade_gaps", 10_000)),
            max_rest_samples=int(data.get("max_rest_samples", 200)),
        )
        idx._seq = int(data.get("seq", 0))
        idx.records = [AnomalyRecord.from_dict(r) for r in data.get("records") or ()]
        idx.category_counts = Counter({(str(a), str(b)): int(v) for a, b, v in data.get("category_counts") or ()})
        idx.severity_counts = Counter({str(k): int(v) for k, v in (data.get("severity_counts") or {}).items()})
        idx.trade_gaps = [TradeGapRecord.from_dict(g) for g in data.get("trade_gaps") or ()]
        idx.trade_gap_total_events = int(data.get("trade_gap_total_events", 0))
        idx.trade_gap_total_missing_slots = int(data.get("trade_gap_total_missing_slots", 0))
        idx.rest_trade_samples = [dict(x) for x in data.get("rest_trade_samples") or ()]
        idx._rest_sample_bucket_counts = Counter({
            (str(a), str(b)): int(v) for a, b, v in data.get("rest_sample_bucket_counts") or ()
        })
        return idx
