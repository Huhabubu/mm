"""Atomic compressed state checkpointing and failure recovery for incremental audits."""
from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

from audit import AUDIT_SCHEMA_VERSION


def save_checkpoint(path: Path, payload: dict[str, Any]) -> int:
    """Atomically write a gzip-compressed JSON checkpoint; returns written bytes."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    with gzip.open(tmp, "wb", compresslevel=3) as gz:
        gz.write(raw)
    tmp.replace(path)
    return path.stat().st_size


def load_checkpoint(path: Path) -> dict[str, Any]:
    """Load a gzip-compressed (or plain JSON) checkpoint file."""
    path = Path(path)
    if path.suffix == ".gz":
        with gzip.open(path, "rb") as gz:
            return json.loads(gz.read().decode("utf-8"))
    return json.loads(path.read_text(encoding="utf-8"))


def build_run_checkpoint(
    *,
    exchange: str,
    date_utc: str,
    enabled_checks: list[str],
    shared_state_dict: dict[str, Any],
    anomaly_index_dict: dict[str, Any],
    checks_state: dict[str, Any],
) -> dict[str, Any]:
    return {
        "schema": AUDIT_SCHEMA_VERSION,
        "kind": "incremental_audit_checkpoint",
        "exchange": exchange,
        "date_utc": date_utc,
        "enabled_checks": sorted(enabled_checks),
        "shared_state": shared_state_dict,
        "anomaly_index": anomaly_index_dict,
        "checks_state": checks_state,
    }


def validate_run_checkpoint(
    ckpt: dict[str, Any],
    *,
    exchange: str,
    date_utc: str,
    enabled_checks: list[str],
) -> None:
    if ckpt.get("kind") != "incremental_audit_checkpoint":
        raise ValueError(f"Invalid checkpoint kind: {ckpt.get('kind')!r}")
    if ckpt.get("exchange") != exchange or ckpt.get("date_utc") != date_utc:
        raise ValueError(
            f"Checkpoint target mismatch: expected ({exchange}, {date_utc}), "
            f"got ({ckpt.get('exchange')}, {ckpt.get('date_utc')})"
        )
    if sorted(ckpt.get("enabled_checks") or ()) != sorted(enabled_checks):
        raise ValueError(
            f"Checkpoint enabled_checks mismatch: checkpoint={ckpt.get('enabled_checks')}, "
            f"requested={sorted(enabled_checks)}"
        )
