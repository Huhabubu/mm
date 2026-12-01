"""Unified incremental raw market data audit package for Tokyo L2 archives.

Strictly scoped to read-only data auditing (no NPZ conversion, no strategy backtest,
no production collector edits, no formal eligibility gate modifications).

Reuses verified primitives from `scripts/tokyo_l2_raw_audit.py` (`FastDepthBook`,
`FastHistogram`, `ChannelStats`, interval/coverage utilities) and `scripts/tokyo_l2_bt_fetch.py`
/ `hourly_incremental_qa.py` archive verification helpers.
"""
from __future__ import annotations

import sys
from pathlib import Path

AUDIT_SCHEMA_VERSION = "tokyo_l2_unified_incremental_audit_v2"
ALLOWED_AUDIT_DATES = frozenset({
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
})

# Ensure scripts/ is importable so we directly reuse verified audit primitives.
_REPO_ROOT = Path(__file__).resolve().parents[1]
_SCRIPTS_DIR = _REPO_ROOT / "scripts"
if _SCRIPTS_DIR.is_dir() and str(_SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPTS_DIR))

__all__ = [
    "AUDIT_SCHEMA_VERSION",
    "ALLOWED_AUDIT_DATES",
]
