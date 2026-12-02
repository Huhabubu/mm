"""Atomic compressed state checkpointing, provenance binding, and cross-day seed validation (Review Item 5)."""
from __future__ import annotations

from datetime import datetime, timedelta
from functools import lru_cache
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
from typing import Any

from audit import AUDIT_SCHEMA_VERSION


@lru_cache(maxsize=1)
def _detect_git_head_sha() -> str:
    repo_root = Path(__file__).resolve().parent.parent
    try:
        out = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(repo_root),
            stderr=subprocess.DEVNULL,
            timeout=2.0,
        )
        sha = out.decode("utf-8").strip()
        if sha:
            return sha
    except Exception:
        pass
    return AUDIT_SCHEMA_VERSION


def get_audit_code_version(explicit_version: str | None = None) -> str:
    """Return explicit code version if supplied, else current git HEAD SHA / schema fallback."""
    if explicit_version and str(explicit_version).strip():
        return str(explicit_version).strip()
    return _detect_git_head_sha()


VOLATILE_SPEC_META_KEYS = frozenset({"meta_file", "reply_wall_ns", "raw_sha256", "spec_sha256"})


def compute_contract_specs_sha256(
    contract_specs: dict[str, dict[str, Any]] | None,
    multipliers: dict[str, float] | None = None,
) -> str:
    """Deterministic SHA-256 over economic contract specs (excluding volatile daily poll metadata) and multipliers."""
    clean_specs: dict[str, dict[str, Any]] = {}
    for sym, spec in sorted((contract_specs or {}).items()):
        if isinstance(spec, dict):
            clean_specs[str(sym)] = {
                k: v for k, v in sorted(spec.items()) if k not in VOLATILE_SPEC_META_KEYS
            }
    payload = {
        "contract_specs": clean_specs,
        "multipliers": {str(k): float(v) for k, v in sorted((multipliers or {}).items())},
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def build_completed_partition_digests(partition_summaries: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Build deterministic digest map for every completed partition scanned so far."""
    digests: dict[str, dict[str, Any]] = {}
    for ps in partition_summaries:
        wid = str(ps["window_id"])
        digests[wid] = {
            "actual_sha256": str(ps.get("actual_sha256") or ""),
            "bytes": int(ps.get("bytes") or 0),
            "first_rx_seq": ps.get("first_rx_seq"),
            "last_rx_seq": ps.get("last_rx_seq"),
            "data_lines": int(ps.get("data_lines") or 0),
            "meta_lines": int(ps.get("meta_lines") or 0),
        }
    return digests


def save_checkpoint(path: Path, payload: dict[str, Any]) -> int:
    """Atomically write a gzip-compressed JSON checkpoint; returns written bytes."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        import orjson  # type: ignore

        raw = orjson.dumps(payload)
    except Exception:
        raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    with gzip.open(tmp, "wb", compresslevel=3) as gz:
        gz.write(raw)
    tmp.replace(path)
    return path.stat().st_size


def load_checkpoint(path: Path) -> dict[str, Any]:
    """Load a gzip-compressed (or plain JSON) checkpoint file."""
    path = Path(path)
    raw = gzip.decompress(path.read_bytes()) if path.suffix == ".gz" else path.read_bytes()
    try:
        import orjson  # type: ignore

        return orjson.loads(raw)
    except Exception:
        return json.loads(raw.decode("utf-8"))


def build_run_checkpoint(
    *,
    exchange: str,
    date_utc: str,
    enabled_checks: list[str],
    shared_state_dict: dict[str, Any],
    anomaly_index_dict: dict[str, Any],
    checks_state: dict[str, Any],
    code_version: str = "",
    input_version: dict[str, Any] | None = None,
    contract_specs_sha256: str = "",
    completed_partition_digests: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "schema": AUDIT_SCHEMA_VERSION,
        "kind": "incremental_audit_checkpoint",
        "exchange": exchange,
        "date_utc": date_utc,
        "enabled_checks": sorted(enabled_checks),
        "code_version": code_version,
        "input_version": dict(input_version or {}),
        "contract_specs_sha256": contract_specs_sha256,
        "completed_partition_digests": dict(completed_partition_digests or {}),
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
    code_version: str | None = None,
    input_version: dict[str, Any] | None = None,
    contract_specs_sha256: str | None = None,
    expected_window_ids: set[str] | None = None,
) -> None:
    """Strictly verify checkpoint identity, code/archive/spec versions, and completed partition digests."""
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

    ckpt_code = str(ckpt.get("code_version") or "")
    if code_version and ckpt_code and ckpt_code != code_version:
        raise ValueError(
            f"Checkpoint code_version mismatch: checkpoint={ckpt_code!r} != current={code_version!r}"
        )

    ckpt_in = ckpt.get("input_version")
    if input_version is not None and ckpt_in is not None:
        if dict(ckpt_in) != dict(input_version):
            raise ValueError(
                f"Checkpoint input_version mismatch: checkpoint={ckpt_in!r} != current={input_version!r}"
            )

    ckpt_spec_sha = str(ckpt.get("contract_specs_sha256") or "")
    if contract_specs_sha256 and ckpt_spec_sha and ckpt_spec_sha != contract_specs_sha256:
        raise ValueError(
            f"Checkpoint contract_specs_sha256 mismatch: checkpoint={ckpt_spec_sha!r} != current={contract_specs_sha256!r}"
        )

    completed_windows = list((ckpt.get("shared_state") or {}).get("completed_windows") or ())
    digests = ckpt.get("completed_partition_digests")
    if digests is not None:
        if set(digests.keys()) != set(completed_windows):
            raise ValueError(
                "Checkpoint completed_partition_digests keys do not match shared_state.completed_windows"
            )
        if expected_window_ids is not None:
            unknown = sorted(set(digests.keys()) - set(expected_window_ids))
            if unknown:
                raise ValueError(
                    f"Checkpoint contains completed partitions absent from current source: {unknown[:5]}"
                )


def validate_cross_day_seed(
    seed_ckpt: dict[str, Any],
    *,
    exchange: str,
    date_utc: str,
    contract_specs_sha256: str = "",
    allow_partial_seed_for_test: bool = False,
) -> dict[str, Any]:
    """Strictly validate a prior-day stitch checkpoint before trusting it as Day D+1 initial book.

    Enforces (Review Item 5):
      1. Exact exchange match.
      2. Calendar date adjacency (`prior_date + 1 day == date_utc`).
      3. Prior day complete 96-window coverage (unless `allow_partial_seed_for_test=True`).
      4. Zero prior-day archive failures (SHA-256, decompress, manifest).
      5. Compatible contract specifications (if recorded on both sides).
      6. Present `last_rx_seq` and `last_boot_id` so Day D+1 stream continuity can be checked.
      7. At least one valid anchored symbol book in the seed checkpoint.
    """
    errors: list[str] = []
    seed_ex = str(seed_ckpt.get("exchange") or "")
    prior_date = str(seed_ckpt.get("date_utc") or "")

    if seed_ex != exchange:
        errors.append(f"exchange_mismatch:{seed_ex}!={exchange}")

    date_adjacent = False
    try:
        dt_prev = datetime.strptime(prior_date, "%Y-%m-%d").date()
        dt_curr = datetime.strptime(date_utc, "%Y-%m-%d").date()
        if dt_prev + timedelta(days=1) == dt_curr:
            date_adjacent = True
        else:
            errors.append(f"non_adjacent_date:{prior_date}->{date_utc}")
    except ValueError:
        errors.append(f"invalid_date_format:{prior_date}->{date_utc}")

    prior_complete_96 = bool(seed_ckpt.get("complete_96_windows", False))
    if not prior_complete_96 and not allow_partial_seed_for_test:
        errors.append(
            f"prior_day_incomplete_coverage:unique_windows={seed_ckpt.get('unique_windows_scanned', seed_ckpt.get('partitions_scanned', 0))}"
        )

    prior_archive_errors = int(seed_ckpt.get("archive_error_count", 0))
    if prior_archive_errors > 0:
        errors.append(f"prior_day_archive_errors:{prior_archive_errors}")

    seed_spec_sha = str(seed_ckpt.get("contract_specs_sha256") or "")
    spec_match: bool | None = None
    if seed_spec_sha and contract_specs_sha256:
        spec_match = (seed_spec_sha == contract_specs_sha256)
        if not spec_match:
            errors.append(f"contract_specs_mismatch:{seed_spec_sha[:12]}!={contract_specs_sha256[:12]}")

    if seed_ckpt.get("last_rx_seq") is None:
        errors.append("missing_prior_last_rx_seq")
    if not seed_ckpt.get("last_boot_id"):
        errors.append("missing_prior_last_boot_id")

    valid_anchored_symbols = 0
    for sdata in (seed_ckpt.get("symbols") or {}).values():
        if (
            isinstance(sdata, dict)
            and sdata.get("depth_anchored")
            and sdata.get("depth_valid")
            and sdata.get("depth_seq") is not None
            and sdata.get("depth_unavail_open_ns") is None
        ):
            valid_anchored_symbols += 1
    if valid_anchored_symbols == 0:
        errors.append("no_valid_anchored_symbol_books")

    return {
        "accepted": len(errors) == 0,
        "errors": errors,
        "prior_date": prior_date,
        "target_date": date_utc,
        "date_adjacent": date_adjacent,
        "prior_complete_96_windows": prior_complete_96,
        "prior_archive_error_count": prior_archive_errors,
        "spec_match": spec_match,
        "valid_anchored_symbols_in_seed": valid_anchored_symbols,
        "allow_partial_seed_for_test": bool(allow_partial_seed_for_test),
        "revoked_at_stream_start": False,
    }
