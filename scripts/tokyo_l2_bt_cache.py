"""Verified conversion cache helpers for Tokyo L2 backtesting.

Allows converted `.npz` artifacts (signal BBO, maker L2 HBT, maker L1 BBO, edges,
stream report) to be generated once per `(date, symbol, exchange)` and reused across
all strategy models, research stages, and optional private cache directories.

Verification is strictly fail-closed: cache reuse requires exact match of:
  - signal_exchange, making_exchange, base_symbol, date_utc
  - converter version & converter script SHA-256 hashes
  - contract_spec_sha256
  - ordered list of source partition manifest/data SHA-256 hashes
  - SHA-256 hashes of every converted `.npz` artifact in the cache directory
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

CACHE_MANIFEST_FILE = "cache_manifest.json"
REQUIRED_ARTIFACT_KINDS = ("binance_bbo", "follower_l2_hbt", "follower_l1_bbo")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def converter_code_sha256(script_paths: list[Path]) -> str:
    """Deterministic digest over the active converter & adapter source files."""
    h = hashlib.sha256()
    for p in sorted((Path(x) for x in script_paths), key=lambda x: x.name):
        h.update(p.name.encode("utf-8"))
        h.update(b"\0")
        h.update(sha256_file(p).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()


def source_partitions_digest(partitions: list[dict[str, Any]]) -> str:
    """Deterministic SHA-256 over the verified source partition hashes."""
    canonical = sorted(
        (
            str(p["exchange"]),
            str(p["window_id"]),
            str(p["manifest_sha256"]),
            str(p["data_sha256"]),
        )
        for p in partitions
    )
    return hashlib.sha256(json.dumps(canonical, separators=(",", ":")).encode("utf-8")).hexdigest()


def compute_cache_key(
    *,
    signal_exchange: str,
    making_exchange: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    converter_sha256: str,
    converter_version: str,
    contract_spec_sha256: str,
) -> str:
    payload = {
        "signal_exchange": signal_exchange,
        "making_exchange": making_exchange,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "contract_spec_sha256": contract_spec_sha256,
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:24]


def write_cache_manifest(
    converted_dir: Path,
    *,
    signal_exchange: str,
    making_exchange: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    converter_sha256: str,
    converter_version: str,
    contract_spec_sha256: str,
    stream_report: dict[str, Any],
) -> dict[str, Any]:
    """Write a self-verifying cache_manifest.json alongside converted `.npz` artifacts."""
    converted_dir = Path(converted_dir)
    artifacts = {}
    for item in stream_report.get("artifacts", []):
        kind = str(item["kind"])
        fname = str(item["path"])
        fpath = converted_dir / fname
        if not fpath.is_file():
            raise FileNotFoundError(f"missing converted artifact for cache manifest: {fpath}")
        actual = sha256_file(fpath)
        if actual != item.get("sha256"):
            raise ValueError(f"artifact SHA-256 mismatch while writing cache manifest: {fname}")
        artifacts[kind] = {"file": fname, "rows": int(item["rows"]), "sha256": actual}
    for req in REQUIRED_ARTIFACT_KINDS:
        if req not in artifacts:
            raise ValueError(f"stream_report missing required artifact kind {req!r}")
    cache_key = compute_cache_key(
        signal_exchange=signal_exchange,
        making_exchange=making_exchange,
        base_symbol=base_symbol,
        date_utc=date_utc,
        source_sha256=source_sha256,
        converter_sha256=converter_sha256,
        converter_version=converter_version,
        contract_spec_sha256=contract_spec_sha256,
    )
    manifest = {
        "schema": "tokyo_l2_converted_cache_v1",
        "cache_key": cache_key,
        "signal_exchange": signal_exchange,
        "making_exchange": making_exchange,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "contract_spec_sha256": contract_spec_sha256,
        "stream_status": stream_report.get("status"),
        "artifacts": artifacts,
    }
    (converted_dir / CACHE_MANIFEST_FILE).write_text(
        json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    return manifest


def verify_cache_dir(
    cache_dir: Path,
    *,
    signal_exchange: str,
    making_exchange: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    converter_sha256: str,
    converter_version: str,
    contract_spec_sha256: str,
) -> tuple[bool, str, dict[str, Any] | None]:
    """Fail-closed verification of a converted artifact cache directory."""
    cache_dir = Path(cache_dir)
    mpath = cache_dir / CACHE_MANIFEST_FILE
    if not mpath.is_file():
        return False, "missing_cache_manifest", None
    try:
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
    except Exception as exc:
        return False, f"unreadable_cache_manifest:{exc}", None

    expected_fields = {
        "schema": "tokyo_l2_converted_cache_v1",
        "signal_exchange": signal_exchange,
        "making_exchange": making_exchange,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "contract_spec_sha256": contract_spec_sha256,
    }
    for k, exp in expected_fields.items():
        if manifest.get(k) != exp:
            return False, f"cache_mismatch:{k}", None

    expected_key = compute_cache_key(
        signal_exchange=signal_exchange,
        making_exchange=making_exchange,
        base_symbol=base_symbol,
        date_utc=date_utc,
        source_sha256=source_sha256,
        converter_sha256=converter_sha256,
        converter_version=converter_version,
        contract_spec_sha256=contract_spec_sha256,
    )
    if manifest.get("cache_key") != expected_key:
        return False, "cache_mismatch:cache_key", None

    artifacts = manifest.get("artifacts") or {}
    for req in REQUIRED_ARTIFACT_KINDS:
        if req not in artifacts:
            return False, f"missing_artifact_entry:{req}", None
    for kind, info in artifacts.items():
        fname = str(info.get("file") or "")
        if Path(fname).name != fname:
            return False, f"unsafe_artifact_name:{kind}", None
        fpath = cache_dir / fname
        if not fpath.is_file():
            return False, f"missing_artifact_file:{fname}", None
        if sha256_file(fpath) != info.get("sha256"):
            return False, f"corrupted_artifact_sha256:{fname}", None

    sr_path = cache_dir / "stream_report.json"
    if not sr_path.is_file():
        return False, "missing_stream_report", None
    return True, "cache_hit_verified", manifest


# ---------------------------------------------------------------------------
# Decoupled per-exchange persistent cache v2 (`tokyo_l2_converted_cache_v2`)
# Enables Binance BBO (`signal_bbo`) to be stored once and shared across
# `gate_futures`, `bybit_linear`, and `bitget_v3` (`maker_market`).
# ---------------------------------------------------------------------------

CACHE_SCHEMA_V2 = "tokyo_l2_converted_cache_v2"
VALID_CACHE_ROLES = frozenset({"signal_bbo", "maker_market"})
VALID_CACHE_TIERS = frozenset({"formal", "diagnostic"})
REQUIRED_ARTIFACT_KINDS_BY_ROLE: dict[str, tuple[str, ...]] = {
    "signal_bbo": ("binance_bbo",),
    "maker_market": ("follower_l2_hbt", "follower_l1_bbo"),
}


def compute_exchange_cache_key(
    *,
    exchange: str,
    cache_role: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    converter_sha256: str,
    converter_version: str,
    contract_spec_sha256: str | None = None,
    tier: str = "formal",
    cross_day_seed_sha256: str | None = None,
) -> str:
    if cache_role not in VALID_CACHE_ROLES:
        raise ValueError(f"invalid cache_role={cache_role!r}")
    if tier not in VALID_CACHE_TIERS:
        raise ValueError(f"invalid tier={tier!r}")
    payload = {
        "schema": CACHE_SCHEMA_V2,
        "tier": tier,
        "exchange": exchange,
        "cache_role": cache_role,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "contract_spec_sha256": contract_spec_sha256 or "",
    }
    if cross_day_seed_sha256:
        payload["cross_day_seed_sha256"] = str(cross_day_seed_sha256)
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()[:24]


def write_exchange_cache_manifest(
    converted_dir: Path,
    *,
    exchange: str,
    cache_role: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    source_partition_count: int,
    converter_sha256: str,
    converter_version: str,
    artifacts_spec: dict[str, dict[str, Any]],
    report_file: str,
    stream_status: str,
    tier: str = "formal",
    contract_spec_sha256: str | None = None,
    contract_spec_file: str | None = None,
    contract_spec_summary: dict[str, Any] | None = None,
    archive_revision_digest: str = "",
    dependency_versions: dict[str, Any] | None = None,
    qa_binding: dict[str, Any] | None = None,
    eligibility_status: str = "",
    cross_day_seed_sha256: str | None = None,
    cross_day_seed_provenance: dict[str, Any] | None = None,
    allow_known_gaps_for_formal: bool = False,
) -> dict[str, Any]:
    """Write a self-verifying v2 per-exchange `cache_manifest.json`."""
    if cache_role not in VALID_CACHE_ROLES:
        raise ValueError(f"invalid cache_role={cache_role!r}")
    if tier not in VALID_CACHE_TIERS:
        raise ValueError(f"invalid tier={tier!r}")
    if tier == "formal":
        allowed_formal = ("ok", "ok_with_known_gaps") if allow_known_gaps_for_formal else ("ok",)
        if stream_status not in allowed_formal:
            raise ValueError(f"refusing to write formal cache manifest with stream_status={stream_status!r}")

    converted_dir = Path(converted_dir)
    if Path(report_file).name != report_file or not (converted_dir / report_file).is_file():
        raise FileNotFoundError(f"missing report file {report_file!r} in {converted_dir}")

    verified_artifacts: dict[str, dict[str, Any]] = {}
    for kind, info in sorted(artifacts_spec.items()):
        fname = str(info["file"])
        if Path(fname).name != fname:
            raise ValueError(f"unsafe artifact filename {fname!r}")
        fpath = converted_dir / fname
        if not fpath.is_file():
            raise FileNotFoundError(f"missing converted artifact: {fpath}")
        actual_sha = sha256_file(fpath)
        if info.get("sha256") and actual_sha != info["sha256"]:
            raise ValueError(f"artifact SHA-256 mismatch for {fname}")
        verified_artifacts[kind] = {
            "file": fname,
            "rows": int(info.get("rows", 0)),
            "bytes": int(fpath.stat().st_size),
            "sha256": actual_sha,
        }

    for req in REQUIRED_ARTIFACT_KINDS_BY_ROLE[cache_role]:
        if req not in verified_artifacts:
            raise ValueError(f"missing required v2 artifact kind {req!r} for role={cache_role!r}")

    aux_files: dict[str, dict[str, Any]] = {
        "stream_report": {
            "file": report_file,
            "bytes": int((converted_dir / report_file).stat().st_size),
            "sha256": sha256_file(converted_dir / report_file),
        }
    }
    if contract_spec_file:
        if Path(contract_spec_file).name != contract_spec_file or not (converted_dir / contract_spec_file).is_file():
            raise FileNotFoundError(f"missing contract_spec_file {contract_spec_file!r}")
        aux_files["contract_spec"] = {
            "file": contract_spec_file,
            "bytes": int((converted_dir / contract_spec_file).stat().st_size),
            "sha256": sha256_file(converted_dir / contract_spec_file),
        }

    seed_sha = str(cross_day_seed_sha256 or "")
    cache_key = compute_exchange_cache_key(
        exchange=exchange,
        cache_role=cache_role,
        base_symbol=base_symbol,
        date_utc=date_utc,
        source_sha256=source_sha256,
        converter_sha256=converter_sha256,
        converter_version=converter_version,
        contract_spec_sha256=contract_spec_sha256,
        tier=tier,
        cross_day_seed_sha256=seed_sha or None,
    )
    manifest: dict[str, Any] = {
        "schema": CACHE_SCHEMA_V2,
        "tier": tier,
        "cache_key": cache_key,
        "exchange": exchange,
        "cache_role": cache_role,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "source_partition_count": int(source_partition_count),
        "archive_revision_digest": str(archive_revision_digest or ""),
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "dependency_versions": dict(dependency_versions or {}),
        "contract_spec_sha256": contract_spec_sha256 or "",
        "contract_spec_summary": contract_spec_summary,
        "cross_day_seed_sha256": seed_sha,
        "cross_day_seed_provenance": cross_day_seed_provenance,
        "formal_bounded_gaps_allowed": bool(allow_known_gaps_for_formal and stream_status == "ok_with_known_gaps"),
        "qa_binding": dict(qa_binding or {}),
        "eligibility_status": str(eligibility_status or ""),
        "stream_status": stream_status,
        "artifacts": verified_artifacts,
        "aux_files": aux_files,
    }
    (converted_dir / CACHE_MANIFEST_FILE).write_text(
        json.dumps(manifest, indent=2, sort_keys=True, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return manifest


def verify_exchange_cache_dir(
    cache_dir: Path,
    *,
    exchange: str,
    cache_role: str,
    base_symbol: str,
    date_utc: str,
    source_sha256: str,
    converter_sha256: str,
    converter_version: str,
    contract_spec_sha256: str | None = None,
    tier: str = "formal",
    expected_qa_rules_sha: str | None = None,
    cross_day_seed_sha256: str | None = None,
) -> tuple[bool, str, dict[str, Any] | None]:
    """Fail-closed verification of a decoupled per-exchange v2 cache directory."""
    cache_dir = Path(cache_dir)
    mpath = cache_dir / CACHE_MANIFEST_FILE
    if not mpath.is_file():
        return False, "missing_cache_manifest", None
    try:
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
    except Exception as exc:
        return False, f"unreadable_cache_manifest:{exc}", None

    expected_fields = {
        "schema": CACHE_SCHEMA_V2,
        "tier": tier,
        "exchange": exchange,
        "cache_role": cache_role,
        "base_symbol": base_symbol,
        "date_utc": date_utc,
        "source_sha256": source_sha256,
        "converter_sha256": converter_sha256,
        "converter_version": converter_version,
        "contract_spec_sha256": contract_spec_sha256 or "",
    }
    for k, exp in expected_fields.items():
        if manifest.get(k) != exp:
            return False, f"cache_mismatch:{k}", None

    exp_seed_sha = str(cross_day_seed_sha256 or "")
    got_seed_sha = str(manifest.get("cross_day_seed_sha256") or "")
    if got_seed_sha != exp_seed_sha:
        return False, "cache_mismatch:cross_day_seed_sha256", None

    if tier == "formal":
        st = manifest.get("stream_status")
        ok_bounded = st == "ok_with_known_gaps" and bool(manifest.get("formal_bounded_gaps_allowed"))
        if st != "ok" and not ok_bounded:
            return False, f"formal_cache_invalid_stream_status:{st}", None

    if expected_qa_rules_sha:
        qa_b = manifest.get("qa_binding") or {}
        if qa_b.get("expected_protocol_rules_sha") != expected_qa_rules_sha:
            return False, "cache_mismatch:expected_protocol_rules_sha", None

    expected_key = compute_exchange_cache_key(
        exchange=exchange,
        cache_role=cache_role,
        base_symbol=base_symbol,
        date_utc=date_utc,
        source_sha256=source_sha256,
        converter_sha256=converter_sha256,
        converter_version=converter_version,
        contract_spec_sha256=contract_spec_sha256,
        tier=tier,
        cross_day_seed_sha256=exp_seed_sha or None,
    )
    if manifest.get("cache_key") != expected_key:
        return False, "cache_mismatch:cache_key", None

    artifacts = manifest.get("artifacts") or {}
    for req in REQUIRED_ARTIFACT_KINDS_BY_ROLE[cache_role]:
        if req not in artifacts:
            return False, f"missing_artifact_entry:{req}", None
    for kind, info in artifacts.items():
        fname = str(info.get("file") or "")
        if not fname or Path(fname).name != fname:
            return False, f"unsafe_artifact_name:{kind}", None
        fpath = cache_dir / fname
        if not fpath.is_file():
            return False, f"missing_artifact_file:{fname}", None
        if sha256_file(fpath) != info.get("sha256"):
            return False, f"corrupted_artifact_sha256:{fname}", None

    aux = manifest.get("aux_files") or {}
    if "stream_report" not in aux:
        return False, "missing_stream_report_entry", None
    for kind, info in aux.items():
        fname = str(info.get("file") or "")
        if not fname or Path(fname).name != fname:
            return False, f"unsafe_aux_name:{kind}", None
        fpath = cache_dir / fname
        if not fpath.is_file():
            return False, f"missing_aux_file:{fname}", None
        if sha256_file(fpath) != info.get("sha256"):
            return False, f"corrupted_aux_sha256:{fname}", None

    return True, "cache_v2_hit_verified", manifest

