#!/usr/bin/env python3
"""Unified incremental data audit runner.

Coordinates:
  - Strict holdout guard (`2026-11-30` and later hard-blocked)
  - Bounded ordered prefetch queue (overlapping download/staging with sequential scanning)
  - Single-pass `UnifiedStreamReader` + `SharedExchangeState`
  - Independently toggleable check modules (`base_parity`, `cross_channel`,
    `trade_integrity`, `timestamp_decomp`, `switch_boundary`, `price_grid`)
  - Atomic periodic checkpointing bound to code/archive/spec/partition digests & lossless `--resume`
  - Strict cross-day orderbook stitching validation via `--seed-checkpoint` and `day_end_checkpoint`
  - Strict 96-window full-UTC-day completeness verification in `full_day_mode`
  - Lossless per-partition trade-gap streaming, unified anomaly index, 1s mid grid, and audit report
"""
from __future__ import annotations

import json
from pathlib import Path
import shutil
import time
from typing import Any

from audit import ALLOWED_AUDIT_DATES, AUDIT_SCHEMA_VERSION
from audit.anomaly_index import AnomalyIndex
from audit.checks import (
    ALL_CHECKS,
    BaseAuditCheck,
    DEFAULT_INCREMENTAL_CHECKS,
    build_check_registry,
)
from audit.checks.price_grid import PriceGridCheck
from audit.checkpoint import (
    build_completed_partition_digests,
    build_run_checkpoint,
    compute_contract_specs_sha256,
    get_audit_code_version,
    load_checkpoint,
    save_checkpoint,
    validate_cross_day_seed,
    validate_run_checkpoint,
)
from audit.prefetch import OrderedBoundedPrefetcher, PartitionSource
from audit.shared_state import SharedExchangeState
from audit.stream_reader import UnifiedStreamReader
from scripts.tokyo_l2_raw_audit import JSON_BACKEND, NS, peak_rss_mb


def expected_utc_day_window_ids(date_utc: str) -> list[str]:
    """Return the exact 96 canonical 15-minute UTC window IDs for `date_utc` (`00:00Z..23:45Z`)."""
    return [f"{date_utc}T{h:02d}:{m:02d}Z" for h in range(24) for m in (0, 15, 30, 45)]


def run_exchange_day_audit(
    *,
    exchange: str,
    date_utc: str,
    source: PartitionSource,
    out_dir: Path,
    enabled_checks: tuple[str, ...] | list[str] = DEFAULT_INCREMENTAL_CHECKS,
    multipliers: dict[str, float] | None = None,
    contract_specs: dict[str, dict[str, Any]] | None = None,
    chrony_info: dict[str, Any] | None = None,
    spec_isolations: dict[str, list[tuple[int, int]]] | None = None,
    prefetch_size: int = 4,
    download_workers: int = 2,
    checkpoint_every: int = 16,
    checkpoint_path: Path | None = None,
    resume: bool = False,
    seed_checkpoint_path: Path | None = None,
    write_day_end_stitch: bool = True,
    input_version: dict[str, Any] | None = None,
    code_version: str | None = None,
    full_day_mode: bool = False,
    max_anomalies_per_category: int = 500,
    stop_after_partitions: int | None = None,
    allow_any_date_for_test: bool = False,
    allow_partial_seed_for_test: bool = False,
    cleanup_intraday_checkpoint_on_complete: bool = False,
) -> dict[str, Any]:
    """Run unified single-pass incremental audit for one `(exchange, date_utc)`."""
    if not allow_any_date_for_test and date_utc not in ALLOWED_AUDIT_DATES:
        raise ValueError(
            f"Date {date_utc!r} is outside allowed 7-day audit window {sorted(ALLOWED_AUDIT_DATES)}; "
            "2026-11-30 independent holdout and later dates are strictly forbidden."
        )

    registry = build_check_registry()
    checks_list = [str(c) for c in enabled_checks]
    for name in checks_list:
        if name not in registry:
            raise ValueError(f"Unknown audit check module {name!r}; available: {ALL_CHECKS}")

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    ckpt_path = checkpoint_path or (out_dir / f"checkpoint_{exchange}_{date_utc}.json.gz")
    gap_stream_dir = out_dir / f".trade_gap_stream_{exchange}_{date_utc}"

    resolved_code_version = get_audit_code_version(code_version)
    resolved_input_version = dict(input_version or {})

    t0 = time.perf_counter()
    need_trade_dedup = any(
        c in ("base_parity", "cross_channel", "trade_integrity", "timestamp_decomp", "switch_boundary")
        for c in checks_list
    )
    need_bbo_ring = "cross_channel" in checks_list

    state = SharedExchangeState(
        exchange,
        date_utc,
        multipliers=multipliers,
        contract_specs=contract_specs,
        chrony_info=chrony_info,
        spec_isolations=spec_isolations,
        enable_full_trade_dedup=need_trade_dedup,
        bbo_ring_enabled=need_bbo_ring,
    )
    spec_sha = compute_contract_specs_sha256(state.contract_specs, state.multipliers)

    anomalies = AnomalyIndex(max_records_per_category=max_anomalies_per_category)
    anomalies.configure_trade_gap_stream(gap_stream_dir)
    check_instances: list[BaseAuditCheck] = [registry[name](state, anomalies) for name in checks_list]
    check_by_name = {c.name: c for c in check_instances}

    all_tasks = source.list_tasks()
    all_source_window_ids = {t.window_id for t in all_tasks}

    resumed_from_checkpoint = False
    if resume and ckpt_path.is_file():
        ckpt = load_checkpoint(ckpt_path)
        validate_run_checkpoint(
            ckpt,
            exchange=exchange,
            date_utc=date_utc,
            enabled_checks=checks_list,
            code_version=resolved_code_version,
            input_version=resolved_input_version,
            contract_specs_sha256=spec_sha,
            expected_window_ids=all_source_window_ids,
        )
        state.restore_from_checkpoint(ckpt["shared_state"])
        anomalies = AnomalyIndex.from_checkpoint(ckpt["anomaly_index"])
        anomalies.configure_trade_gap_stream(gap_stream_dir)
        for chk in check_instances:
            chk.anomalies = anomalies
            chk.restore_from_checkpoint((ckpt.get("checks_state") or {}).get(chk.name) or {})
        resumed_from_checkpoint = True
    elif seed_checkpoint_path is not None:
        seed_ckpt = load_checkpoint(Path(seed_checkpoint_path))
        seed_val = validate_cross_day_seed(
            seed_ckpt,
            exchange=exchange,
            date_utc=date_utc,
            contract_specs_sha256=spec_sha,
            allow_partial_seed_for_test=allow_partial_seed_for_test,
        )
        state.apply_cross_day_seed(seed_ckpt, validation_result=seed_val)
        if not seed_val["accepted"]:
            anomalies.add(
                check_name="core_stream",
                severity="warning",
                category="cross_day_seed_rejected",
                exchange=exchange,
                date_utc=date_utc,
                symbol="ALL",
                channel="ALL",
                window_id="",
                start_wall_ns=state.day_start_ns,
                end_wall_ns=state.day_start_ns,
                duration_ms=0.0,
                root_cause_status="confirmed",
                summary=f"Cross-day seed checkpoint rejected: {'; '.join(seed_val['errors'])}",
                evidence=seed_val,
            )

    completed_set = set(state.completed_windows)
    remaining_tasks = [t for t in all_tasks if t.window_id not in completed_set]

    reader = UnifiedStreamReader(state, check_instances, anomalies=anomalies)
    prefetcher = OrderedBoundedPrefetcher(
        source,
        remaining_tasks,
        prefetch_size=prefetch_size,
        download_workers=download_workers,
    )

    scan_elapsed_s = 0.0
    partitions_this_run = 0
    lines_before = state.total_lines
    stopped_early_for_test = False

    def _save_current_checkpoint() -> None:
        ckpt_payload = build_run_checkpoint(
            exchange=exchange,
            date_utc=date_utc,
            enabled_checks=checks_list,
            shared_state_dict=state.to_checkpoint(include_seen_trades=True),
            anomaly_index_dict=anomalies.to_checkpoint(),
            checks_state={c.name: c.to_checkpoint() for c in check_instances},
            code_version=resolved_code_version,
            input_version=resolved_input_version,
            contract_specs_sha256=spec_sha,
            completed_partition_digests=build_completed_partition_digests(state.partition_summaries),
        )
        save_checkpoint(ckpt_path, ckpt_payload)

    for ready in prefetcher.iter_ordered():
        t_sc = time.perf_counter()
        reader.scan_partition(ready.data_path, ready.manifest, ready.window_id)
        scan_elapsed_s += time.perf_counter() - t_sc
        partitions_this_run += 1

        if checkpoint_every > 0 and (state.partitions_scanned % checkpoint_every == 0):
            _save_current_checkpoint()

        if stop_after_partitions is not None and partitions_this_run >= stop_after_partitions:
            _save_current_checkpoint()
            stopped_early_for_test = True
            break

    total_elapsed_s = time.perf_counter() - t0
    lines_this_run = state.total_lines - lines_before

    if stopped_early_for_test:
        return {
            "schema": AUDIT_SCHEMA_VERSION,
            "status": "checkpointed_partial",
            "code_version": resolved_code_version,
            "contract_specs_sha256": spec_sha,
            "exchange": exchange,
            "date_utc": date_utc,
            "partitions_scanned": state.partitions_scanned,
            "checkpoint_path": str(ckpt_path),
            "resource_accounting": {
                "bytes_downloaded_this_run": prefetcher.total_bytes_fetched,
                "bytes_downloaded_mib": round(prefetcher.total_bytes_fetched / (2 ** 20), 4),
                "partitions_fetched_this_run": prefetcher.partitions_fetched,
                "unique_windows_scanned": len(state.window_scan_counts),
                "duplicate_partition_scans": sum(
                    c - 1 for c in state.window_scan_counts.values() if c > 1
                ),
                "peak_rss_mb": peak_rss_mb(),
            },
            "timing": {
                "total_elapsed_s": round(total_elapsed_s, 4),
                "scan_elapsed_s": round(scan_elapsed_s, 4),
                "fetch_wait_s": round(prefetcher.total_fetch_wait_s, 4),
                "worker_fetch_s": round(prefetcher.total_worker_fetch_s, 4),
            },
        }

    # Finalize all checks
    checks_output = {c.name: c.finalize() for c in check_instances}

    # Strict 96-window full UTC day verification (Review Item 6)
    expected_96 = expected_utc_day_window_ids(date_utc)
    expected_96_set = set(expected_96)
    scanned_unique_set = set(state.window_scan_counts.keys())
    missing_full_day_windows = sorted(expected_96_set - scanned_unique_set)
    unexpected_windows = sorted(scanned_unique_set - expected_96_set)
    duplicate_scans = sum(c - 1 for c in state.window_scan_counts.values() if c > 1)

    first_ps = state.partition_summaries[0] if state.partition_summaries else None
    last_ps = state.partition_summaries[-1] if state.partition_summaries else None
    covers_full_utc_day_bounds = bool(
        not missing_full_day_windows
        and not unexpected_windows
        and first_ps is not None
        and last_ps is not None
        and first_ps.get("first_wall_ns") is not None
        and last_ps.get("last_wall_ns") is not None
        and state.day_start_ns <= int(first_ps["first_wall_ns"]) < (state.day_start_ns + 900 * NS)
        and (state.day_end_ns - 900 * NS) <= int(last_ps["last_wall_ns"]) < state.day_end_ns
        and not state.decompress_failures
    )
    complete_96_windows = bool(
        not missing_full_day_windows
        and not unexpected_windows
        and duplicate_scans == 0
        and covers_full_utc_day_bounds
    )

    report_status = "complete"
    if full_day_mode and not complete_96_windows:
        report_status = "incomplete_day"
        anomalies.add(
            check_name="core_stream",
            severity="critical",
            category="incomplete_full_day",
            exchange=exchange,
            date_utc=date_utc,
            symbol="ALL",
            channel="ALL",
            window_id="",
            start_wall_ns=state.day_start_ns,
            end_wall_ns=state.day_end_ns,
            duration_ms=86_400_000.0,
            root_cause_status="confirmed",
            summary=(
                f"Full-day audit incomplete for ({exchange}, {date_utc}): "
                f"scanned {len(scanned_unique_set)}/96 unique windows, "
                f"missing={len(missing_full_day_windows)}, unexpected={len(unexpected_windows)}, "
                f"covers_day_bounds={covers_full_utc_day_bounds}"
            ),
            evidence={
                "unique_windows_scanned": len(scanned_unique_set),
                "missing_full_day_windows_count": len(missing_full_day_windows),
                "missing_full_day_windows_sample": missing_full_day_windows[:10],
                "unexpected_windows": unexpected_windows[:10],
                "covers_full_utc_day_bounds": covers_full_utc_day_bounds,
            },
        )

    # Write reusable artifacts: anomaly index, lossless final trade gaps, streaming gap events, REST samples
    anomaly_path = out_dir / f"anomaly_index_{exchange}_{date_utc}.jsonl"
    trade_gap_path = out_dir / f"trade_gaps_{exchange}_{date_utc}.jsonl"
    trade_gap_events_path = out_dir / f"trade_gap_events_{exchange}_{date_utc}.jsonl"
    rest_samples_path = out_dir / f"rest_trade_samples_{exchange}_{date_utc}.jsonl"
    anomalies.write_jsonl(anomaly_path, trade_gap_path, rest_samples_path, trade_gap_events_path)

    artifact_paths: dict[str, str] = {
        "anomaly_index": anomaly_path.name,
        "trade_gaps": trade_gap_path.name,
        "trade_gap_events": trade_gap_events_path.name,
        "rest_trade_samples": rest_samples_path.name,
    }

    if "price_grid" in check_by_name:
        pg = check_by_name["price_grid"]
        assert isinstance(pg, PriceGridCheck)
        grid_path = out_dir / f"mid_grid_{exchange}_{date_utc}.json.gz"
        pg.write_grid(grid_path)
        artifact_paths["mid_grid"] = grid_path.name

    if write_day_end_stitch:
        stitch_path = out_dir / f"day_end_checkpoint_{exchange}_{date_utc}.json.gz"
        save_checkpoint(
            stitch_path,
            state.to_day_end_stitch_checkpoint(
                complete_96_windows=complete_96_windows,
                contract_specs_sha256=spec_sha,
                code_version=resolved_code_version,
            ),
        )
        artifact_paths["day_end_checkpoint"] = stitch_path.name

    core_book_integrity = {
        sym: {
            "subscribed_depth": st.subscribed_depth,
            "bbo_crossed": st.core_bbo_crossed,
            "bbo_invalid": st.core_bbo_invalid,
            "l2_crossed": st.core_l2_crossed,
            "l2_chain_breaks": st.core_l2_chain_breaks,
            "l2_missing_anchor": st.core_l2_missing_anchor,
            "l2_depth_collapse": st.core_l2_depth_collapse,
            "l2_max_bid_levels": st.l2_max_bid_levels,
            "l2_max_ask_levels": st.l2_max_ask_levels,
            "l2_min_bid_levels": st.l2_min_bid_levels,
            "l2_min_ask_levels": st.l2_min_ask_levels,
            "l2_exceeds_subscribed_depth": st.l2_exceeds_subscribed_depth,
            "l2_depth_below_10": st.l2_depth_below_10,
            "l2_depth_below_50": st.l2_depth_below_50,
            "l2_nonpositive_qty_in_book": st.l2_nonpositive_qty_in_book,
            "snapshot_comparisons": st.snapshot_comparison_summary(),
        }
        for sym, st in state.symbols.items()
    }
    rss_mb = peak_rss_mb()

    report: dict[str, Any] = {
        "schema": AUDIT_SCHEMA_VERSION,
        "status": report_status,
        "code_version": resolved_code_version,
        "contract_specs_sha256": spec_sha,
        "json_backend": JSON_BACKEND,
        "exchange": exchange,
        "date_utc": date_utc,
        "day_start_ns": state.day_start_ns,
        "day_end_ns": state.day_end_ns,
        "input_version": resolved_input_version,
        "verification_scope": {
            "enabled_checks": checks_list,
            "full_day_mode": bool(full_day_mode),
            "resumed_from_checkpoint": resumed_from_checkpoint,
            "seeded_from_prior_day": seed_checkpoint_path is not None,
            "partitions_expected_in_source": len(all_tasks),
            "partitions_scanned": state.partitions_scanned,
            "prefetch_size": prefetch_size,
            "download_workers": download_workers,
        },
        "cross_day_seed_validation": dict(state.cross_day_seed_validation),
        "archive_integrity": {
            "partitions_scanned": state.partitions_scanned,
            "unique_windows_scanned": len(scanned_unique_set),
            "expected_partitions": len(all_tasks),
            "expected_full_day_windows": 96,
            "complete_source_windows": state.partitions_scanned == len(all_tasks),
            "complete_96_windows": complete_96_windows,
            "covers_full_utc_day_bounds": covers_full_utc_day_bounds,
            "missing_full_day_windows": missing_full_day_windows,
            "unexpected_windows": unexpected_windows,
            "total_compressed_bytes": state.total_compressed_bytes,
            "total_compressed_gib": round(state.total_compressed_bytes / (2 ** 30), 4),
            "total_lines": state.total_lines,
            "total_data_lines": state.total_data_lines,
            "total_data_escaped_lines": state.total_data_escaped_lines,
            "total_meta_lines": state.total_meta_lines,
            "first_rx_seq": state.first_rx_seq,
            "last_rx_seq": state.last_rx_seq,
            "boot_ids": state.boot_ids_seen,
            "rx_seq_non_monotonic": state.rx_seq_non_monotonic,
            "rx_seq_duplicates": state.rx_seq_duplicates,
            "cross_window_seq_gaps": state.cross_window_seq_gaps,
            "mono_regressions": state.mono_regressions,
            "outside_window_timestamps": state.outside_window_timestamps,
            "sha256_failures": state.sha256_failures,
            "decompress_failures": state.decompress_failures,
            "manifest_mismatches": state.manifest_mismatches,
            "json_parse_errors": state.json_parse_errors,
        },
        "core_book_integrity": core_book_integrity,
        "chrony": state.chrony_info,
        "contract_specs": state.contract_specs,
        "anomaly_summary": anomalies.summary(),
        "checks": checks_output,
        "artifacts": artifact_paths,
        "partition_summaries": state.partition_summaries,
        "resource_accounting": {
            "bytes_downloaded_this_run": prefetcher.total_bytes_fetched,
            "bytes_downloaded_mib": round(prefetcher.total_bytes_fetched / (2 ** 20), 4),
            "total_compressed_bytes_scanned": state.total_compressed_bytes,
            "partitions_fetched_this_run": prefetcher.partitions_fetched,
            "unique_windows_scanned": len(state.window_scan_counts),
            "duplicate_partition_scans": duplicate_scans,
            "peak_rss_mb": rss_mb,
        },
        "timing": {
            "total_elapsed_s": round(total_elapsed_s, 4),
            "scan_elapsed_s": round(scan_elapsed_s, 4),
            "fetch_wait_s": round(prefetcher.total_fetch_wait_s, 4),
            "worker_fetch_s": round(prefetcher.total_worker_fetch_s, 4),
            "lines_this_run": lines_this_run,
            "scan_throughput_lines_per_s": round(lines_this_run / scan_elapsed_s, 1) if scan_elapsed_s > 0 else 0.0,
            "end_to_end_lines_per_s": round(lines_this_run / total_elapsed_s, 1) if total_elapsed_s > 0 else 0.0,
        },
        "peak_rss_mb": rss_mb,
    }

    report_path = out_dir / f"audit_v2_{exchange}_{date_utc}.json"
    tmp_rep = out_dir / f".audit_v2_{exchange}_{date_utc}.json.tmp"
    tmp_rep.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    tmp_rep.replace(report_path)

    if cleanup_intraday_checkpoint_on_complete and report_status == "complete":
        try:
            if ckpt_path.is_file():
                ckpt_path.unlink()
        except OSError:
            pass
        shutil.rmtree(gap_stream_dir, ignore_errors=True)
    return report
