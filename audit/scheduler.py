#!/usr/bin/env python3
"""Multi-process per-exchange scheduler for the 7-day unified incremental audit.

Reuses the legacy auditor's `concurrent.futures.ProcessPoolExecutor` + `as_completed`
architecture (`kaggle/tasks/raw_data_audit.py`), while enforcing strict stateful ordering:
  - One independent compute process per exchange (up to resource-bounded concurrency).
  - Within each exchange process, UTC dates execute strictly in chronological order
    (`2026-11-23 -> ... -> 2026-11-29`), passing each day's `day_end_checkpoint` as the
    strictly validated cross-day seed for `D+1`.
  - Within each day, messages remain strictly sequential while reusing each process's
    multi-threaded `OrderedBoundedPrefetcher` (parallel downloads + bounded disk queue +
    immediate `.tsv.zst` cleanup after consumption).
  - Resource-aware planner (`probe_host_resources` + `plan_execution_resources`) inspects
    real CPU affinity / cgroup CPU quota, `/proc/meminfo` + cgroup memory cap, and free
    disk space on staging & output paths so Kaggle VMs maximize CPU utilization without
    OOM or disk exhaustion.

Strict boundaries:
  - Read-only raw archive access; hard-blocks `2026-11-30` independent holdout and later.
  - Never modifies formal eligibility gates, production scripts, NPZ conversion, or backtests.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta
import gc
import json
import math
import multiprocessing
import os
from pathlib import Path
import shutil
import sys
import tempfile
import time
import traceback
from typing import Any, Sequence

from audit import ALLOWED_AUDIT_DATES, AUDIT_SCHEMA_VERSION
from audit.checks import ALL_CHECKS, DEFAULT_INCREMENTAL_CHECKS
from audit.checkpoint import get_audit_code_version
from audit.cross_exchange_align import align_day_grids, load_mid_grid
from audit.prefetch import LocalPartitionSource, RemoteRcloneArchiveSource
from audit.runner import run_exchange_day_audit
from scripts.tokyo_l2_raw_audit import (
    ALL_EXCHANGES,
    ALL_SYMBOLS,
    BINANCE,
    BITGET,
    BYBIT,
    GATE,
    day_bounds_ns,
    load_chrony_day_summary,
    peak_rss_mb,
)

# Heaviest exchanges first for optimal multi-core makespan (mirrors legacy raw_data_audit.py)
EXCHANGE_HEAVINESS_ORDER: dict[str, int] = {
    BINANCE: 0,
    BITGET: 1,
    BYBIT: 2,
    GATE: 3,
}

DEFAULT_DATES_7D: tuple[str, ...] = tuple(sorted(ALLOWED_AUDIT_DATES))


@dataclass(slots=True)
class HostResources:
    """Snapshot of effective CPU, memory, and disk limits (container/cgroup & Kaggle aware)."""

    cpu_count_logical: int
    cpu_affinity_count: int
    cgroup_cpu_quota: float | None
    effective_cpus: int
    mem_total_gib: float
    mem_available_gib: float
    cgroup_mem_limit_gib: float | None
    cgroup_mem_current_gib: float | None
    effective_mem_available_gib: float
    stage_disk_free_gib: float
    out_disk_free_gib: float
    is_kaggle: bool

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(slots=True)
class ExecutionPlan:
    """Resource-bounded multi-process + per-process prefetch concurrency plan."""

    exchange_order: list[str]
    exchange_workers: int
    prefetch_size: int
    download_workers: int
    total_download_threads: int
    estimated_peak_ram_gib: float
    estimated_peak_stage_disk_gib: float
    limiting_factor: str
    caps: dict[str, int]
    host: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _read_text_quiet(path: Path) -> str | None:
    try:
        if path.is_file():
            return path.read_text(encoding="utf-8").strip()
    except OSError:
        pass
    return None


def _read_cgroup_cpu_quota() -> float | None:
    # cgroup v2: "<max|quota> <period>"
    v2 = _read_text_quiet(Path("/sys/fs/cgroup/cpu.max"))
    if v2:
        parts = v2.split()
        if len(parts) == 2 and parts[0] != "max":
            try:
                q, p = int(parts[0]), int(parts[1])
                if q > 0 and p > 0:
                    return q / p
            except ValueError:
                pass
    # cgroup v1
    q_s = _read_text_quiet(Path("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"))
    p_s = _read_text_quiet(Path("/sys/fs/cgroup/cpu/cpu.cfs_period_us"))
    if q_s and p_s:
        try:
            q, p = int(q_s), int(p_s)
            if q > 0 and p > 0:
                return q / p
        except ValueError:
            pass
    return None


def _read_proc_meminfo_gib() -> tuple[float, float]:
    total_kib = 0
    avail_kib = 0
    free_kib = 0
    cached_kib = 0
    txt = _read_text_quiet(Path("/proc/meminfo"))
    if txt:
        for ln in txt.splitlines():
            parts = ln.split()
            if len(parts) < 2:
                continue
            key = parts[0].rstrip(":")
            try:
                val = int(parts[1])
            except ValueError:
                continue
            if key == "MemTotal":
                total_kib = val
            elif key == "MemAvailable":
                avail_kib = val
            elif key == "MemFree":
                free_kib = val
            elif key == "Cached":
                cached_kib = val
    if avail_kib <= 0:
        avail_kib = free_kib + cached_kib
    gib = 1024.0 * 1024.0
    total_g = total_kib / gib if total_kib > 0 else 8.0
    avail_g = avail_kib / gib if avail_kib > 0 else total_g * 0.75
    return round(total_g, 3), round(avail_g, 3)


def _read_cgroup_mem_gib() -> tuple[float | None, float | None]:
    # Ignore sentinel "unlimited" values (> 1 PiB)
    max_sane_bytes = 1 << 50
    lim_b: int | None = None
    cur_b: int | None = None

    v2_max = _read_text_quiet(Path("/sys/fs/cgroup/memory.max"))
    if v2_max and v2_max != "max":
        try:
            v = int(v2_max)
            if 0 < v < max_sane_bytes:
                lim_b = v
        except ValueError:
            pass
        v2_cur = _read_text_quiet(Path("/sys/fs/cgroup/memory.current"))
        if v2_cur:
            try:
                cur_b = int(v2_cur)
            except ValueError:
                pass
    else:
        v1_max = _read_text_quiet(Path("/sys/fs/cgroup/memory/memory.limit_in_bytes"))
        if v1_max:
            try:
                v = int(v1_max)
                if 0 < v < max_sane_bytes:
                    lim_b = v
            except ValueError:
                pass
        v1_cur = _read_text_quiet(Path("/sys/fs/cgroup/memory/memory.usage_in_bytes"))
        if v1_cur:
            try:
                cur_b = int(v1_cur)
            except ValueError:
                pass

    gib = float(2 ** 30)
    return (
        round(lim_b / gib, 3) if lim_b is not None else None,
        round(cur_b / gib, 3) if cur_b is not None else None,
    )


def _disk_free_gib(path: Path) -> float:
    probe = Path(path)
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    try:
        return round(shutil.disk_usage(probe).free / (2 ** 30), 3)
    except OSError:
        return 10.0


def probe_host_resources(
    *,
    stage_root: Path | None = None,
    out_dir: Path | None = None,
) -> HostResources:
    """Inspect real host / Kaggle container CPU, RAM (incl. cgroup caps), and free disk."""
    logical = max(1, int(os.cpu_count() or 1))
    try:
        affinity = max(1, len(os.sched_getaffinity(0)))
    except (AttributeError, OSError):
        affinity = logical
    cg_cpu = _read_cgroup_cpu_quota()
    if cg_cpu is not None and cg_cpu >= 0.5:
        eff_cpus = max(1, min(affinity, int(math.floor(cg_cpu + 1e-6))))
    else:
        eff_cpus = affinity

    mem_tot, mem_avail = _read_proc_meminfo_gib()
    cg_lim, cg_cur = _read_cgroup_mem_gib()
    eff_mem_avail = mem_avail
    if cg_lim is not None:
        cg_free = max(0.0, cg_lim - (cg_cur or 0.0))
        eff_mem_avail = min(eff_mem_avail, cg_free)

    s_root = Path(stage_root) if stage_root is not None else Path(tempfile.gettempdir())
    o_dir = Path(out_dir) if out_dir is not None else Path.cwd()
    return HostResources(
        cpu_count_logical=logical,
        cpu_affinity_count=affinity,
        cgroup_cpu_quota=round(cg_cpu, 3) if cg_cpu is not None else None,
        effective_cpus=eff_cpus,
        mem_total_gib=mem_tot,
        mem_available_gib=mem_avail,
        cgroup_mem_limit_gib=cg_lim,
        cgroup_mem_current_gib=cg_cur,
        effective_mem_available_gib=round(eff_mem_avail, 3),
        stage_disk_free_gib=_disk_free_gib(s_root),
        out_disk_free_gib=_disk_free_gib(o_dir),
        is_kaggle=Path("/kaggle/working").exists(),
    )


def plan_execution_resources(
    exchanges: Sequence[str],
    *,
    host: HostResources | None = None,
    stage_root: Path | None = None,
    out_dir: Path | None = None,
    requested_exchange_workers: int | None = None,
    requested_prefetch_size: int | None = None,
    requested_download_workers: int | None = None,
    est_worker_mem_gib: float = 2.5,
    parent_reserve_gib: float = 1.5,
    est_slot_disk_gib: float = 0.15,
    disk_reserve_gib: float = 2.0,
    max_total_download_threads: int = 12,
    enforce_safety_caps: bool = True,
) -> ExecutionPlan:
    """Compute balanced process concurrency & per-process prefetch/download threads.

    Goals:
      1. Avoid CPU idling: allocate 1 independent process per exchange up to `effective_cpus`,
         ordered heaviest-first (`binance_futures`, `bitget_v3`, `bybit_linear`, `gate_futures`).
      2. Prevent RAM OOM: cap processes using `effective_mem_available_gib` (min of `/proc/meminfo`
         and cgroup memory cap) reserving `parent_reserve_gib` + `est_worker_mem_gib` per worker.
      3. Prevent temp-disk ENOSPC & rclone throttling: bound `exchange_workers * prefetch_size`
         against free staging disk and cap global download threads at `max_total_download_threads`.
    """
    unique_ex: list[str] = []
    for ex in exchanges:
        if ex not in ALL_EXCHANGES:
            raise ValueError(f"Unsupported exchange {ex!r}; allowed: {ALL_EXCHANGES}")
        if ex not in unique_ex:
            unique_ex.append(ex)
    if not unique_ex:
        raise ValueError("At least one exchange is required")

    ordered_ex = sorted(unique_ex, key=lambda x: (EXCHANGE_HEAVINESS_ORDER.get(x, 9), x))
    n_ex = len(ordered_ex)
    hr = host if host is not None else probe_host_resources(stage_root=stage_root, out_dir=out_dir)

    cap_cpu = max(1, hr.effective_cpus)
    usable_mem_gib = max(0.0, hr.effective_mem_available_gib - parent_reserve_gib)
    cap_mem = max(1, int(usable_mem_gib // max(0.25, est_worker_mem_gib)))
    usable_disk_gib = max(0.0, hr.stage_disk_free_gib - disk_reserve_gib)
    # Require >= 2 prefetch slots of disk headroom per additional worker process
    cap_disk = max(1, int(usable_disk_gib // max(0.15, est_slot_disk_gib * 2.0)))

    auto_workers = max(1, min(n_ex, cap_cpu, cap_mem, cap_disk))
    if requested_exchange_workers is None:
        exchange_workers = auto_workers
        if auto_workers == n_ex and n_ex <= min(cap_cpu, cap_mem, cap_disk):
            limiting = "exchanges"
        elif cap_mem <= cap_cpu and cap_mem <= cap_disk and cap_mem < n_ex:
            limiting = "memory"
        elif cap_disk <= cap_cpu and cap_disk < n_ex:
            limiting = "disk"
        else:
            limiting = "cpu"
    else:
        req_w = max(1, min(n_ex, int(requested_exchange_workers)))
        if enforce_safety_caps:
            hard_cap = max(1, min(n_ex, cap_mem, cap_disk))
            exchange_workers = min(req_w, hard_cap)
            if exchange_workers < req_w:
                limiting = "memory" if cap_mem <= cap_disk else "disk"
            else:
                limiting = "user_override"
        else:
            exchange_workers = req_w
            limiting = "user_override"

    # Per-worker bounded prefetch queue size constrained by staging disk headroom
    per_worker_disk_gib = usable_disk_gib / max(1, exchange_workers)
    max_prefetch_by_disk = max(1, int(per_worker_disk_gib // max(0.05, est_slot_disk_gib)))
    default_prefetch = 6 if exchange_workers <= 2 else 4
    if requested_prefetch_size is None:
        prefetch_size = max(1, min(default_prefetch, max_prefetch_by_disk))
    else:
        req_pf = max(1, int(requested_prefetch_size))
        prefetch_size = max(1, min(req_pf, max_prefetch_by_disk)) if enforce_safety_caps else req_pf

    # Per-worker download threads: keep CPU fed without triggering Drive/rclone rate limits
    max_dl_global = max(1, int(max_total_download_threads) // max(1, exchange_workers))
    default_dl = 4 if exchange_workers == 1 else (3 if exchange_workers == 2 else 2)
    if requested_download_workers is None:
        download_workers = max(1, min(default_dl, prefetch_size, max_dl_global))
    else:
        req_dl = max(1, int(requested_download_workers))
        if enforce_safety_caps:
            download_workers = max(1, min(req_dl, prefetch_size, max_dl_global))
        else:
            download_workers = max(1, min(req_dl, prefetch_size))

    est_ram = round(parent_reserve_gib + exchange_workers * est_worker_mem_gib, 3)
    est_disk = round(exchange_workers * prefetch_size * est_slot_disk_gib, 3)

    return ExecutionPlan(
        exchange_order=ordered_ex,
        exchange_workers=exchange_workers,
        prefetch_size=prefetch_size,
        download_workers=download_workers,
        total_download_threads=exchange_workers * download_workers,
        estimated_peak_ram_gib=est_ram,
        estimated_peak_stage_disk_gib=est_disk,
        limiting_factor=limiting,
        caps={
            "exchanges": n_ex,
            "cpu": cap_cpu,
            "memory": cap_mem,
            "disk": cap_disk,
            "max_prefetch_by_disk": max_prefetch_by_disk,
            "max_download_workers_per_process": max_dl_global,
        },
        host=hr.to_dict(),
    )


def _discover_local_day_partitions(
    raw_dir: Path, window_filter: set[str] | None
) -> list[tuple[str, Path, Path]]:
    items: list[tuple[str, Path, Path]] = []
    for mpath in sorted(raw_dir.rglob("*.manifest.json")):
        dpath = mpath.with_name(mpath.name.removesuffix(".manifest.json") + ".tsv.zst")
        if not dpath.is_file():
            continue
        mf = json.loads(mpath.read_bytes())
        wid = str(mf.get("window_id") or mpath.stem)
        if window_filter is not None and wid not in window_filter:
            continue
        items.append((wid, dpath, mpath))
    return sorted(items, key=lambda x: x[0])


def _can_skip_completed_day(
    *,
    report_path: Path,
    exchange: str,
    date_utc: str,
    enabled_checks: list[str],
    code_version: str,
    full_day_mode: bool,
) -> dict[str, Any] | None:
    """Return existing completed report dict if day is already validly audited under matching config."""
    if not report_path.is_file():
        return None
    try:
        doc = json.loads(report_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if doc.get("exchange") != exchange or doc.get("date_utc") != date_utc:
        return None
    if doc.get("status") != "complete":
        return None
    if full_day_mode and not (doc.get("archive_integrity") or {}).get("complete_96_windows", False):
        return None
    if sorted((doc.get("verification_scope") or {}).get("enabled_checks") or ()) != sorted(enabled_checks):
        return None
    if code_version and doc.get("code_version") and str(doc["code_version"]) != code_version:
        return None
    return doc


def _summarize_day_report(
    report: dict[str, Any],
    *,
    worker_pid: int,
    skipped_already_complete: bool = False,
    seed_checkpoint_used: str | None = None,
) -> dict[str, Any]:
    ai = report.get("archive_integrity") or {}
    asum = report.get("anomaly_summary") or {}
    seed_val = report.get("cross_day_seed_validation") or {}
    sb = ((report.get("checks") or {}).get("switch_boundary") or {}).get("cross_day_stitching") or {}
    ex_rx = sb.get("__exchange_rx_seq__") or {}
    return {
        "exchange": report["exchange"],
        "date_utc": report["date_utc"],
        "status": report.get("status", "complete"),
        "worker_pid": worker_pid,
        "skipped_already_complete": skipped_already_complete,
        "report_file": f"audit_v2_{report['exchange']}_{report['date_utc']}.json",
        "day_end_checkpoint": (report.get("artifacts") or {}).get("day_end_checkpoint"),
        "mid_grid": (report.get("artifacts") or {}).get("mid_grid"),
        "seed_checkpoint_used": seed_checkpoint_used,
        "seed_accepted": seed_val.get("accepted") if seed_val else None,
        "seed_revoked_at_stream_start": seed_val.get("revoked_at_stream_start") if seed_val else None,
        "cross_day_rx_seq_continuous": ex_rx.get("cross_day_rx_seq_continuous"),
        "partitions_scanned": int(ai.get("partitions_scanned") or 0),
        "unique_windows_scanned": int(ai.get("unique_windows_scanned") or 0),
        "complete_96_windows": bool(ai.get("complete_96_windows", False)),
        "total_compressed_bytes": int(ai.get("total_compressed_bytes") or 0),
        "total_lines": int(ai.get("total_lines") or 0),
        "anomalies_counted": int(asum.get("total_anomalies_counted") or 0),
        "trade_gaps_total_events": int(asum.get("trade_gaps_total_events") or 0),
        "trade_gaps_total_missing_slots": int(asum.get("trade_gaps_total_missing_slots") or 0),
        "timing": dict(report.get("timing") or {}),
        "peak_rss_mb": report.get("peak_rss_mb"),
    }


def _run_exchange_series_worker(worker_spec: dict[str, Any]) -> dict[str, Any]:
    """Child-process worker: sequentially audits all requested dates for ONE exchange.

    Maintains strict date order (`D -> D+1`) and passes each completed day's
    `day_end_checkpoint` as the cross-day seed for the next calendar day while reusing
    multi-threaded bounded prefetch (`OrderedBoundedPrefetcher`) inside each day.
    """
    exchange = str(worker_spec["exchange"])
    dates = sorted(str(d) for d in worker_spec["dates"])
    source_mode = str(worker_spec["source_mode"])
    out_dir = Path(worker_spec["out_dir"])
    stage_root = Path(worker_spec["stage_root"])
    enabled_checks = [str(c) for c in worker_spec["enabled_checks"]]
    prefetch_size = int(worker_spec["prefetch_size"])
    download_workers = int(worker_spec["download_workers"])
    checkpoint_every = int(worker_spec["checkpoint_every"])
    resume = bool(worker_spec.get("resume", False))
    full_day_mode = bool(worker_spec.get("full_day_mode", True))
    input_version = dict(worker_spec.get("input_version") or {})
    code_version = str(worker_spec.get("code_version") or "")
    window_filter = set(worker_spec["window_filter"]) if worker_spec.get("window_filter") else None
    allow_any_date_for_test = bool(worker_spec.get("allow_any_date_for_test", False))
    allow_partial_seed_for_test = bool(worker_spec.get("allow_partial_seed_for_test", False))

    pid = os.getpid()
    t0 = time.perf_counter()
    ex_stage = stage_root / f"unified_audit_{exchange}_{pid}"
    ex_stage.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)

    day_results: list[dict[str, Any]] = []
    failed_days: list[dict[str, Any]] = []
    execution_sequence: list[str] = []

    try:
        # For rclone mode, discover verified archive index ONCE across all dates for this exchange
        preloaded_candidates: list[dict[str, Any]] | None = None
        preloaded_index_run_id: str | None = None
        collector_cfg: dict[str, Any] | None = None
        remote = str(worker_spec.get("remote") or "qa:")
        run_id = str(worker_spec.get("run_id") or "")

        if source_mode == "rclone":
            collector_cfg_path = Path(worker_spec["collector_config"])
            collector_cfg = json.loads(collector_cfg_path.read_text(encoding="utf-8"))
            import hourly_incremental_qa as archive
            from scripts.tokyo_l2_bt_fetch import day_start_s

            earliest = dates[0]
            candidates, disc_mode, warnings, _, idx_run_id = archive._discover_verified_candidates(
                remote,
                collector_cfg,
                since_date=earliest,
                since_start_s=day_start_s(earliest),
                run_id_filter=(run_id or None),
                download_retries=3,
                sleeper=time.sleep,
            )
            if disc_mode != "archive_manifest_index":
                raise RuntimeError(
                    f"verified archive index unavailable for {exchange}: mode={disc_mode}, warnings={warnings}"
                )
            preloaded_candidates = [c for c in candidates if c.get("exchange") == exchange]
            preloaded_index_run_id = idx_run_id

        for date_utc in dates:
            execution_sequence.append(date_utc)
            day_stage = ex_stage / date_utc
            day_stage.mkdir(parents=True, exist_ok=True)

            # Resolve strict calendar-adjacent prior-day seed checkpoint if present on disk
            prev_date = (datetime.strptime(date_utc, "%Y-%m-%d").date() - timedelta(days=1)).isoformat()
            candidate_seed = out_dir / f"day_end_checkpoint_{exchange}_{prev_date}.json.gz"
            seed_path: Path | None = candidate_seed if candidate_seed.is_file() else None

            try:
                report_path = out_dir / f"audit_v2_{exchange}_{date_utc}.json"
                if resume:
                    existing = _can_skip_completed_day(
                        report_path=report_path,
                        exchange=exchange,
                        date_utc=date_utc,
                        enabled_checks=enabled_checks,
                        code_version=code_version,
                        full_day_mode=full_day_mode,
                    )
                    if existing is not None:
                        day_results.append(
                            _summarize_day_report(
                                existing,
                                worker_pid=pid,
                                skipped_already_complete=True,
                                seed_checkpoint_used=candidate_seed.name if seed_path is not None else None,
                            )
                        )
                        continue

                multipliers: dict[str, float] | None = worker_spec.get("multipliers")
                contract_specs: dict[str, dict[str, Any]] | None = worker_spec.get("contract_specs")
                chrony_info: dict[str, Any] | None = (worker_spec.get("chrony_info_by_date") or {}).get(date_utc)
                spec_isolations: dict[str, list[tuple[int, int]]] | None = (
                    (worker_spec.get("spec_isolations_by_date") or {}).get(date_utc)
                )

                if source_mode == "local":
                    explicit_map = (worker_spec.get("local_day_partitions") or {}).get(date_utc)
                    if explicit_map is not None:
                        items = [
                            (str(wid), Path(dp), (mp if isinstance(mp, dict) else Path(mp)))
                            for wid, dp, mp in explicit_map
                            if window_filter is None or str(wid) in window_filter
                        ]
                    else:
                        day_dir_str = (worker_spec.get("local_day_dirs") or {}).get(date_utc)
                        if not day_dir_str:
                            raise ValueError(f"No local partition dir configured for ({exchange}, {date_utc})")
                        items = _discover_local_day_partitions(Path(day_dir_str), window_filter)
                    source: Any = LocalPartitionSource(
                        items,
                        simulated_io_delay_s=float(worker_spec.get("simulated_io_delay_s", 0.0)),
                    )
                else:
                    assert collector_cfg is not None
                    from audit.spec_diff import resolve_verified_day_spec_isolations
                    try:
                        from raw_data_audit import _resolve_exchange_specs  # type: ignore
                    except ImportError:
                        from kaggle.tasks.raw_data_audit import _resolve_exchange_specs
                    from scripts.tokyo_l2_bt_fetch import fetch_meta

                    meta_root = day_stage / "meta_root"
                    meta_root.mkdir(parents=True, exist_ok=True)
                    fetch_meta(remote, date_utc, (exchange,), meta_root)
                    meta_dir = meta_root / "meta"
                    chrony_csv = meta_dir / "chrony" / f"chrony_{date_utc.replace('-', '')}.csv"
                    chrony_info = load_chrony_day_summary(
                        chrony_csv if chrony_csv.is_file() else None, date_utc
                    )
                    day_s, _ = day_bounds_ns(date_utc)
                    multipliers, contract_specs = _resolve_exchange_specs(remote, meta_dir, exchange, day_s)
                    # Use verified target-economic-field spec isolations (never raw hash diffs!)
                    spec_iso_res = resolve_verified_day_spec_isolations(
                        remote=remote, meta_dir=meta_dir, exchange=exchange, date_utc=date_utc
                    )
                    spec_isolations = spec_iso_res.get("isolations_by_symbol") or {s: [] for s in ALL_SYMBOLS}
                    source = RemoteRcloneArchiveSource(
                        remote=remote,
                        collector_config=collector_cfg,
                        exchange=exchange,
                        date_utc=date_utc,
                        stage_dir=day_stage / "raw_stage",
                        run_id=run_id,
                        window_filter=window_filter,
                        preloaded_candidates=preloaded_candidates,
                        preloaded_index_run_id=preloaded_index_run_id,
                    )

                day_in_ver = dict(input_version)
                if preloaded_index_run_id:
                    day_in_ver.setdefault("index_run_id", preloaded_index_run_id)

                report = run_exchange_day_audit(
                    exchange=exchange,
                    date_utc=date_utc,
                    source=source,
                    out_dir=out_dir,
                    enabled_checks=enabled_checks,
                    multipliers=multipliers,
                    contract_specs=contract_specs,
                    chrony_info=chrony_info,
                    spec_isolations=spec_isolations,
                    prefetch_size=prefetch_size,
                    download_workers=download_workers,
                    checkpoint_every=checkpoint_every,
                    resume=resume,
                    seed_checkpoint_path=seed_path,
                    write_day_end_stitch=True,
                    input_version=day_in_ver,
                    code_version=code_version or None,
                    full_day_mode=full_day_mode,
                    allow_any_date_for_test=allow_any_date_for_test,
                    allow_partial_seed_for_test=allow_partial_seed_for_test,
                    cleanup_intraday_checkpoint_on_complete=True,
                )
                summary = _summarize_day_report(
                    report,
                    worker_pid=pid,
                    skipped_already_complete=False,
                    seed_checkpoint_used=seed_path.name if seed_path is not None else None,
                )
                day_results.append(summary)
                print(
                    f"SCHED_DAY_DONE pid={pid} {exchange} {date_utc} status={summary['status']} "
                    f"windows={summary['unique_windows_scanned']}/96 lines={summary['total_lines']:,} "
                    f"seed_ok={summary['seed_accepted']} rss_mb={summary['peak_rss_mb']}",
                    flush=True,
                )
            except Exception as exc:
                failed_days.append({
                    "exchange": exchange,
                    "date_utc": date_utc,
                    "worker_pid": pid,
                    "error": f"{type(exc).__name__}: {exc}"[:1500],
                    "trace": traceback.format_exc()[-2500:],
                })
                print(
                    f"SCHED_DAY_FAIL pid={pid} {exchange} {date_utc} err={type(exc).__name__}: {exc}",
                    flush=True,
                )
            finally:
                shutil.rmtree(day_stage, ignore_errors=True)
                gc.collect()

        all_days_clean = (
            len(failed_days) == 0
            and len(day_results) == len(dates)
            and all(d["status"] == "complete" for d in day_results)
        )
        return {
            "exchange": exchange,
            "worker_pid": pid,
            "status": "complete" if all_days_clean else ("partial_failure" if failed_days else "incomplete_days"),
            "execution_sequence": execution_sequence,
            "days": day_results,
            "failed_days": failed_days,
            "elapsed_s": round(time.perf_counter() - t0, 4),
            "peak_rss_mb": peak_rss_mb(),
        }
    finally:
        shutil.rmtree(ex_stage, ignore_errors=True)
        gc.collect()


def run_multi_exchange_audit(
    *,
    dates: Sequence[str],
    exchanges: Sequence[str] = ALL_EXCHANGES,
    source_mode: str = "local",
    out_dir: Path,
    stage_root: Path | None = None,
    enabled_checks: Sequence[str] = DEFAULT_INCREMENTAL_CHECKS,
    local_day_dirs: dict[str, dict[str, Path | str]] | None = None,
    local_day_partitions: dict[str, dict[str, list[tuple[str, Path | str, Path | str]]]] | None = None,
    remote: str = "qa:",
    collector_config: Path | None = None,
    run_id: str = "trial15_20261122T0745Z",
    window_filter: set[str] | None = None,
    exchange_workers: int | None = None,
    prefetch_size: int | None = None,
    download_workers: int | None = None,
    checkpoint_every: int = 16,
    resume: bool = False,
    full_day_mode: bool = True,
    input_version: dict[str, Any] | None = None,
    code_version: str | None = None,
    multipliers_by_exchange: dict[str, dict[str, float]] | None = None,
    contract_specs_by_exchange: dict[str, dict[str, dict[str, Any]]] | None = None,
    chrony_info_by_exchange_date: dict[str, dict[str, dict[str, Any]]] | None = None,
    spec_isolations_by_exchange_date: dict[str, dict[str, dict[str, list[tuple[int, int]]]]] | None = None,
    host_resources_override: HostResources | None = None,
    enforce_safety_caps: bool = True,
    mp_start_method: str | None = "spawn",
    run_cross_exchange_align: bool = True,
    simulated_io_delay_s: float = 0.0,
    allow_any_date_for_test: bool = False,
    allow_partial_seed_for_test: bool = False,
) -> dict[str, Any]:
    """Schedule multi-day unified incremental audit across exchanges with one ProcessPoolExecutor worker per exchange."""
    sorted_dates = sorted({str(d) for d in dates})
    if not sorted_dates:
        raise ValueError("At least one UTC date is required")
    for d in sorted_dates:
        if not allow_any_date_for_test and d not in ALLOWED_AUDIT_DATES:
            raise ValueError(
                f"Date {d!r} is outside allowed 7-day audit window {sorted(ALLOWED_AUDIT_DATES)}; "
                "2026-11-30 independent holdout and later dates are strictly forbidden."
            )

    checks_list = [str(c) for c in enabled_checks]
    for c in checks_list:
        if c not in ALL_CHECKS:
            raise ValueError(f"Unknown audit check module {c!r}; available: {ALL_CHECKS}")

    if source_mode == "rclone" and collector_config is None:
        raise ValueError("collector_config is required when source_mode='rclone'")

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    resolved_stage = Path(stage_root) if stage_root is not None else (Path(tempfile.gettempdir()) / "tokyo_l2_unified_audit_stage")
    resolved_stage.mkdir(parents=True, exist_ok=True)
    resolved_code_version = get_audit_code_version(code_version)

    plan = plan_execution_resources(
        exchanges,
        host=host_resources_override,
        stage_root=resolved_stage,
        out_dir=out_dir,
        requested_exchange_workers=exchange_workers,
        requested_prefetch_size=prefetch_size,
        requested_download_workers=download_workers,
        enforce_safety_caps=enforce_safety_caps,
    )

    summary_path = out_dir / "unified_audit_schedule_summary.json"
    t0 = time.perf_counter()

    summary: dict[str, Any] = {
        "schema": AUDIT_SCHEMA_VERSION,
        "kind": "multi_exchange_incremental_audit_schedule",
        "backtest_executed": False,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "code_version": resolved_code_version,
        "input_version": dict(input_version or {}),
        "dates": sorted_dates,
        "exchanges": list(plan.exchange_order),
        "enabled_checks": checks_list,
        "full_day_mode": bool(full_day_mode),
        "resume": bool(resume),
        "execution_plan": plan.to_dict(),
        "exchange_results": {},
        "failed_exchanges": [],
        "cross_exchange_alignments": {},
    }

    def _save_summary() -> None:
        tmp = out_dir / ".unified_audit_schedule_summary.json.tmp"
        tmp.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        tmp.replace(summary_path)

    _save_summary()

    # Build one strictly ordered multi-day spec per exchange
    worker_specs: list[dict[str, Any]] = []
    for ex in plan.exchange_order:
        ex_local_dirs = {
            dt: str(p) for dt, p in ((local_day_dirs or {}).get(ex) or {}).items()
        }
        ex_local_parts = {
            dt: [(str(w), str(dp), (dict(mp) if isinstance(mp, dict) else str(mp))) for w, dp, mp in plist]
            for dt, plist in ((local_day_partitions or {}).get(ex) or {}).items()
        }
        worker_specs.append({
            "exchange": ex,
            "dates": sorted_dates,
            "source_mode": source_mode,
            "out_dir": str(out_dir),
            "stage_root": str(resolved_stage),
            "enabled_checks": checks_list,
            "prefetch_size": plan.prefetch_size,
            "download_workers": plan.download_workers,
            "checkpoint_every": checkpoint_every,
            "resume": resume,
            "full_day_mode": full_day_mode,
            "input_version": dict(input_version or {}),
            "code_version": resolved_code_version,
            "window_filter": sorted(window_filter) if window_filter else None,
            "local_day_dirs": ex_local_dirs,
            "local_day_partitions": ex_local_parts,
            "remote": remote,
            "collector_config": str(collector_config) if collector_config is not None else "",
            "run_id": run_id,
            "multipliers": (multipliers_by_exchange or {}).get(ex),
            "contract_specs": (contract_specs_by_exchange or {}).get(ex),
            "chrony_info_by_date": (chrony_info_by_exchange_date or {}).get(ex),
            "spec_isolations_by_date": (spec_isolations_by_exchange_date or {}).get(ex),
            "simulated_io_delay_s": simulated_io_delay_s,
            "allow_any_date_for_test": allow_any_date_for_test,
            "allow_partial_seed_for_test": allow_partial_seed_for_test,
        })

    # Reuse legacy ProcessPoolExecutor + as_completed pattern (1 worker process per exchange!)
    if plan.exchange_workers == 1:
        for spec in worker_specs:
            ex = spec["exchange"]
            try:
                res = _run_exchange_series_worker(spec)
                summary["exchange_results"][ex] = res
            except Exception as exc:
                summary["failed_exchanges"].append({
                    "exchange": ex,
                    "error": f"{type(exc).__name__}: {exc}"[:1500],
                    "trace": traceback.format_exc()[-2500:],
                })
            _save_summary()
    else:
        mp_ctx = multiprocessing.get_context(mp_start_method) if mp_start_method else None
        pool_kwargs: dict[str, Any] = {"max_workers": plan.exchange_workers}
        if mp_ctx is not None:
            pool_kwargs["mp_context"] = mp_ctx
        with ProcessPoolExecutor(**pool_kwargs) as pool:
            fut_map = {pool.submit(_run_exchange_series_worker, spec): spec for spec in worker_specs}
            for fut in as_completed(fut_map):
                spec = fut_map[fut]
                ex = spec["exchange"]
                try:
                    res = fut.result()
                    summary["exchange_results"][ex] = res
                except Exception as exc:
                    summary["failed_exchanges"].append({
                        "exchange": ex,
                        "error": f"{type(exc).__name__}: {exc}"[:1500],
                        "trace": traceback.format_exc()[-2500:],
                    })
                _save_summary()

    # Optional offline zero-redownload cross-exchange 1s price alignment
    if run_cross_exchange_align and "price_grid" in checks_list and len(plan.exchange_order) >= 2:
        for date_utc in sorted_dates:
            grids: dict[str, dict[str, Any]] = {}
            for ex in plan.exchange_order:
                gp = out_dir / f"mid_grid_{ex}_{date_utc}.json.gz"
                if gp.is_file():
                    grids[ex] = load_mid_grid(gp)
            if BINANCE in grids and len(grids) >= 2:
                align = align_day_grids(date_utc, grids)
                align_path = out_dir / f"cross_exchange_align_{date_utc}.json"
                align_path.write_text(json.dumps(align, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
                summary["cross_exchange_alignments"][date_utc] = {
                    "file": align_path.name,
                    "exchanges_aligned": sorted(grids.keys()),
                }

    all_day_items: list[dict[str, Any]] = []
    all_failed_days: list[dict[str, Any]] = []
    worker_pids: dict[str, int] = {}
    for ex, res in summary["exchange_results"].items():
        worker_pids[ex] = int(res["worker_pid"])
        all_day_items.extend(res.get("days") or ())
        all_failed_days.extend(res.get("failed_days") or ())

    expected_day_pairs = len(plan.exchange_order) * len(sorted_dates)
    all_clean = (
        len(summary["failed_exchanges"]) == 0
        and len(all_failed_days) == 0
        and len(all_day_items) == expected_day_pairs
        and all(d["status"] == "complete" for d in all_day_items)
    )
    summary["status"] = "complete" if all_clean else ("failed" if (summary["failed_exchanges"] or all_failed_days) else "incomplete")
    summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    summary["totals"] = {
        "wall_elapsed_s": round(time.perf_counter() - t0, 4),
        "exchanges_completed": len(summary["exchange_results"]),
        "exchanges_expected": len(plan.exchange_order),
        "exchange_days_completed": len(all_day_items),
        "exchange_days_expected": expected_day_pairs,
        "exchange_days_failed": len(all_failed_days),
        "distinct_worker_pids": sorted(set(worker_pids.values())),
        "worker_pids_by_exchange": worker_pids,
        "partitions_scanned": sum(int(d["partitions_scanned"]) for d in all_day_items),
        "total_compressed_gib": round(
            sum(int(d["total_compressed_bytes"]) for d in all_day_items) / (2 ** 30), 4
        ),
        "total_lines": sum(int(d["total_lines"]) for d in all_day_items),
        "max_worker_peak_rss_mb": max(
            (float(r.get("peak_rss_mb") or 0.0) for r in summary["exchange_results"].values()),
            default=0.0,
        ),
        "disk_free_gib": {
            "out_dir": _disk_free_gib(out_dir),
            "stage_root": _disk_free_gib(resolved_stage),
        },
    }
    _save_summary()
    return summary


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", nargs="+", default=list(DEFAULT_DATES_7D), help="UTC dates in 2026-11-23..2026-11-29")
    ap.add_argument("--exchanges", nargs="+", default=list(ALL_EXCHANGES), choices=ALL_EXCHANGES)
    ap.add_argument("--source-mode", choices=("local", "rclone"), default="rclone")
    ap.add_argument("--local-root", type=Path, default=None, help="Root dir containing <exchange>/<date_utc>/*.manifest.json")
    ap.add_argument("--remote", default="qa:")
    ap.add_argument("--collector-config", type=Path, default=None)
    ap.add_argument("--run-id", default="trial15_20261122T0745Z")
    ap.add_argument("--window-filter", nargs="*", default=None)
    ap.add_argument("--checks", nargs="+", default=list(DEFAULT_INCREMENTAL_CHECKS), choices=ALL_CHECKS)
    ap.add_argument("--out-dir", type=Path, required=True)
    ap.add_argument("--stage-root", type=Path, default=None)
    ap.add_argument("--seed-dir", type=Path, default=None, help="Optional dir with prior-batch day_end_checkpoint_*.json.gz files")
    ap.add_argument("--exchange-workers", type=int, default=None, help="Override auto-planned ProcessPoolExecutor workers")
    ap.add_argument("--prefetch-size", type=int, default=None, help="Override auto-planned per-process prefetch queue")
    ap.add_argument("--download-workers", type=int, default=None, help="Override auto-planned per-process download threads")
    ap.add_argument("--checkpoint-every", type=int, default=32)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--full-day", action="store_true")
    ap.add_argument("--partial-day", action="store_true")
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    ap.add_argument("--skip-preflight", action="store_true")
    ap.add_argument("--dry-run-plan", action="store_true", help="Print host resource probe + execution plan and exit")
    ap.add_argument("--git-sha", default="")
    ap.add_argument("--collector-sha", default="")
    args = ap.parse_args(argv)

    wfilter = set(args.window_filter) if args.window_filter else None
    full_day_mode = True if args.full_day else (False if (args.partial_day or wfilter is not None) else True)

    if args.dry_run_plan:
        plan = plan_execution_resources(
            args.exchanges,
            stage_root=args.stage_root,
            out_dir=args.out_dir,
            requested_exchange_workers=args.exchange_workers,
            requested_prefetch_size=args.prefetch_size,
            requested_download_workers=args.download_workers,
        )
        print(json.dumps(plan.to_dict(), indent=2, ensure_ascii=False))
        return 0

    auth_dir_to_clean: Path | None = None
    if args.source_mode == "rclone" and not args.skip_kaggle_setup:
        try:
            import raw_data_audit as legacy_rda  # type: ignore
        except ImportError:
            from kaggle.tasks import raw_data_audit as legacy_rda
        import unified_backtest as ub

        setup_info = legacy_rda.setup_audit_env()
        print("KAGGLE_ENV_SETUP", json.dumps(setup_info, ensure_ascii=False), flush=True)
        auth_dir_to_clean = ub.AUTH

    args.out_dir.mkdir(parents=True, exist_ok=True)
    # Restore any prior-batch day-end seed checkpoints into out_dir (e.g., Batch 1 -> Batch 2 2026-11-26)
    if args.seed_dir is not None and Path(args.seed_dir).is_dir():
        from audit.checkpoint import load_checkpoint

        restored_seeds: list[dict[str, Any]] = []
        for sp in sorted(Path(args.seed_dir).glob("day_end_checkpoint_*.json.gz")):
            dst = args.out_dir / sp.name
            if not dst.exists():
                shutil.copy2(sp, dst)
            ckpt = load_checkpoint(dst)
            restored_seeds.append({
                "file": dst.name,
                "exchange": ckpt.get("exchange"),
                "date_utc": ckpt.get("date_utc"),
                "complete_96_windows": ckpt.get("complete_96_windows"),
                "last_rx_seq": ckpt.get("last_rx_seq"),
            })
        print("PRIOR_BATCH_SEEDS_RESTORED", json.dumps(restored_seeds, ensure_ascii=False), flush=True)

    # Lightweight spawn-process environment & dependency preflight BEFORE any download (Operational Safeguard #1)
    if not args.skip_preflight:
        pf = run_spawn_preflight_check(source_mode=args.source_mode, remote=args.remote)
        print("SPAWN_PREFLIGHT_OK", json.dumps(pf, ensure_ascii=False), flush=True)
        plan_preview = plan_execution_resources(
            args.exchanges,
            stage_root=args.stage_root,
            out_dir=args.out_dir,
            requested_exchange_workers=args.exchange_workers,
            requested_prefetch_size=args.prefetch_size,
            requested_download_workers=args.download_workers,
        )
        print("EXECUTION_PLAN", json.dumps(plan_preview.to_dict(), ensure_ascii=False), flush=True)

    local_day_dirs: dict[str, dict[str, Path]] | None = None
    if args.source_mode == "local":
        if args.local_root is None:
            raise ValueError("--local-root is required when --source-mode=local")
        local_day_dirs = {}
        for ex in args.exchanges:
            local_day_dirs[ex] = {}
            for dt in args.dates:
                cand1 = args.local_root / ex / dt
                cand2 = args.local_root / dt / ex
                local_day_dirs[ex][dt] = cand1 if cand1.is_dir() else cand2

    try:
        summary = run_multi_exchange_audit(
            dates=args.dates,
            exchanges=args.exchanges,
            source_mode=args.source_mode,
            out_dir=args.out_dir,
            stage_root=args.stage_root,
            enabled_checks=args.checks,
            local_day_dirs=local_day_dirs,
            remote=args.remote,
            collector_config=args.collector_config,
            run_id=args.run_id,
            window_filter=wfilter,
            exchange_workers=args.exchange_workers,
            prefetch_size=args.prefetch_size,
            download_workers=args.download_workers,
            checkpoint_every=args.checkpoint_every,
            resume=args.resume,
            full_day_mode=full_day_mode,
            input_version={"git_sha": args.git_sha, "collector_sha": args.collector_sha},
            code_version=args.git_sha or None,
        )
        print("MULTI_EXCHANGE_AUDIT_DONE", json.dumps(summary["totals"], ensure_ascii=False), flush=True)
        return 0 if summary["status"] == "complete" else 2
    finally:
        if auth_dir_to_clean is not None:
            shutil.rmtree(auth_dir_to_clean, ignore_errors=True)


def _spawn_preflight_probe(spec: dict[str, Any]) -> dict[str, Any]:
    """Executed inside a real `spawn` child process to verify PYTHONPATH, imports, and rclone access."""
    import importlib
    import subprocess

    source_mode = str(spec["source_mode"])
    remote = str(spec.get("remote") or "qa:")
    modules = ["zstandard", "audit.scheduler", "audit.runner", "scripts.tokyo_l2_raw_audit"]
    if source_mode == "rclone":
        modules.extend([
            "hourly_incremental_qa",
            "tokyo_l2_exchange_adapters",
            "scripts.tokyo_l2_bt_fetch",
            "raw_data_audit",
        ])
    imported: dict[str, bool] = {}
    for mod in modules:
        importlib.import_module(mod)
        imported[mod] = True

    orjson_ok = False
    try:
        import orjson  # noqa: F401
        orjson_ok = True
    except ImportError:
        orjson_ok = False

    rclone_ok: bool | None = None
    if source_mode == "rclone":
        proc = subprocess.run(
            ["rclone", "lsf", f"{remote}meta", "--max-depth", "1"],
            capture_output=True, text=True, timeout=30, check=False,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"rclone preflight failed (rc={proc.returncode}): {(proc.stderr or proc.stdout)[-400:]}")
        rclone_ok = True

    return {
        "child_pid": os.getpid(),
        "pythonpath": os.environ.get("PYTHONPATH", ""),
        "imported": imported,
        "orjson_ok": orjson_ok,
        "rclone_ok": rclone_ok,
    }


def run_spawn_preflight_check(
    *,
    source_mode: str,
    remote: str = "qa:",
    mp_start_method: str = "spawn",
) -> dict[str, Any]:
    """Run a 1-task `spawn` child probe before starting downloads to verify child env & imports."""
    ctx = multiprocessing.get_context(mp_start_method)
    with ProcessPoolExecutor(max_workers=1, mp_context=ctx) as pool:
        return pool.submit(_spawn_preflight_probe, {"source_mode": source_mode, "remote": remote}).result()


if __name__ == "__main__":
    raise SystemExit(main())
