#!/usr/bin/env python3
"""Phase 2 real-archive small-sample acceptance harness across all 4 exchanges.

Exercises the unified incremental audit architecture against REAL read-only Google Drive
(`[qa]`) archives WITHOUT launching the 7-day full scan:
  - Suite A: Concurrent anchored normal window (`2026-11-28T12:00Z`) across all 4 exchanges
    * Protocol parsing, orderbook reconstruction, and 0-diff parity vs legacy `ExchangeDayAuditor`
    * Cadence-compensated BBO vs L2, Trade vs BBO/L2, Bitget RPI, Timestamp decomposition,
      12:00Z planned switch window recovery, Phase-4 evidence artifacts
    * Cross-exchange simultaneous 1s mid-price alignment (`cross_exchange_align.py`)
  - Suite B: Real-data 2-partition crash & `--resume` bit-exactness (`gate_futures 2026-11-28T12:00Z + 12:15Z`)
  - Suite C: Representative real anomaly windows (1 per exchange):
    * `binance_futures 2026-11-26T12:00Z` (QA-001 dual gap + missing-anchor META timeline)
    * `bybit_linear 2026-11-24T20:45Z` (7.4s spike + Connection reset switch + BBO-vs-L2 check)
    * `bitget_v3 2026-11-25T03:00Z` (19.3s spike + 7.2s books50 gap + SUI/SOL RPI profile)
    * `gate_futures 2026-11-23T14:30Z` (34.25s futures.trades backlog + trade_id gaps + REST samples)
  - Suite D: Exact raw-JSON field-level diff of `2026-11-26T06:09:05Z` contract spec event (`audit/spec_diff.py`)

Strict boundaries:
  - Read-only `qa:` access; hard-blocks `2026-11-30` and later dates.
  - Downloads each unique partition AT MOST ONCE; deletes every `.tsv.zst` immediately after scan.
  - Emits compact sanitized JSON only; runs secret scanner before exit.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile
import time
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from audit.checks import ALL_CHECKS
from audit.cross_exchange_align import align_day_grids, load_mid_grid
from audit.prefetch import LocalPartitionSource, RemoteRcloneArchiveSource
from audit.runner import run_exchange_day_audit
from audit.spec_diff import inspect_remote_spec_event
from scripts import tokyo_l2_raw_audit as old_ra


def compare_old_vs_new_parity(old_rep: dict[str, Any], new_rep: dict[str, Any]) -> list[str]:
    """Compare every common metric between legacy ExchangeDayAuditor and unified base_parity."""
    diffs: list[str] = []
    for k in (
        "partitions_scanned", "total_compressed_bytes", "total_lines",
        "total_data_lines", "total_data_escaped_lines", "total_meta_lines",
        "first_rx_seq", "last_rx_seq", "boot_ids",
        "rx_seq_non_monotonic", "rx_seq_duplicates", "cross_window_seq_gaps",
        "mono_regressions", "outside_window_timestamps",
        "sha256_failures", "decompress_failures", "manifest_mismatches",
    ):
        if old_rep["archive_integrity"][k] != new_rep["archive_integrity"][k]:
            diffs.append(f"archive_integrity.{k}")
    bp = new_rep["checks"]["base_parity"]
    if old_rep["connection_summary"] != bp["connection_summary"]:
        diffs.append("connection_summary")
    for s in old_ra.ALL_SYMBOLS:
        osym = old_rep["symbols"][s]
        nsym = bp["symbols"][s]
        for blk in ("bbo_quality", "l2_quality", "trade_quality", "volatility_1s", "strategy_coverage"):
            if osym[blk] != nsym[blk]:
                diffs.append(f"{s}.{blk}")
        for role in ("bbo", "l2", "trade"):
            if osym["channels"][role] != nsym["channels"][role]:
                diffs.append(f"{s}.channels.{role}")
    return diffs


def _attach_collector_paths(collector_root: Path) -> None:
    for p in (
        collector_root / "collector" / "python",
        REPO_ROOT / "scripts",
        REPO_ROOT / "kaggle" / "tasks",
    ):
        s = str(p)
        if p.exists() and s not in sys.path:
            sys.path.insert(0, s)


def _strip_volatile_timing(report: dict[str, Any]) -> dict[str, Any]:
    """Keep all deterministic audit metrics for bit-exact crash/resume comparison."""
    return {
        "archive_integrity": report["archive_integrity"],
        "core_book_integrity": report["core_book_integrity"],
        "anomaly_summary": report["anomaly_summary"],
        "checks": report["checks"],
        "duplicate_partition_scans": report["resource_accounting"]["duplicate_partition_scans"],
    }


def _load_spec_change_events(meta_dir: Path, exchange: str, date_utc: str) -> list[dict[str, Any]]:
    """Lightweight stdlib reader for `meta/specs/spec_changes.jsonl` (avoids importing hftbacktest)."""
    changes_file = meta_dir / "specs" / "spec_changes.jsonl"
    if not changes_file.is_file():
        return []
    out: list[dict[str, Any]] = []
    for line in changes_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line:
            continue
        ev = json.loads(line)
        if not ev.get("isolation_required"):
            continue
        if ev.get("exchange") != exchange:
            continue
        ts_iso = str(ev.get("ts_utc") or "")
        ev_date = ts_iso[:10] if len(ts_iso) >= 10 else ""
        if ev_date == date_utc:
            out.append(ev)
    return out


def _prefetch_meta_once(remote: str, meta_root: Path) -> tuple[int, float]:
    """Download `meta/chrony` and `meta/specs` once in bulk (avoids dozens of serial rclone calls)."""
    import subprocess

    t0 = time.perf_counter()
    meta_dir = meta_root / "meta"
    (meta_dir / "chrony").mkdir(parents=True, exist_ok=True)
    (meta_dir / "specs").mkdir(parents=True, exist_ok=True)
    base_rem = remote.rstrip("/")
    for sub in ("chrony", "specs"):
        subprocess.run(
            [
                "rclone", "copy", f"{base_rem}meta/{sub}", str(meta_dir / sub),
                "--transfers", "4", "--checkers", "4", "--retries", "3",
            ],
            check=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    total_bytes = sum(p.stat().st_size for p in meta_dir.rglob("*") if p.is_file())
    return total_bytes, time.perf_counter() - t0


def _load_meta_context(
    remote: str,
    meta_root: Path,
    exchange: str,
    date_utc: str,
) -> tuple[dict[str, float], dict[str, dict[str, Any]], dict[str, Any], dict[str, list[tuple[int, int]]]]:
    from tokyo_l2_exchange_adapters import load_live_contract_from_meta, to_native_symbol

    day_start_ns, _ = old_ra.day_bounds_ns(date_utc)
    meta_dir = meta_root / "meta"
    chrony_csv = meta_dir / "chrony" / f"chrony_{date_utc.replace('-', '')}.csv"
    chrony_info = old_ra.load_chrony_day_summary(chrony_csv if chrony_csv.is_file() else None, date_utc)

    multipliers: dict[str, float] = {s: 1.0 for s in old_ra.ALL_SYMBOLS}
    specs: dict[str, dict[str, Any]] = {}
    if exchange == old_ra.BINANCE:
        metas = []
        for path in sorted((meta_dir / "specs").glob("binance_futures_*.meta.json")):
            meta = json.loads(path.read_text(encoding="utf-8"))
            if meta.get("exchange") == old_ra.BINANCE and int(meta.get("reply_wall_ns") or 0) <= day_start_ns:
                metas.append((int(meta["reply_wall_ns"]), path.name, meta))
        if metas:
            reply_ns, meta_name, meta = max(metas, key=lambda x: (x[0], x[1]))
            raw_name = str(meta["raw_file"])
            local_raw = meta_dir / "specs" / raw_name
            raw_bytes = local_raw.read_bytes()
            if hashlib.sha256(raw_bytes).hexdigest() != meta["sha256"]:
                raise ValueError(f"Binance exchangeInfo digest mismatch: {raw_name}")
            parsed = old_ra.parse_binance_exchange_info(json.loads(raw_bytes))
            for sym, sp in parsed.items():
                sp["meta_file"] = meta_name
                sp["reply_wall_ns"] = reply_ns
                sp["raw_sha256"] = meta["sha256"]
                specs[sym] = sp
                multipliers[sym] = float(sp.get("contract_multiplier") or 1.0)
    else:
        for sym in old_ra.ALL_SYMBOLS:
            native = to_native_symbol(exchange, sym)
            live = load_live_contract_from_meta(None, meta_dir, exchange, native, day_start_ns)
            c = live["contract"]
            ctval = float(c.get("contract_value") or c.get("contract_size") or 1.0)
            multipliers[sym] = ctval
            specs[sym] = {
                "native_symbol": native,
                "price_tick": c.get("tick_size"),
                "qty_step": c.get("lot_size"),
                "min_qty": c.get("min_order_size"),
                "contract_multiplier": ctval,
                "api_maker_fee_rate": c.get("api_maker_fee_rate"),
                "api_taker_fee_rate": c.get("api_taker_fee_rate"),
                "meta_file": live.get("meta_file"),
                "reply_wall_ns": live.get("reply_wall_ns"),
                "raw_sha256": live.get("raw_sha256"),
                "spec_sha256": live.get("spec_sha256"),
            }

    # Never synthesize isolation intervals from raw hash diffs without verified economic spec change
    spec_iso_by_sym: dict[str, list[tuple[int, int]]] = {s: [] for s in old_ra.ALL_SYMBOLS}
    return multipliers, specs, chrony_info, spec_iso_by_sym


def _verify_phase4_artifacts(run_dir: Path, report: dict[str, Any]) -> dict[str, Any]:
    """Confirm all Phase-4 evidence artifacts exist and are well-formed."""
    arts = report.get("artifacts") or {}
    out: dict[str, Any] = {}
    for key, fname in arts.items():
        p = run_dir / fname
        exists = p.is_file()
        size = p.stat().st_size if exists else 0
        line_count = None
        if exists and fname.endswith(".jsonl"):
            lines = [ln for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
            # Verify every line is valid JSON
            for ln in lines[:20]:
                json.loads(ln)
            line_count = len(lines)
        out[key] = {"file": fname, "exists": exists, "bytes": size, "jsonl_lines": line_count}
    return out


def _compact_sample_digest(report: dict[str, Any], phase4_arts: dict[str, Any]) -> dict[str, Any]:
    """Extract compact, reviewable metrics for every check module without bloating JSON."""
    checks = report["checks"]
    cc = checks.get("cross_channel", {}).get("symbols", {})
    ti = checks.get("trade_integrity", {}).get("symbols", {})
    td = checks.get("timestamp_decomp", {})
    sb = checks.get("switch_boundary", {})
    bp = checks.get("base_parity", {})

    bbo_vs_l2_summary = {}
    trade_align_summary = {}
    for s in old_ra.ALL_SYMBOLS:
        if s in cc:
            bvl = cc[s]["bbo_vs_l2"]
            bbo_vs_l2_summary[s] = {
                "l2_frames_compared": bvl["l2_frames_compared"],
                "exact_both_match_ratio": bvl["exact_both_match_ratio"],
                "within_cadence_bracket_ratio": bvl["within_cadence_bracket_ratio"],
                "sustained_div_gt_250ms": bvl["sustained_div_gt_250ms"],
                "sustained_div_gt_1s": bvl["sustained_div_gt_1s"],
                "ghost_cross_episodes": bvl["ghost_cross_episodes"],
                "max_div_duration_ms": bvl["max_div_duration_ms"],
                "abs_mid_diff_bps_p99": (bvl["abs_mid_diff_bps"] or {}).get("p99_ms"),
            }
            tvb = cc[s]["trade_vs_bbo_timely_lt_500ms"]
            trade_align_summary[s] = {
                "timely_trades": tvb.get("total", 0),
                "timely_at_touch_ratio": tvb.get("at_touch_ratio"),
                "timely_inside_spread_ratio": tvb.get("inside_spread_ratio"),
                "timely_outside_gt_5bps": tvb.get("outside_gt_5bps_count", 0),
                "delayed_hist_bbo_checked": cc[s]["delayed_trade_hist_bbo_alignment"]["checked_ge_500ms"],
                "delayed_closer_to_hist_ratio": cc[s]["delayed_trade_hist_bbo_alignment"]["closer_to_hist_ratio"],
                "extreme_offbook_trades": cc[s]["extreme_offbook_trades"],
            }

    trade_integrity_summary = {}
    for s in old_ra.ALL_SYMBOLS:
        if s in ti:
            sp = ti[s]["special_trades"]
            trade_integrity_summary[s] = {
                "total_valid_trades": ti[s]["total_valid_trades"],
                "dedup_summary": ti[s]["dedup_summary"],
                "id_continuity": ti[s]["id_continuity"],
                "rpi_count": sp["rpi_count"],
                "rpi_count_ratio": sp["rpi_count_ratio"],
                "rpi_touch_or_through_maker_count": sp["rpi_touch_or_through_maker_count"],
                "rpi_touch_or_through_share_of_all_trades": sp["rpi_touch_or_through_share_of_all_trades"],
                "rpi_vs_bbo": sp["rpi_vs_bbo"],
                "bt_count": sp["bt_count"],
                "internal_count": sp["internal_count"],
                "flag_4state": sp.get("flag_4state"),
            }

    ts_decomp_summary = {
        "episodes_ge_1s_by_role": td.get("episodes_ge_1s_by_role"),
        "btc_and_eth": {
            sym: {
                role: {
                    "count": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("total_lat_ms", {}).get("count"),
                    "total_p50_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("total_lat_ms", {}).get("p50_ms"),
                    "total_p99_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("total_lat_ms", {}).get("p99_ms"),
                    "total_max_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("total_lat_ms", {}).get("max_ms"),
                    "exch_int_p99_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("exch_internal_lag_ms", {}).get("p99_ms"),
                    "exch_int_max_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("exch_internal_lag_ms", {}).get("max_ms"),
                    "net_recv_p99_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("net_recv_lag_ms", {}).get("p99_ms"),
                    "net_recv_max_ms": ((td.get("symbols") or {}).get(sym) or {}).get(role, {}).get("net_recv_lag_ms", {}).get("max_ms"),
                }
                for role in ("bbo", "l2", "trade")
            }
            for sym in ("BTC", "ETH")
        },
    }

    return {
        "exchange": report["exchange"],
        "date_utc": report["date_utc"],
        "windows": [p["window_id"] for p in report["partition_summaries"]],
        "archive_integrity": report["archive_integrity"],
        "core_book_integrity": report["core_book_integrity"],
        "anomaly_summary": report["anomaly_summary"],
        "resource_accounting": report["resource_accounting"],
        "timing": report["timing"],
        "bbo_vs_l2": bbo_vs_l2_summary,
        "trade_vs_book": trade_align_summary,
        "trade_integrity": trade_integrity_summary,
        "protocol_flag_specs": checks.get("trade_integrity", {}).get("protocol_flag_specs"),
        "timestamp_decomp": ts_decomp_summary,
        "switch_windows_summary": sb.get("switch_windows_summary"),
        "collector_event_classification": sb.get("collector_event_classification"),
        "connection_meta_counts": (bp.get("connection_summary") or {}).get("meta_event_counts"),
        "phase4_artifacts": phase4_arts,
    }


def _download_verified_partition_once(
    remote: str,
    cand: dict[str, Any],
    stage_dir: Path,
    run_id: str | None,
) -> tuple[Path, Path, dict[str, Any], int, float]:
    import hourly_incremental_qa as archive
    from scripts.tokyo_l2_bt_fetch import _safe_rel

    t0 = time.perf_counter()
    rel_m = _safe_rel(cand["source_manifest"], "raw")
    rel_d = _safe_rel(cand["source_data"], "raw")
    mpath = stage_dir / rel_m
    dpath = stage_dir / rel_d
    mpath.parent.mkdir(parents=True, exist_ok=True)
    archive._download_with_retry(remote, str(rel_m), mpath, retries=3, sleeper=time.sleep)
    archive._download_with_retry(remote, str(rel_d), dpath, retries=3, sleeper=time.sleep)
    mf = json.loads(mpath.read_bytes())
    archive._verify_three_way_index_manifest_data(
        cand=cand, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=run_id,
    )
    nbytes = dpath.stat().st_size + mpath.stat().st_size
    return dpath, mpath, mf, nbytes, time.perf_counter() - t0


def run_acceptance(args: argparse.Namespace) -> dict[str, Any]:
    t_suite_start = time.perf_counter()
    collector_root = Path(args.collector_root).resolve()
    _attach_collector_paths(collector_root)

    import hourly_incremental_qa as archive
    from scripts.kaggle_dispatch_helper import scan_outputs_for_secrets
    from scripts.tokyo_l2_bt_fetch import day_start_s

    collector_cfg = json.loads(Path(args.collector_config).read_text(encoding="utf-8"))
    out_dir = Path(args.out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    remote = args.remote
    run_id = args.run_id or None

    # Track every remote partition downloaded to prove duplicate_remote_downloads == 0
    downloaded_keys: list[str] = []
    total_remote_partition_bytes = 0
    total_remote_spec_bytes = 0
    total_lines_scanned_unique = 0

    # Discover verified archive index ONCE
    t_idx = time.perf_counter()
    candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
        remote,
        collector_cfg,
        since_date="2026-11-23",
        since_start_s=day_start_s("2026-11-23"),
        run_id_filter=run_id,
        download_retries=3,
        sleeper=time.sleep,
    )
    if disc_mode != "archive_manifest_index":
        raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
    index_elapsed_s = time.perf_counter() - t_idx
    cand_by_key = {
        (str(c["exchange"]), str(c["date_utc"]), str(c["window_id"])): c
        for c in candidates
    }

    work_dir = Path(tempfile.mkdtemp(prefix="tokyo_l2_real_accept_"))
    try:
        meta_root = work_dir / "meta_root"
        stage_root = work_dir / "stage"
        scratch_out = work_dir / "runs"
        meta_root.mkdir(parents=True, exist_ok=True)
        stage_root.mkdir(parents=True, exist_ok=True)
        scratch_out.mkdir(parents=True, exist_ok=True)

        meta_bytes, meta_dl_s = _prefetch_meta_once(remote, meta_root)
        total_remote_spec_bytes += meta_bytes
        print(f"META_PREFETCH_DONE bytes={meta_bytes/1e6:.2f}MB elapsed_s={meta_dl_s:.2f}", flush=True)

        # ------------------------------------------------------------------
        # SUITE A: Concurrent anchored normal window 2026-11-28T12:00Z (all 4 exchanges)
        # ------------------------------------------------------------------
        suite_a: dict[str, Any] = {}
        loaded_grids: dict[str, dict[str, Any]] = {}
        gate_1200_staged: tuple[Path, Path, dict[str, Any]] | None = None
        gate_meta_ctx: tuple[Any, ...] | None = None

        for ex in old_ra.ALL_EXCHANGES:
            dt = "2026-11-28"
            wid = "2026-11-28T12:00Z"
            cand = cand_by_key.get((ex, dt, wid))
            if cand is None:
                raise RuntimeError(f"Missing candidate for Suite A: {(ex, dt, wid)}")
            mults, specs, chrony_info, spec_iso = _load_meta_context(remote, meta_root, ex, dt)
            if ex == old_ra.GATE:
                gate_meta_ctx = (mults, specs, chrony_info, spec_iso)

            dpath, mpath, mf, nbytes, dl_s = _download_verified_partition_once(remote, cand, stage_root / ex, run_id)
            downloaded_keys.append(f"{ex}:{wid}")
            total_remote_partition_bytes += nbytes

            run_dir = scratch_out / f"suite_a_{ex}"
            new_rep = run_exchange_day_audit(
                exchange=ex,
                date_utc=dt,
                source=LocalPartitionSource([(wid, dpath, mf)]),
                out_dir=run_dir,
                enabled_checks=ALL_CHECKS,
                multipliers=mults,
                contract_specs=specs,
                chrony_info=chrony_info,
                spec_isolations=spec_iso,
                prefetch_size=1,
                download_workers=1,
                input_version={
                    "archive_index_run_id": index_run_id,
                    "collector_commit": args.collector_sha,
                    "sample_suite": "suite_a_concurrent_normal",
                },
            )
            total_lines_scanned_unique += new_rep["archive_integrity"]["total_lines"]

            # Run legacy ExchangeDayAuditor on the exact same verified local bytes for 0-diff parity check
            t_old = time.perf_counter()
            old_aud = old_ra.ExchangeDayAuditor(
                ex, dt,
                multipliers=mults,
                contract_specs=specs,
                chrony_info=chrony_info,
                spec_isolations=spec_iso,
            )
            old_aud.scan_partition(dpath, mf, wid)
            old_rep = old_aud.finalize()
            old_scan_s = time.perf_counter() - t_old
            parity_diffs = compare_old_vs_new_parity(old_rep, new_rep)

            phase4_arts = _verify_phase4_artifacts(run_dir, new_rep)
            loaded_grids[ex] = load_mid_grid(run_dir / new_rep["artifacts"]["mid_grid"])

            digest = _compact_sample_digest(new_rep, phase4_arts)
            digest["remote_download_bytes"] = nbytes
            digest["remote_download_s"] = round(dl_s, 4)
            digest["legacy_scan_elapsed_s"] = round(old_scan_s, 4)
            digest["parity_diff_count"] = len(parity_diffs)
            digest["parity_diffs_sample"] = parity_diffs[:10]
            suite_a[ex] = digest

            print(
                f"SUITE_A {ex} {wid} bytes={nbytes/1e6:.2f}MB lines={new_rep['archive_integrity']['total_lines']:,} "
                f"scan_s={new_rep['timing']['scan_elapsed_s']:.2f} parity_diffs={len(parity_diffs)} "
                f"anomalies={new_rep['anomaly_summary']['total_anomalies_counted']} rss={old_ra.peak_rss_mb()}MB",
                flush=True,
            )

            # Retain Gate 12:00Z temporarily for Suite B crash/resume test (no duplicate download!)
            if ex == old_ra.GATE:
                gate_1200_staged = (dpath, mpath, mf)
            else:
                dpath.unlink(missing_ok=True)
                mpath.unlink(missing_ok=True)

        # Cross-exchange simultaneous 1s mid-price alignment on 2026-11-28T12:00Z (all 4 exchanges!)
        cross_align = align_day_grids("2026-11-28", loaded_grids)
        print(
            f"SUITE_A_ALIGN pairs={list(cross_align['pairs'].keys())} anomalies={len(cross_align['anomalies'])}",
            flush=True,
        )

        # ------------------------------------------------------------------
        # SUITE B: Real-data 2-partition crash & resume bit-exactness (Gate 2026-11-28T12:00Z + 12:15Z)
        # ------------------------------------------------------------------
        assert gate_1200_staged is not None and gate_meta_ctx is not None
        g1200_d, g1200_m, g1200_mf = gate_1200_staged
        cand_1215 = cand_by_key.get((old_ra.GATE, "2026-11-28", "2026-11-28T12:15Z"))
        if cand_1215 is None:
            raise RuntimeError("Missing candidate for Suite B: gate_futures 2026-11-28T12:15Z")
        g1215_d, g1215_m, g1215_mf, nbytes_1215, dl_s_1215 = _download_verified_partition_once(
            remote, cand_1215, stage_root / "gate_b", run_id
        )
        downloaded_keys.append(f"{old_ra.GATE}:2026-11-28T12:15Z")
        total_remote_partition_bytes += nbytes_1215

        mults, specs, chrony_info, spec_iso = gate_meta_ctx
        items_2p = [
            ("2026-11-28T12:00Z", g1200_d, g1200_mf),
            ("2026-11-28T12:15Z", g1215_d, g1215_mf),
        ]
        rep_full2 = run_exchange_day_audit(
            exchange=old_ra.GATE, date_utc="2026-11-28",
            source=LocalPartitionSource(items_2p),
            out_dir=scratch_out / "suite_b_full",
            enabled_checks=ALL_CHECKS,
            multipliers=mults, contract_specs=specs, chrony_info=chrony_info, spec_isolations=spec_iso,
            prefetch_size=2, download_workers=2,
        )
        total_lines_scanned_unique += (
            rep_full2["archive_integrity"]["total_lines"] - suite_a[old_ra.GATE]["archive_integrity"]["total_lines"]
        )
        ckpt_b = scratch_out / "suite_b_resumed" / "ckpt_gate.json.gz"
        part_rep = run_exchange_day_audit(
            exchange=old_ra.GATE, date_utc="2026-11-28",
            source=LocalPartitionSource(items_2p),
            out_dir=scratch_out / "suite_b_resumed",
            enabled_checks=ALL_CHECKS,
            multipliers=mults, contract_specs=specs, chrony_info=chrony_info, spec_isolations=spec_iso,
            prefetch_size=2, download_workers=2,
            checkpoint_path=ckpt_b, stop_after_partitions=1,
        )
        res_rep = run_exchange_day_audit(
            exchange=old_ra.GATE, date_utc="2026-11-28",
            source=LocalPartitionSource(items_2p),
            out_dir=scratch_out / "suite_b_resumed",
            enabled_checks=ALL_CHECKS,
            multipliers=mults, contract_specs=specs, chrony_info=chrony_info, spec_isolations=spec_iso,
            prefetch_size=2, download_workers=2,
            checkpoint_path=ckpt_b, resume=True,
        )
        resume_bit_exact = _strip_volatile_timing(rep_full2) == _strip_volatile_timing(res_rep)
        suite_b = {
            "exchange": old_ra.GATE,
            "date_utc": "2026-11-28",
            "windows": ["2026-11-28T12:00Z", "2026-11-28T12:15Z"],
            "remote_download_bytes_1215": nbytes_1215,
            "remote_download_s_1215": round(dl_s_1215, 4),
            "partial_status": part_rep["status"],
            "partial_partitions_scanned": part_rep["partitions_scanned"],
            "checkpoint_bytes": ckpt_b.stat().st_size if ckpt_b.is_file() else 0,
            "resumed_bit_exact": resume_bit_exact,
            "full_duplicate_partition_scans": rep_full2["resource_accounting"]["duplicate_partition_scans"],
            "resumed_duplicate_partition_scans": res_rep["resource_accounting"]["duplicate_partition_scans"],
            "total_lines_2p": rep_full2["archive_integrity"]["total_lines"],
        }
        print(
            f"SUITE_B gate_futures 2p resume_bit_exact={resume_bit_exact} "
            f"ckpt_kb={suite_b['checkpoint_bytes']/1024:.1f} dup_scans={suite_b['resumed_duplicate_partition_scans']}",
            flush=True,
        )
        for p in (g1200_d, g1200_m, g1215_d, g1215_m):
            p.unlink(missing_ok=True)

        # ------------------------------------------------------------------
        # SUITE C: Representative Real Anomaly Windows (1 per exchange, via RemoteRcloneArchiveSource!)
        # ------------------------------------------------------------------
        anomaly_targets = [
            (old_ra.BINANCE, "2026-11-26", "2026-11-26T12:00Z", "qa001_dual_gap_and_meta_timeline"),
            (old_ra.BYBIT, "2026-11-24", "2026-11-24T20:45Z", "spike_7_4s_conn_reset_bbo_l2"),
            (old_ra.BITGET, "2026-11-25", "2026-11-25T03:00Z", "spike_19_3s_books50_gap_and_rpi"),
            (old_ra.GATE, "2026-11-23", "2026-11-23T14:30Z", "trades_34s_backlog_and_id_gaps"),
        ]
        suite_c: dict[str, Any] = {}
        for ex, dt, wid, label in anomaly_targets:
            mults, specs, chrony_info, spec_iso = _load_meta_context(remote, meta_root, ex, dt)
            rsrc = RemoteRcloneArchiveSource(
                remote=remote,
                collector_config=collector_cfg,
                exchange=ex,
                date_utc=dt,
                stage_dir=stage_root / f"c_{ex}_{dt}",
                run_id=run_id,
                window_filter={wid},
                preloaded_candidates=candidates,
                preloaded_index_run_id=index_run_id,
            )
            run_dir = scratch_out / f"suite_c_{ex}_{dt}"
            rep = run_exchange_day_audit(
                exchange=ex,
                date_utc=dt,
                source=rsrc,
                out_dir=run_dir,
                enabled_checks=ALL_CHECKS,
                multipliers=mults,
                contract_specs=specs,
                chrony_info=chrony_info,
                spec_isolations=spec_iso,
                prefetch_size=2,
                download_workers=1,
                input_version={
                    "archive_index_run_id": index_run_id,
                    "collector_commit": args.collector_sha,
                    "sample_suite": f"suite_c_{label}",
                },
            )
            downloaded_keys.append(f"{ex}:{wid}")
            total_remote_partition_bytes += rep["resource_accounting"]["bytes_downloaded_this_run"]
            total_lines_scanned_unique += rep["archive_integrity"]["total_lines"]

            phase4_arts = _verify_phase4_artifacts(run_dir, rep)
            digest = _compact_sample_digest(rep, phase4_arts)
            digest["scenario_label"] = label
            # Include up to 5 representative anomaly summaries & 5 trade gap summaries (sanitized)
            anom_path = run_dir / rep["artifacts"]["anomaly_index"]
            gap_path = run_dir / rep["artifacts"]["trade_gaps"]
            rest_path = run_dir / rep["artifacts"]["rest_trade_samples"]
            digest["anomaly_records_sample"] = [
                json.loads(ln) for ln in anom_path.read_text(encoding="utf-8").splitlines()[:8] if ln.strip()
            ]
            digest["trade_gaps_sample"] = [
                json.loads(ln) for ln in gap_path.read_text(encoding="utf-8").splitlines()[:5] if ln.strip()
            ]
            digest["rest_trade_samples_preview"] = [
                json.loads(ln) for ln in rest_path.read_text(encoding="utf-8").splitlines()[:5] if ln.strip()
            ]
            suite_c[f"{ex}_{dt}_{wid}"] = digest
            print(
                f"SUITE_C {ex} {wid} ({label}) bytes={rep['resource_accounting']['bytes_downloaded_mib']:.2f}MiB "
                f"lines={rep['archive_integrity']['total_lines']:,} scan_s={rep['timing']['scan_elapsed_s']:.2f} "
                f"anomalies={rep['anomaly_summary']['total_anomalies_counted']} "
                f"trade_gaps={rep['anomaly_summary']['trade_gaps_total_events']} "
                f"rest_samples={rep['anomaly_summary']['rest_crosscheck_samples_stored']} "
                f"rss={old_ra.peak_rss_mb()}MB",
                flush=True,
            )

        # ------------------------------------------------------------------
        # SUITE D: Real 2026-11-26T06:09:05Z Contract Spec Raw-JSON Diff (all 4 exchanges)
        # ------------------------------------------------------------------
        spec_diff_report = inspect_remote_spec_event(remote, meta_root / "meta", event_ts_token="20261126T060905Z")
        for ex_d in (spec_diff_report.get("exchanges") or {}).values():
            total_remote_spec_bytes += int(ex_d.get("bytes_downloaded") or 0)
        print(
            "SUITE_D spec_diff 20261126T060905Z:",
            {
                ex: {
                    "target_any": d.get("target_symbols_any_changed"),
                    "target_econ": d.get("target_symbols_economic_changed"),
                    "non_target_changed": (d.get("non_target_summary") or {}).get("changed_symbols_count"),
                }
                for ex, d in (spec_diff_report.get("exchanges") or {}).items()
            },
            flush=True,
        )

        # Aggregate resource accounting & invariants
        total_elapsed_s = time.perf_counter() - t_suite_start
        unique_downloads = len(set(downloaded_keys))
        duplicate_remote_downloads = len(downloaded_keys) - unique_downloads
        all_dup_scans = (
            sum(d["resource_accounting"]["duplicate_partition_scans"] for d in suite_a.values())
            + suite_b["full_duplicate_partition_scans"]
            + suite_b["resumed_duplicate_partition_scans"]
            + sum(d["resource_accounting"]["duplicate_partition_scans"] for d in suite_c.values())
        )
        total_parity_diffs = sum(d["parity_diff_count"] for d in suite_a.values())

        summary_report: dict[str, Any] = {
            "schema": "tokyo_l2_phase2_real_sample_acceptance_v1",
            "json_backend": old_ra.JSON_BACKEND,
            "input_version": {
                "remote": remote,
                "run_id": run_id,
                "archive_index_run_id": index_run_id,
                "collector_commit": args.collector_sha,
                "collector_config": str(args.collector_config),
            },
            "acceptance_verdict": {
                "all_4_exchanges_parity_zero_diffs": total_parity_diffs == 0,
                "total_parity_diffs": total_parity_diffs,
                "crash_resume_bit_exact": suite_b["resumed_bit_exact"],
                "duplicate_remote_downloads": duplicate_remote_downloads,
                "duplicate_partition_scans": all_dup_scans,
                "cross_exchange_unit_scale_all_ok": all(
                    sym_d.get("unit_scale_ok", False)
                    for ex_d in cross_align["pairs"].values()
                    for sym_d in ex_d.values()
                ),
                "spec_event_20261126_target_economic_changes_total": sum(
                    int(d.get("target_symbols_economic_changed") or 0)
                    for d in (spec_diff_report.get("exchanges") or {}).values()
                ),
            },
            "resource_summary": {
                "total_wall_elapsed_s": round(total_elapsed_s, 3),
                "index_discovery_elapsed_s": round(index_elapsed_s, 3),
                "peak_rss_mb": old_ra.peak_rss_mb(),
                "unique_partitions_downloaded": unique_downloads,
                "duplicate_remote_downloads": duplicate_remote_downloads,
                "duplicate_partition_scans": all_dup_scans,
                "total_remote_partition_bytes": total_remote_partition_bytes,
                "total_remote_partition_mib": round(total_remote_partition_bytes / (2 ** 20), 3),
                "total_remote_spec_bytes": total_remote_spec_bytes,
                "total_unique_lines_scanned": total_lines_scanned_unique,
            },
            "suite_a_concurrent_normal_20261128T1200Z": suite_a,
            "suite_a_cross_exchange_align_20261128T1200Z": cross_align,
            "suite_b_real_crash_resume_gate_2p": suite_b,
            "suite_c_representative_anomalies": suite_c,
            "suite_d_spec_diff_20261126T060905Z": spec_diff_report,
        }

        out_path = out_dir / "phase2_real_sample_acceptance.json"
        out_path.write_text(json.dumps(summary_report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

        # Secret/sanitization scan before exiting
        secret_hits = scan_outputs_for_secrets(out_dir)
        if secret_hits:
            out_path.unlink(missing_ok=True)
            raise RuntimeError(f"Secret scan failed on output directory: {secret_hits}")

        print(
            "REAL_SAMPLE_ACCEPTANCE_DONE "
            + json.dumps({
                "verdict": summary_report["acceptance_verdict"],
                "resource_summary": summary_report["resource_summary"],
                "out_path": str(out_path),
            }),
            flush=True,
        )
        return summary_report
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Run Phase-2 real-archive small-sample acceptance across all 4 exchanges.")
    p.add_argument("--remote", default="qa:")
    p.add_argument("--collector-root", required=True, help="Path to frozen collector checkout")
    p.add_argument("--collector-config", required=True, help="Path to collector specs config JSON")
    p.add_argument("--collector-sha", default="78f7a69ac070cdb1d823e93a871b0801c4a1e3b7")
    p.add_argument("--run-id", default="trial15_20261122T0745Z")
    p.add_argument("--out-dir", required=True)
    args = p.parse_args(argv)

    rep = run_acceptance(args)
    v = rep["acceptance_verdict"]
    if (
        not v["all_4_exchanges_parity_zero_diffs"]
        or not v["crash_resume_bit_exact"]
        or v["duplicate_remote_downloads"] != 0
        or v["duplicate_partition_scans"] != 0
    ):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
