#!/usr/bin/env python3
"""Independent full-EOF raw market data audit Kaggle task (NO strategy backtest).

Downloads and streams every archived 15-minute `.tsv.zst` partition for requested
`(exchange, date_utc)` pairs from line 1 to EOF, verifies SHA-256 / manifest / sequence /
orderbook / trade protocol integrity, records all A/B connection faults & unavailable
intervals, and computes Chapter 4 descriptive market statistics.

Strict boundaries:
  - Read-only access to raw archive (`[qa]` / `scope=drive.readonly`).
  - Hard-blocks 2026-11-30 (independent holdout) and dates >= 2026-11-30.
  - Deletes each `.tsv.zst` immediately after scanning to keep disk usage minimal.
  - Writes compact JSON summaries only (zero raw market payloads or credentials).
  - Never executes any strategy backtest.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import gc
import hashlib
import io
import json
import os
from pathlib import Path
import re
import resource
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from typing import Any

WORK = Path("/kaggle/working")
REMOTE = "qa:"
CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
DEFAULT_COLLECTOR_CONFIG = CODE / "collector" / "specs" / "config.trial_15m.json"
AUDIT_SCRATCH = Path("/tmp/tokyo_l2_raw_audit")

ALLOWED_AUDIT_DATES = frozenset({
    "2026-11-23", "2026-11-24", "2026-11-25", "2026-11-26",
    "2026-11-27", "2026-11-28", "2026-11-29",
})
AUTHORIZED_HOLDOUT_AUDIT_DATE = "2026-11-30"
STANDARD_96_HHMM = tuple(f"{h:02d}{m:02d}" for h in range(24) for m in (0, 15, 30, 45))
RAW_PARTITION_NAME_RE = re.compile(
    r"^(?P<ex>binance_futures|bybit_linear|gate_futures|bitget_v3)_"
    r"(?P<ymd>\d{8})_(?P<hhmm>\d{4})_p(?P<pm>\d+)m_(?P<rest>.+?)\.(?P<ext>tsv\.zst|manifest\.json)$"
)


def _ensure_sys_path() -> None:
    for p in (
        CODE / "repo" / "scripts",
        CODE / "collector" / "python",
        Path(__file__).resolve().parents[2] / "scripts",
        Path(__file__).resolve().parents[2] / "kaggle" / "tasks",
    ):
        s = str(p)
        if p.exists() and s not in sys.path:
            sys.path.insert(0, s)


def _peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 1)


def setup_audit_env() -> dict[str, Any]:
    """Configure Kaggle env (rclone + read-only Drive [qa] + zstandard) and optional orjson."""
    import importlib

    _ensure_sys_path()
    import unified_backtest as ub

    env_info = ub.setup_kaggle_env()
    orjson_installed = False
    orjson_importable = False
    orjson_err = ""
    try:
        import orjson  # noqa: F401
        orjson_installed = True
        orjson_importable = True
    except ImportError:
        r_oj = subprocess.run(
            [sys.executable, "-m", "pip", "install", "-q", "orjson"],
            capture_output=True, text=True,
        )
        if r_oj.returncode == 0:
            orjson_installed = True
            importlib.invalidate_caches()
            try:
                import orjson  # noqa: F401
                orjson_importable = True
            except ImportError as exc:
                orjson_err = f"{type(exc).__name__}: {exc}"
        else:
            orjson_err = (r_oj.stderr or r_oj.stdout or "")[-300:]
    env_info["orjson_installed"] = orjson_installed
    env_info["orjson_importable"] = orjson_importable
    if orjson_err:
        env_info["orjson_error"] = orjson_err
    return env_info


def _resolve_exchange_specs(
    remote: str,
    meta_dir: Path,
    exchange: str,
    day_start_ns: int,
) -> tuple[dict[str, float], dict[str, dict[str, Any]]]:
    """Load historical contract specs (observed <= day_start_ns) for all 6 symbols."""
    import hourly_incremental_qa as archive
    from tokyo_l2_exchange_adapters import load_live_contract_from_meta, to_native_symbol
    from tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, parse_binance_exchange_info

    multipliers: dict[str, float] = {s: 1.0 for s in ALL_SYMBOLS}
    specs: dict[str, dict[str, Any]] = {}

    if exchange == BINANCE:
        metas = []
        for path in sorted((meta_dir / "specs").glob("binance_futures_*.meta.json")):
            meta = json.loads(path.read_text(encoding="utf-8"))
            if meta.get("exchange") == BINANCE and int(meta.get("reply_wall_ns") or 0) <= day_start_ns:
                metas.append((int(meta["reply_wall_ns"]), path.name, meta))
        if metas:
            reply_ns, meta_name, meta = max(metas, key=lambda x: (x[0], x[1]))
            raw_name = str(meta["raw_file"])
            if Path(raw_name).name == raw_name and raw_name.startswith("binance_futures_"):
                with tempfile.TemporaryDirectory() as td:
                    raw_path = Path(td) / raw_name
                    archive._download_with_retry(remote, "meta/specs/" + raw_name, raw_path, retries=3, sleeper=time.sleep)
                    raw_bytes = raw_path.read_bytes()
                if hashlib.sha256(raw_bytes).hexdigest() != meta["sha256"]:
                    raise ValueError("Binance exchangeInfo snapshot digest mismatch")
                parsed = parse_binance_exchange_info(json.loads(raw_bytes))
                for sym, sp in parsed.items():
                    sp["meta_file"] = meta_name
                    sp["reply_wall_ns"] = reply_ns
                    sp["raw_sha256"] = meta["sha256"]
                    specs[sym] = sp
                    multipliers[sym] = float(sp.get("contract_multiplier") or 1.0)
        return multipliers, specs

    for sym in ALL_SYMBOLS:
        native = to_native_symbol(exchange, sym)
        live = load_live_contract_from_meta(remote, meta_dir, exchange, native, day_start_ns)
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
    return multipliers, specs


def _audit_one_exchange_day(task_spec: dict[str, Any]) -> dict[str, Any]:
    """Worker entrypoint: download, full-EOF scan, and summarize one (exchange, date_utc)."""
    _ensure_sys_path()
    import hourly_incremental_qa as archive
    from qa_convert import load_spec_change_isolations
    from tokyo_l2_bt_fetch import _safe_rel, day_start_s, fetch_meta
    from tokyo_l2_raw_audit import (
        ALL_SYMBOLS,
        ExchangeDayAuditor,
        day_bounds_ns,
        load_chrony_day_summary,
        norm_base_symbol,
    )

    exchange = str(task_spec["exchange"])
    date_utc = str(task_spec["date_utc"])
    out_dir = Path(task_spec["out_dir"])
    collector_cfg = json.loads(Path(task_spec["collector_config"]).read_text(encoding="utf-8"))
    run_id = str(task_spec.get("run_id") or "")
    batch_windows = int(task_spec.get("batch_windows", 8))
    download_workers = int(task_spec.get("download_workers", 4))

    t0 = time.time()
    work_dir = AUDIT_SCRATCH / f"{date_utc}_{exchange}_{os.getpid()}"
    work_dir.mkdir(parents=True, exist_ok=True)
    meta_root = work_dir / "meta_root"
    raw_stage = work_dir / "raw_stage"
    meta_root.mkdir(parents=True, exist_ok=True)
    raw_stage.mkdir(parents=True, exist_ok=True)

    try:
        d_start_s = day_start_s(date_utc)
        day_start_ns, day_end_ns = day_bounds_ns(date_utc)

        # 1. Discover verified partitions for this (exchange, date_utc)
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            REMOTE, collector_cfg, since_date=date_utc, since_start_s=d_start_s,
            run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
        chosen = sorted(
            [c for c in candidates if c["exchange"] == exchange and c["date_utc"] == date_utc],
            key=lambda x: str(x["window_id"]),
        )

        # 2. Fetch Chrony & contract spec metadata
        fetch_meta(REMOTE, date_utc, (exchange,), meta_root)
        meta_dir = meta_root / "meta"
        chrony_csv = meta_dir / "chrony" / f"chrony_{date_utc.replace('-', '')}.csv"
        chrony_info = load_chrony_day_summary(chrony_csv if chrony_csv.is_file() else None, date_utc)
        multipliers, specs = _resolve_exchange_specs(REMOTE, meta_dir, exchange, day_start_ns)

        raw_spec_iso = load_spec_change_isolations(meta_dir)
        spec_change_events = list(raw_spec_iso.get((exchange, date_utc), ()))
        spec_iso_by_sym: dict[str, list[tuple[int, int]]] = {s: [] for s in ALL_SYMBOLS}
        for ev in spec_change_events:
            # Only apply an unavailable interval when an explicit isolation_required span is present;
            # never fabricate a synthetic 60s outage from routine utc_midnight spec poll diffs.
            if ev.get("isolation_required") is True and ev.get("start_wall_ns") and ev.get("end_wall_ns"):
                s_ns = int(ev["start_wall_ns"])
                e_ns = int(ev["end_wall_ns"])
                b = norm_base_symbol(ev.get("symbol"))
                if b:
                    spec_iso_by_sym[b].append((s_ns, e_ns))
                else:
                    for sym in ALL_SYMBOLS:
                        spec_iso_by_sym[sym].append((s_ns, e_ns))

        auditor = ExchangeDayAuditor(
            exchange,
            date_utc,
            multipliers=multipliers,
            contract_specs=specs,
            chrony_info=chrony_info,
            spec_isolations=spec_iso_by_sym,
        )

        # 3. Stream download + scan in small window batches, deleting .tsv.zst immediately
        download_s = 0.0
        scan_s = 0.0

        def download_one(c: dict[str, Any]) -> tuple[dict[str, Any], Path, Path, dict[str, Any]]:
            rel_m = _safe_rel(c["source_manifest"], "raw")
            rel_d = _safe_rel(c["source_data"], "raw")
            mpath = raw_stage / rel_m
            dpath = raw_stage / rel_d
            mpath.parent.mkdir(parents=True, exist_ok=True)
            archive._download_with_retry(REMOTE, str(rel_m), mpath, retries=3, sleeper=time.sleep)
            archive._download_with_retry(REMOTE, str(rel_d), dpath, retries=3, sleeper=time.sleep)
            mf = json.loads(mpath.read_bytes())
            archive._verify_three_way_index_manifest_data(
                cand=c, manifest_path=mpath, manifest=mf, data_path=dpath, run_id_filter=(run_id or None),
            )
            return c, dpath, mpath, mf

        for b_idx in range(0, len(chosen), batch_windows):
            batch = chosen[b_idx : b_idx + batch_windows]
            t_dl = time.time()
            with ThreadPoolExecutor(max_workers=download_workers) as pool:
                downloaded = list(pool.map(download_one, batch))
            download_s += time.time() - t_dl
            downloaded.sort(key=lambda x: str(x[0]["window_id"]))

            t_sc = time.time()
            for cand, dpath, mpath, mf in downloaded:
                wid = str(cand["window_id"])
                try:
                    auditor.scan_partition(dpath, mf, wid)
                finally:
                    if dpath.exists():
                        dpath.unlink()
                    if mpath.exists():
                        mpath.unlink()
            scan_s += time.time() - t_sc
            done_n = b_idx + len(batch)
            if done_n % 24 == 0 or done_n == len(chosen):
                print(
                    f"AUDIT_PROGRESS {date_utc} {exchange} windows={done_n}/{len(chosen)} "
                    f"dl_s={download_s:.1f} scan_s={scan_s:.1f} lines={auditor.total_lines:,} "
                    f"rss_mb={_peak_rss_mb()}",
                    flush=True,
                )

        report = auditor.finalize()
        report["run_id"] = run_id or index_run_id
        report["index_effective_run_id"] = index_run_id
        report["spec_change_events_count"] = len(spec_change_events)
        report["spec_change_events"] = spec_change_events[:20]
        report["timing"] = {
            "download_elapsed_s": round(download_s, 2),
            "scan_elapsed_s": round(scan_s, 2),
            "total_elapsed_s": round(time.time() - t0, 2),
        }

        out_path = out_dir / f"audit_{exchange}_{date_utc}.json"
        tmp_path = out_dir / f".audit_{exchange}_{date_utc}.json.tmp"
        tmp_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        tmp_path.replace(out_path)

        return {
            "exchange": exchange,
            "date_utc": date_utc,
            "status": "ok",
            "report_file": out_path.name,
            "partitions_scanned": report["archive_integrity"]["partitions_scanned"],
            "compressed_gib": report["archive_integrity"]["total_compressed_gib"],
            "total_lines": report["archive_integrity"]["total_lines"],
            "sha256_failures": len(report["archive_integrity"]["sha256_failures"]),
            "manifest_mismatches": len(report["archive_integrity"]["manifest_mismatches"]),
            "switches_total": report["connection_summary"]["switches_total"],
            "dual_gap_count": report["connection_summary"]["dual_gap_count"],
            "local_loss_events": report["connection_summary"]["local_loss_events"],
            "timing": report["timing"],
            "peak_rss_mb": report["peak_rss_mb"],
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        gc.collect()


def _extract_econ_spec(sp: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(sp, dict):
        return {}
    return {
        "price_tick": sp.get("price_tick"),
        "qty_step": sp.get("qty_step"),
        "min_qty": sp.get("min_qty"),
        "contract_multiplier": sp.get("contract_multiplier"),
    }


def _scan_boundary_partition_state(
    *,
    exchange: str,
    data_path: Path,
    manifest: dict[str, Any],
    mode: str,
    midnight_ns: int,
) -> dict[str, Any]:
    """Read-only scan of a single boundary 15m partition (`prev_last` or `curr_first`).

    Extracts rx_seq endpoints, boot_id, boundary META events (within 60s of UTC midnight),
    and per-symbol last (for prev_last) or first (for curr_first) L2/BBO protocol states.
    """
    import zstandard as zstd
    from tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, BYBIT, norm_base_symbol

    try:
        import orjson  # type: ignore[import-not-found]
        _loads = orjson.loads
    except ImportError:
        _loads = json.loads

    boot_id = str(manifest.get("boot_id") or "")
    first_rx_seq: int | None = None
    last_rx_seq: int | None = None
    first_wall_ns: int | None = None
    last_wall_ns: int | None = None
    boundary_meta_events: list[dict[str, Any]] = []
    disqualifying_meta_by_sym: dict[str, list[dict[str, Any]]] = {s: [] for s in ALL_SYMBOLS}

    l2_state: dict[str, dict[str, Any] | None] = {s: None for s in ALL_SYMBOLS}
    bbo_state: dict[str, dict[str, Any] | None] = {s: None for s in ALL_SYMBOLS}
    first_snapshot_wall_ns: dict[str, int | None] = {s: None for s in ALL_SYMBOLS}
    snapshot_before_first_l2: dict[str, bool] = {s: False for s in ALL_SYMBOLS}
    l2_seen: set[str] = set()
    bbo_seen: set[str] = set()
    meta_window_ns = 60 * 1_000_000_000

    dctx = zstd.ZstdDecompressor()
    with data_path.open("rb") as fh, dctx.stream_reader(fh) as reader:
        text = io.TextIOWrapper(reader, encoding="utf-8", errors="strict")
        for line in text:
            trimmed = line.rstrip("\n")
            if not trimmed:
                continue
            parts = trimmed.split("\t", 6)
            if len(parts) != 7:
                continue
            wall = int(parts[0])
            conn = parts[2]
            epoch = int(parts[3])
            rx = int(parts[4])
            kind = parts[5]
            raw = parts[6]

            if first_rx_seq is None:
                first_rx_seq = rx
                first_wall_ns = wall
            last_rx_seq = rx
            last_wall_ns = wall

            if kind == "META":
                try:
                    obj = _loads(raw)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                ev = str(obj.get("event") or "")
                sym_raw = str(obj.get("symbol") or "ALL").strip()
                if abs(wall - midnight_ns) <= meta_window_ns and len(boundary_meta_events) < 200:
                    boundary_meta_events.append({
                        "wall_ns": wall,
                        "offset_from_midnight_ms": round((wall - midnight_ns) / 1e6, 3),
                        "conn_id": conn,
                        "epoch": epoch,
                        "rx_seq": rx,
                        "event": ev,
                        "symbol": sym_raw,
                        "reason": str(obj.get("reason") or ""),
                    })
                if mode == "curr_first" and exchange == BINANCE and ev in ("REST_SNAPSHOT", "REST_SNAPSHOT_ANCHOR"):
                    b_snap = norm_base_symbol(obj.get("symbol"))
                    if b_snap and b_snap in l2_state and first_snapshot_wall_ns[b_snap] is None:
                        first_snapshot_wall_ns[b_snap] = wall
                        if b_snap not in l2_seen:
                            snapshot_before_first_l2[b_snap] = True
                if mode == "curr_first" and ev in ("SWITCH", "GAP_START", "LOCAL_LOSS", "DEPTH_UNAVAILABLE"):
                    is_all = (not sym_raw) or (sym_raw.upper() == "ALL")
                    rec = {"wall_ns": wall, "event": ev, "symbol": sym_raw, "reason": str(obj.get("reason") or "")}
                    targets = ALL_SYMBOLS if is_all else ([norm_base_symbol(sym_raw)] if norm_base_symbol(sym_raw) else [])
                    for b in targets:
                        if b and b not in l2_seen:
                            disqualifying_meta_by_sym[b].append(rec)
                continue

            if exchange == BYBIT:
                if '"topic":"orderbook.50.' not in raw and '"topic": "orderbook.50.' not in raw:
                    continue
                try:
                    obj = _loads(raw)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                topic = str(obj.get("topic") or "")
                if not topic.startswith("orderbook.50."):
                    continue
                data = obj.get("data")
                if not isinstance(data, dict):
                    continue
                base = norm_base_symbol(data.get("s") or topic.split(".")[-1])
                if not base or base not in l2_state:
                    continue
                msg_type = str(obj.get("type") or "")
                rec = {
                    "wall_ns": wall,
                    "offset_from_midnight_ms": round((wall - midnight_ns) / 1e6, 3),
                    "conn_id": conn,
                    "epoch": epoch,
                    "rx_seq": rx,
                    "type": msg_type,
                    "u": data.get("u"),
                    "seq": data.get("seq"),
                    "ts_ms": obj.get("ts"),
                    "cts_ms": obj.get("cts"),
                    "n_bids": len(data.get("b") or ()),
                    "n_asks": len(data.get("a") or ()),
                }
                if mode == "prev_last":
                    l2_state[base] = rec
                else:
                    if msg_type == "snapshot" and first_snapshot_wall_ns[base] is None:
                        first_snapshot_wall_ns[base] = wall
                        if base not in l2_seen:
                            snapshot_before_first_l2[base] = True
                    if base not in l2_seen:
                        l2_state[base] = rec
                        l2_seen.add(base)
            elif exchange == BINANCE:
                if kind == "REST_SNAPSHOT" or '"lastUpdateId"' in raw:
                    try:
                        obj = _loads(raw)
                    except Exception:
                        continue
                    if isinstance(obj, dict) and "lastUpdateId" in obj:
                        base = norm_base_symbol(obj.get("symbol") or obj.get("s"))
                        if base and base in l2_state:
                            if mode == "curr_first" and first_snapshot_wall_ns[base] is None:
                                first_snapshot_wall_ns[base] = wall
                                if base not in l2_seen:
                                    snapshot_before_first_l2[base] = True
                    continue
                is_depth = ("depthUpdate" in raw) or ("@depth" in raw)
                is_bbo = ("bookTicker" in raw)
                if not (is_depth or is_bbo):
                    continue
                try:
                    obj = _loads(raw)
                except Exception:
                    continue
                if not isinstance(obj, dict):
                    continue
                data = obj.get("data") if isinstance(obj.get("data"), dict) else obj
                ev_t = str(data.get("e") or "")
                base = norm_base_symbol(data.get("s"))
                if not base or base not in l2_state:
                    continue
                if ev_t == "depthUpdate":
                    rec = {
                        "wall_ns": wall,
                        "offset_from_midnight_ms": round((wall - midnight_ns) / 1e6, 3),
                        "conn_id": conn,
                        "epoch": epoch,
                        "rx_seq": rx,
                        "U": data.get("U"),
                        "u": data.get("u"),
                        "pu": data.get("pu"),
                        "E_ms": data.get("E"),
                        "T_ms": data.get("T"),
                    }
                    if mode == "prev_last":
                        l2_state[base] = rec
                    elif base not in l2_seen:
                        l2_state[base] = rec
                        l2_seen.add(base)
                elif ev_t == "bookTicker":
                    rec = {
                        "wall_ns": wall,
                        "offset_from_midnight_ms": round((wall - midnight_ns) / 1e6, 3),
                        "conn_id": conn,
                        "epoch": epoch,
                        "rx_seq": rx,
                        "u": data.get("u"),
                        "E_ms": data.get("E"),
                        "T_ms": data.get("T"),
                    }
                    if mode == "prev_last":
                        bbo_state[base] = rec
                    elif base not in bbo_seen:
                        bbo_state[base] = rec
                        bbo_seen.add(base)

    return {
        "boot_id": boot_id,
        "first_rx_seq": first_rx_seq,
        "last_rx_seq": last_rx_seq,
        "first_wall_ns": first_wall_ns,
        "last_wall_ns": last_wall_ns,
        "boundary_meta_events": boundary_meta_events,
        "disqualifying_meta_by_sym": disqualifying_meta_by_sym,
        "l2_state": l2_state,
        "bbo_state": bbo_state,
        "first_snapshot_wall_ns": first_snapshot_wall_ns,
        "snapshot_before_first_l2": snapshot_before_first_l2,
    }


def _inspect_cross_day_handoff(
    *,
    exchange: str,
    prev_date: str,
    target_date: str,
    collector_cfg: dict[str, Any],
    run_id: str,
    out_dir: Path,
) -> dict[str, Any]:
    """Read-only midnight orderbook continuity check between `prev_date 23:45Z` and `target_date 00:00Z`."""
    _ensure_sys_path()
    import hourly_incremental_qa as archive
    from tokyo_l2_bt_fetch import _safe_rel, day_start_s, fetch_meta
    from tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE, BYBIT, day_bounds_ns

    t0 = time.time()
    work_dir = AUDIT_SCRATCH / f"handoff_{exchange}_{prev_date}_{target_date}_{os.getpid()}"
    work_dir.mkdir(parents=True, exist_ok=True)
    raw_stage = work_dir / "raw_stage"
    meta_prev = work_dir / "meta_prev"
    meta_curr = work_dir / "meta_curr"
    raw_stage.mkdir(parents=True, exist_ok=True)
    meta_prev.mkdir(parents=True, exist_ok=True)
    meta_curr.mkdir(parents=True, exist_ok=True)

    try:
        prev_start_s = day_start_s(prev_date)
        prev_start_ns, midnight_ns = day_bounds_ns(prev_date)
        curr_start_ns, _ = day_bounds_ns(target_date)
        assert midnight_ns == curr_start_ns, f"Non-adjacent cross-day dates: {prev_date} -> {target_date}"

        cands, disc_mode, warnings, _, _ = archive._discover_verified_candidates(
            REMOTE, collector_cfg, since_date=prev_date, since_start_s=prev_start_s,
            run_id_filter=(run_id or None), download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"handoff index unavailable: mode={disc_mode}, warnings={warnings}")
        prev_cands = sorted(
            [c for c in cands if c["exchange"] == exchange and c["date_utc"] == prev_date],
            key=lambda x: str(x["window_id"]),
        )
        curr_cands = sorted(
            [c for c in cands if c["exchange"] == exchange and c["date_utc"] == target_date],
            key=lambda x: str(x["window_id"]),
        )
        if not prev_cands or not curr_cands:
            raise RuntimeError(f"Missing boundary candidates for {exchange}: prev={len(prev_cands)}, curr={len(curr_cands)}")

        prev_c = prev_cands[-1]
        curr_c = curr_cands[0]

        def _fetch_verified(c: dict[str, Any]) -> tuple[Path, dict[str, Any]]:
            rel_m = _safe_rel(c["source_manifest"], "raw")
            rel_d = _safe_rel(c["source_data"], "raw")
            mp = raw_stage / rel_m
            dp = raw_stage / rel_d
            mp.parent.mkdir(parents=True, exist_ok=True)
            archive._download_with_retry(REMOTE, str(rel_m), mp, retries=3, sleeper=time.sleep)
            archive._download_with_retry(REMOTE, str(rel_d), dp, retries=3, sleeper=time.sleep)
            mf = json.loads(mp.read_bytes())
            archive._verify_three_way_index_manifest_data(
                cand=c, manifest_path=mp, manifest=mf, data_path=dp, run_id_filter=(run_id or None),
            )
            return dp, mf

        prev_dp, prev_mf = _fetch_verified(prev_c)
        curr_dp, curr_mf = _fetch_verified(curr_c)

        fetch_meta(REMOTE, prev_date, (exchange,), meta_prev)
        fetch_meta(REMOTE, target_date, (exchange,), meta_curr)
        _, prev_specs = _resolve_exchange_specs(REMOTE, meta_prev / "meta", exchange, prev_start_ns)
        _, curr_specs = _resolve_exchange_specs(REMOTE, meta_curr / "meta", exchange, curr_start_ns)

        prev_st = _scan_boundary_partition_state(
            exchange=exchange, data_path=prev_dp, manifest=prev_mf, mode="prev_last", midnight_ns=midnight_ns,
        )
        curr_st = _scan_boundary_partition_state(
            exchange=exchange, data_path=curr_dp, manifest=curr_mf, mode="curr_first", midnight_ns=midnight_ns,
        )

        boot_match = bool(prev_st["boot_id"]) and (prev_st["boot_id"] == curr_st["boot_id"])
        rx_gap = (
            int(curr_st["first_rx_seq"]) - int(prev_st["last_rx_seq"]) - 1
            if (prev_st["last_rx_seq"] is not None and curr_st["first_rx_seq"] is not None)
            else None
        )

        per_symbol: dict[str, Any] = {}
        for sym in ALL_SYMBOLS:
            p_econ = _extract_econ_spec(prev_specs.get(sym))
            c_econ = _extract_econ_spec(curr_specs.get(sym))
            spec_eq = bool(p_econ) and (p_econ == c_econ)
            pl2 = prev_st["l2_state"].get(sym)
            cl2 = curr_st["l2_state"].get(sym)
            disq = curr_st["disqualifying_meta_by_sym"].get(sym) or []
            same_ce = bool(
                pl2 and cl2 and pl2["conn_id"] == cl2["conn_id"] and pl2["epoch"] == cl2["epoch"]
            )
            entry: dict[str, Any] = {
                "economic_spec_prev": p_econ,
                "economic_spec_curr": c_econ,
                "economic_spec_equal": spec_eq,
                "prev_last_l2": pl2,
                "curr_first_l2": cl2,
                "same_conn_and_epoch": same_ce,
                "disqualifying_meta_before_first_l2": disq,
                "first_natural_snapshot_in_0000z_wall_ns": curr_st["first_snapshot_wall_ns"].get(sym),
                "first_natural_snapshot_offset_ms": (
                    round((int(curr_st["first_snapshot_wall_ns"][sym]) - midnight_ns) / 1e6, 3)
                    if curr_st["first_snapshot_wall_ns"].get(sym) is not None else None
                ),
            }
            if exchange == BYBIT:
                starts_snap = bool(cl2 and cl2.get("type") == "snapshot")
                seq_delta = (
                    int(cl2["seq"]) - int(pl2["seq"])
                    if (pl2 and cl2 and pl2.get("seq") is not None and cl2.get("seq") is not None)
                    else None
                )
                u_delta = (
                    int(cl2["u"]) - int(pl2["u"])
                    if (pl2 and cl2 and pl2.get("u") is not None and cl2.get("u") is not None)
                    else None
                )
                seed_ok = bool(
                    boot_match
                    and rx_gap == 0
                    and spec_eq
                    and same_ce
                    and not disq
                    and (u_delta is not None and u_delta >= 0)
                    and (seq_delta is not None and seq_delta >= 1)
                )
                entry.update({
                    "starts_with_natural_snapshot": starts_snap,
                    "seq_delta": seq_delta,
                    "u_delta": u_delta,
                    "cross_day_seed_needed": not starts_snap,
                    "cross_day_seed_continuity_verified": (True if starts_snap else seed_ok),
                })
            elif exchange == BINANCE:
                pu_eq_prev_u = bool(
                    pl2 and cl2 and cl2.get("pu") is not None and pl2.get("u") is not None
                    and int(cl2["pu"]) == int(pl2["u"])
                )
                pbbo = prev_st["bbo_state"].get(sym)
                cbbo = curr_st["bbo_state"].get(sym)
                entry.update({
                    "rest_snapshot_before_first_depth": bool(curr_st["snapshot_before_first_l2"].get(sym)),
                    "depth_pu_equals_prev_u": pu_eq_prev_u,
                    "prev_last_bbo": pbbo,
                    "curr_first_bbo": cbbo,
                    "bbo_u_delta": (
                        int(cbbo["u"]) - int(pbbo["u"])
                        if (pbbo and cbbo and pbbo.get("u") is not None and cbbo.get("u") is not None)
                        else None
                    ),
                })
            per_symbol[sym] = entry

        report = {
            "schema": "tokyo_l2_cross_day_handoff_audit_v1",
            "exchange": exchange,
            "prev_date_utc": prev_date,
            "target_date_utc": target_date,
            "prev_window_id": prev_c["window_id"],
            "curr_window_id": curr_c["window_id"],
            "prev_file_name": Path(prev_c["source_data"]).name,
            "curr_file_name": Path(curr_c["source_data"]).name,
            "prev_boot_id": prev_st["boot_id"],
            "curr_boot_id": curr_st["boot_id"],
            "boot_id_match": boot_match,
            "prev_last_rx_seq": prev_st["last_rx_seq"],
            "curr_first_rx_seq": curr_st["first_rx_seq"],
            "rx_seq_gap": rx_gap,
            "boundary_meta_prev_last_60s": prev_st["boundary_meta_events"],
            "boundary_meta_curr_first_60s": curr_st["boundary_meta_events"],
            "per_symbol": per_symbol,
            "elapsed_s": round(time.time() - t0, 2),
        }
        out_path = out_dir / f"cross_day_handoff_{exchange}_{prev_date}_to_{target_date}.json"
        out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(
            f"CROSS_DAY_HANDOFF_DONE {exchange} {prev_date}->{target_date} "
            f"boot_match={boot_match} rx_gap={rx_gap} elapsed_s={report['elapsed_s']}",
            flush=True,
        )
        return report
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
        gc.collect()


def _inventory_post_dates(
    *,
    after_date: str,
    collector_cfg: dict[str, Any],
    out_dir: Path,
) -> dict[str, Any]:
    """Manifest/file-listing-only inventory of dates strictly after `after_date`.

    NEVER downloads or decompresses any `.tsv.zst` file after `after_date` and NEVER computes signals.
    """
    _ensure_sys_path()
    import hourly_incremental_qa as archive

    t0 = time.time()
    next_dt = (datetime.strptime(after_date, "%Y-%m-%d").replace(tzinfo=timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")

    # 1. Verified archive manifest index entries strictly after `after_date` (all run_ids)
    idx_entries: list[dict[str, Any]] = []
    idx_mode = "unknown"
    idx_warnings: list[str] = []
    try:
        cands, idx_mode, idx_warnings, _, _ = archive._discover_verified_candidates(
            REMOTE, collector_cfg, since_date=next_dt, since_start_s=None,
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        idx_entries = [c for c in cands if str(c.get("date_utc") or "") > after_date]
    except Exception as exc:
        idx_warnings.append(f"discover_verified_candidates_error:{type(exc).__name__}:{exc}")

    # 2. Raw Drive file listing (`rclone lsf qa:raw -R --files-only --format sp`) — ZERO file downloads
    raw_lines: list[str] = []
    raw_list_err = ""
    try:
        raw_out = archive._run("rclone", "lsf", f"{REMOTE.rstrip('/')}/raw", "-R", "--files-only", "--format", "sp")
        raw_lines = [ln.strip() for ln in raw_out.splitlines() if ln.strip()]
    except Exception as exc:
        raw_list_err = f"{type(exc).__name__}:{exc}"

    # 3. Meta file listing (`meta/chrony/*` & `meta/specs/*`)
    meta_files = sorted(archive._list_meta_files(REMOTE))
    chrony_dates = sorted({
        f"{m.group(1)[:4]}-{m.group(1)[4:6]}-{m.group(1)[6:8]}"
        for p in meta_files
        for m in [re.search(r"chrony/chrony_(\d{8})\.csv$", p)]
        if m and f"{m.group(1)[:4]}-{m.group(1)[4:6]}-{m.group(1)[6:8]}" > after_date
    })
    spec_count_by_date: dict[str, int] = {}
    for p in meta_files:
        m = re.search(r"specs/.*_(\d{8})T\d{6}Z", p)
        if m:
            ds = f"{m.group(1)[:4]}-{m.group(1)[4:6]}-{m.group(1)[6:8]}"
            if ds > after_date:
                spec_count_by_date[ds] = spec_count_by_date.get(ds, 0) + 1

    # Aggregate raw Drive file listing per (date_utc, exchange)
    by_de: dict[tuple[str, str], dict[str, Any]] = {}
    all_raw_dates: set[str] = set()
    unparsed_post_files: list[str] = []

    def _slot(d: str, ex: str) -> dict[str, Any]:
        key = (d, ex)
        if key not in by_de:
            by_de[key] = {
                "date_utc": d,
                "exchange": ex,
                "tsv_zst_windows": set(),
                "manifest_windows": set(),
                "tsv_zst_count": 0,
                "manifest_count": 0,
                "compressed_bytes": 0,
                "run_prefixes": set(),
                "verified_index_windows": set(),
                "verified_index_count": 0,
                "verified_index_run_ids": set(),
            }
        return by_de[key]

    for ln in raw_lines:
        if ";" not in ln:
            continue
        sz_s, rel = ln.split(";", 1)
        rel = rel.lstrip("/")
        parts = rel.split("/")
        if len(parts) < 3:
            continue
        ex_dir, date_dir, fname = parts[0], parts[1], parts[-1]
        if not re.match(r"^\d{4}-\d{2}-\d{2}$", date_dir):
            continue
        all_raw_dates.add(date_dir)
        if date_dir <= after_date:
            continue
        m = RAW_PARTITION_NAME_RE.match(fname)
        if not m:
            if len(unparsed_post_files) < 50:
                unparsed_post_files.append(rel)
            continue
        slot = _slot(date_dir, m.group("ex"))
        hhmm = m.group("hhmm")
        ext = m.group("ext")
        rest = m.group("rest")
        run_pref = rest.rsplit("_", 1)[0] if "_" in rest else rest
        slot["run_prefixes"].add(run_pref)
        if ext == "tsv.zst":
            slot["tsv_zst_count"] += 1
            slot["tsv_zst_windows"].add(hhmm)
            try:
                slot["compressed_bytes"] += int(sz_s)
            except ValueError:
                pass
        else:
            slot["manifest_count"] += 1
            slot["manifest_windows"].add(hhmm)

    for c in idx_entries:
        d = str(c.get("date_utc") or "")
        ex = str(c.get("exchange") or "")
        if d <= after_date or not ex:
            continue
        slot = _slot(d, ex)
        slot["verified_index_count"] += 1
        wid = str(c.get("window_id") or "")
        wm = re.search(r"T(\d{2}):(\d{2})Z$", wid)
        if wm:
            slot["verified_index_windows"].add(wm.group(1) + wm.group(2))
        if c.get("run_id"):
            slot["verified_index_run_ids"].add(str(c["run_id"]))

    std_set = set(STANDARD_96_HHMM)
    rows: list[dict[str, Any]] = []
    by_date_complete: dict[str, dict[str, bool]] = {}
    for (d, ex) in sorted(by_de.keys()):
        s = by_de[(d, ex)]
        paired = s["tsv_zst_windows"] & s["manifest_windows"]
        missing_raw = sorted(std_set - paired)
        raw_comp_96 = len(missing_raw) == 0
        idx_comp_96 = len(std_set - s["verified_index_windows"]) == 0
        rows.append({
            "date_utc": d,
            "exchange": ex,
            "raw_tsv_zst_count": s["tsv_zst_count"],
            "raw_manifest_count": s["manifest_count"],
            "raw_paired_distinct_windows": len(paired),
            "raw_complete_96_windows": raw_comp_96,
            "raw_missing_windows_count": len(missing_raw),
            "raw_missing_windows": missing_raw[:24],
            "raw_compressed_gib": round(s["compressed_bytes"] / (2 ** 30), 3),
            "raw_run_prefixes": sorted(s["run_prefixes"]),
            "verified_index_count": s["verified_index_count"],
            "verified_index_distinct_windows": len(s["verified_index_windows"]),
            "verified_index_complete_96": idx_comp_96,
            "verified_index_run_ids": sorted(s["verified_index_run_ids"]),
            "chrony_present": d in chrony_dates,
            "spec_files_count": spec_count_by_date.get(d, 0),
        })
        by_date_complete.setdefault(d, {})[ex] = raw_comp_96

    post_dates_sorted = sorted(by_date_complete.keys())
    complete_by_ex: dict[str, list[str]] = {}
    for ex in ("binance_futures", "bybit_linear", "gate_futures", "bitget_v3"):
        complete_by_ex[ex] = [d for d in post_dates_sorted if by_date_complete[d].get(ex, False)]
    complete_bn_by = [
        d for d in post_dates_sorted
        if by_date_complete[d].get("binance_futures", False) and by_date_complete[d].get("bybit_linear", False)
    ]
    complete_all4 = [
        d for d in post_dates_sorted
        if all(by_date_complete[d].get(ex, False) for ex in ("binance_futures", "bybit_linear", "gate_futures", "bitget_v3"))
    ]

    report = {
        "schema": "tokyo_l2_post_holdout_inventory_v1",
        "after_date_utc": after_date,
        "manifest_listing_only": True,
        "raw_files_downloaded": 0,
        "signal_analysis_executed": False,
        "verified_index_mode": idx_mode,
        "verified_index_warnings": idx_warnings,
        "raw_list_error": raw_list_err,
        "all_dates_observed_on_remote": sorted(all_raw_dates),
        "post_dates_observed": post_dates_sorted,
        "chrony_dates_after": chrony_dates,
        "complete_96w_days_by_exchange": complete_by_ex,
        "complete_96w_days_binance_and_bybit": complete_bn_by,
        "complete_96w_days_all_4_exchanges": complete_all4,
        "unparsed_post_files_sample": unparsed_post_files,
        "per_date_exchange": rows,
        "elapsed_s": round(time.time() - t0, 2),
    }
    out_path = out_dir / f"post_holdout_inventory_after_{after_date}.json"
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(
        f"POST_INVENTORY_DONE after={after_date} post_dates={len(post_dates_sorted)} "
        f"complete_bn_by={complete_bn_by} elapsed_s={report['elapsed_s']}",
        flush=True,
    )
    return report


def main(argv: list[str] | None = None) -> int:
    _ensure_sys_path()
    import unified_backtest as ub

    all_exchanges = ("binance_futures", "gate_futures", "bybit_linear", "bitget_v3")
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dates", nargs="+", required=True, help="UTC dates in 2026-11-23..2026-11-29 (or 2026-11-30 with explicit opt-in)")
    ap.add_argument("--exchanges", nargs="+", default=list(all_exchanges))
    ap.add_argument("--run-id", default="trial15_20261122T0745Z")
    ap.add_argument("--exchange-workers", type=int, default=2,
                    help="Concurrent (exchange, date) worker processes")
    ap.add_argument("--batch-windows", type=int, default=8)
    ap.add_argument("--download-workers", type=int, default=4)
    ap.add_argument("--collector-config", type=Path, default=DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--out-dir", type=Path, default=WORK)
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    ap.add_argument(
        "--allow-holdout-audit-20261130",
        action="store_true",
        help="Explicitly authorize read-only raw data audit of 2026-11-30 holdout (2026-12-01+ remains blocked).",
    )
    ap.add_argument(
        "--check-cross-day-handoff-from",
        default="",
        help="Optional adjacent previous date (e.g. 2026-11-29) for read-only midnight orderbook handoff audit.",
    )
    ap.add_argument(
        "--inventory-dates-after",
        default="",
        help="Optional date (e.g. 2026-11-30) for manifest/file-listing-only inventory of subsequent dates (zero downloads).",
    )
    args = ap.parse_args(argv)

    allowed_dates = set(ALLOWED_AUDIT_DATES)
    if args.allow_holdout_audit_20261130:
        allowed_dates.add(AUTHORIZED_HOLDOUT_AUDIT_DATE)

    for d in args.dates:
        if d not in allowed_dates:
            raise ValueError(
                f"Date {d!r} is outside allowed audit window {sorted(allowed_dates)}; "
                "dates >= 2026-12-01 (and 2026-11-30 unless --allow-holdout-audit-20261130 is set) are strictly forbidden."
            )
    for ex in args.exchanges:
        if ex not in all_exchanges:
            raise ValueError(f"Unsupported exchange {ex!r}; allowed: {all_exchanges}")

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    summary_path = out_dir / "raw_audit_summary.json"

    summary: dict[str, Any] = {
        "task": "tokyo_l2_independent_raw_audit",
        "backtest_executed": False,
        "cache_conversion_executed": False,
        "allow_holdout_audit_20261130": bool(args.allow_holdout_audit_20261130),
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(args.dates),
        "exchanges": list(args.exchanges),
        "run_id": args.run_id,
        "setup": {},
        "items": [],
        "failed_items": [],
        "cross_day_handoffs": [],
        "post_holdout_inventory_file": "",
    }

    def save_summary() -> None:
        summary_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    try:
        if not args.skip_kaggle_setup:
            summary["setup"] = setup_audit_env()
        save_summary()

        # Order heaviest exchange (binance_futures) first across all dates for optimal multi-core load balance
        ex_order = {"binance_futures": 0, "bitget_v3": 1, "bybit_linear": 2, "gate_futures": 3}
        ordered_exchanges = sorted(args.exchanges, key=lambda x: ex_order.get(x, 9))
        tasks = [
            {
                "date_utc": d,
                "exchange": ex,
                "out_dir": str(out_dir),
                "collector_config": str(args.collector_config),
                "run_id": args.run_id,
                "batch_windows": args.batch_windows,
                "download_workers": args.download_workers,
            }
            for ex in ordered_exchanges
            for d in args.dates
        ]

        workers = max(1, min(int(args.exchange_workers), len(tasks)))
        if workers == 1:
            for t in tasks:
                try:
                    res = _audit_one_exchange_day(t)
                    summary["items"].append(res)
                except Exception as exc:
                    err = {
                        "exchange": t["exchange"],
                        "date_utc": t["date_utc"],
                        "status": "failed",
                        "error": f"{type(exc).__name__}: {exc}"[:1500],
                        "trace": traceback.format_exc()[-2500:],
                    }
                    summary["failed_items"].append(err)
                save_summary()
        else:
            with ProcessPoolExecutor(max_workers=workers) as pool:
                fut_map = {pool.submit(_audit_one_exchange_day, t): t for t in tasks}
                for fut in as_completed(fut_map):
                    t = fut_map[fut]
                    try:
                        res = fut.result()
                        summary["items"].append(res)
                    except Exception as exc:
                        err = {
                            "exchange": t["exchange"],
                            "date_utc": t["date_utc"],
                            "status": "failed",
                            "error": f"{type(exc).__name__}: {exc}"[:1500],
                            "trace": traceback.format_exc()[-2500:],
                        }
                        summary["failed_items"].append(err)
                    save_summary()

        # Optional cross-day midnight orderbook handoff inspection
        collector_cfg = json.loads(Path(args.collector_config).read_text(encoding="utf-8"))
        if args.check_cross_day_handoff_from:
            prev_d = str(args.check_cross_day_handoff_from).strip()
            for target_d in args.dates:
                for ex in ordered_exchanges:
                    try:
                        hrep = _inspect_cross_day_handoff(
                            exchange=ex,
                            prev_date=prev_d,
                            target_date=target_d,
                            collector_cfg=collector_cfg,
                            run_id=args.run_id,
                            out_dir=out_dir,
                        )
                        summary["cross_day_handoffs"].append({
                            "exchange": ex,
                            "prev_date_utc": prev_d,
                            "target_date_utc": target_d,
                            "status": "ok",
                            "file": f"cross_day_handoff_{ex}_{prev_d}_to_{target_d}.json",
                            "boot_id_match": hrep["boot_id_match"],
                            "rx_seq_gap": hrep["rx_seq_gap"],
                        })
                    except Exception as exc:
                        summary["failed_items"].append({
                            "exchange": ex,
                            "date_utc": f"{prev_d}->{target_d}",
                            "status": "failed_handoff",
                            "error": f"{type(exc).__name__}: {exc}"[:1500],
                            "trace": traceback.format_exc()[-2500:],
                        })
                    save_summary()

        # Optional manifest/file-listing-only inventory of dates strictly after `--inventory-dates-after`
        if args.inventory_dates_after:
            after_d = str(args.inventory_dates_after).strip()
            try:
                _inventory_post_dates(
                    after_date=after_d,
                    collector_cfg=collector_cfg,
                    out_dir=out_dir,
                )
                summary["post_holdout_inventory_file"] = f"post_holdout_inventory_after_{after_d}.json"
            except Exception as exc:
                summary["failed_items"].append({
                    "exchange": "ALL",
                    "date_utc": f">{after_d}",
                    "status": "failed_inventory",
                    "error": f"{type(exc).__name__}: {exc}"[:1500],
                    "trace": traceback.format_exc()[-2500:],
                })
            save_summary()

        summary["items"].sort(key=lambda x: (x["date_utc"], x["exchange"]))
        all_ok = len(summary["failed_items"]) == 0 and len(summary["items"]) == len(tasks)
        summary["status"] = "complete" if all_ok else "failed"
        summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        summary["totals"] = {
            "exchange_days_completed": len(summary["items"]),
            "exchange_days_expected": len(tasks),
            "partitions_scanned": sum(int(x["partitions_scanned"]) for x in summary["items"]),
            "compressed_gib": round(sum(float(x["compressed_gib"]) for x in summary["items"]), 3),
            "total_lines": sum(int(x["total_lines"]) for x in summary["items"]),
            "disk_free_gib": {
                p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
                for p in ("/kaggle/working", "/tmp") if Path(p).exists()
            },
        }
        save_summary()
        print("RAW_AUDIT_DONE", json.dumps(summary["totals"], ensure_ascii=False), flush=True)
        return 0 if all_ok else 2
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(AUDIT_SCRATCH, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
