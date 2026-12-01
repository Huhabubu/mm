#!/usr/bin/env python3
"""Phase 2 Small-Scale Parity, Correctness, Recovery, and Performance Acceptance Harness.

Generates realistic multi-partition `.tsv.zst` benchmark suites modeled directly on
the 4 Tokyo L2 exchange wire formats and known normal + anomaly regimes (Binance QA-001
missing-anchor + aggTrade gap, Bybit silent dropped delete / ghost level, Gate delayed
futures.trades + trade_id gap, Bitget books50 + isRPI inside-BBO trades).

Executes each architecture mode in a clean isolated subprocess so wall-clock time,
parsing throughput (lines/sec), download/compute overlap efficiency, and peak RSS
(`ru_maxrss`) are measured accurately without cross-contamination.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any

import zstandard as zstd

from audit import AUDIT_SCHEMA_VERSION
from audit.checks import ALL_CHECKS, DEFAULT_INCREMENTAL_CHECKS
from audit.prefetch import LocalPartitionSource
from audit.runner import run_exchange_day_audit
from scripts import tokyo_l2_raw_audit as old_ra


def _write_zst_lines(
    path: Path,
    lines: list[bytes],
    *,
    boot_id: str,
    first_seq: int,
    last_seq: int,
    data_n: int,
    meta_n: int,
    p_start_ns: int,
    p_end_ns: int,
) -> dict[str, Any]:
    blob = b"".join(lines)
    compressed = zstd.ZstdCompressor(level=3).compress(blob)
    path.write_bytes(compressed)
    return {
        "boot_id": boot_id,
        "sha256": hashlib.sha256(compressed).hexdigest(),
        "bytes": len(compressed),
        "data_records": data_n,
        "meta_records": meta_n,
        "first_rx_seq": first_seq,
        "last_rx_seq": last_seq,
        "planned_start_wall_ns": p_start_ns,
        "planned_end_wall_ns": p_end_ns,
    }


def generate_benchmark_partitions(
    root: Path,
    exchange: str,
    date_utc: str,
    *,
    n_partitions: int = 4,
    events_per_partition: int = 25_000,
) -> list[dict[str, Any]]:
    """Create realistic normal + anomaly `.tsv.zst` partitions for one exchange."""
    root.mkdir(parents=True, exist_ok=True)
    day_s, _ = old_ra.day_bounds_ns(date_utc)
    base_px = {"BTC": 90000.0, "ETH": 3000.0, "SOL": 150.0, "XRP": 1.0, "DOGE": 0.1, "SUI": 2.0}
    tick_map = {"BTC": 0.1, "ETH": 0.01, "SOL": 0.01, "XRP": 0.0001, "DOGE": 0.00001, "SUI": 0.0001}
    syms = old_ra.ALL_SYMBOLS

    seq = 1
    u_by_sym = {s: 1000 for s in syms}
    tid_by_sym = {s: 50_000 for s in syms}
    specs_out: list[dict[str, Any]] = []

    for pidx in range(n_partitions):
        ws = day_s + pidx * 900 * old_ra.NS
        we = ws + 900 * old_ra.NS
        wid = f"{date_utc}T{(pidx * 15) // 60:02d}{(pidx * 15) % 60:02d}Z"
        lines: list[bytes] = []
        first_seq = seq
        data_n = 0
        meta_n = 0
        step_ns = max(10_000, (880 * old_ra.NS) // max(1, events_per_partition))

        def _append(wall: int, conn: str, epoch: int, kind: str, payload: dict[str, Any]) -> None:
            nonlocal seq, data_n, meta_n
            if kind == "META":
                meta_n += 1
            else:
                data_n += 1
            raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
            lines.append(f"{wall}\t{wall - day_s}\t{conn}\t{epoch}\t{seq}\t{kind}\t".encode("ascii") + raw + b"\n")
            seq += 1

        # Partition 0: initialize depth snapshots for all 6 symbols
        if pidx == 0:
            for si, s in enumerate(syms):
                w = ws + (50 + si * 5) * old_ra.MS
                ems = (w // old_ra.MS) - 2
                tk = tick_map[s]
                bp = base_px[s]
                bids = [[f"{bp - k * tk:.6f}", f"{10 + k}"] for k in range(10)]
                asks = [[f"{bp + (k + 1) * tk:.6f}", f"{10 + k}"] for k in range(10)]
                if exchange == old_ra.BINANCE:
                    _append(w, "A", 1, "META", {
                        "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                        "symbol": f"{s}USDT",
                        "snapshot": {"lastUpdateId": u_by_sym[s], "E": ems, "T": ems - 1, "bids": bids, "asks": asks},
                    })
                elif exchange == old_ra.GATE:
                    _append(w, "A", 1, "DATA", {
                        "time_ms": ems, "channel": "futures.obu", "event": "update",
                        "result": {"s": f"ob.{s}_USDT.50", "t": ems - 1, "full": True, "u": u_by_sym[s], "b": bids, "a": asks},
                    })
                elif exchange == old_ra.BYBIT:
                    _append(w, "A", 1, "DATA", {
                        "topic": f"orderbook.50.{s}USDT", "type": "snapshot", "ts": ems, "cts": ems - 1,
                        "data": {"s": f"{s}USDT", "u": u_by_sym[s], "b": bids, "a": asks},
                    })
                elif exchange == old_ra.BITGET:
                    _append(w, "A", 1, "DATA", {
                        "action": "snapshot", "ts": ems, "arg": {"topic": "books50", "symbol": f"{s}USDT"},
                        "data": [{"ts": ems - 1, "seq": u_by_sym[s], "b": bids, "a": asks}],
                    })

        # Inject representative anomaly in partition 2 (pidx == 2)
        ghost_active = (exchange == old_ra.BYBIT and pidx == 2)

        for i in range(events_per_partition):
            w = ws + 200 * old_ra.MS + i * step_ns
            ems = (w // old_ra.MS) - 2
            s = syms[i % 6]
            tk = tick_map[s]
            # Smooth 1-tick triangle wave (-2..+2 ticks) so normal L2 updates cleanly track BBO
            phase = (i // 120) % 8
            drift_ticks = (phase if phase <= 4 else 8 - phase) - 2
            drift = drift_ticks * tk
            bb = base_px[s] + drift
            ba = bb + tk
            mod = i % 10

            # Planned rotation switch near start of partition 1
            if pidx == 1 and i == 10:
                _append(w - 5000, "A", 1, "META", {
                    "event": "SWITCH", "endpoint": "binance_public" if exchange == old_ra.BINANCE else "public",
                    "from": "A", "to": "A", "planned": True, "reason": "planned_rotation",
                })

            if mod < 6:
                # BBO event (60% of stream)
                bb_bbo = bb - 3 * tk if (ghost_active and s == "SOL" and 100 <= i <= 400) else bb
                ba_bbo = bb_bbo + tk
                if exchange == old_ra.BINANCE:
                    _append(w, "A", 1, "DATA", {
                        "stream": f"{s.lower()}usdt@bookTicker",
                        "data": {"e": "bookTicker", "s": f"{s}USDT", "u": u_by_sym[s], "E": ems,
                                 "b": f"{bb_bbo:.6f}", "B": "10", "a": f"{ba_bbo:.6f}", "A": "10"},
                    })
                elif exchange == old_ra.GATE:
                    _append(w, "A", 1, "DATA", {
                        "time_ms": ems, "channel": "futures.book_ticker", "event": "update",
                        "result": {"s": f"{s}_USDT", "t": ems - 1, "b": f"{bb_bbo:.6f}", "B": "10", "a": f"{ba_bbo:.6f}", "A": "10"},
                    })
                elif exchange == old_ra.BYBIT:
                    _append(w, "A", 1, "DATA", {
                        "topic": f"orderbook.1.{s}USDT", "type": "snapshot", "ts": ems, "cts": ems - 1,
                        "data": {"s": f"{s}USDT", "u": u_by_sym[s], "b": [[f"{bb_bbo:.6f}", "10"]], "a": [[f"{ba_bbo:.6f}", "10"]]},
                    })
                elif exchange == old_ra.BITGET:
                    _append(w, "A", 1, "DATA", {
                        "action": "snapshot", "ts": ems, "arg": {"topic": "books1", "symbol": f"{s}USDT"},
                        "data": [{"ts": ems - 1, "b": [[f"{bb_bbo:.6f}", "10"]], "a": [[f"{ba_bbo:.6f}", "10"]]}],
                    })
            elif mod < 9:
                # L2 delta event (30% of stream)
                prev_u = u_by_sym[s]
                next_u = prev_u + 1
                u_by_sym[s] = next_u
                # Cleanly maintain top levels without leaving stale levels inside/above spread
                b_upd = [[f"{bb:.6f}", f"{12 + (i % 5)}"], [f"{bb + tk:.6f}", "0"], [f"{bb + 2 * tk:.6f}", "0"]]
                a_upd = [[f"{ba:.6f}", f"{12 + (i % 5)}"], [f"{bb:.6f}", "0"], [f"{bb - tk:.6f}", "0"]]
                if ghost_active and s == "SOL" and 100 <= i <= 400:
                    # Simulate Bybit silent dropped delete: monotonic u jump leaves stale higher bid in L2
                    u_by_sym[s] += 2
                    next_u = u_by_sym[s]
                    b_upd = [[f"{base_px[s] + 2 * tk:.6f}", "15"]]
                    a_upd = [[f"{base_px[s] + 4 * tk:.6f}", "15"]]
                if exchange == old_ra.BINANCE:
                    first_u = prev_u if prev_u == 1000 else next_u
                    _append(w, "A", 1, "DATA", {
                        "stream": f"{s.lower()}usdt@depth@100ms",
                        "data": {"e": "depthUpdate", "s": f"{s}USDT", "U": first_u, "u": next_u, "pu": prev_u,
                                 "E": ems, "T": ems - 1, "b": b_upd, "a": a_upd},
                    })
                elif exchange == old_ra.GATE:
                    _append(w, "A", 1, "DATA", {
                        "time_ms": ems, "channel": "futures.obu", "event": "update",
                        "result": {"s": f"ob.{s}_USDT.50", "t": ems - 1, "full": False, "U": prev_u + 1, "u": next_u,
                                   "b": b_upd, "a": a_upd},
                    })
                elif exchange == old_ra.BYBIT:
                    _append(w, "A", 1, "DATA", {
                        "topic": f"orderbook.50.{s}USDT", "type": "delta", "ts": ems, "cts": ems - 1,
                        "data": {"s": f"{s}USDT", "u": next_u, "b": b_upd, "a": a_upd},
                    })
                elif exchange == old_ra.BITGET:
                    _append(w, "A", 1, "DATA", {
                        "action": "update", "ts": ems, "arg": {"topic": "books50", "symbol": f"{s}USDT"},
                        "data": [{"ts": ems - 1, "pseq": prev_u, "seq": next_u, "b": b_upd, "a": a_upd}],
                    })
            else:
                # Trade event (10% of stream)
                tid_by_sym[s] += 1
                if exchange == old_ra.GATE and pidx == 2 and s == "ETH" and i == 1009:
                    tid_by_sym[s] += 25  # Inject Gate trade_id gap
                tid = tid_by_sym[s]
                tpx = ba if (i % 2 == 0) else bb
                if exchange == old_ra.BINANCE:
                    _append(w, "A", 1, "DATA", {
                        "stream": f"{s.lower()}usdt@aggTrade",
                        "data": {"e": "aggTrade", "s": f"{s}USDT", "a": tid, "p": f"{tpx:.6f}", "q": "0.5",
                                 "m": (i % 2 == 1), "E": ems, "T": ems - 1},
                    })
                elif exchange == old_ra.GATE:
                    exch_lag = 12_000 if (pidx == 2 and s == "ETH" and 1000 <= i <= 1150) else 1
                    _append(w, "A", 1, "DATA", {
                        "time_ms": ems, "channel": "futures.trades", "event": "update",
                        "result": [{"contract": f"{s}_USDT", "id": tid, "price": f"{tpx:.6f}",
                                    "size": 5 if (i % 2 == 0) else -5, "create_time_ms": ems - exch_lag}],
                    })
                elif exchange == old_ra.BYBIT:
                    _append(w, "A", 1, "DATA", {
                        "topic": f"publicTrade.{s}USDT", "ts": ems,
                        "data": [{"s": f"{s}USDT", "i": f"uuid-{tid}", "p": f"{tpx:.6f}", "v": "0.5",
                                  "S": "Buy" if (i % 2 == 0) else "Sell", "T": ems - 1, "BT": False, "RPI": False}],
                    })
                elif exchange == old_ra.BITGET:
                    is_rpi = (s in ("SOL", "SUI") and (i % 10 == 9))
                    px_bg = (0.5 * (bb + ba)) if is_rpi else tpx
                    _append(w, "A", 1, "DATA", {
                        "action": "update", "ts": ems, "arg": {"topic": "publicTrade", "symbol": f"{s}USDT"},
                        "data": [{"i": str(tid), "T": ems - 1, "p": f"{px_bg:.6f}", "v": "2.0",
                                  "S": "buy" if (i % 2 == 0) else "sell", "isRPI": "yes" if is_rpi else "no"}],
                    })

        dpath = root / f"{exchange}_{pidx:02d}.tsv.zst"
        mpath = root / f"{exchange}_{pidx:02d}.manifest.json"
        mf = _write_zst_lines(
            dpath, lines, boot_id="bench_boot", first_seq=first_seq, last_seq=seq - 1,
            data_n=data_n, meta_n=meta_n, p_start_ns=ws, p_end_ns=we,
        )
        mpath.write_text(json.dumps(mf), encoding="utf-8")
        specs_out.append({"window_id": wid, "data_path": str(dpath), "manifest_path": str(mpath), "bytes": mf["bytes"]})
    return specs_out


def _worker_run_mode(args: argparse.Namespace) -> int:
    """Isolated subprocess worker for accurate peak RSS (`ru_maxrss`) and wall timing."""
    part_specs = json.loads(Path(args.parts_json).read_text(encoding="utf-8"))
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    contract_specs = {
        "BTC": {"price_tick": 0.1}, "ETH": {"price_tick": 0.01}, "SOL": {"price_tick": 0.01},
        "XRP": {"price_tick": 0.0001}, "DOGE": {"price_tick": 0.00001}, "SUI": {"price_tick": 0.0001},
    }
    mults = {"BTC": 0.0001, "ETH": 0.01, "SOL": 1.0, "XRP": 10.0, "DOGE": 10.0, "SUI": 1.0} if args.exchange == old_ra.GATE else None

    if args.mode == "old":
        t0 = time.perf_counter()
        dl_s = 0.0
        sc_s = 0.0
        aud = old_ra.ExchangeDayAuditor(args.exchange, args.date_utc, multipliers=mults, contract_specs=contract_specs)
        for sp in part_specs:
            if args.io_delay_s > 0.0:
                td0 = time.perf_counter()
                time.sleep(args.io_delay_s)
                dl_s += time.perf_counter() - td0
            ts0 = time.perf_counter()
            mf = json.loads(Path(sp["manifest_path"]).read_bytes())
            aud.scan_partition(Path(sp["data_path"]), mf, sp["window_id"])
            sc_s += time.perf_counter() - ts0
        rep = aud.finalize()
        tot_s = time.perf_counter() - t0
        rep["bench_timing"] = {
            "total_elapsed_s": round(tot_s, 4),
            "download_elapsed_s": round(dl_s, 4),
            "scan_elapsed_s": round(sc_s, 4),
            "scan_throughput_lines_per_s": round(rep["archive_integrity"]["total_lines"] / sc_s, 1),
            "end_to_end_lines_per_s": round(rep["archive_integrity"]["total_lines"] / tot_s, 1),
            "peak_rss_mb": old_ra.peak_rss_mb(),
        }
        (out_dir / "result.json").write_text(json.dumps(rep), encoding="utf-8")
        return 0

    items = [(sp["window_id"], Path(sp["data_path"]), Path(sp["manifest_path"])) for sp in part_specs]
    checks = ALL_CHECKS if args.mode == "new_all" else DEFAULT_INCREMENTAL_CHECKS
    rep = run_exchange_day_audit(
        exchange=args.exchange,
        date_utc=args.date_utc,
        source=LocalPartitionSource(items, simulated_io_delay_s=args.io_delay_s),
        out_dir=out_dir,
        enabled_checks=checks,
        multipliers=mults,
        contract_specs=contract_specs,
        prefetch_size=args.prefetch_size,
        download_workers=args.download_workers,
        checkpoint_every=args.checkpoint_every,
        resume=args.resume,
        stop_after_partitions=args.stop_after,
    )
    (out_dir / "result.json").write_text(json.dumps(rep), encoding="utf-8")
    return 0


def run_phase2_suite(out_json: Path, *, events_per_partition: int = 25_000, n_partitions: int = 4) -> dict[str, Any]:
    """Run full Phase 2 local benchmark across all 4 exchanges in isolated subprocesses."""
    results: dict[str, Any] = {
        "schema": AUDIT_SCHEMA_VERSION,
        "kind": "phase2_local_synthetic_acceptance_benchmark",
        "disclaimer": (
            "Executed locally on high-fidelity synthetic multi-exchange .tsv.zst partitions "
            "(private Google Drive raw archives are not mounted in this VM). Real-archive Kaggle "
            "acceptance requires explicit user approval before dispatch."
        ),
        "config": {
            "n_partitions_per_exchange": n_partitions,
            "events_per_partition": events_per_partition,
            "json_backend": old_ra.JSON_BACKEND,
        },
        "exchanges": {},
    }

    with tempfile.TemporaryDirectory() as td:
        tdp = Path(td)
        for ex, dt in (
            (old_ra.BINANCE, "2026-11-26"),
            (old_ra.BYBIT, "2026-11-24"),
            (old_ra.GATE, "2026-11-23"),
            (old_ra.BITGET, "2026-11-25"),
        ):
            ex_dir = tdp / ex
            parts = generate_benchmark_partitions(
                ex_dir / "raw", ex, dt, n_partitions=n_partitions, events_per_partition=events_per_partition
            )
            parts_json = ex_dir / "parts.json"
            parts_json.write_text(json.dumps(parts), encoding="utf-8")

            def _invoke(mode: str, subname: str, *, io_delay: float = 0.0, prefetch: int = 1, dl_w: int = 1,
                        ckpt_every: int = 0, resume: bool = False, stop_after: int | None = None) -> dict[str, Any]:
                od = ex_dir / subname
                cmd = [
                    sys.executable, "-m", "audit.benchmark_phase2",
                    "--worker", "--mode", mode, "--exchange", ex, "--date-utc", dt,
                    "--parts-json", str(parts_json), "--out-dir", str(od),
                    "--io-delay-s", str(io_delay), "--prefetch-size", str(prefetch),
                    "--download-workers", str(dl_w), "--checkpoint-every", str(ckpt_every),
                ]
                if resume:
                    cmd.append("--resume")
                if stop_after is not None:
                    cmd.extend(["--stop-after", str(stop_after)])
                subprocess.run(cmd, check=True)
                return json.loads((od / "result.json").read_text(encoding="utf-8"))

            # 1. Pure CPU comparison (io_delay=0)
            old_cpu = _invoke("old", "old_cpu", io_delay=0.0)
            new_all_cpu = _invoke("new_all", "new_all_cpu", io_delay=0.0, prefetch=2, dl_w=1)
            new_inc_cpu = _invoke("new_inc", "new_inc_cpu", io_delay=0.0, prefetch=2, dl_w=1)

            # Verify exact numeric parity between old_cpu and new_all_cpu!
            bp = new_all_cpu["checks"]["base_parity"]
            parity_diffs: list[str] = []
            for k in ("total_lines", "total_compressed_bytes", "sha256_failures", "manifest_mismatches"):
                if old_cpu["archive_integrity"][k] != new_all_cpu["archive_integrity"][k]:
                    parity_diffs.append(f"archive.{k}")
            if old_cpu["connection_summary"] != bp["connection_summary"]:
                parity_diffs.append("connection_summary")
            for s in old_ra.ALL_SYMBOLS:
                for blk in ("bbo_quality", "l2_quality", "trade_quality", "volatility_1s", "strategy_coverage"):
                    if old_cpu["symbols"][s][blk] != bp["symbols"][s][blk]:
                        parity_diffs.append(f"{s}.{blk}")

            # 2. Download+Compute Pipeline Overlap Benchmark (simulated 0.35s Drive download per partition)
            old_io = _invoke("old", "old_io", io_delay=0.35)
            new_io = _invoke("new_inc", "new_io", io_delay=0.35, prefetch=4, dl_w=2)

            # 3. Crash & Resume Bit-Exact Verification
            _invoke("new_all", "crash_resume", io_delay=0.0, prefetch=2, dl_w=1, ckpt_every=2, stop_after=2)
            resumed = _invoke("new_all", "crash_resume", io_delay=0.0, prefetch=2, dl_w=1, ckpt_every=2, resume=True)
            resume_exact = (
                resumed["archive_integrity"] == new_all_cpu["archive_integrity"]
                and resumed["anomaly_summary"] == new_all_cpu["anomaly_summary"]
                and resumed["checks"] == new_all_cpu["checks"]
            )

            results["exchanges"][ex] = {
                "date_utc": dt,
                "partitions": len(parts),
                "total_lines": old_cpu["archive_integrity"]["total_lines"],
                "compressed_mb": round(old_cpu["archive_integrity"]["total_compressed_bytes"] / (1024 * 1024), 3),
                "parity_exact": len(parity_diffs) == 0,
                "parity_diffs": parity_diffs,
                "crash_resume_exact": resume_exact,
                "anomalies_detected": new_all_cpu["anomaly_summary"]["by_category"],
                "trade_gaps_detected": new_all_cpu["anomaly_summary"]["trade_gaps_total_events"],
                "cpu_only": {
                    "old_auditor": old_cpu["bench_timing"],
                    "new_all_checks": {**new_all_cpu["timing"], "peak_rss_mb": new_all_cpu["peak_rss_mb"]},
                    "new_incremental_only": {**new_inc_cpu["timing"], "peak_rss_mb": new_inc_cpu["peak_rss_mb"]},
                },
                "with_simulated_io_350ms_per_part": {
                    "old_sequential_s": old_io["bench_timing"]["total_elapsed_s"],
                    "new_prefetch_pipeline_s": new_io["timing"]["total_elapsed_s"],
                    "speedup_ratio": round(
                        old_io["bench_timing"]["total_elapsed_s"] / max(1e-6, new_io["timing"]["total_elapsed_s"]), 2
                    ),
                    "new_fetch_wait_s": new_io["timing"]["fetch_wait_s"],
                    "new_worker_fetch_s": new_io["timing"]["worker_fetch_s"],
                },
            }

    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(results, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return results


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--worker", action="store_true")
    ap.add_argument("--mode", choices=("old", "new_all", "new_inc"), default="new_inc")
    ap.add_argument("--exchange", default="binance_futures")
    ap.add_argument("--date-utc", default="2026-11-26")
    ap.add_argument("--parts-json", default="")
    ap.add_argument("--out-dir", default="")
    ap.add_argument("--io-delay-s", type=float, default=0.0)
    ap.add_argument("--prefetch-size", type=int, default=4)
    ap.add_argument("--download-workers", type=int, default=2)
    ap.add_argument("--checkpoint-every", type=int, default=0)
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--stop-after", type=int, default=None)
    ap.add_argument("--events-per-partition", type=int, default=25_000)
    ap.add_argument("--n-partitions", type=int, default=4)
    ap.add_argument("--out-json", type=Path, default=Path("audit/reports/phase2_local_benchmark.json"))
    args = ap.parse_args()

    if args.worker:
        return _worker_run_mode(args)
    res = run_phase2_suite(
        args.out_json,
        events_per_partition=args.events_per_partition,
        n_partitions=args.n_partitions,
    )
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
