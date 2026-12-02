#!/usr/bin/env python3
"""Section 6.1 focused verification tests for grouped v2 batch conversion and Bybit cross-day seeding.

Verifies using real `hftbacktest==2.4.4`, real `zstandard`, and frozen `collector/python`:
  1. Bit-for-bit parity between `MultiSymbolFollowerConverter` (single-pass) and single-symbol
     `StreamConverter`, plus zero cross-symbol pollution (exchange-level vs symbol-level META).
  2. Multi-symbol Binance BBO `finalize_per_symbol` parity and formal bounded-gap vs uncertified-clock gates.
  3. Bybit `2026-11-24 -> 2026-11-25` cross-day seed export, 5-point continuity verification
     (including non-contiguous Bybit `u` jump and non-economic metadata changes), injection,
     `validate_event_order`, and `cross_day_seed_sha256` binding into `cache_key`.
  4. Cross-day continuity rejection triggers (invalid seed, economic spec mismatch, boot/rx_seq break,
     disqualifying META, Bybit seq regression, tampered seed SHA) and automatic `12:00-24:00Z`
     `diagnostic` half-day fallback that cannot masquerade as `formal`.
  5. Hard holdout date guard (`>= 2026-11-30`) and Drive folder ID redaction in saved reports.
"""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from typing import Any

import numpy as np
import zstandard as zstd

REPO_ROOT = Path(__file__).resolve().parents[1]
COLLECTOR_SHA = "78f7a69ac070cdb1d823e93a871b0801c4a1e3b7"

for _p in (REPO_ROOT / "scripts", REPO_ROOT / "kaggle" / "tasks"):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))


def _ensure_frozen_collector_on_path() -> Path:
    """Extract frozen collector/python @ COLLECTOR_SHA into a temp dir once if not already importable."""
    try:
        import archive_sync  # noqa: F401
        import qa_convert  # noqa: F401
        return Path(archive_sync.__file__).resolve().parent
    except ImportError:
        pass
    dst = Path(tempfile.gettempdir()) / f"mm_frozen_collector_{COLLECTOR_SHA[:10]}"
    py_dir = dst / "collector" / "python"
    if not (py_dir / "qa_convert.py").is_file():
        dst.mkdir(parents=True, exist_ok=True)
        tar_bytes = subprocess.check_output(
            ["git", "-C", str(REPO_ROOT), "archive", "--format=tar", COLLECTOR_SHA, "--", "collector/python"],
        )
        import io
        import tarfile

        with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r:") as tf:
            tf.extractall(dst, filter="data")
    if str(py_dir) not in sys.path:
        sys.path.insert(0, str(py_dir))
    return py_dir


_ensure_frozen_collector_on_path()

import convert_and_cache as cc  # noqa: E402
from tokyo_l2_bt_cache import (  # noqa: E402
    compute_exchange_cache_key,
    verify_exchange_cache_dir,
    write_exchange_cache_manifest,
)
from tokyo_l2_bt_stream_convert import (  # noqa: E402
    MultiSymbolBinanceBBOExtractor,
    MultiSymbolFollowerConverter,
    StreamConverter,
    verify_cross_day_continuity_batch,
)

NS = 1_000_000_000


def _write_partition(
    raw_dir: Path,
    *,
    exchange: str,
    date_utc: str,
    window_id: str,
    planned_start_wall_ns: int,
    boot_id: str,
    lines: list[tuple[int, int, str, int, int, str, str]],
) -> tuple[Path, Path]:
    """Write a real zstd-compressed 7-column TSV partition and matching verified manifest.json."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    tag = window_id.replace(":", "")
    dpath = raw_dir / f"{exchange}_{tag}.tsv.zst"
    mpath = raw_dir / f"{exchange}_{tag}.manifest.json"
    body = "".join(
        f"{wall}\t{mono}\t{conn}\t{epoch}\t{rx}\t{kind}\t{payload}\n"
        for wall, mono, conn, epoch, rx, kind, payload in lines
    ).encode("utf-8")
    cctx = zstd.ZstdCompressor(level=1)
    comp = cctx.compress(body)
    dpath.write_bytes(comp)
    sha = hashlib.sha256(comp).hexdigest()
    manifest = {
        "exchange": exchange,
        "date_utc": date_utc,
        "hour_utc": window_id[11:13],
        "minute_utc": window_id[14:16],
        "partition_duration_seconds": 900,
        "window_id": window_id,
        "planned_start_wall_ns": planned_start_wall_ns,
        "planned_end_wall_ns": planned_start_wall_ns + 900 * NS,
        "start_wall_ns": lines[0][0] if lines else planned_start_wall_ns,
        "end_wall_ns": lines[-1][0] if lines else planned_start_wall_ns,
        "first_rx_seq": lines[0][4] if lines else 0,
        "last_rx_seq": lines[-1][4] if lines else 0,
        "boot_id": boot_id,
        "file_name": dpath.name,
        "bytes": len(comp),
        "sha256": sha,
        "lines": len(lines),
        "local_loss_lines": 0,
        "late_frames_accepted": 0,
        "late_frames_rejected": 0,
    }
    mpath.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return dpath, mpath


def _bybit_depth_json(sym: str, msg_type: str, u: int, bids: list[list[str]], asks: list[list[str]], ts_ms: int) -> str:
    return json.dumps({
        "topic": f"orderbook.50.{sym}",
        "type": msg_type,
        "ts": ts_ms,
        "cts": ts_ms,
        "data": {"s": sym, "b": bids, "a": asks, "u": u, "seq": u * 10},
    }, separators=(",", ":"))


def _bybit_l1_json(sym: str, bid: str, bq: str, ask: str, aq: str, u: int, ts_ms: int) -> str:
    return json.dumps({
        "topic": f"orderbook.1.{sym}",
        "type": "snapshot",
        "ts": ts_ms,
        "cts": ts_ms,
        "data": {"s": sym, "b": [[bid, bq]], "a": [[ask, aq]], "u": u, "seq": u * 10},
    }, separators=(",", ":"))


def _bybit_trade_json(sym: str, tid: str, side: str, px: str, qty: str, ts_ms: int) -> str:
    return json.dumps({
        "topic": f"publicTrade.{sym}",
        "type": "snapshot",
        "ts": ts_ms,
        "data": [{"T": ts_ms, "s": sym, "S": side, "v": qty, "p": px, "i": tid, "BT": False, "RPI": False}],
    }, separators=(",", ":"))


def _binance_bbo_json(sym: str, bid: str, bq: str, ask: str, aq: str, ts_ms: int) -> str:
    return json.dumps({
        "stream": f"{sym.lower()}@bookTicker",
        "data": {"e": "bookTicker", "u": ts_ms, "s": sym, "b": bid, "B": bq, "a": ask, "A": aq, "T": ts_ms, "E": ts_ms},
    }, separators=(",", ":"))


class TestBatchConvertV2(unittest.TestCase):
    def test_bybit_multi_symbol_exact_bitwise_parity_and_isolation(self) -> None:
        """MultiSymbolFollowerConverter matches single-symbol StreamConverter bit-for-bit with zero cross-symbol pollution."""
        with tempfile.TemporaryDirectory(prefix="test_bybit_multi_") as td:
            root = Path(td)
            date_utc = "2026-11-28"
            t0 = 1795824000 * NS  # 2026-11-28T00:00:00Z
            boot = "boot_20261128"
            p1_lines: list[tuple[int, int, str, int, int, str, str]] = []
            rx = 100
            mono = 1_000_000

            def add(dt_ms: int, conn: str, ep: int, kind: str, payload: str) -> None:
                nonlocal rx, mono
                rx += 1
                mono += 500_000
                p1_lines.append((t0 + dt_ms * 1_000_000, mono, conn, ep, rx, kind, payload))

            # Snapshots + L1 + Trades for BTC, ETH, SOL plus unrelated DOGE noise
            for sym, bpx, apx in [("BTCUSDT", "60000.0", "60000.1"), ("ETHUSDT", "3000.0", "3000.1"), ("SOLUSDT", "200.0", "200.1")]:
                ts_ms = (t0 + 400_000_000) // 1_000_000
                add(410, "primary", 1, "DATA", _bybit_depth_json(sym, "snapshot", 10, [[bpx, "5.0"]], [[apx, "4.0"]], ts_ms))
                add(420, "primary", 1, "DATA", _bybit_l1_json(sym, bpx, "5.0", apx, "4.0", 11, ts_ms + 10))
                add(430, "primary", 1, "DATA", _bybit_depth_json(sym, "delta", 12, [[bpx, "6.0"]], [], ts_ms + 20))
                add(440, "primary", 1, "DATA", _bybit_trade_json(sym, f"{sym}_t1", "Buy", apx, "0.5", ts_ms + 25))
            # Unrelated symbol line (should be prefiltered out cleanly)
            add(450, "primary", 1, "DATA", _bybit_trade_json("DOGEUSDT", "doge_1", "Sell", "0.25", "100", (t0 // 1_000_000) + 445))
            # Symbol-specific META for ETHUSDT ONLY (must NOT leak to BTC or SOL!)
            add(500, "primary", 1, "META", json.dumps({"event": "DEPTH_UNAVAILABLE", "symbol": "ETHUSDT", "reason": "sym_only_test", "planned": True, "boot_id": boot, "conn_id": "primary", "epoch": 1}))
            add(520, "primary", 1, "DATA", _bybit_depth_json("ETHUSDT", "snapshot", 20, [["3000.0", "7.0"]], [["3000.1", "6.0"]], (t0 // 1_000_000) + 515))
            add(540, "primary", 1, "DATA", _bybit_depth_json("ETHUSDT", "delta", 21, [["3000.0", "8.0"]], [], (t0 // 1_000_000) + 535))

            p1_d, p1_m = _write_partition(
                root / "raw", exchange="bybit_linear", date_utc=date_utc, window_id="2026-11-28T00:00Z",
                planned_start_wall_ns=t0, boot_id=boot, lines=p1_lines,
            )

            # Partition 2 with exchange-level ALL SWITCH + handover duplicate trade copy + recovery snapshots
            t1 = t0 + 900 * NS
            p2_lines: list[tuple[int, int, str, int, int, str, str]] = []

            def add2(dt_ms: int, conn: str, ep: int, kind: str, payload: str) -> None:
                nonlocal rx, mono
                rx += 1
                mono += 500_000
                p2_lines.append((t1 + dt_ms * 1_000_000, mono, conn, ep, rx, kind, payload))

            add2(100, "standby", 2, "META", json.dumps({"event": "SWITCH", "symbol": "ALL", "reason": "planned_rotation"}))
            for sym, bpx, apx in [("BTCUSDT", "60001.0", "60001.1"), ("ETHUSDT", "3001.0", "3001.1"), ("SOLUSDT", "201.0", "201.1")]:
                ts_ms = (t1 + 110_000_000) // 1_000_000
                add2(120, "standby", 2, "DATA", _bybit_depth_json(sym, "snapshot", 50, [[bpx, "5.0"]], [[apx, "4.0"]], ts_ms))
                add2(140, "standby", 2, "DATA", _bybit_depth_json(sym, "delta", 55, [], [[apx, "3.0"]], ts_ms + 15))
                add2(160, "standby", 2, "DATA", _bybit_trade_json(sym, f"{sym}_t2", "Sell", bpx, "0.2", ts_ms + 20))
                # Handover duplicate copy on new connection within 5s
                add2(180, "primary", 3, "DATA", _bybit_trade_json(sym, f"{sym}_t2", "Sell", bpx, "0.2", ts_ms + 20))
                add2(200, "standby", 2, "DATA", _bybit_l1_json(sym, bpx, "5.0", apx, "3.0", 56, ts_ms + 30))

            p2_d, p2_m = _write_partition(
                root / "raw", exchange="bybit_linear", date_utc=date_utc, window_id="2026-11-28T00:15Z",
                planned_start_wall_ns=t1, boot_id=boot, lines=p2_lines,
            )

            # 1) Multi-symbol single pass
            multi = MultiSymbolFollowerConverter(["BTC", "ETH", "SOL"], making_exchange="bybit_linear")
            multi.process_partition(p1_d, p1_m, root / "multi_parts")
            multi.process_partition(p2_d, p2_m, root / "multi_parts")
            self.assertEqual(multi.partitions_scanned, 2)

            # 2) Independent single-symbol reference runs
            for base, native in [("BTC", "BTCUSDT"), ("ETH", "ETHUSDT"), ("SOL", "SOLUSDT")]:
                ref = StreamConverter(native, making_exchange="bybit_linear", include_leader=False)
                ref.process_partition(p1_d, p1_m, root / f"ref_parts_{base}")
                ref.process_partition(p2_d, p2_m, root / f"ref_parts_{base}")

                m_out = root / f"multi_out_{base}"
                r_out = root / f"ref_out_{base}"
                m_rep = multi.converters[base].finalize(root / "multi_parts" / base, m_out, None, date_utc)
                r_rep = ref.finalize(root / f"ref_parts_{base}", r_out, None, date_utc)

                self.assertEqual(m_rep["status"], "ok")
                self.assertEqual(r_rep["status"], "ok")
                self.assertEqual(m_rep["switches"], r_rep["switches"])
                self.assertEqual(m_rep["switches"].get(f"bybit_linear|{date_utc}"), 1)
                self.assertEqual(m_rep["trade_dedup"], r_rep["trade_dedup"])
                self.assertEqual(m_rep["other_symbol_meta"], r_rep["other_symbol_meta"])
                self.assertEqual(len(m_rep["depth_unavailable_intervals"]), 1 if base == "ETH" else 0)
                self.assertEqual(len(m_rep["depth_unavailable_intervals"]), len(r_rep["depth_unavailable_intervals"]))

                # Bit-for-bit equality of HBT, L1 BBO, and L2 edges arrays
                ymd = date_utc.replace("-", "")
                with np.load(m_out / f"bybit_linear_l2_{base}_{ymd}.npz") as zm, \
                        np.load(r_out / f"bybit_linear_l2_{base}_{ymd}.npz") as zr:
                    self.assertTrue(np.array_equal(zm["data"], zr["data"]), f"{base} HBT mismatch")
                with np.load(m_out / f"bybit_linear_l1_{base}_{ymd}.npz") as zm, \
                        np.load(r_out / f"bybit_linear_l1_{base}_{ymd}.npz") as zr:
                    for col in zm.files:
                        self.assertTrue(np.array_equal(zm[col], zr[col]), f"{base} L1 {col} mismatch")
                with np.load(m_out / f"bybit_linear_l2_edges_{base}_{ymd}.npz") as zm, \
                        np.load(r_out / f"bybit_linear_l2_edges_{base}_{ymd}.npz") as zr:
                    for col in zm.files:
                        self.assertTrue(
                            np.array_equal(zm[col], zr[col], equal_nan=True),
                            f"{base} edges {col} mismatch",
                        )

    def test_binance_multi_symbol_per_symbol_parity_and_bounded_gap_formal_gate(self) -> None:
        """MultiSymbolBinanceBBOExtractor.finalize_per_symbol isolates symbols and formal bounded-gap gate rejects clock errors."""
        with tempfile.TemporaryDirectory(prefix="test_bin_multi_") as td:
            root = Path(td)
            date_utc = "2026-11-25"
            t0 = 1795564800 * NS  # 2026-11-25T00:00:00Z
            ts_ms = t0 // 1_000_000
            lines = [
                (t0 + 10_000_000, 100, "primary", 1, 1, "DATA", _binance_bbo_json("BTCUSDT", "59000.0", "1.0", "59000.1", "2.0", ts_ms + 5)),
                (t0 + 20_000_000, 200, "primary", 1, 2, "DATA", _binance_bbo_json("ETHUSDT", "2900.0", "5.0", "2900.1", "6.0", ts_ms + 15)),
                # Non-BBO depth message must be ignored
                (t0 + 30_000_000, 300, "primary", 1, 3, "DATA", json.dumps({"stream": "btcusdt@depth@100ms", "data": {"e": "depthUpdate", "s": "BTCUSDT"}})),
                # Bounded 2.22s GAP_START/GAP_END
                (t0 + 100_000_000, 400, "primary", 1, 4, "META", json.dumps({"event": "GAP_START", "symbol": "ALL", "reason": "watchdog_connection_wedged"})),
                (t0 + 2_320_000_000, 500, "primary", 1, 5, "META", json.dumps({"event": "GAP_END", "symbol": "ALL", "reason": "recovered"})),
                (t0 + 2_400_000_000, 600, "primary", 1, 6, "DATA", _binance_bbo_json("BTCUSDT", "59001.0", "1.5", "59001.1", "2.5", ts_ms + 2395)),
            ]
            dpath, mpath = _write_partition(
                root / "raw", exchange="binance_futures", date_utc=date_utc, window_id="2026-11-25T00:00Z",
                planned_start_wall_ns=t0, boot_id="boot_1125", lines=lines,
            )

            ext = MultiSymbolBinanceBBOExtractor(["BTC", "ETH"])
            ext.process_partition(dpath, mpath, root / "parts")
            out_dirs = {"BTC": root / "out_btc", "ETH": root / "out_eth"}
            reps = ext.finalize_per_symbol(root / "parts", out_dirs, None, date_utc, diagnostic_allow_known_gaps=True)
            self.assertEqual(reps["BTC"]["status"], "ok")
            self.assertEqual(reps["ETH"]["status"], "ok")
            self.assertEqual(reps["BTC"]["artifacts"]["BTC"]["rows"], 2)
            self.assertEqual(reps["ETH"]["artifacts"]["ETH"]["rows"], 1)

            # Bounded gap formal gate tests
            ok_gap_rep = {
                "status": "ok_with_known_gaps",
                "label_date": date_utc,
                "failed_items": ["complete_day_gap_or_uncertified_clock"],
                "chrony_uncertified_samples": {},
                "local_loss_partitions": [],
                "unrebuildable_depth_intervals": [],
            }
            self.assertTrue(cc._is_audited_bounded_gap_formal_ok(ok_gap_rep))
            bad_clock_rep = {**ok_gap_rep, "chrony_uncertified_samples": {date_utc: 3}}
            self.assertFalse(cc._is_audited_bounded_gap_formal_ok(bad_clock_rep))
            bad_loss_rep = {**ok_gap_rep, "local_loss_partitions": [{"window_id": "2026-11-25T00:00Z"}]}
            self.assertFalse(cc._is_audited_bounded_gap_formal_ok(bad_loss_rep))

            # Manifest formal gate allows ok_with_known_gaps ONLY when allow_known_gaps_for_formal=True
            art = reps["BTC"]["artifacts"]["BTC"]
            art_spec = {"binance_bbo": {"file": art["path"], "rows": art["rows"], "sha256": art["sha256"]}}
            with self.assertRaises(ValueError):
                write_exchange_cache_manifest(
                    out_dirs["BTC"], exchange="binance_futures", cache_role="signal_bbo", base_symbol="BTC",
                    date_utc=date_utc, source_sha256="s" * 64, source_partition_count=96,
                    converter_sha256="c" * 64, converter_version="stream_convert_v3_v2",
                    artifacts_spec=art_spec, report_file="binance_bbo_report.json",
                    stream_status="ok_with_known_gaps", tier="formal", allow_known_gaps_for_formal=False,
                )
            man = write_exchange_cache_manifest(
                out_dirs["BTC"], exchange="binance_futures", cache_role="signal_bbo", base_symbol="BTC",
                date_utc=date_utc, source_sha256="s" * 64, source_partition_count=96,
                converter_sha256="c" * 64, converter_version="stream_convert_v3_v2",
                artifacts_spec=art_spec, report_file="binance_bbo_report.json",
                stream_status="ok_with_known_gaps", tier="formal", allow_known_gaps_for_formal=True,
            )
            self.assertTrue(man["formal_bounded_gaps_allowed"])
            ok_v, reason_v, _ = verify_exchange_cache_dir(
                out_dirs["BTC"], exchange="binance_futures", cache_role="signal_bbo", base_symbol="BTC",
                date_utc=date_utc, source_sha256="s" * 64, converter_sha256="c" * 64,
                converter_version="stream_convert_v3_v2", tier="formal",
            )
            self.assertTrue(ok_v, reason_v)

    def test_cross_day_seed_export_verify_inject_bybit_protocol_and_cache_key_binding(self) -> None:
        """Bybit 11-24 -> 11-25 seed export/verify/inject accepts non-contiguous Bybit `u` jump and binds seed SHA to cache_key."""
        with tempfile.TemporaryDirectory(prefix="test_xday_ok_") as td:
            root = Path(td)
            d24 = "2026-11-24"
            d25 = "2026-11-25"
            t24_last = (1795564800 - 900) * NS  # 2026-11-24T23:45:00Z
            t25_start = 1795564800 * NS         # 2026-11-25T00:00:00Z
            boot = "boot_continuous_24_25"

            # Day 1 (2026-11-24T23:45Z): valid snapshots + deltas near midnight
            p24_lines = [
                (t24_last + 100_000_000, 1000, "primary", 7, 5000, "DATA", _bybit_depth_json("BTCUSDT", "snapshot", 100, [["59000.0", "5.0"], ["58999.9", "3.0"]], [["59000.1", "4.0"], ["59000.2", "2.0"]], (t24_last // 1_000_000) + 95)),
                (t24_last + 899_900_000_000, 2000, "primary", 7, 5001, "DATA", _bybit_depth_json("BTCUSDT", "delta", 105, [["59000.0", "6.0"]], [], (t24_last // 1_000_000) + 899895)),
                (t24_last + 899_950_000_000, 2100, "primary", 7, 5002, "DATA", _bybit_l1_json("BTCUSDT", "59000.0", "6.0", "59000.1", "4.0", 106, (t24_last // 1_000_000) + 899945)),
            ]
            p24_d, p24_m = _write_partition(
                root / "raw24", exchange="bybit_linear", date_utc=d24, window_id="2026-11-24T23:45Z",
                planned_start_wall_ns=t24_last, boot_id=boot, lines=p24_lines,
            )

            spec_24 = {"tick_size": 0.1, "lot_size": 0.001, "min_qty": 0.001, "contract_multiplier": 1.0, "legal_tick_size": 0.1, "meta_file": "meta_24.json"}
            # Day 2 has DIFFERENT non-economic metadata (meta_file) but IDENTICAL economic fields -> must PASS!
            spec_25 = {"tick_size": 0.1, "lot_size": 0.001, "min_qty": 0.001, "contract_multiplier": 1.0, "legal_tick_size": 0.1, "meta_file": "meta_25_different.json"}

            m24 = MultiSymbolFollowerConverter(["BTC"], making_exchange="bybit_linear")
            m24.process_partition(p24_d, p24_m, root / "p24")
            seed_btc = m24.converters["BTC"].export_cross_day_seed(
                source_date_utc=d24, source_sha256="a" * 64, converter_sha256="b" * 64,
                converter_version="stream_convert_v3_v2", contract_spec=spec_24,
            )
            self.assertTrue(seed_btc["book_valid"], seed_btc["book_invalid_reasons"])
            self.assertEqual(seed_btc["anchor"]["seq"], 105)
            self.assertEqual(seed_btc["exchange_state"]["prev_file_last_rx_seq"], 5002)

            # Day 2 (2026-11-25T00:00Z): NO midnight snapshot! Starts directly with delta with Bybit seq jump 105 -> 112
            p25_0_lines = [
                (t25_start + 20_000_000, 3000, "primary", 7, 5003, "DATA", _bybit_depth_json("BTCUSDT", "delta", 112, [["59000.0", "7.5"]], [], (t25_start // 1_000_000) + 15)),
                (t25_start + 30_000_000, 3100, "primary", 7, 5004, "DATA", _bybit_trade_json("BTCUSDT", "t25_1", "Buy", "59000.1", "0.1", (t25_start // 1_000_000) + 25)),
                (t25_start + 40_000_000, 3200, "primary", 7, 5005, "DATA", _bybit_l1_json("BTCUSDT", "59000.0", "7.5", "59000.1", "4.0", 113, (t25_start // 1_000_000) + 35)),
            ]
            p25_0_d, p25_0_m = _write_partition(
                root / "raw25", exchange="bybit_linear", date_utc=d25, window_id="2026-11-25T00:00Z",
                planned_start_wall_ns=t25_start, boot_id=boot, lines=p25_0_lines,
            )

            # 5-point cross-day continuity check
            cres = verify_cross_day_continuity_batch(
                seeds_by_base={"BTC": seed_btc},
                target_date_utc=d25,
                target_specs_by_base={"BTC": spec_25},
                first_partition_data=p25_0_d,
                first_partition_manifest=p25_0_m,
                making_exchange="bybit_linear",
            )
            self.assertTrue(cres["BTC"]["passed"], cres["BTC"])
            self.assertEqual(cres["BTC"]["mode"], "cross_day_seed_verified")
            self.assertEqual(cres["BTC"]["rx_seq_gap"], 0)
            self.assertEqual(cres["BTC"]["first_depth"]["seq_delta"], 7)

            # Inject seed into Day 2 converter and convert
            m25 = MultiSymbolFollowerConverter(["BTC"], making_exchange="bybit_linear")
            m25.inject_cross_day_seed("BTC", seed_btc, day_start_ns=t25_start, parts_root=root / "p25")
            m25.process_partition(p25_0_d, p25_0_m, root / "p25")
            out25 = root / "out25_btc"
            sr25 = m25.converters["BTC"].finalize(root / "p25" / "BTC", out25, None, d25)
            self.assertEqual(sr25["status"], "ok")
            self.assertTrue(sr25["cross_day_seed"]["used"])

            # Verify cache_key changes with cross_day_seed_sha256 and _validate_reloaded_npz_bundle passes
            art_spec = {str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]} for a in sr25["artifacts"]}
            k_no_seed = compute_exchange_cache_key(
                exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=d25,
                source_sha256="x" * 64, converter_sha256="c" * 64, converter_version="stream_convert_v3_v2",
                contract_spec_sha256="e" * 64, tier="formal", cross_day_seed_sha256=None,
            )
            k_seeded = compute_exchange_cache_key(
                exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=d25,
                source_sha256="x" * 64, converter_sha256="c" * 64, converter_version="stream_convert_v3_v2",
                contract_spec_sha256="e" * 64, tier="formal", cross_day_seed_sha256=seed_btc["seed_payload_sha256"],
            )
            self.assertNotEqual(k_no_seed, k_seeded)

            man = write_exchange_cache_manifest(
                out25, exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=d25,
                source_sha256="x" * 64, source_partition_count=1, converter_sha256="c" * 64,
                converter_version="stream_convert_v3_v2", artifacts_spec=art_spec, report_file="stream_report.json",
                stream_status="ok", tier="formal", contract_spec_sha256="e" * 64,
                cross_day_seed_sha256=seed_btc["seed_payload_sha256"],
                cross_day_seed_provenance={"source_date_utc": d24},
            )
            val = cc._validate_reloaded_npz_bundle(out25, man)
            self.assertTrue(val["follower_l2_hbt"]["event_order_valid"])
            self.assertEqual(val["follower_l2_hbt"]["exch_ahead_of_local_rows"], 0)
            self.assertLess(val["follower_l2_hbt"]["first_snapshot_local_ts_ns"], t25_start)

            # Fail-closed check: mismatched seed SHA must fail verify_exchange_cache_dir
            ok_bad, reason_bad, _ = verify_exchange_cache_dir(
                out25, exchange="bybit_linear", cache_role="maker_market", base_symbol="BTC", date_utc=d25,
                source_sha256="x" * 64, converter_sha256="c" * 64, converter_version="stream_convert_v3_v2",
                contract_spec_sha256="e" * 64, tier="formal", cross_day_seed_sha256="0" * 64,
            )
            self.assertFalse(ok_bad)
            self.assertIn("cross_day_seed_sha256", reason_bad)

    def test_cross_day_rejection_and_midday_halfday_diagnostic_fallback(self) -> None:
        """Broken cross-day continuity rejects formal seeding and produces a strictly diagnostic 12:00-24:00Z fallback."""
        with tempfile.TemporaryDirectory(prefix="test_xday_fail_") as td:
            root = Path(td)
            d24 = "2026-11-24"
            d25 = "2026-11-25"
            t24_last = (1795564800 - 900) * NS
            t25_start = 1795564800 * NS
            t25_noon = t25_start + 43200 * NS
            boot = "boot_24"

            p24_lines = [
                (t24_last + 100_000_000, 1000, "primary", 1, 100, "DATA", _bybit_depth_json("BTCUSDT", "snapshot", 200, [["59000.0", "5.0"]], [["59000.1", "4.0"]], (t24_last // 1_000_000) + 90)),
                (t24_last + 200_000_000, 1100, "primary", 1, 101, "DATA", _bybit_depth_json("ETHUSDT", "snapshot", 500, [["3000.0", "5.0"]], [["3000.1", "4.0"]], (t24_last // 1_000_000) + 190)),
                (t24_last + 300_000_000, 1200, "primary", 1, 102, "DATA", _bybit_depth_json("BTCUSDT", "delta", 201, [["59000.0", "6.0"]], [], (t24_last // 1_000_000) + 290)),
                (t24_last + 400_000_000, 1300, "primary", 1, 103, "DATA", _bybit_depth_json("ETHUSDT", "delta", 501, [["3000.0", "6.0"]], [], (t24_last // 1_000_000) + 390)),
            ]
            p24_d, p24_m = _write_partition(
                root / "raw24", exchange="bybit_linear", date_utc=d24, window_id="2026-11-24T23:45Z",
                planned_start_wall_ns=t24_last, boot_id=boot, lines=p24_lines,
            )
            spec = {"tick_size": 0.1, "lot_size": 0.001, "min_qty": 0.001, "contract_multiplier": 1.0, "legal_tick_size": 0.1}
            m24 = MultiSymbolFollowerConverter(["BTC", "ETH"], making_exchange="bybit_linear")
            m24.process_partition(p24_d, p24_m, root / "p24")
            seeds = {
                s: m24.converters[s].export_cross_day_seed(
                    source_date_utc=d24, source_sha256="a" * 64, converter_sha256="b" * 64,
                    converter_version="stream_convert_v3_v2", contract_spec=spec,
                )
                for s in ("BTC", "ETH")
            }

            # Day 2 Partition 0: BTC continuous (u=205 >= 201), ETH sequence REGRESSED (u=490 < 501)!
            p25_0_lines = [
                (t25_start + 10_000_000, 2000, "primary", 1, 104, "DATA", _bybit_depth_json("BTCUSDT", "delta", 205, [["59000.0", "7.0"]], [], (t25_start // 1_000_000) + 5)),
                (t25_start + 20_000_000, 2100, "primary", 1, 105, "DATA", _bybit_depth_json("ETHUSDT", "delta", 490, [["3000.0", "7.0"]], [], (t25_start // 1_000_000) + 15)),
                (t25_start + 30_000_000, 2200, "primary", 1, 106, "DATA", _bybit_trade_json("ETHUSDT", "eth_pre", "Buy", "3000.1", "0.5", (t25_start // 1_000_000) + 25)),
            ]
            p25_0_d, p25_0_m = _write_partition(
                root / "raw25", exchange="bybit_linear", date_utc=d25, window_id="2026-11-25T00:00Z",
                planned_start_wall_ns=t25_start, boot_id=boot, lines=p25_0_lines,
            )
            # Day 2 Partition 48 (12:00Z): midday rotation snapshot arrives for both BTC & ETH
            p25_noon_lines = [
                (t25_noon + 10_000_000, 3000, "standby", 2, 200, "META", json.dumps({"event": "SWITCH", "symbol": "ALL", "reason": "planned_rotation"})),
                (t25_noon + 20_000_000, 3100, "standby", 2, 201, "DATA", _bybit_depth_json("BTCUSDT", "snapshot", 900, [["59100.0", "5.0"]], [["59100.1", "4.0"]], (t25_noon // 1_000_000) + 15)),
                (t25_noon + 30_000_000, 3200, "standby", 2, 202, "DATA", _bybit_depth_json("ETHUSDT", "snapshot", 900, [["3010.0", "5.0"]], [["3010.1", "4.0"]], (t25_noon // 1_000_000) + 25)),
                (t25_noon + 40_000_000, 3300, "standby", 2, 203, "DATA", _bybit_depth_json("BTCUSDT", "delta", 901, [["59100.0", "6.0"]], [], (t25_noon // 1_000_000) + 35)),
                (t25_noon + 50_000_000, 3400, "standby", 2, 204, "DATA", _bybit_depth_json("ETHUSDT", "delta", 901, [["3010.0", "6.0"]], [], (t25_noon // 1_000_000) + 45)),
                (t25_noon + 60_000_000, 3500, "standby", 2, 205, "DATA", _bybit_trade_json("ETHUSDT", "eth_pm", "Sell", "3010.0", "0.2", (t25_noon // 1_000_000) + 55)),
                (t25_noon + 70_000_000, 3600, "standby", 2, 206, "DATA", _bybit_l1_json("ETHUSDT", "3010.0", "6.0", "3010.1", "4.0", 902, (t25_noon // 1_000_000) + 65)),
            ]
            p25_noon_d, p25_noon_m = _write_partition(
                root / "raw25", exchange="bybit_linear", date_utc=d25, window_id="2026-11-25T12:00Z",
                planned_start_wall_ns=t25_noon, boot_id=boot, lines=p25_noon_lines,
            )

            cres = verify_cross_day_continuity_batch(
                seeds_by_base=seeds, target_date_utc=d25, target_specs_by_base={"BTC": spec, "ETH": spec},
                first_partition_data=p25_0_d, first_partition_manifest=p25_0_m, making_exchange="bybit_linear",
            )
            self.assertTrue(cres["BTC"]["passed"])
            self.assertFalse(cres["ETH"]["passed"])
            self.assertTrue(any("bybit_seq_regressed" in r for r in cres["ETH"]["reasons"]))

            # Also verify economic contract spec mismatch rejects
            bad_spec = {**spec, "tick_size": 0.01}
            cres_spec = verify_cross_day_continuity_batch(
                seeds_by_base={"BTC": seeds["BTC"]}, target_date_utc=d25, target_specs_by_base={"BTC": bad_spec},
                first_partition_data=p25_0_d, first_partition_manifest=p25_0_m, making_exchange="bybit_linear",
            )
            self.assertFalse(cres_spec["BTC"]["passed"])
            self.assertTrue(any("economic_contract_spec_mismatch" in r for r in cres_spec["BTC"]["reasons"]))

            # Run single-pass with BTC seeded (formal) and ETH halfday fallback (diagnostic)
            m25 = MultiSymbolFollowerConverter(
                ["BTC", "ETH"], making_exchange="bybit_linear",
                allow_midday_snapshot_init_by_symbol={"BTC": False, "ETH": True},
            )
            m25.inject_cross_day_seed("BTC", seeds["BTC"], day_start_ns=t25_start, parts_root=root / "p25")
            m25.process_partition(p25_0_d, p25_0_m, root / "p25")
            m25.process_partition(p25_noon_d, p25_noon_m, root / "p25")

            sr_btc = m25.converters["BTC"].finalize(root / "p25" / "BTC", root / "out_btc", None, d25)
            sr_eth = m25.converters["ETH"].finalize(
                root / "p25" / "ETH", root / "out_eth", None, d25, diagnostic_halfday_mode=True,
            )
            self.assertEqual(sr_btc["status"], "ok")
            self.assertEqual(sr_eth["status"], "diagnostic_halfday_from_midday_snapshot")
            self.assertEqual(sr_eth["initialization_exclusion"]["frames"], 1)
            self.assertEqual(sr_eth["initialization_exclusion"]["skipped_trades"], 1)
            self.assertGreaterEqual(sr_eth["hbt_time_range"]["first_local_ts"], t25_noon)

            # Half-day diagnostic cache MUST be rejected by tier="formal" manifest writer
            eth_arts = {str(a["kind"]): {"file": a["path"], "rows": a["rows"], "sha256": a["sha256"]} for a in sr_eth["artifacts"]}
            with self.assertRaises(ValueError):
                write_exchange_cache_manifest(
                    root / "out_eth", exchange="bybit_linear", cache_role="maker_market", base_symbol="ETH",
                    date_utc=d25, source_sha256="x" * 64, source_partition_count=2, converter_sha256="c" * 64,
                    converter_version="stream_convert_v3_v2", artifacts_spec=eth_arts, report_file="stream_report.json",
                    stream_status=sr_eth["status"], tier="formal", contract_spec_sha256="e" * 64,
                )
            # Succeeds cleanly under tier="diagnostic" and passes validate_event_order
            man_eth = write_exchange_cache_manifest(
                root / "out_eth", exchange="bybit_linear", cache_role="maker_market", base_symbol="ETH",
                date_utc=d25, source_sha256="x" * 64, source_partition_count=2, converter_sha256="c" * 64,
                converter_version="stream_convert_v3_v2", artifacts_spec=eth_arts, report_file="stream_report.json",
                stream_status=sr_eth["status"], tier="diagnostic", contract_spec_sha256="e" * 64,
                eligibility_status="diagnostic_halfday_1200_2400Z",
            )
            val_eth = cc._validate_reloaded_npz_bundle(root / "out_eth", man_eth)
            self.assertTrue(val_eth["follower_l2_hbt"]["event_order_valid"])

    def test_holdout_nov30_blocked_and_secret_redaction(self) -> None:
        """Nov 30 holdout is hard-blocked in grouped batch runner and folder IDs are redacted."""
        with tempfile.TemporaryDirectory(prefix="test_guard_") as td:
            with self.assertRaises(ValueError):
                cc.run_grouped_batch_convert_and_cache(
                    dates=["2026-11-30"], out_dir=Path(td), skip_kaggle_setup=True,
                )
        raw = {"setup": {"remote_gdrive_cache": {"credential_meta": {"root_folder_id": "SECRET_ID", "expected_folder_id": "SECRET_ID_2"}}}}
        san = cc._sanitize_report_secrets(raw)
        self.assertNotIn("SECRET_ID", json.dumps(san))
        self.assertEqual(san["setup"]["remote_gdrive_cache"]["credential_meta"]["root_folder_id"], "<REDACTED_GDRIVE_CACHE_FOLDER_ID>")


if __name__ == "__main__":
    unittest.main()
