#!/usr/bin/env python3
"""Comprehensive unit and integration tests for the unified incremental audit architecture."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
import tempfile
import unittest

import zstandard as zstd

from audit.checks import ALL_CHECKS, DEFAULT_INCREMENTAL_CHECKS
from audit.cross_exchange_align import align_day_grids, load_mid_grid
from audit.prefetch import LocalPartitionSource, OrderedBoundedPrefetcher
from audit.reuse_matrix import analyze_existing_artifacts, build_reuse_matrix
from audit.runner import run_exchange_day_audit
from scripts import tokyo_l2_raw_audit as old_ra


def write_zst_partition(
    path: Path,
    rows: list[tuple[int, int, str, int, int, str, dict]],
    *,
    boot_id: str = "boot1",
    planned_start_ns: int,
    planned_end_ns: int,
) -> dict:
    raw_lines = []
    data_n = 0
    meta_n = 0
    for wall, mono, conn, epoch, seq, kind, payload in rows:
        if kind == "META":
            meta_n += 1
        else:
            data_n += 1
        raw_lines.append(
            f"{wall}\t{mono}\t{conn}\t{epoch}\t{seq}\t{kind}\t{json.dumps(payload, separators=(',', ':'))}\n"
        )
    blob = "".join(raw_lines).encode("utf-8")
    cctx = zstd.ZstdCompressor(level=3)
    compressed = cctx.compress(blob)
    path.write_bytes(compressed)
    return {
        "boot_id": boot_id,
        "sha256": hashlib.sha256(compressed).hexdigest(),
        "bytes": len(compressed),
        "data_records": data_n,
        "meta_records": meta_n,
        "first_rx_seq": rows[0][4] if rows else None,
        "last_rx_seq": rows[-1][4] if rows else None,
        "planned_start_wall_ns": planned_start_ns,
        "planned_end_wall_ns": planned_end_ns,
    }


def _assert_old_vs_new_parity(tc: unittest.TestCase, old_rep: dict, new_rep: dict) -> None:
    """Assert 100% numeric equivalence on all common metrics between old & new auditors."""
    for key in (
        "partitions_scanned", "total_compressed_bytes", "total_lines",
        "total_data_lines", "total_data_escaped_lines", "total_meta_lines",
        "first_rx_seq", "last_rx_seq", "boot_ids",
        "rx_seq_non_monotonic", "rx_seq_duplicates", "cross_window_seq_gaps",
        "mono_regressions", "outside_window_timestamps",
        "sha256_failures", "decompress_failures", "manifest_mismatches",
    ):
        tc.assertEqual(
            old_rep["archive_integrity"][key],
            new_rep["archive_integrity"][key],
            f"archive_integrity.{key} mismatch",
        )

    bp = new_rep["checks"]["base_parity"]
    tc.assertEqual(old_rep["connection_summary"], bp["connection_summary"], "connection_summary mismatch")
    for sym in old_ra.ALL_SYMBOLS:
        osym = old_rep["symbols"][sym]
        nsym = bp["symbols"][sym]
        tc.assertEqual(osym["bbo_quality"], nsym["bbo_quality"], f"{sym}.bbo_quality mismatch")
        tc.assertEqual(osym["l2_quality"], nsym["l2_quality"], f"{sym}.l2_quality mismatch")
        tc.assertEqual(osym["trade_quality"], nsym["trade_quality"], f"{sym}.trade_quality mismatch")
        tc.assertEqual(osym["volatility_1s"], nsym["volatility_1s"], f"{sym}.volatility_1s mismatch")
        tc.assertEqual(osym["strategy_coverage"], nsym["strategy_coverage"], f"{sym}.strategy_coverage mismatch")
        for role in ("bbo", "l2", "trade"):
            tc.assertEqual(osym["channels"][role], nsym["channels"][role], f"{sym}.channels.{role} mismatch")


class TestUnifiedIncrementalAudit(unittest.TestCase):
    def test_holdout_date_2026_11_30_hard_blocked(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            src = LocalPartitionSource([])
            with self.assertRaises(ValueError):
                run_exchange_day_audit(
                    exchange=old_ra.BINANCE,
                    date_utc="2026-11-30",
                    source=src,
                    out_dir=Path(td),
                )

    def test_binance_parity_and_qa001_meta_timeline(self) -> None:
        day_s, _ = old_ra.day_bounds_ns("2026-11-26")
        win0_s = day_s
        win0_e = day_s + 900 * old_ra.NS
        rows = []
        seq = 100
        # Initial REST snapshot + valid BBO + valid delta + >20 bad deltas after GAP_START (QA-001 pattern)
        rows.append((win0_s + 100 * old_ra.MS, 1000, "A", 1, seq, "META", {
            "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
            "symbol": "BTCUSDT",
            "snapshot": {"lastUpdateId": 500, "E": (win0_s // old_ra.MS) + 95, "T": (win0_s // old_ra.MS) + 90,
                         "bids": [["90000.0", "2.0"]], "asks": [["90000.1", "2.0"]]},
        })); seq += 1
        rows.append((win0_s + 120 * old_ra.MS, 1200, "A", 1, seq, "DATA", {
            "stream": "btcusdt@bookTicker",
            "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 500, "E": (win0_s // old_ra.MS) + 118,
                     "b": "90000.0", "B": "2.0", "a": "90000.1", "A": "2.0"},
        })); seq += 1
        rows.append((win0_s + 200 * old_ra.MS, 2000, "A", 1, seq, "DATA", {
            "stream": "btcusdt@depth@100ms",
            "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 500, "u": 501, "pu": 500,
                     "E": (win0_s // old_ra.MS) + 198, "T": (win0_s // old_ra.MS) + 195,
                     "b": [["90000.0", "2.5"]], "a": [["90000.1", "2.0"]]},
        })); seq += 1
        # aggTrade with ID gap (10 -> 25 = 14 missing slots)
        rows.append((win0_s + 250 * old_ra.MS, 2500, "A", 1, seq, "DATA", {
            "stream": "btcusdt@aggTrade",
            "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 10, "p": "90000.1", "q": "0.1", "m": False,
                     "E": (win0_s // old_ra.MS) + 248, "T": (win0_s // old_ra.MS) + 245},
        })); seq += 1
        rows.append((win0_s + 300 * old_ra.MS, 3000, "A", 1, seq, "DATA", {
            "stream": "btcusdt@aggTrade",
            "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 25, "p": "90000.0", "q": "0.2", "m": True,
                     "E": (win0_s // old_ra.MS) + 298, "T": (win0_s // old_ra.MS) + 295},
        })); seq += 1
        # Dual gap + 25 unanchored deltas (must scan to EOF!)
        rows.append((win0_s + 1000 * old_ra.MS, 10000, "A", 1, seq, "META", {
            "event": "GAP_START", "endpoint": "binance_public", "reason": "binance depth bridge failed",
        })); seq += 1
        rows.append((win0_s + 1700 * old_ra.MS, 17000, "B", 2, seq, "META", {
            "event": "GAP_END", "endpoint": "binance_public", "to": "B",
        })); seq += 1
        for i in range(25):
            w = win0_s + (2000 + i * 100) * old_ra.MS
            rows.append((w, 20000 + i * 1000, "B", 2, seq, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 600 + i, "u": 600 + i, "pu": 599 + i,
                         "E": (w // old_ra.MS) - 2, "T": (w // old_ra.MS) - 4,
                         "b": [["90000.0", "1.0"]], "a": [["90000.1", "1.0"]]},
            })); seq += 1
        # Recovery snapshot > 5s later triggers long_depth_unavail_meta_timeline!
        rows.append((win0_s + 8000 * old_ra.MS, 80000, "B", 2, seq, "META", {
            "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "B", "epoch": 2,
            "symbol": "BTCUSDT",
            "snapshot": {"lastUpdateId": 700, "E": (win0_s // old_ra.MS) + 7995, "T": (win0_s // old_ra.MS) + 7990,
                         "bids": [["90001.0", "1.5"]], "asks": [["90001.1", "1.5"]]},
        })); seq += 1

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p0 = tdp / "w0.tsv.zst"
            mf0 = write_zst_partition(p0, rows, planned_start_ns=win0_s, planned_end_ns=win0_e)

            old_aud = old_ra.ExchangeDayAuditor(old_ra.BINANCE, "2026-11-26")
            old_aud.scan_partition(p0, mf0, "2026-11-26T00:00Z")
            old_rep = old_aud.finalize()

            new_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE,
                date_utc="2026-11-26",
                source=LocalPartitionSource([("2026-11-26T00:00Z", p0, mf0)]),
                out_dir=tdp / "out",
                enabled_checks=ALL_CHECKS,
                contract_specs={"BTC": {"price_tick": 0.1}},
            )
            _assert_old_vs_new_parity(self, old_rep, new_rep)
            # Trade ID gap (10 -> 25 = 14 missing slots) detected
            ti = new_rep["checks"]["trade_integrity"]["symbols"]["BTC"]["id_continuity"]
            self.assertEqual(ti["id_gap_events"], 1)
            self.assertEqual(ti["id_gap_missing_slots"], 14)
            # Long depth_unavailable META timeline captured
            cats = new_rep["anomaly_summary"]["by_category"]
            self.assertIn("switch_boundary.long_depth_unavail_meta_timeline", cats)

    def test_bybit_silent_drop_ghost_level_caught_by_cross_channel(self) -> None:
        """Old auditor sees chain_breaks=0 & crossed=0 on Bybit silent drop; cross_channel catches ghost level!"""
        day_s, _ = old_ra.day_bounds_ns("2026-11-24")
        win_e = day_s + 900 * old_ra.NS
        rows = []
        seq = 1
        # Initial consistent snapshot on BBO and L2: bid=100.0, ask=100.1
        rows.append((day_s + 100 * old_ra.MS, 1000, "A", 1, seq, "DATA", {
            "topic": "orderbook.1.SOLUSDT", "type": "snapshot",
            "ts": (day_s // old_ra.MS) + 98, "cts": (day_s // old_ra.MS) + 95,
            "data": {"s": "SOLUSDT", "u": 10, "b": [["100.00", "10"]], "a": [["100.10", "10"]]},
        })); seq += 1
        rows.append((day_s + 110 * old_ra.MS, 1100, "A", 1, seq, "DATA", {
            "topic": "orderbook.50.SOLUSDT", "type": "snapshot",
            "ts": (day_s // old_ra.MS) + 108, "cts": (day_s // old_ra.MS) + 105,
            "data": {"s": "SOLUSDT", "u": 10, "b": [["100.00", "10"], ["99.70", "20"]], "a": [["100.10", "10"], ["100.20", "20"]]},
        })); seq += 1
        # Price drops to 99.80/99.90 on BBO, while L2 SILENTLY DROPS the delete of 100.00 bid (monotonic u=15 >= 10!)
        # L2 best_bid stays at 100.00 while BBO ask is 99.90 -> ghost level cross! (L2 itself stays uncrossed because L2 ask=100.10)
        for i in range(6):
            w = day_s + (500 + i * 300) * old_ra.MS
            rows.append((w, 5000 + i * 3000, "A", 1, seq, "DATA", {
                "topic": "orderbook.1.SOLUSDT", "type": "snapshot",
                "ts": (w // old_ra.MS) - 2, "cts": (w // old_ra.MS) - 4,
                "data": {"s": "SOLUSDT", "u": 15 + i, "b": [["99.80", "10"]], "a": [["99.90", "10"]]},
            })); seq += 1
            rows.append((w + 10 * old_ra.MS, 5100 + i * 3000, "A", 1, seq, "DATA", {
                "topic": "orderbook.50.SOLUSDT", "type": "delta",
                "ts": (w // old_ra.MS) + 8, "cts": (w // old_ra.MS) + 5,
                "data": {"s": "SOLUSDT", "u": 15 + i, "b": [["99.80", "15"]], "a": [["100.10", "12"]]},
            })); seq += 1
        # Re-align at t=3000ms
        w_fix = day_s + 3000 * old_ra.MS
        rows.append((w_fix, 30000, "A", 1, seq, "DATA", {
            "topic": "orderbook.50.SOLUSDT", "type": "delta",
            "ts": (w_fix // old_ra.MS) - 2, "cts": (w_fix // old_ra.MS) - 4,
            "data": {"s": "SOLUSDT", "u": 30, "b": [["100.00", "0"]], "a": [["100.10", "0"], ["99.90", "10"]]},
        })); seq += 1

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p0 = tdp / "bybit_ghost.tsv.zst"
            mf0 = write_zst_partition(p0, rows, planned_start_ns=day_s, planned_end_ns=win_e)

            old_aud = old_ra.ExchangeDayAuditor(old_ra.BYBIT, "2026-11-24")
            old_aud.scan_partition(p0, mf0, "2026-11-24T00:00Z")
            old_rep = old_aud.finalize()
            # Old auditor completely misses it!
            self.assertEqual(old_rep["symbols"]["SOL"]["l2_quality"]["chain_breaks"], 0)
            self.assertEqual(old_rep["symbols"]["SOL"]["l2_quality"]["crossed_count"], 0)

            new_rep = run_exchange_day_audit(
                exchange=old_ra.BYBIT,
                date_utc="2026-11-24",
                source=LocalPartitionSource([("2026-11-24T00:00Z", p0, mf0)]),
                out_dir=tdp / "out",
                enabled_checks=ALL_CHECKS,
                contract_specs={"SOL": {"price_tick": 0.01}},
            )
            _assert_old_vs_new_parity(self, old_rep, new_rep)
            cc = new_rep["checks"]["cross_channel"]["symbols"]["SOL"]["bbo_vs_l2"]
            self.assertGreaterEqual(cc["ghost_cross_episodes"], 1)
            self.assertGreaterEqual(cc["sustained_div_gt_1s"], 1)
            self.assertIn("cross_channel.ghost_level_bbo_l2_cross", new_rep["anomaly_summary"]["by_category"])

    def test_gate_delayed_trade_decomp_and_bitget_rpi_profile(self) -> None:
        day_s, _ = old_ra.day_bounds_ns("2026-11-23")
        win_e = day_s + 900 * old_ra.NS
        base_ms = day_s // old_ra.MS

        # Gate: BBO moves from 1000.0/1000.1 at t=1s to 1010.0/1010.1 at t=16s;
        # delayed trade arrives at t=16.003s with create_time_ms=1.000s, outer time_ms=16.000s, price=1000.05!
        gate_rows = [
            (day_s + 1000 * old_ra.MS, 1000, "A", 1, 1, "DATA", {
                "time_ms": base_ms + 999, "channel": "futures.book_ticker", "event": "update",
                "result": {"s": "ETH_USDT", "t": base_ms + 998, "b": "1000.00", "B": "10", "a": "1000.10", "A": "10"},
            }),
            (day_s + 16000 * old_ra.MS, 16000, "A", 1, 2, "DATA", {
                "time_ms": base_ms + 15999, "channel": "futures.book_ticker", "event": "update",
                "result": {"s": "ETH_USDT", "t": base_ms + 15998, "b": "1010.00", "B": "10", "a": "1010.10", "A": "10"},
            }),
            (day_s + 16003 * old_ra.MS, 16003, "A", 1, 3, "DATA", {
                "time_ms": base_ms + 16000, "channel": "futures.trades", "event": "update",
                "result": [{"contract": "ETH_USDT", "id": 500, "price": "1000.05", "size": 5, "create_time_ms": base_ms + 1000}],
            }),
            (day_s + 16100 * old_ra.MS, 16100, "A", 1, 4, "DATA", {
                "time_ms": base_ms + 16098, "channel": "futures.trades", "event": "update",
                "result": [{"contract": "ETH_USDT", "id": 520, "price": "1010.05", "size": -3, "create_time_ms": base_ms + 16096}],
            }),
        ]
        # Bitget: BBO 2.0000 / 2.0010, one normal trade at touch (2.0010), one RPI trade strictly inside spread (2.0005)
        bitget_rows = [
            (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                "action": "snapshot", "ts": base_ms + 99,
                "arg": {"topic": "books1", "symbol": "SUIUSDT"},
                "data": [{"ts": base_ms + 98, "b": [["2.0000", "100"]], "a": [["2.0010", "100"]]}],
            }),
            (day_s + 200 * old_ra.MS, 200, "A", 1, 2, "DATA", {
                "action": "update", "ts": base_ms + 199,
                "arg": {"topic": "publicTrade", "symbol": "SUIUSDT"},
                "data": [
                    {"i": "1001", "T": base_ms + 198, "p": "2.0010", "v": "50", "S": "buy", "isRPI": "no"},
                    {"i": "1002", "T": base_ms + 198, "p": "2.0005", "v": "150", "S": "sell", "isRPI": "yes"},
                ],
            }),
        ]

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            gp = tdp / "gate.tsv.zst"
            gmf = write_zst_partition(gp, gate_rows, planned_start_ns=day_s, planned_end_ns=win_e)
            grep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-23",
                source=LocalPartitionSource([("2026-11-23T00:00Z", gp, gmf)]),
                out_dir=tdp / "gout", enabled_checks=ALL_CHECKS,
                multipliers={"ETH": 0.01}, contract_specs={"ETH": {"price_tick": 0.01}},
            )
            td_eth = grep["checks"]["timestamp_decomp"]["symbols"]["ETH"]["trade"]
            self.assertAlmostEqual(td_eth["exch_internal_lag_ms"]["max_ms"], 15000.0, places=2)
            self.assertLess(td_eth["net_recv_lag_ms"]["max_ms"], 10.0)
            cc_eth = grep["checks"]["cross_channel"]["symbols"]["ETH"]["delayed_trade_hist_bbo_alignment"]
            self.assertEqual(cc_eth["checked_ge_500ms"], 1)
            self.assertEqual(cc_eth["closer_to_hist_bbo"], 1)
            self.assertEqual(grep["checks"]["trade_integrity"]["symbols"]["ETH"]["id_continuity"]["id_gap_missing_slots"], 19)

            bp = tdp / "bitget.tsv.zst"
            bmf = write_zst_partition(bp, bitget_rows, planned_start_ns=day_s, planned_end_ns=win_e)
            brep = run_exchange_day_audit(
                exchange=old_ra.BITGET, date_utc="2026-11-23",
                source=LocalPartitionSource([("2026-11-23T00:00Z", bp, bmf)]),
                out_dir=tdp / "bout", enabled_checks=ALL_CHECKS,
                contract_specs={"SUI": {"price_tick": 0.0001}},
            )
            sp = brep["checks"]["trade_integrity"]["symbols"]["SUI"]["special_trades"]
            self.assertEqual(sp["rpi_count"], 1)
            self.assertAlmostEqual(sp["rpi_count_ratio"], 0.5, places=4)
            self.assertGreater(sp["rpi_notional_ratio"], 0.74)  # 150*2.0005 / (150*2.0005 + 50*2.0010)
            self.assertEqual(sp["rpi_vs_bbo"]["inside_spread"], 1)

    def test_checkpoint_resume_bit_exact_and_cross_day_stitching_and_alignment(self) -> None:
        day1_s, day1_e = old_ra.day_bounds_ns("2026-11-23")
        day2_s, day2_e = old_ra.day_bounds_ns("2026-11-24")

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            # Build 4 partitions on 2026-11-23 (Binance) for crash/resume test + day-end stitch seed
            parts = []
            seq = 1
            u_cur = 100
            for idx in range(4):
                ws = day1_s + idx * 900 * old_ra.NS
                we = ws + 900 * old_ra.NS
                rows = []
                if idx == 0:
                    rows.append((ws + 100 * old_ra.MS, 1000, "A", 1, seq, "META", {
                        "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                        "symbol": "BTCUSDT",
                        "snapshot": {"lastUpdateId": u_cur, "E": (ws // old_ra.MS) + 95, "T": (ws // old_ra.MS) + 90,
                                     "bids": [["90000.0", "2.0"]], "asks": [["90000.1", "2.0"]]},
                    })); seq += 1
                for j in range(10):
                    w = ws + (500 + j * 1000) * old_ra.MS
                    bid = round(90000.0 + idx * 0.1, 1)
                    ask = round(bid + 0.1, 1)
                    rows.append((w, w - day1_s, "A", 1, seq, "DATA", {
                        "stream": "btcusdt@bookTicker",
                        "data": {"e": "bookTicker", "s": "BTCUSDT", "u": u_cur + 1, "E": (w // old_ra.MS) - 2,
                                 "b": f"{bid:.1f}", "B": "2.0", "a": f"{ask:.1f}", "A": "2.0"},
                    })); seq += 1
                    pu = u_cur
                    u_cur += 1
                    first_u = pu if (idx == 0 and j == 0) else u_cur
                    a_levels = [[f"{ask:.1f}", "2.0"]]
                    if idx > 0 and j == 0:
                        a_levels.append([f"{bid:.1f}", "0"])
                    rows.append((w + 50 * old_ra.MS, w - day1_s + 50 * old_ra.MS, "A", 1, seq, "DATA", {
                        "stream": "btcusdt@depth@100ms",
                        "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": first_u, "u": u_cur, "pu": pu,
                                 "E": (w // old_ra.MS) + 48, "T": (w // old_ra.MS) + 45,
                                 "b": [[f"{bid:.1f}", "2.0"]], "a": a_levels},
                    })); seq += 1
                    rows.append((w + 80 * old_ra.MS, w - day1_s + 80 * old_ra.MS, "A", 1, seq, "DATA", {
                        "stream": "btcusdt@aggTrade",
                        "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 1000 + idx * 10 + j,
                                 "p": f"{ask:.1f}", "q": "0.1", "m": False,
                                 "E": (w // old_ra.MS) + 78, "T": (w // old_ra.MS) + 75},
                    })); seq += 1
                p = tdp / f"b1123_w{idx}.tsv.zst"
                mf = write_zst_partition(p, rows, planned_start_ns=ws, planned_end_ns=we)
                parts.append((f"2026-11-23T00:{idx*15:02d}Z", p, mf))

            # Uninterrupted run (with parallel prefetch queue!)
            full_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource(parts, simulated_io_delay_s=0.005),
                out_dir=tdp / "full", enabled_checks=ALL_CHECKS,
                contract_specs={"BTC": {"price_tick": 0.1}},
                prefetch_size=3, download_workers=2, checkpoint_every=2,
            )

            # Interrupted after 2 partitions, then resumed
            part_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource(parts),
                out_dir=tdp / "resumed", enabled_checks=ALL_CHECKS,
                contract_specs={"BTC": {"price_tick": 0.1}},
                checkpoint_every=1, stop_after_partitions=2,
            )
            self.assertEqual(part_rep["status"], "checkpointed_partial")
            self.assertEqual(part_rep["partitions_scanned"], 2)

            resumed_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource(parts),
                out_dir=tdp / "resumed", enabled_checks=ALL_CHECKS,
                contract_specs={"BTC": {"price_tick": 0.1}},
                resume=True,
            )
            self.assertTrue(resumed_rep["verification_scope"]["resumed_from_checkpoint"])
            # Exact bit-for-bit equality across ALL checks & integrity
            self.assertEqual(full_rep["archive_integrity"], resumed_rep["archive_integrity"])
            self.assertEqual(full_rep["anomaly_summary"], resumed_rep["anomaly_summary"])
            self.assertEqual(full_rep["checks"], resumed_rep["checks"])

            # Cross-day stitching test (2026-11-23 -> 2026-11-24 with NO midnight snapshot until later!)
            # Day 1 ended with bids {90000.0..90000.3: 2.0}, asks {90000.1..90000.4: 2.0} and u_cur=140
            # Wait: bid/ask moved up so let's delete old asks on day 2 delta, then send matching snapshot!
            d2_rows = [
                (day2_s + 100 * old_ra.MS, 1000, "A", 1, seq, "DATA", {
                    "stream": "btcusdt@depth@100ms",
                    "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": u_cur + 1, "u": u_cur + 1, "pu": u_cur,
                             "E": (day2_s // old_ra.MS) + 98, "T": (day2_s // old_ra.MS) + 95,
                             "b": [["90000.3", "3.0"]], "a": [["90000.1", "0"], ["90000.2", "0"], ["90000.3", "0"]]},
                }),
                (day2_s + 200 * old_ra.MS, 2000, "A", 1, seq + 1, "META", {
                    "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                    "symbol": "BTCUSDT",
                    "snapshot": {"lastUpdateId": u_cur + 1, "E": (day2_s // old_ra.MS) + 198, "T": (day2_s // old_ra.MS) + 195,
                                 "bids": [["90000.3", "3.0"], ["90000.2", "2.0"], ["90000.1", "2.0"], ["90000.0", "2.0"]],
                                 "asks": [["90000.4", "2.0"]]},
                }),
            ]
            p_d2 = tdp / "b1124_w0.tsv.zst"
            mf_d2 = write_zst_partition(p_d2, d2_rows, planned_start_ns=day2_s, planned_end_ns=day2_s + 900 * old_ra.NS)
            d2_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-24",
                source=LocalPartitionSource([("2026-11-24T00:00Z", p_d2, mf_d2)]),
                out_dir=tdp / "d2", enabled_checks=DEFAULT_INCREMENTAL_CHECKS,
                contract_specs={"BTC": {"price_tick": 0.1}},
                seed_checkpoint_path=tdp / "full" / full_rep["artifacts"]["day_end_checkpoint"],
                allow_partial_seed_for_test=True,
            )
            st_btc = d2_rep["checks"]["switch_boundary"]["cross_day_stitching"]["BTC"]
            self.assertTrue(st_btc["seeded_from_prior_day"])
            self.assertTrue(st_btc["first_delta_chained"])
            self.assertEqual(st_btc["deltas_applied_before_first_snapshot"], 1)
            self.assertEqual(st_btc["chain_breaks_before_first_snapshot"], 0)
            self.assertTrue(st_btc["first_snapshot_book_diff"]["exact_top1_match"])
            self.assertTrue(st_btc["first_snapshot_book_diff"]["exact_top5_match"])
            self.assertEqual(st_btc["first_snapshot_book_diff"]["best_bid_diff_ticks"], 0.0)

            # Cross-exchange 1s price alignment test (normal + synthetic 10x multiplier anomaly)
            g_ref = load_mid_grid(tdp / "full" / full_rep["artifacts"]["mid_grid"])
            g_ok = json.loads(json.dumps(g_ref))
            g_ok["exchange"] = old_ra.GATE
            g_bad = json.loads(json.dumps(g_ref))
            g_bad["exchange"] = old_ra.BYBIT
            g_bad["symbols"]["BTC"]["mid_1s"] = [
                (v * 10.0 if v is not None else None) for v in g_bad["symbols"]["BTC"]["mid_1s"]
            ]
            align = align_day_grids("2026-11-23", {
                old_ra.BINANCE: g_ref, old_ra.GATE: g_ok, old_ra.BYBIT: g_bad
            })
            self.assertTrue(align["pairs"][old_ra.GATE]["BTC"]["unit_scale_ok"])
            self.assertAlmostEqual(align["pairs"][old_ra.GATE]["BTC"]["basis_bps_max"], 0.0, places=4)
            self.assertFalse(align["pairs"][old_ra.BYBIT]["BTC"]["unit_scale_ok"])
            self.assertEqual(len(align["anomalies"]), 1)

    def test_phase1_reuse_matrix_on_real_28_jsons(self) -> None:
        audit_dir = Path("reports/data_audit_20261123_20261129")
        if not (audit_dir / "raw_audits").is_dir():
            self.skipTest("28 raw audit JSONs not present in working tree")
        ev = analyze_existing_artifacts(audit_dir)
        self.assertEqual(ev["existing_audit_baseline"]["authoritative_json_count"], 28)
        self.assertEqual(ev["existing_audit_baseline"]["partitions_scanned"], 2688)
        for ex in old_ra.ALL_EXCHANGES:
            self.assertEqual(ev["phase1_verified_spec_stability"][ex]["economic_fields_changed_days"], [])
        matrix = build_reuse_matrix(ev)
        self.assertEqual(len(matrix), 8)
        self.assertEqual([m["item_id"] for m in matrix], [f"D0{i}" for i in range(1, 9)])

    def test_cli_local_mode_and_window_filter(self) -> None:
        from audit import cli

        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        rows = [
            (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                "time_ms": base_ms + 99, "channel": "futures.book_ticker", "event": "update",
                "result": {"s": "BTC_USDT", "t": base_ms + 98, "b": "90000.0", "B": "10", "a": "90000.1", "A": "10"},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            raw_dir = tdp / "raw"
            raw_dir.mkdir()
            dpath = raw_dir / "gate_0000.tsv.zst"
            mpath = raw_dir / "gate_0000.manifest.json"
            mf = write_zst_partition(dpath, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            mf["window_id"] = "2026-11-28T00:00Z"
            mpath.write_text(json.dumps(mf), encoding="utf-8")

            rc = cli.main([
                "--exchange", old_ra.GATE,
                "--date-utc", "2026-11-28",
                "--source-mode", "local",
                "--raw-dir", str(raw_dir),
                "--window-filter", "2026-11-28T00:00Z",
                "--checks", "cross_channel", "price_grid",
                "--out-dir", str(tdp / "out"),
            ])
            self.assertEqual(rc, 0)
            rep = json.loads((tdp / "out" / "audit_v2_gate_futures_2026-11-28.json").read_text(encoding="utf-8"))
            self.assertEqual(rep["archive_integrity"]["partitions_scanned"], 1)
            self.assertEqual(sorted(rep["checks"].keys()), ["cross_channel", "price_grid"])
            self.assertEqual(rep["resource_accounting"]["duplicate_partition_scans"], 0)
            self.assertGreater(rep["resource_accounting"]["bytes_downloaded_this_run"], 0)

    def test_malformed_json_line_isolated_does_not_abort_eof(self) -> None:
        """A single corrupted JSON line must NOT abort partition scanning before EOF."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        raw_lines = [
            f"{day_s + 100 * old_ra.MS}\t100\tA\t1\t1\tDATA\t"
            + json.dumps({"time_ms": base_ms + 99, "channel": "futures.book_ticker", "event": "update",
                          "result": {"s": "BTC_USDT", "t": base_ms + 98, "b": "90000.0", "B": "10", "a": "90000.1", "A": "10"}})
            + "\n",
            f"{day_s + 200 * old_ra.MS}\t200\tA\t1\t2\tDATA\t{{CORRUPT_JSON_TRUNCATED\n",
            f"{day_s + 300 * old_ra.MS}\t300\tA\t1\t3\tDATA\t"
            + json.dumps({"time_ms": base_ms + 299, "channel": "futures.book_ticker", "event": "update",
                          "result": {"s": "BTC_USDT", "t": base_ms + 298, "b": "90000.1", "B": "12", "a": "90000.2", "A": "12"}})
            + "\n",
        ]
        blob = "".join(raw_lines).encode("utf-8")
        comp = zstd.ZstdCompressor(level=3).compress(blob)
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            dpath = tdp / "corrupt_line.tsv.zst"
            dpath.write_bytes(comp)
            mf = {
                "boot_id": "boot1",
                "sha256": hashlib.sha256(comp).hexdigest(),
                "bytes": len(comp),
                "data_records": 3,
                "meta_records": 0,
                "first_rx_seq": 1,
                "last_rx_seq": 3,
                "planned_start_wall_ns": day_s,
                "planned_end_wall_ns": day_s + 900 * old_ra.NS,
            }
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", dpath, mf)]),
                out_dir=tdp / "out", enabled_checks=ALL_CHECKS,
            )
            self.assertEqual(rep["archive_integrity"]["json_parse_errors"], 1)
            self.assertEqual(rep["archive_integrity"]["total_data_lines"], 3)
            self.assertEqual(rep["checks"]["base_parity"]["symbols"]["BTC"]["channels"]["bbo"]["msg_count"], 2)
            self.assertEqual(rep["anomaly_summary"]["by_category"].get("core_stream.malformed_json_line"), 1)

    def test_cadence_compensated_bbo_vs_l2_avoids_false_positives_and_catches_ghost(self) -> None:
        """Fast 20ms price trend vs 100ms Binance L2 causes 0 false positives; true stale ghost >500ms IS caught."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        rows = []
        seq = 1
        # Snapshot at t=0ms: bid=100.0, ask=100.1
        rows.append((day_s + 1 * old_ra.MS, 10, "A", 1, seq, "META", {
            "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
            "symbol": "BTCUSDT",
            "snapshot": {"lastUpdateId": 100, "E": base_ms, "T": base_ms,
                         "bids": [["100.0", "5.0"]], "asks": [["100.1", "5.0"]]},
        })); seq += 1

        # Phase A: monotonic upward price trend every 20ms for 1s, while L2 updates every 100ms (normal cadence lag)
        u = 100
        last_l2_bid = 100.0
        for step in range(50):
            t_ms = 20 * (step + 1)
            bid = round(100.0 + step * 0.1, 1)
            ask = round(bid + 0.1, 1)
            rows.append((day_s + t_ms * old_ra.MS, t_ms * 1000, "A", 1, seq, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 1000 + step, "E": base_ms + t_ms,
                         "b": f"{bid:.1f}", "B": "5.0", "a": f"{ask:.1f}", "A": "5.0"},
            })); seq += 1
            if (step + 1) % 5 == 0:
                pu = u
                u += 1
                rows.append((day_s + (t_ms + 2) * old_ra.MS, (t_ms + 2) * 1000, "A", 1, seq, "DATA", {
                    "stream": "btcusdt@depth@100ms",
                    "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": pu, "u": u, "pu": pu,
                             "E": base_ms + t_ms, "T": base_ms + t_ms,
                             "b": [[f"{last_l2_bid:.1f}", "0.0"], [f"{bid:.1f}", "5.0"]],
                             "a": [[f"{round(last_l2_bid + 0.1, 1):.1f}", "0.0"], [f"{ask:.1f}", "5.0"]]},
                })); seq += 1
                last_l2_bid = bid

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p_clean = tdp / "trend_clean.tsv.zst"
            mf_clean = write_zst_partition(p_clean, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep_clean = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p_clean, mf_clean)]),
                out_dir=tdp / "out_clean", enabled_checks=["cross_channel"],
                contract_specs={"BTC": {"price_tick": 0.1}},
            )
            bvl_clean = rep_clean["checks"]["cross_channel"]["symbols"]["BTC"]["bbo_vs_l2"]
            self.assertEqual(bvl_clean["sustained_div_gt_1s"], 0)
            self.assertEqual(bvl_clean["ghost_cross_episodes"], 0)
            self.assertEqual(rep_clean["anomaly_summary"]["total_anomalies_counted"], 0)

            # Phase B: now append a genuine ghost level where BBO crashes 2.0 below L2 bid for 1.2s
            ghost_rows = list(rows)
            for k in range(12):
                t_ms = 2000 + k * 100
                ghost_rows.append((day_s + t_ms * old_ra.MS, t_ms * 1000, "A", 1, seq, "DATA", {
                    "stream": "btcusdt@bookTicker",
                    "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 2000 + k, "E": base_ms + t_ms,
                             "b": "101.0", "B": "5.0", "a": "101.1", "A": "5.0"},
                })); seq += 1
            p_ghost = tdp / "trend_ghost.tsv.zst"
            mf_ghost = write_zst_partition(p_ghost, ghost_rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep_ghost = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p_ghost, mf_ghost)]),
                out_dir=tdp / "out_ghost", enabled_checks=["cross_channel"],
                contract_specs={"BTC": {"price_tick": 0.1}},
            )
            bvl_ghost = rep_ghost["checks"]["cross_channel"]["symbols"]["BTC"]["bbo_vs_l2"]
            self.assertGreaterEqual(bvl_ghost["ghost_cross_episodes"], 1)
            self.assertGreaterEqual(
                rep_ghost["anomaly_summary"]["by_category"].get("cross_channel.ghost_level_bbo_l2_cross", 0), 1
            )

    def test_out_of_order_trade_id_no_false_gap_dup_conflict_and_rest_samples(self) -> None:
        """Out-of-order trade_id (100->95->101) must NOT create false gaps; dup_conflict & real gap (101->115) ARE caught."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        rows = [
            (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                "time_ms": base_ms + 100, "channel": "futures.trades", "event": "update",
                "result": [
                    {"id": 100, "contract": "ETH_USDT", "create_time_ms": base_ms + 90, "price": "2000.0", "size": "1.0"},
                    {"id": 95, "contract": "ETH_USDT", "create_time_ms": base_ms + 85, "price": "1999.5", "size": "1.0"},
                    {"id": 101, "contract": "ETH_USDT", "create_time_ms": base_ms + 92, "price": "2000.1", "size": "2.0"},
                    # Same id=101 with conflicting price -> dup_conflict!
                    {"id": 101, "contract": "ETH_USDT", "create_time_ms": base_ms + 92, "price": "2099.9", "size": "2.0"},
                    # Real gap: 101 -> 115 (13 missing slots)
                    {"id": 115, "contract": "ETH_USDT", "create_time_ms": base_ms + 99, "price": "2001.0", "size": "-3.0"},
                ],
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            dpath = tdp / "gate_ooo.tsv.zst"
            mf = write_zst_partition(dpath, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", dpath, mf)]),
                out_dir=tdp / "out", enabled_checks=["trade_integrity"],
            )
            eth = rep["checks"]["trade_integrity"]["symbols"]["ETH"]
            self.assertEqual(eth["id_continuity"]["id_non_monotonic"], 1)
            self.assertEqual(eth["id_continuity"]["id_gap_events"], 1)
            self.assertEqual(eth["id_continuity"]["id_gap_missing_slots"], 13)
            self.assertEqual(eth["dedup_summary"]["dup_conflict"], 1)
            self.assertEqual(rep["anomaly_summary"]["by_category"].get("trade_integrity.trade_dup_conflict"), 1)

            gap_lines = [
                json.loads(line)
                for line in (tdp / "out" / rep["artifacts"]["trade_gaps"]).read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            self.assertEqual(len(gap_lines), 1)
            self.assertEqual(gap_lines[0]["left_id"], 101)
            self.assertEqual(gap_lines[0]["right_id"], 115)
            self.assertEqual(gap_lines[0]["left_price"], 2000.1)
            self.assertEqual(gap_lines[0]["right_price"], 2001.0)

            sample_lines = [
                json.loads(line)
                for line in (tdp / "out" / rep["artifacts"]["rest_trade_samples"]).read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            self.assertGreaterEqual(len(sample_lines), 1)
            self.assertEqual(sample_lines[0]["group"], "control")

    def test_always_on_core_book_anomalies_without_base_parity(self) -> None:
        """Even when base_parity is OFF, crossed BBO/L2, chain breaks, and empty L2 sides are reported."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        rows = [
            # Crossed BBO
            (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 1, "E": base_ms + 99,
                         "b": "90005.0", "B": "1.0", "a": "90001.0", "A": "1.0"},
            }),
            # Crossed L2 snapshot
            (day_s + 200 * old_ra.MS, 200, "A", 1, 2, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 10, "E": base_ms + 195, "T": base_ms + 190,
                             "bids": [["90005.0", "1.0"]], "asks": [["90001.0", "1.0"]]},
            }),
            # Valid snapshot then delta wiping all bids (empty side)
            (day_s + 300 * old_ra.MS, 300, "A", 1, 3, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 20, "E": base_ms + 295, "T": base_ms + 290,
                             "bids": [["90000.0", "1.0"]], "asks": [["90001.0", "1.0"]]},
            }),
            (day_s + 400 * old_ra.MS, 400, "A", 1, 4, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 20, "u": 21, "pu": 20,
                         "E": base_ms + 395, "T": base_ms + 390,
                         "b": [["90000.0", "0.0"]], "a": []},
            }),
            # Chain break (pu=999 != 21)
            (day_s + 500 * old_ra.MS, 500, "A", 1, 5, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 1000, "u": 1001, "pu": 999,
                         "E": base_ms + 495, "T": base_ms + 490,
                         "b": [["90000.0", "1.0"]], "a": []},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            dpath = tdp / "core_anoms.tsv.zst"
            mf = write_zst_partition(dpath, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", dpath, mf)]),
                out_dir=tdp / "out", enabled_checks=["cross_channel"],  # NO base_parity!
            )
            cbi = rep["core_book_integrity"]["BTC"]
            self.assertEqual(cbi["bbo_crossed"], 1)
            self.assertEqual(cbi["l2_crossed"], 1)
            self.assertEqual(cbi["l2_depth_collapse"], 1)
            self.assertEqual(cbi["l2_chain_breaks"], 1)
            cats = rep["anomaly_summary"]["by_category"]
            self.assertEqual(cats.get("core_stream.bbo_crossed"), 1)
            self.assertEqual(cats.get("core_stream.l2_crossed"), 1)
            self.assertEqual(cats.get("core_stream.l2_empty_side"), 1)
            self.assertEqual(cats.get("core_stream.l2_chain_break"), 1)

    def test_bitget_rpi_touch_vs_inside_spread_and_hourly_profile(self) -> None:
        """Distinguish Bitget RPI fills at/through maker touch vs strictly inside spread."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        rows = [
            (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "books1", "instId": "SUIUSDT"},
                "action": "snapshot", "ts": base_ms + 98,
                "data": [{"b": [["2.000", "100"]], "a": [["2.004", "100"]], "ts": str(base_ms + 97), "seq": 1}],
            }),
            (day_s + 110 * old_ra.MS, 110, "A", 1, 2, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "books50", "instId": "SUIUSDT"},
                "action": "snapshot", "ts": base_ms + 108,
                "data": [{"b": [["2.000", "100"]], "a": [["2.004", "100"]], "ts": str(base_ms + 107), "seq": 1}],
            }),
            (day_s + 200 * old_ra.MS, 200, "A", 1, 3, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "publicTrade", "instId": "SUIUSDT"},
                "action": "update", "ts": base_ms + 198,
                "data": [
                    # Buy RPI strictly inside spread (2.002 < ask 2.004) -> NOT touching maker ask
                    {"T": str(base_ms + 195), "p": "2.002", "v": "10", "S": "buy", "i": "10", "isRPI": True},
                    # Buy RPI at ask touch (2.004 >= ask 2.004) -> WOULD falsely fill passive maker ask!
                    {"T": str(base_ms + 196), "p": "2.004", "v": "20", "S": "buy", "i": "11", "isRPI": True},
                    # Normal non-RPI trade
                    {"T": str(base_ms + 197), "p": "2.004", "v": "30", "S": "buy", "i": "12", "isRPI": False},
                ],
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            dpath = tdp / "bitget_rpi.tsv.zst"
            mf = write_zst_partition(dpath, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BITGET, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", dpath, mf)]),
                out_dir=tdp / "out", enabled_checks=["trade_integrity"],
                contract_specs={"SUI": {"price_tick": 0.001}},
            )
            sui_sp = rep["checks"]["trade_integrity"]["symbols"]["SUI"]["special_trades"]
            self.assertEqual(sui_sp["rpi_count"], 2)
            self.assertEqual(sui_sp["rpi_vs_bbo"]["inside_spread"], 1)
            self.assertEqual(sui_sp["rpi_vs_bbo"]["at_touch"], 1)
            self.assertEqual(sui_sp["rpi_touch_or_through_maker_count"], 1)
            self.assertAlmostEqual(sui_sp["rpi_touch_or_through_maker_notional_usdt"], 2.004 * 20, places=3)
            self.assertEqual(sui_sp["rpi_vs_l2"]["inside_spread"], 1)
            self.assertEqual(sui_sp["rpi_vs_l2"]["at_touch"], 1)
            self.assertAlmostEqual(sui_sp["hourly_rpi_pct"]["00"], 66.667, places=2)

    def test_cross_day_rx_seq_and_l2_switch_recovery_and_price_grid_masking(self) -> None:
        """Verify cross-day rx_seq continuity, planned L2 switch recovery, and chrony/spec masking in price_grid."""
        day1_s, day1_e = old_ra.day_bounds_ns("2026-11-23")
        day2_s, _ = old_ra.day_bounds_ns("2026-11-24")
        d1_rows = [
            (day1_e - 2000 * old_ra.MS, 100, "A", 1, 50, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 100, "E": (day1_e // old_ra.MS) - 2005, "T": (day1_e // old_ra.MS) - 2005,
                             "bids": [["90000.0", "1.0"]], "asks": [["90000.1", "1.0"]]},
            }),
            (day1_e - 1000 * old_ra.MS, 200, "A", 1, 51, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 100, "u": 101, "pu": 100,
                         "E": (day1_e // old_ra.MS) - 1005, "T": (day1_e // old_ra.MS) - 1005,
                         "b": [["90000.0", "2.0"]], "a": []},
            }),
        ]
        # Day 2 starts with rx_seq=52 (exact continuation of 51!), then planned SWITCH + new snapshot + masked BBOs
        d2_rows = [
            (day2_s + 100 * old_ra.MS, 300, "A", 1, 52, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 102, "u": 102, "pu": 101,
                         "E": (day2_s // old_ra.MS) + 98, "T": (day2_s // old_ra.MS) + 95,
                         "b": [["90000.0", "3.0"]], "a": []},
            }),
            # BBO at second 1 (inside chrony uncertified mask) -> should be masked out of price_grid
            (day2_s + 1200 * old_ra.MS, 400, "A", 1, 53, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 10, "E": (day2_s // old_ra.MS) + 1198,
                         "b": "90000.0", "B": "1.0", "a": "90000.1", "A": "1.0"},
            }),
            # BBO at second 5 (clean) -> kept in price_grid
            (day2_s + 5200 * old_ra.MS, 500, "A", 1, 54, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 11, "E": (day2_s // old_ra.MS) + 5198,
                         "b": "90000.0", "B": "1.0", "a": "90000.1", "A": "1.0"},
            }),
            # Planned SWITCH on binance_public -> triggers L2 switch recovery tracking
            (day2_s + 6000 * old_ra.MS, 600, "A", 1, 55, "META", {
                "event": "SWITCH", "endpoint": "binance_public", "planned": True, "reason": "planned_rotation",
            }),
            (day2_s + 6050 * old_ra.MS, 650, "B", 2, 56, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "B", "epoch": 2,
                "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 200, "E": (day2_s // old_ra.MS) + 6045, "T": (day2_s // old_ra.MS) + 6045,
                             "bids": [["90000.0", "3.0"]], "asks": [["90000.1", "1.0"]]},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p1 = tdp / "d1.tsv.zst"
            mf1 = write_zst_partition(p1, d1_rows, planned_start_ns=day1_e - 900 * old_ra.NS, planned_end_ns=day1_e)
            rep1 = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                out_dir=tdp / "d1", enabled_checks=DEFAULT_INCREMENTAL_CHECKS,
            )
            p2 = tdp / "d2.tsv.zst"
            mf2 = write_zst_partition(p2, d2_rows, planned_start_ns=day2_s, planned_end_ns=day2_s + 900 * old_ra.NS)
            rep2 = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-24",
                source=LocalPartitionSource([("2026-11-24T00:00Z", p2, mf2)]),
                out_dir=tdp / "d2", enabled_checks=DEFAULT_INCREMENTAL_CHECKS,
                chrony_info={"uncertified_intervals": [(day2_s + 1000 * old_ra.MS, day2_s + 3000 * old_ra.MS)]},
                seed_checkpoint_path=tdp / "d1" / rep1["artifacts"]["day_end_checkpoint"],
                allow_partial_seed_for_test=True,
            )
            sb = rep2["checks"]["switch_boundary"]
            self.assertTrue(sb["cross_day_stitching"]["__exchange_rx_seq__"]["cross_day_rx_seq_continuous"])
            self.assertEqual(sb["cross_day_stitching"]["__exchange_rx_seq__"]["cross_day_rx_seq_delta"], 0)
            self.assertEqual(sb["switch_windows_summary"]["planned_l2"]["count"], 1)
            snap_diff = sb["cross_day_stitching"]["BTC"]["first_snapshot_book_diff"]
            self.assertIsNotNone(snap_diff["snapshot_gap_since_last_stitched_delta_ms"])
            self.assertAlmostEqual(snap_diff["snapshot_gap_since_last_stitched_delta_ms"], 5950.0, places=1)

            grid = load_mid_grid(tdp / "d2" / rep2["artifacts"]["mid_grid"])
            self.assertIsNone(grid["symbols"]["BTC"]["mid_1s"][1])      # Masked by chrony uncertified
            self.assertIsNotNone(grid["symbols"]["BTC"]["mid_1s"][5])   # Clean bucket preserved

    def test_spec_diff_distinguishes_volatile_vs_target_economic_change(self) -> None:
        from audit.spec_diff import diff_spec_snapshots

        before = {
            "serverTime": 1764115200000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 1, "quantityPrecision": 3, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}]},
                {"symbol": "XYZUSDT", "status": "TRADING", "pricePrecision": 4},
            ],
        }
        after_volatile = {
            "serverTime": 1764137345000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 1, "quantityPrecision": 3, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}]},
                {"symbol": "XYZUSDT", "status": "SETTLING", "pricePrecision": 4},
            ],
        }
        d_vol = diff_spec_snapshots(old_ra.BINANCE, before, after_volatile)
        self.assertEqual(d_vol["target_symbols_any_changed"], 0)
        self.assertEqual(d_vol["target_symbols_economic_changed"], 0)
        self.assertIn("serverTime", d_vol["top_level_changed_keys"])
        self.assertEqual(d_vol["non_target_summary"]["changed_symbols_count"], 1)

        after_econ = {
            "serverTime": 1764137345000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 2, "quantityPrecision": 3, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]},
                {"symbol": "XYZUSDT", "status": "TRADING", "pricePrecision": 4},
            ],
        }
        d_econ = diff_spec_snapshots(old_ra.BINANCE, before, after_econ)
        self.assertEqual(d_econ["target_symbols_economic_changed"], 1)
        self.assertIn("pricePrecision", d_econ["target_symbols"]["BTC"]["economic_keys_changed"])

    def test_interval_overlap_union_merging_eliminates_double_counting(self) -> None:
        """Requirement 1: Merge overlapping intervals per category AND take union across all categories."""
        from audit.aggregator import compute_category_and_union_durations

        day_s, day_e = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        intervals = [
            # Same-category overlap in planned_rotation: [100, 200], [100, 350], [150, 400] -> union 300ms (naive 600ms)
            {"category": "continuity_unverified", "planned": True, "reason": "switch:planned_rotation",
             "start_wall_ns": day_s + 100 * ms, "end_wall_ns": day_s + 200 * ms},
            {"category": "depth_unavailable_planned", "planned": True, "reason": "planned_rotation",
             "start_wall_ns": day_s + 100 * ms, "end_wall_ns": day_s + 350 * ms},
            {"category": "continuity_unverified", "planned": True, "reason": "switch:planned_rotation",
             "start_wall_ns": day_s + 150 * ms, "end_wall_ns": day_s + 400 * ms},
            # Cross-category overlap: dual_conn_gap [1000, 2000] + depth_unavailable_unplanned [1000, 2500]
            # + continuity_unverified(unplanned) [2000, 2200] -> total union over [1000, 2500] is 1500ms (naive 2700ms)
            {"category": "dual_conn_gap", "planned": False, "reason": "ws_read_error",
             "start_wall_ns": day_s + 1000 * ms, "end_wall_ns": day_s + 2000 * ms},
            {"category": "depth_unavailable_unplanned", "planned": False, "reason": "gap_start:ws_read_error",
             "start_wall_ns": day_s + 1000 * ms, "end_wall_ns": day_s + 2500 * ms},
            {"category": "continuity_unverified", "planned": False, "reason": "post_gap_end_awaiting_frame",
             "start_wall_ns": day_s + 2000 * ms, "end_wall_ns": day_s + 2200 * ms},
        ]
        res = compute_category_and_union_durations(intervals, day_s, day_e)
        self.assertAlmostEqual(res["planned_rotation_ms"], 300.0, places=4)
        self.assertAlmostEqual(res["dual_conn_outage_ms"], 1000.0, places=4)
        self.assertAlmostEqual(res["book_unreconstructable_ms"], 1500.0, places=4)
        self.assertAlmostEqual(res["unplanned_continuity_unverified_ms"], 200.0, places=4)
        self.assertAlmostEqual(res["confirmed_missing_data_ms"], 0.0, places=4)
        # Total union = [100, 400] (300ms) + [1000, 2500] (1500ms) = 1800ms (naive sum was 3300ms -> 1500ms overlap eliminated)
        self.assertAlmostEqual(res["total_unavailable_ms_union"], 1800.0, places=4)
        self.assertAlmostEqual(res["naive_sum_before_merge_ms"], 3300.0, places=4)
        self.assertAlmostEqual(res["overlap_eliminated_ms"], 1500.0, places=4)

    def test_anomaly_5class_separates_post_failover_anchor_from_confirmed_missing_data(self) -> None:
        """Requirement 2: Short post_failover_fresh_anchor MUST be book_unreconstructable, NEVER confirmed_missing_data."""
        from audit.aggregator import classify_market_day_anomalies

        day_s, _ = old_ra.day_bounds_ns("2026-11-27")
        ms = old_ra.MS

        def _stub_audit(ex: str, l2_ivs: list[dict], local_loss: int = 0) -> dict:
            return {
                "exchange": ex, "date_utc": "2026-11-27",
                "archive_integrity": {
                    "complete_96_windows": True, "sha256_failures": [],
                    "decompress_failures": [], "manifest_mismatches": [],
                },
                "connection_summary": {
                    "switches_planned": 2, "switches_unplanned": 1,
                    "dual_gap_count": 0, "local_loss_events": local_loss,
                    "connection_events": [],
                },
                "chrony": {"passed": True, "uncertified_intervals": []},
                "symbols": {
                    "BTC": {
                        "channels": {
                            "bbo": {"detail_intervals": []},
                            "l2": {"detail_intervals": l2_ivs},
                            "trade": {"detail_intervals": []},
                        },
                        "l2_quality": {"chain_breaks": 0, "missing_anchor": 0},
                        "trade_quality": {"dup_conflict": 0},
                    }
                },
            }

        bin_a = _stub_audit(old_ra.BINANCE, [])
        # Case 1: 5.6ms post_failover_fresh_anchor -> book_unreconstructable (NOT confirmed_missing_data!)
        gate_anchor = _stub_audit(old_ra.GATE, [{
            "category": "depth_unavailable_unplanned", "planned": False,
            "reason": "post_failover_fresh_anchor",
            "start_wall_ns": day_s + 1000 * ms, "end_wall_ns": day_s + 1005_600_000,
        }])
        c1 = classify_market_day_anomalies(
            date_utc="2026-11-27", maker_ex=old_ra.GATE, symbol="BTC", bin_audit=bin_a, mak_audit=gate_anchor
        )
        self.assertEqual(c1["audit_anomaly_class"], "book_unreconstructable")
        self.assertFalse(c1["has_confirmed_missing_data"])
        self.assertFalse(c1["has_dual_conn_outage"])
        self.assertTrue(c1["has_book_unreconstructable"])
        self.assertAlmostEqual(c1["book_unreconstructable_ms"], 5.6, places=3)

        # Case 2: real dual_conn_gap -> dual_conn_outage
        gate_dual = _stub_audit(old_ra.GATE, [{
            "category": "dual_conn_gap", "planned": False, "reason": "ws_read_error",
            "start_wall_ns": day_s + 2000 * ms, "end_wall_ns": day_s + 3000 * ms,
        }])
        c2 = classify_market_day_anomalies(
            date_utc="2026-11-27", maker_ex=old_ra.GATE, symbol="BTC", bin_audit=bin_a, mak_audit=gate_dual
        )
        self.assertEqual(c2["audit_anomaly_class"], "dual_conn_outage")
        self.assertFalse(c2["has_confirmed_missing_data"])
        self.assertTrue(c2["has_dual_conn_outage"])

        # Case 3: real LOCAL_LOSS -> confirmed_missing_data
        gate_loss = _stub_audit(old_ra.GATE, [], local_loss=1)
        c3 = classify_market_day_anomalies(
            date_utc="2026-11-27", maker_ex=old_ra.GATE, symbol="BTC", bin_audit=bin_a, mak_audit=gate_loss
        )
        self.assertEqual(c3["audit_anomaly_class"], "confirmed_missing_data")
        self.assertTrue(c3["has_confirmed_missing_data"])

    def test_unified_reconciled_summary_md_csv_numeric_consistency(self) -> None:
        """Requirements 3 & 5: Auto-generated MD matches CSVs 100%, surfaces hidden 28-JSON metrics, and flags tampering."""
        from audit.aggregator import generate_unified_reconciled_summary, verify_markdown_csv_consistency

        raw_dir = Path("reports/data_audit_20261123_20261129/raw_audits")
        if not raw_dir.is_dir():
            self.skipTest("28 raw audit JSONs not present in working tree")
        with tempfile.TemporaryDirectory() as td:
            out_dir = Path(td)
            src = generate_unified_reconciled_summary(
                raw_audit_dir=raw_dir,
                out_dir=out_dir,
                legacy_report_dir=Path("reports/data_audit_20261123_20261129"),
            )
            self.assertEqual(verify_markdown_csv_consistency(out_dir), [])
            self.assertEqual(src["overall_totals"]["exchange_days_audited"], 28)
            self.assertEqual(src["hidden_metrics_totals"]["bbo_seq_regressions"], 6)
            self.assertEqual(src["hidden_metrics_totals"]["trade_rpi_count"], 199423)
            self.assertEqual(src["hidden_metrics_totals"]["trade_dup_handover"], 2713)
            self.assertEqual(src["hidden_metrics_totals"]["l2_missing_anchor"], 762643)
            self.assertEqual(src["connection_event_totals"]["legacy_misclassified_planned_standby"], 70)
            self.assertEqual(src["legacy_reconciliation"]["md_vs_csv_diff_count"], 4)

            # Tampering with a single metric in Markdown MUST fail consistency verification!
            md_path = out_dir / "audit_v2_reconciled_summary.md"
            md_path.write_text(
                md_path.read_text(encoding="utf-8").replace("| `bbo_seq_regressions` | 6 |", "| `bbo_seq_regressions` | 99 |"),
                encoding="utf-8",
            )
            tamper_errs = verify_markdown_csv_consistency(out_dir)
            self.assertEqual(len(tamper_errs), 1)
            self.assertIn("bbo_seq_regressions", tamper_errs[0])

    def test_spec_change_isolation_verifies_target_economic_fields_first(self) -> None:
        """Requirement 4: Never construct isolation intervals from raw hash diffs; scope strictly to changed targets."""
        from audit.spec_diff import evaluate_spec_change_isolation

        day_s, _ = old_ra.day_bounds_ns("2026-11-26")
        before = {
            "serverTime": 1764115200000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 1, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}]},
                {"symbol": "ETHUSDT", "status": "TRADING", "pricePrecision": 2, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]},
                {"symbol": "NON_TARGETUSDT", "status": "TRADING", "pricePrecision": 4},
            ],
        }
        after_hash_only = {
            "serverTime": 1764137345000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 1, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}]},
                {"symbol": "ETHUSDT", "status": "TRADING", "pricePrecision": 2, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]},
                {"symbol": "NON_TARGETUSDT", "status": "SETTLING", "pricePrecision": 4},
            ],
        }
        iso_none = evaluate_spec_change_isolation(
            old_ra.BINANCE, before, after_hash_only,
            observed_wall_ns=day_s + 22145 * old_ra.NS, isolation_half_window_ns=30 * old_ra.NS,
        )
        self.assertFalse(iso_none["isolation_required"])
        self.assertEqual(iso_none["affected_target_symbols"], [])
        self.assertEqual(iso_none["isolation_intervals_by_symbol"], {})

        # Real BTC economic change -> ONLY BTC affected, ETH unaffected
        after_btc_tick = {
            "serverTime": 1764137345000,
            "symbols": [
                {"symbol": "BTCUSDT", "status": "TRADING", "pricePrecision": 2, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]},
                {"symbol": "ETHUSDT", "status": "TRADING", "pricePrecision": 2, "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}]},
                {"symbol": "NON_TARGETUSDT", "status": "TRADING", "pricePrecision": 4},
            ],
        }
        iso_btc = evaluate_spec_change_isolation(
            old_ra.BINANCE, before, after_btc_tick,
            observed_wall_ns=day_s + 22145 * old_ra.NS, isolation_half_window_ns=30 * old_ra.NS,
        )
        self.assertTrue(iso_btc["isolation_required"])
        self.assertEqual(iso_btc["affected_target_symbols"], ["BTC"])
        self.assertEqual(list(iso_btc["isolation_intervals_by_symbol"].keys()), ["BTC"])

    def test_special_trade_flags_4state_never_merges_absent_and_explicit_false(self) -> None:
        """Requirement 6: Strictly separate absent, explicit_false, explicit_true, and invalid_value across venues."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        base_ms = day_s // old_ra.MS
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)

            # 1. Gate is_internal: 1 absent, 1 explicit_false, 1 explicit_true, 1 invalid_value (123)
            g_rows = [
                (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                    "time_ms": base_ms + 100, "channel": "futures.trades", "event": "update",
                    "result": [
                        {"id": 1, "contract": "BTC_USDT", "create_time_ms": base_ms + 90, "price": "90000", "size": "1"},
                        {"id": 2, "contract": "BTC_USDT", "create_time_ms": base_ms + 91, "price": "90000", "size": "1", "is_internal": False},
                        {"id": 3, "contract": "BTC_USDT", "create_time_ms": base_ms + 92, "price": "90000", "size": "1", "is_internal": True},
                        {"id": 4, "contract": "BTC_USDT", "create_time_ms": base_ms + 93, "price": "90000", "size": "1", "is_internal": 123},
                    ],
                }),
            ]
            gp = tdp / "gate_4s.tsv.zst"
            gmf = write_zst_partition(gp, g_rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            grep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", gp, gmf)]),
                out_dir=tdp / "gate_out", enabled_checks=["trade_integrity"],
            )
            g_f4 = grep["checks"]["trade_integrity"]["symbols"]["BTC"]["special_trades"]["flag_4state"]["is_internal"]
            self.assertEqual(g_f4, {"absent": 1, "explicit_false": 1, "explicit_true": 1, "invalid_value": 1})
            self.assertEqual(grep["anomaly_summary"]["by_category"].get("trade_integrity.invalid_special_flag_value"), 1)
            self.assertIn("is_internal", grep["checks"]["trade_integrity"]["protocol_flag_specs"])

            # 2. Bybit BT & RPI: test absent vs explicit_false vs explicit_true vs invalid_value
            y_rows = [
                (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                    "topic": "publicTrade.ETHUSDT", "type": "snapshot", "ts": base_ms + 100,
                    "data": [
                        {"T": base_ms + 90, "s": "ETHUSDT", "S": "Buy", "v": "1", "p": "3000", "i": "t1", "BT": False},
                        {"T": base_ms + 91, "s": "ETHUSDT", "S": "Buy", "v": "1", "p": "3000", "i": "t2", "BT": True, "RPI": False},
                        {"T": base_ms + 92, "s": "ETHUSDT", "S": "Sell", "v": "1", "p": "3000", "i": "t3", "RPI": True},
                        {"T": base_ms + 93, "s": "ETHUSDT", "S": "Sell", "v": "1", "p": "3000", "i": "t4", "BT": "bad", "RPI": "weird"},
                    ],
                }),
            ]
            yp = tdp / "bybit_4s.tsv.zst"
            ymf = write_zst_partition(yp, y_rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            yrep = run_exchange_day_audit(
                exchange=old_ra.BYBIT, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", yp, ymf)]),
                out_dir=tdp / "bybit_out", enabled_checks=["trade_integrity"],
            )
            y_f4 = yrep["checks"]["trade_integrity"]["symbols"]["ETH"]["special_trades"]["flag_4state"]
            self.assertEqual(y_f4["BT"], {"absent": 1, "explicit_false": 1, "explicit_true": 1, "invalid_value": 1})
            self.assertEqual(y_f4["RPI"], {"absent": 1, "explicit_false": 1, "explicit_true": 1, "invalid_value": 1})
            self.assertEqual(yrep["anomaly_summary"]["by_category"].get("trade_integrity.invalid_special_flag_value"), 1)

            # 3. Bitget isRPI: absent vs "no" vs "yes" vs invalid "maybe"
            b_rows = [
                (day_s + 100 * old_ra.MS, 100, "A", 1, 1, "DATA", {
                    "arg": {"instType": "USDT-FUTURES", "channel": "publicTrade", "instId": "SUIUSDT"},
                    "action": "update", "ts": base_ms + 100,
                    "data": [
                        {"T": str(base_ms + 90), "p": "2.0", "v": "10", "S": "buy", "i": "1"},
                        {"T": str(base_ms + 91), "p": "2.0", "v": "10", "S": "buy", "i": "2", "isRPI": "no"},
                        {"T": str(base_ms + 92), "p": "2.0", "v": "10", "S": "buy", "i": "3", "isRPI": "yes"},
                        {"T": str(base_ms + 93), "p": "2.0", "v": "10", "S": "buy", "i": "4", "isRPI": "maybe"},
                    ],
                }),
            ]
            bp = tdp / "bitget_4s.tsv.zst"
            bmf = write_zst_partition(bp, b_rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            brep = run_exchange_day_audit(
                exchange=old_ra.BITGET, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", bp, bmf)]),
                out_dir=tdp / "bitget_out", enabled_checks=["trade_integrity"],
            )
            b_f4 = brep["checks"]["trade_integrity"]["symbols"]["SUI"]["special_trades"]["flag_4state"]["isRPI"]
            self.assertEqual(b_f4, {"absent": 1, "explicit_false": 1, "explicit_true": 1, "invalid_value": 1})
            self.assertEqual(brep["anomaly_summary"]["by_category"].get("trade_integrity.invalid_special_flag_value"), 1)

    def test_deployed_collector_planned_rotation_event_classification(self) -> None:
        """Requirement 7: Classify all deployed collector (78f7a69a) planned rotation META events accurately."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        rows = [
            # Exact Rust causal_selector.rs payloads:
            # 1. SWITCH(reason="planned_rotation") — note NO "planned" key in actual Rust JSON!
            (day_s + 100 * ms, 100, "B", 1, 1, "META", {
                "event": "SWITCH", "endpoint": "gate_public", "from": "A", "to": "B",
                "reason": "planned_rotation", "symbol": "ALL", "trigger_fresh_anchor": True,
            }),
            # 2. DEPTH_UNAVAILABLE(planned=True, reason="planned_rotation")
            (day_s + 101 * ms, 101, "B", 1, 2, "META", {
                "event": "DEPTH_UNAVAILABLE", "endpoint": "gate_public", "symbol": "BTC_USDT",
                "planned": True, "reason": "planned_rotation",
            }),
            # 3. STANDBY_DISCONNECT(reason="cmd_reconnect: planned_rotation")
            (day_s + 105 * ms, 105, "A", 1, 3, "META", {
                "event": "STANDBY_DISCONNECT", "endpoint": "gate_public", "conn": "A",
                "reason": "cmd_reconnect: planned_rotation",
            }),
            # 4. STANDBY_DISCONNECT(reason="cmd_reconnect: planned_standby_rotation")
            (day_s + 200 * ms, 200, "A", 2, 4, "META", {
                "event": "STANDBY_DISCONNECT", "endpoint": "gate_public", "conn": "A",
                "reason": "cmd_reconnect: planned_standby_rotation",
            }),
            # 5. ROTATION_DEFERRED
            (day_s + 300 * ms, 300, "B", 1, 5, "META", {
                "event": "ROTATION_DEFERRED", "endpoint": "gate_public", "target": "B", "standby_state": "Resync",
            }),
            # 6. Unplanned SWITCH & STANDBY_DISCONNECT (must remain unplanned!)
            (day_s + 400 * ms, 400, "A", 2, 6, "META", {
                "event": "SWITCH", "endpoint": "gate_public", "from": "B", "to": "A",
                "reason": "ws_read_error: Connection reset without closing handshake",
            }),
            (day_s + 405 * ms, 405, "B", 1, 7, "META", {
                "event": "STANDBY_DISCONNECT", "endpoint": "gate_public", "conn": "B",
                "reason": "ws_read_error: Connection reset without closing handshake",
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "planned_events.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["switch_boundary"],
            )
            cls = rep["checks"]["switch_boundary"]["collector_event_classification"]
            self.assertEqual(cls["planned_events"], {
                "depth_unavailable_planned": 1,
                "planned_rotation_deferred": 1,
                "planned_rotation_switch": 1,
                "planned_standby_disconnect": 2,
            })
            self.assertEqual(cls["unplanned_events"], {
                "unplanned_standby_disconnect": 1,
                "unplanned_switch": 1,
            })

    def test_partial_day_price_grid_bounds_and_bitget_snowflake_switch_ids(self) -> None:
        """Regression test from real-data acceptance: price_grid stops at scan_end & Bitget snowflake IDs skip delta."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms
        rows = [
            (day_s + 100 * ms, 100, "A", 1, 1, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "books1", "instId": "BTCUSDT"},
                "action": "snapshot", "ts": base_ms + 98,
                "data": [{"b": [["90000.0", "1"]], "a": [["90000.1", "1"]], "ts": str(base_ms + 97), "seq": 1}],
            }),
            (day_s + 200 * ms, 200, "A", 1, 2, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "publicTrade", "instId": "BTCUSDT"},
                "action": "update", "ts": base_ms + 198,
                "data": [{"T": str(base_ms + 195), "p": "90000.0", "v": "0.1", "S": "buy", "i": "1509318950153601024", "isRPI": "no"}],
            }),
            (day_s + 5000 * ms, 5000, "B", 1, 3, "META", {
                "event": "SWITCH", "endpoint": "bitget_public", "from": "A", "to": "B", "reason": "planned_rotation",
            }),
            (day_s + 5050 * ms, 5050, "B", 1, 4, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "books1", "instId": "BTCUSDT"},
                "action": "snapshot", "ts": base_ms + 5048,
                "data": [{"b": [["90000.0", "1"]], "a": [["90000.1", "1"]], "ts": str(base_ms + 5047), "seq": 2}],
            }),
            (day_s + 6000 * ms, 6000, "B", 1, 5, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "publicTrade", "instId": "BTCUSDT"},
                "action": "update", "ts": base_ms + 5998,
                "data": [{"T": str(base_ms + 5995), "p": "90000.0", "v": "0.1", "S": "buy", "i": "1509318999999999999", "isRPI": "no"}],
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "bitget_partial.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BITGET, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["price_grid", "switch_boundary"],
            )
            # Only ~6 seconds scanned -> valid_seconds MUST be <= 7, NEVER 86399!
            self.assertLessEqual(rep["checks"]["price_grid"]["symbols"]["BTC"]["valid_seconds"], 7)
            pt = rep["checks"]["switch_boundary"]["switch_windows_summary"]["planned_trade"]
            self.assertEqual(pt["windows_with_trade_id_skip"], 0)
            self.assertEqual(pt["total_trade_id_skipped_slots"], 0)

    def test_review1_lossless_trade_gap_streaming_and_anomaly_truncation_disclosure(self) -> None:
        """Review Item 1: Zero silent truncation of trade gaps + per-partition streaming + explicit anomaly truncation disclosure."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms

        # Partition 1: 4 big jumps (>=10 slots -> also trigger trade_id_gap anomaly) + 6 small 2-slot jumps = 10 gaps
        # Partition 2: 4 big jumps + 6 small 2-slot jumps = 10 gaps -> total 20 trade gaps, 8 anomaly records
        def _mk_part_rows(start_id: int, start_seq: int, offset_s: int) -> list[tuple]:
            rows = []
            tid = start_id
            seq = start_seq
            t_ms = base_ms + offset_s * 1000
            rows.append((day_s + offset_s * old_ra.NS, seq, "A", 1, seq, "DATA", {
                "channel": "futures.trades", "event": "update", "time_ms": t_ms,
                "result": [{"contract": "ETH_USDT", "id": tid, "create_time_ms": t_ms - 5, "price": "3000.0", "size": 1}],
            }))
            for i in range(10):
                seq += 1
                jump = 12 if i < 4 else 3  # 11 missing slots (big) vs 2 missing slots (small)
                tid += jump
                t_ms += 100
                rows.append((day_s + offset_s * old_ra.NS + (i + 1) * 100 * ms, seq, "A", 1, seq, "DATA", {
                    "channel": "futures.trades", "event": "update", "time_ms": t_ms,
                    "result": [{"contract": "ETH_USDT", "id": tid, "create_time_ms": t_ms - 5, "price": "3000.0", "size": 1}],
                }))
            return rows

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p1 = tdp / "g_w0.tsv.zst"
            p2 = tdp / "g_w1.tsv.zst"
            mf1 = write_zst_partition(p1, _mk_part_rows(1000, 1, 10), planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            mf2 = write_zst_partition(p2, _mk_part_rows(2000, 100, 910), planned_start_ns=day_s + 900 * old_ra.NS, planned_end_ns=day_s + 1800 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p1, mf1), ("2026-11-28T00:15Z", p2, mf2)]),
                out_dir=tdp / "out", enabled_checks=["trade_integrity"],
                max_anomalies_per_category=3,
            )
            asum = rep["anomaly_summary"]
            # Ordinary anomaly cap=3 -> 9 big jumps (4 in p1 + 1 cross-part jump + 4 in p2) counted, 3 stored, 6 omitted!
            self.assertTrue(asum["any_category_truncated"])
            trunc = asum["truncated_categories"]["trade_integrity.trade_id_gap"]
            self.assertEqual(trunc["counted"], 9)
            self.assertEqual(trunc["stored"], 3)
            self.assertEqual(trunc["omitted"], 6)
            self.assertEqual(asum["total_omitted_records"], 6)
            # Trade gaps MUST NEVER be truncated: 10 + 1 cross-partition + 10 = 21 total gaps all preserved!
            self.assertFalse(asum["trade_gaps_truncated"])
            self.assertEqual(asum["trade_gaps_total_events"], 21)
            self.assertEqual(asum["trade_gaps_stored"], 21)
            self.assertEqual(asum["trade_gap_stream_partitions_flushed"], 2)
            self.assertEqual(asum["trade_gap_stream_events_total"], 21)

            gap_lines = (tdp / "out" / rep["artifacts"]["trade_gaps"]).read_text(encoding="utf-8").splitlines()
            ev_lines = (tdp / "out" / rep["artifacts"]["trade_gap_events"]).read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(gap_lines), 21)
            self.assertEqual(len(ev_lines), 21)

    def test_review2_late_trade_reconciliation_and_out_of_order_boundary_metadata(self) -> None:
        """Review Item 2: Distinguish transient vs late-reconciled vs final-missing gaps & prevent OOO boundary corruption."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms

        trades_seq = [
            (100, "3000.0", 1),   # initial max_id=100
            (105, "3005.0", 5),   # transient jump 100->105 (4 slots: 101..104)
            (101, "3001.0", 11),  # late arrival shrinks [101..104] -> [102..104], left becomes 101
            (102, "3002.0", 12),  # late arrival shrinks [102..104] -> [103..104], left becomes 102 (px=3002, qty=12)
            (108, "3008.0", 8),   # transient jump 105->108 (2 slots: 106..107)
            (106, "3006.0", 16),  # late arrival shrinks [106..107] -> [107..107]
            (107, "3007.0", 17),  # late arrival FULLY reconciles [106..107]!
            (95, "2995.0", 95),   # out-of-order old trade (<108, outside gaps): MUST NOT overwrite max_id_price (3008.0)!
            (120, "3020.0", 20),  # transient jump 108->120 (11 slots: 109..119); left MUST be id=108, px=3008.0, qty=8.0!
        ]
        rows = []
        for idx, (tid, px, sz) in enumerate(trades_seq, start=1):
            t_ms = base_ms + idx * 100
            rows.append((day_s + idx * 100 * ms, idx, "A", 1, idx, "DATA", {
                "channel": "futures.trades", "event": "update", "time_ms": t_ms,
                "result": [{"contract": "ETH_USDT", "id": tid, "create_time_ms": t_ms - 5, "price": px, "size": sz}],
            }))
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "g_reconcile.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["trade_integrity"],
            )
            ic = rep["checks"]["trade_integrity"]["symbols"]["ETH"]["id_continuity"]
            self.assertEqual(ic["transient_id_gap_events"], 3)
            self.assertEqual(ic["transient_id_missing_slots"], 17)
            self.assertEqual(ic["late_reconciled_slots"], 4)
            self.assertEqual(ic["late_fully_reconciled_events"], 1)
            self.assertEqual(ic["final_missing_gap_events"], 2)
            self.assertEqual(ic["final_missing_slots"], 13)

            gaps = [
                json.loads(ln)
                for ln in (tdp / "out" / rep["artifacts"]["trade_gaps"]).read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(gaps), 2)
            # First remaining gap: 102 -> 105 (2 slots: 103, 104) with updated left boundary from late trade 102!
            self.assertEqual((gaps[0]["left_id"], gaps[0]["right_id"], gaps[0]["missing_slots"]), (102, 105, 2))
            self.assertEqual((gaps[0]["left_price"], gaps[0]["left_qty"]), (3002.0, 12.0))
            self.assertEqual(gaps[0]["gap_status"], "final_missing")
            # Second remaining gap: 108 -> 120 (11 slots) with UNCORRUPTED left boundary from trade 108 (NOT trade 95!)
            self.assertEqual((gaps[1]["left_id"], gaps[1]["right_id"], gaps[1]["missing_slots"]), (108, 120, 11))
            self.assertEqual((gaps[1]["left_price"], gaps[1]["left_qty"]), (3008.0, 8.0))
            self.assertEqual((gaps[1]["right_price"], gaps[1]["right_qty"]), (3020.0, 20.0))

            evs = [
                json.loads(ln)
                for ln in (tdp / "out" / rep["artifacts"]["trade_gap_events"]).read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(sum(1 for e in evs if e["event_type"] == "transient_opened"), 3)
            self.assertEqual(sum(1 for e in evs if e["event_type"] == "late_reconciled"), 4)

    def test_review3_full_50_level_depth_bounds_and_ordered_snapshot_comparisons(self) -> None:
        """Review Item 3: Full 50-level depth bounds + all-snapshot full-depth comparisons respecting event order."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms

        bids_50 = [[f"{90000.0 - i * 0.5:.1f}", "10.0"] for i in range(50)]
        asks_50 = [[f"{90001.0 + i * 0.5:.1f}", "10.0"] for i in range(50)]
        rows = [
            # 1) Initial 50-level snapshot at seq=100
            (day_s + 100 * ms, 100, "A", 1, 1, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": base_ms + 98, "cts": base_ms + 95,
                "data": {"s": "BTCUSDT", "u": 100, "b": bids_50, "a": asks_50},
            }),
            # 2) Delta at seq=101 adds a 51st bid level (stale level beyond 50!) -> exceeds subscribed_depth=50
            (day_s + 200 * ms, 200, "A", 1, 2, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 198, "cts": base_ms + 195,
                "data": {"s": "BTCUSDT", "u": 101, "b": [["89900.0", "5.0"]], "a": []},
            }),
            # 3) Delta at seq=102 removes 51st level and modifies level-25 bid qty to 99.0
            (day_s + 300 * ms, 300, "A", 1, 3, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 298, "cts": base_ms + 295,
                "data": {"s": "BTCUSDT", "u": 102, "b": [["89900.0", "0"], [bids_50[24][0], "99.0"]], "a": []},
            }),
            # 4) Snapshot at EXACT same seq=102 where top-10 matches 100% but level-25 differs (10.0 vs 99.0)!
            (day_s + 310 * ms, 310, "A", 1, 4, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": base_ms + 300, "cts": base_ms + 295,
                "data": {"s": "BTCUSDT", "u": 102, "b": bids_50, "a": asks_50},
            }),
            # 5) Stale snapshot arriving out of order with OLDER seq=101 -> MUST be snapshot_older_than_book (no false mismatch!)
            (day_s + 320 * ms, 320, "A", 1, 5, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": base_ms + 310, "cts": base_ms + 195,
                "data": {"s": "BTCUSDT", "u": 101, "b": [["89999.0", "1.0"]], "a": [["90002.0", "1.0"]]},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "bybit_depth50.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BYBIT, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["cross_channel"],
                contract_specs={"BTC": {"price_tick": 0.5}},
            )
            cbi = rep["core_book_integrity"]["BTC"]
            self.assertEqual(cbi["subscribed_depth"], 50)
            self.assertEqual(cbi["l2_max_bid_levels"], 51)
            self.assertEqual(cbi["l2_exceeds_subscribed_depth"], 1)
            self.assertGreaterEqual(rep["anomaly_summary"]["by_category"].get("core_stream.l2_exceeds_subscribed_depth", 0), 1)

            sc = cbi["snapshot_comparisons"]
            self.assertEqual(sc["total_snapshots_checked"], 2)
            self.assertEqual(sc["by_comparability_status"].get("exact_same_seq"), 1)
            self.assertEqual(sc["by_comparability_status"].get("snapshot_older_than_book"), 1)
            self.assertEqual(sc["exact_same_seq_mismatch"], 1)
            self.assertEqual(rep["anomaly_summary"]["by_category"].get("core_stream.l2_exact_seq_snapshot_mismatch", 0), 1)
            exact_sample = [s for s in sc["samples"] if s["comparability_status"] == "exact_same_seq"][0]
            self.assertTrue(exact_sample["exact_top10_match"])
            self.assertFalse(exact_sample["exact_full_depth_match"])
            self.assertEqual(exact_sample["compared_depth_k"], 50)
            self.assertEqual(exact_sample["matched_bid_levels_of_k"], 49)

    def test_review4_cross_channel_top1_qty_dual_time_bases_coverage_and_boundaries(self) -> None:
        """Review Item 4: BBO vs L2 top-1 qty consistency, dual recv_time/event_time bases, coverage & boundary disclosure."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms
        rows = [
            # 1) Two L2 frames before BBO arrives -> skipped_bbo_invalid == 2
            (day_s + 100 * ms, 100, "A", 1, 1, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": base_ms + 98, "cts": base_ms + 95,
                "data": {"s": "BTCUSDT", "u": 1, "b": [["90000.0", "5.0"]], "a": [["90000.5", "4.0"]]},
            }),
            (day_s + 200 * ms, 200, "A", 1, 2, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 198, "cts": base_ms + 195,
                "data": {"s": "BTCUSDT", "u": 2, "b": [["90000.0", "5.0"]], "a": []},
            }),
            # 2) Matching BBO & L2 at same event time (cts=base+1000) with matching price AND qty
            (day_s + 1005 * ms, 1005, "A", 1, 3, "DATA", {
                "topic": "orderbook.1.BTCUSDT", "type": "snapshot", "ts": base_ms + 1002, "cts": base_ms + 1000,
                "data": {"s": "BTCUSDT", "u": 1, "b": [["90000.0", "5.0"]], "a": [["90000.5", "4.0"]]},
            }),
            (day_s + 1010 * ms, 1010, "A", 1, 4, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 1004, "cts": base_ms + 1002,
                "data": {"s": "BTCUSDT", "u": 3, "b": [["90000.0", "5.0"]], "a": []},
            }),
            # 3) Same top-1 price, but BBO bid qty jumps to 20.0 while L2 stays stale at 5.0 for 1.5s (>10% for >=1s!)
            (day_s + 2000 * ms, 2000, "A", 1, 5, "DATA", {
                "topic": "orderbook.1.BTCUSDT", "type": "delta", "ts": base_ms + 1998, "cts": base_ms + 1995,
                "data": {"s": "BTCUSDT", "u": 2, "b": [["90000.0", "20.0"]], "a": []},
            }),
            (day_s + 2500 * ms, 2500, "A", 1, 6, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 2498, "cts": base_ms + 2495,
                "data": {"s": "BTCUSDT", "u": 4, "b": [["89999.5", "2.0"]], "a": []},
            }),
            (day_s + 3600 * ms, 3600, "A", 1, 7, "DATA", {
                "topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": base_ms + 3598, "cts": base_ms + 3595,
                "data": {"s": "BTCUSDT", "u": 5, "b": [["90000.0", "20.0"]], "a": []},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "bybit_cc4.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BYBIT, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["cross_channel"],
                contract_specs={"BTC": {"price_tick": 0.5}},
            )
            cc = rep["checks"]["cross_channel"]
            self.assertIn("known_blind_spots", cc["detection_boundaries"])
            self.assertGreaterEqual(len(cc["detection_boundaries"]["known_blind_spots"]), 3)

            btc = cc["symbols"]["BTC"]
            cov = btc["valid_comparison_coverage"]
            self.assertEqual(cov["l2_total_frames_seen"], 5)
            self.assertEqual(cov["l2_frames_skipped_bbo_invalid"], 2)
            self.assertEqual(cov["l2_frames_compared"], 3)
            self.assertAlmostEqual(cov["l2_comparison_frame_coverage_ratio"], 0.6, places=4)
            self.assertEqual(cov["compared_valid_seconds"], 3)

            qty_c = btc["bbo_vs_l2"]["top1_qty_consistency"]
            self.assertEqual(qty_c["both_qty_compared_when_px_match"], 3)
            self.assertEqual(qty_c["sustained_top1_qty_div_gt_1s"], 1)
            self.assertGreaterEqual(
                rep["anomaly_summary"]["by_category"].get("cross_channel.sustained_bbo_l2_top1_qty_divergence", 0), 1
            )

            et = btc["event_time_bbo_vs_l2"]
            self.assertEqual(et["comparison_basis"], "event_time")
            self.assertGreaterEqual(et["compared_total"], 1)
            self.assertEqual(et["exact_both_px_match_ratio"], 1.0)
            self.assertEqual(et["both_qty_exact_match_ratio"], 1.0)

    def test_review5_checkpoint_version_binding_and_strict_cross_day_seed_validation(self) -> None:
        """Review Item 5: Checkpoint binds code/input/specs/digests; cross-day seed enforces adjacency, 96-window completeness, book validity, & rx_seq continuity."""
        from audit.checkpoint import load_checkpoint, save_checkpoint

        day1_s, day1_e = old_ra.day_bounds_ns("2026-11-23")
        day2_s, _ = old_ra.day_bounds_ns("2026-11-24")
        ms = old_ra.MS

        d1_rows = [
            (day1_e - 10 * old_ra.NS, 100, "A", 1, 10, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1,
                "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 100, "E": (day1_e // ms) - 10000, "T": (day1_e // ms) - 10000,
                             "bids": [["90000.0", "2.0"]], "asks": [["90000.1", "2.0"]]},
            }),
        ]
        d2_rows_gap = [
            # Discontinuous rx_seq: 10 -> 25 (delta=14) MUST immediately revoke seed!
            (day2_s + 100 * ms, 200, "A", 1, 25, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 101, "u": 101, "pu": 100,
                         "E": (day2_s // ms) + 98, "T": (day2_s // ms) + 95,
                         "b": [["90000.0", "3.0"]], "a": []},
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p1 = tdp / "d1.tsv.zst"
            p2 = tdp / "d2.tsv.zst"
            mf1 = write_zst_partition(p1, d1_rows, planned_start_ns=day1_e - 900 * old_ra.NS, planned_end_ns=day1_e)
            mf2 = write_zst_partition(p2, d2_rows_gap, planned_start_ns=day2_s, planned_end_ns=day2_s + 900 * old_ra.NS)

            # 1) Checkpoint provenance binding tests
            part_rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                out_dir=tdp / "ckpt_test", enabled_checks=["cross_channel"],
                contract_specs={"BTC": {"price_tick": 0.1}},
                input_version={"archive": "v1"}, code_version="sha_v1",
                stop_after_partitions=1,
            )
            self.assertEqual(part_rep["status"], "checkpointed_partial")
            ckpt_p = Path(part_rep["checkpoint_path"])
            # Mismatched code_version -> ValueError
            with self.assertRaises(ValueError):
                run_exchange_day_audit(
                    exchange=old_ra.BINANCE, date_utc="2026-11-23",
                    source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                    out_dir=tdp / "ckpt_test", enabled_checks=["cross_channel"],
                    contract_specs={"BTC": {"price_tick": 0.1}},
                    input_version={"archive": "v1"}, code_version="sha_v2",
                    checkpoint_path=ckpt_p, resume=True,
                )
            # Mismatched input_version -> ValueError
            with self.assertRaises(ValueError):
                run_exchange_day_audit(
                    exchange=old_ra.BINANCE, date_utc="2026-11-23",
                    source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                    out_dir=tdp / "ckpt_test", enabled_checks=["cross_channel"],
                    contract_specs={"BTC": {"price_tick": 0.1}},
                    input_version={"archive": "v2"}, code_version="sha_v1",
                    checkpoint_path=ckpt_p, resume=True,
                )
            # Mismatched contract_specs -> ValueError
            with self.assertRaises(ValueError):
                run_exchange_day_audit(
                    exchange=old_ra.BINANCE, date_utc="2026-11-23",
                    source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                    out_dir=tdp / "ckpt_test", enabled_checks=["cross_channel"],
                    contract_specs={"BTC": {"price_tick": 0.5}},
                    input_version={"archive": "v1"}, code_version="sha_v1",
                    checkpoint_path=ckpt_p, resume=True,
                )

            # 2) Strict cross-day seed rejection tests
            d1_full = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-23",
                source=LocalPartitionSource([("2026-11-23T23:45Z", p1, mf1)]),
                out_dir=tdp / "d1", enabled_checks=["switch_boundary"],
                contract_specs={"BTC": {"price_tick": 0.1}},
            )
            seed_path = tdp / "d1" / d1_full["artifacts"]["day_end_checkpoint"]

            # 2a) Incomplete prior day (<96 windows) rejected by default!
            d2_rej_partial = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-24",
                source=LocalPartitionSource([("2026-11-24T00:00Z", p2, mf2)]),
                out_dir=tdp / "d2_rej_partial", enabled_checks=["switch_boundary"],
                contract_specs={"BTC": {"price_tick": 0.1}},
                seed_checkpoint_path=seed_path,
            )
            self.assertFalse(d2_rej_partial["cross_day_seed_validation"]["accepted"])
            self.assertFalse(d2_rej_partial["checks"]["switch_boundary"]["cross_day_stitching"]["BTC"]["seeded_from_prior_day"])
            self.assertEqual(d2_rej_partial["anomaly_summary"]["by_category"].get("core_stream.cross_day_seed_rejected"), 1)

            # 2b) Non-adjacent date (2026-11-23 -> 2026-11-25) rejected even when marked complete_96_windows!
            seed_96 = load_checkpoint(seed_path)
            seed_96["complete_96_windows"] = True
            seed_96_path = tdp / "seed_96.json.gz"
            save_checkpoint(seed_96_path, seed_96)
            d3_nonadj = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-25",
                source=LocalPartitionSource([("2026-11-25T00:00Z", p2, mf2)]),
                out_dir=tdp / "d3_nonadj", enabled_checks=["switch_boundary"],
                contract_specs={"BTC": {"price_tick": 0.1}},
                seed_checkpoint_path=seed_96_path,
            )
            self.assertFalse(d3_nonadj["cross_day_seed_validation"]["accepted"])
            self.assertTrue(any("non_adjacent_date" in e for e in d3_nonadj["cross_day_seed_validation"]["errors"]))

            # 2c) Valid complete adjacent seed, BUT Day D+1 rx_seq jumps 10 -> 25 -> revoked at stream start!
            d2_revoked = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-24",
                source=LocalPartitionSource([("2026-11-24T00:00Z", p2, mf2)]),
                out_dir=tdp / "d2_revoked", enabled_checks=["switch_boundary"],
                contract_specs={"BTC": {"price_tick": 0.1}},
                seed_checkpoint_path=seed_96_path,
            )
            self.assertTrue(d2_revoked["cross_day_seed_validation"]["revoked_at_stream_start"])
            self.assertIn("BTC", d2_revoked["cross_day_seed_validation"]["revoked_symbols"])
            self.assertFalse(d2_revoked["checks"]["switch_boundary"]["cross_day_stitching"]["__exchange_rx_seq__"]["cross_day_rx_seq_continuous"])
            self.assertEqual(d2_revoked["anomaly_summary"]["by_category"].get("core_stream.cross_day_seed_revoked"), 1)
            # Because seed was revoked before delta u=101, delta was NOT applied to a trusted seeded book!
            self.assertEqual(d2_revoked["checks"]["switch_boundary"]["cross_day_stitching"]["BTC"]["deltas_applied_before_first_snapshot"], 0)

    def test_review6_full_day_mode_requires_96_unique_windows(self) -> None:
        """Review Item 6: full_day_mode=True MUST reject partial subset even if 100% of discovered partitions were scanned."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms
        r0 = [(day_s + 100 * ms, 100, "A", 1, 1, "DATA", {
            "channel": "futures.book_ticker", "event": "update", "time_ms": base_ms + 98,
            "result": {"s": "BTC_USDT", "b": "90000.0", "B": "1", "a": "90000.1", "A": "1", "t": base_ms + 95},
        })]
        r1 = [(day_s + 900 * old_ra.NS + 100 * ms, 200, "A", 1, 2, "DATA", {
            "channel": "futures.book_ticker", "event": "update", "time_ms": base_ms + 900098,
            "result": {"s": "BTC_USDT", "b": "90000.0", "B": "1", "a": "90000.1", "A": "1", "t": base_ms + 900095},
        })]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p0, p1 = tdp / "w0.tsv.zst", tdp / "w1.tsv.zst"
            mf0 = write_zst_partition(p0, r0, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            mf1 = write_zst_partition(p1, r1, planned_start_ns=day_s + 900 * old_ra.NS, planned_end_ns=day_s + 1800 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.GATE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p0, mf0), ("2026-11-28T00:15Z", p1, mf1)]),
                out_dir=tdp / "out", enabled_checks=["cross_channel"],
                full_day_mode=True,
            )
            ai = rep["archive_integrity"]
            self.assertTrue(ai["complete_source_windows"])      # 2/2 discovered scanned
            self.assertFalse(ai["complete_96_windows"])         # MUST NOT claim complete UTC day!
            self.assertFalse(ai["covers_full_utc_day_bounds"])
            self.assertEqual(len(ai["missing_full_day_windows"]), 94)
            self.assertEqual(rep["status"], "incomplete_day")
            self.assertEqual(rep["anomaly_summary"]["by_category"].get("core_stream.incomplete_full_day"), 1)

    def test_review7_binance_aggtrade_fl_integrity(self) -> None:
        """Review Item 7: Binance aggTrade raw first/last trade ID (f..l) continuity, overlap, and range validity."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms
        agg_events = [
            (1, 100, 102),  # 3 raw trades
            (2, 103, 105),  # contiguous (+3 raw)
            (3, 110, 112),  # raw gap 106..109 (4 missing raw IDs) (+3 raw)
            (4, 111, 115),  # overlaps 111..112 (+5 raw)
            (5, 120, 118),  # invalid f > l!
        ]
        rows = []
        for idx, (aid, fid, lid) in enumerate(agg_events, start=1):
            t_ms = base_ms + idx * 100
            rows.append((day_s + idx * 100 * ms, idx, "A", 1, idx, "DATA", {
                "stream": "btcusdt@aggTrade",
                "data": {"e": "aggTrade", "s": "BTCUSDT", "a": aid, "f": fid, "l": lid,
                         "p": "90000.0", "q": "0.1", "m": False, "E": t_ms - 2, "T": t_ms - 5},
            }))
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            p = tdp / "bin_fl.tsv.zst"
            mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
            rep = run_exchange_day_audit(
                exchange=old_ra.BINANCE, date_utc="2026-11-28",
                source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                out_dir=tdp / "out", enabled_checks=["trade_integrity"],
            )
            fl = rep["checks"]["trade_integrity"]["symbols"]["BTC"]["id_continuity"]["binance_agg_fl_integrity"]
            self.assertEqual(fl["agg_fl_checked_count"], 4)
            self.assertEqual(fl["agg_raw_trades_total"], 14)
            self.assertEqual(fl["agg_fl_invalid_ranges"], 1)
            self.assertEqual(fl["agg_fl_overlaps"], 1)
            self.assertEqual(fl["agg_fl_gap_events"], 1)
            self.assertEqual(fl["agg_fl_missing_raw_ids"], 4)
            cats = rep["anomaly_summary"]["by_category"]
            self.assertEqual(cats.get("trade_integrity.agg_fl_raw_id_gap"), 1)
            self.assertEqual(cats.get("trade_integrity.agg_fl_overlap"), 1)
            self.assertEqual(cats.get("trade_integrity.agg_fl_invalid_range"), 1)
            gaps = [
                json.loads(ln)
                for ln in (tdp / "out" / rep["artifacts"]["trade_gaps"]).read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(gaps), 1)
            self.assertEqual(gaps[0]["id_kind"], "agg_raw_fl_id")
            self.assertEqual((gaps[0]["left_id"], gaps[0]["right_id"], gaps[0]["missing_slots"]), (105, 110, 4))

    def test_review8_bybit_bitget_completeness_protocol_forbids_sampling_full_day_claim(self) -> None:
        """Review Item 8: Non-sequential venues (Bybit/Bitget) explicitly forbid claiming full-day completeness from sampling alone."""
        day_s, _ = old_ra.day_bounds_ns("2026-11-28")
        ms = old_ra.MS
        base_ms = day_s // ms
        bybit_rows = [
            (day_s + 100 * ms, 100, "B", 1, 1, "META", {"event": "SWITCH", "endpoint": "bybit_public", "from": "A", "to": "B", "reason": "planned_rotation"}),
            (day_s + 150 * ms, 150, "B", 1, 2, "DATA", {
                "topic": "publicTrade.BTCUSDT", "ts": base_ms + 148,
                "data": [{"T": base_ms + 145, "s": "BTCUSDT", "S": "Buy", "v": "0.1", "p": "90000.0", "i": "uuid-abc-1", "BT": False, "RPI": False}],
            }),
        ]
        bitget_rows = [
            (day_s + 100 * ms, 100, "B", 1, 1, "META", {"event": "SWITCH", "endpoint": "bitget_public", "from": "A", "to": "B", "reason": "planned_rotation"}),
            (day_s + 150 * ms, 150, "B", 1, 2, "DATA", {
                "arg": {"instType": "USDT-FUTURES", "channel": "publicTrade", "instId": "BTCUSDT"},
                "action": "update", "ts": base_ms + 148,
                "data": [{"T": str(base_ms + 145), "p": "90000.0", "v": "0.1", "S": "buy", "i": "1509318950153601024", "isRPI": "no"}],
            }),
        ]
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            for ex, rows in ((old_ra.BYBIT, bybit_rows), (old_ra.BITGET, bitget_rows)):
                p = tdp / f"{ex}.tsv.zst"
                mf = write_zst_partition(p, rows, planned_start_ns=day_s, planned_end_ns=day_s + 900 * old_ra.NS)
                rep = run_exchange_day_audit(
                    exchange=ex, date_utc="2026-11-28",
                    source=LocalPartitionSource([("2026-11-28T00:00Z", p, mf)]),
                    out_dir=tdp / ex, enabled_checks=["trade_integrity"],
                )
                proto = rep["checks"]["trade_integrity"]["venue_completeness_verification_protocol"]
                self.assertEqual(proto["exchange"], ex)
                self.assertFalse(proto["exact_integer_id_venue"])
                self.assertFalse(proto["sampling_proves_full_day_completeness"])
                self.assertTrue(len(proto["required_coverage_disclosure_fields"]) >= 4)

    def test_review9_reconciled_summary_discloses_gate_official_719_missing_trades_separately(self) -> None:
        """Review Item 9: Legacy confirmed_missing_data=0 MUST be disclosed separately from Gate official 719 missing trades."""
        from audit.aggregator import verify_markdown_csv_consistency

        rec_dir = Path(__file__).resolve().parents[2] / "audit" / "reports" / "reconciled_v2"
        src = json.loads((rec_dir / "audit_v2_reconciled_summary_source.json").read_text(encoding="utf-8"))
        md = (rec_dir / "audit_v2_reconciled_summary.md").read_text(encoding="utf-8")

        self.assertEqual(src["anomaly_class_counts"].get("confirmed_missing_data", 0), 0)
        ext = src["external_trade_loss_disclosure"]
        self.assertFalse(ext["legacy_confirmed_missing_data_implies_zero_exchange_trade_loss"])
        self.assertEqual(ext["gate_official_crosscheck"]["official_missing_trades_confirmed"], 719)
        self.assertEqual(ext["gate_official_crosscheck"]["gap_windows_both_boundaries"], 10)
        self.assertIn("`719` 笔官方真实成交", md)
        self.assertIn("confirmed_missing_data=0", md)
        self.assertEqual(verify_markdown_csv_consistency(rec_dir), [])

    def test_scheduler_resource_planner_kaggle_vs_low_mem_vs_low_disk(self) -> None:
        """Scheduler adapts exchange_workers, prefetch_size & download_workers to Kaggle CPU/RAM/disk caps."""
        from audit.scheduler import HostResources, plan_execution_resources

        # 1) Standard Kaggle 4-vCPU / 28 GiB RAM / 20 GiB disk -> 4 exchange processes saturate all 4 cores!
        kaggle_host = HostResources(
            cpu_count_logical=4, cpu_affinity_count=4, cgroup_cpu_quota=4.0, effective_cpus=4,
            mem_total_gib=30.0, mem_available_gib=28.0, cgroup_mem_limit_gib=30.0, cgroup_mem_current_gib=1.0,
            effective_mem_available_gib=28.0, stage_disk_free_gib=20.0, out_disk_free_gib=19.5, is_kaggle=True,
        )
        p_kag = plan_execution_resources(old_ra.ALL_EXCHANGES, host=kaggle_host)
        self.assertEqual(p_kag.exchange_order, [old_ra.BINANCE, old_ra.BITGET, old_ra.BYBIT, old_ra.GATE])
        self.assertEqual(p_kag.exchange_workers, 4)
        self.assertEqual(p_kag.prefetch_size, 4)
        self.assertEqual(p_kag.download_workers, 2)
        self.assertEqual(p_kag.total_download_threads, 8)
        self.assertLess(p_kag.estimated_peak_ram_gib, 15.0)
        self.assertLess(p_kag.estimated_peak_stage_disk_gib, 4.0)

        # 2) Low-memory container (8 vCPUs, only 3.8 GiB RAM) -> MUST scale down to 1 worker to prevent OOM!
        low_mem = HostResources(
            cpu_count_logical=8, cpu_affinity_count=8, cgroup_cpu_quota=None, effective_cpus=8,
            mem_total_gib=32.0, mem_available_gib=24.0, cgroup_mem_limit_gib=4.0, cgroup_mem_current_gib=0.2,
            effective_mem_available_gib=3.8, stage_disk_free_gib=40.0, out_disk_free_gib=40.0, is_kaggle=False,
        )
        p_mem = plan_execution_resources(old_ra.ALL_EXCHANGES, host=low_mem)
        self.assertEqual(p_mem.exchange_workers, 1)
        self.assertEqual(p_mem.limiting_factor, "memory")
        # Even if caller requests 4 workers, safety cap enforces 1 to prevent OOM
        p_mem_req = plan_execution_resources(old_ra.ALL_EXCHANGES, host=low_mem, requested_exchange_workers=4)
        self.assertEqual(p_mem_req.exchange_workers, 1)

        # 3) Tight staging disk (2.3 GiB free, 2.0 GiB reserve -> 0.3 GiB usable) -> 1 worker & bounded prefetch<=2
        low_disk = HostResources(
            cpu_count_logical=8, cpu_affinity_count=8, cgroup_cpu_quota=None, effective_cpus=8,
            mem_total_gib=32.0, mem_available_gib=28.0, cgroup_mem_limit_gib=None, cgroup_mem_current_gib=None,
            effective_mem_available_gib=28.0, stage_disk_free_gib=2.3, out_disk_free_gib=20.0, is_kaggle=True,
        )
        p_disk = plan_execution_resources(old_ra.ALL_EXCHANGES, host=low_disk)
        self.assertEqual(p_disk.exchange_workers, 1)
        self.assertLessEqual(p_disk.prefetch_size, 2)
        self.assertEqual(p_disk.limiting_factor, "disk")

    def test_scheduler_multiprocess_per_exchange_chronological_and_cross_day_seed_passing(self) -> None:
        """ProcessPoolExecutor allocates 1 process per exchange, keeps D->D+1 order, passes cross-day seed, aligns grids & supports resume."""
        from audit.scheduler import HostResources, run_multi_exchange_audit

        day1_s, day1_e = old_ra.day_bounds_ns("2026-11-23")
        day2_s, _ = old_ra.day_bounds_ns("2026-11-24")
        ms = old_ra.MS

        # Binance Day 1 (ends with anchored book u=100, rx_seq=10) & Day 2 (continuous rx_seq=11, delta u=101, snapshot u=101)
        bin_d1 = [
            (day1_e - 10 * old_ra.NS, 100, "A", 1, 9, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 1, "b": "90000.0", "B": "2.0", "a": "90000.2", "A": "2.0", "E": (day1_e // ms) - 10002},
            }),
            (day1_e - 9 * old_ra.NS, 200, "A", 1, 10, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1, "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 100, "E": (day1_e // ms) - 9000, "T": (day1_e // ms) - 9000,
                             "bids": [["90000.0", "2.0"]], "asks": [["90000.2", "2.0"]]},
            }),
        ]
        bin_d2 = [
            (day2_s + 100 * ms, 300, "A", 1, 11, "DATA", {
                "stream": "btcusdt@depth@100ms",
                "data": {"e": "depthUpdate", "s": "BTCUSDT", "U": 101, "u": 101, "pu": 100,
                         "E": (day2_s // ms) + 98, "T": (day2_s // ms) + 95,
                         "b": [["90000.1", "3.0"]], "a": []},
            }),
            (day2_s + 200 * ms, 400, "A", 1, 12, "DATA", {
                "stream": "btcusdt@bookTicker",
                "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 2, "b": "90000.1", "B": "3.0", "a": "90000.2", "A": "2.0", "E": (day2_s // ms) + 198},
            }),
            (day2_s + 300 * ms, 500, "A", 1, 13, "META", {
                "event": "REST_SNAPSHOT_ANCHOR", "endpoint": "binance_public", "conn_id": "A", "epoch": 1, "symbol": "BTCUSDT",
                "snapshot": {"lastUpdateId": 101, "E": (day2_s // ms) + 298, "T": (day2_s // ms) + 295,
                             "bids": [["90000.1", "3.0"], ["90000.0", "2.0"]], "asks": [["90000.2", "2.0"]]},
            }),
        ]

        # Gate Day 1 & Day 2 matching prices
        gate_d1 = [
            (day1_e - 10 * old_ra.NS, 100, "A", 1, 1, "DATA", {
                "channel": "futures.book_ticker", "event": "update", "time_ms": (day1_e // ms) - 10000,
                "result": {"s": "BTC_USDT", "b": "90000.0", "B": "2", "a": "90000.2", "A": "2", "t": (day1_e // ms) - 10002},
            }),
            (day1_e - 9 * old_ra.NS, 200, "A", 1, 2, "DATA", {
                "channel": "futures.obu", "event": "update", "time_ms": (day1_e // ms) - 9000,
                "result": {"s": "ob.BTC_USDT.50", "t": (day1_e // ms) - 9002, "full": True, "u": 50,
                           "b": [["90000.0", "2"]], "a": [["90000.2", "2"]]},
            }),
        ]
        gate_d2 = [
            (day2_s + 100 * ms, 300, "A", 1, 3, "DATA", {
                "channel": "futures.book_ticker", "event": "update", "time_ms": (day2_s // ms) + 100,
                "result": {"s": "BTC_USDT", "b": "90000.1", "B": "3", "a": "90000.2", "A": "2", "t": (day2_s // ms) + 98},
            }),
            (day2_s + 200 * ms, 400, "A", 1, 4, "DATA", {
                "channel": "futures.obu", "event": "update", "time_ms": (day2_s // ms) + 200,
                "result": {"s": "ob.BTC_USDT.50", "t": (day2_s // ms) + 198, "full": True, "u": 51,
                           "b": [["90000.1", "3"]], "a": [["90000.2", "2"]]},
            }),
        ]

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            local_parts: dict[str, dict[str, list[tuple[str, Path, Path]]]] = {old_ra.BINANCE: {}, old_ra.GATE: {}}
            for ex, dt, rows, ps, pe, wid in (
                (old_ra.BINANCE, "2026-11-23", bin_d1, day1_e - 900 * old_ra.NS, day1_e, "2026-11-23T23:45Z"),
                (old_ra.BINANCE, "2026-11-24", bin_d2, day2_s, day2_s + 900 * old_ra.NS, "2026-11-24T00:00Z"),
                (old_ra.GATE, "2026-11-23", gate_d1, day1_e - 900 * old_ra.NS, day1_e, "2026-11-23T23:45Z"),
                (old_ra.GATE, "2026-11-24", gate_d2, day2_s, day2_s + 900 * old_ra.NS, "2026-11-24T00:00Z"),
            ):
                dp = tdp / f"{ex}_{dt}.tsv.zst"
                mp = write_zst_partition(dp, rows, planned_start_ns=ps, planned_end_ns=pe)
                local_parts[ex][dt] = [(wid, dp, mp)]

            fake_host = HostResources(
                cpu_count_logical=4, cpu_affinity_count=4, cgroup_cpu_quota=None, effective_cpus=4,
                mem_total_gib=16.0, mem_available_gib=14.0, cgroup_mem_limit_gib=None, cgroup_mem_current_gib=None,
                effective_mem_available_gib=14.0, stage_disk_free_gib=20.0, out_disk_free_gib=20.0, is_kaggle=False,
            )
            out_dir = tdp / "out"
            # Intentionally pass dates out of order ["2026-11-24", "2026-11-23"] to verify chronological sorting!
            sched_res = run_multi_exchange_audit(
                dates=["2026-11-24", "2026-11-23"],
                exchanges=[old_ra.GATE, old_ra.BINANCE],
                source_mode="local",
                out_dir=out_dir,
                stage_root=tdp / "stage",
                enabled_checks=["cross_channel", "switch_boundary", "price_grid"],
                local_day_partitions=local_parts,
                contract_specs_by_exchange={
                    old_ra.BINANCE: {"BTC": {"price_tick": 0.1}},
                    old_ra.GATE: {"BTC": {"price_tick": 0.1}},
                },
                host_resources_override=fake_host,
                full_day_mode=False,
                allow_partial_seed_for_test=True,
                code_version="sched_test_v1",
            )
            self.assertEqual(sched_res["status"], "complete")
            self.assertEqual(sched_res["execution_plan"]["exchange_workers"], 2)
            # Two independent child processes (distinct OS PIDs) — one per exchange!
            self.assertEqual(len(sched_res["totals"]["distinct_worker_pids"]), 2)
            pids = sched_res["totals"]["worker_pids_by_exchange"]
            self.assertNotEqual(pids[old_ra.BINANCE], pids[old_ra.GATE])

            # Inside each exchange worker, dates executed strictly in chronological order within the same PID
            bin_res = sched_res["exchange_results"][old_ra.BINANCE]
            self.assertEqual(bin_res["execution_sequence"], ["2026-11-23", "2026-11-24"])
            self.assertEqual(len({d["worker_pid"] for d in bin_res["days"]}), 1)

            # Day 2 of Binance seamlessly received Day 1's cross-day seed and verified rx_seq & book continuity!
            bin_d2_sum = [d for d in bin_res["days"] if d["date_utc"] == "2026-11-24"][0]
            self.assertEqual(bin_d2_sum["seed_checkpoint_used"], "day_end_checkpoint_binance_futures_2026-11-23.json.gz")
            self.assertTrue(bin_d2_sum["seed_accepted"])
            self.assertTrue(bin_d2_sum["cross_day_rx_seq_continuous"])
            bin_d2_rep = json.loads((out_dir / bin_d2_sum["report_file"]).read_text(encoding="utf-8"))
            st_btc = bin_d2_rep["checks"]["switch_boundary"]["cross_day_stitching"]["BTC"]
            self.assertTrue(st_btc["seeded_from_prior_day"])
            self.assertTrue(st_btc["first_delta_chained"])
            self.assertTrue(st_btc["first_snapshot_book_diff"]["exact_top1_match"])

            # Cross-exchange 1s price alignment generated automatically for both days
            self.assertIn("2026-11-23", sched_res["cross_exchange_alignments"])
            self.assertIn("2026-11-24", sched_res["cross_exchange_alignments"])

            # Resume run skips already-complete days cleanly without re-scanning
            resumed = run_multi_exchange_audit(
                dates=["2026-11-23", "2026-11-24"],
                exchanges=[old_ra.BINANCE, old_ra.GATE],
                source_mode="local",
                out_dir=out_dir,
                stage_root=tdp / "stage",
                enabled_checks=["cross_channel", "switch_boundary", "price_grid"],
                local_day_partitions=local_parts,
                contract_specs_by_exchange={
                    old_ra.BINANCE: {"BTC": {"price_tick": 0.1}},
                    old_ra.GATE: {"BTC": {"price_tick": 0.1}},
                },
                host_resources_override=fake_host,
                resume=True,
                full_day_mode=False,
                allow_partial_seed_for_test=True,
                code_version="sched_test_v1",
            )
            self.assertEqual(resumed["status"], "complete")
            for ex in (old_ra.BINANCE, old_ra.GATE):
                for d in resumed["exchange_results"][ex]["days"]:
                    self.assertTrue(d["skipped_already_complete"])

            # Holdout date 2026-11-30 strictly blocked
            with self.assertRaises(ValueError):
                run_multi_exchange_audit(
                    dates=["2026-11-30"],
                    exchanges=[old_ra.BINANCE],
                    source_mode="local",
                    out_dir=tdp / "blocked",
                    local_day_partitions=local_parts,
                )


if __name__ == "__main__":
    unittest.main()
