#!/usr/bin/env python3
"""Unit tests for scripts/tokyo_l2_raw_audit.py."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import tempfile
import unittest

import zstandard as zstd

from scripts import tokyo_l2_raw_audit as ra


def _write_zst_partition(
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
        raw_lines.append(f"{wall}\t{mono}\t{conn}\t{epoch}\t{seq}\t{kind}\t{json.dumps(payload, separators=(',', ':'))}\n")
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


class TestTokyoL2RawAudit(unittest.TestCase):
    def test_histogram_quantiles_and_negative_latencies(self) -> None:
        h = ra.FastHistogram(signed=True)
        vals = [-12.0, -3.5, -0.5, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 100.0]
        for v in vals:
            h.add(v)
        s = h.summary()
        self.assertEqual(s["count"], 10)
        self.assertEqual(s["neg_count"], 3)
        self.assertAlmostEqual(s["neg_ratio"], 0.3, places=5)
        self.assertEqual(s["min_ms"], -12.0)
        self.assertEqual(s["max_ms"], 100.0)
        self.assertIsNotNone(s["neg_p50_ms"])
        self.assertLess(s["neg_p50_ms"], 0.0)

    def test_interval_merging_and_warmup_trading_split(self) -> None:
        day_s, day_e = ra.day_bounds_ns("2026-11-23")
        # Overlapping intervals spanning warmup boundary (600s) and exceeding day_end
        ivs = [
            (day_s + 590 * ra.NS, day_s + 605 * ra.NS),  # 10s in warmup, 5s in trading
            (day_s + 600 * ra.NS, day_s + 610 * ra.NS),  # overlaps -> merged to [590, 610]
            (day_e - 5 * ra.NS, day_e + 20 * ra.NS),     # clipped at day_e -> 5s in trading
        ]
        cov = ra.compute_effective_coverage(ivs, day_s, day_e)
        self.assertEqual(cov["unavailable_interval_count"], 2)
        self.assertAlmostEqual(cov["warmup_unavailable_ms"], 10_000.0, places=3)
        self.assertAlmostEqual(cov["trading_unavailable_ms"], 15_000.0, places=3)
        self.assertAlmostEqual(cov["unavailable_ms_total"], 25_000.0, places=3)
        self.assertAlmostEqual(cov["unavailable_ms_max"], 20_000.0, places=3)

    def test_binance_eof_no_early_exit_after_25_errors_and_dual_gap(self) -> None:
        """Proves auditor scans to EOF past >20 errors (unlike hourly_incremental_qa.py QA-001)."""
        day_s, day_e = ra.day_bounds_ns("2026-11-26")
        w0_s, w0_e = day_s, day_s + 900 * ra.NS
        rows = []
        seq = 100
        # 1. Planned rotation switch + REST snapshot + 25 unbridged deltas (would trigger >=20 break in old QA!)
        rows.append((w0_s + 100 * ra.MS, 1000, "A", 1, seq, "META",
                     {"event": "SWITCH", "from": "A", "to": "B", "planned": True, "reason": "planned_rotation", "endpoint": "binance_public"}))
        seq += 1
        rows.append((w0_s + 110 * ra.MS, 1100, "B", 2, seq, "META",
                     {"event": "REST_SNAPSHOT_ANCHOR", "symbol": "BTCUSDT", "conn_id": "B", "epoch": 2,
                      "snapshot": {"lastUpdateId": 500, "bids": [["100000.0", "1.5"]], "asks": [["100001.0", "2.0"]]}}))
        seq += 1
        # 25 chain-breaking deltas (U=600 > 500)
        for i in range(25):
            rows.append((w0_s + (120 + i) * ra.MS, 1200 + i * 10, "B", 2, seq, "DATA",
                         {"stream": "btcusdt@depth@100ms",
                          "data": {"e": "depthUpdate", "s": "BTCUSDT", "E": (w0_s // ra.MS) + 119 + i,
                                   "U": 600 + i * 2, "u": 601 + i * 2, "pu": 599 + i * 2,
                                   "b": [["100000.0", "1.0"]], "a": [["100001.0", "1.0"]]}}))
            seq += 1
        # 2. Dual-connection GAP_START -> GAP_END (700ms) + STANDBY_DISCONNECT
        rows.append((w0_s + 1000 * ra.MS, 5000, "B", 2, seq, "META",
                     {"event": "STANDBY_DISCONNECT", "conn": "A", "reason": "eof", "endpoint": "binance_public"}))
        seq += 1
        rows.append((w0_s + 2000 * ra.MS, 6000, "B", 2, seq, "META",
                     {"event": "GAP_START", "reason": "both_down", "endpoint": "binance_public"}))
        seq += 1
        rows.append((w0_s + 2700 * ra.MS, 6700, "A", 3, seq, "META",
                     {"event": "GAP_END", "to": "A", "endpoint": "binance_public"}))
        seq += 1
        # 3. Valid recovery snapshot + valid bookTicker at tail of window (899s) proving EOF scan!
        rows.append((w0_s + 3000 * ra.MS, 7000, "A", 3, seq, "META",
                     {"event": "REST_SNAPSHOT_ANCHOR", "symbol": "BTCUSDT", "conn_id": "A", "epoch": 3,
                      "snapshot": {"lastUpdateId": 700, "bids": [["100000.0", "2.0"]], "asks": [["100001.0", "3.0"]]}}))
        seq += 1
        rows.append((w0_s + 899_000 * ra.MS, 899_000_000, "A", 3, seq, "DATA",
                     {"stream": "btcusdt@bookTicker",
                      "data": {"e": "bookTicker", "s": "BTCUSDT", "u": 999,
                               "E": (w0_s // ra.MS) + 899_002,  # -2ms negative latency!
                               "b": "100000.0", "B": "2.0", "a": "100001.0", "A": "3.0"}}))
        seq += 1
        rows.append((w0_s + 899_500 * ra.MS, 899_500_000, "A", 3, seq, "DATA",
                     {"stream": "btcusdt@aggTrade",
                      "data": {"e": "aggTrade", "s": "BTCUSDT", "a": 42, "p": "100000.5", "q": "0.5",
                               "f": 1, "l": 2, "T": (w0_s // ra.MS) + 899_495, "m": False}}))

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "p0.tsv.zst"
            mf = _write_zst_partition(p, rows, planned_start_ns=w0_s, planned_end_ns=w0_e)
            aud = ra.ExchangeDayAuditor(ra.BINANCE, "2026-11-26")
            ps = aud.scan_partition(p, mf, "2026-11-26T00:00Z")
            rep = aud.finalize()

        self.assertTrue(ps["sha256_ok"])
        self.assertEqual(ps["manifest_mismatches"], [])
        self.assertEqual(ps["data_lines"], 27)  # All 27 data lines scanned to EOF!
        self.assertEqual(ps["last_rx_seq"], seq)
        self.assertEqual(rep["connection_summary"]["dual_gap_count"], 1)
        self.assertAlmostEqual(rep["connection_summary"]["dual_gap_intervals"][0]["duration_ms"], 700.0, places=2)
        self.assertEqual(rep["connection_summary"]["standby_disconnects"]["binance_public:A"], 1)
        btc = rep["symbols"]["BTC"]
        self.assertEqual(btc["channels"]["bbo"]["msg_count"], 1)
        self.assertEqual(btc["channels"]["bbo"]["latency"]["neg_count"], 1)
        self.assertTrue(btc["trade_quality"]["is_agg_trade"])
        self.assertAlmostEqual(btc["trade_quality"]["notional_usdt"], 50000.25, places=2)

    def test_gate_multiplier_internal_trades_and_volatility_no_gap_crossing(self) -> None:
        day_s, day_e = ra.day_bounds_ns("2026-11-23")
        w0_s, w0_e = day_s, day_s + 900 * ra.NS
        rows = []
        seq = 1
        # BBO at t=0.5s, 1.5s, 2.5s, 3.5s, 4.5s
        prices = [(500, 100000.0, 100001.0), (1500, 100010.0, 100011.0), (2500, 100020.0, 100021.0),
                  (10500, 100500.0, 100501.0), (11500, 100510.0, 100511.0)]
        for ms, b, a in prices[:3]:
            rows.append((w0_s + ms * ra.MS, ms * ra.MS, "A", 1, seq, "DATA",
                         {"channel": "futures.book_ticker", "event": "update", "time_ms": (w0_s // ra.MS) + ms - 2,
                          "result": {"s": "BTC_USDT", "t": (w0_s // ra.MS) + ms - 2, "b": str(b), "B": "10", "a": str(a), "A": "10"}}))
            seq += 1
        # Gap between 5s and 9s so t=10s must NOT compute log-return against t=4s
        rows.append((w0_s + 5000 * ra.MS, 5000 * ra.MS, "A", 1, seq, "META", {"event": "GAP_START", "reason": "test"}))
        seq += 1
        rows.append((w0_s + 9000 * ra.MS, 9000 * ra.MS, "B", 2, seq, "META", {"event": "GAP_END", "to": "B"}))
        seq += 1
        for ms, b, a in prices[3:]:
            rows.append((w0_s + ms * ra.MS, ms * ra.MS, "B", 2, seq, "DATA",
                         {"channel": "futures.book_ticker", "event": "update", "time_ms": (w0_s // ra.MS) + ms - 2,
                          "result": {"s": "BTC_USDT", "t": (w0_s // ra.MS) + ms - 2, "b": str(b), "B": "10", "a": str(a), "A": "10"}}))
            seq += 1
        # Gate OBU snapshot + valid U=u+1 delta with string decimal sizes
        rows.append((w0_s + 1000 * ra.MS, 1000 * ra.MS, "A", 1, seq, "DATA",
                     {"channel": "futures.obu", "event": "update", "time_ms": (w0_s // ra.MS) + 998,
                      "result": {"s": "ob.BTC_USDT.50", "t": (w0_s // ra.MS) + 998, "u": 10, "full": True,
                                 "b": [["100000", "100"]], "a": [["100001", "200"]]}}))
        seq += 1
        rows.append((w0_s + 2000 * ra.MS, 2000 * ra.MS, "A", 1, seq, "DATA",
                     {"channel": "futures.obu", "event": "update", "time_ms": (w0_s // ra.MS) + 1998,
                      "result": {"s": "ob.BTC_USDT.50", "t": (w0_s // ra.MS) + 1998, "U": 11, "u": 12, "full": False,
                                 "b": [["100000", "150"]], "a": [["100001", "200"]]}}))
        seq += 1
        # Gate trades: 1 external + 1 internal + 1 same-conn dup; multiplier = 0.0001 BTC/contract
        rows.append((w0_s + 2100 * ra.MS, 2100 * ra.MS, "A", 1, seq, "DATA",
                     {"channel": "futures.trades", "event": "update", "time_ms": (w0_s // ra.MS) + 2098,
                      "result": [
                          {"contract": "BTC_USDT", "id": 1, "price": "100000", "size": "10", "create_time_ms": (w0_s // ra.MS) + 2098, "is_internal": False},
                          {"contract": "BTC_USDT", "id": 2, "price": "100000", "size": "-20", "create_time_ms": (w0_s // ra.MS) + 2098, "is_internal": True},
                          {"contract": "BTC_USDT", "id": 1, "price": "100000", "size": "10", "create_time_ms": (w0_s // ra.MS) + 2098, "is_internal": False},
                      ]}))

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "g0.tsv.zst"
            mf = _write_zst_partition(p, rows, planned_start_ns=w0_s, planned_end_ns=w0_e)
            aud = ra.ExchangeDayAuditor(ra.GATE, "2026-11-23", multipliers={"BTC": 0.0001})
            aud.scan_partition(p, mf, "2026-11-23T00:00Z")
            rep = aud.finalize()

        btc = rep["symbols"]["BTC"]
        self.assertEqual(btc["l2_quality"]["chain_breaks"], 0)
        self.assertEqual(btc["l2_quality"]["non_decimal_size_count"], 0)
        # 10 contracts * 0.0001 * 100000 = 100 USDT external; 20 contracts * 0.0001 * 100000 = 200 USDT internal
        self.assertEqual(btc["trade_quality"]["external_count"], 1)
        self.assertAlmostEqual(btc["trade_quality"]["external_notional_usdt"], 100.0, places=2)
        self.assertEqual(btc["trade_quality"]["internal_count"], 1)
        self.assertAlmostEqual(btc["trade_quality"]["internal_notional_usdt"], 200.0, places=2)
        self.assertEqual(btc["trade_quality"]["dup_same_conn"], 1)
        # Volatility must NOT jump from 100020 -> 100500 across the gap (would be ~48 bps!)
        vol_bps = btc["volatility_1s"]["log_return_std_bps"]
        self.assertIsNotNone(vol_bps)
        self.assertLess(vol_bps, 5.0)

    def test_bybit_allows_u_jumps_and_u1_reset_and_bitget_pseq(self) -> None:
        day_s, day_e = ra.day_bounds_ns("2026-11-23")
        w0_s, w0_e = day_s, day_s + 900 * ra.NS
        # Bybit: snapshot u=100, delta u=115 (jump OK!), reset u=1 (OK!)
        bybit_rows = [
            (w0_s + 100 * ra.MS, 100, "A", 1, 1, "DATA",
             {"topic": "orderbook.50.BTCUSDT", "type": "snapshot", "ts": (w0_s // ra.MS) + 98,
              "data": {"s": "BTCUSDT", "u": 100, "b": [["100000", "1"]], "a": [["100001", "1"]]}}),
            (w0_s + 200 * ra.MS, 200, "A", 1, 2, "DATA",
             {"topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": (w0_s // ra.MS) + 198,
              "data": {"s": "BTCUSDT", "u": 115, "b": [["100000", "2"]], "a": []}}),
            (w0_s + 300 * ra.MS, 300, "A", 1, 3, "DATA",
             {"topic": "orderbook.50.BTCUSDT", "type": "delta", "ts": (w0_s // ra.MS) + 298,
              "data": {"s": "BTCUSDT", "u": 1, "b": [["100000", "3"]], "a": [["100001", "3"]]}}),
        ]
        # Bitget: snapshot seq=10, update pseq=10 seq=15 (OK), update pseq=16 seq=20 (chain break!)
        bitget_rows = [
            (w0_s + 100 * ra.MS, 100, "A", 1, 1, "DATA",
             {"action": "snapshot", "arg": {"topic": "books50", "symbol": "BTCUSDT"}, "ts": (w0_s // ra.MS) + 98,
              "data": [{"seq": 10, "ts": (w0_s // ra.MS) + 98, "b": [["100000", "1"]], "a": [["100001", "1"]]}]}),
            (w0_s + 200 * ra.MS, 200, "A", 1, 2, "DATA",
             {"action": "update", "arg": {"topic": "books50", "symbol": "BTCUSDT"}, "ts": (w0_s // ra.MS) + 198,
              "data": [{"seq": 15, "pseq": 10, "ts": (w0_s // ra.MS) + 198, "b": [["100000", "2"]], "a": []}]}),
            (w0_s + 300 * ra.MS, 300, "A", 1, 3, "DATA",
             {"action": "update", "arg": {"topic": "books50", "symbol": "BTCUSDT"}, "ts": (w0_s // ra.MS) + 298,
              "data": [{"seq": 20, "pseq": 16, "ts": (w0_s // ra.MS) + 298, "b": [["100000", "3"]], "a": []}]}),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            p1 = Path(tmp) / "bybit.tsv.zst"
            m1 = _write_zst_partition(p1, bybit_rows, planned_start_ns=w0_s, planned_end_ns=w0_e)
            a1 = ra.ExchangeDayAuditor(ra.BYBIT, "2026-11-23")
            a1.scan_partition(p1, m1, "2026-11-23T00:00Z")
            r1 = a1.finalize()

            p2 = Path(tmp) / "bitget.tsv.zst"
            m2 = _write_zst_partition(p2, bitget_rows, planned_start_ns=w0_s, planned_end_ns=w0_e)
            a2 = ra.ExchangeDayAuditor(ra.BITGET, "2026-11-23")
            a2.scan_partition(p2, m2, "2026-11-23T00:00Z")
            r2 = a2.finalize()

        self.assertEqual(r1["symbols"]["BTC"]["l2_quality"]["chain_breaks"], 0)
        self.assertEqual(r1["symbols"]["BTC"]["l2_quality"]["snapshot_count"], 2)  # u=1 counted as reset snapshot!
        self.assertEqual(r2["symbols"]["BTC"]["l2_quality"]["chain_breaks"], 1)

    def test_fast_depth_book_exact_equivalence_large_book(self) -> None:
        import random

        rng = random.Random(20261123)
        mult = 0.0001
        bk = ra.FastDepthBook(multiplier=mult)
        ref_b: dict[float, float] = {}
        ref_a: dict[float, float] = {}

        # 1. Start with a 1,000-level snapshot on each side
        snap_b = [[f"{90000.0 + i * 0.5:.1f}", f"{rng.uniform(0.1, 20.0):.4f}"] for i in range(1000)]
        snap_a = [[f"{95000.5 + i * 0.5:.1f}", f"{rng.uniform(0.1, 20.0):.4f}"] for i in range(1000)]
        bk.apply(True, snap_b, snap_a)
        for p, q in snap_b:
            ref_b[float(p)] = float(q)
        for p, q in snap_a:
            ref_a[float(p)] = float(q)

        def check_exact() -> None:
            ok = bk.refresh_top10()
            sb = sorted(ref_b.items(), reverse=True)[:10]
            sa = sorted(ref_a.items())[:10]
            exp_ok = bool(sb and sa and sb[0][0] < sa[0][0])
            self.assertEqual(ok, exp_ok)
            self.assertEqual(bk.best_bid, sb[0][0] if sb else 0.0)
            self.assertEqual(bk.best_ask, sa[0][0] if sa else 0.0)
            self.assertAlmostEqual(bk.bid_notional_1, sb[0][0] * sb[0][1] * mult if sb else 0.0, places=6)
            self.assertAlmostEqual(bk.bid_notional_5, sum(p * q * mult for p, q in sb[:5]), places=6)
            self.assertAlmostEqual(bk.bid_notional_10, sum(p * q * mult for p, q in sb[:10]), places=6)
            self.assertAlmostEqual(bk.ask_notional_1, sa[0][0] * sa[0][1] * mult if sa else 0.0, places=6)
            self.assertAlmostEqual(bk.ask_notional_5, sum(p * q * mult for p, q in sa[:5]), places=6)
            self.assertAlmostEqual(bk.ask_notional_10, sum(p * q * mult for p, q in sa[:10]), places=6)

        check_exact()

        # 2. Apply 500 random deltas including sweeping top 20 levels, inserting new top levels, and deep updates
        for step in range(500):
            db = []
            da = []
            if step % 25 == 0 and ref_b:
                # Sweep top 18 bids (forces refill from full 1000-level book)
                for p, _ in sorted(ref_b.items(), reverse=True)[:18]:
                    db.append([str(p), "0"])
                    ref_b.pop(p, None)
            if step % 25 == 12 and ref_a:
                # Sweep top 18 asks
                for p, _ in sorted(ref_a.items())[:18]:
                    da.append([str(p), "0"])
                    ref_a.pop(p, None)
            for _ in range(15):
                pb = 90000.0 + rng.randint(0, 1050) * 0.5
                qb = 0.0 if rng.random() < 0.35 else round(rng.uniform(0.1, 30.0), 4)
                db.append([f"{pb:.1f}", str(qb)])
                if qb == 0.0:
                    ref_b.pop(pb, None)
                else:
                    ref_b[pb] = qb
                pa = 95000.5 + rng.randint(0, 1050) * 0.5
                qa = 0.0 if rng.random() < 0.35 else round(rng.uniform(0.1, 30.0), 4)
                da.append([f"{pa:.1f}", str(qa)])
                if qa == 0.0:
                    ref_a.pop(pa, None)
                else:
                    ref_a[pa] = qa
            bk.apply(False, db, da)
            check_exact()

        # 3. Shrink to tiny book (<10 levels) and empty book
        bk.apply(True, [["100.0", "1.0"], ["99.0", "2.0"]], [["101.0", "3.0"]])
        ref_b = {100.0: 1.0, 99.0: 2.0}
        ref_a = {101.0: 3.0}
        check_exact()
        bk.apply(False, [["100.0", "0"], ["99.0", "0"]], [["101.0", "0"]])
        ref_b.clear()
        ref_a.clear()
        check_exact()


if __name__ == "__main__":
    unittest.main()
