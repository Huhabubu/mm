#!/usr/bin/env python3
"""Focused unit & real hftbacktest==2.4.4 integration tests for Day-1 Bybit BTC acceptance.

Covers:
  1. `convert_and_cache._validate_reloaded_npz_bundle` with `hftbacktest.data.validation.validate_event_order`.
  2. Independent per-(date, maker, symbol, strategy-channels) eligibility rules & Nov 30 holdout red line.
  3. Channel-scoped anomaly isolation (Binance L2 anomalies NEVER pause Binance-BBO-only strategies).
  4. Bybit `orderbook.1` adapter filtering zero-qty levels & selecting exact best bid/ask.
  5. Real `hftbacktest==2.4.4` end-to-end execution of frozen `glft`, `both_1p0`, `defensive_1p0`,
     `risk_side_pause`, Stage 1/2/3/5A/5B, initial book validity, 600s warmup, causality, and fee scenarios.
  6. Realistic latency-respecting anomaly isolation (no instant cancel assumption, no fake state reset,
     explicit `anomaly_isolation_affected` flagging when an in-flight fill occurs before 1ms cancel arrives).
"""
from __future__ import annotations

import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
for _p in (ROOT / "scripts", ROOT / "kaggle" / "tasks", ROOT):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import convert_and_cache as cc  # noqa: E402
import tokyo_l2_eligibility as elig  # noqa: E402
import tokyo_l2_exchange_adapters as adapters  # noqa: E402
from tokyo_l2_experiment_config import validate_config  # noqa: E402
from tokyo_l2_research_stages import run_models_on_arrays  # noqa: E402

NS = 1_000_000_000


def _build_synthetic_bybit_btc_session(
    tmp_dir: Path,
    *,
    day_start_ns: int = 1_795_737_600 * NS,
    train_minutes: int = 10,
    trade_minutes: int = 4,
    outage_trade_at_ns: int | None = None,
    outage_trade_px: float = 59_000.0,
) -> dict[str, object]:
    """Generate a realistic synthetic Bybit BTC HBT + L1 + Binance BBO dataset."""
    from hftbacktest import (
        BUY_EVENT,
        DEPTH_EVENT,
        DEPTH_SNAPSHOT_EVENT,
        EXCH_EVENT,
        LOCAL_EVENT,
        SELL_EVENT,
        TRADE_EVENT,
        event_dtype,
    )
    from hftbacktest.data.validation import correct_event_order, validate_event_order

    total_sec = (train_minutes + trade_minutes) * 60 + 5
    rng = np.random.default_rng(20261128)
    tick = 0.1
    mid = 60_000.05

    hbt_rows: list[tuple] = []
    l1_local: list[int] = []
    l1_exch: list[int] = []
    l1_mid: list[float] = []
    bin_local: list[int] = []
    bin_mid: list[float] = []

    # Initial 5-level Bybit snapshot at +400ms (valid well before 600s warmup ends)
    t_snap_local = day_start_ns + 400_000_000
    t_snap_exch = t_snap_local - 5_000_000
    bb0 = round(mid - 0.05, 1)
    ba0 = round(mid + 0.05, 1)
    for lvl in range(5):
        hbt_rows.append((
            DEPTH_SNAPSHOT_EVENT | BUY_EVENT | EXCH_EVENT | LOCAL_EVENT,
            t_snap_exch, t_snap_local, round(bb0 - lvl * tick, 1), 2.0, 0, 0, 0.0,
        ))
        hbt_rows.append((
            DEPTH_SNAPSHOT_EVENT | SELL_EVENT | EXCH_EVENT | LOCAL_EVENT,
            t_snap_exch, t_snap_local, round(ba0 + lvl * tick, 1), 2.0, 0, 0, 0.0,
        ))
    l1_local.append(t_snap_local)
    l1_exch.append(t_snap_exch)
    l1_mid.append(0.5 * (bb0 + ba0))
    bin_local.append(t_snap_local - 10_000_000)
    bin_mid.append(0.5 * (bb0 + ba0))

    prev_bb, prev_ba = bb0, ba0
    # 500ms step updates across warmup + active trading
    for step_idx in range(1, total_sec * 2):
        t_loc = day_start_ns + step_idx * 500_000_000
        t_exc = t_loc - 5_000_000
        # Gentle random walk with occasional Binance lead move in active period
        d_tick = int(rng.choice([-2, -1, 0, 0, 1, 2]))
        bb = round(max(59_500.0, min(60_500.0, prev_bb + d_tick * tick)), 1)
        ba = round(bb + tick, 1)
        cur_mid = 0.5 * (bb + ba)

        # Clear old best levels if moved, add new top 3 levels
        if bb != prev_bb:
            hbt_rows.append((DEPTH_EVENT | BUY_EVENT | EXCH_EVENT | LOCAL_EVENT, t_exc, t_loc, prev_bb, 0.0, 0, 0, 0.0))
            hbt_rows.append((DEPTH_EVENT | SELL_EVENT | EXCH_EVENT | LOCAL_EVENT, t_exc, t_loc, prev_ba, 0.0, 0, 0, 0.0))
        for lvl in range(3):
            hbt_rows.append((DEPTH_EVENT | BUY_EVENT | EXCH_EVENT | LOCAL_EVENT, t_exc, t_loc, round(bb - lvl * tick, 1), 1.5, 0, 0, 0.0))
            hbt_rows.append((DEPTH_EVENT | SELL_EVENT | EXCH_EVENT | LOCAL_EVENT, t_exc, t_loc, round(ba + lvl * tick, 1), 1.5, 0, 0, 0.0))

        # Emit buy & sell trades across exponentially decaying tick distances (1..6 ticks)
        # so physical_1tick_poisson calibrates cleanly right at 600s warmup end & fills occur naturally.
        tr_b_loc = t_loc + 100_000_000
        tr_s_loc = t_loc + 250_000_000
        dist_b = int(rng.choice([1, 1, 1, 2, 2, 3, 4, 6]))
        dist_s = int(rng.choice([1, 1, 1, 2, 2, 3, 4, 6]))
        hbt_rows.append((TRADE_EVENT | BUY_EVENT | EXCH_EVENT | LOCAL_EVENT, tr_b_loc - 5_000_000, tr_b_loc, round(ba + dist_b * tick, 1), 0.5, 0, 0, 0.0))
        hbt_rows.append((TRADE_EVENT | SELL_EVENT | EXCH_EVENT | LOCAL_EVENT, tr_s_loc - 5_000_000, tr_s_loc, round(bb - dist_s * tick, 1), 0.5, 0, 0, 0.0))

        l1_local.append(t_loc)
        l1_exch.append(t_exc)
        l1_mid.append(cur_mid)

        # Binance leads with occasional 15-tick impulse during trading to trigger 1.645-sigma signal
        b_shock = 0.0
        if step_idx > train_minutes * 120 and (step_idx % 40 in (5, 6, 7)):
            b_shock = 2.0 if (step_idx // 40) % 2 == 0 else -2.0
        bin_local.append(t_loc + 50_000_000)
        bin_mid.append(cur_mid + b_shock)

        prev_bb, prev_ba = bb, ba

    if outage_trade_at_ns is not None:
        # Huge aggressive sell trade sweeping deep through resting bid orders at exact timestamp
        hbt_rows.append((
            TRADE_EVENT | SELL_EVENT | EXCH_EVENT | LOCAL_EVENT,
            int(outage_trade_at_ns), int(outage_trade_at_ns) + 50_000,
            float(outage_trade_px), 50.0, 0, 0, 0.0,
        ))

    raw = np.array(hbt_rows, dtype=event_dtype)
    ordered = correct_event_order(raw, np.argsort(raw["exch_ts"]), np.argsort(raw["local_ts"]))
    validate_event_order(ordered)

    hbt_path = tmp_dir / "bybit_linear_l2_BTC_20261128.npz"
    np.savez_compressed(hbt_path, data=ordered)

    return {
        "hbt_path": hbt_path,
        "hbt_rows": len(ordered),
        "bbo_local_ns": np.asarray(bin_local, dtype=np.int64),
        "bbo_mid": np.asarray(bin_mid, dtype=np.float64),
        "maker_l1_local_ns": np.asarray(l1_local, dtype=np.int64),
        "maker_l1_exch_ns": np.asarray(l1_exch, dtype=np.int64),
        "maker_l1_mid": np.asarray(l1_mid, dtype=np.float64),
        "day_start_ns": day_start_ns,
        "day_end_ns": day_start_ns + (train_minutes + trade_minutes) * 60 * NS,
        "contract_spec": {
            "exchange": "bybit_linear",
            "native_symbol": "BTCUSDT",
            "base_symbol": "BTC",
            "tick_size": 0.1,
            "legal_quote_tick": 0.1,
            "quote_tick_mult": 1,
            "lot_size": 0.001,
            "min_order_size": 0.001,
            "contract_value": 1.0,
            "lot_source": "qtyStep",
            "api_maker_fee_rate": 0.0,
            "api_taker_fee_rate": 0.0,
        },
        "config": {
            "experiment_name": "synthetic_bybit_day1_test",
            "data_source": "google_drive_tokyo_l2",
            "signal_exchange": "binance_futures",
            "making_exchange": "bybit_linear",
            "symbol": "BTC",
            "dates": {"eval_dates": ["2026-11-28"]},
            "strategy": {
                "target_notional_usdt": 80.0,
                "risk_aversion_per_usdt": 50.0,
                "inventory_multiple": 20,
                "train_minutes": train_minutes,
                "trade_minutes": trade_minutes,
                "recalibration_interval_seconds": 5,
                "fit_mode": "physical_1tick_poisson",
                "sigma_threshold": 1.645,
                "beta": 1.0,
                "wait_book_after_fill": True,
                "post_only_clamp_mode": "unified",
                "cap_depth_at_visible_levels": False,
                "cross_timestamp_tie_mode": "microsecond",
            },
            "latency": {
                "binance_extra_visible_delay_ns": 0,
                "order_entry_latency_ns": 1_000_000,
                "order_response_latency_ns": 1_000_000,
            },
            "order_controls": {"min_requote_ns": 0, "native_order_modify_enabled": False, "stage3_guard_ns": 1_000},
            "models": ["glft", "both_1p0", "defensive_1p0", "risk_side_pause"],
            "stages": ["stage1", "stage2", "stage3", "stage5a", "stage5b"],
            "fees": {
                "primary_zero_fee": True,
                "engine_maker_fee_rate": 0.0002,
                "engine_taker_fee_rate": 0.0005,
                "supplementary_maker_rates_bps": [2.0, -0.5],
            },
            "isolation": {
                "enabled": True,
                "unplanned_recovery_ns": 1_000_000_000,
                "planned_recovery_ns": 500_000_000,
                "include_planned_depth_clears": True,
            },
        },
    }


class TestBybitDay1Acceptance(unittest.TestCase):
    def test_convert_and_cache_validate_reloaded_npz_uses_hftbacktest_244(self) -> None:
        """Fix verification: validate_event_order imports from hftbacktest.data.validation without ImportError."""
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            sess = _build_synthetic_bybit_btc_session(tmp, train_minutes=1, trade_minutes=1)
            bbo_path = tmp / "binance_bbo_BTC_20261128.npz"
            l1_path = tmp / "bybit_linear_l1_BTC_20261128.npz"
            b_ts = sess["bbo_local_ns"]
            b_mid = sess["bbo_mid"]
            np.savez_compressed(
                bbo_path,
                local_ts_ns=b_ts,
                exch_ts_ns=b_ts - 1_000_000,
                bid_px=b_mid - 0.05,
                bid_qty=np.full_like(b_mid, 2.0),
                ask_px=b_mid + 0.05,
                ask_qty=np.full_like(b_mid, 2.0),
                mid_px=b_mid,
            )
            np.savez_compressed(
                l1_path,
                local_ts_ns=sess["maker_l1_local_ns"],
                exch_ts_ns=sess["maker_l1_exch_ns"],
                bid_px=sess["maker_l1_mid"] - 0.05,
                bid_qty=np.full_like(sess["maker_l1_mid"], 2.0),
                ask_px=sess["maker_l1_mid"] + 0.05,
                ask_qty=np.full_like(sess["maker_l1_mid"], 2.0),
                mid_px=sess["maker_l1_mid"],
            )
            manifest = {
                "artifacts": {
                    "follower_l2_hbt": {"file": sess["hbt_path"].name, "rows": sess["hbt_rows"]},
                    "follower_l1_bbo": {"file": l1_path.name, "rows": len(sess["maker_l1_local_ns"])},
                    "binance_bbo": {"file": bbo_path.name, "rows": len(b_ts)},
                }
            }
            checks = cc._validate_reloaded_npz_bundle(tmp, manifest)
            self.assertTrue(checks["follower_l2_hbt"]["ok"])
            self.assertTrue(checks["follower_l2_hbt"]["event_order_valid"])
            self.assertGreater(checks["follower_l2_hbt"]["snapshot_rows"], 0)
            self.assertGreater(checks["follower_l2_hbt"]["buy_trade_rows"], 0)
            self.assertGreater(checks["follower_l2_hbt"]["sell_trade_rows"], 0)
            self.assertTrue(checks["binance_bbo"]["ok"])
            self.assertTrue(checks["follower_l1_bbo"]["ok"])

    def test_independent_eligibility_v2_and_channel_scoped_isolation(self) -> None:
        """Verify 36 Tier-1 Bybit days, 6 pending 11-25, Nov 30 blocked, and Binance L2 ignored."""
        summary_path = ROOT / "audit/reports/unified_7day_final/unified_7day_audit_summary.json"
        gap_csv_path = ROOT / "reports/data_audit_20261123_20261129/connection_gap_intervals.csv"
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        with gap_csv_path.open("r", encoding="utf-8", newline="") as fh:
            gap_rows = list(csv.DictReader(fh))

        res = elig.evaluate_independent_eligibility(summary, gap_rows=gap_rows)
        self.assertEqual(res["bybit_priority_status_counts"]["tier1_formal_eligible"], 36)
        self.assertEqual(res["bybit_priority_status_counts"]["pending_cross_day_stitch_1124_1125"], 6)
        self.assertEqual(res["overall_status_counts"]["deferred_venue_pending_policy"], 84)

        # Holdout 2026-11-30 hard-blocked everywhere
        with self.assertRaises(ValueError):
            elig.assert_not_holdout_date("2026-11-30")
        with self.assertRaises(ValueError):
            validate_config({"making_exchange": "bybit_linear", "symbol": "BTC", "dates": {"eval_dates": ["2026-11-30"]}})

        # Supplemental #1: Binance L2 (depth@100ms) 12h outage MUST NOT create any isolation interval!
        ds = 1_795_564_800 * NS
        de = ds + 86_400 * NS
        iso_only_bin_l2, _ = elig.build_strategy_isolation_intervals(
            signal_exchange="binance_futures",
            making_exchange="bybit_linear",
            base_symbol="BTC",
            day_start_ns=ds,
            day_end_ns=de,
            audit_gap_rows=[
                {
                    "date_utc": "2026-11-26",
                    "exchange": "binance_futures",
                    "symbol": "BTC",
                    "channel": "depth@100ms",
                    "category": "depth_unavailable_unplanned",
                    "start_wall_ns": str(ds + 43_200 * NS),
                    "end_wall_ns": str(de),
                    "planned": "False",
                    "reason": "binance depth bridge failed",
                },
                {
                    "date_utc": "2026-11-26",
                    "exchange": "binance_futures",
                    "symbol": "BTC",
                    "channel": "aggTrade",
                    "category": "dual_conn_gap",
                    "start_wall_ns": str(ds + 10_000 * NS),
                    "end_wall_ns": str(ds + 10_500 * NS),
                    "planned": "False",
                    "reason": "unrelated aggTrade channel",
                },
            ],
            date_utc="2026-11-26",
        )
        self.assertEqual(iso_only_bin_l2, [])

        # Binance bookTicker dual_conn_gap MUST create isolation interval (+1s recovery)
        iso_bin_bbo, recs = elig.build_strategy_isolation_intervals(
            signal_exchange="binance_futures",
            making_exchange="bybit_linear",
            base_symbol="BTC",
            day_start_ns=ds,
            day_end_ns=de,
            audit_gap_rows=[
                {
                    "date_utc": "2026-11-25",
                    "exchange": "binance_futures",
                    "symbol": "BTC",
                    "channel": "bookTicker",
                    "category": "dual_conn_gap",
                    "start_wall_ns": str(ds + 38_786 * NS),
                    "end_wall_ns": str(ds + 38_788 * NS),
                    "planned": "False",
                    "reason": "watchdog_connection_wedged",
                }
            ],
            date_utc="2026-11-25",
            unplanned_recovery_ns=1_000_000_000,
        )
        self.assertEqual(len(iso_bin_bbo), 1)
        self.assertEqual(iso_bin_bbo[0], (ds + 38_786 * NS, ds + 38_789 * NS))
        self.assertTrue(recs[0]["any_unplanned"])

    def test_bybit_orderbook1_adapter_filters_zero_qty_and_picks_best_bbo(self) -> None:
        obj = {
            "topic": "orderbook.1.BTCUSDT",
            "type": "snapshot",
            "ts": 1795737600500,
            "cts": 1795737600498,
            "data": {
                "s": "BTCUSDT",
                "b": [["59898.9", "0"], ["59899.0", "1.25"]],
                "a": [["59899.2", "0"], ["59899.1", "0.75"]],
                "u": 100,
            },
        }
        parsed = adapters.parse_follower_payload("bybit_linear", obj, 1795737600505 * 1_000_000, "BTC")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["kind"], "l1")
        self.assertEqual(parsed["bid_px"], 59899.0)
        self.assertEqual(parsed["bid_qty"], 1.25)
        self.assertEqual(parsed["ask_px"], 59899.1)
        self.assertEqual(parsed["ask_qty"], 0.75)

    def test_real_hftbacktest_day1_full_loop_glft_vs_signal_and_fees(self) -> None:
        """Real hftbacktest==2.4.4 run: all 4 models, Stage 1/2/3/5A/5B, 600s warmup, causality, zero & fee scenarios."""
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            sess = _build_synthetic_bybit_btc_session(tmp, train_minutes=10, trade_minutes=4)
            res = run_models_on_arrays(
                config=sess["config"],
                date_utc="2026-11-28",
                hbt_path=sess["hbt_path"],
                bbo_local_ns=sess["bbo_local_ns"],
                bbo_mid=sess["bbo_mid"],
                maker_l1_local_ns=sess["maker_l1_local_ns"],
                maker_l1_exch_ns=sess["maker_l1_exch_ns"],
                maker_l1_mid=sess["maker_l1_mid"],
                contract_spec=sess["contract_spec"],
                day_start_ns=sess["day_start_ns"],
                day_end_ns=sess["day_end_ns"],
                roi_low=59_400.0,
                roi_high=60_600.0,
                episodes=[],
                isolation_intervals=[],
            )
            self.assertTrue(res["initial_book_check"]["initial_book_valid_before_trading"])
            self.assertEqual(res["initial_book_check"]["warmup_seconds"], 600)
            self.assertTrue(res["stage3"]["parity_verified"])
            for m in ("glft", "both_1p0", "defensive_1p0", "risk_side_pause"):
                mrep = res["models"][m]
                self.assertTrue(all(mrep["accounting_checks"].values()))
                self.assertTrue(all(mrep["causality_checks"].values()))
                self.assertTrue(res["stage1"]["models"][m]["accounting_closed"])
                fs = mrep["trading"]["fee_scenarios"]
                self.assertIn("zero_fee_0bps", fs)
                self.assertIn("maker_plus2p0bps", fs)
                self.assertIn("maker_minus0p5bps", fs)
                gross = mrep["trading"]["gross_marked_pnl_usdt"]
                turn = mrep["trading"]["trading_value_usdt"]
                self.assertAlmostEqual(fs["zero_fee_0bps"]["net_pnl_usdt"], gross, places=8)
                self.assertAlmostEqual(fs["maker_plus2p0bps"]["net_pnl_usdt"], gross - 0.0002 * turn, places=8)
                self.assertAlmostEqual(fs["maker_minus0p5bps"]["net_pnl_usdt"], gross + 0.00005 * turn, places=8)

    def test_anomaly_isolation_realistic_cancel_and_no_state_reset(self) -> None:
        """Supplemental #2: real 1ms cancel protects post-cancel outage trades; in-flight fills before 1ms
        cancel are NEVER hidden/zeroed and explicitly set anomaly_isolation_affected=True."""
        day_start_ns = 1_795_737_600 * NS
        iso_start = day_start_ns + (10 * 60 + 90) * NS  # 90s into live trading
        iso_end = iso_start + 2_000_000_000              # 2s isolation window

        # Scenario A: huge adverse trade occurs 5ms AFTER isolation start (after 1ms cancel reaches exchange)
        with tempfile.TemporaryDirectory() as tmp_a:
            sess_a = _build_synthetic_bybit_btc_session(
                Path(tmp_a),
                day_start_ns=day_start_ns,
                train_minutes=10,
                trade_minutes=3,
                outage_trade_at_ns=iso_start + 5_000_000,
                outage_trade_px=59_000.0,
            )
            sess_a["config"]["models"] = ["glft", "both_1p0"]
            sess_a["config"]["stages"] = ["stage1", "stage2", "stage3", "stage5a"]
            res_a = run_models_on_arrays(
                config=sess_a["config"],
                date_utc="2026-11-28",
                hbt_path=sess_a["hbt_path"],
                bbo_local_ns=sess_a["bbo_local_ns"],
                bbo_mid=sess_a["bbo_mid"],
                maker_l1_local_ns=sess_a["maker_l1_local_ns"],
                maker_l1_exch_ns=sess_a["maker_l1_exch_ns"],
                maker_l1_mid=sess_a["maker_l1_mid"],
                contract_spec=sess_a["contract_spec"],
                day_start_ns=sess_a["day_start_ns"],
                day_end_ns=sess_a["day_end_ns"],
                roi_low=58_900.0,
                roi_high=60_600.0,
                episodes=[(iso_start, iso_end)],
                isolation_intervals=[(iso_start, iso_end)],
            )
            ia = res_a["models"]["glft"]["isolation_audit"]
            self.assertTrue(ia["isolation_enabled"])
            self.assertEqual(ia["intervals_entered"], 1)
            self.assertGreaterEqual(ia["cancels_issued"], 1)
            self.assertGreaterEqual(ia["submits_blocked"], 1)
            self.assertEqual(ia["fills_during_isolation_verified"], 0)
            self.assertFalse(ia["anomaly_isolation_affected"])
            self.assertFalse(ia["instant_cancel_assumed"])
            self.assertFalse(ia["state_reset_performed"])
            self.assertTrue(res_a["stage3"]["parity_verified"])

        # Scenario B: huge adverse trade occurs 0.2ms AFTER isolation start (BEFORE 1ms cancel can land!)
        with tempfile.TemporaryDirectory() as tmp_b:
            sess_b = _build_synthetic_bybit_btc_session(
                Path(tmp_b),
                day_start_ns=day_start_ns,
                train_minutes=10,
                trade_minutes=3,
                outage_trade_at_ns=iso_start + 200_000,  # 0.2ms < 1ms order_entry_latency_ns!
                outage_trade_px=59_000.0,
            )
            sess_b["config"]["models"] = ["glft"]
            sess_b["config"]["stages"] = ["stage1", "stage2", "stage5a"]
            res_b = run_models_on_arrays(
                config=sess_b["config"],
                date_utc="2026-11-28",
                hbt_path=sess_b["hbt_path"],
                bbo_local_ns=sess_b["bbo_local_ns"],
                bbo_mid=sess_b["bbo_mid"],
                maker_l1_local_ns=sess_b["maker_l1_local_ns"],
                maker_l1_exch_ns=sess_b["maker_l1_exch_ns"],
                maker_l1_mid=sess_b["maker_l1_mid"],
                contract_spec=sess_b["contract_spec"],
                day_start_ns=sess_b["day_start_ns"],
                day_end_ns=sess_b["day_end_ns"],
                roi_low=58_900.0,
                roi_high=60_600.0,
                episodes=[(iso_start, iso_end)],
                isolation_intervals=[(iso_start, iso_end)],
            )
            ib = res_b["models"]["glft"]["isolation_audit"]
            self.assertGreaterEqual(ib["fills_during_isolation_verified"], 1)
            self.assertTrue(ib["anomaly_isolation_affected"])
            self.assertTrue(res_b["isolation_summary"]["any_model_affected_by_isolation_fill"])
            self.assertFalse(ib["state_reset_performed"])
            self.assertTrue(res_b["stage1"]["models"]["glft"]["accounting_closed"])


if __name__ == "__main__":
    unittest.main()
