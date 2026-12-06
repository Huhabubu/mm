#!/usr/bin/env python3
"""Unit tests for Bybit empirical analytics (Paper Sections 5.1, 5.2, 5.3, 5.5)."""
from __future__ import annotations

import csv
from datetime import datetime, timezone
import pathlib
import sys
import unittest

import numpy as np

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "kaggle" / "tasks"))

import bybit_empirical_analytics as bea
import tokyo_l2_bt_cache as bt_cache
import tokyo_l2_eligibility as elig


NS = 1_000_000_000
EXPECTED_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"


class TestBybitEmpiricalAnalytics(unittest.TestCase):
    def test_redline_converter_sha256_unchanged(self):
        """Red-line guard: the 3 v2 cache-hash converter files must remain bit-for-bit untouched."""
        scripts_dir = ROOT / "scripts"
        actual = bt_cache.converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        self.assertEqual(actual, EXPECTED_CONVERTER_SHA256)

    def test_signal_health_episodes_no_double_count_and_direction_flip(self):
        """Continuous activation counts episode starts only, splits on direction flip, and excludes isolation."""
        t0 = 1_795_564_800 * NS
        trade_start = t0 + 600 * NS
        trade_stop = trade_start + 20 * NS
        day_end = t0 + 86_400 * NS

        # Constant 5s grid: basis=0, sigma=1.0 USDT
        grid = np.arange(trade_start - 5 * NS, trade_stop + 5 * NS, 5 * NS, dtype=np.int64)
        basis = np.zeros(len(grid), dtype=np.float64)
        sigma = np.ones(len(grid), dtype=np.float64)

        # Build synthetic Binance & Maker L1 timelines (100.0 USD base):
        # 1) t+0.5s: normal anchor (100.0, 100.0)
        # 2) t+1.0s: Binance jumps to 102.0 (+2 sigma -> positive activation #1!)
        # 3) t+1.05s: Binance updates to 102.5 (still positive -> MUST NOT count as new episode!)
        # 4) t+1.15s: Maker moves up to 100.5 -> favorable +50 bps for 100ms/500ms/1000ms!
        # 5) t+1.20s: Binance jumps straight to 97.0 (-3.5 sigma -> direction flip -> negative activation #2!)
        # 6) t+1.30s: Maker stays 100.5 then moves down to 100.0 at t+1.50s (favorable for neg!)
        # 7) t+1.60s: Binance returns to 100.0 -> closes episode #2
        # 8) t+5.0s: Binance jumps to 102.5 (+2.5 sigma -> positive activation #3!),
        #    but isolation interval [t+5.2s, t+6.5s) overlaps its 500ms & 1000ms horizons!
        bin_events = [
            (trade_start - 100_000_000, 100.0),
            (trade_start + 500_000_000, 100.0),
            (trade_start + 1_000_000_000, 102.0),
            (trade_start + 1_050_000_000, 102.5),
            (trade_start + 1_200_000_000, 97.0),
            (trade_start + 1_350_000_000, 97.0),
            (trade_start + 1_550_000_000, 97.0),
            (trade_start + 1_600_000_000, 100.0),
            (trade_start + 4_900_000_000, 100.0),
            (trade_start + 5_000_000_000, 102.5),
            (trade_start + 5_100_000_000, 102.5),
            (trade_start + 7_000_000_000, 100.0),
        ]
        # Keep Maker fresh with periodic updates
        mak_events = [
            (trade_start - 100_000_000, 100.0),
            (trade_start + 200_000_000, 100.0),
            (trade_start + 600_000_000, 100.0),
            (trade_start + 950_000_000, 100.0),
            (trade_start + 1_150_000_000, 100.5),  # > t+1.10s (after 100ms of ep1), <= t+1.50s (500ms of ep1)
            (trade_start + 1_500_000_000, 100.0),  # 300ms after ep2 (at 1.2s) -> 500ms/1000ms of ep2 sees 100.0 (<100.5)
            (trade_start + 1_900_000_000, 100.0),
            (trade_start + 2_300_000_000, 100.0),
            (trade_start + 4_950_000_000, 100.0),
            (trade_start + 5_050_000_000, 100.1),  # 50ms after ep3 -> valid at 100ms (before iso at 5.2s!)
            (trade_start + 5_300_000_000, 100.1),
            (trade_start + 5_700_000_000, 100.1),
            (trade_start + 6_100_000_000, 100.1),
            (trade_start + 6_600_000_000, 100.0),
        ]
        bin_ts = np.array([x[0] for x in bin_events], dtype=np.int64)
        bin_mid = np.array([x[1] for x in bin_events], dtype=np.float64)
        mak_ts = np.array([x[0] for x in mak_events], dtype=np.int64)
        mak_mid = np.array([x[1] for x in mak_events], dtype=np.float64)
        iso = [(trade_start + 5_200_000_000, trade_start + 6_500_000_000)]

        res = bea.compute_native_bbo_signal_health(
            date_utc="2026-11-25",
            symbol="TEST",
            binance_visible_ns=bin_ts,
            binance_mid=bin_mid,
            maker_l1_local_ns=mak_ts,
            maker_l1_mid=mak_mid,
            grid=grid,
            basis=basis,
            sigma=sigma,
            trade_start_ns=trade_start,
            trade_stop_ns=trade_stop,
            day_end_ns=day_end,
            isolation_intervals=iso,
        )
        # Exactly 3 episodes: +1 at 1.0s (not double counted at 1.05s), -1 at 1.2s (flip), +1 at 5.0s
        self.assertEqual(res["episodes"]["total_activations"], 3)
        self.assertEqual(res["episodes"]["positive_activations"], 2)
        self.assertEqual(res["episodes"]["negative_activations"], 1)
        # At 500ms & 1000ms, episode #3 overlaps isolation [5.2s, 6.5s) -> MUST be excluded, NOT counted as unchanged!
        self.assertEqual(res["directional_prediction"]["500"]["excluded_isolation_overlap"], 1)
        self.assertEqual(res["directional_prediction"]["500"]["valid_count"], 2)
        self.assertEqual(res["directional_prediction"]["1000"]["excluded_isolation_overlap"], 1)
        self.assertEqual(res["directional_prediction"]["1000"]["valid_count"], 2)
        # At 100ms, all 3 episodes finish before 5.2s isolation!
        self.assertEqual(res["directional_prediction"]["100"]["excluded_isolation_overlap"], 0)
        self.assertEqual(res["directional_prediction"]["100"]["valid_count"], 3)
        self.assertEqual(res["source_book"], "native_bbo_only")
        self.assertFalse(res["engine_l2_identity_assumed"])

    def test_toxicity_definitions_and_zero_denominator_none(self):
        """Normal/severe toxicity uses shared inclusive <= glft_p10, excludes unevaluable, None on 0-denom."""
        # 10 glft fills: tm_500ms = [-10, -5, -5, -2, -1, 0, 1, 2, 3, 4]
        # p10 of 10 values (linear interp at 0.9 index): -5.5 -> wait, test tie inclusivity explicitly!
        tm500 = np.array([-10.0, -5.0, -5.0, -2.0, -1.0, 0.0, 1.0, 2.0, 3.0, 4.0])
        ann = {
            "fill_notional_usdt": np.full(10, 80.0),
            "total_markout_100ms_bps": tm500.copy(),
            "total_fresh_100ms": np.ones(10, dtype=bool),
            "future_quote_updated_100ms": np.ones(10, dtype=bool),
            "total_markout_500ms_bps": tm500.copy(),
            "total_fresh_500ms": np.array([True] * 9 + [False]),  # 9 valid fills -> p10 at index 0.8 = -6.0
            "future_quote_updated_500ms": np.ones(10, dtype=bool),
            "total_markout_1000ms_bps": np.array([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]),  # 0 toxic!
            "total_fresh_1000ms": np.ones(10, dtype=bool),
            "future_quote_updated_1000ms": np.ones(10, dtype=bool),
        }
        thresholds = bea.compute_glft_severe_thresholds(ann)
        # On 1000ms all markouts are positive -> severe_toxic_count MUST be 0 (requires tm < 0!)
        self.assertEqual(thresholds["1000"]["normal_toxic_count"], 0)
        self.assertEqual(thresholds["1000"]["severe_toxic_count"], 0)

        cls = {
            "signal_class": np.array([
                "threatened", "threatened", "inactive", "inactive", "signal_unevaluable",
                "inactive", "threatened", "opposite", "inactive", "threatened",
            ]),
            "unevaluable_reason": np.array(["", "", "", "", "isolation_window", "", "", "", "", ""]),
            "signal_unevaluable": np.array([False, False, False, False, True, False, False, False, False, False]),
            "inactive_binance_quiet_gt_250ms": np.zeros(10, dtype=bool),
        }
        diag = bea.compute_toxicity_diagnostics(
            date_utc="2026-11-25",
            symbol="BTC",
            glft_annotated=ann,
            glft_classified=cls,
            glft_thresholds=thresholds,
        )
        h500 = diag["horizons"]["500"]
        # Fill 4 is signal_unevaluable, fill 9 is missing future quote -> 8 evaluated fills!
        self.assertEqual(h500["evaluated_fills"], 8)
        self.assertEqual(h500["excluded_signal_unevaluable"], 1)
        self.assertEqual(h500["excluded_missing_future_quote"], 1)
        self.assertEqual(h500["excluded_either"], 2)
        # Among 8 evaluated (indices 0,1,2,3,5,6,7,8):
        # warned (threatened) = indices 0 (-10), 1 (-5), 6 (+1) -> TP=2, FP=1
        # normal toxic (<0) = indices 0,1,2,3 -> TP=2, FN=2, TN=3
        nt = h500["normal_toxicity"]
        self.assertEqual((nt["tp"], nt["fp"], nt["fn"], nt["tn"]), (2, 1, 2, 3))
        self.assertAlmostEqual(nt["precision"], 2 / 3)
        self.assertAlmostEqual(nt["recall"], 2 / 4)
        self.assertAlmostEqual(nt["false_alarm_rate"], 1 / 3)
        # Threatened-but-positive: index 6 (+1.0 bps)
        self.assertEqual(h500["threatened_but_positive"]["count"], 1)
        self.assertAlmostEqual(h500["threatened_but_positive"]["total_markout"]["mean_bps"], 1.0)
        # On 1000ms there are 0 toxic fills -> recall & miss_rate MUST be None (not 0.0!)
        self.assertIsNone(diag["horizons"]["1000"]["normal_toxicity"]["recall"])
        self.assertIsNone(diag["horizons"]["1000"]["normal_toxicity"]["miss_rate"])

    def test_multiset_pairing_both_sides_duplicate_keys(self):
        """Strict (exch_ts, side) multiset pairing matches duplicates one-to-one and identifies unique fills."""
        base = {
            "exchange_timestamp_ns": np.array([100, 100, 200, 300], dtype=np.int64),
            "side": np.array([1, 1, -1, 1], dtype=np.int64),
        }
        comp = {
            "exchange_timestamp_ns": np.array([100, 200, 400], dtype=np.int64),
            "side": np.array([1, -1, -1], dtype=np.int64),
        }
        sh_b, sh_c = bea.pair_fill_ids_both(base, comp)
        self.assertEqual(sh_b.tolist(), [True, False, True, False])
        self.assertEqual(sh_c.tolist(), [True, True, False])

    def test_shadow_5d_parity_blocks_on_mismatch(self):
        """Shadow 5D parity passes on identical inputs and cleanly flags first_diff on any mismatch."""
        fills = {
            "exchange_timestamp_ns": np.array([1000, 2000], dtype=np.int64),
            "side": np.array([1, -1], dtype=np.int64),
            "local_observed_ns": np.array([2000, 3000], dtype=np.int64),
            "exec_price": np.array([100.0, 101.0], dtype=np.float64),
            "exec_qty": np.array([1.0, 1.0], dtype=np.float64),
        }
        trading = {
            "submissions": 10, "cancel_requests": 8,
            "end_net_marked_equity_usdt": 1.0, "fee_usdt": 0.1,
            "balance_usdt": 1.1, "end_position_contracts": 0.0, "trading_value_usdt": 201.0,
        }
        dt = np.dtype([("timestamp", np.int64), ("position", np.float64), ("balance", np.float64)])
        rec = np.array([(100, 0.0, 0.0), (200, 1.0, -100.0)], dtype=dt)
        cls = np.array(["threatened", "inactive"])

        ok_res = bea.verify_shadow_replay_full_parity(
            base_fills=fills, shadow_fills=fills,
            base_trading=trading, shadow_trading=trading,
            base_records=rec, shadow_records=rec.copy(),
            base_decisions=50, shadow_decisions=50,
            base_max_ops=5, shadow_max_ops=5,
            common_glft_class=cls, shadow_glft_class=cls.copy(),
        )
        self.assertTrue(ok_res["parity_verified"])
        self.assertIsNone(ok_res["first_diff"])

        # Inject a 1-fill signal class mismatch -> must block cleanly
        bad_cls = np.array(["inactive", "inactive"])
        fail_res = bea.verify_shadow_replay_full_parity(
            base_fills=fills, shadow_fills=fills,
            base_trading=trading, shadow_trading=trading,
            base_records=rec, shadow_records=rec.copy(),
            base_decisions=50, shadow_decisions=50,
            base_max_ops=5, shadow_max_ops=5,
            common_glft_class=cls, shadow_glft_class=bad_cls,
        )
        self.assertFalse(fail_res["parity_verified"])
        self.assertEqual(fail_res["first_diff"]["dimension"], "common_signal_classification_exact")

    def test_real_audit_gap_isolation_labels_1124_1125_1126(self):
        """Real frozen audit gap CSV produces exact labeled isolation windows for 11-24, 11-25, 11-26."""
        gap_csv = ROOT / "reports/data_audit_20261123_20261129/connection_gap_intervals.csv"
        with gap_csv.open("r", encoding="utf-8", newline="") as fh:
            gap_rows = list(csv.DictReader(fh))

        for dt, sym, expected_cat in (
            ("2026-11-24", "SUI", "maker_book_anomaly"),
            ("2026-11-25", "BTC", "signal_gap"),
            ("2026-11-26", "DOGE", "signal_gap"),
        ):
            ds = int(datetime.strptime(dt, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()) * NS
            _, recs = elig.build_strategy_isolation_intervals(
                signal_exchange="binance_futures",
                making_exchange="bybit_linear",
                base_symbol=sym,
                day_start_ns=ds,
                day_end_ns=ds + 86_400 * NS,
                audit_gap_rows=gap_rows,
                date_utc=dt,
            )
            labeled = bea.annotate_isolation_records(recs)
            cats = [r["isolation_category"] for r in labeled]
            self.assertTrue(
                any(expected_cat in c for c in cats),
                f"Expected {expected_cat} in {dt} {sym} isolation categories, got {cats}",
            )

    def test_end_to_end_empirical_v2_on_synthetic_hbt(self):
        """End-to-end real hftbacktest==2.4.4 test of enable_empirical_v2_analytics=True."""
        import tempfile
        import test_bybit_day1_acceptance as d1t
        from tokyo_l2_research_stages import run_models_on_arrays
        import bybit_empirical_batch as beb

        with tempfile.TemporaryDirectory(prefix="emp_v2_e2e_") as tmp:
            tdir = pathlib.Path(tmp)
            syn = d1t._build_synthetic_bybit_btc_session(tdir, train_minutes=10, trade_minutes=4)
            cfg = beb.build_frozen_bybit_config("BTC", "2026-11-28", None)
            cfg["strategy"]["trade_minutes"] = 4
            iso_start = syn["day_start_ns"] + 660 * NS
            iso_end = iso_start + 1_500_000_000
            iso_tuples = [(iso_start, iso_end)]
            iso_recs = [{
                "index": 0, "start_ns": iso_start, "end_ns": iso_end, "duration_ms": 1500.0,
                "channels": ["binance_futures:bookTicker"], "sources": ["audit:binance_futures:bookTicker:dual_conn_gap:test"],
                "any_unplanned": True,
            }]
            curves_path = tdir / "test_curves.npz"
            res = run_models_on_arrays(
                config=cfg,
                date_utc="2026-11-28",
                hbt_path=syn["hbt_path"],
                bbo_local_ns=syn["bbo_local_ns"],
                bbo_mid=syn["bbo_mid"],
                maker_l1_local_ns=syn["maker_l1_local_ns"],
                maker_l1_exch_ns=syn["maker_l1_exch_ns"],
                maker_l1_mid=syn["maker_l1_mid"],
                contract_spec=syn["contract_spec"],
                day_start_ns=syn["day_start_ns"],
                day_end_ns=syn["day_end_ns"],
                roi_low=59_000.0,
                roi_high=61_000.0,
                episodes=[],
                isolation_intervals=iso_tuples,
                enable_empirical_v2_analytics=True,
                isolation_records=iso_recs,
                curves_out_path=curves_path,
            )
            emp = res["empirical_v2"]
            self.assertTrue(emp["shadow_full_5d_parity"]["parity_verified"], emp["shadow_full_5d_parity"])
            self.assertFalse(emp["mechanism_analysis_blocked"])
            self.assertEqual(
                emp["common_signal_stratification"]["models"]["glft"]["stratum_counts"],
                emp["toxicity_diagnostics"]["stratum_counts"],
            )
            self.assertTrue(emp["isolation_provenance"]["shared_four_model_isolation_windows_identical"])
            self.assertEqual(emp["isolation_provenance"]["intervals"][0]["isolation_category"], "signal_gap")
            for m in ("both_1p0", "defensive_1p0", "risk_side_pause"):
                self.assertIn(m, emp["shared_and_unique_fills"]["vs_models"])
            self.assertTrue(curves_path.is_file())
            import re
            curve_key_re = re.compile(
                r"^(model_names|"
                r"curve_(glft|both_1p0|defensive_1p0|risk_side_pause)_(t_s|gross_pnl_usdt|pos_contracts)|"
                r"fills_(glft|both_1p0|defensive_1p0|risk_side_pause)_(side|notional_usdt|signal_class_id|tm_(100|500|1000)ms|fresh_(100|500|1000)ms))$"
            )
            with np.load(curves_path, allow_pickle=False) as zc:
                self.assertIn("curve_glft_gross_pnl_usdt", zc.files)
                self.assertIn("fills_both_1p0_tm_500ms", zc.files)
                for k in zc.files:
                    self.assertRegex(k, curve_key_re, f"Unexpected curves NPZ key: {k}")

            # Scheme B audited evaluation fields
            self.assertEqual(emp["evaluation_protocol"], "audited_scheme_b_v2")
            self.assertIn("frozen_public_signal", emp)
            self.assertIn("market_microstructure", emp)
            self.assertIn("audited_eval_v2", emp)
            self.assertIn("legacy_eval_comparison", emp)
            aud_v2 = emp["audited_eval_v2"]
            self.assertTrue(aud_v2["audit_2_3_warmup_boundary"]["strict_warmup_gate_passed"])
            self.assertEqual(aud_v2["audit_2_3_warmup_boundary"]["decisions_before_strict_600s"], 0)
            self.assertEqual(aud_v2["audit_2_3_warmup_boundary"]["submits_before_strict_600s"], 0)
            self.assertEqual(aud_v2["audit_2_3_warmup_boundary"]["cancels_before_strict_600s"], 0)
            self.assertEqual(aud_v2["audit_2_3_warmup_boundary"]["fills_before_strict_600s"], 0)
            for m in ("glft", "both_1p0", "defensive_1p0", "risk_side_pause"):
                self.assertIn("1", aud_v2["markout_8h_by_model"][m]["clocks"]["local"]["horizons"])
                self.assertIn("500", aud_v2["markout_8h_by_model"][m]["clocks"]["exchange"]["horizons"])

            # Trading-path invariance vs enable_empirical_v2_analytics=False
            res_plain = run_models_on_arrays(
                config=cfg,
                date_utc="2026-11-28",
                hbt_path=syn["hbt_path"],
                bbo_local_ns=syn["bbo_local_ns"],
                bbo_mid=syn["bbo_mid"],
                maker_l1_local_ns=syn["maker_l1_local_ns"],
                maker_l1_exch_ns=syn["maker_l1_exch_ns"],
                maker_l1_mid=syn["maker_l1_mid"],
                contract_spec=syn["contract_spec"],
                day_start_ns=syn["day_start_ns"],
                day_end_ns=syn["day_end_ns"],
                roi_low=59_000.0,
                roi_high=61_000.0,
                episodes=[],
                isolation_intervals=iso_tuples,
                enable_empirical_v2_analytics=False,
            )
            for m in ("glft", "both_1p0", "defensive_1p0", "risk_side_pause"):
                t_aud = res["models"][m]["trading"]
                t_pln = res_plain["models"][m]["trading"]
                self.assertEqual(t_aud["engine_fills"], t_pln["engine_fills"])
                self.assertEqual(t_aud["submissions"], t_pln["submissions"])
                self.assertEqual(t_aud["cancel_requests"], t_pln["cancel_requests"])
                self.assertAlmostEqual(t_aud["gross_marked_pnl_usdt"], t_pln["gross_marked_pnl_usdt"], places=10)
                self.assertAlmostEqual(t_aud["rms_inventory_contracts"], t_pln["rms_inventory_contracts"], places=10)

            # Reference parity check passes on exact match and fails on injected diff
            ref_map = {}
            for r in res_plain["stage5a"]["table"]:
                m = r["model"]
                ref_map[("2026-11-28", "BTC", m)] = {
                    "fills": r["fills"],
                    "buy_fills": r["buy_fills"],
                    "sell_fills": r["sell_fills"],
                    "submissions": r["submits"],
                    "cancel_requests": r["cancels"],
                    "max_ops_per_sec": r["max_order_ops_per_s"],
                    "decisions": res_plain["models"][m]["decisions"],
                    "turnover_usdt": r["turnover_usdt"],
                    "gross_marked_pnl_usdt": r["gross_marked_pnl_usdt"],
                    "rms_inventory_contracts": r["rms_inventory_contracts"],
                }
            chk_ok = beb._verify_day_against_reference("2026-11-28", "BTC", res, ref_map)
            self.assertTrue(chk_ok["passed"], chk_ok)
            ref_map[("2026-11-28", "BTC", "glft")]["fills"] += 1
            chk_bad = beb._verify_day_against_reference("2026-11-28", "BTC", res, ref_map)
            self.assertFalse(chk_bad["passed"])
            self.assertIn("fills", chk_bad["diffs"]["glft"])

    def test_market_microstructure_metrics_msg_vs_price_change(self):
        """Distinguish raw BBO message arrival rate from true price-change rate and compute TW spread median."""
        t0 = 1_795_564_800 * NS
        trade_start = t0 + 600 * NS
        trade_stop = trade_start + 10 * NS
        # 10 messages over 10s (1 Hz msg rate), but only 3 price changes (at indices 2, 5, 8)
        ts = np.array([trade_start + i * NS for i in range(10)], dtype=np.int64)
        bid = np.array([100.0, 100.0, 100.1, 100.1, 100.1, 100.2, 100.2, 100.2, 100.0, 100.0], dtype=np.float64)
        ask = np.array([100.1, 100.1, 100.2, 100.2, 100.2, 100.4, 100.4, 100.4, 100.1, 100.1], dtype=np.float64)
        mid = 0.5 * (bid + ask)
        bqty = np.array([10.0, 12.0, 12.0, 12.0, 15.0, 15.0, 15.0, 15.0, 15.0, 15.0], dtype=np.float64)
        aqty = np.full(10, 10.0, dtype=np.float64)

        ms = bea.compute_market_microstructure_metrics(
            date_utc="2026-11-28",
            symbol="TEST",
            maker_l1_local_ns=ts,
            maker_l1_mid=mid,
            maker_l1_bid=bid,
            maker_l1_ask=ask,
            maker_l1_bid_qty=bqty,
            maker_l1_ask_qty=aqty,
            trade_start_ns=trade_start,
            trade_stop_ns=trade_stop,
            maker_invalid_intervals=[],
        )
        self.assertEqual(ms["bbo_message_arrivals"]["count"], 10)
        self.assertAlmostEqual(ms["bbo_message_arrivals"]["rate_hz"], 1.0, places=6)
        self.assertEqual(ms["bbo_price_changes"]["count"], 3)
        self.assertAlmostEqual(ms["bbo_price_changes"]["rate_hz"], 0.3, places=6)
        self.assertEqual(ms["bbo_price_or_size_changes"]["count"], 5)  # +2 qty changes at idx 1, 4
        # 7s with ~10 bps spread (0.1/100.05) and 3s with ~20 bps spread (0.2/100.3) -> median ~9.995 bps
        self.assertAlmostEqual(ms["relative_spread"]["tw_median_bps"], 10_000.0 * 0.1 / 100.05, places=2)
        self.assertIsNotNone(ms["volatility_1s"]["log_return_std_bps"])

    def test_causal_frozen_classifier_quiet_binance_is_inactive(self):
        """Quiet Binance (>250ms outside isolation) is classified as inactive, NOT signal_unevaluable."""
        t0 = 1_795_564_800 * NS
        trade_start = t0 + 600 * NS
        seq_ts = np.array([trade_start, trade_start + 1 * NS, trade_start + 2 * NS, trade_start + 3 * NS], dtype=np.int64)
        seq_act = np.array([0, 1, 0, 0], dtype=np.int8)
        seq_dir = np.array([0, 1, 0, 0], dtype=np.int8)
        seq_gap = np.array([0.0, 5.0, 0.0, 0.0], dtype=np.float64)
        seq_val = np.array([1, 1, 0, 0], dtype=np.int8)  # index 2: quiet Binance (>250ms); index 3: isolation
        seq_iso = np.array([0, 0, 0, 1], dtype=np.int8)

        # 4 fills whose deadlines land in slots 0, 1 (sell -> threatened), 2 (quiet -> inactive!), 3 (iso -> uneval)
        lat = 1_000_000
        grd = 1_000
        fills = {
            "exchange_timestamp_ns": np.array([
                trade_start + 500_000 + lat + grd,
                trade_start + 1_500_000_000 + lat + grd,
                trade_start + 2_500_000_000 + lat + grd,
                trade_start + 3_500_000_000 + lat + grd,
            ], dtype=np.int64),
            "side": np.array([1, -1, 1, -1], dtype=np.int64),
        }
        cls = bea.classify_fills_from_frozen_sequence_causal(
            fills, seq_ts, seq_act, seq_dir, seq_gap, seq_val, seq_iso,
            order_entry_latency_ns=lat, guard_ns=grd, trade_start_ns=trade_start,
            isolation_intervals=[(trade_start + 3 * NS, trade_start + 4 * NS)],
        )
        self.assertEqual(cls["signal_class"].tolist(), ["inactive", "threatened", "inactive", "signal_unevaluable"])
        self.assertEqual(cls["inactive_binance_quiet_gt_250ms"].tolist(), [False, False, True, False])


if __name__ == "__main__":
    unittest.main()
