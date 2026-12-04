#!/usr/bin/env python3
"""Unit & real hftbacktest==2.4.4 end-to-end tests for Section 5.4 BTC direction controls."""
from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import btc_direction_controls as bdc
import test_bybit_day1_acceptance as d1t
from core_glft_engine import run_core_glft
from cross_exchange_signal import exact_moments_5s
from hftbacktest import BacktestAsset, ROIVectorMarketDepthBacktest, Recorder
from tokyo_l2_bt_cache import converter_code_sha256
from tokyo_l2_exchange_adapters import compute_strategy_scenario

EXPECTED_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
NS = 1_000_000_000


class TestBtcDirectionControls(unittest.TestCase):
    def test_redline_converter_sha256_untouched(self) -> None:
        root = Path(__file__).resolve().parent
        sha = converter_code_sha256([
            root / "tokyo_l2_bt_stream_convert.py",
            root / "tokyo_l2_bt_convert.py",
            root / "tokyo_l2_exchange_adapters.py",
        ])
        self.assertEqual(sha, EXPECTED_CONVERTER_SHA256)

    def test_symmetric_widen_respects_20_level_depth_cap(self) -> None:
        _, _, wb, wa = bdc._quoted_ticks_symmetric_widen(
            mid=1000.0, pos=0.0, skew=0.1, half=1.0, bid=999, ask=1001,
            beta=1.0, abs_shift_ticks=50.0, clamp_mode="unified",
        )
        self.assertEqual(wb, 949)
        self.assertEqual(wa, 1051)
        wb_c, wa_c = bdc.cap_quotes_to_visible_depth(wb, wa, 980, 1020, 999, 1001)
        self.assertEqual(wb_c, 980)
        self.assertEqual(wa_c, 1020)

    def test_end_to_end_freeze_consistency_and_all_five_controls(self) -> None:
        with tempfile.TemporaryDirectory(prefix="dir_ctrl_e2e_") as td:
            syn = d1t._build_synthetic_bybit_btc_session(Path(td), train_minutes=10, trade_minutes=4)
            day_start_ns = int(syn["day_start_ns"])
            day_end_ns = int(syn["day_end_ns"])
            trade_start_ns = day_start_ns + 600 * NS
            trade_minutes = 4
            trade_steps = trade_minutes * 600
            trade_stop_ns = min(day_end_ns, trade_start_ns + trade_steps * 100_000_000)

            b_ts = np.asarray(syn["bbo_local_ns"], dtype=np.int64).copy()
            b_mid = np.asarray(syn["bbo_mid"], dtype=np.float64).copy()
            # Inject an immediate positive->negative direction flip & a 500ms silence inside trading window
            flip_t = trade_start_ns + 40 * NS
            mask_pos = (b_ts >= flip_t) & (b_ts < flip_t + 500_000_000)
            mask_neg = (b_ts >= flip_t + 500_000_000) & (b_ts < flip_t + 1_000_000_000)
            b_mid[mask_pos] += 15.0
            b_mid[mask_neg] -= 15.0
            gap_t = trade_start_ns + 100 * NS
            keep_gap = ~((b_ts >= gap_t) & (b_ts < gap_t + 600_000_000))
            b_ts = np.ascontiguousarray(b_ts[keep_gap], dtype=np.int64)
            b_mid = np.ascontiguousarray(b_mid[keep_gap], dtype=np.float64)

            g_loc = np.ascontiguousarray(syn["maker_l1_local_ns"], dtype=np.int64)
            g_exch = np.ascontiguousarray(syn["maker_l1_exch_ns"], dtype=np.int64)
            g_mid = np.ascontiguousarray(syn["maker_l1_mid"], dtype=np.float64)
            keep_last = np.r_[g_loc[:-1] != g_loc[1:], True]
            g_ts_dedup = np.ascontiguousarray(g_loc[keep_last], dtype=np.int64)
            g_mid_dedup = np.ascontiguousarray(g_mid[keep_last], dtype=np.float64)

            pre_mask = g_loc < trade_start_ns
            pre_mid = float(np.median(g_mid[pre_mask]))
            scenario = compute_strategy_scenario(
                pre_mid, syn["contract_spec"],
                target_notional_usdt=80.0, risk_aversion_per_usdt=50.0, inventory_multiple=20,
            )
            grid, basis, sigma, _ = exact_moments_5s(b_ts, b_mid, g_ts_dedup, g_mid_dedup, trade_start_ns, trade_stop_ns)
            iso = np.array([[trade_start_ns + 70 * NS, trade_start_ns + 72 * NS]], dtype=np.int64)
            iso_list = [(int(iso[0, 0]), int(iso[0, 1]))]

            def make_asset():
                return (
                    BacktestAsset()
                    .data([str(syn["hbt_path"])])
                    .linear_asset(scenario["ctval"])
                    .constant_order_latency(1_000_000, 1_000_000)
                    .power_prob_queue_model(2.0)
                    .no_partial_fill_exchange()
                    .trading_value_fee_model(scenario["maker_fee_rate"], scenario["taker_fee_rate"])
                    .tick_size(scenario["tick"])
                    .lot_size(scenario["lot"])
                    .roi_lb(59_000.0)
                    .roi_ub(61_000.0)
                    .last_trades_capacity(20_000)
                )

            # 1. Witness shared_start
            w_eng = ROIVectorMarketDepthBacktest([make_asset()])
            w_diag = np.zeros(12, dtype=np.float64)
            w_raw = run_core_glft(
                w_eng, b_ts, b_mid, trade_steps,
                0.0, grid, basis, sigma, 0, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                None, trade_stop_ns, None, False, 0, 0.0, np.inf,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                cap_depth_at_visible_levels=False, forced_start_ns=0,
                gate_book_local_ns=g_loc, gate_book_exchange_ns=g_exch,
                depth_is_20_level_snapshot=False, diagnostics=w_diag,
                quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                isolation_intervals_ns=iso,
            )
            w_eng.close()
            self.assertEqual(w_diag[5], 1.0)
            shared_start = int(w_raw[-3]) + int(w_diag[3])

            # 2. Ground-truth core_glft_engine both_1p0
            c_eng = ROIVectorMarketDepthBacktest([make_asset()])
            c_rec = Recorder(c_eng.num_assets, trade_steps + 100)
            c_diag = np.zeros(12, dtype=np.float64)
            c_iso = np.zeros(6, dtype=np.int64)
            c_raw = run_core_glft(
                c_eng, b_ts, b_mid, trade_steps,
                1.0, grid, basis, sigma, 1, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                c_rec.recorder, trade_stop_ns, None, False, 0, 0.0, np.inf,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                cap_depth_at_visible_levels=False, forced_start_ns=shared_start,
                gate_book_local_ns=g_loc, gate_book_exchange_ns=g_exch,
                depth_is_20_level_snapshot=False, diagnostics=c_diag,
                quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                isolation_intervals_ns=iso, isolation_stats=c_iso,
            )
            c_eng.close()

            # 3. Freeze public signal sequence
            f_eng = ROIVectorMarketDepthBacktest([make_asset()])
            frozen = bdc.freeze_public_signal_sequence_numba(
                f_eng, b_ts, b_mid, trade_steps,
                grid, basis, sigma,
                scenario["tick"], 1, trade_stop_ns, shared_start,
                "physical_1tick_poisson", "microsecond", iso, True,
            )
            f_eng.close()
            f_sum = bdc.summarize_frozen_signal_sequence(frozen, "2026-11-28", "BTC")
            self.assertGreater(f_sum["episodes"]["total_continuous_episodes"], 0)
            self.assertGreater(f_sum["explicit_timer_stats"]["expire_250ms_timer_ticks"], 0)

            # 4. Run live traced both_1p0 & verify exact match against core_glft_engine
            l_eng = ROIVectorMarketDepthBacktest([make_asset()])
            l_rec = Recorder(l_eng.num_assets, trade_steps + 100)
            l_diag = np.zeros(12, dtype=np.float64)
            l_iso = np.zeros(6, dtype=np.int64)
            l_raw, l_tr = bdc.run_live_both_1p0_traced_numba(
                l_eng, b_ts, b_mid, trade_steps, 1.0,
                grid, basis, sigma, scenario["gamma_code"],
                scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                l_rec.recorder, trade_stop_ns, 0, "physical_1tick_poisson",
                True, "unified", False, shared_start,
                g_loc, g_exch, False, l_diag, 1, "microsecond", iso, l_iso,
            )
            l_records = l_rec.get(0).copy()
            l_eng.close()

            self.assertEqual(int(l_raw[7]), int(c_raw[7]))
            self.assertEqual(int(l_raw[8]), int(c_raw[8]))
            self.assertEqual(int(l_raw[11]), int(c_raw[11]))
            self.assertAlmostEqual(float(l_raw[18]), float(c_raw[18]), places=9)
            self.assertTrue(np.array_equal(l_iso, c_iso))

            # 5. Run frozen both_1p0 & verify ALL 7 dimensions pass!
            seq_ts, _, seq_act, seq_dir, _, seq_abs_sh, seq_ep = frozen[:7]
            empty_signs = np.zeros(1, dtype=np.int8)
            fr_eng = ROIVectorMarketDepthBacktest([make_asset()])
            fr_rec = Recorder(fr_eng.num_assets, trade_steps + 100)
            fr_diag = np.zeros(12, dtype=np.float64)
            fr_iso = np.zeros(6, dtype=np.int64)
            fr_raw, fr_tr = bdc.run_frozen_signal_glft_numba(
                fr_eng, b_ts, seq_ts, seq_act, seq_dir, seq_abs_sh, seq_ep,
                bdc.DIR_MODE_REAL, empty_signs, trade_steps, 1.0,
                scenario["gamma_code"], scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                fr_rec.recorder, trade_stop_ns, 0, "physical_1tick_poisson",
                True, "unified", False, shared_start,
                g_loc, g_exch, fr_diag, 1, iso, fr_iso, True,
            )
            fr_records = fr_rec.get(0).copy()
            fr_eng.close()

            l_rep, l_fills = bdc.evaluate_model_run(
                model_name="both_1p0_live", raw=l_raw, records=l_records, diag=l_diag, iso_stats=l_iso,
                active_iso_list=iso_list, scenario=scenario, date_utc="2026-11-28",
                day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
                shared_start=shared_start, maker_ts_dedup=g_ts_dedup, maker_mid_dedup=g_mid_dedup,
                frozen_seq=frozen, glft_p10_by_h={"100": -2.0, "500": -2.5, "1000": -3.0},
                supplementary_rates_bps=[0.0, 2.0, -0.5],
            )
            fr_rep, fr_fills = bdc.evaluate_model_run(
                model_name="both_1p0_frozen", raw=fr_raw, records=fr_records, diag=fr_diag, iso_stats=fr_iso,
                active_iso_list=iso_list, scenario=scenario, date_utc="2026-11-28",
                day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
                shared_start=shared_start, maker_ts_dedup=g_ts_dedup, maker_mid_dedup=g_mid_dedup,
                frozen_seq=frozen, glft_p10_by_h={"100": -2.0, "500": -2.5, "1000": -3.0},
                supplementary_rates_bps=[0.0, 2.0, -0.5],
            )

            live_pkg = {**l_rep, "fills": l_fills, "records": l_records, "traces": l_tr}
            froz_pkg = {**fr_rep, "fills": fr_fills, "records": fr_records, "traces": fr_tr}
            cons = bdc.verify_live_vs_frozen_consistency(live_pkg=live_pkg, frozen_pkg=froz_pkg)
            self.assertTrue(cons["consistency_verified"], f"7D consistency failed: {cons['first_diff']}")
            self.assertIsNone(cons["first_diff"])

            # 6. Deliberate 1-op perturbation FAILS loudly
            bad_tr = list(fr_tr)
            if len(bad_tr[0]) > 0:
                bad_px = bad_tr[3].copy()
                bad_px[0] += 1
                bad_tr[3] = bad_px
                bad_cons = bdc.verify_live_vs_frozen_consistency(
                    live_pkg=live_pkg, frozen_pkg={**froz_pkg, "traces": tuple(bad_tr)}
                )
                self.assertFalse(bad_cons["consistency_verified"])
                self.assertEqual(bad_cons["first_diff"]["dimension"], "dim3_order_ops_exact")

            # 7. Run reverse, random (seeds 0 & 1), symmetric_widen, both_side_pause
            n_ep = f_sum["episodes"]["total_continuous_episodes"]
            signs0, meta0 = bdc.draw_random_episode_signs(n_ep, 0)
            signs1, meta1 = bdc.draw_random_episode_signs(n_ep, 1)
            self.assertNotEqual(meta0["signs_sha256"], meta1["signs_sha256"])

            for mname, dmode, sarr in (
                ("reverse_direction", bdc.DIR_MODE_REVERSE, empty_signs),
                ("random_direction_seed_0", bdc.DIR_MODE_RANDOM, signs0),
                ("random_direction_seed_1", bdc.DIR_MODE_RANDOM, signs1),
                ("symmetric_widen", bdc.DIR_MODE_SYMMETRIC_WIDEN, empty_signs),
                ("both_side_pause", bdc.DIR_MODE_BOTH_SIDE_PAUSE, empty_signs),
            ):
                eng = ROIVectorMarketDepthBacktest([make_asset()])
                rec = Recorder(eng.num_assets, trade_steps + 100)
                dg = np.zeros(12, dtype=np.float64)
                ist = np.zeros(6, dtype=np.int64)
                rw, _ = bdc.run_frozen_signal_glft_numba(
                    eng, b_ts, seq_ts, seq_act, seq_dir, seq_abs_sh, seq_ep,
                    dmode, sarr, trade_steps, 1.0,
                    scenario["gamma_code"], scenario["tick"], scenario["ctval"], scenario["qty"], scenario["position_cap"],
                    rec.recorder, trade_stop_ns, 0, "physical_1tick_poisson",
                    True, "unified", False, shared_start,
                    g_loc, g_exch, dg, 1, iso, ist, False,
                )
                recs = rec.get(0).copy()
                eng.close()
                rep, _ = bdc.evaluate_model_run(
                    model_name=mname, raw=rw, records=recs, diag=dg, iso_stats=ist,
                    active_iso_list=iso_list, scenario=scenario, date_utc="2026-11-28",
                    day_end_ns=day_end_ns, trade_minutes=trade_minutes, trade_stop_ns=trade_stop_ns,
                    shared_start=shared_start, maker_ts_dedup=g_ts_dedup, maker_mid_dedup=g_mid_dedup,
                    frozen_seq=frozen, glft_p10_by_h={"100": -2.0, "500": -2.5, "1000": -3.0},
                    supplementary_rates_bps=[0.0, 2.0, -0.5],
                )
                self.assertTrue(rep["stage1"]["accounting_closed"])
                self.assertIn("threatened", rep["markout_and_toxicity"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
