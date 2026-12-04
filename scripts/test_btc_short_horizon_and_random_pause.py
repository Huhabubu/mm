#!/usr/bin/env python3
"""End-to-end unit & integration tests on real `hftbacktest==2.4.4` for:
  - Red-line converter SHA-256 preservation
  - Section 2.1 shadow quote unified vs legacy divergence & 5D baseline parity
  - Section 2.2 channel-aware abnormal interval markout audit (maker anomaly vs Binance-only gap)
  - Section 2.3 cross-day `-8ms` warmup boundary quantification
  - Section 3 8-horizon dual-clock Markout, quote-update coverage, toxicity & shared/unique
  - Section 4.2/4.3 hour-stratified circular-shift random pause schedules (exact ns matching)
  - Section 4.4 no-op timer zero-perturbation test & `both_side_pause` reproduction
  - Section 4.6 fixed-baseline risk-timing identification comparison
"""
from __future__ import annotations

import os
from pathlib import Path
import sys
import tempfile
import unittest

import numpy as np

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "scripts"))

from hftbacktest import (
    BUY_EVENT,
    DEPTH_EVENT,
    DEPTH_SNAPSHOT_EVENT,
    EXCH_EVENT,
    LOCAL_EVENT,
    SELL_EVENT,
    TRADE_EVENT,
    BacktestAsset,
    ROIVectorMarketDepthBacktest,
    Recorder,
    event_dtype,
)
import btc_direction_controls as bdc
import btc_short_horizon_and_random_pause as bsrp
from core_glft_engine import run_core_glft
from core_glft_rules import quoted_ticks
from cross_exchange_signal import exact_moments_5s
from glft_calibration import STEP_NS
from tokyo_l2_bt_cache import converter_code_sha256

NS = 1_000_000_000
EXPECTED_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"


def _build_synthetic_btc_session(
    tmpdir: Path,
    *,
    day_start_ns: int = 1_795_564_800 * NS,
    seed_offset_ns: int = -8_000_000,  # -8ms cross-day seed like 2026-11-25!
    duration_s: int = 900,
):
    """Build realistic synthetic Bybit BTC HBT feed + Binance BBO + maker L1 with both
    a Bybit book anomaly and a Binance-only signal gap."""
    rng = np.random.Generator(np.random.PCG64(20261204))
    tick = 0.1
    lot = 0.001
    ctval = 1.0
    mid0 = 80000.0

    t0 = day_start_ns + seed_offset_ns
    t_end = day_start_ns + duration_s * NS

    events = []
    # Initial 5-level snapshot at t0
    for lvl in range(5):
        bp = round(mid0 - 0.05 - lvl * tick, 1)
        ap = round(mid0 + 0.05 + lvl * tick, 1)
        events.append((DEPTH_SNAPSHOT_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, t0 - 1_000_000, t0, bp, 5.0, 0, 0, 0.0))
        events.append((DEPTH_SNAPSHOT_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, t0 - 1_000_000, t0, ap, 5.0, 0, 0, 0.0))

    mak_l1_loc = [t0]
    mak_l1_exc = [t0 - 1_000_000]
    mak_l1_mid = [mid0]

    bin_loc = [t0]
    bin_mid = [mid0]

    cur_bid = round(mid0 - 0.05, 1)
    cur_ask = round(mid0 + 0.05, 1)
    cur_b_mid = mid0

    # Anomaly windows inside live session (> 600s)
    maker_anom_iv = (day_start_ns + 700 * NS, day_start_ns + 701 * NS)
    binance_gap_iv = (day_start_ns + 760 * NS, day_start_ns + 762 * NS)

    # Step every 50ms
    t = day_start_ns + 50_000_000
    step_i = 0
    while t < t_end:
        step_i += 1
        # Periodic price drift + bursts to trigger both fills and cross-exchange signals
        d_ticks = int(rng.choice([-2, -1, 0, 0, 0, 1, 2]))
        if step_i % 60 in (10, 11, 12):
            # Sharp Binance lead move (+25 ticks), then Bybit follows 25ms later
            cur_b_mid = round((cur_bid + cur_ask) / 2.0 + 2.5, 2)
            bin_loc.append(t - 10_000_000)
            bin_mid.append(cur_b_mid)
        elif step_i % 60 in (35, 36):
            # Opposite sharp Binance move (-25 ticks)
            cur_b_mid = round((cur_bid + cur_ask) / 2.0 - 2.5, 2)
            bin_loc.append(t - 10_000_000)
            bin_mid.append(cur_b_mid)
        else:
            if not (binance_gap_iv[0] <= t < binance_gap_iv[1]):
                cur_b_mid = round((cur_bid + cur_ask) / 2.0 + float(rng.normal(0.0, 0.15)), 2)
                bin_loc.append(t - 5_000_000)
                bin_mid.append(cur_b_mid)

        new_bid = round(cur_bid + d_ticks * tick, 1)
        new_ask = round(new_bid + tick, 1)
        exch_t = t - 2_000_000

        # Clear old best & set new levels
        if new_bid != cur_bid:
            events.append((DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, exch_t, t, cur_bid, 0.0, 0, 0, 0.0))
            events.append((DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, exch_t, t, cur_ask, 0.0, 0, 0, 0.0))
            events.append((DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, exch_t, t, new_bid, 3.0, 0, 0, 0.0))
            events.append((DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, exch_t, t, new_ask, 3.0, 0, 0, 0.0))
            cur_bid, cur_ask = new_bid, new_ask

        # Emit aggressive trades to trigger fills & physical 1-tick Poisson calibration
        tr_side = BUY_EVENT if (step_i % 2 == 0) else SELL_EVENT
        tr_px = round(cur_ask + 2 * tick, 1) if tr_side == BUY_EVENT else round(cur_bid - 2 * tick, 1)
        events.append((TRADE_EVENT | EXCH_EVENT | LOCAL_EVENT | tr_side, exch_t + 500_000, t + 500_000, tr_px, 0.5, 0, 0, 0.0))

        # Native maker L1 updates (pause during maker_anom_iv, STAY ALIVE during binance_gap_iv)
        if not (maker_anom_iv[0] <= t < maker_anom_iv[1]):
            mak_l1_loc.append(t)
            mak_l1_exc.append(exch_t)
            mak_l1_mid.append((cur_bid + cur_ask) / 2.0)

        t += 50_000_000

    arr = np.array(events, dtype=event_dtype)
    order = np.argsort(arr["local_ts"], kind="mergesort")
    arr = np.ascontiguousarray(arr[order])
    hbt_path = tmpdir / "synth_btc_hbt.npz"
    np.savez(hbt_path, data=arr)

    return {
        "hbt_path": str(hbt_path),
        "day_start_ns": day_start_ns,
        "day_end_ns": t_end,
        "trade_start_ns": day_start_ns + 600 * NS,
        "trade_stop_ns": t_end,
        "trade_steps": (duration_s - 600) * 10,
        "bin_loc": np.asarray(bin_loc, dtype=np.int64),
        "bin_mid": np.asarray(bin_mid, dtype=np.float64),
        "mak_loc": np.asarray(mak_l1_loc, dtype=np.int64),
        "mak_exc": np.asarray(mak_l1_exc, dtype=np.int64),
        "mak_mid": np.asarray(mak_l1_mid, dtype=np.float64),
        "iso_records": [
            {
                "start_ns": maker_anom_iv[0],
                "end_ns": maker_anom_iv[1],
                "channels": ["bybit_linear:orderbook.50", "bybit_linear:l2"],
                "sources": ["audit:bybit_linear:orderbook.50:depth_unavailable_unplanned"],
                "any_unplanned": True,
                "isolation_category": "maker_book_anomaly",
            },
            {
                "start_ns": binance_gap_iv[0],
                "end_ns": binance_gap_iv[1],
                "channels": ["binance_futures:bookTicker"],
                "sources": ["audit:binance_futures:bookTicker:dual_conn_gap"],
                "any_unplanned": True,
                "isolation_category": "signal_gap",
            },
        ],
        "tick": tick,
        "lot": lot,
        "ctval": ctval,
    }


class TestShortHorizonAndRandomPause(unittest.TestCase):
    def test_01_converter_sha256_redline(self):
        conv = converter_code_sha256([
            REPO / "scripts/tokyo_l2_bt_stream_convert.py",
            REPO / "scripts/tokyo_l2_bt_convert.py",
            REPO / "scripts/tokyo_l2_exchange_adapters.py",
        ])
        self.assertEqual(conv, EXPECTED_CONVERTER_SHA256)

    def test_02_shadow_quote_formula_divergence_unit(self):
        # Short inventory pos < 0 => reservation > mid, so reservation - half > bid (base_bid clamped to bid).
        # With negative shift_ticks = -1.2:
        #   Legacy: base_bid = min(round(100.8 - 0.5), 100) = 100 -> round(100 - 1.2) = 99
        #   Unified: raw_bid = round(100.8 - 0.5 - 1.2) = round(99.1) = 99 ... try shift = -0.6:
        #   Legacy: base_bid = 100 -> round(100 - 0.6) = 99
        #   Unified: raw_bid = round(100.8 - 0.5 - 0.6) = round(99.7) = 100!
        mid = 100.5
        pos = -1.0
        skew = 0.8
        half = 0.5
        bid, ask = 100, 101
        shift = -0.6
        base_bid, base_ask, uni_bid, uni_ask = quoted_ticks(mid, pos, skew, half, bid, ask, 1.0, shift, 1, "unified")
        leg_bid = min(round(base_bid + shift), ask - 1)
        self.assertEqual(base_bid, 100)
        self.assertEqual(leg_bid, 99)
        self.assertEqual(uni_bid, 100)
        self.assertNotEqual(leg_bid, uni_bid)

    def test_03_random_pause_schedule_exact_matching_and_direction_flip_merge(self):
        day_start = 1_795_564_800 * NS
        live_start = day_start + 600 * NS
        t_stop = day_start + 24 * 3600 * NS
        iso = [(day_start + 12 * 3600 * NS + 411_000_000, day_start + 12 * 3600 * NS + 919_000_000)]

        # Construct synthetic frozen_seq with a direction flip inside a continuous active state!
        seq_ts = np.array([
            live_start,
            live_start + 10 * NS,
            live_start + 10 * NS + 5_000_000,   # direction flip +1 -> -1 WITHOUT deactivating!
            live_start + 10 * NS + 15_000_000,  # deactivate
            day_start + 3599 * NS + 995_000_000,  # crosses hour 0 -> hour 1 boundary!
            day_start + 3600 * NS + 10_000_000,
            day_start + 12 * 3600 * NS + 500_000_000,  # inside isolation -> clipped out
            day_start + 12 * 3600 * NS + 1_200_000_000,
        ], dtype=np.int64)
        seq_act = np.array([0, 1, 1, 0, 1, 0, 1, 0], dtype=np.int8)
        seq_iso = np.array([0, 0, 0, 0, 0, 0, 1, 0], dtype=np.int8)
        dummy = (seq_ts, None, seq_act, None, None, None, None, None, seq_iso)

        real_ivs = bsrp.extract_bilateral_pause_intervals(dummy, live_start, t_stop, iso)
        # First interval MUST be merged across the direction flip (15ms total, not two separate intervals!)
        self.assertEqual(len(real_ivs), 2)
        self.assertEqual(int(real_ivs[0, 1] - real_ivs[0, 0]), 15_000_000)
        self.assertEqual(int(real_ivs[1, 1] - real_ivs[1, 0]), 15_000_000)

        out1 = bsrp.generate_random_time_pause_schedules(
            real_intervals_ns=real_ivs,
            day_start_ns=day_start,
            live_start_ns=live_start,
            t_stop_ns=t_stop,
            iso_intervals=iso,
            date_utc="2026-11-25",
        )
        out2 = bsrp.generate_random_time_pause_schedules(
            real_intervals_ns=real_ivs,
            day_start_ns=day_start,
            live_start_ns=live_start,
            t_stop_ns=t_stop,
            iso_intervals=iso,
            date_utc="2026-11-25",
        )
        self.assertEqual(out1["hour_boundary_splits_in_real"], 1)
        for s in bsrp.RANDOM_SEEDS:
            a1 = out1["audit_by_seed"][s]
            a2 = out2["audit_by_seed"][s]
            self.assertEqual(a1["schedule_sha256"], a2["schedule_sha256"])
            self.assertEqual(a1["total_duration_diff_ns"], 0)
            self.assertEqual(a1["max_hourly_duration_diff_ns"], 0)
            # No random interval may overlap isolation!
            sched = out1["schedules_by_seed"][s]
            for ps, pe in sched:
                for is0, is1 in iso:
                    self.assertFalse(ps < is1 and pe > is0)

    def test_04_end_to_end_real_hbt_audit_8h_markout_and_noop_timer(self):
        with tempfile.TemporaryDirectory() as td:
            syn = _build_synthetic_btc_session(Path(td))
            grid, basis, sigma, _ = exact_moments_5s(
                syn["bin_loc"], syn["bin_mid"], syn["mak_loc"], syn["mak_mid"],
                syn["trade_start_ns"], syn["trade_stop_ns"],
            )
            iso_tuples = [(r["start_ns"], r["end_ns"]) for r in syn["iso_records"]]
            iso_arr = np.asarray(iso_tuples, dtype=np.int64).reshape(-1, 2)

            tick, lot, ctval = syn["tick"], syn["lot"], syn["ctval"]
            qty, pos_cap = 0.001, 0.02
            gamma_code = 50.0 * tick * ctval
            entry_lat, resp_lat = 1_000_000, 1_000_000

            def make_asset():
                return (
                    BacktestAsset()
                    .data([syn["hbt_path"]])
                    .linear_asset(ctval)
                    .constant_order_latency(entry_lat, resp_lat)
                    .power_prob_queue_model(2.0)
                    .no_partial_fill_exchange()
                    .trading_value_fee_model(0.0002, 0.0005)
                    .tick_size(tick)
                    .lot_size(lot)
                    .roi_lb(79000.0)
                    .roi_ub(81000.0)
                    .last_trades_capacity(20_000)
                )

            # 1) Witness shared_start
            w_eng = ROIVectorMarketDepthBacktest([make_asset()])
            w_diag = np.zeros(12, dtype=np.float64)
            try:
                w_raw = run_core_glft(
                    w_eng, syn["bin_loc"], syn["bin_mid"], syn["trade_steps"],
                    0.0, grid, basis, sigma, 0, gamma_code, tick, ctval, qty, 0.0,
                    None, syn["trade_stop_ns"], None, False, 0, 0.0, np.inf,
                    min_requote_ns=0, fit_mode="physical_1tick_poisson",
                    wait_book_after_fill=True, post_only_clamp_mode="unified",
                    cap_depth_at_visible_levels=False, forced_start_ns=0,
                    gate_book_local_ns=syn["mak_loc"], gate_book_exchange_ns=syn["mak_exc"],
                    depth_is_20_level_snapshot=False, diagnostics=w_diag,
                    quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                    isolation_intervals_ns=iso_arr,
                )
                shared_start = int(w_raw[-3]) + int(w_diag[3])
            finally:
                w_eng.close()

            # 2) Baseline `glft` via core_glft_engine
            g_eng = ROIVectorMarketDepthBacktest([make_asset()])
            g_rec = Recorder(g_eng.num_assets, syn["trade_steps"] + 100)
            g_diag = np.zeros(12, dtype=np.float64)
            try:
                g_raw = run_core_glft(
                    g_eng, syn["bin_loc"], syn["bin_mid"], syn["trade_steps"],
                    0.0, grid, basis, sigma, 0, gamma_code, tick, ctval, qty, pos_cap,
                    g_rec.recorder, syn["trade_stop_ns"], None, False, 0, 0.0, np.inf,
                    min_requote_ns=0, fit_mode="physical_1tick_poisson",
                    wait_book_after_fill=True, post_only_clamp_mode="unified",
                    cap_depth_at_visible_levels=False, forced_start_ns=shared_start,
                    gate_book_local_ns=syn["mak_loc"], gate_book_exchange_ns=syn["mak_exc"],
                    depth_is_20_level_snapshot=False, diagnostics=g_diag,
                    quote_tick_mult=1, cross_timestamp_tie_mode="microsecond",
                    isolation_intervals_ns=iso_arr,
                )
                g_records = g_rec.get(0).copy()
            finally:
                g_eng.close()

            g_fills = {
                "exchange_timestamp_ns": np.asarray(g_raw[-5], dtype=np.int64),
                "side": np.asarray(g_raw[-4], dtype=np.int64),
                "local_observed_ns": np.asarray(g_raw[-2][1], dtype=np.int64),
                "exec_price": np.asarray(g_raw[-2][2], dtype=np.float64),
                "exec_qty": np.asarray(g_raw[-2][3], dtype=np.float64),
            }
            self.assertGreater(len(g_fills["side"]), 5)

            # 3) Freeze public signal sequence
            f_eng = ROIVectorMarketDepthBacktest([make_asset()])
            try:
                frozen_seq = bdc.freeze_public_signal_sequence_numba(
                    f_eng, syn["bin_loc"], syn["bin_mid"], syn["trade_steps"],
                    grid, basis, sigma, tick, 1, syn["trade_stop_ns"], shared_start,
                    "physical_1tick_poisson", "microsecond", iso_arr, True,
                )
            finally:
                f_eng.close()

            # 4) Audited baseline shadow replay (Section 2.1 + 2.3)
            deadlines = g_fills["exchange_timestamp_ns"] - entry_lat - 1_000
            unique_probes, inverse = np.unique(deadlines, return_inverse=True)
            a_eng = ROIVectorMarketDepthBacktest([make_asset()])
            a_rec = Recorder(a_eng.num_assets, syn["trade_steps"] + 100)
            a_diag = np.zeros(12, dtype=np.float64)
            a_iso = np.zeros(6, dtype=np.int64)
            try:
                a_raw, leg_p, aud_p, b_stats = bsrp.run_audited_baseline_shadow_numba(
                    a_eng, syn["bin_loc"], syn["bin_mid"], syn["trade_steps"],
                    grid, basis, sigma, gamma_code, tick, ctval, qty, pos_cap,
                    a_rec.recorder, syn["trade_stop_ns"], unique_probes,
                    frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[4], frozen_seq[5],
                    frozen_seq[7], frozen_seq[8], syn["trade_start_ns"],
                    0, "physical_1tick_poisson", True, "unified", False, shared_start,
                    syn["mak_loc"], syn["mak_exc"], a_diag, 1, "microsecond", iso_arr, a_iso,
                )
                a_records = a_rec.get(0).copy()
            finally:
                a_eng.close()

            # Exact parity with baseline `glft`!
            self.assertEqual(int(a_raw[7]), int(g_raw[7]))  # submits
            self.assertEqual(int(a_raw[8]), int(g_raw[8]))  # cancels
            self.assertEqual(int(a_raw[11]), int(g_raw[11]))  # fills
            self.assertTrue(np.array_equal(a_records["position"], g_records["position"]))
            self.assertTrue(np.allclose(a_records["balance"], g_records["balance"], atol=1e-9))

            audit_res = bsrp.audit_shadow_quote_and_cancel_opportunity(
                fills=g_fills, legacy_probe_rows=leg_p, audited_probe_rows=aud_p,
                inverse=inverse, boundary_stats=b_stats,
                order_entry_latency_ns=entry_lat, guard_ns=1_000, min_cancel_ns=0,
                tick_size=tick, trade_start_ns=syn["trade_start_ns"],
                isolation_intervals=iso_tuples,
            )
            # Section 2.3: snapshot exch_ts=-9ms -> engine t0=-9ms -> first_fit=-9ms before strict 600s, YET 0 decisions/fills before strict 600s!
            self.assertAlmostEqual(audit_res["audit_2_3_warmup_boundary"]["first_fit_minus_strict_600s_ms"], -9.0, places=3)
            self.assertEqual(audit_res["audit_2_3_warmup_boundary"]["decisions_before_strict_600s"], 0)
            self.assertEqual(audit_res["audit_2_3_warmup_boundary"]["fills_before_strict_600s"], 0)

            # 5) Section 2.2 & 3: 8-horizon Markout dual-clock + channel anomaly audit
            ch_ivs = bsrp.build_channel_interval_sets(syn["iso_records"])
            self.assertEqual(len(ch_ivs["maker_invalid_intervals"]), 1)
            self.assertEqual(len(ch_ivs["binance_only_gap_intervals"]), 1)
            ann8 = bsrp.annotate_fills_8_horizons(
                fills=g_fills,
                maker_local_ts=syn["mak_loc"], maker_local_mid=syn["mak_mid"],
                maker_exch_ts=syn["mak_exc"], maker_exch_mid=syn["mak_mid"],
                day_end_ns=syn["day_end_ns"], ctval=ctval, channel_intervals=ch_ivs,
            )
            thr8 = bsrp.compute_glft_8_horizon_thresholds(ann8)
            sum8 = bsrp.summarize_8_horizon_model(
                ann8=ann8, signal_class=audit_res["audited_glft_signal_class"], glft_thresholds_8h=thr8
            )
            self.assertEqual(sorted(int(k) for k in sum8["clocks"]["local"]["horizons"].keys()), list(bsrp.HORIZONS_8))
            self.assertEqual(sorted(int(k) for k in sum8["clocks"]["exchange"]["horizons"].keys()), list(bsrp.HORIZONS_8))

            # 6) Section 4.2 + 4.4: Random pause schedule, NO-OP timer test, & both_side_pause reproduction
            real_p = bsrp.extract_bilateral_pause_intervals(frozen_seq, shared_start, syn["trade_stop_ns"], iso_tuples)
            sched_pkg = bsrp.generate_random_time_pause_schedules(
                real_intervals_ns=real_p,
                day_start_ns=syn["day_start_ns"],
                live_start_ns=shared_start,
                t_stop_ns=syn["trade_stop_ns"],
                iso_intervals=iso_tuples,
                date_utc="2026-11-25",
            )
            rand0 = sched_pkg["schedules_by_seed"][0]

            # 6a) No-op timer consistency test MUST match baseline `glft` with ZERO diff!
            n_eng = ROIVectorMarketDepthBacktest([make_asset()])
            n_rec = Recorder(n_eng.num_assets, syn["trade_steps"] + 100)
            n_diag = np.zeros(12, dtype=np.float64)
            n_iso = np.zeros(6, dtype=np.int64)
            try:
                n_raw, n_no_ord = bsrp.run_scheduled_pause_glft_numba(
                    n_eng, syn["bin_loc"], rand0, True, True, syn["trade_steps"],
                    gamma_code, tick, ctval, qty, pos_cap, n_rec.recorder, syn["trade_stop_ns"],
                    0, "physical_1tick_poisson", True, "unified", False, shared_start,
                    syn["mak_loc"], syn["mak_exc"], n_diag, 1, iso_arr, n_iso,
                )
                n_records = n_rec.get(0).copy()
            finally:
                n_eng.close()
            self.assertEqual(int(n_raw[1]), int(g_raw[1]))  # decisions exact
            self.assertEqual(int(n_raw[7]), int(g_raw[7]))  # submits exact
            self.assertEqual(int(n_raw[8]), int(g_raw[8]))  # cancels exact
            self.assertEqual(int(n_raw[11]), int(g_raw[11]))  # fills exact
            self.assertTrue(np.array_equal(n_records["position"], g_records["position"]))
            self.assertTrue(np.allclose(n_records["balance"], g_records["balance"], atol=1e-9))

            # 6b) Reproduce Section 5.4 `both_side_pause` via `run_scheduled_pause_glft_numba(..., wake_on_pause_edges=False)`
            b54_eng = ROIVectorMarketDepthBacktest([make_asset()])
            b54_rec = Recorder(b54_eng.num_assets, syn["trade_steps"] + 100)
            b54_diag = np.zeros(12, dtype=np.float64)
            b54_iso = np.zeros(6, dtype=np.int64)
            try:
                b54_raw, _ = bdc.run_frozen_signal_glft_numba(
                    b54_eng, syn["bin_loc"],
                    frozen_seq[0], frozen_seq[2], frozen_seq[3], frozen_seq[5], frozen_seq[6],
                    bdc.DIR_MODE_BOTH_SIDE_PAUSE, np.ones(len(frozen_seq[9]) + 1, dtype=np.int8),
                    syn["trade_steps"], 1.0, gamma_code, tick, ctval, qty, pos_cap,
                    b54_rec.recorder, syn["trade_stop_ns"], 0, "physical_1tick_poisson",
                    True, "unified", False, shared_start, syn["mak_loc"], syn["mak_exc"],
                    b54_diag, 1, iso_arr, b54_iso, False,
                )
            finally:
                b54_eng.close()

            bsp_eng = ROIVectorMarketDepthBacktest([make_asset()])
            bsp_rec = Recorder(bsp_eng.num_assets, syn["trade_steps"] + 100)
            bsp_diag = np.zeros(12, dtype=np.float64)
            bsp_iso = np.zeros(6, dtype=np.int64)
            try:
                bsp_raw, bsp_no_ord = bsrp.run_scheduled_pause_glft_numba(
                    bsp_eng, syn["bin_loc"], real_p, False, False, syn["trade_steps"],
                    gamma_code, tick, ctval, qty, pos_cap, bsp_rec.recorder, syn["trade_stop_ns"],
                    0, "physical_1tick_poisson", True, "unified", False, shared_start,
                    syn["mak_loc"], syn["mak_exc"], bsp_diag, 1, iso_arr, bsp_iso,
                )
            finally:
                bsp_eng.close()
            self.assertEqual(int(bsp_raw[7]), int(b54_raw[7]))
            self.assertEqual(int(bsp_raw[8]), int(b54_raw[8]))
            self.assertEqual(int(bsp_raw[11]), int(b54_raw[11]))
            self.assertAlmostEqual(float(bsp_raw[18]), float(b54_raw[18]), places=9)

            # 6c) Fixed-baseline risk-timing comparison (Section 4.6)
            rt_res = bsrp.evaluate_fixed_baseline_risk_timing(
                glft_fills=g_fills, glft_ann8=ann8, glft_thresholds_8h=thr8,
                real_pause_intervals_ns=real_p,
                random_schedules_by_seed=sched_pkg["schedules_by_seed"],
                order_entry_latency_ns=entry_lat, guard_ns=1_000,
            )
            self.assertEqual(len(rt_res["random_pause_by_seed"]), 10)


if __name__ == "__main__":
    unittest.main(verbosity=2)
