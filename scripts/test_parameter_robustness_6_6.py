#!/usr/bin/env python3
"""Synthetic unit test suite for Section 6.6 parameter robustness (10 checks)."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import sys
import tempfile
from typing import Any

import numpy as np

SCRIPTS_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPTS_DIR.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

NS = 1_000_000_000
STEP_NS = 100_000_000


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _build_synthetic_hbt_stream(
    tmp_dir: Path,
    *,
    day_start_ns: int = 1_795_824_000_000_000_000,
    duration_s: int = 1200,
    seed: int = 66,
) -> dict[str, Any]:
    """Create a deterministic synthetic HBT depth+trade .npz and aligned Binance/Bybit BBO arrays."""
    from hftbacktest import (
        BUY_EVENT,
        DEPTH_EVENT,
        DEPTH_SNAPSHOT_EVENT,
        EXCH_EVENT,
        LOCAL_EVENT,
        SELL_EVENT,
        TRADE_EVENT,
    )
    from hftbacktest.types import event_dtype

    rng = np.random.default_rng(seed)
    tick = 0.1
    base_mid = 60000.0
    n_steps = duration_s * 10  # 100ms grid
    # Preallocate events: initial 20-level snapshot + periodic BBO + trades every 100ms
    rows: list[tuple[int, int, int, float, float, int, int, float]] = []

    def add_ev(ev_flags: int, exch_ts: int, local_ts: int, px: float, qty: float) -> None:
        rows.append((ev_flags, exch_ts, local_ts, px, qty, 0, 0, 0.0))

    t0 = day_start_ns + 50_000_000  # +50ms
    # Initial 20-level snapshot on both sides (strictly non-crossing: 59999.9 / 60000.1)
    for lvl in range(20):
        bpx = round(base_mid - (lvl + 1) * tick, 1)
        apx = round(base_mid + (lvl + 1) * tick, 1)
        add_ev(DEPTH_SNAPSHOT_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, t0 - 1_000_000, t0, bpx, 5.0)
        add_ev(DEPTH_SNAPSHOT_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, t0 - 1_000_000, t0, apx, 5.0)

    maker_loc: list[int] = [t0]
    maker_exc: list[int] = [t0 - 1_000_000]
    maker_mid: list[float] = [base_mid]
    bin_loc: list[int] = [t0]
    bin_mid: list[float] = [base_mid]

    cur_mid_ticks = int(round(base_mid / tick))
    for s in range(1, n_steps + 5):
        ts = t0 + s * STEP_NS
        # Gentle random walk on mid (+/- 1 tick) so sigma > 0 and book stays healthy
        d_tick = int(rng.choice([-1, 0, 1], p=[0.25, 0.50, 0.25]))
        cur_mid_ticks = max(599500, min(600500, cur_mid_ticks + d_tick))
        b_px = round((cur_mid_ticks - 1) * tick, 1)
        a_px = round((cur_mid_ticks + 1) * tick, 1)
        m_px = round(cur_mid_ticks * tick, 2)

        # Update top-of-book depth and clear old crossed levels cleanly
        ex_ts = ts - 2_000_000
        # Keep 10 levels cleanly populated around current mid
        add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, ex_ts, ts - 1_000_000, round(b_px + tick, 1), 0.0)
        add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, ex_ts, ts - 1_000_000, round(b_px + 2 * tick, 1), 0.0)
        add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, ex_ts, ts - 1_000_000, round(a_px - tick, 1), 0.0)
        add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, ex_ts, ts - 1_000_000, round(a_px - 2 * tick, 1), 0.0)
        for lvl in range(6):
            add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, ex_ts, ts - 500_000, round(b_px - lvl * tick, 1), 3.0)
            add_ev(DEPTH_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, ex_ts, ts - 500_000, round(a_px + lvl * tick, 1), 3.0)

        maker_loc.append(ts - 500_000)
        maker_exc.append(ex_ts)
        maker_mid.append(m_px)

        # Emit exponential-like trade-throughs at distances 1..15 ticks so GLFT Poisson fit always succeeds
        depth_ticks = int(min(25, 1 + rng.geometric(p=0.18)))
        if s % 2 == 0:
            tr_px = round(m_px + depth_ticks * tick, 1)
            add_ev(TRADE_EVENT | EXCH_EVENT | LOCAL_EVENT | BUY_EVENT, ex_ts + 200_000, ts - 200_000, tr_px, 0.05)
        else:
            tr_px = round(m_px - depth_ticks * tick, 1)
            add_ev(TRADE_EVENT | EXCH_EVENT | LOCAL_EVENT | SELL_EVENT, ex_ts + 200_000, ts - 200_000, tr_px, 0.05)

        # Binance mid: controlled +/-0.5 baseline spread noise (sigma ~ 0.5) plus deterministic
        # anchor-then-impulse episodes during [910s, 1190s) at distinct microsecond offsets.
        bin_ts = ts - 300_000  # 200us after maker update -> no microsecond tie
        noise = 0.5 if (s % 2 == 0) else -0.5
        t_sec = s * 0.1
        if 910.0 <= t_sec < 1190.0:
            rem = int(round(t_sec * 10)) % 40
            if rem in (4, 14, 24, 34):
                noise = 0.0  # Clean normal anchor
            elif rem == 5:
                noise = 0.75  # ~1.45-1.50 sigma (triggers 1.28, NOT 1.645 or 2.00)
            elif rem == 15:
                noise = -0.92  # ~1.80-1.85 sigma (triggers 1.28 and 1.645, NOT 2.00)
            elif rem == 25:
                noise = 1.40  # ~2.75 sigma (triggers all three)
            elif rem == 35:
                noise = -1.40
        bin_loc.append(bin_ts)
        bin_mid.append(round(m_px + noise, 4))

    arr = np.array(rows, dtype=event_dtype)
    # Ensure monotonic local_ts
    order = np.argsort(arr["local_ts"], kind="mergesort")
    arr = np.ascontiguousarray(arr[order])
    hbt_path = tmp_dir / "synthetic_bybit_btc.npz"
    np.savez(hbt_path, data=arr)
    return {
        "hbt_path": hbt_path,
        "day_start_ns": day_start_ns,
        "day_end_ns": day_start_ns + duration_s * NS,
        "t0_ns": int(arr["local_ts"][0]),
        "bin_ts": np.asarray(bin_loc, dtype=np.int64),
        "bin_mid": np.asarray(bin_mid, dtype=np.float64),
        "maker_loc": np.asarray(maker_loc, dtype=np.int64),
        "maker_exc": np.asarray(maker_exc, dtype=np.int64),
        "maker_mid": np.asarray(maker_mid, dtype=np.float64),
        "roi_low": 59900.0,
        "roi_high": 60100.0,
    }


def _make_synth_asset(hbt_path: Path, roi_low: float, roi_high: float):
    from hftbacktest import BacktestAsset

    return (
        BacktestAsset()
        .data([str(hbt_path)])
        .linear_asset(1.0)
        .constant_order_latency(1_000_000, 1_000_000)
        .power_prob_queue_model(2.0)
        .no_partial_fill_exchange()
        .trading_value_fee_model(0.0002, 0.0005)
        .tick_size(0.1)
        .lot_size(0.001)
        .roi_lb(roi_low - 50.0)
        .roi_ub(roi_high + 50.0)
        .last_trades_capacity(20_000)
    )


def test_01_default_bit_identical_compatibility() -> dict[str, Any]:
    from cross_exchange_signal import exact_moments_5s
    from glft_calibration import TRAIN, fit_physical_1tick_poisson, physical_poisson_rates
    from core_glft_engine import gate_origin_filter
    from tokyo_l2_experiment_config import validate_config

    t0 = 1_795_824_000_000_000_000
    ts = np.arange(t0, t0 + 1000 * NS, NS, dtype=np.int64)
    rng = np.random.default_rng(1)
    b_mid = 60000.0 + np.cumsum(rng.normal(0.0, 0.3, len(ts)))
    m_mid = b_mid + rng.normal(0.0, 0.4, len(ts))

    r_def = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 600 * NS, t0 + 990 * NS)
    r_600 = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 600 * NS, t0 + 990 * NS, window_seconds=600)
    for a, b in zip(r_def, r_600):
        assert np.array_equal(a, b), "exact_moments_5s default != window_seconds=600"

    # Default gate_origin_filter vs sigma_threshold=1.645
    for gap in (-3.0, -1.65, -1.645, -1.0, 0.0, 1.0, 1.645, 1.65, 3.0):
        o1 = gate_origin_filter(gap, 1.0, 60000.0 + gap, 60000.0, 60000.0, 60000.0, True, False, True, False)
        o2 = gate_origin_filter(gap, 1.0, 60000.0 + gap, 60000.0, 60000.0, 60000.0, True, False, True, False, 1.645)
        assert o1 == o2, f"gate_origin_filter default != 1.645 at gap={gap}"

    # Physical Poisson fit at len == TRAIN == 6000
    bid_arr = np.full(TRAIN, -np.inf, dtype=np.float64)
    ask_arr = np.full(TRAIN, -np.inf, dtype=np.float64)
    bid_arr[:600] = 0.5
    bid_arr[600:900] = 2.5
    bid_arr[900:1050] = 5.5
    ask_arr[:600] = 0.5
    ask_arr[600:900] = 2.5
    ask_arr[900:1050] = 5.5
    changes = rng.normal(0.0, 1.0, TRAIN)
    rates, crossed, extreme = physical_poisson_rates(bid_arr, ask_arr)
    assert crossed == 2100 and extreme == 0
    expected_p0 = 2100.0 / (2.0 * TRAIN)
    assert math.isclose(rates[0], -math.log1p(-expected_p0) / 0.1, rel_tol=0.0, abs_tol=1e-12)
    valid, a, k, sig, *_ = fit_physical_1tick_poisson(bid_arr, ask_arr, changes)
    assert valid == 1 and a > 0 and k > 0 and sig > 0

    # validate_config guard: rejects altered sigma_threshold/windows unless authorized
    for bad_strat in (
        {"sigma_threshold": 1.28},
        {"signal_window_seconds": 300},
        {"glft_window_seconds": 900},
    ):
        raised = False
        try:
            validate_config({"strategy": bad_strat})
        except ValueError:
            raised = True
        assert raised, f"validate_config failed to reject unauthorized {bad_strat}"

    # Authorized override accepts valid Section 6.6 parameters
    ok_cfg = validate_config({
        "strategy": {
            "allow_parameter_robustness_override": True,
            "risk_aversion_per_usdt": 25.0,
            "sigma_threshold": 1.28,
            "signal_window_seconds": 300,
            "glft_window_seconds": 900,
        }
    })
    assert ok_cfg["strategy"]["sigma_threshold"] == 1.28
    assert ok_cfg["strategy"]["signal_window_seconds"] == 300
    assert ok_cfg["strategy"]["glft_window_seconds"] == 900
    return {"passed": True}


def test_02_gamma_code_formula_and_monotonic_spread_skew() -> dict[str, Any]:
    from glft_calibration import glft_coefficients
    from tokyo_l2_exchange_adapters import normalize_contract_spec
    from tokyo_l2_research_stages import compute_strategy_scenario

    bybit_btc_spec = normalize_contract_spec({
        "exchange": "bybit_linear",
        "base_symbol": "BTC",
        "native_symbol": "BTCUSDT",
        "tick_size": 0.1,
        "lot_size": 0.001,
        "min_order_size": 0.001,
        "contract_value": 1.0,
        "quote_tick_mult": 1,
    })
    halves = []
    skews = []
    gammas = []
    for econ_g, exp_code in ((25.0, 2.5), (50.0, 5.0), (100.0, 10.0)):
        scen = compute_strategy_scenario(
            60000.0, bybit_btc_spec, target_notional_usdt=80.0,
            risk_aversion_per_usdt=econ_g, inventory_multiple=20,
        )
        assert math.isclose(scen["gamma_code"], exp_code, rel_tol=0.0, abs_tol=1e-12), scen
        assert math.isclose(scen["qty"], 0.001, rel_tol=0.0, abs_tol=1e-12)
        assert math.isclose(scen["position_cap"], 0.020, rel_tol=0.0, abs_tol=1e-12)
        h, sk = glft_coefficients(0.5, 0.035, 35.0, scen["gamma_code"], scen["qty"])
        gammas.append(scen["gamma_code"])
        halves.append(h)
        skews.append(sk)
    assert halves[0] < halves[1] < halves[2], f"half_spread not strictly increasing: {halves}"
    assert skews[0] < skews[1] < skews[2], f"skew not strictly increasing: {skews}"
    return {"passed": True, "gamma_codes": gammas, "half_spreads": halves, "skews": skews}


def test_03_sigma_threshold_trigger_and_1sigma_anchor_invariant() -> dict[str, Any]:
    from core_glft_engine import gate_origin_filter

    # 1. Anchor updates ONLY at abs(gap) <= 1.0 * sigma regardless of sigma_threshold
    for thr in (1.28, 1.645, 2.00):
        # Inside 1.0 sigma -> updates anchor to current prices
        eff, bb, bm, hb, act, abv, dom, acv, tie = gate_origin_filter(
            0.95, 1.0, 60100.0, 60099.05, 60000.0, 60000.0, True, False, True, False, thr
        )
        assert eff == 0.0 and bb == 60100.0 and bm == 60099.05 and hb is True and act is False
        # Between 1.0 sigma and thr -> must NOT update anchor (still 60000.0) and must NOT activate
        mid_gap = 1.15
        eff2, bb2, bm2, hb2, act2, abv2, *_ = gate_origin_filter(
            mid_gap, 1.0, 60110.0, 60108.85, 60000.0, 60000.0, True, False, True, False, thr
        )
        assert eff2 == 0.0 and bb2 == 60000.0 and bm2 == 60000.0 and act2 is False and abv2 == 0

    # 2. Monotonic threshold triggering at 1.45, 1.80, 2.20 sigma
    def trig(gap: float, thr: float) -> bool:
        eff, *_, act, _, _, acv, _ = gate_origin_filter(
            gap, 1.0, 60000.0 + gap, 60000.0, 60000.0, 60000.0, True, False, True, False, thr
        )
        return bool(act and acv == 1 and eff == gap)

    assert trig(1.45, 1.28) is True
    assert trig(1.45, 1.645) is False
    assert trig(1.45, 2.00) is False

    assert trig(1.80, 1.28) is True
    assert trig(1.80, 1.645) is True
    assert trig(1.80, 2.00) is False

    assert trig(2.20, 1.28) is True
    assert trig(2.20, 1.645) is True
    assert trig(2.20, 2.00) is True
    return {"passed": True}


def test_04_signal_window_300_600_900_exact_moments_and_causality() -> dict[str, Any]:
    from cross_exchange_signal import exact_moments_5s

    t0 = 1_795_824_000_000_000_000
    ts = np.arange(t0, t0 + 1300 * NS, NS, dtype=np.int64)
    m_mid = np.full(len(ts), 60000.0, dtype=np.float64)
    # Spread = 0 on [0, 600s), Spread = +10 on [600s, 1300s)
    spread = np.where((ts - t0) < 600 * NS, 0.0, 10.0)
    b_mid = m_mid + spread

    # At grid point t = t0 + 900s
    g300, b300, s300, c300 = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 900 * NS, t0 + 1200 * NS, window_seconds=300)
    g600, b600, s600, c600 = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 900 * NS, t0 + 1200 * NS, window_seconds=600)
    g900, b900, s900, c900 = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 900 * NS, t0 + 1200 * NS, window_seconds=900)

    assert math.isclose(b300[0], 10.0, abs_tol=1e-12) and math.isclose(s300[0], 0.0, abs_tol=1e-12)
    assert math.isclose(b600[0], 5.0, abs_tol=1e-12) and math.isclose(s600[0], 5.0, abs_tol=1e-12)
    assert math.isclose(b900[0], 10.0 / 3.0, abs_tol=1e-12)
    assert math.isclose(s900[0], math.sqrt(200.0 / 9.0), abs_tol=1e-12)
    assert np.all(c300 == 1.0) and np.all(c600 == 1.0) and np.all(c900 == 1.0)

    # Strict prefix causality: perturb future > t0 + 1000s and confirm grid <= 1000s is bit-identical
    b_mid_fut = b_mid.copy()
    b_mid_fut[ts > t0 + 1000 * NS] += 5000.0
    for w in (300, 600, 900):
        g_a, b_a, s_a, c_a = exact_moments_5s(ts, b_mid, ts, m_mid, t0 + 900 * NS, t0 + 1200 * NS, window_seconds=w)
        g_b, b_b, s_b, c_b = exact_moments_5s(ts, b_mid_fut, ts, m_mid, t0 + 900 * NS, t0 + 1200 * NS, window_seconds=w)
        m = g_a <= t0 + 1000 * NS
        assert np.array_equal(g_a[m], g_b[m])
        assert np.array_equal(b_a[m], b_b[m])
        assert np.array_equal(s_a[m], s_b[m])
        assert np.array_equal(c_a[m], c_b[m])

    # 99% coverage gate enforced for all windows (start events 2% late -> coverage 0.98 < 0.99 -> ValueError)
    for w in (300, 600, 900):
        late_start = t0 + int(0.02 * w) * NS
        keep = ts >= late_start
        raised = False
        try:
            exact_moments_5s(ts[keep], b_mid[keep], ts[keep], m_mid[keep], t0 + w * NS, t0 + (w + 100) * NS, window_seconds=w)
        except ValueError:
            raised = True
        assert raised, f"exact_moments_5s failed to enforce 99% coverage gate for window={w}s"
    return {"passed": True}


def test_05_glft_window_300_600_900_poisson_denominator_and_var_gate() -> dict[str, Any]:
    from glft_calibration import fit_physical_1tick_poisson, physical_poisson_rates

    # Constant hit density scaled identically to n_samples in {3000, 6000, 9000}
    # must produce identical (A, k, sigma) because denominator is 2 * n_samples.
    results = {}
    for w_s in (300, 600, 900):
        n = w_s * 10
        unit_bid = np.full(3000, -np.inf, dtype=np.float64)
        unit_ask = np.full(3000, -np.inf, dtype=np.float64)
        unit_bid[:300] = 0.5
        unit_bid[300:450] = 2.5
        unit_bid[450:525] = 5.5
        unit_ask[:300] = 0.5
        unit_ask[300:450] = 2.5
        unit_ask[450:525] = 5.5
        unit_chg = np.where(np.arange(3000) % 2 == 0, 1.0, -1.0)
        rep = n // 3000
        bid_arr = np.tile(unit_bid, rep)
        ask_arr = np.tile(unit_ask, rep)
        chg_arr = np.tile(unit_chg, rep)

        rates, crossed, _ = physical_poisson_rates(bid_arr, ask_arr)
        valid, a, k, sig, *_ = fit_physical_1tick_poisson(bid_arr, ask_arr, chg_arr)
        assert valid == 1
        results[w_s] = (a, k, sig, float(rates[0]))

        # Minimum valid mid-change threshold: n // 2 - 1 must FAIL, n // 2 must PASS
        chg_fail = np.full(n, np.nan, dtype=np.float64)
        chg_fail[: (n // 2) - 1] = chg_arr[: (n // 2) - 1]
        v_fail, *_ = fit_physical_1tick_poisson(bid_arr, ask_arr, chg_fail)
        assert v_fail == 0, f"var_n = n//2 - 1 unexpectedly passed for n={n}"

        chg_pass = np.full(n, np.nan, dtype=np.float64)
        chg_pass[: (n // 2)] = chg_arr[: (n // 2)]
        v_pass, *_ = fit_physical_1tick_poisson(bid_arr, ask_arr, chg_pass)
        assert v_pass == 1, f"var_n = n//2 unexpectedly failed for n={n}"

    for w_s in (600, 900):
        for i in range(4):
            assert math.isclose(results[300][i], results[w_s][i], rel_tol=0.0, abs_tol=1e-12), (
                f"Poisson exposure scaling mismatch 300s vs {w_s}s: {results[300]} vs {results[w_s]}"
            )
    return {"passed": True, "fitted_300_600_900": results}


def test_06_synthetic_hbt_window_alignment_start_and_stop_lock(synth: dict[str, Any]) -> dict[str, Any]:
    from hftbacktest import Recorder, ROIVectorMarketDepthBacktest
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s

    day_start = synth["day_start_ns"]
    stop_lock = synth["day_end_ns"]
    t0 = synth["t0_ns"]
    shared_start = max(day_start + 900 * NS, t0 + (9000 + 1) * STEP_NS)

    grid, basis, sigma, _ = exact_moments_5s(
        synth["bin_ts"], synth["bin_mid"], synth["maker_loc"], synth["maker_mid"],
        day_start + 600 * NS, stop_lock, window_seconds=600,
    )

    rec_starts = {}
    end_times = {}
    sample_counts = {}
    first_fits = {}
    for w_s in (300, 600, 900):
        ts_w = w_s * 10
        eng_trade_steps = int(math.ceil((stop_lock - day_start) / STEP_NS)) - ts_w + 20
        eng = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        rec = Recorder(eng.num_assets, eng_trade_steps + 100)
        diag = np.zeros(12, dtype=np.float64)
        try:
            raw = run_core_glft(
                eng, synth["bin_ts"], synth["bin_mid"], eng_trade_steps,
                0.0, grid, basis, sigma, 0, 5.0, 0.1, 1.0, 0.001, 0.020,
                rec.recorder, stop_lock, None, False,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                forced_start_ns=shared_start,
                gate_book_local_ns=synth["maker_loc"],
                gate_book_exchange_ns=synth["maker_exc"],
                diagnostics=diag, cross_timestamp_tie_mode="microsecond",
                sigma_threshold=1.645, train_steps=ts_w,
            )
            recs = rec.get(0).copy()
            fills_obs = np.asarray(raw[-2][1], dtype=np.int64)
            assert len(recs) > 0
            assert int(recs["timestamp"][0]) >= shared_start
            assert len(fills_obs) == 0 or int(fills_obs.min()) >= shared_start
            first_fits[w_s] = int(raw[-3]) + int(diag[3])
            rec_starts[w_s] = int(recs["timestamp"][0])
            end_times[w_s] = int(raw[-2][0])
            sample_counts[w_s] = int(len(recs))
        finally:
            eng.close()

    assert first_fits[300] < first_fits[600] < first_fits[900], f"first_fits not ordered: {first_fits}"
    assert len(set(rec_starts.values())) == 1, f"Window group rec_starts differ: {rec_starts}"
    assert len(set(end_times.values())) == 1, f"Window group end_times differ (C1 truncation bug?): {end_times}"
    assert len(set(sample_counts.values())) == 1, f"Window group active_inventory_samples differ: {sample_counts}"
    return {
        "passed": True,
        "shared_start_ns": shared_start,
        "first_fits": first_fits,
        "rec_starts": rec_starts,
        "end_times": end_times,
        "active_samples": sample_counts,
    }


def test_07_glft_zero_contamination_under_signal_threshold_and_window(synth: dict[str, Any]) -> dict[str, Any]:
    from hftbacktest import ROIVectorMarketDepthBacktest
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s

    day_start = synth["day_start_ns"]
    stop_lock = synth["day_end_ns"]
    t0 = synth["t0_ns"]
    shared_start = max(day_start + 900 * NS, t0 + (9000 + 1) * STEP_NS)
    eng_trade_steps = int(math.ceil((stop_lock - day_start) / STEP_NS)) - 6000 + 20

    def run_glft(sig_win: int, sig_thr: float):
        grid, basis, sigma, _ = exact_moments_5s(
            synth["bin_ts"], synth["bin_mid"], synth["maker_loc"], synth["maker_mid"],
            day_start + sig_win * NS, stop_lock, window_seconds=sig_win,
        )
        eng = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        diag = np.zeros(12, dtype=np.float64)
        try:
            raw = run_core_glft(
                eng, synth["bin_ts"], synth["bin_mid"], eng_trade_steps,
                0.0, grid, basis, sigma, 0, 5.0, 0.1, 1.0, 0.001, 0.020,
                None, stop_lock, None, False,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                forced_start_ns=shared_start,
                gate_book_local_ns=synth["maker_loc"],
                gate_book_exchange_ns=synth["maker_exc"],
                diagnostics=diag, cross_timestamp_tie_mode="microsecond",
                sigma_threshold=sig_thr, train_steps=6000,
            )
            return {
                "decisions": int(raw[1]),
                "submits": int(raw[7]),
                "cancels": int(raw[8]),
                "fills": int(raw[11]),
                "equity": float(raw[18]),
                "fill_ts": np.asarray(raw[-5], dtype=np.int64),
                "fill_px": np.asarray(raw[-2][2], dtype=np.float64),
            }
        finally:
            eng.close()

    base = run_glft(600, 1.645)
    for cfg_name, sw, st in (("T1", 600, 1.28), ("T2", 600, 2.00), ("S1", 300, 1.645), ("S2", 900, 1.645)):
        cur = run_glft(sw, st)
        assert cur["decisions"] == base["decisions"], f"{cfg_name} contaminated GLFT decisions"
        assert cur["submits"] == base["submits"], f"{cfg_name} contaminated GLFT submits"
        assert cur["cancels"] == base["cancels"], f"{cfg_name} contaminated GLFT cancels"
        assert cur["fills"] == base["fills"], f"{cfg_name} contaminated GLFT fills"
        assert cur["equity"] == base["equity"], f"{cfg_name} contaminated GLFT equity"
        assert np.array_equal(cur["fill_ts"], base["fill_ts"]), f"{cfg_name} contaminated GLFT fill_ts"
        assert np.array_equal(cur["fill_px"], base["fill_px"]), f"{cfg_name} contaminated GLFT fill_px"
    return {"passed": True, "baseline_glft_fills": base["fills"]}


def test_08_risk_side_pause_responds_to_sigma_threshold_and_signal_window(synth: dict[str, Any]) -> dict[str, Any]:
    from hftbacktest import ROIVectorMarketDepthBacktest
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s

    day_start = synth["day_start_ns"]
    stop_lock = synth["day_end_ns"]
    t0 = synth["t0_ns"]
    shared_start = max(day_start + 900 * NS, t0 + (9000 + 1) * STEP_NS)
    eng_trade_steps = int(math.ceil((stop_lock - day_start) / STEP_NS)) - 6000 + 20

    grid, basis, sigma, _ = exact_moments_5s(
        synth["bin_ts"], synth["bin_mid"], synth["maker_loc"], synth["maker_mid"],
        day_start + 600 * NS, stop_lock, window_seconds=600,
    )
    acts = {}
    active_decs = {}
    for thr in (1.28, 1.645, 2.00):
        eng = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        diag = np.zeros(12, dtype=np.float64)
        try:
            raw = run_core_glft(
                eng, synth["bin_ts"], synth["bin_mid"], eng_trade_steps,
                1.0, grid, basis, sigma, 3, 5.0, 0.1, 1.0, 0.001, 0.020,
                None, stop_lock, None, False,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                forced_start_ns=shared_start,
                gate_book_local_ns=synth["maker_loc"],
                gate_book_exchange_ns=synth["maker_exc"],
                diagnostics=diag, cross_timestamp_tie_mode="microsecond",
                sigma_threshold=thr, train_steps=6000,
            )
            sig_counts = raw[-1]
            acts[thr] = int(sig_counts[4])
            active_decs[thr] = int(sig_counts[5])
        finally:
            eng.close()
    assert acts[1.28] > acts[1.645] > acts[2.00] > 0, f"Activation monotonicity failed: {acts}"
    assert active_decs[1.28] > active_decs[1.645] > active_decs[2.00] > 0, f"Active decisions monotonicity failed: {active_decs}"
    return {"passed": True, "activations": acts, "active_decisions": active_decs}


def test_09_frozen_signal_and_audited_shadow_parity_all_parameter_axes(synth: dict[str, Any]) -> dict[str, Any]:
    from hftbacktest import Recorder, ROIVectorMarketDepthBacktest
    from core_glft_engine import run_core_glft
    from cross_exchange_signal import exact_moments_5s
    import btc_direction_controls as bdc
    import btc_short_horizon_and_random_pause as bsrp
    from bybit_empirical_analytics import compute_native_bbo_signal_health

    day_start = synth["day_start_ns"]
    stop_lock = synth["day_end_ns"]
    t0 = synth["t0_ns"]
    shared_start = max(day_start + 900 * NS, t0 + (9000 + 1) * STEP_NS)
    empty_iso = np.empty((0, 2), dtype=np.int64)

    checked = []
    for label, g_code, thr, sig_w, glft_w in (
        ("G1_T1_S1_C1_combo", 2.5, 1.28, 300, 300),
        ("G2_T2_S2_C2_combo", 10.0, 2.00, 900, 900),
    ):
        ts_w = glft_w * 10
        eng_steps = int(math.ceil((stop_lock - day_start) / STEP_NS)) - ts_w + 20
        grid, basis, sigma, _ = exact_moments_5s(
            synth["bin_ts"], synth["bin_mid"], synth["maker_loc"], synth["maker_mid"],
            day_start + sig_w * NS, stop_lock, window_seconds=sig_w,
        )
        # 1. Baseline GLFT with shadow_gate=True
        e1 = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        r1 = Recorder(e1.num_assets, eng_steps + 100)
        d1 = np.zeros(12, dtype=np.float64)
        try:
            raw1 = run_core_glft(
                e1, synth["bin_ts"], synth["bin_mid"], eng_steps,
                0.0, grid, basis, sigma, 0, g_code, 0.1, 1.0, 0.001, 0.020,
                r1.recorder, stop_lock, None, True,
                min_requote_ns=0, fit_mode="physical_1tick_poisson",
                wait_book_after_fill=True, post_only_clamp_mode="unified",
                forced_start_ns=shared_start,
                gate_book_local_ns=synth["maker_loc"],
                gate_book_exchange_ns=synth["maker_exc"],
                diagnostics=d1, cross_timestamp_tie_mode="microsecond",
                sigma_threshold=thr, train_steps=ts_w,
            )
            recs1 = r1.get(0).copy()
        finally:
            e1.close()

        # 2. Frozen public signal pass with exact sigma_threshold & train_steps
        e2 = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        try:
            fseq = bdc.freeze_public_signal_sequence_numba(
                e2, synth["bin_ts"], synth["bin_mid"], eng_steps,
                grid, basis, sigma, 0.1, 1, stop_lock, shared_start,
                "physical_1tick_poisson", "microsecond", empty_iso, True,
                2_500_000, 400_000, thr, ts_w,
            )
        finally:
            e2.close()

        # 3. Audited shadow replay with exact sigma_threshold & train_steps
        exch_ts = np.asarray(raw1[-5], dtype=np.int64)
        probes = np.unique(exch_ts - 1_001_000) if len(exch_ts) else np.empty(0, dtype=np.int64)
        e3 = ROIVectorMarketDepthBacktest([_make_synth_asset(synth["hbt_path"], synth["roi_low"], synth["roi_high"])])
        r3 = Recorder(e3.num_assets, eng_steps + 100)
        d3 = np.zeros(12, dtype=np.float64)
        sh_iso = np.zeros(6, dtype=np.int64)
        try:
            raw3, _, _, bstats = bsrp.run_audited_baseline_shadow_numba(
                e3, synth["bin_ts"], synth["bin_mid"], eng_steps,
                grid, basis, sigma, g_code, 0.1, 1.0, 0.001, 0.020,
                r3.recorder, stop_lock, probes,
                fseq[0], fseq[2], fseq[3], fseq[4], fseq[5], fseq[7], fseq[8],
                day_start + 900 * NS, 0, "physical_1tick_poisson", True, "unified",
                False, shared_start, synth["maker_loc"], synth["maker_exc"],
                d3, 1, "microsecond", empty_iso, sh_iso, thr, ts_w,
            )
            recs3 = r3.get(0).copy()
        finally:
            e3.close()

        # 4. Native BBO signal health with exact sigma_threshold
        sh = compute_native_bbo_signal_health(
            date_utc="2026-11-28", symbol="BTC",
            binance_visible_ns=synth["bin_ts"], binance_mid=synth["bin_mid"],
            maker_l1_local_ns=synth["maker_loc"], maker_l1_mid=synth["maker_mid"],
            grid=grid, basis=basis, sigma=sigma,
            trade_start_ns=day_start + 900 * NS, trade_stop_ns=stop_lock, day_end_ns=stop_lock,
            isolation_intervals=[], cross_timestamp_tie_mode="microsecond",
            sigma_threshold=thr,
        )

        # Verify exact shadow parity & zero pre-900s actions & signal count alignment
        assert int(raw1[11]) == int(raw3[11]), f"{label}: fill count mismatch {raw1[11]} vs {raw3[11]}"
        assert int(raw1[7]) == int(raw3[7]) and int(raw1[8]) == int(raw3[8]), f"{label}: submit/cancel mismatch"
        assert np.array_equal(raw1[-5], raw3[-5]), f"{label}: fill_ts mismatch"
        assert np.array_equal(raw1[-2][2], raw3[-2][2]), f"{label}: fill_px mismatch"
        assert len(recs1) == len(recs3), f"{label}: recorder length mismatch"
        assert int(bstats[7]) == 0 and int(bstats[8]) == 0 and int(bstats[9]) == 0 and int(bstats[10]) == 0
        # Shadow gate activations in raw1[-1][4] must match raw3[-1][4]
        assert int(raw1[-1][4]) == int(raw3[-1][4]), f"{label}: shadow activation mismatch"
        assert sh["episodes"]["total_activations"] > 0
        checked.append({
            "label": label,
            "fills": int(raw1[11]),
            "shadow_activations": int(raw1[-1][4]),
            "native_bbo_activations": int(sh["episodes"]["total_activations"]),
        })
    return {"passed": True, "checked": checked}


def test_10_frozen_file_integrity_and_prereg_config_consistency() -> dict[str, Any]:
    cfg_path = REPO_ROOT / "configs/section6_6_parameter_robustness_grid.json"
    prereg_path = REPO_ROOT / "reports/parameter_robustness_6_6/PARAMETER_ROBUSTNESS_6_6_PREREG_CONFIG.json"
    assert cfg_path.is_file(), f"Missing {cfg_path}"
    cfg = json.loads(cfg_path.read_text(encoding="utf-8"))
    if prereg_path.is_file():
        assert cfg_path.read_bytes() == prereg_path.read_bytes(), "Prereg copy diverged from configs/"

    locks = cfg["immutable_frozen_locks_sha256"]
    verified = {}
    for rel, expected_sha in locks.items():
        if rel == "bybit_converter_composite_sha256":
            continue
        p = REPO_ROOT / rel
        if p.is_file():
            actual = _sha256_file(p)
            assert actual == expected_sha, f"Frozen file modified! {rel}: {actual} != {expected_sha}"
            verified[rel] = actual
    assert len(cfg["scenarios"]) == 10
    assert cfg["planned_replay_counts"]["new_paired_scenario_days"] == 63
    assert cfg["planned_replay_counts"]["new_core_model_days"] == 126
    return {"passed": True, "verified_frozen_files": len(verified)}


def run_all_tests() -> dict[str, Any]:
    results: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="sec66_synth_") as td:
        synth = _build_synthetic_hbt_stream(Path(td))
        tests = [
            ("test_01_default_bit_identical_compatibility", lambda: test_01_default_bit_identical_compatibility()),
            ("test_02_gamma_code_formula_and_monotonic_spread_skew", lambda: test_02_gamma_code_formula_and_monotonic_spread_skew()),
            ("test_03_sigma_threshold_trigger_and_1sigma_anchor_invariant", lambda: test_03_sigma_threshold_trigger_and_1sigma_anchor_invariant()),
            ("test_04_signal_window_300_600_900_exact_moments_and_causality", lambda: test_04_signal_window_300_600_900_exact_moments_and_causality()),
            ("test_05_glft_window_300_600_900_poisson_denominator_and_var_gate", lambda: test_05_glft_window_300_600_900_poisson_denominator_and_var_gate()),
            ("test_06_synthetic_hbt_window_alignment_start_and_stop_lock", lambda: test_06_synthetic_hbt_window_alignment_start_and_stop_lock(synth)),
            ("test_07_glft_zero_contamination_under_signal_threshold_and_window", lambda: test_07_glft_zero_contamination_under_signal_threshold_and_window(synth)),
            ("test_08_risk_side_pause_responds_to_sigma_threshold_and_signal_window", lambda: test_08_risk_side_pause_responds_to_sigma_threshold_and_signal_window(synth)),
            ("test_09_frozen_signal_and_audited_shadow_parity_all_parameter_axes", lambda: test_09_frozen_signal_and_audited_shadow_parity_all_parameter_axes(synth)),
            ("test_10_frozen_file_integrity_and_prereg_config_consistency", lambda: test_10_frozen_file_integrity_and_prereg_config_consistency()),
        ]
        for name, fn in tests:
            print(f"RUN_TEST {name}", flush=True)
            res = fn()
            results[name] = res
            print(f"PASS_TEST {name}", flush=True)
    return {"all_passed": True, "tests_passed": len(results), "tests_total": len(results), "details": results}


if __name__ == "__main__":
    out = run_all_tests()
    print(json.dumps(out, indent=2, default=str))
