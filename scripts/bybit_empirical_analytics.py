#!/usr/bin/env python3
"""Bybit priority group empirical analytics (Paper Sections 5.1, 5.2, 5.3, 5.5).

Implements all empirical metrics required on top of the frozen core GLFT engine
WITHOUT modifying the three v2 cache-hash-bound converter scripts or altering
frozen strategy parameters / signal rules:
  1. Lightweight Native-BBO Signal Health Check (Paper 5.1, Fig 3-1, Table 5-1):
     exact causal `gate_origin_filter` replay on native BBO with continuous
     activation episode counting, duty cycle, abnormal spread distribution, and
     100/500/1000ms directional prediction (strictly excluding isolation/stale
     horizons rather than counting them as unchanged).
  2. Common Public Signal Stratification across all 4 core models (Paper 5.2):
     four-way fill classification (`threatened`, `opposite`, `inactive`,
     `signal_unevaluable`) at theoretical pre-fill cancel deadline
     `exch_ts - order_entry_latency_ns - guard_ns`.
  3. Baseline Shadow Replay 5-Dimension Parity Verification (Paper 5.3):
     fills multiset, submit/cancel counts, full 100ms inventory & cash
     trajectories, final ledger/equity, and common-vs-shadow signal agreement;
     blocks mechanism analysis cleanly with `first_diff` if any check fails.
  4. Normal & Severe Toxicity Diagnostics on fixed baseline `glft` fills
     (Paper 5.3): daily per-horizon `glft` p10 threshold shared across models,
     confusion matrices, precision/recall/miss/FPR/false-alarm rates (None when
     denominator is zero), and threatened-but-positive fill opportunity metrics.
  5. Strict Multiset Shared / Baseline-Only / Signal-Model-Only Fill Comparison
     across all three signal models (`both_1p0`, `defensive_1p0`,
     `risk_side_pause`) vs baseline `glft` (Paper 5.3 / 5.5).
  6. Compact per-day curve & derived fill-evaluation builders for multi-day
     aggregation and figure generation.
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
import math
from typing import Any

import numpy as np

NS = 1_000_000_000
FRESH_BINANCE_NS = 250_000_000
FRESH_MAKER_BBO_NS = 500_000_000
HORIZONS = (100, 500, 1000)
PRIMARY_HORIZONS = (500, 1000)
SIGNAL_STRATA = ("threatened", "opposite", "inactive", "signal_unevaluable")
STRATUM_TO_ID = {name: idx for idx, name in enumerate(SIGNAL_STRATA)}

# Fixed histogram bin edges for Fig 3-1 standardized abnormal spread z = G / sigma
FIG31_Z_BINS = (
    -10.0, -5.0, -4.0, -3.0, -2.5, -2.0, -1.645, -1.0, -0.5,
    0.0,
    0.5, 1.0, 1.645, 2.0, 2.5, 3.0, 4.0, 5.0, 10.0,
)
# Fixed histogram bin edges for abnormal spread in bps
FIG31_BPS_BINS = (
    -20.0, -10.0, -5.0, -3.0, -2.0, -1.0, -0.5, -0.25,
    0.0,
    0.25, 0.5, 1.0, 2.0, 3.0, 5.0, 10.0, 20.0,
)


def classify_isolation_record(rec: dict[str, Any]) -> str:
    """Label each merged isolation window's root cause without changing engine behavior."""
    channels = [str(c) for c in (rec.get("channels") or ())]
    sources = [str(s) for s in (rec.get("sources") or ())]
    any_unplanned = bool(rec.get("any_unplanned", False))

    has_signal = any(c.startswith("binance") for c in channels) or any("binance" in s for s in sources)
    has_maker = any(not c.startswith("binance") for c in channels)
    has_maker_unplanned = any(
        ("depth_unavailable_unplanned" in s or "book_unreconstructable" in s
         or "crossed_book" in s or "unrebuildable" in s or "local_loss" in s)
        and ("binance" not in s)
        for s in sources
    )

    if has_signal and has_maker_unplanned:
        return "mixed_signal_gap_and_maker_unplanned"
    if has_signal and has_maker:
        return "mixed_signal_gap_and_planned_rotation"
    if has_signal:
        return "signal_gap"
    if has_maker_unplanned or any_unplanned:
        return "maker_book_anomaly"
    return "planned_rotation"


def annotate_isolation_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Attach explicit source category labels to merged isolation records."""
    out = []
    for rec in records:
        item = dict(rec)
        item["isolation_category"] = classify_isolation_record(rec)
        out.append(item)
    return out


def _timestamps_in_intervals(ts: np.ndarray, intervals: list[tuple[int, int]] | None) -> np.ndarray:
    """Return boolean mask of timestamps falling in any half-open [start_ns, end_ns)."""
    n = len(ts)
    mask = np.zeros(n, dtype=bool)
    if not n or not intervals:
        return mask
    for s, e in intervals:
        mask |= (ts >= int(s)) & (ts < int(e))
    return mask


def _window_overlaps_intervals(
    starts: np.ndarray,
    ends: np.ndarray,
    intervals: list[tuple[int, int]] | None,
) -> np.ndarray:
    """Return boolean mask where [starts[i], ends[i]] overlaps any [s, e)."""
    n = len(starts)
    mask = np.zeros(n, dtype=bool)
    if not n or not intervals:
        return mask
    for s, e in intervals:
        s_i, e_i = int(s), int(e)
        mask |= (starts < e_i) & (ends >= s_i)
    return mask


def _weighted_quantiles(vals: np.ndarray, weights: np.ndarray, qs: tuple[float, ...]) -> dict[str, float | None]:
    ok = np.isfinite(vals) & np.isfinite(weights) & (weights > 0)
    v = vals[ok]
    w = weights[ok]
    if not len(v):
        return {f"p{int(round(q * 100)):02d}": None for q in qs}
    order = np.argsort(v, kind="stable")
    vs = v[order]
    ws = w[order]
    cum = np.cumsum(ws)
    total = float(cum[-1])
    res: dict[str, float | None] = {}
    for q in qs:
        idx = int(np.searchsorted(cum, q * total, side="left"))
        idx = min(idx, len(vs) - 1)
        res[f"p{int(round(q * 100)):02d}"] = float(vs[idx])
    return res


def _distribution_summary(vals: np.ndarray, weights: np.ndarray | None = None) -> dict[str, Any]:
    vals = np.asarray(vals, dtype=np.float64)
    if weights is None:
        ok = np.isfinite(vals)
        v = vals[ok]
        if not len(v):
            return {"count": 0, "mean": None, "std": None, "quantiles": {}}
        qs = (0.01, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99)
        return {
            "count": int(len(v)),
            "mean": float(np.mean(v)),
            "std": float(np.std(v)),
            "min": float(np.min(v)),
            "max": float(np.max(v)),
            "quantiles": {f"p{int(round(q * 100)):02d}": float(np.quantile(v, q)) for q in qs},
        }
    w = np.asarray(weights, dtype=np.float64)
    ok = np.isfinite(vals) & np.isfinite(w) & (w > 0)
    v = vals[ok]
    ww = w[ok]
    if not len(v):
        return {"count": 0, "total_weight": 0.0, "mean": None, "std": None, "quantiles": {}}
    wsum = float(np.sum(ww))
    mean = float(np.dot(v, ww) / wsum)
    var = max(0.0, float(np.dot((v - mean) ** 2, ww) / wsum))
    qs = (0.01, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99)
    return {
        "count": int(len(v)),
        "total_weight": wsum,
        "mean": mean,
        "std": math.sqrt(var),
        "min": float(np.min(v)),
        "max": float(np.max(v)),
        "quantiles": _weighted_quantiles(v, ww, qs),
    }


def _histogram_summary(vals: np.ndarray, weights: np.ndarray, edges: tuple[float, ...]) -> dict[str, Any]:
    ok = np.isfinite(vals) & np.isfinite(weights) & (weights > 0)
    v = vals[ok]
    w = weights[ok]
    edges_arr = np.asarray(edges, dtype=np.float64)
    if not len(v):
        return {
            "edges": list(edges),
            "below_min_weight": 0.0,
            "above_max_weight": 0.0,
            "bin_weights": [0.0] * (len(edges) - 1),
            "bin_counts": [0] * (len(edges) - 1),
        }
    below_w = float(np.sum(w[v < edges_arr[0]]))
    above_w = float(np.sum(w[v > edges_arr[-1]]))
    hist_w, _ = np.histogram(v, bins=edges_arr, weights=w)
    hist_c, _ = np.histogram(v, bins=edges_arr)
    return {
        "edges": [float(x) for x in edges],
        "below_min_weight": below_w,
        "above_max_weight": above_w,
        "bin_weights": [float(x) for x in hist_w],
        "bin_counts": [int(x) for x in hist_c],
    }


# ------------------------------------------------------------------ Numba Signal Replay
def _compile_native_bbo_signal_replay():
    from numba import njit
    from core_glft_engine import gate_origin_filter
    from core_glft_rules import same_microsecond_target_feed

    @njit
    def _replay_native_bbo_signal(
        bin_ts: np.ndarray,
        bin_mid: np.ndarray,
        mak_ts: np.ndarray,
        mak_mid: np.ndarray,
        basis_grid_ns: np.ndarray,
        basis_values: np.ndarray,
        basis_sigmas: np.ndarray,
        iso_arr: np.ndarray,
        trade_start_ns: int,
        trade_stop_ns: int,
        use_microsecond_tie: bool,
        ep_start: np.ndarray,
        ep_end: np.ndarray,
        ep_dir: np.ndarray,
        ep_gap_usdt: np.ndarray,
        ep_gap_bps: np.ndarray,
        ep_z: np.ndarray,
        ep_mak_mid: np.ndarray,
        ep_bin_mid: np.ndarray,
        sp_dt_s: np.ndarray,
        sp_gap_usdt: np.ndarray,
        sp_gap_bps: np.ndarray,
        sp_z: np.ndarray,
        stats_arr: np.ndarray,
        sigma_threshold: float = 1.645,
    ):
        """Exact causal replay of `gate_origin_filter` over merged native BBO timeline."""
        n_b = len(bin_ts)
        n_m = len(mak_ts)
        n_g = len(basis_grid_ns)
        n_iso = len(iso_arr)
        ep_cap = len(ep_start)
        sp_cap = len(sp_dt_s)

        ib = 0
        im = 0
        ig = 0
        ii = 0
        latest_b = np.nan
        latest_b_ns = -1
        latest_m = np.nan
        latest_m_ns = -1
        while ib < n_b and bin_ts[ib] < trade_start_ns:
            latest_b = bin_mid[ib]
            latest_b_ns = bin_ts[ib]
            ib += 1
        while im < n_m and mak_ts[im] < trade_start_ns:
            latest_m = mak_mid[im]
            latest_m_ns = mak_ts[im]
            im += 1
        while ig < n_g and basis_grid_ns[ig] < trade_start_ns:
            ig += 1
        while ii < n_iso and iso_arr[ii, 1] <= trade_start_ns:
            ii += 1

        n_ep = 0
        n_sp = 0
        ep_overflow = 0
        step_ns = 100_000_000
        next_sample_ns = trade_start_ns

        base_b = np.nan
        base_m = np.nan
        has_base = False
        active_origin = False
        cur_ep_open = False
        cur_ep_dir = 0
        cur_ep_start = -1
        cur_ep_gap_usdt = np.nan
        cur_ep_gap_bps = np.nan
        cur_ep_z = np.nan
        cur_ep_mak_mid = np.nan
        cur_ep_bin_mid = np.nan

        prev_t = trade_start_ns
        prev_evaluable = False
        prev_active_dir = 0
        prev_isolated = False
        prev_stale_b = False
        prev_stale_m = False
        prev_invalid_basis = False

        evaluable_ns = 0
        active_ns = 0
        active_pos_ns = 0
        active_neg_ns = 0
        isolated_ns = 0
        stale_b_ns = 0
        stale_m_ns = 0
        invalid_basis_ns = 0

        price_updates = 0
        trigger_checks = 0
        above_trigger = 0
        direction_ok = 0
        raw_activations = 0
        tie_excluded = 0
        micro_collisions = 0

        now = trade_start_ns
        while now < trade_stop_ns:
            while ii < n_iso and iso_arr[ii, 1] <= now:
                ii += 1
            in_iso = (ii < n_iso) and (iso_arr[ii, 0] <= now < iso_arr[ii, 1])

            prior_b = latest_b
            b_event = False
            while ib < n_b and bin_ts[ib] <= now:
                latest_b = bin_mid[ib]
                latest_b_ns = bin_ts[ib]
                ib += 1
                b_event = True

            m_event = False
            while im < n_m and mak_ts[im] <= now:
                latest_m = mak_mid[im]
                latest_m_ns = mak_ts[im]
                im += 1
                m_event = True

            while ig < n_g and basis_grid_ns[ig] <= now:
                ig += 1

            b_changed = b_event and np.isfinite(prior_b) and (latest_b != prior_b)
            if b_changed:
                price_updates += 1
                if latest_m_ns >= 0 and same_microsecond_target_feed(latest_m_ns, latest_b_ns):
                    micro_collisions += 1

            # Causal basis index strictly before `now`
            gi = np.searchsorted(basis_grid_ns, now, side="left") - 1
            basis_ok = (
                gi >= 0
                and gi < n_g
                and np.isfinite(basis_values[gi])
                and np.isfinite(basis_sigmas[gi])
                and basis_sigmas[gi] > 0.0
            )
            b_fresh = (latest_b_ns >= 0) and (0 <= now - latest_b_ns <= FRESH_BINANCE_NS) and np.isfinite(latest_b)
            m_fresh = (latest_m_ns >= 0) and (0 <= now - latest_m_ns <= FRESH_MAKER_BBO_NS) and np.isfinite(latest_m) and latest_m > 0.0

            if now >= next_sample_ns:
                if (not in_iso) and basis_ok and b_fresh and m_fresh and n_sp < sp_cap:
                    g_val = latest_b - latest_m - basis_values[gi]
                    s_val = basis_sigmas[gi]
                    sp_dt_s[n_sp] = 0.1
                    sp_gap_usdt[n_sp] = g_val
                    sp_gap_bps[n_sp] = 10000.0 * g_val / latest_m
                    sp_z[n_sp] = g_val / s_val
                    n_sp += 1
                next_sample_ns += step_ns

            cur_dir = 0
            obs_gap = np.nan
            hist_sig = np.nan
            if in_iso or (not basis_ok) or (not m_fresh):
                active_origin = False
                prev_evaluable = False
                prev_isolated = in_iso
                prev_invalid_basis = not basis_ok
                prev_stale_m = not m_fresh
                prev_stale_b = not b_fresh
            elif not b_fresh:
                active_origin = False
                prev_evaluable = True
                prev_isolated = False
                prev_invalid_basis = False
                prev_stale_m = False
                prev_stale_b = True
            else:
                prev_evaluable = True
                prev_isolated = False
                prev_invalid_basis = False
                prev_stale_m = False
                prev_stale_b = False
                obs_gap = latest_b - latest_m - basis_values[gi]
                hist_sig = basis_sigmas[gi]
                trigger_checks += 1
                same_tie = (
                    same_microsecond_target_feed(latest_m_ns, latest_b_ns)
                    if use_microsecond_tie
                    else m_event
                )
                (eff_gap, base_b, base_m, has_base, active_origin,
                 one_above, one_dom, one_act, one_tie) = gate_origin_filter(
                    obs_gap, hist_sig, latest_b, latest_m,
                    base_b, base_m, has_base, active_origin,
                    b_changed, same_tie, sigma_threshold,
                )
                above_trigger += one_above
                direction_ok += one_dom
                raw_activations += one_act
                tie_excluded += one_tie
                if active_origin and eff_gap > 0.0:
                    cur_dir = 1
                elif active_origin and eff_gap < 0.0:
                    cur_dir = -1

            if cur_ep_open and cur_dir != cur_ep_dir:
                if n_ep < ep_cap:
                    ep_start[n_ep] = cur_ep_start
                    ep_end[n_ep] = now
                    ep_dir[n_ep] = cur_ep_dir
                    ep_gap_usdt[n_ep] = cur_ep_gap_usdt
                    ep_gap_bps[n_ep] = cur_ep_gap_bps
                    ep_z[n_ep] = cur_ep_z
                    ep_mak_mid[n_ep] = cur_ep_mak_mid
                    ep_bin_mid[n_ep] = cur_ep_bin_mid
                    n_ep += 1
                else:
                    ep_overflow = 1
                cur_ep_open = False

            if (not cur_ep_open) and cur_dir != 0:
                cur_ep_open = True
                cur_ep_dir = cur_dir
                cur_ep_start = now
                cur_ep_gap_usdt = obs_gap
                cur_ep_gap_bps = 10000.0 * obs_gap / latest_m
                cur_ep_z = obs_gap / hist_sig
                cur_ep_mak_mid = latest_m
                cur_ep_bin_mid = latest_b

            prev_active_dir = cur_dir

            # Compute next transition timestamp strictly > now
            nxt = trade_stop_ns
            if ib < n_b and bin_ts[ib] < nxt:
                nxt = bin_ts[ib]
            if im < n_m and mak_ts[im] < nxt:
                nxt = mak_ts[im]
            if ig < n_g and basis_grid_ns[ig] < nxt:
                nxt = basis_grid_ns[ig]
            if next_sample_ns < nxt:
                nxt = next_sample_ns
            if ii < n_iso:
                if now < iso_arr[ii, 0] and iso_arr[ii, 0] < nxt:
                    nxt = iso_arr[ii, 0]
                elif now < iso_arr[ii, 1] and iso_arr[ii, 1] < nxt:
                    nxt = iso_arr[ii, 1]
            if latest_b_ns >= 0:
                b_exp = latest_b_ns + FRESH_BINANCE_NS + 1
                if b_exp > now and b_exp < nxt:
                    nxt = b_exp
            if latest_m_ns >= 0:
                m_exp = latest_m_ns + FRESH_MAKER_BBO_NS + 1
                if m_exp > now and m_exp < nxt:
                    nxt = m_exp

            dt = nxt - prev_t
            if dt > 0:
                if prev_isolated:
                    isolated_ns += dt
                elif prev_evaluable:
                    evaluable_ns += dt
                    if prev_stale_b:
                        stale_b_ns += dt
                    if prev_active_dir != 0:
                        active_ns += dt
                        if prev_active_dir > 0:
                            active_pos_ns += dt
                        else:
                            active_neg_ns += dt
                else:
                    if prev_invalid_basis:
                        invalid_basis_ns += dt
                    elif prev_stale_m:
                        stale_m_ns += dt
            prev_t = nxt
            now = nxt

        if cur_ep_open:
            if n_ep < ep_cap:
                ep_start[n_ep] = cur_ep_start
                ep_end[n_ep] = trade_stop_ns
                ep_dir[n_ep] = cur_ep_dir
                ep_gap_usdt[n_ep] = cur_ep_gap_usdt
                ep_gap_bps[n_ep] = cur_ep_gap_bps
                ep_z[n_ep] = cur_ep_z
                ep_mak_mid[n_ep] = cur_ep_mak_mid
                ep_bin_mid[n_ep] = cur_ep_bin_mid
                n_ep += 1
            else:
                ep_overflow = 1

        stats_arr[0] = evaluable_ns
        stats_arr[1] = active_ns
        stats_arr[2] = active_pos_ns
        stats_arr[3] = active_neg_ns
        stats_arr[4] = isolated_ns
        stats_arr[5] = stale_b_ns
        stats_arr[6] = stale_m_ns
        stats_arr[7] = invalid_basis_ns
        stats_arr[8] = price_updates
        stats_arr[9] = trigger_checks
        stats_arr[10] = above_trigger
        stats_arr[11] = direction_ok
        stats_arr[12] = raw_activations
        stats_arr[13] = tie_excluded
        stats_arr[14] = micro_collisions
        return n_ep, n_sp, ep_overflow

    return _replay_native_bbo_signal


_CACHED_SIGNAL_REPLAY = None


def compute_native_bbo_signal_health(
    *,
    date_utc: str,
    symbol: str,
    binance_visible_ns: np.ndarray,
    binance_mid: np.ndarray,
    maker_l1_local_ns: np.ndarray,
    maker_l1_mid: np.ndarray,
    grid: np.ndarray,
    basis: np.ndarray,
    sigma: np.ndarray,
    trade_start_ns: int,
    trade_stop_ns: int,
    day_end_ns: int,
    isolation_intervals: list[tuple[int, int]] | None = None,
    cross_timestamp_tie_mode: str = "microsecond",
    sigma_threshold: float = 1.645,
) -> dict[str, Any]:
    """Step 1 (Paper Section 5.1 & Fig 3-1 & Table 5-1): Native-BBO signal health check."""
    global _CACHED_SIGNAL_REPLAY
    if _CACHED_SIGNAL_REPLAY is None:
        _CACHED_SIGNAL_REPLAY = _compile_native_bbo_signal_replay()

    from fill_quality import asof_quotes

    bin_ts = np.ascontiguousarray(binance_visible_ns, dtype=np.int64)
    bin_m = np.ascontiguousarray(binance_mid, dtype=np.float64)
    mak_ts = np.ascontiguousarray(maker_l1_local_ns, dtype=np.int64)
    mak_m = np.ascontiguousarray(maker_l1_mid, dtype=np.float64)
    g_ns = np.ascontiguousarray(grid, dtype=np.int64)
    b_val = np.ascontiguousarray(basis, dtype=np.float64)
    s_val = np.ascontiguousarray(sigma, dtype=np.float64)
    iso_list = list(isolation_intervals or [])
    iso_arr = (
        np.asarray(iso_list, dtype=np.int64).reshape(-1, 2)
        if iso_list else np.empty((0, 2), dtype=np.int64)
    )

    ep_cap = min(max(len(bin_ts) + 16, 4096), 2_000_000)
    sp_cap = max(1, (int(trade_stop_ns) - int(trade_start_ns)) // 100_000_000 + 2)
    ep_start_buf = np.empty(ep_cap, dtype=np.int64)
    ep_end_buf = np.empty(ep_cap, dtype=np.int64)
    ep_dir_buf = np.empty(ep_cap, dtype=np.int8)
    ep_gap_usdt_buf = np.empty(ep_cap, dtype=np.float64)
    ep_gap_bps_buf = np.empty(ep_cap, dtype=np.float64)
    ep_z_buf = np.empty(ep_cap, dtype=np.float64)
    ep_mak_mid_buf = np.empty(ep_cap, dtype=np.float64)
    ep_bin_mid_buf = np.empty(ep_cap, dtype=np.float64)
    sp_dt_s_buf = np.zeros(sp_cap, dtype=np.float64)
    sp_gap_usdt_buf = np.full(sp_cap, np.nan, dtype=np.float64)
    sp_gap_bps_buf = np.full(sp_cap, np.nan, dtype=np.float64)
    sp_z_buf = np.full(sp_cap, np.nan, dtype=np.float64)
    stats_arr = np.zeros(15, dtype=np.int64)

    n_ep_i, n_sp_i, ep_overflow = _CACHED_SIGNAL_REPLAY(
        bin_ts, bin_m, mak_ts, mak_m, g_ns, b_val, s_val, iso_arr,
        int(trade_start_ns), int(trade_stop_ns),
        cross_timestamp_tie_mode == "microsecond",
        ep_start_buf, ep_end_buf, ep_dir_buf,
        ep_gap_usdt_buf, ep_gap_bps_buf, ep_z_buf,
        ep_mak_mid_buf, ep_bin_mid_buf,
        sp_dt_s_buf, sp_gap_usdt_buf, sp_gap_bps_buf, sp_z_buf,
        stats_arr,
        float(sigma_threshold),
    )
    if ep_overflow:
        raise RuntimeError(f"Signal episode buffer overflow on {date_utc} {symbol} (cap={ep_cap})")

    ep_start = ep_start_buf[:n_ep_i]
    ep_end = ep_end_buf[:n_ep_i]
    ep_dir = ep_dir_buf[:n_ep_i]
    ep_gap_usdt = ep_gap_usdt_buf[:n_ep_i]
    ep_gap_bps = ep_gap_bps_buf[:n_ep_i]
    ep_z = ep_z_buf[:n_ep_i]
    ep_mak_mid = ep_mak_mid_buf[:n_ep_i]
    ep_bin_mid = ep_bin_mid_buf[:n_ep_i]
    sp_dt_s = sp_dt_s_buf[:n_sp_i]
    sp_gap_usdt = sp_gap_usdt_buf[:n_sp_i]
    sp_gap_bps = sp_gap_bps_buf[:n_sp_i]
    sp_z = sp_z_buf[:n_sp_i]

    total_session_ns = max(1, int(trade_stop_ns) - int(trade_start_ns))
    evaluable_ns = int(stats_arr[0])
    active_ns = int(stats_arr[1])
    active_pos_ns = int(stats_arr[2])
    active_neg_ns = int(stats_arr[3])
    isolated_ns = int(stats_arr[4])
    stale_b_ns = int(stats_arr[5])
    stale_m_ns = int(stats_arr[6])
    invalid_basis_ns = int(stats_arr[7])

    n_ep = int(len(ep_start))
    n_pos = int(np.sum(ep_dir == 1))
    n_neg = int(np.sum(ep_dir == -1))
    dur_ms = (ep_end - ep_start).astype(np.float64) / 1e6 if n_ep else np.empty(0, dtype=np.float64)

    # 4.2 Short-horizon directional prediction (100ms, 500ms, 1000ms)
    horizons_out: dict[str, Any] = {}
    for h in HORIZONS:
        h_ns = int(h) * 1_000_000
        if n_ep == 0:
            horizons_out[str(h)] = {
                "horizon_ms": h,
                "total_episodes": 0,
                "valid_count": 0,
                "coverage_fraction": None,
                "excluded_past_day_end": 0,
                "excluded_isolation_overlap": 0,
                "excluded_stale_or_missing_quote": 0,
                "same_direction_count": 0,
                "unchanged_count": 0,
                "opposite_direction_count": 0,
                "same_direction_rate": None,
                "unchanged_rate": None,
                "opposite_direction_rate": None,
                "miss_rate_unchanged_plus_opposite": None,
                "mean_directional_drift_bps": None,
                "median_directional_drift_bps": None,
                "future_quote_updated_count": 0,
                "future_quote_updated_rate": None,
                "same_direction_rate_given_quote_updated": None,
                "mean_directional_drift_bps_given_quote_updated": None,
            }
            continue

        t_fut = ep_start + h_ns
        past_end = t_fut >= int(day_end_ns)
        overlaps_iso = _window_overlaps_intervals(ep_start, t_fut, iso_list)
        fut_mid, fut_age, fut_valid = asof_quotes(mak_ts, mak_m, t_fut, True, int(day_end_ns))
        fresh_quote = fut_valid & (fut_age >= 0) & (fut_age <= FRESH_MAKER_BBO_NS) & np.isfinite(fut_mid) & (fut_mid > 0)
        stale_or_missing = (~past_end) & (~overlaps_iso) & (~fresh_quote)
        valid = (~past_end) & (~overlaps_iso) & fresh_quote & np.isfinite(ep_mak_mid) & (ep_mak_mid > 0)

        n_val = int(valid.sum())
        if n_val == 0:
            horizons_out[str(h)] = {
                "horizon_ms": h,
                "total_episodes": n_ep,
                "valid_count": 0,
                "coverage_fraction": 0.0,
                "excluded_past_day_end": int(past_end.sum()),
                "excluded_isolation_overlap": int((~past_end & overlaps_iso).sum()),
                "excluded_stale_or_missing_quote": int(stale_or_missing.sum()),
                "same_direction_count": 0,
                "unchanged_count": 0,
                "opposite_direction_count": 0,
                "same_direction_rate": None,
                "unchanged_rate": None,
                "opposite_direction_rate": None,
                "miss_rate_unchanged_plus_opposite": None,
                "mean_directional_drift_bps": None,
                "median_directional_drift_bps": None,
                "future_quote_updated_count": 0,
                "future_quote_updated_rate": None,
                "same_direction_rate_given_quote_updated": None,
                "mean_directional_drift_bps_given_quote_updated": None,
            }
            continue

        dir_v = ep_dir[valid].astype(np.float64)
        m0_v = ep_mak_mid[valid]
        mh_v = fut_mid[valid]
        drift_bps = 10_000.0 * dir_v * (mh_v - m0_v) / m0_v

        same_mask = drift_bps > 1e-12
        opp_mask = drift_bps < -1e-12
        unch_mask = ~(same_mask | opp_mask)

        # Whether target BBO actually updated strictly after ep_start and at/before t_fut
        fut_quote_ts = t_fut[valid] - fut_age[valid]
        updated = fut_quote_ts > ep_start[valid]
        n_upd = int(updated.sum())

        horizons_out[str(h)] = {
            "horizon_ms": h,
            "total_episodes": n_ep,
            "valid_count": n_val,
            "coverage_fraction": float(n_val / n_ep),
            "excluded_past_day_end": int(past_end.sum()),
            "excluded_isolation_overlap": int((~past_end & overlaps_iso).sum()),
            "excluded_stale_or_missing_quote": int(stale_or_missing.sum()),
            "same_direction_count": int(same_mask.sum()),
            "unchanged_count": int(unch_mask.sum()),
            "opposite_direction_count": int(opp_mask.sum()),
            "same_direction_rate": float(same_mask.mean()),
            "unchanged_rate": float(unch_mask.mean()),
            "opposite_direction_rate": float(opp_mask.mean()),
            "miss_rate_unchanged_plus_opposite": float((unch_mask | opp_mask).mean()),
            "mean_directional_drift_bps": float(np.mean(drift_bps)),
            "median_directional_drift_bps": float(np.median(drift_bps)),
            "p10_directional_drift_bps": float(np.quantile(drift_bps, 0.10)),
            "p90_directional_drift_bps": float(np.quantile(drift_bps, 0.90)),
            "future_quote_updated_count": n_upd,
            "future_quote_updated_rate": float(n_upd / n_val),
            "same_direction_rate_given_quote_updated": (
                float(same_mask[updated].mean()) if n_upd > 0 else None
            ),
            "opposite_direction_rate_given_quote_updated": (
                float(opp_mask[updated].mean()) if n_upd > 0 else None
            ),
            "mean_directional_drift_bps_given_quote_updated": (
                float(np.mean(drift_bps[updated])) if n_upd > 0 else None
            ),
        }

    return {
        "date_utc": date_utc,
        "symbol": symbol,
        "source_book": "native_bbo_only",
        "engine_l2_identity_assumed": False,
        "note": (
            "Lightweight causal signal health check on native Binance @bookTicker and "
            "native Bybit orderbook.1 BBO; distinct from engine reconstructed-L2 book signal state."
        ),
        "session": {
            "trade_start_ns": int(trade_start_ns),
            "trade_stop_ns": int(trade_stop_ns),
            "total_session_seconds": round(total_session_ns / 1e9, 3),
            "evaluable_seconds": round(evaluable_ns / 1e9, 3),
            "evaluable_coverage_fraction": float(evaluable_ns / total_session_ns),
            "active_seconds": round(active_ns / 1e9, 3),
            "active_positive_seconds": round(active_pos_ns / 1e9, 3),
            "active_negative_seconds": round(active_neg_ns / 1e9, 3),
            "duty_cycle": (float(active_ns / evaluable_ns) if evaluable_ns > 0 else None),
            "duty_cycle_positive": (float(active_pos_ns / evaluable_ns) if evaluable_ns > 0 else None),
            "duty_cycle_negative": (float(active_neg_ns / evaluable_ns) if evaluable_ns > 0 else None),
            "isolated_seconds": round(isolated_ns / 1e9, 3),
            "stale_maker_bbo_seconds": round(stale_m_ns / 1e9, 3),
            "invalid_basis_seconds": round(invalid_basis_ns / 1e9, 3),
            "binance_quiet_gt_250ms_seconds": round(stale_b_ns / 1e9, 3),
        },
        "episodes": {
            "total_activations": n_ep,
            "positive_activations": n_pos,
            "negative_activations": n_neg,
            "duration_ms": _distribution_summary(dur_ms),
            "init_gap_bps": _distribution_summary(ep_gap_bps),
            "init_z_score": _distribution_summary(ep_z),
        },
        "filter_counters": {
            "binance_price_updates": int(stats_arr[8]),
            "eligible_gap_checks": int(stats_arr[9]),
            "above_threshold_checks": int(stats_arr[10]),
            "directional_dominance_checks": int(stats_arr[11]),
            "raw_filter_activations": int(stats_arr[12]),
            "same_timestamp_ties_blocked": int(stats_arr[13]),
            "microsecond_collisions": int(stats_arr[14]),
        },
        "abnormal_spread_distribution_100ms": {
            "sample_count": int(len(sp_dt_s)),
            "gap_usdt": _distribution_summary(sp_gap_usdt, sp_dt_s),
            "gap_bps": _distribution_summary(sp_gap_bps, sp_dt_s),
            "z_score": _distribution_summary(sp_z, sp_dt_s),
            "fig31_z_histogram": _histogram_summary(sp_z, sp_dt_s, FIG31_Z_BINS),
            "fig31_bps_histogram": _histogram_summary(sp_gap_bps, sp_dt_s, FIG31_BPS_BINS),
        },
        "directional_prediction": horizons_out,
    }


# ------------------------------------------------------------------ 4-Way Signal Classification
def classify_fills_four_way_from_probes(
    fills: dict[str, np.ndarray],
    probe_rows: np.ndarray,
    inverse: np.ndarray,
    *,
    order_entry_latency_ns: int,
    guard_ns: int,
    min_cancel_ns: int,
    tick_size: float,
    trade_start_ns: int,
    isolation_intervals: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Four-way signal classification at theoretical cancel deadline (`exch_ts - entry_lat - guard`).

    Categories:
      - `threatened`: evaluable & active & fresh (<=250ms) & threatens fill side
      - `opposite`: evaluable & active & fresh (<=250ms) & opposite to fill side
      - `inactive`: evaluable & not active (includes quiet Binance >250ms outside outages)
      - `signal_unevaluable`: deadline inside isolation window, invalid/crossed maker book,
        pre-warmup, missing Binance history, or non-finite/non-positive sigma.
    """
    n = int(len(fills["side"]))
    if n == 0:
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)
        empty_b = np.empty(0, dtype=bool)
        return {
            "exchange_timestamp_ns": empty_i,
            "side": empty_i,
            "order_request_deadline_ns": empty_i,
            "signal_class": np.empty(0, dtype="<U24"),
            "unevaluable_reason": np.empty(0, dtype="<U32"),
            "threatened": empty_b,
            "opposite": empty_b,
            "inactive": empty_b,
            "signal_unevaluable": empty_b,
            "inactive_binance_quiet_gt_250ms": empty_b,
            "effective_gap_usdt": empty_f,
            "observed_gap_usdt": empty_f,
            "sigma_usdt": empty_f,
            "signal_active_at_deadline": empty_b,
            "open_order_present_in_local_engine": empty_b,
            "order_cancellable_in_local_engine": empty_b,
            "shadow_quote_would_change": empty_b,
            "side_action_rate_ready": empty_b,
            "order_price_matches_fill": empty_b,
            "theoretical_pre_fill_cancel_request": empty_b,
            "theoretical_pre_fill_cancel_and_price_matched": empty_b,
        }

    if probe_rows.ndim != 2 or probe_rows.shape[1] != 25 or len(inverse) != n:
        raise ValueError(f"Malformed probe buffer: rows={probe_rows.shape}, inverse={len(inverse)}, fills={n}")

    r = probe_rows[inverse]
    side = np.asarray(fills["side"], dtype=np.int64)
    exch_ts = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    exec_price = np.asarray(fills["exec_price"], dtype=np.float64)
    deadline = exch_ts - int(order_entry_latency_ns) - int(guard_ns)

    in_iso = _timestamps_in_intervals(deadline, isolation_intervals)
    pre_warmup = deadline < int(trade_start_ns)
    best_bid_tick = r[:, 20]
    best_ask_tick = r[:, 21]
    book_invalid = (
        (~np.isfinite(best_bid_tick))
        | (~np.isfinite(best_ask_tick))
        | (best_bid_tick <= 0.0)
        | (best_ask_tick <= best_bid_tick)
        | (best_ask_tick >= 1_000_000_000.0)
    )
    latest_bin_ns = r[:, 13]
    no_binance_yet = (~np.isfinite(latest_bin_ns)) | (latest_bin_ns < 0.0)
    sigma_u = r[:, 9]
    last_dec_ns = r[:, 11]
    basis_invalid = (~np.isfinite(sigma_u)) | (sigma_u <= 0.0) | (last_dec_ns < 0.0)

    # Note: quiet Binance (>250ms since last update) outside isolation is legitimately INACTIVE,
    # NOT unevaluable, because engine intentionally deactivates signal on >250ms silence.
    bin_fresh_at_deadline = (~no_binance_yet) & ((deadline - latest_bin_ns) >= 0.0) & ((deadline - latest_bin_ns) <= FRESH_BINANCE_NS)

    uneval = in_iso | pre_warmup | book_invalid | no_binance_yet | (basis_invalid & bin_fresh_at_deadline)
    uneval_reason = np.where(
        in_iso, "isolation_window",
        np.where(
            pre_warmup, "pre_warmup",
            np.where(
                book_invalid, "invalid_maker_book",
                np.where(
                    no_binance_yet, "no_binance_bbo_yet",
                    np.where(basis_invalid & bin_fresh_at_deadline, "basis_or_sigma_unavailable", ""),
                ),
            ),
        ),
    )

    effective = r[:, 7]
    active = (~uneval) & bin_fresh_at_deadline & np.isfinite(effective) & (effective != 0.0) & (r[:, 10] > 0.5)
    threatened = active & (((effective > 0.0) & (side == -1)) | ((effective < 0.0) & (side == 1)))
    opposite = active & (~threatened)
    inactive = (~uneval) & (~active)
    inactive_quiet = inactive & (~bin_fresh_at_deadline)

    signal_class = np.where(
        uneval, "signal_unevaluable",
        np.where(threatened, "threatened", np.where(opposite, "opposite", "inactive")),
    )

    # Five theoretical pre-fill cancel opportunity checks (meaningful on baseline shadow probe rows)
    order_tick = np.where(side == 1, r[:, 0], r[:, 1])
    n_open = np.where(side == 1, r[:, 2], r[:, 3])
    n_cancellable = np.where(side == 1, r[:, 4], r[:, 5])
    action_time = np.where(side == 1, r[:, 18], r[:, 19])
    shadow_tick = np.where(side == 1, r[:, 16], r[:, 17])

    has_open = (n_open > 0.0) & np.isfinite(order_tick)
    has_cancel = (n_cancellable > 0.0) & np.isfinite(order_tick)
    quote_would_change = has_cancel & np.isfinite(shadow_tick) & (order_tick != shadow_tick)
    allowed_by_rate = (deadline - action_time) >= int(min_cancel_ns)
    snapshot_px = order_tick * float(tick_size)
    price_matches = has_open & np.isclose(snapshot_px, exec_price, rtol=0.0, atol=max(1e-9, 0.05 * tick_size))
    can_attempt = threatened & has_cancel & quote_would_change & allowed_by_rate
    can_attempt_px = can_attempt & price_matches

    return {
        "exchange_timestamp_ns": exch_ts,
        "side": side,
        "order_request_deadline_ns": deadline,
        "signal_class": signal_class,
        "unevaluable_reason": uneval_reason,
        "threatened": threatened,
        "opposite": opposite,
        "inactive": inactive,
        "signal_unevaluable": uneval,
        "inactive_binance_quiet_gt_250ms": inactive_quiet,
        "effective_gap_usdt": np.where(active, effective, 0.0),
        "observed_gap_usdt": r[:, 8],
        "sigma_usdt": sigma_u,
        "signal_active_at_deadline": active,
        "open_order_present_in_local_engine": has_open,
        "order_cancellable_in_local_engine": has_cancel,
        "shadow_quote_would_change": quote_would_change,
        "side_action_rate_ready": allowed_by_rate,
        "order_price_matches_fill": price_matches,
        "theoretical_pre_fill_cancel_request": can_attempt,
        "theoretical_pre_fill_cancel_and_price_matched": can_attempt_px,
    }


# ------------------------------------------------------------------ 5-Dimension Shadow Parity
def verify_shadow_replay_full_parity(
    *,
    base_fills: dict[str, np.ndarray],
    shadow_fills: dict[str, np.ndarray],
    base_trading: dict[str, Any],
    shadow_trading: dict[str, Any],
    base_records: np.ndarray,
    shadow_records: np.ndarray,
    base_decisions: int,
    shadow_decisions: int,
    base_max_ops: int,
    shadow_max_ops: int,
    common_glft_class: np.ndarray,
    shadow_glft_class: np.ndarray,
) -> dict[str, Any]:
    """Verify all 5 required shadow-replay parity dimensions (Section 6.1).

    Does NOT raise on mismatch; returns `{parity_verified, checks, first_diff, reason}`
    so callers can block mechanism analysis cleanly for that market-day.
    """
    from tokyo_l2_research_stages import verify_fill_parity

    checks: dict[str, Any] = {}
    first_diff: dict[str, Any] | None = None

    # 1. Fill multiset exact parity (time, side, price, qty)
    try:
        fp_details = verify_fill_parity(shadow_fills, base_fills)
        checks["fills_multiset_exact"] = True
        checks["fill_parity_details"] = fp_details
    except Exception as exc:
        checks["fills_multiset_exact"] = False
        first_diff = {"dimension": "fills_multiset_exact", "detail": str(exc)}

    # 2. Order submit / cancel / decision behavior
    order_diffs = {}
    for k, bv, sv in (
        ("submissions", int(base_trading["submissions"]), int(shadow_trading["submissions"])),
        ("cancel_requests", int(base_trading["cancel_requests"]), int(shadow_trading["cancel_requests"])),
        ("decisions", int(base_decisions), int(shadow_decisions)),
        ("max_ops_per_sec", int(base_max_ops), int(shadow_max_ops)),
    ):
        if bv != sv:
            order_diffs[k] = {"baseline": bv, "shadow": sv}
    checks["order_behavior_exact"] = len(order_diffs) == 0
    checks["order_behavior_diffs"] = order_diffs
    if order_diffs and first_diff is None:
        first_diff = {"dimension": "order_behavior_exact", "detail": order_diffs}

    # 3. Full 100ms inventory & cash trajectory parity
    traj_ok = True
    traj_info: dict[str, Any] = {
        "baseline_samples": int(len(base_records)),
        "shadow_samples": int(len(shadow_records)),
    }
    if len(base_records) != len(shadow_records):
        traj_ok = False
        traj_info["error"] = "sample_length_mismatch"
    elif len(base_records) > 0:
        ts_eq = bool(np.array_equal(base_records["timestamp"], shadow_records["timestamp"]))
        pos_diff = float(np.max(np.abs(base_records["position"] - shadow_records["position"])))
        bal_diff = float(np.max(np.abs(base_records["balance"] - shadow_records["balance"])))
        traj_info["timestamps_exact"] = ts_eq
        traj_info["max_abs_position_diff"] = pos_diff
        traj_info["max_abs_balance_diff"] = bal_diff
        if (not ts_eq) or pos_diff > 1e-9 or bal_diff > 1e-6:
            traj_ok = False
            bad_pos = np.flatnonzero(np.abs(base_records["position"] - shadow_records["position"]) > 1e-9)
            bad_bal = np.flatnonzero(np.abs(base_records["balance"] - shadow_records["balance"]) > 1e-6)
            traj_info["first_pos_diff_idx"] = int(bad_pos[0]) if len(bad_pos) else None
            traj_info["first_bal_diff_idx"] = int(bad_bal[0]) if len(bad_bal) else None
    checks["inventory_cash_trajectory_exact"] = traj_ok
    checks["trajectory_details"] = traj_info
    if (not traj_ok) and first_diff is None:
        first_diff = {"dimension": "inventory_cash_trajectory_exact", "detail": traj_info}

    # 4. Final equity & ledger parity
    ledger_diffs = {}
    for field in ("end_net_marked_equity_usdt", "fee_usdt", "balance_usdt", "end_position_contracts", "trading_value_usdt"):
        bv = float(base_trading[field])
        sv = float(shadow_trading[field])
        if not math.isclose(bv, sv, rel_tol=0.0, abs_tol=1e-7):
            ledger_diffs[field] = {"baseline": bv, "shadow": sv, "diff": sv - bv}
    checks["final_ledger_exact"] = len(ledger_diffs) == 0
    checks["ledger_diffs"] = ledger_diffs
    if ledger_diffs and first_diff is None:
        first_diff = {"dimension": "final_ledger_exact", "detail": ledger_diffs}

    # 5. Common public signal state & fill classification parity on baseline fills
    n_c = int(len(common_glft_class))
    n_s = int(len(shadow_glft_class))
    if n_c != n_s:
        sig_ok = False
        sig_info = {"error": f"length_mismatch: common={n_c} vs shadow={n_s}"}
    elif n_c == 0:
        sig_ok = True
        sig_info = {"total_fills": 0, "mismatches": 0, "exact_match_rate": 1.0}
    else:
        eq_mask = common_glft_class == shadow_glft_class
        n_mis = int((~eq_mask).sum())
        sig_ok = n_mis == 0
        sig_info = {
            "total_fills": n_c,
            "mismatches": n_mis,
            "exact_match_rate": float(eq_mask.mean()),
        }
        if n_mis > 0:
            bad_idx = int(np.flatnonzero(~eq_mask)[0])
            sig_info["first_mismatch"] = {
                "fill_index": bad_idx,
                "exchange_timestamp_ns": int(base_fills["exchange_timestamp_ns"][bad_idx]),
                "side": int(base_fills["side"][bad_idx]),
                "common_class": str(common_glft_class[bad_idx]),
                "shadow_class": str(shadow_glft_class[bad_idx]),
            }
    checks["common_signal_classification_exact"] = sig_ok
    checks["common_signal_details"] = sig_info
    if (not sig_ok) and first_diff is None:
        first_diff = {"dimension": "common_signal_classification_exact", "detail": sig_info}

    all_ok = all(
        checks[k] for k in (
            "fills_multiset_exact",
            "order_behavior_exact",
            "inventory_cash_trajectory_exact",
            "final_ledger_exact",
            "common_signal_classification_exact",
        )
    )
    return {
        "parity_verified": bool(all_ok),
        "checks": checks,
        "first_diff": first_diff,
        "reason": None if all_ok else f"shadow_parity_failed:{first_diff['dimension']}",
    }


# ------------------------------------------------------------------ Markout & Toxicity Helpers
def _safe_ratio(num: int, den: int) -> float | None:
    return float(num / den) if den > 0 else None


def _compute_markout_block(
    annotated: dict[str, np.ndarray],
    mask: np.ndarray,
    h: int,
    glft_p10_threshold: float | None,
) -> dict[str, Any]:
    """Compute markout + normal/severe toxicity block on a fill subset."""
    from fill_quality import stats

    n_sub = int(mask.sum())
    w = np.asarray(annotated["fill_notional_usdt"], dtype=np.float64)
    notional_all = float(np.sum(w[mask])) if n_sub else 0.0
    tm = np.asarray(annotated[f"total_markout_{h}ms_bps"], dtype=np.float64)
    fresh = np.asarray(annotated[f"total_fresh_{h}ms"], dtype=bool)
    upd = np.asarray(annotated[f"future_quote_updated_{h}ms"], dtype=bool)

    ok = mask & fresh & np.isfinite(tm)
    n_ok = int(ok.sum())
    if n_ok == 0:
        return {
            "fills": n_sub,
            "notional_usdt": notional_all,
            "valid_fills": 0,
            "coverage_fraction": (0.0 if n_sub > 0 else None),
            "total_markout": None,
            "normal_toxic_count": 0,
            "normal_toxic_fraction": None,
            "severe_toxic_count": 0,
            "severe_toxic_fraction": None,
            "positive_markout_count": 0,
            "positive_markout_fraction": None,
            "future_quote_updated_count": 0,
            "total_markout_after_quote_update": None,
        }

    x = tm[ok]
    ww = w[ok]
    norm_tox = x < 0.0
    pos_mo = x > 0.0
    if glft_p10_threshold is not None and math.isfinite(glft_p10_threshold):
        sev_tox = (x < 0.0) & (x <= glft_p10_threshold)
        sev_cnt = int(sev_tox.sum())
        sev_frac = float(sev_cnt / n_ok)
    else:
        sev_cnt = 0
        sev_frac = None

    upd_ok = ok & upd
    return {
        "fills": n_sub,
        "notional_usdt": notional_all,
        "valid_fills": n_ok,
        "coverage_fraction": float(n_ok / n_sub) if n_sub > 0 else None,
        "total_markout": stats(x, ww),
        "normal_toxic_count": int(norm_tox.sum()),
        "normal_toxic_fraction": float(norm_tox.mean()),
        "severe_toxic_count": sev_cnt,
        "severe_toxic_fraction": sev_frac,
        "positive_markout_count": int(pos_mo.sum()),
        "positive_markout_fraction": float(pos_mo.mean()),
        "future_quote_updated_count": int(upd_ok.sum()),
        "total_markout_after_quote_update": (
            stats(tm[upd_ok], w[upd_ok]) if upd_ok.any() else None
        ),
    }


def compute_glft_severe_thresholds(glft_annotated: dict[str, np.ndarray]) -> dict[str, Any]:
    """Compute daily per-horizon baseline `glft` p10 Total Markout thresholds (equal-weighted)."""
    out: dict[str, Any] = {}
    for h in HORIZONS:
        tm = np.asarray(glft_annotated[f"total_markout_{h}ms_bps"], dtype=np.float64)
        fresh = np.asarray(glft_annotated[f"total_fresh_{h}ms"], dtype=bool)
        ok = fresh & np.isfinite(tm)
        n_ok = int(ok.sum())
        if n_ok == 0:
            out[str(h)] = {
                "horizon_ms": h,
                "glft_valid_fills": 0,
                "p10_threshold_bps": None,
                "normal_toxic_count": 0,
                "normal_toxic_fraction": None,
                "severe_toxic_count": 0,
                "severe_toxic_fraction": None,
            }
            continue
        x = tm[ok]
        p10 = float(np.quantile(x, 0.10))
        norm_tox = x < 0.0
        sev_tox = (x < 0.0) & (x <= p10)
        out[str(h)] = {
            "horizon_ms": h,
            "glft_valid_fills": n_ok,
            "p10_threshold_bps": p10,
            "normal_toxic_count": int(norm_tox.sum()),
            "normal_toxic_fraction": float(norm_tox.mean()),
            "severe_toxic_count": int(sev_tox.sum()),
            "severe_toxic_fraction": float(sev_tox.mean()),
        }
    return out


def compute_common_signal_stratification(
    *,
    date_utc: str,
    symbol: str,
    annotated_by_model: dict[str, dict[str, np.ndarray]],
    classified_by_model: dict[str, dict[str, Any]],
    glft_thresholds: dict[str, Any],
) -> dict[str, Any]:
    """Section 5.4: Four-core-model fill stratification on the same common public signal state."""
    models_out: dict[str, Any] = {}
    for mname, ann in annotated_by_model.items():
        cls = classified_by_model[mname]
        s_class = cls["signal_class"]
        n_tot = int(len(s_class))
        w = np.asarray(ann["fill_notional_usdt"], dtype=np.float64)
        tot_notional = float(np.sum(w)) if n_tot else 0.0

        counts = {s: int(np.sum(s_class == s)) for s in SIGNAL_STRATA}
        uneval_reasons = Counter(
            str(x) for x in cls["unevaluable_reason"][cls["signal_unevaluable"]].tolist()
        )
        horizons_res: dict[str, Any] = {}
        for h in HORIZONS:
            p10 = glft_thresholds[str(h)]["p10_threshold_bps"]
            h_dict: dict[str, Any] = {}
            h_dict["all"] = _compute_markout_block(ann, np.ones(n_tot, dtype=bool), h, p10)
            for s in SIGNAL_STRATA:
                sel = s_class == s
                blk = _compute_markout_block(ann, sel, h, p10)
                blk["fill_share"] = _safe_ratio(int(sel.sum()), n_tot)
                blk["notional_share"] = (
                    float(blk["notional_usdt"] / tot_notional) if tot_notional > 0 else None
                )
                h_dict[s] = blk
            horizons_res[str(h)] = h_dict

        models_out[mname] = {
            "total_fills": n_tot,
            "total_notional_usdt": tot_notional,
            "stratum_counts": counts,
            "stratum_fractions": {s: _safe_ratio(counts[s], n_tot) for s in SIGNAL_STRATA},
            "inactive_binance_quiet_gt_250ms_count": int(np.sum(cls["inactive_binance_quiet_gt_250ms"])),
            "unevaluable_reasons": dict(sorted(uneval_reasons.items())),
            "horizons": horizons_res,
        }

    return {
        "date_utc": date_utc,
        "symbol": symbol,
        "glft_severe_thresholds": glft_thresholds,
        "models": models_out,
    }


def _confusion_metrics(warn: np.ndarray, toxic: np.ndarray) -> dict[str, Any]:
    tp = int(np.sum(warn & toxic))
    fp = int(np.sum(warn & (~toxic)))
    fn = int(np.sum((~warn) & toxic))
    tn = int(np.sum((~warn) & (~toxic)))
    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "warned_total": tp + fp,
        "toxic_total": tp + fn,
        "non_toxic_total": fp + tn,
        "precision": _safe_ratio(tp, tp + fp),
        "recall": _safe_ratio(tp, tp + fn),
        "miss_rate": _safe_ratio(fn, tp + fn),
        "fpr": _safe_ratio(fp, fp + tn),
        "false_alarm_rate": _safe_ratio(fp, tp + fp),
    }


def compute_toxicity_diagnostics(
    *,
    date_utc: str,
    symbol: str,
    glft_annotated: dict[str, np.ndarray],
    glft_classified: dict[str, Any],
    glft_thresholds: dict[str, Any],
) -> dict[str, Any]:
    """Section 6.2 & 6.3: Normal & severe toxicity diagnostics on fixed baseline `glft` fills."""
    from fill_quality import stats

    s_class = glft_classified["signal_class"]
    n_tot = int(len(s_class))
    sig_eval = s_class != "signal_unevaluable"
    warn_all = s_class == "threatened"
    w = np.asarray(glft_annotated["fill_notional_usdt"], dtype=np.float64)

    horizons_out: dict[str, Any] = {}
    for h in HORIZONS:
        p10 = glft_thresholds[str(h)]["p10_threshold_bps"]
        tm = np.asarray(glft_annotated[f"total_markout_{h}ms_bps"], dtype=np.float64)
        fresh = np.asarray(glft_annotated[f"total_fresh_{h}ms"], dtype=bool)
        fut_ok = fresh & np.isfinite(tm)
        eval_mask = sig_eval & fut_ok
        n_eval = int(eval_mask.sum())

        excl_fut = int((~fut_ok).sum())
        excl_sig = int((~sig_eval).sum())
        excl_either = int((~eval_mask).sum())

        if n_eval == 0:
            horizons_out[str(h)] = {
                "horizon_ms": h,
                "total_glft_fills": n_tot,
                "evaluated_fills": 0,
                "coverage_fraction": (0.0 if n_tot > 0 else None),
                "excluded_missing_future_quote": excl_fut,
                "excluded_signal_unevaluable": excl_sig,
                "excluded_either": excl_either,
                "glft_p10_threshold_bps": p10,
                "normal_toxicity": None,
                "severe_toxicity": None,
                "threatened_but_positive": None,
            }
            continue

        x = tm[eval_mask]
        ww = w[eval_mask]
        warn = warn_all[eval_mask]
        norm_tox = x < 0.0
        sev_tox = (
            (x < 0.0) & (x <= float(p10))
            if (p10 is not None and math.isfinite(p10))
            else np.zeros(n_eval, dtype=bool)
        )

        norm_cm = _confusion_metrics(warn, norm_tox)
        norm_cm["toxic_fraction"] = float(norm_tox.mean())
        norm_cm["toxic_mean_total_markout_bps"] = (
            float(np.mean(x[norm_tox])) if norm_tox.any() else None
        )
        norm_cm["tp_mean_total_markout_bps"] = (
            float(np.mean(x[warn & norm_tox])) if np.any(warn & norm_tox) else None
        )
        norm_cm["fn_mean_total_markout_bps"] = (
            float(np.mean(x[(~warn) & norm_tox])) if np.any((~warn) & norm_tox) else None
        )

        sev_cm = _confusion_metrics(warn, sev_tox)
        sev_cm["toxic_fraction"] = float(sev_tox.mean())
        sev_cm["toxic_mean_total_markout_bps"] = (
            float(np.mean(x[sev_tox])) if sev_tox.any() else None
        )
        sev_cm["tp_mean_total_markout_bps"] = (
            float(np.mean(x[warn & sev_tox])) if np.any(warn & sev_tox) else None
        )
        sev_cm["fn_mean_total_markout_bps"] = (
            float(np.mean(x[(~warn) & sev_tox])) if np.any((~warn) & sev_tox) else None
        )

        # Threatened-but-positive fills (forgone normal favorable fills diagnostic)
        t_pos = warn & (x > 0.0)
        t_nonneg = warn & (x >= 0.0)
        n_warn = int(warn.sum())
        n_t_pos = int(t_pos.sum())
        threatened_pos = {
            "count": n_t_pos,
            "nonnegative_count": int(t_nonneg.sum()),
            "fraction_of_warned": _safe_ratio(n_t_pos, n_warn),
            "fraction_of_evaluated": _safe_ratio(n_t_pos, n_eval),
            "notional_usdt": float(np.sum(ww[t_pos])) if n_t_pos else 0.0,
            "total_markout": stats(x[t_pos], ww[t_pos]) if n_t_pos else None,
        }

        horizons_out[str(h)] = {
            "horizon_ms": h,
            "total_glft_fills": n_tot,
            "evaluated_fills": n_eval,
            "coverage_fraction": float(n_eval / n_tot) if n_tot > 0 else None,
            "excluded_missing_future_quote": excl_fut,
            "excluded_signal_unevaluable": excl_sig,
            "excluded_either": excl_either,
            "glft_p10_threshold_bps": p10,
            "normal_toxicity": norm_cm,
            "severe_toxicity": sev_cm,
            "threatened_but_positive": threatened_pos,
        }

    return {
        "date_utc": date_utc,
        "symbol": symbol,
        "total_glft_fills": n_tot,
        "stratum_counts": {s: int(np.sum(s_class == s)) for s in SIGNAL_STRATA},
        "horizons": horizons_out,
    }


# ------------------------------------------------------------------ Section 6.5 Pairing
def pair_fill_ids_both(
    baseline: dict[str, np.ndarray],
    comparison: dict[str, np.ndarray],
) -> tuple[np.ndarray, np.ndarray]:
    """Strict multiset pairing on (exchange_timestamp_ns, side) returning masks for BOTH sides."""
    remain: dict[tuple[int, int], deque[int]] = defaultdict(deque)
    n_c = len(comparison["side"])
    for j in range(n_c):
        remain[(int(comparison["exchange_timestamp_ns"][j]), int(comparison["side"][j]))].append(j)
    n_b = len(baseline["side"])
    shared_b = np.zeros(n_b, dtype=bool)
    shared_c = np.zeros(n_c, dtype=bool)
    for i in range(n_b):
        key = (int(baseline["exchange_timestamp_ns"][i]), int(baseline["side"][i]))
        if remain[key]:
            j = remain[key].popleft()
            shared_b[i] = True
            shared_c[j] = True
    if int(shared_b.sum()) != int(shared_c.sum()):
        raise AssertionError("Multiset pairing symmetry violated")
    return shared_b, shared_c


def compute_shared_and_unique_fills(
    *,
    date_utc: str,
    symbol: str,
    glft_fills: dict[str, np.ndarray],
    glft_annotated: dict[str, np.ndarray],
    glft_classified: dict[str, Any],
    signal_models: dict[str, dict[str, Any]],
    glft_thresholds: dict[str, Any],
) -> dict[str, Any]:
    """Section 6.5: Shared, baseline-only, and signal-model-only fills across all signal models."""
    out_models: dict[str, Any] = {}
    g_cls = glft_classified["signal_class"]
    g_cancel = glft_classified["theoretical_pre_fill_cancel_request"]

    for mname, bundle in signal_models.items():
        if mname == "glft":
            continue
        m_fills = bundle["fills"]
        m_ann = bundle["annotated"]
        m_cls = bundle["classified"]["signal_class"]

        shared_b, shared_m = pair_fill_ids_both(glft_fills, m_fills)
        base_only = ~shared_b
        sig_only = ~shared_m

        def _strata_counts(cls_arr: np.ndarray, mask: np.ndarray, cancel_arr: np.ndarray | None = None) -> dict[str, Any]:
            res = {s: int(np.sum(mask & (cls_arr == s))) for s in SIGNAL_STRATA}
            if cancel_arr is not None:
                res["threatened_theoretical_cancellable"] = int(
                    np.sum(mask & (cls_arr == "threatened") & cancel_arr)
                )
            return res

        horizons_out: dict[str, Any] = {}
        for h in HORIZONS:
            p10 = glft_thresholds[str(h)]["p10_threshold_bps"]
            horizons_out[str(h)] = {
                "shared_baseline_side": _compute_markout_block(glft_annotated, shared_b, h, p10),
                "shared_signal_side": _compute_markout_block(m_ann, shared_m, h, p10),
                "baseline_only": _compute_markout_block(glft_annotated, base_only, h, p10),
                "signal_model_only": _compute_markout_block(m_ann, sig_only, h, p10),
                "baseline_only_threatened": _compute_markout_block(
                    glft_annotated, base_only & (g_cls == "threatened"), h, p10
                ),
                "baseline_only_threatened_cancellable": _compute_markout_block(
                    glft_annotated, base_only & (g_cls == "threatened") & g_cancel, h, p10
                ),
                "baseline_only_inactive": _compute_markout_block(
                    glft_annotated, base_only & (g_cls == "inactive"), h, p10
                ),
                "signal_model_only_threatened": _compute_markout_block(
                    m_ann, sig_only & (m_cls == "threatened"), h, p10
                ),
                "signal_model_only_opposite": _compute_markout_block(
                    m_ann, sig_only & (m_cls == "opposite"), h, p10
                ),
                "signal_model_only_inactive": _compute_markout_block(
                    m_ann, sig_only & (m_cls == "inactive"), h, p10
                ),
            }

        out_models[mname] = {
            "baseline_fills": int(len(shared_b)),
            "signal_model_fills": int(len(shared_m)),
            "shared_count": int(shared_b.sum()),
            "baseline_only_count": int(base_only.sum()),
            "signal_model_only_count": int(sig_only.sum()),
            "net_fill_diff": int(len(shared_m) - len(shared_b)),
            "signal_distribution": {
                "shared_baseline_side": _strata_counts(g_cls, shared_b, g_cancel),
                "baseline_only": _strata_counts(g_cls, base_only, g_cancel),
                "signal_model_only": _strata_counts(m_cls, sig_only, None),
            },
            "horizons": horizons_out,
        }

    return {
        "date_utc": date_utc,
        "symbol": symbol,
        "vs_models": out_models,
    }


# ------------------------------------------------------------------ Compact Trajectory & Curves
def summarize_calibration_trace(trace: list[dict[str, Any]], sample_every_s: float = 60.0) -> dict[str, Any]:
    """Summarize GLFT parameter trajectory + 1-minute downsampled series for archival."""
    if not trace:
        return {"count": 0, "summary": {}, "sampled_1m": []}
    fields = (
        "A_per_second",
        "k_per_real_tick",
        "sigma_tick_per_sqrt_second",
        "half_spread_ticks",
        "skew_ticks_per_contract",
    )
    summary: dict[str, Any] = {}
    for f in fields:
        vals = np.array([float(r.get(f, math.nan)) for r in trace], dtype=np.float64)
        summary[f] = _distribution_summary(vals)

    sampled = []
    next_t = -1e18
    for r in trace:
        t = float(r.get("elapsed_seconds_after_training", 0.0))
        if t >= next_t - 1e-6:
            sampled.append({
                "t_s": round(t, 1),
                "A": round(float(r["A_per_second"]), 6),
                "k": round(float(r["k_per_real_tick"]), 6),
                "sigma": round(float(r["sigma_tick_per_sqrt_second"]), 6),
                "half_ticks": round(float(r["half_spread_ticks"]), 4),
                "skew_ticks": round(float(r["skew_ticks_per_contract"]), 6),
            })
            next_t = t + sample_every_s
    return {
        "count": len(trace),
        "first": trace[0],
        "last": trace[-1],
        "summary": summary,
        "sampled_1m": sampled,
    }


def build_compact_day_curves(
    *,
    models_records: dict[str, np.ndarray],
    annotated_by_model: dict[str, dict[str, np.ndarray]],
    classified_by_model: dict[str, dict[str, Any]],
    ctval: float,
    day_start_ns: int,
    curve_stride_samples: int = 100,  # 100 * 100ms = 10s resolution (~8,580 pts/day)
) -> dict[str, np.ndarray]:
    """Build compact derived arrays for cumulative PnL/inventory & markout distribution plots.

    Contains ZERO raw market ticks, quotes, or orderbook snapshots.
    """
    out: dict[str, np.ndarray] = {}
    model_names = sorted(models_records.keys())
    out["model_names"] = np.asarray(model_names, dtype="<U32")

    for mname in model_names:
        rec = models_records[mname]
        if len(rec) > 0:
            # Take every stride-th sample plus the final sample
            idx = np.arange(0, len(rec), max(1, int(curve_stride_samples)), dtype=np.int64)
            if idx[-1] != len(rec) - 1:
                idx = np.append(idx, len(rec) - 1)
            sub = rec[idx]
            ts_s = (sub["timestamp"].astype(np.int64) - int(day_start_ns)).astype(np.float64) / 1e9
            mid = sub["price"].astype(np.float64)
            pos = sub["position"].astype(np.float64)
            bal = sub["balance"].astype(np.float64)
            # Zero-fee gross marked equity relative to t0
            valid = np.isfinite(mid)
            first_idx = int(np.flatnonzero(valid)[0]) if valid.any() else 0
            eq0 = float(bal[first_idx] + ctval * pos[first_idx] * mid[first_idx]) if valid.any() else 0.0
            gross_pnl = bal + ctval * pos * mid - eq0
            out[f"curve_{mname}_t_s"] = ts_s.astype(np.float32)
            out[f"curve_{mname}_gross_pnl_usdt"] = gross_pnl.astype(np.float32)
            out[f"curve_{mname}_pos_contracts"] = pos.astype(np.float32)

        ann = annotated_by_model[mname]
        cls = classified_by_model[mname]
        s_ids = np.array([STRATUM_TO_ID[str(x)] for x in cls["signal_class"]], dtype=np.int8)
        out[f"fills_{mname}_side"] = np.asarray(ann["side"], dtype=np.int8)
        out[f"fills_{mname}_notional_usdt"] = np.asarray(ann["fill_notional_usdt"], dtype=np.float32)
        out[f"fills_{mname}_signal_class_id"] = s_ids
        for h in HORIZONS:
            out[f"fills_{mname}_tm_{h}ms"] = np.asarray(ann[f"total_markout_{h}ms_bps"], dtype=np.float32)
            out[f"fills_{mname}_fresh_{h}ms"] = np.asarray(ann[f"total_fresh_{h}ms"], dtype=bool)
    return out


# ------------------------------------------------------------------ Scheme B Audited Helpers & Market Microstructure
def classify_fills_from_frozen_sequence_causal(
    fills: dict[str, np.ndarray],
    seq_ts_ns: np.ndarray,
    seq_active: np.ndarray,
    seq_direction: np.ndarray,
    seq_abs_gap_usdt: np.ndarray,
    seq_signal_valid: np.ndarray,
    seq_in_isolation: np.ndarray,
    *,
    order_entry_latency_ns: int,
    guard_ns: int,
    trade_start_ns: int,
    isolation_intervals: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Causal at-deadline 4-way fill classification from the frozen public signal sequence.

    Follows the audited Scheme B convention (matching `audit_shadow_quote_and_cancel_opportunity`
    and `classify_fills_four_way_from_probes`):
      - `signal_unevaluable`: deadline inside isolation window, before warmup end, or prior to
        first frozen sequence record.
      - `threatened` / `opposite`: evaluable & active (`seq_active == 1`).
      - `inactive`: evaluable & not active (including quiet Binance >250ms outside outages,
        which is tracked separately in `inactive_binance_quiet_gt_250ms`).
    """
    exch_ts = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    side = np.asarray(fills["side"], dtype=np.int64)
    n = int(len(side))
    if n == 0:
        empty_i = np.empty(0, dtype=np.int64)
        empty_f = np.empty(0, dtype=np.float64)
        empty_b = np.empty(0, dtype=bool)
        return {
            "exchange_timestamp_ns": empty_i,
            "side": empty_i,
            "order_request_deadline_ns": empty_i,
            "signal_class": np.empty(0, dtype="<U24"),
            "unevaluable_reason": np.empty(0, dtype="<U32"),
            "threatened": empty_b,
            "opposite": empty_b,
            "inactive": empty_b,
            "signal_unevaluable": empty_b,
            "inactive_binance_quiet_gt_250ms": empty_b,
            "effective_gap_usdt": empty_f,
            "signal_active_at_deadline": empty_b,
            "seq_signal_valid_at_deadline": empty_b,
        }

    deadline = exch_ts - int(order_entry_latency_ns) - int(guard_ns)
    pos = np.searchsorted(seq_ts_ns, deadline, side="right") - 1
    no_seq = pos < 0
    safe = np.maximum(pos, 0)

    has_seq = len(seq_ts_ns) > 0
    if has_seq:
        s_act = np.where(no_seq, np.int8(0), seq_active[safe])
        s_dir = np.where(no_seq, np.int8(0), seq_direction[safe])
        s_abs_gap = np.where(no_seq, 0.0, seq_abs_gap_usdt[safe])
        s_val = np.where(no_seq, np.int8(0), seq_signal_valid[safe])
        s_iso = np.where(no_seq, np.int8(0), seq_in_isolation[safe])
    else:
        s_act = np.zeros(n, dtype=np.int8)
        s_dir = np.zeros(n, dtype=np.int8)
        s_abs_gap = np.zeros(n, dtype=np.float64)
        s_val = np.zeros(n, dtype=np.int8)
        s_iso = np.zeros(n, dtype=np.int8)

    in_iso = (s_iso == 1) | _timestamps_in_intervals(deadline, isolation_intervals)
    pre_warmup = deadline < int(trade_start_ns)
    uneval = in_iso | pre_warmup | no_seq
    uneval_reason = np.where(
        in_iso, "isolation_window",
        np.where(pre_warmup, "pre_warmup", np.where(no_seq, "no_frozen_signal_yet", "")),
    )

    eff_gap = np.where((~uneval) & (s_act == 1), s_abs_gap * s_dir.astype(np.float64), 0.0)
    active = (~uneval) & (s_act == 1) & np.isfinite(eff_gap) & (eff_gap != 0.0)
    threatened = active & (((eff_gap > 0.0) & (side == -1)) | ((eff_gap < 0.0) & (side == 1)))
    opposite = active & (~threatened)
    inactive = (~uneval) & (~active)
    inactive_quiet = inactive & (s_val == 0)

    signal_class = np.where(
        uneval, "signal_unevaluable",
        np.where(threatened, "threatened", np.where(opposite, "opposite", "inactive")),
    )

    return {
        "exchange_timestamp_ns": exch_ts,
        "side": side,
        "order_request_deadline_ns": deadline,
        "signal_class": signal_class,
        "unevaluable_reason": uneval_reason,
        "threatened": threatened,
        "opposite": opposite,
        "inactive": inactive,
        "signal_unevaluable": uneval,
        "inactive_binance_quiet_gt_250ms": inactive_quiet,
        "effective_gap_usdt": eff_gap,
        "signal_active_at_deadline": active,
        "seq_signal_valid_at_deadline": (s_val == 1),
    }


def build_audited_annotated_3h_from_8h(
    ann8: dict[str, Any],
    fills: dict[str, np.ndarray],
) -> dict[str, np.ndarray]:
    """Adapt channel-aware local-clock 8-horizon annotations to the 100/500/1000ms analytics schema."""
    out: dict[str, np.ndarray] = {
        "exchange_timestamp_ns": np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64),
        "local_observed_ns": np.asarray(fills["local_observed_ns"], dtype=np.int64),
        "side": np.asarray(fills["side"], dtype=np.int64),
        "exec_price": np.asarray(fills["exec_price"], dtype=np.float64),
        "exec_qty": np.asarray(fills["exec_qty"], dtype=np.float64),
        "fill_notional_usdt": np.asarray(ann8["notional_usdt"], dtype=np.float64),
    }
    loc_h = ann8["clocks"]["local"]["horizons"]
    for h in HORIZONS:
        hd = loc_h[h]
        out[f"total_markout_{h}ms_bps"] = np.asarray(hd["tm_bps"], dtype=np.float64)
        out[f"total_fresh_{h}ms"] = np.asarray(hd["clean_fresh"], dtype=bool)
        out[f"future_quote_updated_{h}ms"] = np.asarray(hd["future_quote_updated"], dtype=bool)
    return out


def _interarrival_stats_ms(
    ts_ns: np.ndarray,
    maker_invalid_intervals: list[tuple[int, int]] | None,
) -> dict[str, Any]:
    """Compute interarrival distribution (ms), excluding gaps spanning maker invalid windows."""
    if len(ts_ns) < 2:
        return {
            "interval_count": 0,
            "excluded_cross_invalid_intervals": 0,
            "mean_ms": None,
            "p50_ms": None,
            "p90_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }
    t0 = ts_ns[:-1]
    t1 = ts_ns[1:]
    cross = _window_overlaps_intervals(t0, t1, maker_invalid_intervals)
    ok = (~cross) & (t1 >= t0)
    dt_ms = (t1[ok] - t0[ok]).astype(np.float64) / 1e6
    if not len(dt_ms):
        return {
            "interval_count": 0,
            "excluded_cross_invalid_intervals": int(cross.sum()),
            "mean_ms": None,
            "p50_ms": None,
            "p90_ms": None,
            "p95_ms": None,
            "p99_ms": None,
            "max_ms": None,
        }
    return {
        "interval_count": int(len(dt_ms)),
        "excluded_cross_invalid_intervals": int(cross.sum()),
        "mean_ms": float(np.mean(dt_ms)),
        "p50_ms": float(np.quantile(dt_ms, 0.50)),
        "p90_ms": float(np.quantile(dt_ms, 0.90)),
        "p95_ms": float(np.quantile(dt_ms, 0.95)),
        "p99_ms": float(np.quantile(dt_ms, 0.99)),
        "max_ms": float(np.max(dt_ms)),
    }


def _compute_valid_session_seconds(
    trade_start_ns: int,
    trade_stop_ns: int,
    invalid_intervals: list[tuple[int, int]] | None,
) -> float:
    total = max(0, int(trade_stop_ns) - int(trade_start_ns))
    if not invalid_intervals or total == 0:
        return total / 1e9
    clipped = []
    for s, e in invalid_intervals:
        cs = max(int(s), int(trade_start_ns))
        ce = min(int(e), int(trade_stop_ns))
        if ce > cs:
            clipped.append((cs, ce))
    if not clipped:
        return total / 1e9
    clipped.sort()
    merged = [clipped[0]]
    for s, e in clipped[1:]:
        ps, pe = merged[-1]
        if s <= pe:
            merged[-1] = (ps, max(pe, e))
        else:
            merged.append((s, e))
    inv_ns = sum(e - s for s, e in merged)
    return max(0, total - inv_ns) / 1e9


def compute_market_microstructure_metrics(
    *,
    date_utc: str,
    symbol: str,
    maker_l1_local_ns: np.ndarray,
    maker_l1_mid: np.ndarray,
    maker_l1_bid: np.ndarray | None,
    maker_l1_ask: np.ndarray | None,
    maker_l1_bid_qty: np.ndarray | None = None,
    maker_l1_ask_qty: np.ndarray | None = None,
    trade_start_ns: int,
    trade_stop_ns: int,
    maker_invalid_intervals: list[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """Uniform cross-asset target-market BBO microstructure statistics on [trade_start, trade_stop).

    Explicitly separates raw BBO message arrival rate from true quote-change rate
    (BBO price change, mid-price change, and price-or-size top-of-book change),
    and reports time-weighted relative bid-ask spread median/mean/quantiles (bps)
    plus 1-second mid-price log-return volatility (bps).
    """
    from fill_quality import asof_quotes

    ts = np.asarray(maker_l1_local_ns, dtype=np.int64)
    mid = np.asarray(maker_l1_mid, dtype=np.float64)
    has_ba = (maker_l1_bid is not None) and (maker_l1_ask is not None)
    bid = np.asarray(maker_l1_bid, dtype=np.float64) if has_ba else None
    ask = np.asarray(maker_l1_ask, dtype=np.float64) if has_ba else None
    has_qty = (maker_l1_bid_qty is not None) and (maker_l1_ask_qty is not None)
    bqty = np.asarray(maker_l1_bid_qty, dtype=np.float64) if has_qty else None
    aqty = np.asarray(maker_l1_ask_qty, dtype=np.float64) if has_qty else None

    if len(ts) > 1 and np.any(ts[1:] < ts[:-1]):
        order = np.argsort(ts, kind="mergesort")
        ts = ts[order]
        mid = mid[order]
        if bid is not None and ask is not None:
            bid = bid[order]
            ask = ask[order]
        if bqty is not None and aqty is not None:
            bqty = bqty[order]
            aqty = aqty[order]

    inv_list = list(maker_invalid_intervals or [])
    valid_session_s = _compute_valid_session_seconds(int(trade_start_ns), int(trade_stop_ns), inv_list)

    in_win = (ts >= int(trade_start_ns)) & (ts < int(trade_stop_ns))
    in_inv = _timestamps_in_intervals(ts, inv_list)
    valid_px = np.isfinite(mid) & (mid > 0.0)
    if bid is not None and ask is not None:
        valid_px = valid_px & np.isfinite(bid) & np.isfinite(ask) & (bid > 0.0) & (ask > bid)
    sel = in_win & (~in_inv) & valid_px

    ts_v = ts[sel]
    mid_v = mid[sel]
    bid_v = bid[sel] if bid is not None else None
    ask_v = ask[sel] if ask is not None else None
    bqty_v = bqty[sel] if bqty is not None else None
    aqty_v = aqty[sel] if aqty is not None else None

    n_msg = int(len(ts_v))
    msg_rate_hz = (n_msg / valid_session_s) if valid_session_s > 0 else None
    msg_ia = _interarrival_stats_ms(ts_v, inv_list)

    # Spread stats (time-weighted and message-level)
    spread_block: dict[str, Any] = {
        "has_bid_ask": has_ba,
        "tw_valid_seconds": 0.0,
        "tw_median_bps": None,
        "tw_mean_bps": None,
        "tw_p10_bps": None,
        "tw_p90_bps": None,
        "msg_median_bps": None,
        "msg_mean_bps": None,
    }
    if has_ba and bid_v is not None and ask_v is not None and n_msg > 0:
        rel_sp = 10_000.0 * (ask_v - bid_v) / mid_v
        spread_block["msg_median_bps"] = float(np.median(rel_sp))
        spread_block["msg_mean_bps"] = float(np.mean(rel_sp))
        # Time-weighted duration until next valid BBO message (or trade_stop_ns for last),
        # setting weight=0 for intervals crossing a maker_invalid_interval
        t_next = np.empty(n_msg, dtype=np.int64)
        if n_msg > 1:
            t_next[:-1] = ts_v[1:]
        t_next[-1] = int(trade_stop_ns)
        cross_inv = _window_overlaps_intervals(ts_v, t_next, inv_list)
        dt_s = np.where((~cross_inv) & (t_next > ts_v), (t_next - ts_v).astype(np.float64) / 1e9, 0.0)
        ok_w = dt_s > 0.0
        if ok_w.any():
            w_sum = float(np.sum(dt_s[ok_w]))
            qs = _weighted_quantiles(rel_sp[ok_w], dt_s[ok_w], (0.10, 0.50, 0.90))
            spread_block["tw_valid_seconds"] = round(w_sum, 3)
            spread_block["tw_median_bps"] = qs["p50"]
            spread_block["tw_mean_bps"] = float(np.dot(rel_sp[ok_w], dt_s[ok_w]) / w_sum)
            spread_block["tw_p10_bps"] = qs["p10"]
            spread_block["tw_p90_bps"] = qs["p90"]

    # True quote-change frequencies & interarrival intervals
    def _change_stats(changed_mask: np.ndarray) -> dict[str, Any]:
        ts_c = ts_v[changed_mask]
        cnt = int(len(ts_c))
        return {
            "count": cnt,
            "rate_hz": (cnt / valid_session_s) if valid_session_s > 0 else None,
            "fraction_of_bbo_messages": (cnt / n_msg) if n_msg > 0 else None,
            "interarrival": _interarrival_stats_ms(ts_c, inv_list),
        }

    if n_msg >= 2:
        mid_chg = np.empty(n_msg, dtype=bool)
        mid_chg[0] = False
        mid_chg[1:] = mid_v[1:] != mid_v[:-1]
        if bid_v is not None and ask_v is not None:
            px_chg = np.empty(n_msg, dtype=bool)
            px_chg[0] = False
            px_chg[1:] = (bid_v[1:] != bid_v[:-1]) | (ask_v[1:] != ask_v[:-1])
        else:
            px_chg = mid_chg
        if bid_v is not None and ask_v is not None and bqty_v is not None and aqty_v is not None:
            any_chg = np.empty(n_msg, dtype=bool)
            any_chg[0] = False
            any_chg[1:] = (
                (bid_v[1:] != bid_v[:-1])
                | (ask_v[1:] != ask_v[:-1])
                | (bqty_v[1:] != bqty_v[:-1])
                | (aqty_v[1:] != aqty_v[:-1])
            )
        else:
            any_chg = px_chg
    else:
        mid_chg = np.zeros(n_msg, dtype=bool)
        px_chg = np.zeros(n_msg, dtype=bool)
        any_chg = np.zeros(n_msg, dtype=bool)

    # 1-second log-return volatility on [trade_start_ns, trade_stop_ns) excluding maker_invalid
    vol_1s_bps = None
    vol_1s_valid_returns = 0
    vol_1s_total_steps = 0
    if len(ts) > 0:
        keep_last = np.r_[ts[:-1] != ts[1:], True] if len(ts) > 1 else np.array([True])
        ts_d = ts[keep_last]
        mid_d = mid[keep_last]
        grid_1s = np.arange(int(trade_start_ns), int(trade_stop_ns), NS, dtype=np.int64)
        vol_1s_total_steps = max(0, len(grid_1s) - 1)
        if len(grid_1s) >= 2:
            m1, age1, v1 = asof_quotes(ts_d, mid_d, grid_1s, True, int(trade_stop_ns) + 1)
            in_inv_1s = _timestamps_in_intervals(grid_1s, inv_list)
            ok_pt = v1 & (~in_inv_1s) & np.isfinite(m1) & (m1 > 0.0) & (age1 >= 0) & (age1 <= 10 * NS)
            cross_1s = _window_overlaps_intervals(grid_1s[:-1], grid_1s[1:], inv_list)
            ok_ret = ok_pt[:-1] & ok_pt[1:] & (~cross_1s)
            vol_1s_valid_returns = int(ok_ret.sum())
            if vol_1s_valid_returns >= 2:
                lr = np.log(m1[1:][ok_ret] / m1[:-1][ok_ret])
                vol_1s_bps = float(np.std(lr, ddof=1) * 10_000.0)

    return {
        "schema": "bybit_market_microstructure_v1",
        "date_utc": date_utc,
        "symbol": symbol,
        "window": {
            "trade_start_ns": int(trade_start_ns),
            "trade_stop_ns": int(trade_stop_ns),
            "valid_session_seconds": round(valid_session_s, 3),
            "maker_invalid_intervals_count": len(inv_list),
        },
        "relative_spread": spread_block,
        "bbo_message_arrivals": {
            "count": n_msg,
            "rate_hz": msg_rate_hz,
            "interarrival": msg_ia,
        },
        "bbo_price_changes": _change_stats(px_chg),
        "mid_price_changes": _change_stats(mid_chg),
        "bbo_price_or_size_changes": _change_stats(any_chg),
        "volatility_1s": {
            "log_return_std_bps": vol_1s_bps,
            "valid_returns": vol_1s_valid_returns,
            "total_1s_steps": vol_1s_total_steps,
            "coverage_fraction": (
                float(vol_1s_valid_returns / vol_1s_total_steps) if vol_1s_total_steps > 0 else None
            ),
        },
    }

