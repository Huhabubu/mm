#!/usr/bin/env python3
"""BTC Main-Experiment Supplement:
  - Section 2: Mechanism Evaluation Special Audit
      2.1 Shadow counterfactual quote vs real `core_glft_rules.quoted_ticks` (unified),
          price-match check, causal at-deadline read-order, & re-verification of 85.34%
          theoretical pre-fill cancellable ratio.
      2.2 Channel-aware abnormal interval handling in Markout evaluation (maker anomaly
          excluded vs Binance-only signal gap retained; before/after diff reported).
      2.3 Cross-day seed warmup boundary audit (`2026-11-25` -8ms `first_fit_ns` vs actual
          first trading decision/submit/fill timestamps relative to strict UTC +600s).
  - Section 3 (Experiment A): 8-Horizon Short-Horizon Markout Robustness
      Pre-locked horizons: (1, 5, 10, 20, 50, 100, 500, 1000) ms.
      Dual reference clocks: local fill observation (primary) + exchange fill time (auxiliary).
      Quote-update coverage, entry/future quote age distributions & fine age buckets,
      8-horizon toxicity precision/recall, signal stratification, shared/unique fill analysis.
  - Section 4 (Experiment B): Random-Time Defense Control (`random_time_pause`)
      Hour-stratified circular shift of merged true bilateral pause intervals on the
      tradable timeline (excluding warmup & common isolation), 10 pre-locked seeds (0..9),
      full matching audit, no-op timer consistency test, `both_side_pause` reproduction,
      bilateral no-order time tracking, and fixed-baseline `glft` risk-timing comparison.

Red-line compliance:
  - NEVER touches the 3 converter scripts (`converter_sha256` preserved verbatim).
  - NEVER modifies `core_glft_engine.py`, `docs/`, `README.md`, `AGENTS.md`, `audit/`, `collector/`.
"""
from __future__ import annotations

from collections import Counter, defaultdict, deque
import hashlib
import math
from typing import Any

import numpy as np
from numba import njit

from hftbacktest import BUY, BUY_EVENT, FILLED, GTX, LIMIT, SELL
from bybit_empirical_analytics import (
    FRESH_BINANCE_NS,
    FRESH_MAKER_BBO_NS,
    SIGNAL_STRATA,
    _confusion_metrics,
    _safe_ratio,
    _timestamps_in_intervals,
    _window_overlaps_intervals,
    classify_isolation_record,
    pair_fill_ids_both,
)
from core_glft_engine import gate_origin_filter
from core_glft_rules import (
    book_update_unlocks,
    cap_quotes_to_visible_depth,
    inventory_sample_is_live,
    last_visible_ask_tick,
    last_visible_bid_tick,
    note_order_operation,
    quoted_ticks,
    same_microsecond_target_feed,
)
from fill_quality import asof_quotes, stats as fq_stats
from glft_calibration import (
    STEP_NS,
    TRAIN,
    UPDATE_EVERY_STEPS,
    fit_physical_1tick_poisson,
    fit_recent_arrivals,
    glft_coefficients,
)

NS = 1_000_000_000
HOUR_NS = 3600 * NS
HORIZONS_8 = (1, 5, 10, 20, 50, 100, 500, 1000)
RANDOM_SEEDS = (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
FINE_AGE_BUCKETS = (
    ("lt_10ms", 0.0, 10.0),
    ("10_to_50ms", 10.0, 50.0),
    ("50_to_100ms", 50.0, 100.0),
    ("100_to_250ms", 100.0, 250.0),
    ("250_to_500ms", 250.0, 500.0),
)


# ==============================================================================
# Section 2.1 + 2.3: Audited Baseline Shadow Replay & Warmup Boundary Tracker
# ==============================================================================
@njit
def run_audited_baseline_shadow_numba(
    engine,
    binance_visible_ns,
    binance_mid,
    trade_steps,
    basis_grid_ns,
    basis_values,
    basis_sigmas,
    gamma_code,
    tick_size,
    contract_value,
    order_qty,
    position_cap,
    recorder,
    stop_at_ns,
    probe_ns,
    seq_ts_ns,
    seq_active,
    seq_direction,
    seq_abs_gap_usdt,
    seq_abs_shift_ticks,
    seq_signal_valid,
    seq_in_isolation,
    strict_warmup_ns,
    min_requote_ns,
    fit_mode,
    wait_book_after_fill,
    post_only_clamp_mode,
    cap_depth_at_visible_levels,
    forced_start_ns,
    gate_book_local_ns,
    gate_book_exchange_ns,
    diagnostics,
    quote_tick_mult,
    cross_timestamp_tie_mode,
    isolation_intervals_ns,
    isolation_stats,
    sigma_threshold=1.645,
    train_steps=TRAIN,
):
    """Exact mirror of baseline `glft` (`beta=0, quote_mode=0`) with dual read-only probes.

    At every `probe_ns[k]` (`deadline = exch_ts - 1ms - 1us`), records:
      1. `legacy_probe_rows[k, 25]`: exact `core_glft_engine.py:425-471` snapshot
         (pre-decision stale state + `round(base_bid + so)` shadow quote).
      2. `audited_probe_rows[k, 28]`: causally evaluated AT `deadline` using:
           - Frozen public signal state as-of `deadline` (incorporating exact 250ms expiry,
             5s basis switch, and isolation intervals),
           - Current book `(bid, ask, mid)`, current inventory `pos`, current GLFT `(half, skew)`,
           - DIRECT call to `core_glft_rules.quoted_ticks(..., quote_mode=1, clamp_mode=post_only_clamp_mode)`
             for `both_1p0` AND `quote_mode=2` for `defensive_1p0`!
           - Also evaluates legacy `round(base_bid + so)` at the SAME `(mid, pos, half, skew, shift)`
             to isolate quote-formula mismatch from stale-probe-read-order mismatch!
    Also tracks exact warmup boundary metrics (`strict_warmup_ns`)
    and bilateral no-order time (`zero_orders_both_ns`, `no_cancellable_both_ns`).
    """
    if engine.elapse(0) != 0:
        raise ValueError("Cannot initialize HBT engine for audited baseline shadow")
    t0 = engine.current_timestamp
    t_stop = t0 + (train_steps + trade_steps) * STEP_NS
    if stop_at_ns > 0:
        t_stop = min(t_stop, stop_at_ns)

    next_sample = t0 + STEP_NS
    sample_count = 0
    idx = 0
    while idx < len(binance_visible_ns) and binance_visible_ns[idx] < t0:
        idx += 1

    n_seq = len(seq_ts_ns)
    seq_ptr = -1

    iso_arr = isolation_intervals_ns
    n_iso = len(iso_arr)
    book_locals = gate_book_local_ns
    book_exchanges = gate_book_exchange_ns
    book_idx = 0
    if wait_book_after_fill:
        while book_idx < len(book_locals) and book_locals[book_idx] <= t0:
            book_idx += 1

    arrivals = np.full(train_steps, np.nan, np.float64)
    bid_arrivals = np.full(train_steps, np.nan, np.float64)
    ask_arrivals = np.full(train_steps, np.nan, np.float64)
    changes = np.full(train_steps, np.nan, np.float64)
    updates = np.full((1 + trade_steps // UPDATE_EVERY_STEPS + 2, 9), np.nan)
    n_updates = 0
    prev_mid = np.nan
    a = k = sigma = half = skew = np.nan
    attempts = rejects = successes = initial_ok = 0
    bid_action = ask_action = t0 - min_requote_ns
    first_fit_ns = -1
    awaiting_market_sync = False
    last_fill_exchange_ns = -1
    last_fill_observed_ns = -1
    last_observed_position = engine.position(0)

    op_times = np.empty(100_000, np.int64)
    op_head = op_tail = max_ops = 0
    resting_bid_ns = resting_ask_ns = 0
    zero_orders_both_ns = no_cancellable_both_ns = 0
    tradable_tracked_ns = 0
    last_resting_check_ns = t0
    prior_bid_resting = prior_ask_resting = False
    prior_any_order = False
    prior_tradable = False

    submits = cancels = buy_fills = sell_fills = decisions = 0
    okx_feed_events = order_reply_events = binance_events = 0
    observed_binance = 0.0
    count_binance_reads = 0
    latest_binance = np.nan
    latest_binance_ns = -1
    base_b = np.nan
    base_m = np.nan
    has_base = False
    active_origin = False
    last_shadow_effective = 0.0
    last_shadow_gap = np.nan
    last_shadow_sigma = np.nan
    last_shadow_decision = -1
    last_shadow_activation = -1
    last_shadow_bid_target = np.nan
    last_shadow_ask_target = np.nan
    last_shadow_gate_mid = np.nan
    last_shadow_above = 0
    last_shadow_dominant = 0
    price_updates = trigger_checks = above_trigger = direction_ok = 0
    activated = active_decisions = tie_excluded = 0
    observed_microsecond_collision = 0
    last_target_feed_ns = -1
    initial_trade_count = engine.state_values(0).num_trades
    max_position = 0.0
    min_equity = np.inf
    max_equity = -np.inf
    first_equity = np.nan
    max_drawdown = 0.0
    peak_equity = 0.0
    pos_abs_seconds = pos_sq_seconds = at_cap_seconds = 0.0

    fill_limit = min(max(2 * (trade_steps * STEP_NS // max(1_000_000, min_requote_ns)) + 10, 100), 250_000)
    fill_ts_ns = np.empty(fill_limit, np.int64)
    fill_sides = np.empty(fill_limit, np.int64)
    fill_observed_ns = np.empty(fill_limit, np.int64)
    fill_exec_price = np.empty(fill_limit, np.float64)
    fill_exec_qty = np.empty(fill_limit, np.float64)
    n_fills = 0

    n_probes = len(probe_ns)
    legacy_probe_rows = np.full((n_probes, 25), np.nan)
    audited_probe_rows = np.full((n_probes, 28), np.nan)
    probe_idx = 0

    iso_idx = 0
    prev_in_isolation = False
    iso_live_entered = False
    iso_intervals_entered = 0
    iso_decisions = 0
    iso_cancels_issued = 0
    iso_submits_blocked = 0
    iso_resting_orders_at_entry = 0
    iso_fills_during = 0

    # Section 2.3 warmup boundary tracking
    first_decision_ns = np.int64(-1)
    first_submit_ns = np.int64(-1)
    first_fill_obs_ns = np.int64(-1)
    first_fill_exch_ns = np.int64(-1)
    pre_strict_decisions = np.int64(0)
    pre_strict_submits = np.int64(0)
    pre_strict_cancels = np.int64(0)
    pre_strict_fills = np.int64(0)

    now = t0
    while now < t_stop:
        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        next_binance = t_stop
        if idx < len(binance_visible_ns):
            next_binance = binance_visible_ns[idx]
        due = min(t_stop, next_sample, next_binance)
        if probe_idx < n_probes and probe_ns[probe_idx] >= now:
            due = min(due, probe_ns[probe_idx])
        if wait_book_after_fill and awaiting_market_sync and book_idx < len(book_locals):
            due = min(due, max(now, book_locals[book_idx]))
        if iso_idx < n_iso:
            if now < iso_arr[iso_idx, 0]:
                due = min(due, iso_arr[iso_idx, 0])
            elif now < iso_arr[iso_idx, 1]:
                due = min(due, iso_arr[iso_idx, 1])

        feed_status = 0
        if due > now:
            feed_status = engine.wait_next_feed(True, due - now)
            if feed_status == 1:
                break
            now = engine.current_timestamp
            if now > due:
                raise ValueError("HBT overshot event deadline in audited baseline shadow")
            if feed_status == 2:
                okx_feed_events += 1
                last_target_feed_ns = now
            elif feed_status == 3:
                order_reply_events += 1
            elif feed_status != 0:
                raise ValueError("Unexpected HBT event status")

        if now > last_resting_check_ns:
            elapsed = now - last_resting_check_ns
            if prior_bid_resting:
                resting_bid_ns += elapsed
            if prior_ask_resting:
                resting_ask_ns += elapsed
            if prior_tradable:
                tradable_tracked_ns += elapsed
                if (not prior_bid_resting) and (not prior_ask_resting):
                    no_cancellable_both_ns += elapsed
                if not prior_any_order:
                    zero_orders_both_ns += elapsed
            last_resting_check_ns = now
            current_bid_resting = current_ask_resting = False
            current_any_order = False
            view = engine.orders(0).values()
            while view.has_next():
                current_order = view.get()
                if current_order.status != FILLED:
                    current_any_order = True
                if current_order.cancellable:
                    if current_order.side == BUY:
                        current_bid_resting = True
                    elif current_order.side == SELL:
                        current_ask_resting = True
            prior_bid_resting = current_bid_resting
            prior_ask_resting = current_ask_resting
            prior_any_order = current_any_order
            prior_tradable = (
                sample_count > train_steps
                and (forced_start_ns == 0 or now >= forced_start_ns)
                and (not prev_in_isolation)
            )

        if wait_book_after_fill:
            while book_idx < len(book_locals) and book_locals[book_idx] <= now:
                if awaiting_market_sync and book_update_unlocks(
                    last_fill_exchange_ns, last_fill_observed_ns,
                    book_exchanges[book_idx], book_locals[book_idx],
                ):
                    awaiting_market_sync = False
                book_idx += 1

        signal_event = False
        prior_binance = latest_binance
        while idx < len(binance_visible_ns) and binance_visible_ns[idx] <= now:
            latest_binance = binance_mid[idx]
            latest_binance_ns = binance_visible_ns[idx]
            observed_binance += binance_mid[idx]
            count_binance_reads += 1
            binance_events += 1
            idx += 1
            signal_event = True
        binance_price_change = (
            signal_event and np.isfinite(prior_binance) and latest_binance != prior_binance
        )
        if binance_price_change:
            price_updates += 1
            if same_microsecond_target_feed(last_target_feed_ns, latest_binance_ns):
                observed_microsecond_collision += 1

        while seq_ptr + 1 < n_seq and seq_ts_ns[seq_ptr + 1] <= now:
            seq_ptr += 1

        sample_event = False
        if now >= next_sample:
            if now != next_sample:
                raise ValueError("Sample clock skipped 100ms boundary")
            slot = sample_count % train_steps
            furthest = -np.inf
            bid_furthest = ask_furthest = -np.inf
            if np.isfinite(prev_mid):
                for tr in engine.last_trades(0):
                    price_tick = tr.px / (tick_size * quote_tick_mult)
                    if tr.ev & BUY_EVENT == BUY_EVENT:
                        furthest = max(furthest, price_tick - prev_mid)
                        ask_furthest = max(ask_furthest, price_tick - prev_mid)
                    else:
                        furthest = max(furthest, prev_mid - price_tick)
                        bid_furthest = max(bid_furthest, prev_mid - price_tick)
            engine.clear_last_trades(0)
            arrivals[slot] = furthest
            bid_arrivals[slot] = bid_furthest
            ask_arrivals[slot] = ask_furthest
            book = engine.depth(0)
            best_bid, best_ask = book.best_bid_tick, book.best_ask_tick
            if best_bid > 0 and best_ask > best_bid and best_ask < 1_000_000_000:
                mid_tick = (best_bid + best_ask) / (2.0 * quote_tick_mult)
                changes[slot] = mid_tick - prev_mid if np.isfinite(prev_mid) else np.nan
                prev_mid = mid_tick
            else:
                changes[slot] = np.nan
                prev_mid = np.nan

            sample_count += 1
            sample_event = True
            next_sample += STEP_NS
            recalibrate = (
                sample_count == train_steps
                or (sample_count > train_steps and (sample_count - train_steps) % UPDATE_EVERY_STEPS == 0)
            )
            if recalibrate:
                attempts += 1
                if fit_mode == "legacy_half_tick":
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = (
                        fit_recent_arrivals(arrivals, changes)
                    )
                else:
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = (
                        fit_physical_1tick_poisson(bid_arrivals, ask_arrivals, changes)
                    )
                if valid:
                    new_half, new_skew = glft_coefficients(new_a, new_k, new_sigma, gamma_code, order_qty)
                    if np.isfinite(new_half) and np.isfinite(new_skew) and new_half > 0 and new_skew > 0:
                        a, k, sigma, half, skew = new_a, new_k, new_sigma, new_half, new_skew
                        successes += 1
                        if sample_count == train_steps or fit_mode == "physical_1tick_poisson":
                            initial_ok = 1
                        if first_fit_ns < 0:
                            first_fit_ns = now
                        updates[n_updates, 0] = (sample_count - train_steps) * STEP_NS / 1e9
                        updates[n_updates, 1] = a
                        updates[n_updates, 2] = k
                        updates[n_updates, 3] = sigma
                        updates[n_updates, 4] = half
                        updates[n_updates, 5] = skew
                        updates[n_updates, 6] = fit_levels
                        updates[n_updates, 7] = crossed
                        updates[n_updates, 8] = extreme
                        n_updates += 1
                    else:
                        rejects += 1
                else:
                    rejects += 1

            if inventory_sample_is_live(sample_count, train_steps, now, forced_start_ns):
                book = engine.depth(0)
                if book.best_bid_tick > 0 and book.best_ask_tick > book.best_bid_tick:
                    mid_price = (book.best_bid_tick + book.best_ask_tick) * tick_size / 2
                    pos = engine.position(0)
                    st = engine.state_values(0)
                    equity = st.balance + contract_value * pos * mid_price - st.fee
                    if not np.isfinite(first_equity):
                        first_equity = equity
                    min_equity = min(min_equity, equity)
                    max_equity = max(max_equity, equity)
                    max_position = max(max_position, abs(pos))
                    pos_abs_seconds += abs(pos) * STEP_NS / 1e9
                    pos_sq_seconds += pos * pos * STEP_NS / 1e9
                    if abs(pos) >= position_cap - 1e-9:
                        at_cap_seconds += STEP_NS / 1e9
                    if recorder is not None:
                        recorder.record(engine)
                    peak_equity = max(peak_equity, equity)
                    max_drawdown = max(max_drawdown, peak_equity - equity)

        # ---- Dual Read-Only Probes at `probe_ns` (never alters baseline orders!) ----
        while probe_idx < n_probes and probe_ns[probe_idx] <= now:
            best_buy = -1.0
            best_sell = 1e12
            count_buy = count_sell = 0
            cancellable_buy = cancellable_sell = 0
            values = engine.orders(0).values()
            while values.has_next():
                oo = values.get()
                if oo.status == FILLED:
                    continue
                if oo.side == BUY:
                    count_buy += 1
                    if oo.cancellable:
                        cancellable_buy += 1
                        best_buy = max(best_buy, float(oo.price_tick))
                elif oo.side == SELL:
                    count_sell += 1
                    if oo.cancellable:
                        cancellable_sell += 1
                        best_sell = min(best_sell, float(oo.price_tick))
            b_tick_snap = best_buy if best_buy >= 0 else np.nan
            s_tick_snap = best_sell if best_sell < 1e11 else np.nan
            pos_snap = engine.position(0)
            p_book = engine.depth(0)
            p_bid = p_book.best_bid_tick
            p_ask = p_book.best_ask_tick

            # 1) Legacy probe row (exact mirror of core_glft_engine.py:425-471)
            legacy_probe_rows[probe_idx, 0] = b_tick_snap
            legacy_probe_rows[probe_idx, 1] = s_tick_snap
            legacy_probe_rows[probe_idx, 2] = float(count_buy)
            legacy_probe_rows[probe_idx, 3] = float(count_sell)
            legacy_probe_rows[probe_idx, 4] = float(cancellable_buy)
            legacy_probe_rows[probe_idx, 5] = float(cancellable_sell)
            legacy_probe_rows[probe_idx, 6] = pos_snap
            legacy_probe_rows[probe_idx, 7] = last_shadow_effective
            legacy_probe_rows[probe_idx, 8] = last_shadow_gap
            legacy_probe_rows[probe_idx, 9] = last_shadow_sigma
            legacy_probe_rows[probe_idx, 10] = 1.0 if active_origin else 0.0
            legacy_probe_rows[probe_idx, 11] = float(last_shadow_decision)
            legacy_probe_rows[probe_idx, 12] = float(last_shadow_activation)
            legacy_probe_rows[probe_idx, 13] = float(latest_binance_ns)
            legacy_probe_rows[probe_idx, 14] = base_b
            legacy_probe_rows[probe_idx, 15] = base_m
            legacy_probe_rows[probe_idx, 16] = last_shadow_bid_target
            legacy_probe_rows[probe_idx, 17] = last_shadow_ask_target
            legacy_probe_rows[probe_idx, 18] = float(bid_action)
            legacy_probe_rows[probe_idx, 19] = float(ask_action)
            legacy_probe_rows[probe_idx, 20] = float(p_bid)
            legacy_probe_rows[probe_idx, 21] = float(p_ask)
            legacy_probe_rows[probe_idx, 22] = float(last_shadow_above)
            legacy_probe_rows[probe_idx, 23] = float(last_shadow_dominant)
            legacy_probe_rows[probe_idx, 24] = float(last_shadow_gate_mid)

            # 2) Audited probe row: causal frozen-sequence signal AT `now` + REAL unified `quoted_ticks`
            f_act = np.int8(0)
            f_dir = np.int8(0)
            f_gap = 0.0
            f_shift = 0.0
            f_val = np.int8(0)
            f_iso = np.int8(0)
            if seq_ptr >= 0:
                f_act = seq_active[seq_ptr]
                f_dir = seq_direction[seq_ptr]
                f_gap = seq_abs_gap_usdt[seq_ptr] * float(f_dir) if f_act == 1 else 0.0
                f_shift = seq_abs_shift_ticks[seq_ptr] * float(f_dir) if f_act == 1 else 0.0
                f_val = seq_signal_valid[seq_ptr]
                f_iso = seq_in_isolation[seq_ptr]

            uni_both_bid = np.nan
            uni_both_ask = np.nan
            uni_def_bid = np.nan
            uni_def_ask = np.nan
            leg_at_dl_bid = np.nan
            leg_at_dl_ask = np.nan
            base_b_dl = np.nan
            base_a_dl = np.nan
            res_dl = np.nan
            if np.isfinite(half) and np.isfinite(skew) and p_bid > 0 and p_ask > p_bid and p_ask < 1_000_000_000:
                p_mid = (p_bid + p_ask) / (2.0 * quote_tick_mult)
                res_dl = p_mid - skew * pos_snap
                bb1, ba1, wb1, wa1 = quoted_ticks(
                    p_mid, pos_snap, skew, half, p_bid, p_ask, 1.0, f_shift, 1, post_only_clamp_mode
                )
                _, _, wb2, wa2 = quoted_ticks(
                    p_mid, pos_snap, skew, half, p_bid, p_ask, 1.0, f_shift, 2, post_only_clamp_mode
                )
                base_b_dl = float(bb1)
                base_a_dl = float(ba1)
                uni_both_bid = float(wb1)
                uni_both_ask = float(wa1)
                uni_def_bid = float(wb2)
                uni_def_ask = float(wa2)
                # Legacy formula evaluated AT the same deadline state (to separate formula vs read-order)
                if f_shift != 0.0:
                    leg_at_dl_bid = float(min(round(bb1 + f_shift * quote_tick_mult), p_ask - 1))
                    leg_at_dl_ask = float(max(round(ba1 + f_shift * quote_tick_mult), p_bid + 1))
                else:
                    leg_at_dl_bid = float(bb1)
                    leg_at_dl_ask = float(ba1)

            audited_probe_rows[probe_idx, 0] = b_tick_snap
            audited_probe_rows[probe_idx, 1] = s_tick_snap
            audited_probe_rows[probe_idx, 2] = float(count_buy)
            audited_probe_rows[probe_idx, 3] = float(count_sell)
            audited_probe_rows[probe_idx, 4] = float(cancellable_buy)
            audited_probe_rows[probe_idx, 5] = float(cancellable_sell)
            audited_probe_rows[probe_idx, 6] = pos_snap
            audited_probe_rows[probe_idx, 7] = f_gap
            audited_probe_rows[probe_idx, 8] = f_shift
            audited_probe_rows[probe_idx, 9] = float(f_act)
            audited_probe_rows[probe_idx, 10] = float(f_dir)
            audited_probe_rows[probe_idx, 11] = float(f_val)
            audited_probe_rows[probe_idx, 12] = float(f_iso)
            audited_probe_rows[probe_idx, 13] = uni_both_bid
            audited_probe_rows[probe_idx, 14] = uni_both_ask
            audited_probe_rows[probe_idx, 15] = uni_def_bid
            audited_probe_rows[probe_idx, 16] = uni_def_ask
            audited_probe_rows[probe_idx, 17] = leg_at_dl_bid
            audited_probe_rows[probe_idx, 18] = leg_at_dl_ask
            audited_probe_rows[probe_idx, 19] = base_b_dl
            audited_probe_rows[probe_idx, 20] = base_a_dl
            audited_probe_rows[probe_idx, 21] = res_dl
            audited_probe_rows[probe_idx, 22] = half
            audited_probe_rows[probe_idx, 23] = skew
            audited_probe_rows[probe_idx, 24] = float(bid_action)
            audited_probe_rows[probe_idx, 25] = float(ask_action)
            audited_probe_rows[probe_idx, 26] = float(p_bid)
            audited_probe_rows[probe_idx, 27] = float(p_ask)
            probe_idx += 1

        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        in_isolation = iso_idx < n_iso and iso_arr[iso_idx, 0] <= now < iso_arr[iso_idx, 1]
        iso_edge_event = in_isolation != prev_in_isolation
        prev_in_isolation = in_isolation
        if not in_isolation:
            iso_live_entered = False

        if sample_count > train_steps and (
            feed_status == 2 or feed_status == 3 or signal_event or sample_event or iso_edge_event
        ):
            max_position = max(max_position, abs(engine.position(0)))
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.status == FILLED:
                    if n_fills >= fill_limit:
                        raise ValueError("Exceeded fill trace allocation")
                    fill_ts_ns[n_fills] = order.exch_timestamp
                    fill_sides[n_fills] = order.side
                    fill_observed_ns[n_fills] = now
                    fill_exec_price[n_fills] = order.exec_price
                    fill_exec_qty[n_fills] = order.exec_qty
                    n_fills += 1
                    if first_fill_obs_ns < 0:
                        first_fill_obs_ns = now
                        first_fill_exch_ns = order.exch_timestamp
                    if now < strict_warmup_ns or order.exch_timestamp < strict_warmup_ns:
                        pre_strict_fills += 1
                    if order.side == BUY:
                        buy_fills += 1
                    else:
                        sell_fills += 1
                    if n_iso > 0:
                        for jj in range(n_iso):
                            if (
                                (iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                                or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])
                            ):
                                iso_fills_during += 1
                                break

            if wait_book_after_fill and feed_status == 3:
                latest_position = engine.position(0)
                if latest_position != last_observed_position:
                    awaiting_market_sync = True
                    last_fill_observed_ns = now
                    latest_exchange = -1
                    for kk in range(n_fills - 1, -1, -1):
                        if fill_observed_ns[kk] != now:
                            break
                        latest_exchange = max(latest_exchange, fill_ts_ns[kk])
                    last_fill_exchange_ns = latest_exchange
                last_observed_position = latest_position
            engine.clear_inactive_orders(0)
            if now >= t_stop or not np.isfinite(half):
                continue
            if forced_start_ns > 0 and now < forced_start_ns:
                continue

            if first_decision_ns < 0:
                first_decision_ns = now
            if now < strict_warmup_ns:
                pre_strict_decisions += 1

            if in_isolation:
                active_origin = False
                iso_decisions += 1
                first_live_entry = not iso_live_entered
                if first_live_entry:
                    iso_live_entered = True
                    iso_intervals_entered += 1
                orders_iso = engine.orders(0)
                it_iso = orders_iso.values()
                while it_iso.has_next():
                    order = it_iso.get()
                    if first_live_entry and order.status != FILLED:
                        iso_resting_orders_at_entry += 1
                    if order.side == BUY and order.cancellable and now - bid_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        bid_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                        if now < strict_warmup_ns:
                            pre_strict_cancels += 1
                    elif order.side == SELL and order.cancellable and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        ask_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                        if now < strict_warmup_ns:
                            pre_strict_cancels += 1
                iso_submits_blocked += 1
                decisions += 1
                continue

            book = engine.depth(0)
            bid, ask = book.best_bid_tick, book.best_ask_tick
            if bid <= 0 or ask <= bid or ask > 1_000_000_000:
                continue
            mid = (bid + ask) / (2.0 * quote_tick_mult)
            pos = engine.position(0)

            binance_is_fresh = (
                fit_mode == "legacy_half_tick"
                or (latest_binance_ns >= 0 and 0 <= now - latest_binance_ns <= 250_000_000)
            )
            if not binance_is_fresh:
                active_origin = False
            if np.isfinite(latest_binance) and binance_is_fresh:
                gi = np.searchsorted(basis_grid_ns, now, side="left") - 1
                if gi >= 0 and np.isfinite(basis_values[gi]) and np.isfinite(basis_sigmas[gi]) and basis_sigmas[gi] > 0.0:
                    observed_gap = latest_binance - mid * tick_size * quote_tick_mult - basis_values[gi]
                    historical_sigma = basis_sigmas[gi]
                    trigger_checks += 1
                    (effective_gap, base_b, base_m, has_base, active_origin,
                     one_above, one_dominant, one_activated, one_tie) = gate_origin_filter(
                        observed_gap, historical_sigma, latest_binance,
                        mid * tick_size * quote_tick_mult, base_b, base_m, has_base,
                        active_origin, binance_price_change,
                        (same_microsecond_target_feed(last_target_feed_ns, latest_binance_ns)
                         if cross_timestamp_tie_mode == "microsecond" else feed_status == 2),
                        sigma_threshold,
                    )
                    above_trigger += one_above
                    direction_ok += one_dominant
                    activated += one_activated
                    tie_excluded += one_tie
                    last_shadow_gap = observed_gap
                    last_shadow_sigma = historical_sigma
                    last_shadow_decision = now
                    last_shadow_effective = effective_gap
                    last_shadow_gate_mid = mid * tick_size * quote_tick_mult
                    last_shadow_above = one_above
                    last_shadow_dominant = one_dominant
                    if one_activated:
                        last_shadow_activation = now
                    if effective_gap != 0.0:
                        active_decisions += 1
                else:
                    active_origin = False
                    last_shadow_effective = 0.0
                    last_shadow_above = 0
                    last_shadow_dominant = 0

            base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                mid, pos, skew, half, bid, ask, 0.0, 0.0, 0, post_only_clamp_mode
            )
            # Legacy shadow target (preserved verbatim for before/after comparison)
            last_shadow_bid_target = base_bid
            last_shadow_ask_target = base_ask
            if last_shadow_effective != 0.0:
                so = last_shadow_effective / (tick_size * quote_tick_mult)
                last_shadow_bid_target = min(round(base_bid + so * quote_tick_mult), ask - 1)
                last_shadow_ask_target = max(round(base_ask + so * quote_tick_mult), bid + 1)

            has_bid = has_ask = False
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.side == BUY:
                    has_bid = True
                    if order.cancellable and order.price_tick != want_bid and now - bid_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        bid_action = now
                        cancels += 1
                        if now < strict_warmup_ns:
                            pre_strict_cancels += 1
                elif order.side == SELL:
                    has_ask = True
                    if order.cancellable and order.price_tick != want_ask and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        ask_action = now
                        cancels += 1
                        if now < strict_warmup_ns:
                            pre_strict_cancels += 1
            if (not awaiting_market_sync and not has_bid
                    and pos + order_qty <= position_cap + 1e-9
                    and now - bid_action >= min_requote_ns):
                oid = int(want_bid) * 2
                engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                bid_action = now
                submits += 1
                if first_submit_ns < 0:
                    first_submit_ns = now
                if now < strict_warmup_ns:
                    pre_strict_submits += 1
            if (not awaiting_market_sync and not has_ask
                    and pos - order_qty >= -position_cap - 1e-9
                    and now - ask_action >= min_requote_ns):
                oid = int(want_ask) * 2 + 1
                engine.submit_sell_order(0, oid, want_ask * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                ask_action = now
                submits += 1
                if first_submit_ns < 0:
                    first_submit_ns = now
                if now < strict_warmup_ns:
                    pre_strict_submits += 1
            decisions += 1

    # Collect trailing fills
    orders = engine.orders(0)
    it = orders.values()
    while it.has_next():
        order = it.get()
        if order.status == FILLED:
            fill_ts_ns[n_fills] = order.exch_timestamp
            fill_sides[n_fills] = order.side
            fill_observed_ns[n_fills] = now
            fill_exec_price[n_fills] = order.exec_price
            fill_exec_qty[n_fills] = order.exec_qty
            n_fills += 1
            if order.side == BUY:
                buy_fills += 1
            else:
                sell_fills += 1

    isolation_stats[0] = iso_intervals_entered
    isolation_stats[1] = iso_decisions
    isolation_stats[2] = iso_cancels_issued
    isolation_stats[3] = iso_submits_blocked
    isolation_stats[4] = iso_resting_orders_at_entry
    isolation_stats[5] = iso_fills_during

    begin = t0 + train_steps * STEP_NS
    if forced_start_ns > 0:
        begin = max(begin, forced_start_ns)
    duration = max(1, now - begin)
    diagnostics[0] = max_ops
    diagnostics[1] = resting_bid_ns / duration
    diagnostics[2] = resting_ask_ns / duration
    diagnostics[3] = (first_fit_ns - t0) if first_fit_ns >= 0 else -1
    diagnostics[4] = max(0, first_fit_ns - (t0 + train_steps * STEP_NS))
    diagnostics[5] = 1 if first_fit_ns >= 0 else 0
    diagnostics[6] = 1 if awaiting_market_sync else 0
    diagnostics[7] = 0
    diagnostics[8] = 0
    diagnostics[9] = 0
    diagnostics[10] = 0
    diagnostics[11] = observed_microsecond_collision

    final = engine.state_values(0)
    book = engine.depth(0)
    final_mid = (book.best_bid + book.best_ask) / 2.0
    final_equity = final.balance + contract_value * final.position * final_mid - final.fee
    max_position = max(max_position, abs(final.position))
    peak_equity = max(peak_equity, final_equity)
    max_drawdown = max(max_drawdown, peak_equity - final_equity)

    raw = (
        sample_count, decisions, attempts, rejects, successes, initial_ok,
        updates[:n_updates], submits, cancels, buy_fills, sell_fills,
        final.num_trades - initial_trade_count, final.position, max_position,
        final.balance, final.fee, final.trading_value, final_mid, final_equity,
        min_equity, max_equity, first_equity, max_drawdown,
        pos_abs_seconds, pos_sq_seconds, at_cap_seconds,
        binance_events, okx_feed_events, order_reply_events, count_binance_reads,
        observed_binance, fill_ts_ns[:n_fills], fill_sides[:n_fills],
        t0, (now, fill_observed_ns[:n_fills], fill_exec_price[:n_fills], fill_exec_qty[:n_fills], legacy_probe_rows),
        np.array([price_updates, trigger_checks, above_trigger, direction_ok, activated, active_decisions, tie_excluded], dtype=np.int64),
    )
    boundary_stats = np.array([
        t0, first_fit_ns, strict_warmup_ns,
        first_decision_ns, first_submit_ns, first_fill_obs_ns, first_fill_exch_ns,
        pre_strict_decisions, pre_strict_submits, pre_strict_cancels, pre_strict_fills,
        tradable_tracked_ns, zero_orders_both_ns, no_cancellable_both_ns,
    ], dtype=np.int64)
    return raw, legacy_probe_rows, audited_probe_rows, boundary_stats


def audit_shadow_quote_and_cancel_opportunity(
    *,
    fills: dict[str, np.ndarray],
    legacy_probe_rows: np.ndarray,
    audited_probe_rows: np.ndarray,
    inverse: np.ndarray,
    boundary_stats: np.ndarray,
    order_entry_latency_ns: int,
    guard_ns: int,
    min_cancel_ns: int,
    tick_size: float,
    trade_start_ns: int,
    isolation_intervals: list[tuple[int, int]] | None,
) -> dict[str, Any]:
    """Quantify Section 2.1 (shadow quote + read-order + price match) and 2.3 (warmup boundary)."""
    from bybit_empirical_analytics import classify_fills_four_way_from_probes

    n = int(len(fills["side"]))
    side = np.asarray(fills["side"], dtype=np.int64)
    exch_ts = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    exec_price = np.asarray(fills["exec_price"], dtype=np.float64)
    deadline = exch_ts - int(order_entry_latency_ns) - int(guard_ns)

    # 1) Legacy classification (exact Run 47111165444 protocol)
    leg_cls = classify_fills_four_way_from_probes(
        fills, legacy_probe_rows, inverse,
        order_entry_latency_ns=order_entry_latency_ns,
        guard_ns=guard_ns, min_cancel_ns=min_cancel_ns,
        tick_size=tick_size, trade_start_ns=trade_start_ns,
        isolation_intervals=isolation_intervals,
    )

    # 2) Audited classification AT deadline (causal frozen-sequence + real unified quoted_ticks)
    a = audited_probe_rows[inverse]
    aud_order_tick = np.where(side == 1, a[:, 0], a[:, 1])
    aud_n_open = np.where(side == 1, a[:, 2], a[:, 3])
    aud_n_cancel = np.where(side == 1, a[:, 4], a[:, 5])
    aud_f_gap = a[:, 7]
    aud_f_shift = a[:, 8]
    aud_f_act = a[:, 9] > 0.5
    aud_f_val = a[:, 11] > 0.5
    aud_f_iso = a[:, 12] > 0.5
    aud_uni_both = np.where(side == 1, a[:, 13], a[:, 14])
    aud_uni_def = np.where(side == 1, a[:, 15], a[:, 16])
    aud_leg_at_dl = np.where(side == 1, a[:, 17], a[:, 18])
    aud_base_dl = np.where(side == 1, a[:, 19], a[:, 20])
    aud_res_dl = a[:, 21]
    aud_half_dl = a[:, 22]
    aud_action = np.where(side == 1, a[:, 24], a[:, 25])
    aud_p_bid = a[:, 26]
    aud_p_ask = a[:, 27]

    aud_in_iso = aud_f_iso | _timestamps_in_intervals(deadline, isolation_intervals)
    aud_pre_warm = deadline < int(trade_start_ns)
    aud_book_inv = (
        (~np.isfinite(aud_p_bid)) | (~np.isfinite(aud_p_ask))
        | (aud_p_bid <= 0.0) | (aud_p_ask <= aud_p_bid) | (aud_p_ask >= 1e9)
    )
    # Match Section 5.4 frozen signal definition where stale >250ms outside isolation is inactive
    aud_uneval = aud_in_iso | aud_pre_warm | aud_book_inv
    aud_active = (~aud_uneval) & aud_f_act & np.isfinite(aud_f_gap) & (aud_f_gap != 0.0)
    aud_thr = aud_active & (((aud_f_gap > 0.0) & (side == -1)) | ((aud_f_gap < 0.0) & (side == 1)))
    aud_opp = aud_active & (~aud_thr)
    aud_inact = (~aud_uneval) & (~aud_active)
    aud_class = np.where(aud_uneval, "signal_unevaluable", np.where(aud_thr, "threatened", np.where(aud_opp, "opposite", "inactive")))

    aud_has_open = (aud_n_open > 0.0) & np.isfinite(aud_order_tick)
    aud_has_cancel = (aud_n_cancel > 0.0) & np.isfinite(aud_order_tick)
    aud_px_match = aud_has_open & np.isclose(aud_order_tick * float(tick_size), exec_price, rtol=0.0, atol=max(1e-9, 0.05 * tick_size))
    aud_rate_ok = (deadline - aud_action) >= int(min_cancel_ns)

    # Compare quote formulas AT THE SAME deadline state (isolating formula bug vs read-order bug!)
    formula_comparable = aud_active & np.isfinite(aud_uni_both) & np.isfinite(aud_leg_at_dl)
    formula_diff_mask = formula_comparable & (aud_uni_both != aud_leg_at_dl)
    # Specifically on threatened side:
    thr_formula_comp = aud_thr & np.isfinite(aud_uni_both) & np.isfinite(aud_leg_at_dl)
    thr_formula_diff = thr_formula_comp & (aud_uni_both != aud_leg_at_dl)
    # Check clamp-before-shift root cause: base_bid was clamped (round(res - half) > p_bid) or base_ask clamped (round(res + half) < p_ask)
    base_was_clamped = np.where(
        side == 1,
        np.round(aud_res_dl - aud_half_dl) > aud_p_bid,
        np.round(aud_res_dl + aud_half_dl) < aud_p_ask,
    )
    self_cross_in_legacy = aud_active & np.isfinite(a[:, 17]) & np.isfinite(a[:, 18]) & (a[:, 17] >= a[:, 18])

    # Step-by-step decomposition of the 85.34% theoretical pre-fill cancellable ratio
    leg_thr = leg_cls["threatened"]
    n_leg_thr = int(leg_thr.sum())
    n_aud_thr = int(aud_thr.sum())

    # 1) Legacy (pre-decision probe + legacy shadow quote, without/with px match)
    leg_can_no_px = leg_cls["theoretical_pre_fill_cancel_request"]
    leg_can_px = leg_cls["theoretical_pre_fill_cancel_and_price_matched"]

    # 2) Formula-only fix (keep legacy threatened set, replace quote_would_change with unified quoted_ticks at deadline)
    uni_both_chg = aud_has_cancel & np.isfinite(aud_uni_both) & (aud_order_tick != aud_uni_both)
    uni_def_chg = aud_has_cancel & np.isfinite(aud_uni_def) & (aud_order_tick != aud_uni_def)
    leg_at_dl_chg = aud_has_cancel & np.isfinite(aud_leg_at_dl) & (aud_order_tick != aud_leg_at_dl)

    fix_formula_only_no_px = leg_thr & aud_has_cancel & uni_both_chg & aud_rate_ok
    fix_formula_only_px = fix_formula_only_no_px & aud_px_match

    # 3) Full fix (causal at-deadline frozen signal + unified quoted_ticks, without/with px match)
    aud_both_no_px = aud_thr & aud_has_cancel & uni_both_chg & aud_rate_ok
    aud_both_px = aud_both_no_px & aud_px_match
    aud_def_px = aud_thr & aud_has_cancel & uni_def_chg & aud_rate_ok & aud_px_match
    aud_leg_quote_causal_read_px = aud_thr & aud_has_cancel & leg_at_dl_chg & aud_rate_ok & aud_px_match

    # Read-order signal classification mismatches
    sig_class_diff = leg_cls["signal_class"] != aud_class
    leg_only_thr = leg_thr & (~aud_thr)
    aud_only_thr = aud_thr & (~leg_thr)

    # Check if legacy last_shadow_decision < deadline (stale probe)
    r_leg = legacy_probe_rows[inverse]
    stale_probe_ms = np.where(np.isfinite(r_leg[:, 11]) & (r_leg[:, 11] >= 0), (deadline - r_leg[:, 11]) / 1e6, np.nan)
    exact_ts_collision_probe = np.isfinite(r_leg[:, 13]) & (r_leg[:, 13] == deadline)

    b = [int(x) for x in boundary_stats]
    warmup_audit = {
        "engine_t0_ns": b[0],
        "first_fit_ns": b[1],
        "strict_utc_600s_ns": b[2],
        "first_fit_minus_strict_600s_ms": round((b[1] - b[2]) / 1e6, 6) if b[1] > 0 else None,
        "first_decision_ns": b[3],
        "first_decision_minus_strict_600s_ms": round((b[3] - b[2]) / 1e6, 6) if b[3] > 0 else None,
        "first_submit_ns": b[4],
        "first_submit_minus_strict_600s_ms": round((b[4] - b[2]) / 1e6, 6) if b[4] > 0 else None,
        "first_fill_observed_ns": b[5],
        "first_fill_exchange_ns": b[6],
        "decisions_before_strict_600s": b[7],
        "submits_before_strict_600s": b[8],
        "cancels_before_strict_600s": b[9],
        "fills_before_strict_600s": b[10],
        "tradable_tracked_s": round(b[11] / 1e9, 6),
        "zero_orders_both_s": round(b[12] / 1e9, 6),
        "zero_orders_both_fraction": _safe_ratio(b[12], b[11]),
        "no_cancellable_both_s": round(b[13] / 1e9, 6),
        "no_cancellable_both_fraction": _safe_ratio(b[13], b[11]),
    }

    return {
        "audit_2_1_shadow_quote_and_cancel_opp": {
            "total_glft_fills": n,
            "legacy_threatened_count": n_leg_thr,
            "audited_causal_threatened_count": n_aud_thr,
            "signal_class_mismatches_legacy_vs_causal": int(sig_class_diff.sum()),
            "legacy_only_threatened": int(leg_only_thr.sum()),
            "audited_causal_only_threatened": int(aud_only_thr.sum()),
            "exact_deadline_binance_collision_fills": int(exact_ts_collision_probe.sum()),
            "legacy_probe_staleness_p50_ms": float(np.nanmedian(stale_probe_ms)) if np.isfinite(stale_probe_ms).any() else None,
            "legacy_probe_staleness_p95_ms": float(np.nanquantile(stale_probe_ms[np.isfinite(stale_probe_ms)], 0.95)) if np.isfinite(stale_probe_ms).any() else None,
            "quote_formula_comparison_at_deadline": {
                "active_fills_evaluated": int(formula_comparable.sum()),
                "active_fills_quote_diff_count": int(formula_diff_mask.sum()),
                "active_fills_quote_diff_rate": _safe_ratio(int(formula_diff_mask.sum()), int(formula_comparable.sum())),
                "threatened_fills_evaluated": int(thr_formula_comp.sum()),
                "threatened_fills_quote_diff_count": int(thr_formula_diff.sum()),
                "threatened_fills_quote_diff_rate": _safe_ratio(int(thr_formula_diff.sum()), int(thr_formula_comp.sum())),
                "threatened_diff_with_clamped_base": int((thr_formula_diff & base_was_clamped).sum()),
                "threatened_diff_unclamped_rounding_or_cross": int((thr_formula_diff & (~base_was_clamped)).sum()),
                "legacy_formula_self_crossed_active_count": int(self_cross_in_legacy.sum()),
                "threatened_quote_would_change_diff": int((aud_thr & aud_has_cancel & (uni_both_chg != leg_at_dl_chg)).sum()),
            },
            "cancel_opportunity_reverification": {
                "legacy_no_px_match_count": int(leg_can_no_px.sum()),
                "legacy_no_px_match_rate": _safe_ratio(int(leg_can_no_px.sum()), n_leg_thr),
                "legacy_with_px_match_count": int(leg_can_px.sum()),
                "legacy_with_px_match_rate": _safe_ratio(int(leg_can_px.sum()), n_leg_thr),
                "formula_fix_only_no_px_count": int(fix_formula_only_no_px.sum()),
                "formula_fix_only_no_px_rate": _safe_ratio(int(fix_formula_only_no_px.sum()), n_leg_thr),
                "formula_fix_only_with_px_count": int(fix_formula_only_px.sum()),
                "formula_fix_only_with_px_rate": _safe_ratio(int(fix_formula_only_px.sum()), n_leg_thr),
                "causal_read_legacy_quote_with_px_count": int(aud_leg_quote_causal_read_px.sum()),
                "causal_read_legacy_quote_with_px_rate": _safe_ratio(int(aud_leg_quote_causal_read_px.sum()), n_aud_thr),
                "full_audited_unified_both_no_px_count": int(aud_both_no_px.sum()),
                "full_audited_unified_both_no_px_rate": _safe_ratio(int(aud_both_no_px.sum()), n_aud_thr),
                "full_audited_unified_both_with_px_count": int(aud_both_px.sum()),
                "full_audited_unified_both_with_px_rate": _safe_ratio(int(aud_both_px.sum()), n_aud_thr),
                "full_audited_unified_defensive_with_px_count": int(aud_def_px.sum()),
                "full_audited_unified_defensive_with_px_rate": _safe_ratio(int(aud_def_px.sum()), n_aud_thr),
                "price_match_fail_among_cancellable_threatened": int((aud_thr & aud_has_cancel & (~aud_px_match)).sum()),
            },
        },
        "audit_2_3_warmup_boundary": warmup_audit,
        "audited_glft_signal_class": aud_class,
        "audited_glft_cancellable_px_matched": aud_both_px,
    }


# ==============================================================================
# Section 2.2 + Section 3: 8-Horizon Markout (Dual Clock + Channel Anomaly Audit)
# ==============================================================================
def build_channel_interval_sets(iso_records: list[dict[str, Any]] | None) -> dict[str, list[tuple[int, int]]]:
    """Partition merged isolation intervals by actual channel dependency (Section 2.2)."""
    maker_invalid: list[tuple[int, int]] = []
    binance_only: list[tuple[int, int]] = []
    common_all: list[tuple[int, int]] = []
    for rec in iso_records or []:
        iv = (int(rec["start_ns"]), int(rec["end_ns"]))
        common_all.append(iv)
        cat = rec.get("isolation_category") or classify_isolation_record(rec)
        if cat == "signal_gap":
            binance_only.append(iv)
        else:
            # planned_rotation, maker_book_anomaly, mixed_* all involve maker book unavailability
            maker_invalid.append(iv)
    return {
        "maker_invalid_intervals": maker_invalid,
        "binance_only_gap_intervals": binance_only,
        "common_isolation_intervals": common_all,
    }


def _dedup_sorted_clock(ts: np.ndarray, mid: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Sort stably by timestamp and keep last value per identical timestamp."""
    ts = np.asarray(ts, dtype=np.int64)
    mid = np.asarray(mid, dtype=np.float64)
    if len(ts) <= 1:
        return np.ascontiguousarray(ts, dtype=np.int64), np.ascontiguousarray(mid, dtype=np.float64)
    if np.any(ts[1:] < ts[:-1]):
        order = np.argsort(ts, kind="mergesort")
        ts = ts[order]
        mid = mid[order]
    keep = np.r_[ts[:-1] != ts[1:], True]
    return np.ascontiguousarray(ts[keep], dtype=np.int64), np.ascontiguousarray(mid[keep], dtype=np.float64)


def annotate_fills_8_horizons(
    *,
    fills: dict[str, np.ndarray],
    maker_local_ts: np.ndarray,
    maker_local_mid: np.ndarray,
    maker_exch_ts: np.ndarray,
    maker_exch_mid: np.ndarray,
    day_end_ns: int,
    ctval: float,
    channel_intervals: dict[str, list[tuple[int, int]]],
    horizons: tuple[int, ...] = HORIZONS_8,
) -> dict[str, Any]:
    """Compute 8-horizon Total Markout on BOTH local (primary) and exchange (auxiliary) clocks,
    tracking both legacy eligibility and Section 2.2 channel-aware clean eligibility."""
    loc_ts, loc_mid = _dedup_sorted_clock(maker_local_ts, maker_local_mid)
    exc_ts, exc_mid = _dedup_sorted_clock(maker_exch_ts, maker_exch_mid)

    t_loc = np.asarray(fills["local_observed_ns"], dtype=np.int64)
    t_exc = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    side = np.asarray(fills["side"], dtype=np.int64)
    px = np.asarray(fills["exec_price"], dtype=np.float64)
    qty = np.asarray(fills["exec_qty"], dtype=np.float64)
    notional = px * qty * float(ctval)

    maker_inv = channel_intervals["maker_invalid_intervals"]
    bin_only = channel_intervals["binance_only_gap_intervals"]
    comm_iso = channel_intervals["common_isolation_intervals"]

    out: dict[str, Any] = {
        "n_fills": int(len(side)),
        "side": side,
        "exec_price": px,
        "exec_qty": qty,
        "notional_usdt": notional,
        "local_observed_ns": t_loc,
        "exchange_timestamp_ns": t_exc,
        "clocks": {},
    }

    for clock_name, t_ref, q_ts, q_mid in (
        ("local", t_loc, loc_ts, loc_mid),
        ("exchange", t_exc, exc_ts, exc_mid),
    ):
        px0, age0, val0 = asof_quotes(q_ts, q_mid, t_ref, False, int(day_end_ns))
        entry_in_maker_inv = _timestamps_in_intervals(t_ref, maker_inv)
        clk_dict: dict[str, Any] = {
            "entry_mid": px0,
            "entry_age_ms": np.where(val0, age0 / 1e6, np.nan),
            "entry_valid": val0 & (~entry_in_maker_inv),
            "entry_in_maker_invalid": entry_in_maker_inv,
            "horizons": {},
        }
        for h in horizons:
            t_fut = t_ref + int(h) * 1_000_000
            mh, ageh, valh = asof_quotes(q_ts, q_mid, t_fut, True, int(day_end_ns))
            tm = 10_000.0 * side * (mh - px) / px
            legacy_fresh = valh & (ageh >= 0) & (ageh <= FRESH_MAKER_BBO_NS) & np.isfinite(tm)
            fut_in_maker_inv = _timestamps_in_intervals(t_fut, maker_inv)
            crosses_maker_inv = _window_overlaps_intervals(t_ref, t_fut, maker_inv)
            crosses_bin_only = _window_overlaps_intervals(t_ref, t_fut, bin_only)
            crosses_common_iso = _window_overlaps_intervals(t_ref, t_fut, comm_iso)
            past_end = t_fut >= int(day_end_ns)
            stale_gt_500 = valh & (ageh > FRESH_MAKER_BBO_NS)

            # Section 2.2 clean eligibility: exclude maker book anomaly/planned-rotation overlap,
            # while RETAINING Binance-only signal gaps (target Bybit BBO remains valid!).
            clean_fresh = legacy_fresh & (~crosses_maker_inv) & (~fut_in_maker_inv)
            fut_updated = valh & ((t_fut - ageh) > t_ref)

            clk_dict["horizons"][h] = {
                "tm_bps": tm,
                "legacy_fresh": legacy_fresh,
                "clean_fresh": clean_fresh,
                "future_quote_updated": fut_updated,
                "future_age_ms": np.where(valh, ageh / 1e6, np.nan),
                "fut_in_maker_invalid": fut_in_maker_inv,
                "crosses_maker_invalid": crosses_maker_inv,
                "crosses_binance_only_gap": crosses_bin_only,
                "crosses_common_isolation": crosses_common_iso,
                "past_day_end": past_end,
                "stale_gt_500ms": stale_gt_500,
            }
        out["clocks"][clock_name] = clk_dict
    return out


def compute_glft_8_horizon_thresholds(glft_ann8: dict[str, Any], horizons: tuple[int, ...] = HORIZONS_8) -> dict[str, Any]:
    """Compute daily per-horizon `glft` p10 severe toxicity thresholds on both clocks & protocols."""
    res: dict[str, Any] = {}
    for clock_name in ("local", "exchange"):
        clk = glft_ann8["clocks"][clock_name]
        c_out: dict[str, Any] = {}
        for h in horizons:
            hd = clk["horizons"][h]
            tm = hd["tm_bps"]
            clean = hd["clean_fresh"]
            leg = hd["legacy_fresh"]
            p10_clean = float(np.quantile(tm[clean], 0.10)) if clean.any() else None
            p10_leg = float(np.quantile(tm[leg], 0.10)) if leg.any() else None
            c_out[str(h)] = {
                "horizon_ms": h,
                "clean_valid_fills": int(clean.sum()),
                "clean_p10_bps": p10_clean,
                "legacy_valid_fills": int(leg.sum()),
                "legacy_p10_bps": p10_leg,
                "excluded_by_maker_invalid": int((leg & (~clean)).sum()),
            }
        res[clock_name] = c_out
    return res


def _age_quantiles(vals: np.ndarray) -> dict[str, float | None]:
    ok = np.isfinite(vals)
    v = vals[ok]
    if not len(v):
        return {"mean": None, "p50": None, "p90": None, "p99": None}
    return {
        "mean": float(np.mean(v)),
        "p50": float(np.quantile(v, 0.50)),
        "p90": float(np.quantile(v, 0.90)),
        "p99": float(np.quantile(v, 0.99)),
    }


def _block_stats_8h(
    tm: np.ndarray,
    w: np.ndarray,
    elig: np.ndarray,
    upd: np.ndarray,
    mask: np.ndarray,
    p10_thr: float | None,
) -> dict[str, Any]:
    n_sub = int(mask.sum())
    ok = mask & elig
    n_ok = int(ok.sum())
    if n_ok == 0:
        return {
            "fills": n_sub,
            "valid_fills": 0,
            "coverage_fraction": (0.0 if n_sub > 0 else None),
            "stats": None,
            "normal_toxic_count": 0,
            "normal_toxic_rate": None,
            "severe_toxic_count": 0,
            "severe_toxic_rate": None,
            "updated_count": 0,
            "updated_rate": None,
            "unupdated_rate": None,
            "updated_stats": None,
            "updated_severe_toxic_rate": None,
        }
    x = tm[ok]
    ww = w[ok]
    st = fq_stats(x, ww)
    norm_cnt = int(np.sum(x < 0.0))
    if p10_thr is not None and math.isfinite(p10_thr):
        sev_mask = (x < 0.0) & (x <= p10_thr)
        sev_cnt = int(sev_mask.sum())
        sev_rate = float(sev_cnt / n_ok)
    else:
        sev_cnt = 0
        sev_rate = None

    ok_u = ok & upd
    n_u = int(ok_u.sum())
    u_st = fq_stats(tm[ok_u], w[ok_u]) if n_u > 0 else None
    u_sev = (
        float(np.mean((tm[ok_u] < 0.0) & (tm[ok_u] <= p10_thr)))
        if (n_u > 0 and p10_thr is not None and math.isfinite(p10_thr))
        else None
    )
    return {
        "fills": n_sub,
        "valid_fills": n_ok,
        "coverage_fraction": float(n_ok / n_sub) if n_sub > 0 else None,
        "stats": st,
        "normal_toxic_count": norm_cnt,
        "normal_toxic_rate": float(norm_cnt / n_ok),
        "severe_toxic_count": sev_cnt,
        "severe_toxic_rate": sev_rate,
        "updated_count": n_u,
        "updated_rate": float(n_u / n_ok),
        "unupdated_rate": float(1.0 - n_u / n_ok),
        "updated_stats": u_st,
        "updated_severe_toxic_rate": u_sev,
    }


def summarize_8_horizon_model(
    *,
    ann8: dict[str, Any],
    signal_class: np.ndarray,
    glft_thresholds_8h: dict[str, Any],
    horizons: tuple[int, ...] = HORIZONS_8,
    include_age_strata: bool = True,
) -> dict[str, Any]:
    """Full Section 2.2 + 3.3 + 3.5 summary for one model-day across all 8 horizons & both clocks."""
    n = int(ann8["n_fills"])
    w = ann8["notional_usdt"]
    all_mask = np.ones(n, dtype=bool)
    out: dict[str, Any] = {
        "total_fills": n,
        "stratum_counts": {s: int(np.sum(signal_class == s)) for s in SIGNAL_STRATA},
        "clocks": {},
    }

    for clock_name in ("local", "exchange"):
        clk = ann8["clocks"][clock_name]
        e_age = clk["entry_age_ms"]
        c_out: dict[str, Any] = {
            "entry_quote_age_ms": _age_quantiles(e_age),
            "entry_in_maker_invalid_fills": int(clk["entry_in_maker_invalid"].sum()),
            "horizons": {},
        }
        for h in horizons:
            hd = clk["horizons"][h]
            tm = hd["tm_bps"]
            clean = hd["clean_fresh"]
            leg = hd["legacy_fresh"]
            upd = hd["future_quote_updated"]
            f_age = hd["future_age_ms"]
            p10_clean = glft_thresholds_8h[clock_name][str(h)]["clean_p10_bps"]
            p10_leg = glft_thresholds_8h[clock_name][str(h)]["legacy_p10_bps"]

            clean_all = _block_stats_8h(tm, w, clean, upd, all_mask, p10_clean)
            leg_all = _block_stats_8h(tm, w, leg, upd, all_mask, p10_leg)

            # Section 2.2 before-vs-after audit diff
            c_mean = clean_all["stats"]["mean_bps"] if clean_all["stats"] else None
            l_mean = leg_all["stats"]["mean_bps"] if leg_all["stats"] else None
            c_w10 = clean_all["stats"]["worst10_mean_bps"] if clean_all["stats"] else None
            l_w10 = leg_all["stats"]["worst10_mean_bps"] if leg_all["stats"] else None
            audit_2_2 = {
                "legacy_valid_fills": leg_all["valid_fills"],
                "clean_valid_fills": clean_all["valid_fills"],
                "excluded_by_maker_invalid": int((leg & (~clean)).sum()),
                "future_in_maker_invalid": int(hd["fut_in_maker_invalid"].sum()),
                "window_crosses_maker_invalid": int(hd["crosses_maker_invalid"].sum()),
                "window_crosses_binance_only_gap_retained": int((clean & hd["crosses_binance_only_gap"]).sum()),
                "window_crosses_common_isolation": int(hd["crosses_common_isolation"].sum()),
                "past_day_end": int(hd["past_day_end"].sum()),
                "stale_gt_500ms": int(hd["stale_gt_500ms"].sum()),
                "legacy_mean_bps": l_mean,
                "clean_mean_bps": c_mean,
                "delta_clean_minus_legacy_mean_bps": (c_mean - l_mean) if (c_mean is not None and l_mean is not None) else None,
                "legacy_worst10_bps": l_w10,
                "clean_worst10_bps": c_w10,
                "delta_clean_minus_legacy_worst10_bps": (c_w10 - l_w10) if (c_w10 is not None and l_w10 is not None) else None,
            }

            strata_out = {}
            for s in SIGNAL_STRATA:
                strata_out[s] = _block_stats_8h(tm, w, clean, upd, signal_class == s, p10_clean)

            age_strata_out: dict[str, Any] = {}
            if include_age_strata:
                e_b = {}
                f_b = {}
                for bname, lo, hi in FINE_AGE_BUCKETS:
                    em = clean & (e_age >= lo) & (e_age < hi if hi < 500.0 else e_age <= hi)
                    fm = clean & (f_age >= lo) & (f_age < hi if hi < 500.0 else f_age <= hi)
                    e_b[bname] = {
                        "fills": int(em.sum()),
                        "mean_bps": float(np.mean(tm[em])) if em.any() else None,
                        "updated_rate": float(np.mean(upd[em])) if em.any() else None,
                    }
                    f_b[bname] = {
                        "fills": int(fm.sum()),
                        "mean_bps": float(np.mean(tm[fm])) if fm.any() else None,
                        "updated_rate": float(np.mean(upd[fm])) if fm.any() else None,
                    }
                age_strata_out = {"entry_quote_age_buckets": e_b, "future_quote_age_buckets": f_b}

            c_out["horizons"][str(h)] = {
                "horizon_ms": h,
                "all_clean": clean_all,
                "all_legacy": leg_all,
                "future_quote_age_ms": _age_quantiles(f_age[clean]),
                "audit_2_2_abnormal_interval_diff": audit_2_2,
                "strata_clean": strata_out,
                "age_strata": age_strata_out,
            }
        out["clocks"][clock_name] = c_out
    return out


def compute_8_horizon_toxicity_diagnostics(
    *,
    glft_ann8: dict[str, Any],
    glft_signal_class: np.ndarray,
    glft_thresholds_8h: dict[str, Any],
    horizons: tuple[int, ...] = HORIZONS_8,
) -> dict[str, Any]:
    """Section 3.5: Normal & severe toxicity identification across all 8 horizons on fixed `glft` fills."""
    sig_eval = glft_signal_class != "signal_unevaluable"
    warn_all = glft_signal_class == "threatened"
    res: dict[str, Any] = {}
    for clock_name in ("local", "exchange"):
        clk = glft_ann8["clocks"][clock_name]
        c_out: dict[str, Any] = {}
        for h in horizons:
            hd = clk["horizons"][h]
            tm = hd["tm_bps"]
            p10 = glft_thresholds_8h[clock_name][str(h)]["clean_p10_bps"]
            ok = sig_eval & hd["clean_fresh"]
            n_ok = int(ok.sum())
            if n_ok == 0:
                c_out[str(h)] = {"evaluated_fills": 0, "normal_toxicity": None, "severe_toxicity": None}
                continue
            x = tm[ok]
            warn = warn_all[ok]
            norm_tox = x < 0.0
            sev_tox = (x < 0.0) & (x <= p10) if (p10 is not None and math.isfinite(p10)) else np.zeros(n_ok, dtype=bool)

            norm_cm = _confusion_metrics(warn, norm_tox)
            norm_cm["base_rate"] = float(norm_tox.mean())
            norm_cm["tp_mean_bps"] = float(np.mean(x[warn & norm_tox])) if np.any(warn & norm_tox) else None
            norm_cm["fn_mean_bps"] = float(np.mean(x[(~warn) & norm_tox])) if np.any((~warn) & norm_tox) else None

            sev_cm = _confusion_metrics(warn, sev_tox)
            sev_cm["base_rate"] = float(sev_tox.mean())
            sev_cm["tp_mean_bps"] = float(np.mean(x[warn & sev_tox])) if np.any(warn & sev_tox) else None
            sev_cm["fn_mean_bps"] = float(np.mean(x[(~warn) & sev_tox])) if np.any((~warn) & sev_tox) else None

            c_out[str(h)] = {
                "horizon_ms": h,
                "evaluated_fills": n_ok,
                "glft_p10_bps": p10,
                "normal_toxicity": norm_cm,
                "severe_toxicity": sev_cm,
                "warned_mean_bps": float(np.mean(x[warn])) if warn.any() else None,
                "unwarned_mean_bps": float(np.mean(x[~warn])) if (~warn).any() else None,
            }
        res[clock_name] = c_out
    return res


def compute_8_horizon_shared_unique(
    *,
    glft_fills: dict[str, np.ndarray],
    glft_ann8: dict[str, Any],
    model_fills: dict[str, np.ndarray],
    model_ann8: dict[str, Any],
    glft_thresholds_8h: dict[str, Any],
    horizons: tuple[int, ...] = HORIZONS_8,
) -> dict[str, Any]:
    """Section 3.5: Shared, baseline-only, and model-only fill quality across all 8 horizons (local clock)."""
    sh_b, sh_m = pair_fill_ids_both(glft_fills, model_fills)
    base_only = ~sh_b
    mod_only = ~sh_m

    g_clk = glft_ann8["clocks"]["local"]["horizons"]
    m_clk = model_ann8["clocks"]["local"]["horizons"]
    g_w = glft_ann8["notional_usdt"]
    m_w = model_ann8["notional_usdt"]

    h_out: dict[str, Any] = {}
    for h in horizons:
        p10 = glft_thresholds_8h["local"][str(h)]["clean_p10_bps"]
        gh = g_clk[h]
        mh = m_clk[h]
        h_out[str(h)] = {
            "shared_baseline": _block_stats_8h(gh["tm_bps"], g_w, gh["clean_fresh"], gh["future_quote_updated"], sh_b, p10),
            "shared_model": _block_stats_8h(mh["tm_bps"], m_w, mh["clean_fresh"], mh["future_quote_updated"], sh_m, p10),
            "baseline_only": _block_stats_8h(gh["tm_bps"], g_w, gh["clean_fresh"], gh["future_quote_updated"], base_only, p10),
            "model_only": _block_stats_8h(mh["tm_bps"], m_w, mh["clean_fresh"], mh["future_quote_updated"], mod_only, p10),
        }
    return {
        "baseline_fills": int(len(sh_b)),
        "model_fills": int(len(sh_m)),
        "shared_count": int(sh_b.sum()),
        "baseline_only_count": int(base_only.sum()),
        "model_only_count": int(mod_only.sum()),
        "horizons": h_out,
    }


# ==============================================================================
# Section 4.2 + 4.3: Hour-Stratified Circular-Shift Random-Time Pause Generator
# ==============================================================================
def _subtract_intervals(
    base_intervals: list[tuple[int, int]],
    subtract: list[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Return disjoint sorted half-open intervals in `base_intervals` minus `subtract`."""
    cur = [(int(s), int(e)) for s, e in base_intervals if int(e) > int(s)]
    for rs, re in sorted((int(a), int(b)) for a, b in subtract if int(b) > int(a)):
        nxt: list[tuple[int, int]] = []
        for s, e in cur:
            if re <= s or rs >= e:
                nxt.append((s, e))
            else:
                if rs > s:
                    nxt.append((s, rs))
                if re < e:
                    nxt.append((re, e))
        cur = nxt
    return sorted(cur)


def _intersect_intervals(
    a_list: list[tuple[int, int]],
    b_list: list[tuple[int, int]],
) -> list[tuple[int, int]]:
    """Exact sorted intersection of two disjoint sorted interval lists."""
    out: list[tuple[int, int]] = []
    i = j = 0
    while i < len(a_list) and j < len(b_list):
        s = max(a_list[i][0], b_list[j][0])
        e = min(a_list[i][1], b_list[j][1])
        if e > s:
            out.append((s, e))
        if a_list[i][1] < b_list[j][1]:
            i += 1
        else:
            j += 1
    return out


def _merge_touching(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    if not intervals:
        return []
    srt = sorted((int(s), int(e)) for s, e in intervals if int(e) > int(s))
    if not srt:
        return []
    out = [srt[0]]
    for s, e in srt[1:]:
        ps, pe = out[-1]
        if s <= pe:
            out[-1] = (ps, max(pe, e))
        else:
            out.append((s, e))
    return out


def extract_bilateral_pause_intervals(
    frozen_seq: tuple,
    live_start_ns: int,
    t_stop_ns: int,
    iso_intervals: list[tuple[int, int]] | None,
) -> np.ndarray:
    """Extract merged true bilateral pause intervals from Section 5.4 Frozen Public Signal Sequence.

    Consecutive active states even across direction flips (`seq_active == 1` continuously)
    are merged into ONE continuous bilateral pause interval, clipped to `[live_start_ns, t_stop_ns)`
    and minus `iso_intervals`.
    """
    seq_ts = np.asarray(frozen_seq[0], dtype=np.int64)
    seq_act = np.asarray(frozen_seq[2], dtype=np.int8)
    seq_iso = np.asarray(frozen_seq[8], dtype=np.int8)

    raw_ivs: list[tuple[int, int]] = []
    cur_start: int | None = None
    for i in range(len(seq_ts)):
        t = int(seq_ts[i])
        is_pause = (int(seq_act[i]) == 1) and (int(seq_iso[i]) == 0)
        if is_pause and cur_start is None:
            cur_start = t
        elif (not is_pause) and cur_start is not None:
            if t > cur_start:
                raw_ivs.append((cur_start, t))
            cur_start = None
    if cur_start is not None and int(t_stop_ns) > cur_start:
        raw_ivs.append((cur_start, int(t_stop_ns)))

    tradable = _subtract_intervals([(int(live_start_ns), int(t_stop_ns))], list(iso_intervals or []))
    clipped = _merge_touching(_intersect_intervals(_merge_touching(raw_ivs), tradable))
    if not clipped:
        return np.empty((0, 2), dtype=np.int64)
    return np.asarray(clipped, dtype=np.int64).reshape(-1, 2)


def _duration_dist_ms(intervals: list[tuple[int, int]]) -> dict[str, Any]:
    if not intervals:
        return {"count": 0, "total_s": 0.0, "mean_ms": None, "p10_ms": None, "p25_ms": None, "p50_ms": None, "p75_ms": None, "p90_ms": None, "p99_ms": None, "max_ms": None}
    d = np.array([(e - s) / 1e6 for s, e in intervals], dtype=np.float64)
    return {
        "count": int(len(d)),
        "total_s": float(np.sum(d) / 1000.0),
        "mean_ms": float(np.mean(d)),
        "p10_ms": float(np.quantile(d, 0.10)),
        "p25_ms": float(np.quantile(d, 0.25)),
        "p50_ms": float(np.quantile(d, 0.50)),
        "p75_ms": float(np.quantile(d, 0.75)),
        "p90_ms": float(np.quantile(d, 0.90)),
        "p99_ms": float(np.quantile(d, 0.99)),
        "max_ms": float(np.max(d)),
    }


def generate_random_time_pause_schedules(
    *,
    real_intervals_ns: np.ndarray,
    day_start_ns: int,
    live_start_ns: int,
    t_stop_ns: int,
    iso_intervals: list[tuple[int, int]] | None,
    date_utc: str,
    seeds: tuple[int, ...] = RANDOM_SEEDS,
) -> dict[str, Any]:
    """Generate 10 pre-locked hour-stratified circular-shift random pause schedules (Section 4.2 & 4.3).

    Guarantees EXACT nanosecond total & per-hour pause duration matching on the tradable
    timeline while preserving intra-hour duration & clustering structure and allowing
    natural overlap with real signal windows.
    """
    real_list = [(int(r[0]), int(r[1])) for r in real_intervals_ns] if len(real_intervals_ns) else []
    tradable_day = _subtract_intervals([(int(live_start_ns), int(t_stop_ns))], list(iso_intervals or []))
    total_tradable_ns = sum(e - s for s, e in tradable_day)
    real_total_ns = sum(e - s for s, e in real_list)

    # Precompute per-hour tradable segments & clipped real intervals
    hourly_tradable: list[list[tuple[int, int]]] = []
    hourly_tradable_len: list[int] = []
    hourly_real_wall: list[list[tuple[int, int]]] = []
    hourly_real_comp: list[list[tuple[int, int]]] = []
    hour_boundary_splits = 0

    for h in range(24):
        hs = int(day_start_ns) + h * HOUR_NS
        he = hs + HOUR_NS
        t_h = _intersect_intervals(tradable_day, [(hs, he)])
        hourly_tradable.append(t_h)
        hourly_tradable_len.append(sum(e - s for s, e in t_h))
        r_h = _intersect_intervals(real_list, t_h)
        hourly_real_wall.append(r_h)
        # Map wall-clock r_h to compressed [0, L_h) coordinates
        comp: list[tuple[int, int]] = []
        offset = 0
        seg_idx = 0
        for rs, re in r_h:
            while seg_idx < len(t_h) and t_h[seg_idx][1] <= rs:
                offset += t_h[seg_idx][1] - t_h[seg_idx][0]
                seg_idx += 1
            # r_h was intersected with t_h so [rs, re) lies strictly inside t_h[seg_idx]
            ss, se = t_h[seg_idx]
            assert rs >= ss and re <= se
            comp.append((offset + (rs - ss), offset + (re - ss)))
        hourly_real_comp.append(comp)

    # Count how many original real intervals crossed an hour boundary
    for rs, re in real_list:
        h0 = (rs - int(day_start_ns)) // HOUR_NS
        h1 = (re - 1 - int(day_start_ns)) // HOUR_NS
        if h1 > h0:
            hour_boundary_splits += int(h1 - h0)

    def _decompress_hour(comp_ivs: list[tuple[int, int]], t_h: list[tuple[int, int]]) -> tuple[list[tuple[int, int]], int]:
        """Map compressed [u0, u1) back to wall-clock segments in t_h; return (wall_ivs, iso_splits)."""
        wall: list[tuple[int, int]] = []
        iso_splits = 0
        # Build prefix offsets of t_h
        seg_starts = []
        acc = 0
        for ss, se in t_h:
            seg_starts.append((acc, acc + (se - ss), ss, se))
            acc += (se - ss)
        for u0, u1 in sorted(comp_ivs):
            pieces = 0
            for c0, c1, ss, se in seg_starts:
                ov0 = max(u0, c0)
                ov1 = min(u1, c1)
                if ov1 > ov0:
                    wall.append((ss + (ov0 - c0), ss + (ov1 - c0)))
                    pieces += 1
            if pieces > 1:
                iso_splits += (pieces - 1)
        return wall, iso_splits

    real_hourly_fracs = [
        (sum(e - s for s, e in hourly_real_wall[h]) / hourly_tradable_len[h]) if hourly_tradable_len[h] > 0 else None
        for h in range(24)
    ]

    schedules_by_seed: dict[int, np.ndarray] = {}
    audit_by_seed: dict[int, dict[str, Any]] = {}

    for seed in seeds:
        wall_all: list[tuple[int, int]] = []
        hourly_shifts_ns: list[int] = []
        wrap_splits = 0
        iso_splits_total = 0
        hourly_rand_ns: list[int] = []
        hourly_real_ns: list[int] = []

        for h in range(24):
            L_h = hourly_tradable_len[h]
            comp_in = hourly_real_comp[h]
            real_h_ns = sum(e - s for s, e in comp_in)
            hourly_real_ns.append(real_h_ns)
            if L_h <= 0 or not comp_in:
                hourly_shifts_ns.append(0)
                hourly_rand_ns.append(0)
                continue
            seed_bytes = hashlib.sha256(
                f"random_time_pause_v1|{date_utc}|H{h:02d}|seed={int(seed)}".encode("utf-8")
            ).digest()
            seed_int = int.from_bytes(seed_bytes[:8], "little")
            rng = np.random.Generator(np.random.PCG64(seed_int))
            delta = int(rng.integers(0, L_h))
            hourly_shifts_ns.append(delta)

            shifted_comp: list[tuple[int, int]] = []
            for u0, u1 in comp_in:
                s0 = (u0 + delta) % L_h
                s1 = (u1 + delta) % L_h
                if s1 > s0:
                    shifted_comp.append((s0, s1))
                elif s1 == 0 and (u1 - u0) > 0:
                    shifted_comp.append((s0, L_h))
                else:
                    # Wrapped across L_h
                    shifted_comp.append((s0, L_h))
                    if s1 > 0:
                        shifted_comp.append((0, s1))
                        wrap_splits += 1

            wall_h, iso_sp = _decompress_hour(shifted_comp, hourly_tradable[h])
            iso_splits_total += iso_sp
            hourly_rand_ns.append(sum(e - s for s, e in wall_h))
            wall_all.extend(wall_h)

        # Merge touching intervals (e.g., if wrapped/adjacent across hour boundary)
        merged_wall = _merge_touching(wall_all)
        arr = np.asarray(merged_wall, dtype=np.int64).reshape(-1, 2) if merged_wall else np.empty((0, 2), dtype=np.int64)
        schedules_by_seed[int(seed)] = arr

        rand_total_ns = sum(e - s for s, e in merged_wall)
        overlap_ivs = _intersect_intervals(real_list, merged_wall)
        overlap_ns = sum(e - s for s, e in overlap_ivs)
        max_hourly_diff_ns = max(abs(a - b) for a, b in zip(hourly_rand_ns, hourly_real_ns))

        h_hash = hashlib.sha256()
        h_hash.update(arr.tobytes())
        sched_sha256 = h_hash.hexdigest()

        rand_hourly_fracs = [
            (hourly_rand_ns[h] / hourly_tradable_len[h]) if hourly_tradable_len[h] > 0 else None
            for h in range(24)
        ]

        audit_by_seed[int(seed)] = {
            "seed": int(seed),
            "schedule_sha256": sched_sha256,
            "tradable_total_ns": int(total_tradable_ns),
            "real_pause_total_ns": int(real_total_ns),
            "random_pause_total_ns": int(rand_total_ns),
            "total_duration_diff_ns": int(rand_total_ns - real_total_ns),
            "max_hourly_duration_diff_ns": int(max_hourly_diff_ns),
            "real_pause_fraction": _safe_ratio(real_total_ns, total_tradable_ns),
            "random_pause_fraction": _safe_ratio(rand_total_ns, total_tradable_ns),
            "real_event_count": int(len(real_list)),
            "random_event_count": int(len(merged_wall)),
            "event_count_diff": int(len(merged_wall) - len(real_list)),
            "hour_boundary_splits_in_real": int(hour_boundary_splits),
            "wrap_around_splits": int(wrap_splits),
            "isolation_gap_splits": int(iso_splits_total),
            "overlap_with_real_ns": int(overlap_ns),
            "overlap_fraction_of_real_pause": _safe_ratio(overlap_ns, real_total_ns),
            "real_duration_dist": _duration_dist_ms(real_list),
            "random_duration_dist": _duration_dist_ms(merged_wall),
            "hourly_shifts_ns": hourly_shifts_ns,
            "hourly_random_pause_fraction": rand_hourly_fracs,
        }

    return {
        "date_utc": date_utc,
        "rule": "hour_stratified_circular_shift_on_tradable_timeline_v1",
        "rng": "numpy.random.Generator(PCG64(sha256(date|hour|seed)))",
        "seeds": list(seeds),
        "tradable_total_ns": int(total_tradable_ns),
        "real_pause_total_ns": int(real_total_ns),
        "real_pause_fraction": _safe_ratio(real_total_ns, total_tradable_ns),
        "real_event_count": int(len(real_list)),
        "real_duration_dist": _duration_dist_ms(real_list),
        "real_hourly_pause_fraction": real_hourly_fracs,
        "hour_boundary_splits_in_real": int(hour_boundary_splits),
        "schedules_by_seed": schedules_by_seed,
        "audit_by_seed": audit_by_seed,
    }


# ==============================================================================
# Section 4.4: Scheduled Bilateral Pause Engine (with No-Op Timer Verification)
# ==============================================================================
@njit
def run_scheduled_pause_glft_numba(
    engine,
    binance_visible_ns,
    pause_intervals_ns,
    noop_timer_only,
    wake_on_pause_edges,
    trade_steps,
    gamma_code,
    tick_size,
    contract_value,
    order_qty,
    position_cap,
    recorder,
    stop_at_ns,
    min_requote_ns,
    fit_mode,
    wait_book_after_fill,
    post_only_clamp_mode,
    cap_depth_at_visible_levels,
    forced_start_ns,
    gate_book_local_ns,
    gate_book_exchange_ns,
    diagnostics,
    quote_tick_mult,
    isolation_intervals_ns,
    isolation_stats,
):
    """Execute baseline GLFT with a pre-scheduled bilateral pause plan (`random_time_pause` or `both_side_pause`).

    Invariants (Section 4.4):
      - All pauses execute via real HBT `cancel()` under 1ms entry / 1ms response latency.
      - Never assumes instant cancel, never resets cash/inventory/PnL, preserves queue model.
      - When `noop_timer_only=True`, still schedules every pause start/end wakeup timer
        (causing `feed_status == 0` wakeups) while keeping `pause_edge_event = False` and
        `in_sched_pause = False`, verifying ZERO spurious quoting behavior vs baseline `glft`.
      - Tracks exact bilateral no-order time (`zero_orders_both_ns`, `no_cancellable_both_ns`)
        over the tradable timeline.
    """
    if engine.elapse(0) != 0:
        raise ValueError("Cannot initialize HBT engine for scheduled pause")
    t0 = engine.current_timestamp
    t_stop = t0 + (TRAIN + trade_steps) * STEP_NS
    if stop_at_ns > 0:
        t_stop = min(t_stop, stop_at_ns)
    next_sample = t0 + STEP_NS
    sample_count = 0
    idx = 0
    while idx < len(binance_visible_ns) and binance_visible_ns[idx] < t0:
        idx += 1

    iso_arr = isolation_intervals_ns
    n_iso = len(iso_arr)
    p_arr = pause_intervals_ns
    n_pause = len(p_arr)
    p_idx = 0

    book_locals = gate_book_local_ns
    book_exchanges = gate_book_exchange_ns
    book_idx = 0
    if wait_book_after_fill:
        while book_idx < len(book_locals) and book_locals[book_idx] <= t0:
            book_idx += 1

    arrivals = np.full(TRAIN, np.nan, np.float64)
    bid_arrivals = np.full(TRAIN, np.nan, np.float64)
    ask_arrivals = np.full(TRAIN, np.nan, np.float64)
    changes = np.full(TRAIN, np.nan, np.float64)
    updates = np.full((1 + trade_steps // UPDATE_EVERY_STEPS + 2, 9), np.nan)
    n_updates = 0
    prev_mid = np.nan
    a = k = sigma = half = skew = np.nan
    attempts = rejects = successes = initial_ok = 0
    bid_action = ask_action = t0 - min_requote_ns
    first_fit_ns = -1
    awaiting_market_sync = False
    last_fill_exchange_ns = -1
    last_fill_observed_ns = -1
    last_observed_position = engine.position(0)

    op_times = np.empty(100_000, np.int64)
    op_head = op_tail = max_ops = 0
    resting_bid_ns = resting_ask_ns = 0
    zero_orders_both_ns = no_cancellable_both_ns = 0
    tradable_tracked_ns = 0
    sched_pause_tracked_ns = 0
    last_resting_check_ns = t0
    prior_bid_resting = prior_ask_resting = False
    prior_any_order = False
    prior_tradable = False
    prior_sched_pause = False

    submits = cancels = buy_fills = sell_fills = decisions = 0
    okx_feed_events = order_reply_events = binance_events = 0
    pause_timer_wakeups = 0
    pause_decisions = 0
    initial_trade_count = engine.state_values(0).num_trades
    max_position = 0.0
    min_equity = np.inf
    max_equity = -np.inf
    first_equity = np.nan
    max_drawdown = 0.0
    peak_equity = 0.0
    pos_abs_seconds = pos_sq_seconds = at_cap_seconds = 0.0

    fill_limit = min(max(2 * (trade_steps * STEP_NS // max(1_000_000, min_requote_ns)) + 10, 100), 100_000)
    fill_ts_ns = np.empty(fill_limit, np.int64)
    fill_sides = np.empty(fill_limit, np.int64)
    fill_observed_ns = np.empty(fill_limit, np.int64)
    fill_exec_price = np.empty(fill_limit, np.float64)
    fill_exec_qty = np.empty(fill_limit, np.float64)
    n_fills = 0

    iso_idx = 0
    prev_in_isolation = False
    iso_live_entered = False
    iso_intervals_entered = 0
    iso_decisions = 0
    iso_cancels_issued = 0
    iso_submits_blocked = 0
    iso_resting_orders_at_entry = 0
    iso_fills_during = 0

    prev_in_sched_pause = False

    now = t0
    while now < t_stop:
        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        while p_idx < n_pause and p_arr[p_idx, 1] <= now:
            p_idx += 1

        next_binance = t_stop
        if idx < len(binance_visible_ns):
            next_binance = binance_visible_ns[idx]
        due = min(t_stop, next_sample, next_binance)
        if wait_book_after_fill and awaiting_market_sync and book_idx < len(book_locals):
            due = min(due, max(now, book_locals[book_idx]))
        if iso_idx < n_iso:
            if now < iso_arr[iso_idx, 0]:
                due = min(due, iso_arr[iso_idx, 0])
            elif now < iso_arr[iso_idx, 1]:
                due = min(due, iso_arr[iso_idx, 1])

        p_due = t_stop
        if wake_on_pause_edges and p_idx < n_pause:
            if now < p_arr[p_idx, 0]:
                p_due = p_arr[p_idx, 0]
            elif now < p_arr[p_idx, 1]:
                p_due = p_arr[p_idx, 1]
            if p_due < due:
                due = p_due

        feed_status = 0
        if due > now:
            feed_status = engine.wait_next_feed(True, due - now)
            if feed_status == 1:
                break
            now = engine.current_timestamp
            if now > due:
                raise ValueError("HBT overshot event deadline in scheduled pause")
            if feed_status == 2:
                okx_feed_events += 1
            elif feed_status == 3:
                order_reply_events += 1
            elif feed_status != 0:
                raise ValueError("Unexpected HBT event status")
            if feed_status == 0 and now == p_due:
                pause_timer_wakeups += 1

        if now > last_resting_check_ns:
            elapsed = now - last_resting_check_ns
            if prior_bid_resting:
                resting_bid_ns += elapsed
            if prior_ask_resting:
                resting_ask_ns += elapsed
            if prior_tradable:
                tradable_tracked_ns += elapsed
                if (not prior_bid_resting) and (not prior_ask_resting):
                    no_cancellable_both_ns += elapsed
                if not prior_any_order:
                    zero_orders_both_ns += elapsed
                if prior_sched_pause:
                    sched_pause_tracked_ns += elapsed
            last_resting_check_ns = now
            current_bid_resting = current_ask_resting = False
            current_any_order = False
            view = engine.orders(0).values()
            while view.has_next():
                current_order = view.get()
                if current_order.status != FILLED:
                    current_any_order = True
                if current_order.cancellable:
                    if current_order.side == BUY:
                        current_bid_resting = True
                    elif current_order.side == SELL:
                        current_ask_resting = True
            prior_bid_resting = current_bid_resting
            prior_ask_resting = current_ask_resting
            prior_any_order = current_any_order

        if wait_book_after_fill:
            while book_idx < len(book_locals) and book_locals[book_idx] <= now:
                if awaiting_market_sync and book_update_unlocks(
                    last_fill_exchange_ns, last_fill_observed_ns,
                    book_exchanges[book_idx], book_locals[book_idx],
                ):
                    awaiting_market_sync = False
                book_idx += 1

        signal_event = False
        while idx < len(binance_visible_ns) and binance_visible_ns[idx] <= now:
            binance_events += 1
            idx += 1
            signal_event = True

        sample_event = False
        if now >= next_sample:
            if now != next_sample:
                raise ValueError("Sample clock skipped 100ms boundary")
            slot = sample_count % TRAIN
            furthest = -np.inf
            bid_furthest = ask_furthest = -np.inf
            if np.isfinite(prev_mid):
                for tr in engine.last_trades(0):
                    price_tick = tr.px / (tick_size * quote_tick_mult)
                    if tr.ev & BUY_EVENT == BUY_EVENT:
                        furthest = max(furthest, price_tick - prev_mid)
                        ask_furthest = max(ask_furthest, price_tick - prev_mid)
                    else:
                        furthest = max(furthest, prev_mid - price_tick)
                        bid_furthest = max(bid_furthest, prev_mid - price_tick)
            engine.clear_last_trades(0)
            arrivals[slot] = furthest
            bid_arrivals[slot] = bid_furthest
            ask_arrivals[slot] = ask_furthest
            book = engine.depth(0)
            best_bid, best_ask = book.best_bid_tick, book.best_ask_tick
            if best_bid > 0 and best_ask > best_bid and best_ask < 1_000_000_000:
                mid_tick = (best_bid + best_ask) / (2.0 * quote_tick_mult)
                changes[slot] = mid_tick - prev_mid if np.isfinite(prev_mid) else np.nan
                prev_mid = mid_tick
            else:
                changes[slot] = np.nan
                prev_mid = np.nan

            sample_count += 1
            sample_event = True
            next_sample += STEP_NS
            recalibrate = (
                sample_count == TRAIN
                or (sample_count > TRAIN and (sample_count - TRAIN) % UPDATE_EVERY_STEPS == 0)
            )
            if recalibrate:
                attempts += 1
                if fit_mode == "legacy_half_tick":
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = (
                        fit_recent_arrivals(arrivals, changes)
                    )
                else:
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = (
                        fit_physical_1tick_poisson(bid_arrivals, ask_arrivals, changes)
                    )
                if valid:
                    new_half, new_skew = glft_coefficients(new_a, new_k, new_sigma, gamma_code, order_qty)
                    if np.isfinite(new_half) and np.isfinite(new_skew) and new_half > 0 and new_skew > 0:
                        a, k, sigma, half, skew = new_a, new_k, new_sigma, new_half, new_skew
                        successes += 1
                        if sample_count == TRAIN or fit_mode == "physical_1tick_poisson":
                            initial_ok = 1
                        if first_fit_ns < 0:
                            first_fit_ns = now
                        updates[n_updates, 0] = (sample_count - TRAIN) * STEP_NS / 1e9
                        updates[n_updates, 1] = a
                        updates[n_updates, 2] = k
                        updates[n_updates, 3] = sigma
                        updates[n_updates, 4] = half
                        updates[n_updates, 5] = skew
                        updates[n_updates, 6] = fit_levels
                        updates[n_updates, 7] = crossed
                        updates[n_updates, 8] = extreme
                        n_updates += 1
                    else:
                        rejects += 1
                else:
                    rejects += 1

            if inventory_sample_is_live(sample_count, TRAIN, now, forced_start_ns):
                book = engine.depth(0)
                if book.best_bid_tick > 0 and book.best_ask_tick > book.best_bid_tick:
                    mid_price = (book.best_bid_tick + book.best_ask_tick) * tick_size / 2
                    pos = engine.position(0)
                    st = engine.state_values(0)
                    equity = st.balance + contract_value * pos * mid_price - st.fee
                    if not np.isfinite(first_equity):
                        first_equity = equity
                    min_equity = min(min_equity, equity)
                    max_equity = max(max_equity, equity)
                    max_position = max(max_position, abs(pos))
                    pos_abs_seconds += abs(pos) * STEP_NS / 1e9
                    pos_sq_seconds += pos * pos * STEP_NS / 1e9
                    if abs(pos) >= position_cap - 1e-9:
                        at_cap_seconds += STEP_NS / 1e9
                    if recorder is not None:
                        recorder.record(engine)
                    peak_equity = max(peak_equity, equity)
                    max_drawdown = max(max_drawdown, peak_equity - equity)

        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        in_isolation = iso_idx < n_iso and iso_arr[iso_idx, 0] <= now < iso_arr[iso_idx, 1]
        iso_edge_event = in_isolation != prev_in_isolation
        prev_in_isolation = in_isolation
        if not in_isolation:
            iso_live_entered = False

        while p_idx < n_pause and p_arr[p_idx, 1] <= now:
            p_idx += 1
        if noop_timer_only:
            in_sched_pause = False
            pause_edge_event = False
        else:
            in_sched_pause = p_idx < n_pause and p_arr[p_idx, 0] <= now < p_arr[p_idx, 1]
            pause_edge_event = wake_on_pause_edges and (in_sched_pause != prev_in_sched_pause)
            prev_in_sched_pause = in_sched_pause

        prior_tradable = (
            sample_count > TRAIN
            and (forced_start_ns == 0 or now >= forced_start_ns)
            and (not in_isolation)
        )
        prior_sched_pause = in_sched_pause

        if sample_count > TRAIN and (
            feed_status == 2 or feed_status == 3 or signal_event or sample_event or iso_edge_event or pause_edge_event
        ):
            max_position = max(max_position, abs(engine.position(0)))
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.status == FILLED:
                    if n_fills >= fill_limit:
                        raise ValueError("Exceeded fill trace allocation")
                    fill_ts_ns[n_fills] = order.exch_timestamp
                    fill_sides[n_fills] = order.side
                    fill_observed_ns[n_fills] = now
                    fill_exec_price[n_fills] = order.exec_price
                    fill_exec_qty[n_fills] = order.exec_qty
                    n_fills += 1
                    if order.side == BUY:
                        buy_fills += 1
                    else:
                        sell_fills += 1
                    if n_iso > 0:
                        for jj in range(n_iso):
                            if (
                                (iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                                or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])
                            ):
                                iso_fills_during += 1
                                break

            if wait_book_after_fill and feed_status == 3:
                latest_position = engine.position(0)
                if latest_position != last_observed_position:
                    awaiting_market_sync = True
                    last_fill_observed_ns = now
                    latest_exchange = -1
                    for kk in range(n_fills - 1, -1, -1):
                        if fill_observed_ns[kk] != now:
                            break
                        latest_exchange = max(latest_exchange, fill_ts_ns[kk])
                    last_fill_exchange_ns = latest_exchange
                last_observed_position = latest_position
            engine.clear_inactive_orders(0)
            if now >= t_stop or not np.isfinite(half):
                continue
            if forced_start_ns > 0 and now < forced_start_ns:
                continue

            if in_isolation:
                iso_decisions += 1
                first_live_entry = not iso_live_entered
                if first_live_entry:
                    iso_live_entered = True
                    iso_intervals_entered += 1
                orders_iso = engine.orders(0)
                it_iso = orders_iso.values()
                while it_iso.has_next():
                    order = it_iso.get()
                    if first_live_entry and order.status != FILLED:
                        iso_resting_orders_at_entry += 1
                    if order.side == BUY and order.cancellable and now - bid_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        bid_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                    elif order.side == SELL and order.cancellable and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        ask_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                iso_submits_blocked += 1
                decisions += 1
                continue

            book = engine.depth(0)
            bid, ask = book.best_bid_tick, book.best_ask_tick
            if bid <= 0 or ask <= bid or ask > 1_000_000_000:
                continue
            mid = (bid + ask) / (2.0 * quote_tick_mult)
            pos = engine.position(0)
            _, _, want_bid, want_ask = quoted_ticks(
                mid, pos, skew, half, bid, ask, 0.0, 0.0, 0, post_only_clamp_mode
            )
            pause_buy = in_sched_pause
            pause_sell = in_sched_pause
            if in_sched_pause:
                pause_decisions += 1

            has_bid = has_ask = False
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.side == BUY:
                    has_bid = True
                    if (order.cancellable and (pause_buy or order.price_tick != want_bid)
                            and now - bid_action >= min_requote_ns):
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        bid_action = now
                        cancels += 1
                elif order.side == SELL:
                    has_ask = True
                    if (order.cancellable and (pause_sell or order.price_tick != want_ask)
                            and now - ask_action >= min_requote_ns):
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        ask_action = now
                        cancels += 1

            if (not pause_buy and not awaiting_market_sync and not has_bid
                    and pos + order_qty <= position_cap + 1e-9
                    and now - bid_action >= min_requote_ns):
                oid = int(want_bid) * 2
                engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                bid_action = now
                submits += 1
            if (not pause_sell and not awaiting_market_sync and not has_ask
                    and pos - order_qty >= -position_cap - 1e-9
                    and now - ask_action >= min_requote_ns):
                oid = int(want_ask) * 2 + 1
                engine.submit_sell_order(0, oid, want_ask * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                ask_action = now
                submits += 1
            decisions += 1

    orders = engine.orders(0)
    it = orders.values()
    while it.has_next():
        order = it.get()
        if order.status == FILLED:
            fill_ts_ns[n_fills] = order.exch_timestamp
            fill_sides[n_fills] = order.side
            fill_observed_ns[n_fills] = now
            fill_exec_price[n_fills] = order.exec_price
            fill_exec_qty[n_fills] = order.exec_qty
            n_fills += 1
            if order.side == BUY:
                buy_fills += 1
            else:
                sell_fills += 1

    isolation_stats[0] = iso_intervals_entered
    isolation_stats[1] = iso_decisions
    isolation_stats[2] = iso_cancels_issued
    isolation_stats[3] = iso_submits_blocked
    isolation_stats[4] = iso_resting_orders_at_entry
    isolation_stats[5] = iso_fills_during

    begin = t0 + TRAIN * STEP_NS
    if forced_start_ns > 0:
        begin = max(begin, forced_start_ns)
    duration = max(1, now - begin)
    diagnostics[0] = max_ops
    diagnostics[1] = resting_bid_ns / duration
    diagnostics[2] = resting_ask_ns / duration
    diagnostics[3] = (first_fit_ns - t0) if first_fit_ns >= 0 else -1
    diagnostics[4] = max(0, first_fit_ns - (t0 + TRAIN * STEP_NS))
    diagnostics[5] = 1 if first_fit_ns >= 0 else 0
    diagnostics[6] = 1 if awaiting_market_sync else 0
    diagnostics[7] = pause_timer_wakeups
    diagnostics[8] = pause_decisions
    diagnostics[9] = 0
    diagnostics[10] = 0
    diagnostics[11] = 0

    final = engine.state_values(0)
    book = engine.depth(0)
    final_mid = (book.best_bid + book.best_ask) / 2.0
    final_equity = final.balance + contract_value * final.position * final_mid - final.fee
    max_position = max(max_position, abs(final.position))
    peak_equity = max(peak_equity, final_equity)
    max_drawdown = max(max_drawdown, peak_equity - final_equity)

    raw = (
        sample_count, decisions, attempts, rejects, successes, initial_ok,
        updates[:n_updates], submits, cancels, buy_fills, sell_fills,
        final.num_trades - initial_trade_count, final.position, max_position,
        final.balance, final.fee, final.trading_value, final_mid, final_equity,
        min_equity, max_equity, first_equity, max_drawdown,
        pos_abs_seconds, pos_sq_seconds, at_cap_seconds,
        binance_events, okx_feed_events, order_reply_events, 0,
        0.0, fill_ts_ns[:n_fills], fill_sides[:n_fills],
        t0, (now, fill_observed_ns[:n_fills], fill_exec_price[:n_fills], fill_exec_qty[:n_fills], np.empty((0, 7), np.float64)),
        np.array([0, 0, 0, 0, 0, pause_decisions, 0], dtype=np.int64),
    )
    no_order_stats = np.array([
        tradable_tracked_ns, zero_orders_both_ns, no_cancellable_both_ns,
        sched_pause_tracked_ns, pause_timer_wakeups, pause_decisions,
    ], dtype=np.int64)
    return raw, no_order_stats


# ==============================================================================
# Section 4.6: Fixed-Baseline GLFT Risk-Timing Identification Comparison
# ==============================================================================
def _timestamps_in_sorted_intervals(ts: np.ndarray, intervals_ns: np.ndarray) -> np.ndarray:
    """Fast O(N log M) check whether each timestamp falls in sorted disjoint [start, end)."""
    n = len(ts)
    if n == 0 or len(intervals_ns) == 0:
        return np.zeros(n, dtype=bool)
    starts = intervals_ns[:, 0]
    ends = intervals_ns[:, 1]
    idx = np.searchsorted(starts, ts, side="right") - 1
    valid = idx >= 0
    safe = np.maximum(idx, 0)
    return valid & (ts < ends[safe])


def evaluate_fixed_baseline_risk_timing(
    *,
    glft_fills: dict[str, np.ndarray],
    glft_ann8: dict[str, Any],
    glft_thresholds_8h: dict[str, Any],
    real_pause_intervals_ns: np.ndarray,
    random_schedules_by_seed: dict[int, np.ndarray],
    order_entry_latency_ns: int,
    guard_ns: int,
    horizons: tuple[int, ...] = HORIZONS_8,
) -> dict[str, Any]:
    """Section 4.6: Compare real pause windows vs 10 random pause windows on the SAME fixed `glft` fills."""
    exch_ts = np.asarray(glft_fills["exchange_timestamp_ns"], dtype=np.int64)
    deadlines = exch_ts - int(order_entry_latency_ns) - int(guard_ns)
    n = int(len(exch_ts))
    w = glft_ann8["notional_usdt"]

    real_hit = _timestamps_in_sorted_intervals(deadlines, real_pause_intervals_ns)
    rand_hits = {
        int(s): _timestamps_in_sorted_intervals(deadlines, arr)
        for s, arr in sorted(random_schedules_by_seed.items())
    }

    def _eval_window_mask(hit_mask: np.ndarray) -> dict[str, Any]:
        h_out: dict[str, Any] = {}
        for h in horizons:
            hd = glft_ann8["clocks"]["local"]["horizons"][h]
            ok = hd["clean_fresh"]
            tm = hd["tm_bps"]
            p10 = glft_thresholds_8h["local"][str(h)]["clean_p10_bps"]
            n_ok = int(ok.sum())
            if n_ok == 0:
                h_out[str(h)] = {"evaluated_fills": 0}
                continue
            x = tm[ok]
            ww = w[ok]
            hm = hit_mask[ok]
            norm_tox = x < 0.0
            sev_tox = (x < 0.0) & (x <= p10) if (p10 is not None and math.isfinite(p10)) else np.zeros(n_ok, dtype=bool)
            norm_cm = _confusion_metrics(hm, norm_tox)
            sev_cm = _confusion_metrics(hm, sev_tox)
            # Markout-implied USDT loss on covered fills: sum(notional * tm_bps * 1e-4)
            cov_loss_usdt = float(np.sum(ww[hm] * x[hm] * 1e-4)) if hm.any() else 0.0
            cov_neg_loss_usdt = float(np.sum(ww[hm & norm_tox] * x[hm & norm_tox] * 1e-4)) if np.any(hm & norm_tox) else 0.0
            cov_sev_loss_usdt = float(np.sum(ww[hm & sev_tox] * x[hm & sev_tox] * 1e-4)) if np.any(hm & sev_tox) else 0.0
            tot_neg_loss_usdt = float(np.sum(ww[norm_tox] * x[norm_tox] * 1e-4)) if norm_tox.any() else 0.0
            tot_sev_loss_usdt = float(np.sum(ww[sev_tox] * x[sev_tox] * 1e-4)) if sev_tox.any() else 0.0

            cov_st = fq_stats(x[hm], ww[hm]) if hm.any() else None
            uncov_st = fq_stats(x[~hm], ww[~hm]) if (~hm).any() else None
            h_out[str(h)] = {
                "horizon_ms": h,
                "evaluated_fills": n_ok,
                "covered_fills": int(hm.sum()),
                "covered_fill_fraction": float(hm.mean()),
                "covered_notional_usdt": float(np.sum(ww[hm])) if hm.any() else 0.0,
                "covered_mean_tm_bps": cov_st["mean_bps"] if cov_st else None,
                "covered_worst10_bps": cov_st["worst10_mean_bps"] if cov_st else None,
                "uncovered_mean_tm_bps": uncov_st["mean_bps"] if uncov_st else None,
                "covered_net_markout_usdt": cov_loss_usdt,
                "normal_toxicity": {
                    **norm_cm,
                    "covered_adverse_loss_usdt": cov_neg_loss_usdt,
                    "covered_adverse_loss_share": (cov_neg_loss_usdt / tot_neg_loss_usdt) if tot_neg_loss_usdt != 0.0 else None,
                },
                "severe_toxicity": {
                    **sev_cm,
                    "covered_adverse_loss_usdt": cov_sev_loss_usdt,
                    "covered_adverse_loss_share": (cov_sev_loss_usdt / tot_sev_loss_usdt) if tot_sev_loss_usdt != 0.0 else None,
                },
            }
        return {
            "total_glft_fills": n,
            "covered_all_fills": int(hit_mask.sum()),
            "covered_all_fraction": _safe_ratio(int(hit_mask.sum()), n),
            "horizons": h_out,
        }

    return {
        "total_glft_fills": n,
        "real_pause": _eval_window_mask(real_hit),
        "random_pause_by_seed": {str(s): _eval_window_mask(hm) for s, hm in rand_hits.items()},
    }
