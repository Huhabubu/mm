#!/usr/bin/env python3
"""Section 5.4 BTC Direction-Information Control Experiment Engine & Verifier.

Implements:
1. Causal Frozen Public Signal Sequence builder (exogenous market feed + Binance BBO
   + exact 250ms staleness expiry & 5s basis-grid transition timers + isolation intervals,
   continuous episode IDs splitting on direction flip, SHA-256 content digest).
2. Live `both_1p0` traced runner (mirrors `core_glft_engine.run_core_glft` exactly while
   recording signal transitions and every submit/cancel operation for 7-dimension audit).
3. Frozen-sequence replay engine supporting all Section 5.1 models:
     - `both_1p0_frozen`   (direction_mode=1: real direction, bilateral shift)
     - `reverse_direction` (direction_mode=2: reversed direction, bilateral shift)
     - `random_direction`  (direction_mode=3: per-episode 50/50 PCG64 random sign, seeds 0..9)
     - `symmetric_widen`   (direction_mode=4: directionless outward bid/ask widening)
     - `both_side_pause`   (direction_mode=5: directionless bilateral pause with real latency cancels)
4. 7-dimension mandatory consistency verifier (`verify_live_vs_frozen_consistency`) plus
   cross-check against archived Run 47111165444 `both_1p0` results.
5. Full Section 7 evaluation (Stage 1 Conv A/B, Stage 2 Total Markout 100/500/1000ms,
   frozen daily `glft` p10 severe-toxicity rates, threatened-side fill quality, fee scenarios).

Red-line compliance: NEVER touches converter scripts (`tokyo_l2_bt_stream_convert.py`,
`tokyo_l2_bt_convert.py`, `tokyo_l2_exchange_adapters.py`) or `core_glft_engine.py`.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import math
import time
from typing import Any

import numpy as np
from numba import njit

from hftbacktest import BUY, BUY_EVENT, FILLED, GTX, LIMIT, SELL, ROIVectorMarketDepthBacktest, Recorder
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
from execution_metrics import MIN_REQUOTE_NS, summarize
from fill_quality import model_day
from glft_calibration import (
    STEP_NS,
    TRAIN,
    UPDATE_EVERY_STEPS,
    fit_physical_1tick_poisson,
    fit_recent_arrivals,
    glft_coefficients,
)
from tokyo_l2_research_stages import _fee_scenarios, run_stage1_accounting

NS = 1_000_000_000
BINANCE_FRESH_NS = 250_000_000
RANDOM_SEEDS = (0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
HORIZONS = (100, 500, 1000)

# Event kinds in the frozen public signal transition table
EV_INIT = 0
EV_ACTIVATE = 1
EV_UPDATE = 2
EV_DIR_FLIP = 3
EV_DEACTIVATE = 4
EV_STATUS_CHANGE = 5

# Order operation kinds for 7-dimension consistency trace
OP_SUBMIT_BUY = 1
OP_SUBMIT_SELL = 2
OP_CANCEL_BUY = 3
OP_CANCEL_SELL = 4
OP_ISO_CANCEL_BUY = 5
OP_ISO_CANCEL_SELL = 6

# Direction modes for frozen-sequence replay
DIR_MODE_REAL = 1
DIR_MODE_REVERSE = 2
DIR_MODE_RANDOM = 3
DIR_MODE_SYMMETRIC_WIDEN = 4
DIR_MODE_BOTH_SIDE_PAUSE = 5


@njit
def _quoted_ticks_symmetric_widen(mid, pos, skew, half, bid, ask, beta, abs_shift_ticks, clamp_mode):
    """Directionless symmetric outward widening using unified post-only & anti-self-cross rules."""
    reservation = mid - skew * pos
    base_bid = min(round(reservation - half), bid)
    base_ask = max(round(reservation + half), ask)
    bid_shift = -beta * abs_shift_ticks
    ask_shift = beta * abs_shift_ticks
    if clamp_mode == "unified":
        raw_bid = round(reservation - half + bid_shift)
        raw_ask = round(reservation + half + ask_shift)
        want_bid = min(raw_bid, ask - 1)
        want_ask = max(raw_ask, bid + 1)
        if want_bid >= want_ask:
            if pos > 0:
                want_bid = want_ask - 1
            elif pos < 0:
                want_ask = want_bid + 1
            else:
                center = reservation + (bid_shift + ask_shift) / 2.0
                if abs(center - round(center)) < 1e-10:
                    want_bid = min(round(center) - 1, ask - 1)
                    want_ask = max(round(center) + 1, bid + 1)
                else:
                    lo = math.floor(center)
                    want_bid = min(lo, ask - 1)
                    want_ask = max(lo + 1, bid + 1)
                if want_bid >= want_ask:
                    want_bid = want_ask - 1
    else:
        want_bid = min(round(base_bid + bid_shift), ask - 1)
        want_ask = max(round(base_ask + ask_shift), bid + 1)
    if want_bid >= want_ask:
        raise ValueError("Proposed self-crossed symmetric_widen quote prices")
    return base_bid, base_ask, want_bid, want_ask


@njit
def freeze_public_signal_sequence_numba(
    engine,
    binance_visible_ns,
    binance_mid,
    trade_steps,
    basis_grid_ns,
    basis_values,
    basis_sigmas,
    tick_size,
    quote_tick_mult,
    stop_at_ns,
    forced_start_ns,
    fit_mode,
    cross_timestamp_tie_mode,
    isolation_intervals_ns,
    include_explicit_timers=True,
    max_transitions=2_500_000,
    max_episodes=400_000,
    sigma_threshold=1.645,
    train_steps=TRAIN,
):
    """Build exact causal Frozen Public Signal Sequence strictly from exogenous feeds.

    Includes explicit 250ms staleness expiration (`latest_binance_ns + 250ms + 1ns`)
    and 5s basis-grid switch (`basis_grid_ns[k] + 1ns`) state transitions when
    `include_explicit_timers=True`. Never submits or cancels any order.
    """
    if not np.isfinite(sigma_threshold) or sigma_threshold <= 1.0:
        raise ValueError("sigma_threshold must be finite and > 1.0")
    if train_steps <= 0:
        raise ValueError("train_steps must be positive")
    if engine.elapse(0) != 0:
        raise ValueError("Cannot initialize HBT engine for signal freeze")
    t0 = engine.current_timestamp
    t_stop = t0 + (train_steps + trade_steps) * STEP_NS
    if stop_at_ns > 0:
        if stop_at_ns <= t0 + train_steps * STEP_NS:
            raise ValueError("UTC stopping deadline falls before trading")
        t_stop = min(t_stop, stop_at_ns)

    n_iso = len(isolation_intervals_ns)
    iso_arr = isolation_intervals_ns
    n_grid = len(basis_grid_ns)

    next_sample = t0 + STEP_NS
    sample_count = 0
    idx = 0
    while idx < len(binance_visible_ns) and binance_visible_ns[idx] < t0:
        idx += 1

    grid_ptr = 0
    while grid_ptr < n_grid and basis_grid_ns[grid_ptr] + 1 <= t0:
        grid_ptr += 1

    latest_binance = np.nan
    latest_binance_ns = -1
    last_target_feed_ns = -1
    base_b = np.nan
    base_m = np.nan
    has_base = False
    active_origin = False

    iso_idx = 0
    prev_in_isolation = False

    # Transition table arrays
    seq_ts_ns = np.empty(max_transitions, np.int64)
    seq_event_kind = np.empty(max_transitions, np.int8)
    seq_active = np.empty(max_transitions, np.int8)
    seq_direction = np.empty(max_transitions, np.int8)
    seq_abs_gap_usdt = np.empty(max_transitions, np.float64)
    seq_abs_shift_ticks = np.empty(max_transitions, np.float64)
    seq_episode_id = np.empty(max_transitions, np.int64)
    seq_signal_valid = np.empty(max_transitions, np.int8)
    seq_in_isolation = np.empty(max_transitions, np.int8)
    n_seq = 0

    # Episode summary arrays (1-indexed; index 0 unused)
    ep_dir = np.empty(max_episodes, np.int8)
    ep_start_ns = np.empty(max_episodes, np.int64)
    ep_end_ns = np.empty(max_episodes, np.int64)
    ep_updates = np.empty(max_episodes, np.int64)
    ep_max_abs_gap = np.empty(max_episodes, np.float64)
    ep_max_abs_shift = np.empty(max_episodes, np.float64)
    n_episodes = 0

    # Previous emitted state (for deduplicating seq_* rows)
    cur_active = np.int8(0)
    cur_dir = np.int8(0)
    cur_abs_gap = 0.0
    cur_abs_shift = 0.0
    cur_valid = np.int8(0)
    cur_iso = np.int8(0)
    has_recorded_init = False

    # Real exogenous state machine (NEVER mutated by synthetic pure-timer ticks)
    real_active_state = np.int8(0)
    real_dir_state = np.int8(0)
    real_ep_id = np.int64(0)

    # Counters
    price_updates = trigger_checks = above_trigger = direction_ok = 0
    activated = active_decisions = tie_excluded = 0
    timer_expire_events = 0
    timer_expire_deactivations = 0
    timer_grid_events = 0
    timer_grid_state_changes = 0
    active_ns_total = np.int64(0)
    iso_ns_total = np.int64(0)
    stale_ns_total = np.int64(0)
    evaluable_ns_total = np.int64(0)
    last_live_ts = np.int64(-1)

    now = t0
    while now < t_stop:
        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        while grid_ptr < n_grid and basis_grid_ns[grid_ptr] + 1 <= now:
            grid_ptr += 1

        next_binance = t_stop
        if idx < len(binance_visible_ns):
            next_binance = binance_visible_ns[idx]
        due = min(t_stop, next_sample, next_binance)

        if iso_idx < n_iso:
            if now < iso_arr[iso_idx, 0]:
                due = min(due, iso_arr[iso_idx, 0])
            elif now < iso_arr[iso_idx, 1]:
                due = min(due, iso_arr[iso_idx, 1])

        in_live_window = sample_count > train_steps and (forced_start_ns == 0 or now >= forced_start_ns)
        t_expire = t_stop
        t_grid = t_stop
        if include_explicit_timers and in_live_window:
            if latest_binance_ns >= 0:
                cand_exp = latest_binance_ns + BINANCE_FRESH_NS + 1
                if cand_exp > now and cand_exp < due:
                    t_expire = cand_exp
                    due = cand_exp
            if grid_ptr < n_grid:
                cand_grid = basis_grid_ns[grid_ptr] + 1
                if cand_grid > now and cand_grid <= due:
                    t_grid = cand_grid
                    due = cand_grid

        feed_status = 0
        if due > now:
            feed_status = engine.wait_next_feed(True, due - now)
            if feed_status == 1:
                break
            now = engine.current_timestamp
            if now > due:
                raise ValueError("HBT overshot event deadline in signal freeze")
            if feed_status == 2:
                last_target_feed_ns = now
            elif feed_status != 0:
                raise ValueError("Unexpected HBT event status in signal freeze")

        signal_event = False
        prior_binance = latest_binance
        while idx < len(binance_visible_ns) and binance_visible_ns[idx] <= now:
            latest_binance = binance_mid[idx]
            latest_binance_ns = binance_visible_ns[idx]
            idx += 1
            signal_event = True
        binance_price_change = (
            signal_event and np.isfinite(prior_binance) and latest_binance != prior_binance
        )
        if binance_price_change:
            price_updates += 1

        sample_event = False
        if now >= next_sample:
            if now != next_sample:
                raise ValueError("Sample clock skipped 100ms boundary in signal freeze")
            engine.clear_last_trades(0)
            sample_count += 1
            sample_event = True
            next_sample += STEP_NS

        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
        in_isolation = iso_idx < n_iso and iso_arr[iso_idx, 0] <= now < iso_arr[iso_idx, 1]
        iso_edge_event = in_isolation != prev_in_isolation
        prev_in_isolation = in_isolation

        is_real_exog = (feed_status == 2 or signal_event or sample_event or iso_edge_event)
        is_expire_tick = include_explicit_timers and (now == t_expire)
        is_grid_tick = include_explicit_timers and (now == t_grid)
        is_pure_timer = (not is_real_exog) and (is_expire_tick or is_grid_tick)
        if is_expire_tick:
            timer_expire_events += 1
        if is_grid_tick:
            timer_grid_events += 1

        if sample_count > train_steps and (is_real_exog or is_pure_timer):
            if now >= t_stop:
                continue
            if forced_start_ns > 0 and now < forced_start_ns:
                continue

            # Accumulate time durations in previous state
            if last_live_ts >= 0 and now > last_live_ts:
                dt_ns = now - last_live_ts
                if cur_iso == 1:
                    iso_ns_total += dt_ns
                elif cur_valid == 0:
                    stale_ns_total += dt_ns
                else:
                    evaluable_ns_total += dt_ns
                if cur_active == 1:
                    active_ns_total += dt_ns
            last_live_ts = now

            new_active = np.int8(0)
            new_dir = np.int8(0)
            new_abs_gap = 0.0
            new_abs_shift = 0.0
            new_valid = np.int8(0)
            new_iso = np.int8(1 if in_isolation else 0)

            if in_isolation:
                if is_real_exog:
                    active_origin = False
            else:
                book = engine.depth(0)
                bid, ask = book.best_bid_tick, book.best_ask_tick
                if bid > 0 and ask > bid and ask <= 1_000_000_000:
                    mid = (bid + ask) / (2.0 * quote_tick_mult)
                    binance_is_fresh = (
                        fit_mode == "legacy_half_tick"
                        or (latest_binance_ns >= 0 and 0 <= now - latest_binance_ns <= BINANCE_FRESH_NS)
                    )
                    if not binance_is_fresh:
                        if is_real_exog:
                            active_origin = False
                    if np.isfinite(latest_binance) and binance_is_fresh:
                        gi = np.searchsorted(basis_grid_ns, now, side="left") - 1
                        if gi >= 0 and np.isfinite(basis_values[gi]) and np.isfinite(basis_sigmas[gi]) and basis_sigmas[gi] > 0.0:
                            new_valid = np.int8(1)
                            observed_gap = latest_binance - mid * tick_size * quote_tick_mult - basis_values[gi]
                            historical_sigma = basis_sigmas[gi]
                            (effective_gap, nxt_bb, nxt_bm, nxt_hb, nxt_ao,
                             one_above, one_dominant, one_activated, one_tie) = gate_origin_filter(
                                observed_gap, historical_sigma, latest_binance,
                                mid * tick_size * quote_tick_mult, base_b, base_m, has_base,
                                active_origin, binance_price_change,
                                (same_microsecond_target_feed(last_target_feed_ns, latest_binance_ns)
                                 if cross_timestamp_tie_mode == "microsecond"
                                 else feed_status == 2),
                                sigma_threshold,
                            )
                            if is_real_exog:
                                trigger_checks += 1
                                base_b, base_m, has_base, active_origin = nxt_bb, nxt_bm, nxt_hb, nxt_ao
                                above_trigger += one_above
                                direction_ok += one_dominant
                                activated += one_activated
                                tie_excluded += one_tie
                                if effective_gap != 0.0:
                                    active_decisions += 1
                            if effective_gap != 0.0:
                                new_active = np.int8(1)
                                new_dir = np.int8(1 if effective_gap > 0.0 else -1)
                                new_abs_gap = abs(effective_gap)
                                new_abs_shift = new_abs_gap / (tick_size * quote_tick_mult)
                        else:
                            if is_real_exog:
                                active_origin = False
                else:
                    # Invalid book: hold prior state just as core_glft_engine does `continue`
                    new_active = cur_active
                    new_dir = cur_dir
                    new_abs_gap = cur_abs_gap
                    new_abs_shift = cur_abs_shift
                    new_valid = cur_valid

            # Update continuous episodes ONLY on real exogenous transitions (never on pure read-only timer snapshots)
            ev_kind = np.int8(EV_STATUS_CHANGE)
            if is_real_exog:
                if not has_recorded_init:
                    ev_kind = np.int8(EV_ACTIVATE if new_active == 1 else EV_INIT)
                    if new_active == 1:
                        n_episodes += 1
                        if n_episodes >= max_episodes:
                            raise ValueError("Exceeded max_episodes in signal freeze")
                        real_ep_id = np.int64(n_episodes)
                        ep_dir[real_ep_id] = new_dir
                        ep_start_ns[real_ep_id] = now
                        ep_end_ns[real_ep_id] = now
                        ep_updates[real_ep_id] = 1
                        ep_max_abs_gap[real_ep_id] = new_abs_gap
                        ep_max_abs_shift[real_ep_id] = new_abs_shift
                    else:
                        real_ep_id = np.int64(0)
                elif real_active_state == 0 and new_active == 1:
                    ev_kind = np.int8(EV_ACTIVATE)
                    n_episodes += 1
                    if n_episodes >= max_episodes:
                        raise ValueError("Exceeded max_episodes in signal freeze")
                    real_ep_id = np.int64(n_episodes)
                    ep_dir[real_ep_id] = new_dir
                    ep_start_ns[real_ep_id] = now
                    ep_end_ns[real_ep_id] = now
                    ep_updates[real_ep_id] = 1
                    ep_max_abs_gap[real_ep_id] = new_abs_gap
                    ep_max_abs_shift[real_ep_id] = new_abs_shift
                elif real_active_state == 1 and new_active == 1 and new_dir != real_dir_state:
                    ep_end_ns[real_ep_id] = now
                    ev_kind = np.int8(EV_DIR_FLIP)
                    n_episodes += 1
                    if n_episodes >= max_episodes:
                        raise ValueError("Exceeded max_episodes in signal freeze")
                    real_ep_id = np.int64(n_episodes)
                    ep_dir[real_ep_id] = new_dir
                    ep_start_ns[real_ep_id] = now
                    ep_end_ns[real_ep_id] = now
                    ep_updates[real_ep_id] = 1
                    ep_max_abs_gap[real_ep_id] = new_abs_gap
                    ep_max_abs_shift[real_ep_id] = new_abs_shift
                elif real_active_state == 1 and new_active == 1:
                    ev_kind = np.int8(EV_UPDATE)
                    if new_abs_gap != cur_abs_gap or new_active != cur_active:
                        ep_updates[real_ep_id] += 1
                    if new_abs_gap > ep_max_abs_gap[real_ep_id]:
                        ep_max_abs_gap[real_ep_id] = new_abs_gap
                        ep_max_abs_shift[real_ep_id] = new_abs_shift
                elif real_active_state == 1 and new_active == 0:
                    ep_end_ns[real_ep_id] = now
                    ev_kind = np.int8(EV_DEACTIVATE)
                    real_ep_id = np.int64(0)
                else:
                    ev_kind = np.int8(EV_STATUS_CHANGE)
                    real_ep_id = np.int64(0)
                real_active_state = new_active
                real_dir_state = new_dir
            else:
                # Pure read-only timer snapshot: classify event kind without touching real_ep_id / n_episodes
                if cur_active == 1 and new_active == 0:
                    ev_kind = np.int8(EV_DEACTIVATE)
                elif cur_active == 1 and new_active == 1:
                    ev_kind = np.int8(EV_UPDATE)
                else:
                    ev_kind = np.int8(EV_STATUS_CHANGE)

            state_changed = (
                (not has_recorded_init)
                or (new_active != cur_active)
                or (new_dir != cur_dir)
                or (new_abs_gap != cur_abs_gap)
                or (new_valid != cur_valid)
                or (new_iso != cur_iso)
            )
            if state_changed:
                if is_expire_tick and cur_active == 1 and new_active == 0:
                    timer_expire_deactivations += 1
                if is_grid_tick and has_recorded_init:
                    timer_grid_state_changes += 1
                has_recorded_init = True

                # Coalesce if same timestamp (keep strictly increasing seq_ts_ns)
                if n_seq > 0 and seq_ts_ns[n_seq - 1] == now:
                    write_idx = n_seq - 1
                else:
                    if n_seq >= max_transitions:
                        raise ValueError("Exceeded max_transitions in signal freeze")
                    write_idx = n_seq
                    n_seq += 1

                write_ep_id = real_ep_id if new_active == 1 else np.int64(0)
                seq_ts_ns[write_idx] = now
                seq_event_kind[write_idx] = ev_kind
                seq_active[write_idx] = new_active
                seq_direction[write_idx] = new_dir
                seq_abs_gap_usdt[write_idx] = new_abs_gap
                seq_abs_shift_ticks[write_idx] = new_abs_shift
                seq_episode_id[write_idx] = write_ep_id
                seq_signal_valid[write_idx] = new_valid
                seq_in_isolation[write_idx] = new_iso

                cur_active = new_active
                cur_dir = new_dir
                cur_abs_gap = new_abs_gap
                cur_abs_shift = new_abs_shift
                cur_valid = new_valid
                cur_iso = new_iso

    # Close trailing active episode at t_stop / now
    if real_active_state == 1 and real_ep_id > 0:
        ep_end_ns[real_ep_id] = now
    if last_live_ts >= 0 and now > last_live_ts:
        dt_ns = now - last_live_ts
        if cur_iso == 1:
            iso_ns_total += dt_ns
        elif cur_valid == 0:
            stale_ns_total += dt_ns
        else:
            evaluable_ns_total += dt_ns
        if cur_active == 1:
            active_ns_total += dt_ns

    counters = np.array([
        price_updates, trigger_checks, above_trigger, direction_ok,
        activated, active_decisions, tie_excluded,
        timer_expire_events, timer_expire_deactivations,
        timer_grid_events, timer_grid_state_changes,
        active_ns_total, evaluable_ns_total, iso_ns_total, stale_ns_total,
    ], dtype=np.int64)

    return (
        seq_ts_ns[:n_seq],
        seq_event_kind[:n_seq],
        seq_active[:n_seq],
        seq_direction[:n_seq],
        seq_abs_gap_usdt[:n_seq],
        seq_abs_shift_ticks[:n_seq],
        seq_episode_id[:n_seq],
        seq_signal_valid[:n_seq],
        seq_in_isolation[:n_seq],
        ep_dir[1:n_episodes + 1],
        ep_start_ns[1:n_episodes + 1],
        ep_end_ns[1:n_episodes + 1],
        ep_updates[1:n_episodes + 1],
        ep_max_abs_gap[1:n_episodes + 1],
        ep_max_abs_shift[1:n_episodes + 1],
        counters,
        t0,
        now,
    )


@njit
def run_live_both_1p0_traced_numba(
    engine,
    binance_visible_ns,
    binance_mid,
    trade_steps,
    beta,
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
    min_requote_ns,
    fit_mode,
    wait_book_after_fill,
    post_only_clamp_mode,
    cap_depth_at_visible_levels,
    forced_start_ns,
    gate_book_local_ns,
    gate_book_exchange_ns,
    depth_is_20_level_snapshot,
    diagnostics,
    quote_tick_mult,
    cross_timestamp_tie_mode,
    isolation_intervals_ns,
    isolation_stats,
    max_ops_trace=3_000_000,
    max_sig_trace=2_500_000,
):
    """Exact mirror of `core_glft_engine.run_core_glft` (quote_mode=1, beta=1.0) with full op & signal trace."""
    if engine.elapse(0) != 0:
        raise ValueError("Cannot initialize market replay")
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
    depth_cap_checks = depth_cap_changed = depth_cap_insufficient = 0
    depth_cap_changed_bid = depth_cap_changed_ask = 0
    resting_bid_ns = resting_ask_ns = 0
    last_resting_check_ns = t0
    prior_bid_resting = prior_ask_resting = False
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

    fill_limit = min(max(2 * (trade_steps * STEP_NS // max(1_000_000, min_requote_ns)) + 10, 100), 100_000)
    fill_ts_ns = np.empty(fill_limit, np.int64)
    fill_sides = np.empty(fill_limit, np.int64)
    fill_observed_ns = np.empty(fill_limit, np.int64)
    fill_exec_price = np.empty(fill_limit, np.float64)
    fill_exec_qty = np.empty(fill_limit, np.float64)
    n_fills = 0

    # Full op trace
    tr_op_ts = np.empty(max_ops_trace, np.int64)
    tr_op_kind = np.empty(max_ops_trace, np.int8)
    tr_op_oid = np.empty(max_ops_trace, np.int64)
    tr_op_px = np.empty(max_ops_trace, np.int64)
    n_op_tr = 0

    # Full signal-transition trace observed inside live decision loop
    tr_sig_ts = np.empty(max_sig_trace, np.int64)
    tr_sig_active = np.empty(max_sig_trace, np.int8)
    tr_sig_dir = np.empty(max_sig_trace, np.int8)
    tr_sig_shift = np.empty(max_sig_trace, np.float64)
    tr_sig_feed_status = np.empty(max_sig_trace, np.int8)
    n_sig_tr = 0
    prev_sig_recorded = False
    prev_sig_act = np.int8(0)
    prev_sig_dir = np.int8(0)
    prev_sig_shift = 0.0

    iso_idx = 0
    prev_in_isolation = False
    iso_live_entered = False
    iso_intervals_entered = 0
    iso_decisions = 0
    iso_cancels_issued = 0
    iso_submits_blocked = 0
    iso_resting_orders_at_entry = 0
    iso_fills_during = 0

    now = t0
    while now < t_stop:
        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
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

        feed_status = 0
        if due > now:
            feed_status = engine.wait_next_feed(True, due - now)
            if feed_status == 1:
                break
            now = engine.current_timestamp
            if now > due:
                raise ValueError("HBT overshot event deadline")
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
            last_resting_check_ns = now
            current_bid_resting = current_ask_resting = False
            view = engine.orders(0).values()
            while view.has_next():
                current_order = view.get()
                if current_order.cancellable:
                    if current_order.side == BUY:
                        current_bid_resting = True
                    elif current_order.side == SELL:
                        current_ask_resting = True
            prior_bid_resting = current_bid_resting
            prior_ask_resting = current_ask_resting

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

        sample_event = False
        if now >= next_sample:
            if now != next_sample:
                raise ValueError("Sample clock skipped an exact 100ms boundary")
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
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = fit_recent_arrivals(arrivals, changes)
                else:
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = fit_physical_1tick_poisson(
                        bid_arrivals, ask_arrivals, changes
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

        if sample_count > TRAIN and (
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
                    if order.side == BUY:
                        buy_fills += 1
                    else:
                        sell_fills += 1
                    if n_iso > 0:
                        for jj in range(n_iso):
                            if ((iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                                    or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])):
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
                active_origin = False
                # Record signal deactivation into trace if active changed
                if (not prev_sig_recorded) or prev_sig_act != 0 or prev_sig_dir != 0 or prev_sig_shift != 0.0:
                    if n_sig_tr >= max_sig_trace:
                        raise ValueError("Exceeded max_sig_trace")
                    tr_sig_ts[n_sig_tr] = now
                    tr_sig_active[n_sig_tr] = 0
                    tr_sig_dir[n_sig_tr] = 0
                    tr_sig_shift[n_sig_tr] = 0.0
                    tr_sig_feed_status[n_sig_tr] = feed_status
                    n_sig_tr += 1
                    prev_sig_recorded = True
                    prev_sig_act = np.int8(0)
                    prev_sig_dir = np.int8(0)
                    prev_sig_shift = 0.0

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
                        if n_op_tr >= max_ops_trace:
                            raise ValueError("Exceeded max_ops_trace")
                        tr_op_ts[n_op_tr] = now
                        tr_op_kind[n_op_tr] = OP_ISO_CANCEL_BUY
                        tr_op_oid[n_op_tr] = order.order_id
                        tr_op_px[n_op_tr] = order.price_tick
                        n_op_tr += 1
                        bid_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                    elif order.side == SELL and order.cancellable and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if n_op_tr >= max_ops_trace:
                            raise ValueError("Exceeded max_ops_trace")
                        tr_op_ts[n_op_tr] = now
                        tr_op_kind[n_op_tr] = OP_ISO_CANCEL_SELL
                        tr_op_oid[n_op_tr] = order.order_id
                        tr_op_px[n_op_tr] = order.price_tick
                        n_op_tr += 1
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

            shift_ticks = 0.0
            binance_is_fresh = (
                fit_mode == "legacy_half_tick"
                or (latest_binance_ns >= 0 and 0 <= now - latest_binance_ns <= BINANCE_FRESH_NS)
            )
            if not binance_is_fresh:
                active_origin = False
            if beta > 0.0 and np.isfinite(latest_binance) and binance_is_fresh:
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
                         if cross_timestamp_tie_mode == "microsecond"
                         else feed_status == 2),
                    )
                    above_trigger += one_above
                    direction_ok += one_dominant
                    activated += one_activated
                    tie_excluded += one_tie
                    if effective_gap != 0.0:
                        shift_ticks = effective_gap / (tick_size * quote_tick_mult)
                        active_decisions += 1
                else:
                    active_origin = False

            cur_act = np.int8(1 if shift_ticks != 0.0 else 0)
            cur_d = np.int8(1 if shift_ticks > 0.0 else (-1 if shift_ticks < 0.0 else 0))
            if (not prev_sig_recorded) or cur_act != prev_sig_act or cur_d != prev_sig_dir or shift_ticks != prev_sig_shift:
                if n_sig_tr >= max_sig_trace:
                    raise ValueError("Exceeded max_sig_trace")
                tr_sig_ts[n_sig_tr] = now
                tr_sig_active[n_sig_tr] = cur_act
                tr_sig_dir[n_sig_tr] = cur_d
                tr_sig_shift[n_sig_tr] = shift_ticks
                tr_sig_feed_status[n_sig_tr] = feed_status
                n_sig_tr += 1
                prev_sig_recorded = True
                prev_sig_act = cur_act
                prev_sig_dir = cur_d
                prev_sig_shift = shift_ticks

            base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                mid, pos, skew, half, bid, ask, beta, shift_ticks, 1, post_only_clamp_mode
            )
            pause_buy = False
            pause_sell = False
            if cap_depth_at_visible_levels:
                depth_cap_checks += 1
                edge_bid = last_visible_bid_tick(book.bid_depth, book.roi_lb_tick, bid, 20)
                edge_ask = last_visible_ask_tick(book.ask_depth, book.roi_lb_tick, book.roi_ub_tick, ask, 20)
                if edge_bid < 0 or edge_ask < 0:
                    depth_cap_insufficient += 1
                    pause_buy = True
                    pause_sell = True
                else:
                    prior_want_bid = want_bid
                    prior_want_ask = want_ask
                    want_bid, want_ask = cap_quotes_to_visible_depth(want_bid, want_ask, edge_bid, edge_ask, bid, ask)
                    if want_bid != prior_want_bid:
                        depth_cap_changed_bid += 1
                    if want_ask != prior_want_ask:
                        depth_cap_changed_ask += 1
                    if want_bid != prior_want_bid or want_ask != prior_want_ask:
                        depth_cap_changed += 1
            if want_bid >= want_ask:
                raise ValueError("Proposed self-crossed quote prices")

            has_bid = has_ask = False
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.side == BUY:
                    has_bid = True
                    if order.cancellable and (pause_buy or order.price_tick != want_bid) and now - bid_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if n_op_tr >= max_ops_trace:
                            raise ValueError("Exceeded max_ops_trace")
                        tr_op_ts[n_op_tr] = now
                        tr_op_kind[n_op_tr] = OP_CANCEL_BUY
                        tr_op_oid[n_op_tr] = order.order_id
                        tr_op_px[n_op_tr] = order.price_tick
                        n_op_tr += 1
                        bid_action = now
                        cancels += 1
                elif order.side == SELL:
                    has_ask = True
                    if order.cancellable and (pause_sell or order.price_tick != want_ask) and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if n_op_tr >= max_ops_trace:
                            raise ValueError("Exceeded max_ops_trace")
                        tr_op_ts[n_op_tr] = now
                        tr_op_kind[n_op_tr] = OP_CANCEL_SELL
                        tr_op_oid[n_op_tr] = order.order_id
                        tr_op_px[n_op_tr] = order.price_tick
                        n_op_tr += 1
                        ask_action = now
                        cancels += 1
            if (not pause_buy and not awaiting_market_sync and not has_bid
                    and pos + order_qty <= position_cap + 1e-9 and now - bid_action >= min_requote_ns):
                oid = int(want_bid) * 2
                engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                if n_op_tr >= max_ops_trace:
                    raise ValueError("Exceeded max_ops_trace")
                tr_op_ts[n_op_tr] = now
                tr_op_kind[n_op_tr] = OP_SUBMIT_BUY
                tr_op_oid[n_op_tr] = oid
                tr_op_px[n_op_tr] = want_bid
                n_op_tr += 1
                bid_action = now
                submits += 1
            if (not pause_sell and not awaiting_market_sync and not has_ask
                    and pos - order_qty >= -position_cap - 1e-9 and now - ask_action >= min_requote_ns):
                oid = int(want_ask) * 2 + 1
                engine.submit_sell_order(0, oid, want_ask * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                if n_op_tr >= max_ops_trace:
                    raise ValueError("Exceeded max_ops_trace")
                tr_op_ts[n_op_tr] = now
                tr_op_kind[n_op_tr] = OP_SUBMIT_SELL
                tr_op_oid[n_op_tr] = oid
                tr_op_px[n_op_tr] = want_ask
                n_op_tr += 1
                ask_action = now
                submits += 1
            decisions += 1

    # Trailing fills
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
            if n_iso > 0:
                for jj in range(n_iso):
                    if ((iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                            or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])):
                        iso_fills_during += 1
                        break

    isolation_stats[0] = iso_intervals_entered
    isolation_stats[1] = iso_decisions
    isolation_stats[2] = iso_cancels_issued
    isolation_stats[3] = iso_submits_blocked
    isolation_stats[4] = iso_resting_orders_at_entry
    isolation_stats[5] = iso_fills_during

    begin = max(t0 + TRAIN * STEP_NS, forced_start_ns) if forced_start_ns > 0 else t0 + TRAIN * STEP_NS
    duration = max(1, now - begin)
    diagnostics[0] = max_ops
    diagnostics[1] = resting_bid_ns / duration
    diagnostics[2] = resting_ask_ns / duration
    diagnostics[3] = (first_fit_ns - t0) if first_fit_ns >= 0 else -1
    diagnostics[4] = max(0, first_fit_ns - (t0 + TRAIN * STEP_NS))
    diagnostics[5] = 1 if first_fit_ns >= 0 else 0
    diagnostics[6] = 1 if awaiting_market_sync else 0
    diagnostics[7] = depth_cap_checks
    diagnostics[8] = depth_cap_changed
    diagnostics[9] = depth_cap_insufficient
    diagnostics[10] = depth_cap_changed_bid + depth_cap_changed_ask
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
        t0, (now, fill_observed_ns[:n_fills], fill_exec_price[:n_fills], fill_exec_qty[:n_fills], np.empty((0, 7), np.float64)),
        np.array([price_updates, trigger_checks, above_trigger, direction_ok, activated, active_decisions, tie_excluded], dtype=np.int64),
    )
    traces = (
        tr_op_ts[:n_op_tr], tr_op_kind[:n_op_tr], tr_op_oid[:n_op_tr], tr_op_px[:n_op_tr],
        tr_sig_ts[:n_sig_tr], tr_sig_active[:n_sig_tr], tr_sig_dir[:n_sig_tr], tr_sig_shift[:n_sig_tr], tr_sig_feed_status[:n_sig_tr],
    )
    return raw, traces


@njit
def run_frozen_signal_glft_numba(
    engine,
    binance_visible_ns,
    seq_ts_ns,
    seq_active,
    seq_direction,
    seq_abs_shift_ticks,
    seq_episode_id,
    direction_mode,
    ep_random_sign,
    trade_steps,
    beta,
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
    record_traces=False,
    max_ops_trace=3_000_000,
    max_sig_trace=2_500_000,
):
    """Execute a Section 5.4 model strictly from the Frozen Public Signal Sequence.

    Never reads Binance prices, basis grids, or `gate_origin_filter`.
    Reads the frozen sequence causally as-of `now` (`seq_ts_ns[ptr] <= now`).
    """
    if engine.elapse(0) != 0:
        raise ValueError("Cannot initialize market replay")
    t0 = engine.current_timestamp
    t_stop = t0 + (TRAIN + trade_steps) * STEP_NS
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
    depth_cap_checks = depth_cap_changed = depth_cap_insufficient = 0
    depth_cap_changed_bid = depth_cap_changed_ask = 0
    resting_bid_ns = resting_ask_ns = 0
    last_resting_check_ns = t0
    prior_bid_resting = prior_ask_resting = False
    submits = cancels = buy_fills = sell_fills = decisions = 0
    okx_feed_events = order_reply_events = binance_events = 0
    active_decisions = 0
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

    op_cap = max_ops_trace if record_traces else 1
    sig_cap = max_sig_trace if record_traces else 1
    tr_op_ts = np.empty(op_cap, np.int64)
    tr_op_kind = np.empty(op_cap, np.int8)
    tr_op_oid = np.empty(op_cap, np.int64)
    tr_op_px = np.empty(op_cap, np.int64)
    n_op_tr = 0

    tr_sig_ts = np.empty(sig_cap, np.int64)
    tr_sig_active = np.empty(sig_cap, np.int8)
    tr_sig_dir = np.empty(sig_cap, np.int8)
    tr_sig_shift = np.empty(sig_cap, np.float64)
    tr_sig_feed_status = np.empty(sig_cap, np.int8)
    n_sig_tr = 0
    prev_sig_recorded = False
    prev_sig_act = np.int8(0)
    prev_sig_dir = np.int8(0)
    prev_sig_shift = 0.0

    iso_idx = 0
    prev_in_isolation = False
    iso_live_entered = False
    iso_intervals_entered = 0
    iso_decisions = 0
    iso_cancels_issued = 0
    iso_submits_blocked = 0
    iso_resting_orders_at_entry = 0
    iso_fills_during = 0

    now = t0
    while now < t_stop:
        while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
            iso_idx += 1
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

        feed_status = 0
        if due > now:
            feed_status = engine.wait_next_feed(True, due - now)
            if feed_status == 1:
                break
            now = engine.current_timestamp
            if now > due:
                raise ValueError("HBT overshot event deadline")
            if feed_status == 2:
                okx_feed_events += 1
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
            last_resting_check_ns = now
            current_bid_resting = current_ask_resting = False
            view = engine.orders(0).values()
            while view.has_next():
                current_order = view.get()
                if current_order.cancellable:
                    if current_order.side == BUY:
                        current_bid_resting = True
                    elif current_order.side == SELL:
                        current_ask_resting = True
            prior_bid_resting = current_bid_resting
            prior_ask_resting = current_ask_resting

        if wait_book_after_fill:
            while book_idx < len(book_locals) and book_locals[book_idx] <= now:
                if awaiting_market_sync and book_update_unlocks(
                    last_fill_exchange_ns, last_fill_observed_ns,
                    book_exchanges[book_idx], book_locals[book_idx],
                ):
                    awaiting_market_sync = False
                book_idx += 1

        # Public timestamp clock only (zero price info consumed here)
        signal_event = False
        while idx < len(binance_visible_ns) and binance_visible_ns[idx] <= now:
            binance_events += 1
            idx += 1
            signal_event = True

        # Advance frozen public signal sequence pointer strictly causally (<= now)
        while seq_ptr + 1 < n_seq and seq_ts_ns[seq_ptr + 1] <= now:
            seq_ptr += 1

        sample_event = False
        if now >= next_sample:
            if now != next_sample:
                raise ValueError("Sample clock skipped an exact 100ms boundary")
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
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = fit_recent_arrivals(arrivals, changes)
                else:
                    valid, new_a, new_k, new_sigma, fit_levels, crossed, extreme = fit_physical_1tick_poisson(
                        bid_arrivals, ask_arrivals, changes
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

        if sample_count > TRAIN and (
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
                    if order.side == BUY:
                        buy_fills += 1
                    else:
                        sell_fills += 1
                    if n_iso > 0:
                        for jj in range(n_iso):
                            if ((iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                                    or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])):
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
                if record_traces and ((not prev_sig_recorded) or prev_sig_act != 0 or prev_sig_dir != 0 or prev_sig_shift != 0.0):
                    if n_sig_tr >= max_sig_trace:
                        raise ValueError("Exceeded max_sig_trace")
                    tr_sig_ts[n_sig_tr] = now
                    tr_sig_active[n_sig_tr] = 0
                    tr_sig_dir[n_sig_tr] = 0
                    tr_sig_shift[n_sig_tr] = 0.0
                    tr_sig_feed_status[n_sig_tr] = feed_status
                    n_sig_tr += 1
                    prev_sig_recorded = True
                    prev_sig_act = np.int8(0)
                    prev_sig_dir = np.int8(0)
                    prev_sig_shift = 0.0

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
                        if record_traces:
                            if n_op_tr >= max_ops_trace:
                                raise ValueError("Exceeded max_ops_trace")
                            tr_op_ts[n_op_tr] = now
                            tr_op_kind[n_op_tr] = OP_ISO_CANCEL_BUY
                            tr_op_oid[n_op_tr] = order.order_id
                            tr_op_px[n_op_tr] = order.price_tick
                            n_op_tr += 1
                        bid_action = now
                        cancels += 1
                        iso_cancels_issued += 1
                    elif order.side == SELL and order.cancellable and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if record_traces:
                            if n_op_tr >= max_ops_trace:
                                raise ValueError("Exceeded max_ops_trace")
                            tr_op_ts[n_op_tr] = now
                            tr_op_kind[n_op_tr] = OP_ISO_CANCEL_SELL
                            tr_op_oid[n_op_tr] = order.order_id
                            tr_op_px[n_op_tr] = order.price_tick
                            n_op_tr += 1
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

            sig_act = np.int8(0)
            sig_d = np.int8(0)
            abs_shift = 0.0
            ep_id = np.int64(0)
            if seq_ptr >= 0 and seq_active[seq_ptr] == 1:
                sig_act = np.int8(1)
                sig_d = seq_direction[seq_ptr]
                abs_shift = seq_abs_shift_ticks[seq_ptr]
                ep_id = seq_episode_id[seq_ptr]
                active_decisions += 1

            eff_shift = 0.0
            eff_dir = np.int8(0)
            pause_buy = False
            pause_sell = False

            if direction_mode == DIR_MODE_REAL:
                if sig_act == 1:
                    eff_dir = sig_d
                    eff_shift = float(sig_d) * abs_shift
                base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                    mid, pos, skew, half, bid, ask, beta, eff_shift, 1, post_only_clamp_mode
                )
            elif direction_mode == DIR_MODE_REVERSE:
                if sig_act == 1:
                    eff_dir = np.int8(-sig_d)
                    eff_shift = float(-sig_d) * abs_shift
                base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                    mid, pos, skew, half, bid, ask, beta, eff_shift, 1, post_only_clamp_mode
                )
            elif direction_mode == DIR_MODE_RANDOM:
                if sig_act == 1:
                    rs = ep_random_sign[ep_id]
                    eff_dir = rs
                    eff_shift = float(rs) * abs_shift
                base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                    mid, pos, skew, half, bid, ask, beta, eff_shift, 1, post_only_clamp_mode
                )
            elif direction_mode == DIR_MODE_SYMMETRIC_WIDEN:
                if sig_act == 1:
                    base_bid, base_ask, want_bid, want_ask = _quoted_ticks_symmetric_widen(
                        mid, pos, skew, half, bid, ask, beta, abs_shift, post_only_clamp_mode
                    )
                else:
                    base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                        mid, pos, skew, half, bid, ask, beta, 0.0, 0, post_only_clamp_mode
                    )
            elif direction_mode == DIR_MODE_BOTH_SIDE_PAUSE:
                base_bid, base_ask, want_bid, want_ask = quoted_ticks(
                    mid, pos, skew, half, bid, ask, beta, 0.0, 0, post_only_clamp_mode
                )
                if sig_act == 1:
                    pause_buy = True
                    pause_sell = True
            else:
                raise ValueError("Unknown direction_mode")

            if record_traces:
                if (not prev_sig_recorded) or sig_act != prev_sig_act or eff_dir != prev_sig_dir or eff_shift != prev_sig_shift:
                    if n_sig_tr >= max_sig_trace:
                        raise ValueError("Exceeded max_sig_trace")
                    tr_sig_ts[n_sig_tr] = now
                    tr_sig_active[n_sig_tr] = sig_act
                    tr_sig_dir[n_sig_tr] = eff_dir
                    tr_sig_shift[n_sig_tr] = eff_shift
                    tr_sig_feed_status[n_sig_tr] = feed_status
                    n_sig_tr += 1
                    prev_sig_recorded = True
                    prev_sig_act = sig_act
                    prev_sig_dir = eff_dir
                    prev_sig_shift = eff_shift

            if cap_depth_at_visible_levels:
                depth_cap_checks += 1
                edge_bid = last_visible_bid_tick(book.bid_depth, book.roi_lb_tick, bid, 20)
                edge_ask = last_visible_ask_tick(book.ask_depth, book.roi_lb_tick, book.roi_ub_tick, ask, 20)
                if edge_bid < 0 or edge_ask < 0:
                    depth_cap_insufficient += 1
                    pause_buy = True
                    pause_sell = True
                else:
                    prior_want_bid = want_bid
                    prior_want_ask = want_ask
                    want_bid, want_ask = cap_quotes_to_visible_depth(want_bid, want_ask, edge_bid, edge_ask, bid, ask)
                    if want_bid != prior_want_bid:
                        depth_cap_changed_bid += 1
                    if want_ask != prior_want_ask:
                        depth_cap_changed_ask += 1
                    if want_bid != prior_want_bid or want_ask != prior_want_ask:
                        depth_cap_changed += 1
            if want_bid >= want_ask:
                raise ValueError("Proposed self-crossed quote prices")

            has_bid = has_ask = False
            orders = engine.orders(0)
            it = orders.values()
            while it.has_next():
                order = it.get()
                if order.side == BUY:
                    has_bid = True
                    if order.cancellable and (pause_buy or order.price_tick != want_bid) and now - bid_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if record_traces:
                            if n_op_tr >= max_ops_trace:
                                raise ValueError("Exceeded max_ops_trace")
                            tr_op_ts[n_op_tr] = now
                            tr_op_kind[n_op_tr] = OP_CANCEL_BUY
                            tr_op_oid[n_op_tr] = order.order_id
                            tr_op_px[n_op_tr] = order.price_tick
                            n_op_tr += 1
                        bid_action = now
                        cancels += 1
                elif order.side == SELL:
                    has_ask = True
                    if order.cancellable and (pause_sell or order.price_tick != want_ask) and now - ask_action >= min_requote_ns:
                        engine.cancel(0, order.order_id, False)
                        op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                        if record_traces:
                            if n_op_tr >= max_ops_trace:
                                raise ValueError("Exceeded max_ops_trace")
                            tr_op_ts[n_op_tr] = now
                            tr_op_kind[n_op_tr] = OP_CANCEL_SELL
                            tr_op_oid[n_op_tr] = order.order_id
                            tr_op_px[n_op_tr] = order.price_tick
                            n_op_tr += 1
                        ask_action = now
                        cancels += 1
            if (not pause_buy and not awaiting_market_sync and not has_bid
                    and pos + order_qty <= position_cap + 1e-9 and now - bid_action >= min_requote_ns):
                oid = int(want_bid) * 2
                engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                if record_traces:
                    if n_op_tr >= max_ops_trace:
                        raise ValueError("Exceeded max_ops_trace")
                    tr_op_ts[n_op_tr] = now
                    tr_op_kind[n_op_tr] = OP_SUBMIT_BUY
                    tr_op_oid[n_op_tr] = oid
                    tr_op_px[n_op_tr] = want_bid
                    n_op_tr += 1
                bid_action = now
                submits += 1
            if (not pause_sell and not awaiting_market_sync and not has_ask
                    and pos - order_qty >= -position_cap - 1e-9 and now - ask_action >= min_requote_ns):
                oid = int(want_ask) * 2 + 1
                engine.submit_sell_order(0, oid, want_ask * tick_size, order_qty, GTX, LIMIT, False)
                op_head, op_tail, max_ops = note_order_operation(op_times, op_head, op_tail, now, max_ops)
                if record_traces:
                    if n_op_tr >= max_ops_trace:
                        raise ValueError("Exceeded max_ops_trace")
                    tr_op_ts[n_op_tr] = now
                    tr_op_kind[n_op_tr] = OP_SUBMIT_SELL
                    tr_op_oid[n_op_tr] = oid
                    tr_op_px[n_op_tr] = want_ask
                    n_op_tr += 1
                ask_action = now
                submits += 1
            decisions += 1

    # Trailing fills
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
            if n_iso > 0:
                for jj in range(n_iso):
                    if ((iso_arr[jj, 0] <= order.exch_timestamp < iso_arr[jj, 1])
                            or (iso_arr[jj, 0] <= now < iso_arr[jj, 1])):
                        iso_fills_during += 1
                        break

    isolation_stats[0] = iso_intervals_entered
    isolation_stats[1] = iso_decisions
    isolation_stats[2] = iso_cancels_issued
    isolation_stats[3] = iso_submits_blocked
    isolation_stats[4] = iso_resting_orders_at_entry
    isolation_stats[5] = iso_fills_during

    begin = max(t0 + TRAIN * STEP_NS, forced_start_ns) if forced_start_ns > 0 else t0 + TRAIN * STEP_NS
    duration = max(1, now - begin)
    diagnostics[0] = max_ops
    diagnostics[1] = resting_bid_ns / duration
    diagnostics[2] = resting_ask_ns / duration
    diagnostics[3] = (first_fit_ns - t0) if first_fit_ns >= 0 else -1
    diagnostics[4] = max(0, first_fit_ns - (t0 + TRAIN * STEP_NS))
    diagnostics[5] = 1 if first_fit_ns >= 0 else 0
    diagnostics[6] = 1 if awaiting_market_sync else 0
    diagnostics[7] = depth_cap_checks
    diagnostics[8] = depth_cap_changed
    diagnostics[9] = depth_cap_insufficient
    diagnostics[10] = depth_cap_changed_bid + depth_cap_changed_ask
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
        np.array([0, 0, 0, 0, 0, active_decisions, 0], dtype=np.int64),
    )
    traces = (
        tr_op_ts[:n_op_tr], tr_op_kind[:n_op_tr], tr_op_oid[:n_op_tr], tr_op_px[:n_op_tr],
        tr_sig_ts[:n_sig_tr], tr_sig_active[:n_sig_tr], tr_sig_dir[:n_sig_tr], tr_sig_shift[:n_sig_tr], tr_sig_feed_status[:n_sig_tr],
    )
    return raw, traces


# ------------------------------------------------------------------ Helpers

def draw_random_episode_signs(n_episodes: int, seed: int) -> tuple[np.ndarray, dict[str, Any]]:
    """Pre-draw deterministic 50/50 random signs per continuous episode using PCG64."""
    rng = np.random.Generator(np.random.PCG64(int(seed)))
    signs = np.zeros(n_episodes + 1, dtype=np.int8)
    if n_episodes > 0:
        drawn = rng.choice(np.array([-1, 1], dtype=np.int8), size=n_episodes)
        signs[1:] = drawn
    else:
        drawn = np.empty(0, dtype=np.int8)
    digest = hashlib.sha256(drawn.tobytes()).hexdigest()
    meta = {
        "rng": "numpy.random.PCG64",
        "seed": int(seed),
        "n_episodes": int(n_episodes),
        "positive_episodes": int(np.sum(drawn == 1)),
        "negative_episodes": int(np.sum(drawn == -1)),
        "positive_fraction": float(np.mean(drawn == 1)) if n_episodes > 0 else None,
        "signs_sha256": digest,
    }
    return signs, meta


def summarize_frozen_signal_sequence(frozen: tuple[Any, ...], date_utc: str, symbol: str) -> dict[str, Any]:
    """Compute SHA-256 content digest and detailed summary of the frozen public signal sequence."""
    (
        seq_ts_ns, seq_event_kind, seq_active, seq_direction,
        seq_abs_gap_usdt, seq_abs_shift_ticks, seq_episode_id,
        seq_signal_valid, seq_in_isolation,
        ep_dir, ep_start_ns, ep_end_ns, ep_updates, ep_max_abs_gap, ep_max_abs_shift,
        counters, t0, t_end,
    ) = frozen

    # Strict causality & monotonicity assertions
    if len(seq_ts_ns) > 1 and np.any(np.diff(seq_ts_ns) <= 0):
        raise ValueError(f"Frozen signal sequence timestamps are not strictly increasing on {date_utc}")
    if len(ep_start_ns) > 0 and np.any(ep_end_ns < ep_start_ns):
        raise ValueError(f"Frozen signal episode has end < start on {date_utc}")

    h = hashlib.sha256()
    for arr in (
        seq_ts_ns, seq_event_kind, seq_active, seq_direction,
        seq_abs_gap_usdt, seq_abs_shift_ticks, seq_episode_id,
        seq_signal_valid, seq_in_isolation,
    ):
        h.update(np.ascontiguousarray(arr).tobytes())
    seq_sha256 = h.hexdigest()

    n_ep = int(len(ep_dir))
    ep_dur_ms = (ep_end_ns - ep_start_ns).astype(np.float64) / 1e6 if n_ep else np.empty(0)
    active_s = float(counters[11]) / 1e9
    eval_s = float(counters[12]) / 1e9
    iso_s = float(counters[13]) / 1e9
    stale_s = float(counters[14]) / 1e9

    def _q(x: np.ndarray) -> dict[str, float | None]:
        if len(x) == 0:
            return {"mean": None, "p50": None, "p90": None, "p99": None, "max": None}
        return {
            "mean": float(np.mean(x)),
            "p50": float(np.quantile(x, 0.50)),
            "p90": float(np.quantile(x, 0.90)),
            "p99": float(np.quantile(x, 0.99)),
            "max": float(np.max(x)),
        }

    return {
        "schema": "btc_frozen_public_signal_sequence_v1",
        "date_utc": date_utc,
        "symbol": symbol,
        "sequence_sha256": seq_sha256,
        "t0_ns": int(t0),
        "t_end_ns": int(t_end),
        "first_seq_ts_ns": int(seq_ts_ns[0]) if len(seq_ts_ns) else None,
        "last_seq_ts_ns": int(seq_ts_ns[-1]) if len(seq_ts_ns) else None,
        "total_transitions": int(len(seq_ts_ns)),
        "event_kind_counts": {
            "init": int(np.sum(seq_event_kind == EV_INIT)),
            "activate": int(np.sum(seq_event_kind == EV_ACTIVATE)),
            "update": int(np.sum(seq_event_kind == EV_UPDATE)),
            "direction_flip_new_episode": int(np.sum(seq_event_kind == EV_DIR_FLIP)),
            "deactivate": int(np.sum(seq_event_kind == EV_DEACTIVATE)),
            "status_change": int(np.sum(seq_event_kind == EV_STATUS_CHANGE)),
        },
        "episodes": {
            "total_continuous_episodes": n_ep,
            "positive_episodes": int(np.sum(ep_dir == 1)),
            "negative_episodes": int(np.sum(ep_dir == -1)),
            "duration_ms": _q(ep_dur_ms),
            "updates_per_episode": _q(ep_updates.astype(np.float64)),
            "max_abs_gap_usdt": _q(ep_max_abs_gap),
            "max_abs_shift_ticks": _q(ep_max_abs_shift),
        },
        "durations_seconds": {
            "active_s": round(active_s, 6),
            "evaluable_s": round(eval_s, 6),
            "isolated_s": round(iso_s, 6),
            "stale_or_invalid_s": round(stale_s, 6),
            "duty_cycle_over_evaluable": (active_s / eval_s) if eval_s > 0 else None,
        },
        "engine_filter_counters": {
            "binance_price_update_groups": int(counters[0]),
            "eligible_gap_checks": int(counters[1]),
            "above_threshold_checks": int(counters[2]),
            "directional_dominance_checks": int(counters[3]),
            "binance_origin_activations": int(counters[4]),
            "active_decisions": int(counters[5]),
            "same_timestamp_ties_blocked": int(counters[6]),
        },
        "explicit_timer_stats": {
            "expire_250ms_timer_ticks": int(counters[7]),
            "expire_250ms_deactivations": int(counters[8]),
            "grid_5s_timer_ticks": int(counters[9]),
            "grid_5s_state_changes": int(counters[10]),
        },
    }


def classify_fills_against_frozen_sequence(
    fills: dict[str, np.ndarray],
    seq_ts_ns: np.ndarray,
    seq_active: np.ndarray,
    seq_direction: np.ndarray,
    seq_signal_valid: np.ndarray,
    seq_in_isolation: np.ndarray,
    order_entry_latency_ns: int = 1_000_000,
    guard_ns: int = 1_000,
) -> np.ndarray:
    """Classify each fill against the frozen public signal at deadline = exch_ts - entry_latency - guard."""
    exch_ts = np.asarray(fills["exchange_timestamp_ns"], dtype=np.int64)
    sides = np.asarray(fills["side"], dtype=np.int64)
    n = len(exch_ts)
    labels = np.empty(n, dtype="<U20")
    if n == 0:
        return labels
    deadlines = exch_ts - int(order_entry_latency_ns) - int(guard_ns)
    pos = np.searchsorted(seq_ts_ns, deadlines, side="right") - 1
    for i in range(n):
        j = int(pos[i])
        if j < 0 or seq_in_isolation[j] == 1 or seq_signal_valid[j] == 0:
            labels[i] = "signal_unevaluable"
        elif seq_active[j] == 0:
            labels[i] = "inactive"
        else:
            d = int(seq_direction[j])
            s = int(sides[i])
            if (d > 0 and s == -1) or (d < 0 and s == 1):
                labels[i] = "threatened"
            else:
                labels[i] = "opposite"
    return labels


def _summarize_markout_subset(
    annotated: dict[str, np.ndarray],
    mask: np.ndarray,
    glft_p10_by_h: dict[str, float] | None,
) -> dict[str, Any]:
    """Compute Section 7.2 Total Markout + normal/severe toxicity stats on a fill subset."""
    n_sub = int(mask.sum())
    notional = np.asarray(annotated["fill_notional_usdt"], dtype=np.float64)
    sub_notional = float(np.sum(notional[mask])) if n_sub else 0.0
    out: dict[str, Any] = {
        "fills": n_sub,
        "notional_usdt": round(sub_notional, 4),
        "horizons": {},
    }
    for h in HORIZONS:
        hk = str(h)
        tm = np.asarray(annotated[f"total_markout_{h}ms_bps"], dtype=np.float64)
        fr = np.asarray(annotated[f"total_fresh_{h}ms"], dtype=bool)
        ok = mask & fr & np.isfinite(tm)
        n_ok = int(ok.sum())
        vals = tm[ok]
        w = notional[ok]
        if n_ok == 0:
            out["horizons"][hk] = {
                "valid_count": 0,
                "coverage_fraction": 0.0 if n_sub > 0 else None,
                "mean_bps": None,
                "notional_weighted_mean_bps": None,
                "negative_fraction": None,
                "p10_bps": None,
                "worst10_mean_bps": None,
                "normal_toxic_count": 0,
                "normal_toxic_rate": None,
                "severe_threshold_glft_p10_bps": (glft_p10_by_h.get(hk) if glft_p10_by_h else None),
                "severe_toxic_count": 0,
                "severe_toxic_rate": None,
            }
            continue
        p10 = float(np.quantile(vals, 0.10))
        w10_mask = vals <= p10
        w10_mean = float(np.mean(vals[w10_mask])) if w10_mask.any() else None
        nw_mean = float(np.sum(vals * w) / np.sum(w)) if float(np.sum(w)) > 0 else None
        norm_mask = vals < 0.0
        sev_thr = glft_p10_by_h.get(hk) if glft_p10_by_h else None
        if sev_thr is not None and math.isfinite(float(sev_thr)):
            sev_mask = (vals < 0.0) & (vals <= float(sev_thr))
            sev_cnt = int(sev_mask.sum())
            sev_rate = float(sev_cnt / n_ok)
        else:
            sev_cnt = 0
            sev_rate = None
        out["horizons"][hk] = {
            "valid_count": n_ok,
            "coverage_fraction": float(n_ok / n_sub) if n_sub > 0 else None,
            "mean_bps": float(np.mean(vals)),
            "notional_weighted_mean_bps": nw_mean,
            "negative_fraction": float(np.mean(norm_mask)),
            "p10_bps": p10,
            "worst10_mean_bps": w10_mean,
            "normal_toxic_count": int(norm_mask.sum()),
            "normal_toxic_rate": float(np.mean(norm_mask)),
            "severe_threshold_glft_p10_bps": (float(sev_thr) if sev_thr is not None else None),
            "severe_toxic_count": sev_cnt,
            "severe_toxic_rate": sev_rate,
        }
    return out


def verify_live_vs_frozen_consistency(
    *,
    live_pkg: dict[str, Any],
    frozen_pkg: dict[str, Any],
    run4711_both1p0_ref: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Enforce Section 4 7-dimension consistency verification between live and frozen `both_1p0`."""
    checks: dict[str, Any] = {}
    first_diff: dict[str, Any] | None = None

    # 0. Optional cross-check: live traced both_1p0 matches Run 47111165444 both_1p0
    if run4711_both1p0_ref is not None:
        ref_diffs: dict[str, Any] = {}
        lt = live_pkg["trading"]
        for k_ref, k_live, tol in (
            ("fills", "engine_fills", 0),
            ("buy_fills", "buy_fills", 0),
            ("sell_fills", "sell_fills", 0),
            ("submissions", "submissions", 0),
            ("cancel_requests", "cancel_requests", 0),
            ("decisions", "decisions", 0),
            ("max_ops_per_sec", "max_ops_per_sec", 0),
            ("gross_marked_pnl_usdt", "gross_marked_pnl_usdt", 1e-6),
            ("balance_usdt", "balance_usdt", 1e-6),
            ("fee_usdt_2bps", "fee_usdt_2bps", 1e-6),
            ("end_position_contracts", "end_position_contracts", 1e-9),
            ("turnover_usdt", "trading_value_usdt", 1e-4),
        ):
            rv = run4711_both1p0_ref[k_ref]
            lv = live_pkg[k_live] if k_live in live_pkg else lt[k_live]
            if tol == 0:
                if int(rv) != int(lv):
                    ref_diffs[k_ref] = {"run_47111165444": int(rv), "live_traced": int(lv)}
            else:
                if not math.isclose(float(rv), float(lv), rel_tol=0.0, abs_tol=tol):
                    ref_diffs[k_ref] = {"run_47111165444": float(rv), "live_traced": float(lv), "diff": float(lv) - float(rv)}
        checks["live_matches_run_47111165444"] = len(ref_diffs) == 0
        checks["run_47111165444_diffs"] = ref_diffs
        if ref_diffs and first_diff is None:
            first_diff = {"dimension": "live_matches_run_47111165444", "detail": ref_diffs}

    # 1 & 2. Signal activation, update, deactivation timestamps, direction & shift magnitude
    ls_ts, ls_act, ls_dir, ls_sh, ls_fs = live_pkg["traces"][4:]
    fs_ts, fs_act, fs_dir, fs_sh, fs_fs = frozen_pkg["traces"][4:]
    n_ls, n_fs = int(len(ls_ts)), int(len(fs_ts))
    n_min_s = min(n_ls, n_fs)
    sig_ts_ok = True
    sig_dir_mag_ok = True
    sig_diff_detail: dict[str, Any] = {
        "live_transitions": n_ls,
        "frozen_transitions": n_fs,
        "max_abs_shift_diff": 0.0,
    }
    if n_min_s > 0:
        bad_ts = np.flatnonzero(ls_ts[:n_min_s] != fs_ts[:n_min_s])
        bad_act = np.flatnonzero(ls_act[:n_min_s] != fs_act[:n_min_s])
        bad_dir = np.flatnonzero(ls_dir[:n_min_s] != fs_dir[:n_min_s])
        sh_diff = np.abs(ls_sh[:n_min_s] - fs_sh[:n_min_s])
        sig_diff_detail["max_abs_shift_diff"] = float(np.max(sh_diff))
        bad_sh = np.flatnonzero(sh_diff > 1e-12)
        first_bad = None
        for arr in (bad_ts, bad_act, bad_dir, bad_sh):
            if len(arr):
                cand = int(arr[0])
                if first_bad is None or cand < first_bad:
                    first_bad = cand
        if first_bad is not None:
            sig_ts_ok = len(bad_ts) == 0 and len(bad_act) == 0 and n_ls == n_fs
            sig_dir_mag_ok = len(bad_dir) == 0 and len(bad_sh) == 0 and n_ls == n_fs
            sig_diff_detail["first_mismatch"] = {
                "index": first_bad,
                "live": {
                    "ts_ns": int(ls_ts[first_bad]),
                    "active": int(ls_act[first_bad]),
                    "dir": int(ls_dir[first_bad]),
                    "shift_ticks": float(ls_sh[first_bad]),
                    "feed_status": int(ls_fs[first_bad]),
                },
                "frozen": {
                    "ts_ns": int(fs_ts[first_bad]),
                    "active": int(fs_act[first_bad]),
                    "dir": int(fs_dir[first_bad]),
                    "shift_ticks": float(fs_sh[first_bad]),
                    "feed_status": int(fs_fs[first_bad]),
                },
            }
    if n_ls != n_fs:
        sig_ts_ok = False
        sig_dir_mag_ok = False
        if "first_mismatch" not in sig_diff_detail:
            sig_diff_detail["first_mismatch"] = {"index": n_min_s, "reason": f"length_mismatch live={n_ls} frozen={n_fs}"}
    checks["dim1_signal_timestamps_exact"] = bool(sig_ts_ok)
    checks["dim2_signal_direction_magnitude_exact"] = bool(sig_dir_mag_ok)
    checks["signal_trace_details"] = sig_diff_detail
    if (not sig_ts_ok or not sig_dir_mag_ok) and first_diff is None:
        first_diff = {"dimension": "dim1_dim2_signal_trace", "detail": sig_diff_detail}

    # 3. Order submit & cancel behavior and timestamps (canonicalized at identical ts_ns for HBT HashMap iteration order)
    lo_ts, lo_k, lo_oid, lo_px = live_pkg["traces"][:4]
    fo_ts, fo_k, fo_oid, fo_px = frozen_pkg["traces"][:4]
    n_lo, n_fo = int(len(lo_ts)), int(len(fo_ts))
    lo_canon = sorted(zip(lo_ts.tolist(), lo_k.tolist(), lo_oid.tolist(), lo_px.tolist()))
    fo_canon = sorted(zip(fo_ts.tolist(), fo_k.tolist(), fo_oid.tolist(), fo_px.tolist()))
    op_ok = (n_lo == n_fo) and (lo_canon == fo_canon)
    op_detail: dict[str, Any] = {
        "live_ops": n_lo,
        "frozen_ops": n_fo,
        "live_submits": int(live_pkg["submissions"]),
        "frozen_submits": int(frozen_pkg["submissions"]),
        "live_cancels": int(live_pkg["cancel_requests"]),
        "frozen_cancels": int(frozen_pkg["cancel_requests"]),
        "live_decisions": int(live_pkg["decisions"]),
        "frozen_decisions": int(frozen_pkg["decisions"]),
        "canonicalized_same_ts_hashmap_order": True,
    }
    if not op_ok:
        n_min_o = min(n_lo, n_fo)
        bad_i = None
        for i in range(n_min_o):
            if lo_canon[i] != fo_canon[i]:
                bad_i = i
                break
        if bad_i is not None:
            ltup, ftup = lo_canon[bad_i], fo_canon[bad_i]
            op_detail["first_mismatch"] = {
                "sorted_index": bad_i,
                "live": {"ts_ns": ltup[0], "kind": ltup[1], "oid": ltup[2], "px_tick": ltup[3]},
                "frozen": {"ts_ns": ftup[0], "kind": ftup[1], "oid": ftup[2], "px_tick": ftup[3]},
            }
        else:
            op_detail["first_mismatch"] = {"sorted_index": n_min_o, "reason": f"length_mismatch live={n_lo} frozen={n_fo}"}
    checks["dim3_order_ops_exact"] = bool(op_ok and live_pkg["decisions"] == frozen_pkg["decisions"])
    checks["order_ops_details"] = op_detail
    if (not checks["dim3_order_ops_exact"]) and first_diff is None:
        first_diff = {"dimension": "dim3_order_ops_exact", "detail": op_detail}

    # 4. Strict multiset fill comparison (exchange_ts, local_ts, side, price, qty)
    def _fill_counter(f: dict[str, np.ndarray]) -> Counter:
        return Counter(
            (
                int(f["exchange_timestamp_ns"][i]),
                int(f["local_observed_ns"][i]),
                int(f["side"][i]),
                round(float(f["exec_price"][i]), 10),
                round(float(f["exec_qty"][i]), 10),
            )
            for i in range(len(f["exchange_timestamp_ns"]))
        )

    c_live = _fill_counter(live_pkg["fills"])
    c_froz = _fill_counter(frozen_pkg["fills"])
    fills_ok = c_live == c_froz
    fill_detail: dict[str, Any] = {
        "live_fills": int(len(live_pkg["fills"]["exchange_timestamp_ns"])),
        "frozen_fills": int(len(frozen_pkg["fills"]["exchange_timestamp_ns"])),
    }
    if not fills_ok:
        only_l = list((c_live - c_froz).items())[:3]
        only_f = list((c_froz - c_live).items())[:3]
        fill_detail["only_in_live_sample"] = only_l
        fill_detail["only_in_frozen_sample"] = only_f
    checks["dim4_fills_multiset_exact"] = bool(fills_ok)
    checks["fills_details"] = fill_detail
    if (not fills_ok) and first_diff is None:
        first_diff = {"dimension": "dim4_fills_multiset_exact", "detail": fill_detail}

    # 5. Full 100ms inventory & cash trajectory
    lr = live_pkg["records"]
    fr = frozen_pkg["records"]
    traj_ok = True
    traj_detail: dict[str, Any] = {"live_samples": int(len(lr)), "frozen_samples": int(len(fr))}
    if len(lr) != len(fr):
        traj_ok = False
        traj_detail["error"] = "sample_length_mismatch"
    elif len(lr) > 0:
        ts_eq = bool(np.array_equal(lr["timestamp"], fr["timestamp"]))
        pos_diff = float(np.max(np.abs(lr["position"] - fr["position"])))
        bal_diff = float(np.max(np.abs(lr["balance"] - fr["balance"])))
        traj_detail["timestamps_exact"] = ts_eq
        traj_detail["max_abs_position_diff"] = pos_diff
        traj_detail["max_abs_balance_diff"] = bal_diff
        if (not ts_eq) or pos_diff > 1e-9 or bal_diff > 1e-6:
            traj_ok = False
    checks["dim5_inventory_cash_trajectory_exact"] = bool(traj_ok)
    checks["trajectory_details"] = traj_detail
    if (not traj_ok) and first_diff is None:
        first_diff = {"dimension": "dim5_inventory_cash_trajectory_exact", "detail": traj_detail}

    # 6. Final equity & ledger
    ledger_diffs: dict[str, Any] = {}
    lt, ft = live_pkg["trading"], frozen_pkg["trading"]
    for fld in (
        "gross_marked_pnl_usdt",
        "end_net_marked_equity_usdt",
        "fee_usdt_2bps",
        "balance_usdt",
        "end_position_contracts",
        "trading_value_usdt",
    ):
        lv, fv = float(lt[fld]), float(ft[fld])
        if not math.isclose(lv, fv, rel_tol=0.0, abs_tol=1e-7):
            ledger_diffs[fld] = {"live": lv, "frozen": fv, "diff": fv - lv}
    checks["dim6_final_equity_ledger_exact"] = len(ledger_diffs) == 0
    checks["ledger_diffs"] = ledger_diffs
    if ledger_diffs and first_diff is None:
        first_diff = {"dimension": "dim6_final_equity_ledger_exact", "detail": ledger_diffs}

    # 7. Anomaly isolation & order recovery behavior
    li, fi = live_pkg["isolation_audit"], frozen_pkg["isolation_audit"]
    iso_diffs: dict[str, Any] = {}
    for k in (
        "isolation_windows_count",
        "intervals_entered",
        "decisions_in_isolation",
        "cancels_issued",
        "submits_blocked",
        "resting_orders_at_entry",
        "fills_during_isolation_engine",
        "fills_during_isolation_verified",
    ):
        if li[k] != fi[k]:
            iso_diffs[k] = {"live": li[k], "frozen": fi[k]}
    checks["dim7_isolation_recovery_exact"] = len(iso_diffs) == 0
    checks["isolation_diffs"] = iso_diffs
    if iso_diffs and first_diff is None:
        first_diff = {"dimension": "dim7_isolation_recovery_exact", "detail": iso_diffs}

    required_keys = [
        "dim1_signal_timestamps_exact",
        "dim2_signal_direction_magnitude_exact",
        "dim3_order_ops_exact",
        "dim4_fills_multiset_exact",
        "dim5_inventory_cash_trajectory_exact",
        "dim6_final_equity_ledger_exact",
        "dim7_isolation_recovery_exact",
    ]
    if run4711_both1p0_ref is not None:
        required_keys.insert(0, "live_matches_run_47111165444")

    verified = all(bool(checks[k]) for k in required_keys)
    return {
        "consistency_verified": bool(verified),
        "tolerances": {
            "discrete_events_and_counts": 0,
            "signal_shift_ticks_abs": 1e-12,
            "inventory_trajectory_abs": 1e-9,
            "cash_trajectory_abs": 1e-6,
            "final_equity_ledger_abs": 1e-7,
        },
        "checks": checks,
        "first_diff": first_diff,
    }


def evaluate_model_run(
    *,
    model_name: str,
    raw: tuple[Any, ...],
    records: np.ndarray,
    diag: np.ndarray,
    iso_stats: np.ndarray,
    active_iso_list: list[tuple[int, int]],
    scenario: dict[str, Any],
    date_utc: str,
    day_end_ns: int,
    trade_minutes: int,
    trade_stop_ns: int,
    shared_start: int,
    maker_ts_dedup: np.ndarray,
    maker_mid_dedup: np.ndarray,
    frozen_seq: tuple[Any, ...],
    glft_p10_by_h: dict[str, float] | None,
    supplementary_rates_bps: list[float],
    order_entry_latency_ns: int = 1_000_000,
    guard_ns: int = 1_000,
    elapsed_s: float = 0.0,
) -> tuple[dict[str, Any], dict[str, np.ndarray]]:
    """Compute complete Section 7 accounting, Total Markout, toxicity, and threatened-side metrics."""
    if diag[5] != 1:
        raise RuntimeError(f"{model_name}: shared GLFT calibration invalid")
    first_fit = int(raw[-3]) + int(diag[3])
    if first_fit != shared_start:
        raise RuntimeError(f"{model_name}: first_fit_ns {first_fit} != shared {shared_start}")

    summary = summarize(raw, trade_minutes, True, 1.0, scenario["position_cap"], scenario["qty"], tail_tolerance_samples=25)
    end_time_ns = int(summary["end_time_ns"])
    if end_time_ns < trade_stop_ns - NS:
        raise RuntimeError(f"{model_name}: replay ended >1s early ({end_time_ns} < {trade_stop_ns})")

    trading = dict(summary["trading"])
    active_duration_s = max(len(records), 1) * 0.1
    pos_std_c = float(np.std(records["position"]))
    trading["position_std_contracts"] = pos_std_c
    trading["mean_abs_inventory_contracts"] = float(raw[23]) / active_duration_s
    trading["rms_inventory_contracts"] = math.sqrt(max(0.0, float(raw[24])) / active_duration_s)
    trading["active_inventory_samples"] = int(len(records))

    turnover = float(trading["trading_value_usdt"])
    net_2bps = float(trading["end_net_marked_equity_usdt"])
    fee_2bps = float(trading["fee_usdt"])
    balance = float(trading["balance_usdt"])
    end_pos = float(trading["end_position_contracts"])
    end_mid = float(trading["end_mid_usdt_per_btc"])
    gross = net_2bps + fee_2bps
    gross_from_ledger = balance + scenario["ctval"] * end_pos * end_mid

    accounting_checks = {
        "fills_count_exact": int(trading["buy_fills"]) + int(trading["sell_fills"]) == int(trading["engine_fills"]) == int(len(raw[-5])),
        "fee_turnover_identity": abs(fee_2bps - scenario["maker_fee_rate"] * turnover) <= 1e-6,
        "gross_ledger_identity": abs(gross - gross_from_ledger) <= 1e-6,
        "net_gross_fee_identity": abs(net_2bps - (gross - fee_2bps)) <= 1e-6,
        "position_within_cap": float(trading["max_abs_position_contracts"]) <= scenario["position_cap"] + scenario["qty"] + 1e-9,
        "shared_start_exact": first_fit == shared_start,
    }
    if not all(accounting_checks.values()):
        raise RuntimeError(f"{model_name}: accounting verification failed: {accounting_checks}")

    trading["gross_marked_pnl_usdt"] = gross
    trading["gross_pnl_per_turnover_bps"] = (10_000.0 * gross / turnover) if turnover > 0 else None
    trading["net_marked_pnl_usdt_2bps"] = net_2bps
    trading["fee_usdt_2bps"] = fee_2bps
    trading["fee_scenarios"] = _fee_scenarios(gross, turnover, supplementary_rates_bps)

    fills = {
        "exchange_timestamp_ns": np.asarray(raw[-5], dtype=np.int64),
        "side": np.asarray(raw[-4], dtype=np.int64),
        "local_observed_ns": np.asarray(raw[-2][1], dtype=np.int64),
        "exec_price": np.asarray(raw[-2][2], dtype=np.float64),
        "exec_qty": np.asarray(raw[-2][3], dtype=np.float64),
    }

    s1 = run_stage1_accounting(records, fills, trading, end_time_ns, scenario["ctval"], date_utc, model_name)
    annotated, s2 = model_day(model_name, fills, {"trading": trading}, maker_ts_dedup, maker_mid_dedup, int(day_end_ns), scenario["ctval"])

    n_f = int(len(fills["local_observed_ns"]))
    iso_fill_mask = np.zeros(n_f, dtype=bool)
    for s_iso, e_iso in active_iso_list:
        iso_fill_mask |= (
            ((fills["exchange_timestamp_ns"] >= int(s_iso)) & (fills["exchange_timestamp_ns"] < int(e_iso)))
            | ((fills["local_observed_ns"] >= int(s_iso)) & (fills["local_observed_ns"] < int(e_iso)))
        )
    iso_fill_count = int(iso_fill_mask.sum())
    isolation_audit = {
        "isolation_enabled": len(active_iso_list) > 0,
        "isolation_windows_count": len(active_iso_list),
        "intervals_entered": int(iso_stats[0]),
        "decisions_in_isolation": int(iso_stats[1]),
        "cancels_issued": int(iso_stats[2]),
        "submits_blocked": int(iso_stats[3]),
        "resting_orders_at_entry": int(iso_stats[4]),
        "fills_during_isolation_engine": int(iso_stats[5]),
        "fills_during_isolation_verified": iso_fill_count,
        "anomaly_isolation_affected": bool(iso_fill_count > 0),
        "instant_cancel_assumed": False,
        "state_reset_performed": False,
    }

    # Common frozen-signal 4-way fill stratification (for threatened-side fill quality in Section 7.2)
    seq_ts_ns, _, seq_active, seq_direction, _, _, _, seq_signal_valid, seq_in_isolation = frozen_seq[:9]
    strata = classify_fills_against_frozen_sequence(
        fills, seq_ts_ns, seq_active, seq_direction, seq_signal_valid, seq_in_isolation,
        order_entry_latency_ns=order_entry_latency_ns, guard_ns=guard_ns,
    )
    all_mask = np.ones(n_f, dtype=bool)
    strat_summary = {
        "all": _summarize_markout_subset(annotated, all_mask, glft_p10_by_h),
        "threatened": _summarize_markout_subset(annotated, strata == "threatened", glft_p10_by_h),
        "opposite": _summarize_markout_subset(annotated, strata == "opposite", glft_p10_by_h),
        "inactive": _summarize_markout_subset(annotated, strata == "inactive", glft_p10_by_h),
        "signal_unevaluable": _summarize_markout_subset(annotated, strata == "signal_unevaluable", glft_p10_by_h),
    }

    report = {
        "model": model_name,
        "date_utc": date_utc,
        "elapsed_s": round(elapsed_s, 2),
        "decisions": int(raw[1]),
        "submissions": int(trading["submissions"]),
        "cancel_requests": int(trading["cancel_requests"]),
        "max_ops_per_sec": int(diag[0]),
        "active_signal_decisions": int(raw[-1][5]),
        "trading": {
            "engine_fills": int(trading["engine_fills"]),
            "buy_fills": int(trading["buy_fills"]),
            "sell_fills": int(trading["sell_fills"]),
            "trading_value_usdt": turnover,
            "gross_marked_pnl_usdt": gross,
            "gross_pnl_per_turnover_bps": trading["gross_pnl_per_turnover_bps"],
            "net_marked_pnl_usdt_2bps": net_2bps,
            "net_marked_pnl_usdt_minus0p5bps": float(trading["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]),
            "fee_usdt_2bps": fee_2bps,
            "balance_usdt": balance,
            "end_position_contracts": end_pos,
            "end_mid_usdt_per_btc": end_mid,
            "end_net_marked_equity_usdt": net_2bps,
            "rms_inventory_contracts": float(trading["rms_inventory_contracts"]),
            "mean_abs_inventory_contracts": float(trading["mean_abs_inventory_contracts"]),
            "max_abs_position_contracts": float(trading["max_abs_position_contracts"]),
            "position_std_contracts": pos_std_c,
            "fee_scenarios": trading["fee_scenarios"],
        },
        "stage1": {
            "spread_capture_a_usdt": float(s1["spread_capture_usdt"]),
            "inventory_pnl_a_usdt": float(s1["inventory_price_pnl_usdt"]),
            "residual_a_usdt": float(s1["accounting_residual_a_usdt"]),
            "spread_capture_b_usdt": float(s1["next_sample_capture_usdt"]),
            "inventory_pnl_b_usdt": float(s1["next_sample_inventory_pnl_usdt"]),
            "residual_b_usdt": float(s1["accounting_residual_b_usdt"]),
            "accounting_closed": bool(abs(s1["accounting_residual_a_usdt"]) <= 1e-4 and abs(s1["accounting_residual_b_usdt"]) <= 1e-4),
        },
        "accounting_checks": accounting_checks,
        "isolation_audit": isolation_audit,
        "markout_and_toxicity": strat_summary,
        "stage2_groups_all": {
            str(h): s2["groups"]["all"]["horizons"][str(h)]["total_markout"]
            for h in HORIZONS
        },
    }
    return report, fills
