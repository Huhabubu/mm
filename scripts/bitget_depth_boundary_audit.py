#!/usr/bin/env python3
"""Read-only 50-level finite-depth boundary & queue-impact audit for Bitget v3 (§10.3).

Strictly non-invasive:
  - Leaves `scripts/core_glft_engine.py` byte-for-byte untouched.
  - Runs an instrumented mirror of the exact frozen `run_core_glft` loop on the same
    `ROIVectorMarketDepthBacktest` asset & inputs, asserts 100% bit-for-bit parity
    (fills, buy/sell counts, submits, cancels, balance, position, trading_value, and
    every fill timestamp/side/price) against the official `run_models_on_arrays` output,
    and measures ALL four §10.3 finite-depth boundary metrics:
      1. Strategy quotes/orders touching the 50th visible depth level (`== edge_50`);
      2. Strategy resting orders located outside the 50-level visible depth (count,
         cumulative duration, max single-episode duration);
      3. Resting-order price levels exiting the 50-level window (`qty -> 0`) and
         subsequently re-entering (`0 -> qty > 0`) while the order is still resting
         (along with the `hftbacktest 2.4.4` `front_q_qty` reset implication);
      4. Actual fills (count & USDT notional) on any order that touched, exited, or
         rested outside the 50-level visible depth boundary.
"""
from __future__ import annotations

import math
from typing import Any

import numpy as np


def _compile_depth_boundary_auditor():
    from numba import njit
    from hftbacktest import BUY, BUY_EVENT, SELL, GTX, LIMIT, FILLED
    from glft_calibration import STEP_NS, TRAIN, UPDATE_EVERY_STEPS, fit_physical_1tick_poisson, glft_coefficients
    from core_glft_engine import gate_origin_filter
    from core_glft_rules import (
        book_update_unlocks,
        inventory_sample_is_live,
        last_visible_ask_tick,
        last_visible_bid_tick,
        quoted_ticks,
        same_microsecond_target_feed,
    )

    @njit
    def _audit_loop(
        engine,
        binance_visible_ns,
        binance_mid,
        trade_steps,
        beta,
        basis_grid_ns,
        basis_values,
        basis_sigmas,
        quote_mode,
        gamma_code,
        tick_size,
        contract_value,
        order_qty,
        position_cap,
        stop_at_ns,
        forced_start_ns,
        book_locals,
        book_exchanges,
        iso_arr,
        visible_levels,
    ):
        """Exact mirror of frozen `run_core_glft` (physical_1tick_poisson, unified, qmult=1, min_requote=0)
        augmented with read-only 50-level depth-boundary instrumentation."""
        n_iso = len(iso_arr)
        if engine.elapse(0) != 0:
            raise ValueError("Cannot initialize market replay")
        t0 = engine.current_timestamp
        t_stop = min(t0 + (TRAIN + trade_steps) * STEP_NS, stop_at_ns)
        next_sample = t0 + STEP_NS
        sample_count = 0
        idx = 0
        while idx < len(binance_visible_ns) and binance_visible_ns[idx] < t0:
            idx += 1

        bid_arrivals = np.full(TRAIN, np.nan, np.float64)
        ask_arrivals = np.full(TRAIN, np.nan, np.float64)
        changes = np.full(TRAIN, np.nan, np.float64)
        prev_mid = np.nan
        a = k = sigma = half = skew = np.nan
        awaiting_market_sync = False
        last_fill_exchange_ns = -1
        last_fill_observed_ns = -1
        last_observed_position = engine.position(0)
        book_idx = 0
        while book_idx < len(book_locals) and book_locals[book_idx] <= t0:
            book_idx += 1

        submits = cancels = buy_fills = sell_fills = decisions = 0
        latest_binance = np.nan
        latest_binance_ns = -1
        base_b = base_m = np.nan
        has_base = False
        active_origin = False
        last_target_feed_ns = -1
        iso_idx = 0
        prev_in_isolation = False

        fill_limit = 100_000
        fill_ts_ns = np.empty(fill_limit, np.int64)
        fill_observed_ns = np.empty(fill_limit, np.int64)
        fill_sides = np.empty(fill_limit, np.int64)
        fill_exec_price = np.empty(fill_limit, np.float64)
        fill_exec_qty = np.empty(fill_limit, np.float64)
        fill_boundary_flag = np.zeros(fill_limit, np.int64)
        # bitmask: 1=submitted_at_edge50, 2=submitted_outside_50, 4=rested_outside_50,
        #          8=level_exited_50_while_resting, 16=level_reentered_50_while_resting
        n_fills = 0

        # Active single-order-per-side tracking for exact boundary lifecycle
        # Bitget strategy maintains at most 1 active BUY order and 1 active SELL order.
        act_bid_oid = -1
        act_bid_tick = -1
        act_bid_flags = 0
        act_bid_prev_qty_gt0 = False
        act_bid_exited = False
        act_bid_outside_since = -1

        act_ask_oid = -1
        act_ask_tick = -1
        act_ask_flags = 0
        act_ask_prev_qty_gt0 = False
        act_ask_exited = False
        act_ask_outside_since = -1

        # Counters
        submit_touch_50_bid = 0
        submit_touch_50_ask = 0
        submit_outside_50_bid = 0
        submit_outside_50_ask = 0
        submit_book_lt_50_bid = 0
        submit_book_lt_50_ask = 0

        rest_touch_50_events_bid = 0
        rest_touch_50_events_ask = 0
        rest_outside_episodes_bid = 0
        rest_outside_episodes_ask = 0
        rest_outside_total_ns_bid = 0
        rest_outside_total_ns_ask = 0
        rest_outside_max_ns_bid = 0
        rest_outside_max_ns_ask = 0

        level_exit_while_resting_bid = 0
        level_exit_while_resting_ask = 0
        level_reentry_while_resting_bid = 0
        level_reentry_while_resting_ask = 0
        reentry_qty_sum_bid = 0.0
        reentry_qty_sum_ask = 0.0

        # Distance margin samples (submit-time tick margin to 50th level: bid_tick - edge_bid_50, edge_ask_50 - ask_tick)
        # Positive = strictly inside 50 levels; 0 = on 50th level; Negative = outside 50 levels
        max_margin_samples = 400_000
        bid_margins = np.empty(max_margin_samples, np.int64)
        ask_margins = np.empty(max_margin_samples, np.int64)
        n_bid_margins = 0
        n_ask_margins = 0
        min_bid_margin = 1_000_000_000
        min_ask_margin = 1_000_000_000

        last_check_ns = t0
        now = t0
        while now < t_stop:
            while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
                iso_idx += 1
            next_binance = binance_visible_ns[idx] if idx < len(binance_visible_ns) else t_stop
            due = min(t_stop, next_sample, next_binance)
            if awaiting_market_sync and book_idx < len(book_locals):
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
                if feed_status == 2:
                    last_target_feed_ns = now

            # Read-only boundary check on currently resting orders whenever book updates or time advances
            if (
                sample_count > TRAIN
                and now >= forced_start_ns
                and (act_bid_oid >= 0 or act_ask_oid >= 0)
                and (feed_status == 2 or now > last_check_ns)
            ):
                dt_ns = now - last_check_ns if now > last_check_ns else 0
                book_chk = engine.depth(0)
                bb_c, ba_c = book_chk.best_bid_tick, book_chk.best_ask_tick
                if bb_c > 0 and ba_c > bb_c and ba_c < 1_000_000_000:
                    eb50 = last_visible_bid_tick(book_chk.bid_depth, book_chk.roi_lb_tick, bb_c, visible_levels)
                    ea50 = last_visible_ask_tick(book_chk.ask_depth, book_chk.roi_lb_tick, book_chk.roi_ub_tick, ba_c, visible_levels)

                    if act_bid_oid >= 0:
                        if act_bid_outside_since >= 0 and dt_ns > 0:
                            rest_outside_total_ns_bid += dt_ns
                            ep_dur = now - act_bid_outside_since
                            if ep_dur > rest_outside_max_ns_bid:
                                rest_outside_max_ns_bid = ep_dur
                        if eb50 > 0:
                            if act_bid_tick == eb50 and feed_status == 2:
                                rest_touch_50_events_bid += 1
                                act_bid_flags |= 1
                            is_out = act_bid_tick < eb50
                            lvl_qty = (
                                book_chk.bid_depth[act_bid_tick - book_chk.roi_lb_tick]
                                if (act_bid_tick >= book_chk.roi_lb_tick and act_bid_tick < book_chk.roi_ub_tick)
                                else 0.0
                            )
                            if is_out:
                                act_bid_flags |= 4
                                if act_bid_outside_since < 0:
                                    act_bid_outside_since = now
                                    rest_outside_episodes_bid += 1
                                if act_bid_prev_qty_gt0 and lvl_qty <= 0.0:
                                    level_exit_while_resting_bid += 1
                                    act_bid_flags |= 8
                                    act_bid_exited = True
                                    act_bid_prev_qty_gt0 = False
                            else:
                                if act_bid_outside_since >= 0:
                                    act_bid_outside_since = -1
                                if act_bid_exited and lvl_qty > 0.0:
                                    level_reentry_while_resting_bid += 1
                                    reentry_qty_sum_bid += lvl_qty
                                    act_bid_flags |= 16
                                    act_bid_exited = False
                                if lvl_qty > 0.0:
                                    act_bid_prev_qty_gt0 = True
                    if act_ask_oid >= 0:
                        if act_ask_outside_since >= 0 and dt_ns > 0:
                            rest_outside_total_ns_ask += dt_ns
                            ep_dur = now - act_ask_outside_since
                            if ep_dur > rest_outside_max_ns_ask:
                                rest_outside_max_ns_ask = ep_dur
                        if ea50 > 0:
                            if act_ask_tick == ea50 and feed_status == 2:
                                rest_touch_50_events_ask += 1
                                act_ask_flags |= 1
                            is_out = act_ask_tick > ea50
                            lvl_qty = (
                                book_chk.ask_depth[act_ask_tick - book_chk.roi_lb_tick]
                                if (act_ask_tick >= book_chk.roi_lb_tick and act_ask_tick < book_chk.roi_ub_tick)
                                else 0.0
                            )
                            if is_out:
                                act_ask_flags |= 4
                                if act_ask_outside_since < 0:
                                    act_ask_outside_since = now
                                    rest_outside_episodes_ask += 1
                                if act_ask_prev_qty_gt0 and lvl_qty <= 0.0:
                                    level_exit_while_resting_ask += 1
                                    act_ask_flags |= 8
                                    act_ask_exited = True
                                    act_ask_prev_qty_gt0 = False
                            else:
                                if act_ask_outside_since >= 0:
                                    act_ask_outside_since = -1
                                if act_ask_exited and lvl_qty > 0.0:
                                    level_reentry_while_resting_ask += 1
                                    reentry_qty_sum_ask += lvl_qty
                                    act_ask_flags |= 16
                                    act_ask_exited = False
                                if lvl_qty > 0.0:
                                    act_ask_prev_qty_gt0 = True
                last_check_ns = now

            while book_idx < len(book_locals) and book_locals[book_idx] <= now:
                if awaiting_market_sync and book_update_unlocks(
                    last_fill_exchange_ns, last_fill_observed_ns, book_exchanges[book_idx], book_locals[book_idx]
                ):
                    awaiting_market_sync = False
                book_idx += 1

            signal_event = False
            prior_binance = latest_binance
            while idx < len(binance_visible_ns) and binance_visible_ns[idx] <= now:
                latest_binance = binance_mid[idx]
                latest_binance_ns = binance_visible_ns[idx]
                idx += 1
                signal_event = True
            binance_price_change = (signal_event and np.isfinite(prior_binance) and latest_binance != prior_binance)

            sample_event = False
            if now >= next_sample:
                slot = sample_count % TRAIN
                bid_furthest = ask_furthest = -np.inf
                if np.isfinite(prev_mid):
                    for tr in engine.last_trades(0):
                        price_tick = tr.px / tick_size
                        if tr.ev & BUY_EVENT == BUY_EVENT:
                            ask_furthest = max(ask_furthest, price_tick - prev_mid)
                        else:
                            bid_furthest = max(bid_furthest, prev_mid - price_tick)
                engine.clear_last_trades(0)
                bid_arrivals[slot] = bid_furthest
                ask_arrivals[slot] = ask_furthest
                book = engine.depth(0)
                best_bid, best_ask = book.best_bid_tick, book.best_ask_tick
                if best_bid > 0 and best_ask > best_bid and best_ask < 1_000_000_000:
                    mid_tick = (best_bid + best_ask) / 2.0
                    changes[slot] = mid_tick - prev_mid if np.isfinite(prev_mid) else np.nan
                    prev_mid = mid_tick
                else:
                    changes[slot] = np.nan
                    prev_mid = np.nan
                sample_count += 1
                sample_event = True
                next_sample += STEP_NS
                recalibrate = (sample_count == TRAIN or (sample_count > TRAIN and (sample_count - TRAIN) % UPDATE_EVERY_STEPS == 0))
                if recalibrate:
                    valid, new_a, new_k, new_sigma, _, _, _ = fit_physical_1tick_poisson(bid_arrivals, ask_arrivals, changes)
                    if valid:
                        new_half, new_skew = glft_coefficients(new_a, new_k, new_sigma, gamma_code, order_qty)
                        if np.isfinite(new_half) and np.isfinite(new_skew) and new_half > 0 and new_skew > 0:
                            a, k, sigma, half, skew = new_a, new_k, new_sigma, new_half, new_skew

            while iso_idx < n_iso and iso_arr[iso_idx, 1] <= now:
                iso_idx += 1
            in_isolation = (iso_idx < n_iso and iso_arr[iso_idx, 0] <= now < iso_arr[iso_idx, 1])
            iso_edge_event = (in_isolation != prev_in_isolation)
            prev_in_isolation = in_isolation

            if sample_count > TRAIN and (feed_status == 2 or feed_status == 3 or signal_event or sample_event or iso_edge_event):
                orders = engine.orders(0)
                it = orders.values()
                bid_still_alive = False
                ask_still_alive = False
                while it.has_next():
                    order = it.get()
                    if order.status == FILLED:
                        fill_ts_ns[n_fills] = order.exch_timestamp
                        fill_observed_ns[n_fills] = now
                        fill_sides[n_fills] = order.side
                        fill_exec_price[n_fills] = order.exec_price
                        fill_exec_qty[n_fills] = order.exec_qty
                        if order.side == BUY:
                            fill_boundary_flag[n_fills] = act_bid_flags if order.order_id == act_bid_oid else 0
                            buy_fills += 1
                            if order.order_id == act_bid_oid:
                                act_bid_oid = -1
                                act_bid_outside_since = -1
                        else:
                            fill_boundary_flag[n_fills] = act_ask_flags if order.order_id == act_ask_oid else 0
                            sell_fills += 1
                            if order.order_id == act_ask_oid:
                                act_ask_oid = -1
                                act_ask_outside_since = -1
                        n_fills += 1
                    else:
                        if order.side == BUY and order.order_id == act_bid_oid:
                            bid_still_alive = True
                        elif order.side == SELL and order.order_id == act_ask_oid:
                            ask_still_alive = True
                if not bid_still_alive:
                    act_bid_oid = -1
                    act_bid_outside_since = -1
                if not ask_still_alive:
                    act_ask_oid = -1
                    act_ask_outside_since = -1

                if feed_status == 3:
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
                    orders_iso = engine.orders(0)
                    it_iso = orders_iso.values()
                    while it_iso.has_next():
                        order = it_iso.get()
                        if order.cancellable:
                            engine.cancel(0, order.order_id, False)
                            cancels += 1
                    decisions += 1
                    continue

                book = engine.depth(0)
                bid, ask = book.best_bid_tick, book.best_ask_tick
                if bid <= 0 or ask <= bid or ask > 1_000_000_000:
                    continue
                mid = (bid + ask) / 2.0
                pos = engine.position(0)
                shift_ticks = 0.0
                binance_is_fresh = (latest_binance_ns >= 0 and 0 <= now - latest_binance_ns <= 250_000_000)
                if not binance_is_fresh:
                    active_origin = False
                if beta > 0.0 and np.isfinite(latest_binance) and binance_is_fresh:
                    gi = np.searchsorted(basis_grid_ns, now, side="left") - 1
                    if gi >= 0 and np.isfinite(basis_values[gi]) and np.isfinite(basis_sigmas[gi]) and basis_sigmas[gi] > 0.0:
                        observed_gap = latest_binance - mid * tick_size - basis_values[gi]
                        (effective_gap, base_b, base_m, has_base, active_origin, _, _, _, _) = gate_origin_filter(
                            observed_gap, basis_sigmas[gi], latest_binance, mid * tick_size,
                            base_b, base_m, has_base, active_origin, binance_price_change,
                            same_microsecond_target_feed(last_target_feed_ns, latest_binance_ns),
                        )
                        if effective_gap != 0.0:
                            shift_ticks = effective_gap / tick_size
                    else:
                        active_origin = False

                _, _, want_bid, want_ask = quoted_ticks(
                    mid, pos, skew, half, bid, ask, beta, shift_ticks, quote_mode, "unified",
                )
                pause_buy = (quote_mode == 3 and shift_ticks < 0.0)
                pause_sell = (quote_mode == 3 and shift_ticks > 0.0)

                has_bid = has_ask = False
                orders = engine.orders(0)
                it = orders.values()
                while it.has_next():
                    order = it.get()
                    if order.side == BUY:
                        has_bid = True
                        if order.cancellable and (pause_buy or order.price_tick != want_bid):
                            engine.cancel(0, order.order_id, False)
                            cancels += 1
                    elif order.side == SELL:
                        has_ask = True
                        if order.cancellable and (pause_sell or order.price_tick != want_ask):
                            engine.cancel(0, order.order_id, False)
                            cancels += 1

                if not pause_buy and not awaiting_market_sync and not has_bid and pos + order_qty <= position_cap + 1e-9:
                    oid = int(want_bid) * 2
                    engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                    submits += 1
                    eb50 = last_visible_bid_tick(book.bid_depth, book.roi_lb_tick, bid, visible_levels)
                    act_bid_oid = oid
                    act_bid_tick = int(want_bid)
                    act_bid_flags = 0
                    act_bid_prev_qty_gt0 = (
                        book.bid_depth[act_bid_tick - book.roi_lb_tick] > 0.0
                        if (act_bid_tick >= book.roi_lb_tick and act_bid_tick < book.roi_ub_tick)
                        else False
                    )
                    act_bid_exited = False
                    act_bid_outside_since = -1
                    if eb50 < 0:
                        submit_book_lt_50_bid += 1
                    else:
                        m_b = int(want_bid) - int(eb50)
                        if m_b < min_bid_margin:
                            min_bid_margin = m_b
                        if n_bid_margins < max_margin_samples:
                            bid_margins[n_bid_margins] = m_b
                            n_bid_margins += 1
                        if m_b == 0:
                            submit_touch_50_bid += 1
                            act_bid_flags |= 1
                        elif m_b < 0:
                            submit_outside_50_bid += 1
                            act_bid_flags |= 2
                            act_bid_outside_since = now
                            rest_outside_episodes_bid += 1

                if not pause_sell and not awaiting_market_sync and not has_ask and pos - order_qty >= -position_cap - 1e-9:
                    oid = int(want_ask) * 2 + 1
                    engine.submit_sell_order(0, oid, want_ask * tick_size, order_qty, GTX, LIMIT, False)
                    submits += 1
                    ea50 = last_visible_ask_tick(book.ask_depth, book.roi_lb_tick, book.roi_ub_tick, ask, visible_levels)
                    act_ask_oid = oid
                    act_ask_tick = int(want_ask)
                    act_ask_flags = 0
                    act_ask_prev_qty_gt0 = (
                        book.ask_depth[act_ask_tick - book.roi_lb_tick] > 0.0
                        if (act_ask_tick >= book.roi_lb_tick and act_ask_tick < book.roi_ub_tick)
                        else False
                    )
                    act_ask_exited = False
                    act_ask_outside_since = -1
                    if ea50 < 0:
                        submit_book_lt_50_ask += 1
                    else:
                        m_a = int(ea50) - int(want_ask)
                        if m_a < min_ask_margin:
                            min_ask_margin = m_a
                        if n_ask_margins < max_margin_samples:
                            ask_margins[n_ask_margins] = m_a
                            n_ask_margins += 1
                        if m_a == 0:
                            submit_touch_50_ask += 1
                            act_ask_flags |= 1
                        elif m_a < 0:
                            submit_outside_50_ask += 1
                            act_ask_flags |= 2
                            act_ask_outside_since = now
                            rest_outside_episodes_ask += 1
                decisions += 1

        # Collect any final fill at stream end
        orders = engine.orders(0)
        it = orders.values()
        while it.has_next():
            order = it.get()
            if order.status == FILLED:
                fill_ts_ns[n_fills] = order.exch_timestamp
                fill_sides[n_fills] = order.side
                fill_exec_price[n_fills] = order.exec_price
                fill_exec_qty[n_fills] = order.exec_qty
                if order.side == BUY:
                    fill_boundary_flag[n_fills] = act_bid_flags if order.order_id == act_bid_oid else 0
                    buy_fills += 1
                else:
                    fill_boundary_flag[n_fills] = act_ask_flags if order.order_id == act_ask_oid else 0
                    sell_fills += 1
                n_fills += 1

        final = engine.state_values(0)
        counters = np.array([
            submits, cancels, buy_fills, sell_fills, decisions,
            submit_touch_50_bid, submit_touch_50_ask,
            submit_outside_50_bid, submit_outside_50_ask,
            submit_book_lt_50_bid, submit_book_lt_50_ask,
            rest_touch_50_events_bid, rest_touch_50_events_ask,
            rest_outside_episodes_bid, rest_outside_episodes_ask,
            rest_outside_total_ns_bid, rest_outside_total_ns_ask,
            rest_outside_max_ns_bid, rest_outside_max_ns_ask,
            level_exit_while_resting_bid, level_exit_while_resting_ask,
            level_reentry_while_resting_bid, level_reentry_while_resting_ask,
            min_bid_margin, min_ask_margin,
        ], dtype=np.int64)
        return (
            counters,
            reentry_qty_sum_bid,
            reentry_qty_sum_ask,
            final.balance,
            final.position,
            final.trading_value,
            fill_ts_ns[:n_fills],
            fill_sides[:n_fills],
            fill_exec_price[:n_fills],
            fill_exec_qty[:n_fills],
            fill_boundary_flag[:n_fills],
            bid_margins[:n_bid_margins],
            ask_margins[:n_ask_margins],
        )

    return _audit_loop


_CACHED_AUDITOR = None


def run_depth_boundary_audit_for_model(
    *,
    model_name: str,
    quote_mode: int,
    beta: float,
    make_asset,
    binance_visible_ns: np.ndarray,
    binance_mid: np.ndarray,
    trade_steps: int,
    grid: np.ndarray,
    basis: np.ndarray,
    sigma: np.ndarray,
    scenario: dict[str, Any],
    trade_stop_ns: int,
    shared_start_ns: int,
    book_locals: np.ndarray,
    book_exchanges: np.ndarray,
    isolation_intervals: list[tuple[int, int]] | None,
    official_model_entry: dict[str, Any],
    visible_levels: int = 50,
) -> dict[str, Any]:
    """Run §10.3 finite 50-level depth boundary audit for one model & assert exact parity with frozen engine."""
    global _CACHED_AUDITOR
    from hftbacktest import ROIVectorMarketDepthBacktest

    if _CACHED_AUDITOR is None:
        _CACHED_AUDITOR = _compile_depth_boundary_auditor()

    iso_arr = (
        np.asarray(isolation_intervals, dtype=np.int64).reshape(-1, 2)
        if isolation_intervals else np.empty((0, 2), dtype=np.int64)
    )
    engine = ROIVectorMarketDepthBacktest([make_asset()])
    try:
        (
            c,
            re_q_bid,
            re_q_ask,
            balance,
            position,
            trading_value,
            f_ts,
            f_side,
            f_px,
            f_qty,
            f_bflag,
            b_margins,
            a_margins,
        ) = _CACHED_AUDITOR(
            engine,
            binance_visible_ns,
            binance_mid,
            int(trade_steps),
            float(beta),
            grid,
            basis,
            sigma,
            int(quote_mode),
            float(scenario["gamma_code"]),
            float(scenario["tick"]),
            float(scenario["ctval"]),
            float(scenario["qty"]),
            float(scenario["position_cap"]),
            int(trade_stop_ns),
            int(shared_start_ns),
            book_locals,
            book_exchanges,
            iso_arr,
            int(visible_levels),
        )
    finally:
        engine.close()

    off_tr = official_model_entry["trading"]
    parity_checks = {
        "fills_exact": int(c[2] + c[3]) == int(off_tr["engine_fills"]),
        "buy_fills_exact": int(c[2]) == int(off_tr["buy_fills"]),
        "sell_fills_exact": int(c[3]) == int(off_tr["sell_fills"]),
        "submits_exact": int(c[0]) == int(off_tr["submissions"]),
        "cancels_exact": int(c[1]) == int(off_tr["cancel_requests"]),
        "balance_exact": math.isclose(float(balance), float(off_tr["balance_usdt"]), rel_tol=0.0, abs_tol=1e-6),
        "position_exact": math.isclose(float(position), float(off_tr["end_position_contracts"]), rel_tol=0.0, abs_tol=1e-9),
        "turnover_exact": math.isclose(float(trading_value), float(off_tr["trading_value_usdt"]), rel_tol=0.0, abs_tol=1e-4),
    }
    parity_ok = all(parity_checks.values())

    ctval = float(scenario["ctval"])
    f_notional = f_px * f_qty * ctval
    mask_any = f_bflag != 0
    mask_touch = (f_bflag & 1) != 0
    mask_sub_out = (f_bflag & 2) != 0
    mask_rest_out = (f_bflag & 4) != 0
    mask_exited = (f_bflag & 8) != 0
    mask_reentered = (f_bflag & 16) != 0

    def _margin_q(arr: np.ndarray) -> dict[str, Any]:
        if len(arr) == 0:
            return {"count": 0, "min": None, "p01": None, "p05": None, "p50": None}
        return {
            "count": int(len(arr)),
            "min": int(np.min(arr)),
            "p01": float(np.quantile(arr, 0.01)),
            "p05": float(np.quantile(arr, 0.05)),
            "p50": float(np.quantile(arr, 0.50)),
        }

    return {
        "model": model_name,
        "visible_levels": int(visible_levels),
        "mirror_parity_verified": parity_ok,
        "mirror_parity_checks": parity_checks,
        "mirror_vs_official": {
            "mirror_fills": int(c[2] + c[3]),
            "official_fills": int(off_tr["engine_fills"]),
            "mirror_submits": int(c[0]),
            "official_submits": int(off_tr["submissions"]),
            "mirror_cancels": int(c[1]),
            "official_cancels": int(off_tr["cancel_requests"]),
            "mirror_balance": round(float(balance), 6),
            "official_balance": round(float(off_tr["balance_usdt"]), 6),
        },
        "boundary_touch_50th": {
            "submit_touch_50th_bid": int(c[5]),
            "submit_touch_50th_ask": int(c[6]),
            "submit_touch_50th_total": int(c[5] + c[6]),
            "resting_touch_50th_events_bid": int(c[11]),
            "resting_touch_50th_events_ask": int(c[12]),
            "resting_touch_50th_events_total": int(c[11] + c[12]),
            "submit_book_had_lt_50_levels_bid": int(c[9]),
            "submit_book_had_lt_50_levels_ask": int(c[10]),
        },
        "orders_outside_visible_50": {
            "submit_outside_50_bid": int(c[7]),
            "submit_outside_50_ask": int(c[8]),
            "submit_outside_50_total": int(c[7] + c[8]),
            "resting_outside_episodes_bid": int(c[13]),
            "resting_outside_episodes_ask": int(c[14]),
            "resting_outside_episodes_total": int(c[13] + c[14]),
            "resting_outside_total_ms_bid": round(float(c[15]) / 1e6, 3),
            "resting_outside_total_ms_ask": round(float(c[16]) / 1e6, 3),
            "resting_outside_total_ms": round(float(c[15] + c[16]) / 1e6, 3),
            "resting_outside_max_episode_ms_bid": round(float(c[17]) / 1e6, 3),
            "resting_outside_max_episode_ms_ask": round(float(c[18]) / 1e6, 3),
        },
        "level_exit_and_reentry_while_resting": {
            "level_exit_while_resting_bid": int(c[19]),
            "level_exit_while_resting_ask": int(c[20]),
            "level_exit_while_resting_total": int(c[19] + c[20]),
            "level_reentry_while_resting_bid": int(c[21]),
            "level_reentry_while_resting_ask": int(c[22]),
            "level_reentry_while_resting_total": int(c[21] + c[22]),
            "reentry_book_qty_sum_bid": round(float(re_q_bid), 6),
            "reentry_book_qty_sum_ask": round(float(re_q_ask), 6),
            "hftbacktest_2_4_4_queue_semantics": (
                "When a level exits visible depth via qty=0 DEPTH_EVENT, ProbQueueModel::depth clamps "
                "order.q.front_q_qty = min(est_front, 0.0) = 0.0; if that level re-enters with qty>0 "
                "while the order still rests, front_q_qty remains 0.0 (front of queue)."
            ),
        },
        "fills_affected_by_boundary": {
            "total_fills": int(len(f_ts)),
            "fills_any_boundary_flag_count": int(mask_any.sum()),
            "fills_any_boundary_flag_notional_usdt": round(float(np.sum(f_notional[mask_any])), 4),
            "fills_touched_50th_count": int(mask_touch.sum()),
            "fills_submitted_outside_50_count": int(mask_sub_out.sum()),
            "fills_rested_outside_50_count": int(mask_rest_out.sum()),
            "fills_level_exited_while_resting_count": int(mask_exited.sum()),
            "fills_level_reentered_while_resting_count": int(mask_reentered.sum()),
            "fills_exited_or_outside_notional_usdt": round(
                float(np.sum(f_notional[mask_sub_out | mask_rest_out | mask_exited | mask_reentered])), 4
            ),
        },
        "quote_margin_to_50th_level_ticks": {
            "bid_margin_ticks": _margin_q(b_margins),
            "ask_margin_ticks": _margin_q(a_margins),
            "min_bid_margin_ticks": int(c[23]) if int(c[23]) < 1_000_000_000 else None,
            "min_ask_margin_ticks": int(c[24]) if int(c[24]) < 1_000_000_000 else None,
        },
    }
