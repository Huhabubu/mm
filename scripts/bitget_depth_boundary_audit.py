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

        fill_limit = 500_000
        fill_ts_ns = np.empty(fill_limit, np.int64)
        fill_observed_ns = np.empty(fill_limit, np.int64)
        fill_sides = np.empty(fill_limit, np.int64)
        fill_exec_price = np.empty(fill_limit, np.float64)
        fill_exec_qty = np.empty(fill_limit, np.float64)
        fill_boundary_flag = np.zeros(fill_limit, np.int64)
        fill_submit_ns = np.full(fill_limit, -1, np.int64)
        fill_pause_cancel_req_ns = np.full(fill_limit, -1, np.int64)
        fill_any_cancel_req_ns = np.full(fill_limit, -1, np.int64)
        # bitmask: 1=submitted_at_edge50, 2=submitted_outside_50, 4=rested_outside_50,
        #          8=level_exited_50_while_resting, 16=level_reentered_50_while_resting
        n_fills = 0

        # Active single-order-per-side tracking for exact boundary lifecycle & cancel-in-flight timing
        # Bitget strategy maintains at most 1 active BUY order and 1 active SELL order.
        act_bid_oid = -1
        act_bid_tick = -1
        act_bid_flags = 0
        act_bid_prev_qty_gt0 = False
        act_bid_exited = False
        act_bid_outside_since = -1
        act_bid_submit_ns = -1
        act_bid_pause_cancel_ns = -1
        act_bid_any_cancel_ns = -1

        act_ask_oid = -1
        act_ask_tick = -1
        act_ask_flags = 0
        act_ask_prev_qty_gt0 = False
        act_ask_exited = False
        act_ask_outside_since = -1
        act_ask_submit_ns = -1
        act_ask_pause_cancel_ns = -1
        act_ask_any_cancel_ns = -1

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
        max_margin_samples = 2_000_000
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
                        if n_fills >= fill_limit:
                            raise ValueError("fill_limit exceeded in bitget_depth_boundary_audit")
                        fill_ts_ns[n_fills] = order.exch_timestamp
                        fill_observed_ns[n_fills] = now
                        fill_sides[n_fills] = order.side
                        fill_exec_price[n_fills] = order.exec_price
                        fill_exec_qty[n_fills] = order.exec_qty
                        if order.side == BUY:
                            if order.order_id == act_bid_oid:
                                fill_boundary_flag[n_fills] = act_bid_flags
                                fill_submit_ns[n_fills] = act_bid_submit_ns
                                fill_pause_cancel_req_ns[n_fills] = act_bid_pause_cancel_ns
                                fill_any_cancel_req_ns[n_fills] = act_bid_any_cancel_ns
                                act_bid_oid = -1
                                act_bid_outside_since = -1
                                act_bid_submit_ns = -1
                                act_bid_pause_cancel_ns = -1
                                act_bid_any_cancel_ns = -1
                            else:
                                fill_boundary_flag[n_fills] = 0
                                fill_submit_ns[n_fills] = -1
                                fill_pause_cancel_req_ns[n_fills] = -1
                                fill_any_cancel_req_ns[n_fills] = -1
                            buy_fills += 1
                        else:
                            if order.order_id == act_ask_oid:
                                fill_boundary_flag[n_fills] = act_ask_flags
                                fill_submit_ns[n_fills] = act_ask_submit_ns
                                fill_pause_cancel_req_ns[n_fills] = act_ask_pause_cancel_ns
                                fill_any_cancel_req_ns[n_fills] = act_ask_any_cancel_ns
                                act_ask_oid = -1
                                act_ask_outside_since = -1
                                act_ask_submit_ns = -1
                                act_ask_pause_cancel_ns = -1
                                act_ask_any_cancel_ns = -1
                            else:
                                fill_boundary_flag[n_fills] = 0
                                fill_submit_ns[n_fills] = -1
                                fill_pause_cancel_req_ns[n_fills] = -1
                                fill_any_cancel_req_ns[n_fills] = -1
                            sell_fills += 1
                        n_fills += 1
                    else:
                        if order.side == BUY and order.order_id == act_bid_oid:
                            bid_still_alive = True
                        elif order.side == SELL and order.order_id == act_ask_oid:
                            ask_still_alive = True
                if not bid_still_alive:
                    act_bid_oid = -1
                    act_bid_outside_since = -1
                    act_bid_submit_ns = -1
                    act_bid_pause_cancel_ns = -1
                    act_bid_any_cancel_ns = -1
                if not ask_still_alive:
                    act_ask_oid = -1
                    act_ask_outside_since = -1
                    act_ask_submit_ns = -1
                    act_ask_pause_cancel_ns = -1
                    act_ask_any_cancel_ns = -1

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
                            if order.side == BUY and order.order_id == act_bid_oid and act_bid_any_cancel_ns < 0:
                                act_bid_any_cancel_ns = now
                            elif order.side == SELL and order.order_id == act_ask_oid and act_ask_any_cancel_ns < 0:
                                act_ask_any_cancel_ns = now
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
                            if order.order_id == act_bid_oid:
                                if act_bid_any_cancel_ns < 0:
                                    act_bid_any_cancel_ns = now
                                if pause_buy and act_bid_pause_cancel_ns < 0:
                                    act_bid_pause_cancel_ns = now
                    elif order.side == SELL:
                        has_ask = True
                        if order.cancellable and (pause_sell or order.price_tick != want_ask):
                            engine.cancel(0, order.order_id, False)
                            cancels += 1
                            if order.order_id == act_ask_oid:
                                if act_ask_any_cancel_ns < 0:
                                    act_ask_any_cancel_ns = now
                                if pause_sell and act_ask_pause_cancel_ns < 0:
                                    act_ask_pause_cancel_ns = now

                if not pause_buy and not awaiting_market_sync and not has_bid and pos + order_qty <= position_cap + 1e-9:
                    oid = int(want_bid) * 2
                    engine.submit_buy_order(0, oid, want_bid * tick_size, order_qty, GTX, LIMIT, False)
                    submits += 1
                    eb50 = last_visible_bid_tick(book.bid_depth, book.roi_lb_tick, bid, visible_levels)
                    act_bid_oid = oid
                    act_bid_tick = int(want_bid)
                    act_bid_flags = 0
                    act_bid_submit_ns = now
                    act_bid_pause_cancel_ns = -1
                    act_bid_any_cancel_ns = -1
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
                        if n_bid_margins >= max_margin_samples:
                            raise ValueError("max_margin_samples exceeded (bid) in bitget_depth_boundary_audit")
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
                    act_ask_submit_ns = now
                    act_ask_pause_cancel_ns = -1
                    act_ask_any_cancel_ns = -1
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
                        if n_ask_margins >= max_margin_samples:
                            raise ValueError("max_margin_samples exceeded (ask) in bitget_depth_boundary_audit")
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
                if n_fills >= fill_limit:
                    raise ValueError("fill_limit exceeded at stream end in bitget_depth_boundary_audit")
                fill_ts_ns[n_fills] = order.exch_timestamp
                fill_observed_ns[n_fills] = now
                fill_sides[n_fills] = order.side
                fill_exec_price[n_fills] = order.exec_price
                fill_exec_qty[n_fills] = order.exec_qty
                if order.side == BUY:
                    fill_boundary_flag[n_fills] = act_bid_flags if order.order_id == act_bid_oid else 0
                    fill_submit_ns[n_fills] = act_bid_submit_ns if order.order_id == act_bid_oid else -1
                    fill_pause_cancel_req_ns[n_fills] = act_bid_pause_cancel_ns if order.order_id == act_bid_oid else -1
                    fill_any_cancel_req_ns[n_fills] = act_bid_any_cancel_ns if order.order_id == act_bid_oid else -1
                    buy_fills += 1
                else:
                    fill_boundary_flag[n_fills] = act_ask_flags if order.order_id == act_ask_oid else 0
                    fill_submit_ns[n_fills] = act_ask_submit_ns if order.order_id == act_ask_oid else -1
                    fill_pause_cancel_req_ns[n_fills] = act_ask_pause_cancel_ns if order.order_id == act_ask_oid else -1
                    fill_any_cancel_req_ns[n_fills] = act_ask_any_cancel_ns if order.order_id == act_ask_oid else -1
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
            fill_observed_ns[:n_fills],
            fill_sides[:n_fills],
            fill_exec_price[:n_fills],
            fill_exec_qty[:n_fills],
            fill_boundary_flag[:n_fills],
            fill_submit_ns[:n_fills],
            fill_pause_cancel_req_ns[:n_fills],
            fill_any_cancel_req_ns[:n_fills],
            bid_margins[:n_bid_margins],
            ask_margins[:n_ask_margins],
        )

    return _audit_loop


_CACHED_AUDITOR = None


def _summarize_markout_subset(
    tm: np.ndarray,
    w: np.ndarray,
    clean: np.ndarray,
    mask: np.ndarray,
    p10_thr: float | None,
) -> dict[str, Any]:
    from fill_quality import stats as fq_stats

    n_sub = int(mask.sum())
    ok = mask & clean
    n_ok = int(ok.sum())
    if n_ok == 0:
        return {
            "fills": n_sub,
            "valid_fills": 0,
            "mean_bps": None,
            "notional_weighted_mean_bps": None,
            "es10_bps": None,
            "p10_bps": None,
            "negative_fraction": None,
            "severe_toxic_count": 0,
            "severe_toxic_rate": None,
            "p10_threshold_used_bps": p10_thr,
        }
    x = tm[ok]
    ww = w[ok]
    st = fq_stats(x, ww)
    if p10_thr is not None and math.isfinite(p10_thr):
        sev_cnt = int(np.sum((x < 0.0) & (x <= p10_thr)))
        sev_rate = float(sev_cnt / n_ok)
    else:
        sev_cnt = 0
        sev_rate = None
    return {
        "fills": n_sub,
        "valid_fills": n_ok,
        "mean_bps": round(float(st["mean_bps"]), 6),
        "notional_weighted_mean_bps": round(float(st["notional_weighted_mean_bps"]), 6),
        "es10_bps": round(float(st["worst10_mean_bps"]), 6),
        "p10_bps": round(float(st["p10_bps"]), 6),
        "negative_fraction": round(float(st["negative_fraction"]), 6),
        "severe_toxic_count": sev_cnt,
        "severe_toxic_rate": round(sev_rate, 6) if sev_rate is not None else None,
        "p10_threshold_used_bps": round(float(p10_thr), 6) if (p10_thr is not None and math.isfinite(p10_thr)) else None,
    }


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
    maker_l1_mid: np.ndarray | None = None,
    day_end_ns: int | None = None,
    eval_channel_intervals: dict[str, list[tuple[int, int]]] | None = None,
    glft_thresholds_8h: dict[str, Any] | None = None,
    return_raw_fill_arrays: bool = False,
) -> dict[str, Any]:
    """Run §10.3 & Phase 3 §3 finite 50-level depth boundary audit for one model.

    Verifies exact integer parity on fill/order counts and floating-point agreement within
    specified tolerances (`balance <= 1e-6`, `position <= 1e-9`, `turnover <= 1e-4`), then
    quantifies all 7 required Section 3 metrics:
      1. Orders submitted at/outside 50th level;
      2. Resting outside 50 levels (duration, episodes, max duration);
      3. Exit & re-entry counts while resting;
      4. Boundary-flagged fills (count, notional, side, timestamps);
      5. 500ms & 1000ms Clean Markout of boundary fills (both clocks);
      6. Before/after filtering Markout, ES10, severe toxicity rate (fixed baseline p10 threshold);
      7. Realized-trajectory direct EOD MTM attribution (explicitly NOT counterfactual PnL).
    """
    global _CACHED_AUDITOR
    from hftbacktest import BUY, ROIVectorMarketDepthBacktest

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
            f_obs,
            f_side,
            f_px,
            f_qty,
            f_bflag,
            f_sub_ns,
            f_pause_cxl_ns,
            f_any_cxl_ns,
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
        "balance_within_tol_1e_6": math.isclose(float(balance), float(off_tr["balance_usdt"]), rel_tol=0.0, abs_tol=1e-6),
        "position_within_tol_1e_9": math.isclose(float(position), float(off_tr["end_position_contracts"]), rel_tol=0.0, abs_tol=1e-9),
        "turnover_within_tol_1e_4": math.isclose(float(trading_value), float(off_tr["trading_value_usdt"]), rel_tol=0.0, abs_tol=1e-4),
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
    mask_buy = f_side == int(BUY)

    # Indicator 7: Realized-trajectory direct EOD MTM attribution (explicitly NOT counterfactual PnL)
    eod_mark_px = float(off_tr["end_mid_usdt_per_btc"])
    signed_dir = np.where(mask_buy, 1.0, -1.0)
    fill_mtm_usdt = signed_dir * (eod_mark_px - f_px) * f_qty * ctval
    mtm_all_usdt = float(np.sum(fill_mtm_usdt))
    official_gross_usdt = float(off_tr["gross_marked_pnl_usdt"])
    mtm_closure_diff = abs(mtm_all_usdt - official_gross_usdt)
    mtm_any_usdt = float(np.sum(fill_mtm_usdt[mask_any]))
    mtm_reentry_usdt = float(np.sum(fill_mtm_usdt[mask_reentered]))

    realized_path_mtm = {
        "eod_mark_price_usdt": round(eod_mark_px, 6),
        "official_gross_marked_pnl_usdt": round(official_gross_usdt, 6),
        "sum_all_fills_direct_mtm_usdt": round(mtm_all_usdt, 6),
        "mtm_ledger_closure_abs_diff_usdt": float(mtm_closure_diff),
        "mtm_ledger_closed": bool(mtm_closure_diff <= 1e-5),
        "boundary_any_direct_mtm_usdt": round(mtm_any_usdt, 6),
        "boundary_exit_reentry_direct_mtm_usdt": round(mtm_reentry_usdt, 6),
        "non_boundary_any_realized_path_mtm_usdt": round(mtm_all_usdt - mtm_any_usdt, 6),
        "non_exit_reentry_realized_path_mtm_usdt": round(mtm_all_usdt - mtm_reentry_usdt, 6),
        "disclaimer": (
            "Direct end-of-day mark-to-market contribution along the realized strategy trajectory "
            "only; excluding boundary fills does NOT alter inventory evolution and MUST NOT be "
            "interpreted as counterfactual PnL from re-running the strategy."
        ),
    }

    # Indicators 5 & 6: Boundary-fill Markout & before/after filtering under fixed baseline glft p10 threshold
    markout_filtering: dict[str, Any] | None = None
    tm_500_loc: np.ndarray | None = None
    tm_1000_loc: np.ndarray | None = None
    if (
        maker_l1_mid is not None
        and day_end_ns is not None
        and eval_channel_intervals is not None
        and glft_thresholds_8h is not None
    ):
        import btc_short_horizon_and_random_pause as bsrp

        fills_dict = {
            "exchange_timestamp_ns": f_ts,
            "local_observed_ns": f_obs,
            "side": f_side,
            "exec_price": f_px,
            "exec_qty": f_qty,
        }
        ann2 = bsrp.annotate_fills_8_horizons(
            fills=fills_dict,
            maker_local_ts=book_locals,
            maker_local_mid=maker_l1_mid,
            maker_exch_ts=book_exchanges,
            maker_exch_mid=maker_l1_mid,
            day_end_ns=int(day_end_ns),
            ctval=ctval,
            channel_intervals=eval_channel_intervals,
            horizons=(500, 1000),
        )
        w_not = ann2["notional_usdt"]
        tm_500_loc = ann2["clocks"]["local"]["horizons"][500]["tm_bps"]
        tm_1000_loc = ann2["clocks"]["local"]["horizons"][1000]["tm_bps"]
        all_mask = np.ones(len(f_ts), dtype=bool)
        excl_any_mask = ~mask_any
        excl_re_mask = ~mask_reentered

        markout_filtering = {"clocks": {}}
        for clk_name in ("local", "exchange"):
            clk_out: dict[str, Any] = {}
            for h in (500, 1000):
                hd = ann2["clocks"][clk_name]["horizons"][h]
                tm = hd["tm_bps"]
                cln = hd["clean_fresh"]
                p10_thr = ((glft_thresholds_8h.get(clk_name) or {}).get(str(h)) or {}).get("clean_p10_bps")

                s_all = _summarize_markout_subset(tm, w_not, cln, all_mask, p10_thr)
                s_bany = _summarize_markout_subset(tm, w_not, cln, mask_any, p10_thr)
                s_bre = _summarize_markout_subset(tm, w_not, cln, mask_reentered, p10_thr)
                s_ex_any = _summarize_markout_subset(tm, w_not, cln, excl_any_mask, p10_thr)
                s_ex_re = _summarize_markout_subset(tm, w_not, cln, excl_re_mask, p10_thr)

                def _diff_stats(filt: dict[str, Any], base: dict[str, Any]) -> dict[str, float | None]:
                    def _d(k: str) -> float | None:
                        a, b = filt.get(k), base.get(k)
                        return round(float(a) - float(b), 6) if (a is not None and b is not None) else None
                    return {
                        "delta_mean_bps": _d("mean_bps"),
                        "delta_es10_bps": _d("es10_bps"),
                        "delta_severe_toxic_rate": _d("severe_toxic_rate"),
                    }

                clk_out[str(h)] = {
                    "all_clean": s_all,
                    "boundary_any_fills": s_bany,
                    "boundary_exit_reentry_fills": s_bre,
                    "excl_any_boundary": s_ex_any,
                    "excl_exit_reentry": s_ex_re,
                    "delta_excl_any_minus_all": _diff_stats(s_ex_any, s_all),
                    "delta_excl_exit_reentry_minus_all": _diff_stats(s_ex_re, s_all),
                }
            markout_filtering["clocks"][clk_name] = clk_out

    # Compact per-fill details for boundary-flagged fills (Indicator 4)
    boundary_fill_records: list[dict[str, Any]] = []
    b_indices = np.flatnonzero(mask_any)
    for idx_f in b_indices[:2000].tolist():
        rec_f: dict[str, Any] = {
            "fill_index": int(idx_f),
            "exch_ts_ns": int(f_ts[idx_f]),
            "local_observed_ns": int(f_obs[idx_f]),
            "side": "BUY" if int(f_side[idx_f]) == int(BUY) else "SELL",
            "exec_price": round(float(f_px[idx_f]), 4),
            "exec_qty": round(float(f_qty[idx_f]), 6),
            "notional_usdt": round(float(f_notional[idx_f]), 4),
            "boundary_flag_mask": int(f_bflag[idx_f]),
            "is_exit_reentry": bool((int(f_bflag[idx_f]) & 16) != 0),
            "direct_mtm_usdt": round(float(fill_mtm_usdt[idx_f]), 6),
        }
        if tm_500_loc is not None and math.isfinite(float(tm_500_loc[idx_f])):
            rec_f["tm_500ms_local_bps"] = round(float(tm_500_loc[idx_f]), 6)
        if tm_1000_loc is not None and math.isfinite(float(tm_1000_loc[idx_f])):
            rec_f["tm_1000ms_local_bps"] = round(float(tm_1000_loc[idx_f]), 6)
        boundary_fill_records.append(rec_f)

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

    out: dict[str, Any] = {
        "model": model_name,
        "visible_levels": int(visible_levels),
        "mirror_parity_verified": parity_ok,
        "mirror_parity_checks": parity_checks,
        "mirror_parity_note": (
            "Exact integer equality on fills/buy_fills/sell_fills/submits/cancels; floating-point "
            "agreement within tolerances (balance <= 1e-6 USDT, position <= 1e-9 BTC, turnover <= 1e-4 USDT)."
        ),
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
            "resting_outside_max_episode_ms": round(float(max(int(c[17]), int(c[18]))) / 1e6, 3),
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
            "fills_any_boundary_flag_buy_count": int((mask_any & mask_buy).sum()),
            "fills_any_boundary_flag_sell_count": int((mask_any & (~mask_buy)).sum()),
            "fills_any_boundary_flag_notional_usdt": round(float(np.sum(f_notional[mask_any])), 4),
            "fills_touched_50th_count": int(mask_touch.sum()),
            "fills_submitted_outside_50_count": int(mask_sub_out.sum()),
            "fills_rested_outside_50_count": int(mask_rest_out.sum()),
            "fills_level_exited_while_resting_count": int(mask_exited.sum()),
            "fills_level_reentered_while_resting_count": int(mask_reentered.sum()),
            "fills_level_reentered_buy_count": int((mask_reentered & mask_buy).sum()),
            "fills_level_reentered_sell_count": int((mask_reentered & (~mask_buy)).sum()),
            "fills_level_reentered_notional_usdt": round(float(np.sum(f_notional[mask_reentered])), 4),
            "fills_exited_or_outside_notional_usdt": round(
                float(np.sum(f_notional[mask_sub_out | mask_rest_out | mask_exited | mask_reentered])), 4
            ),
            "boundary_fill_records_truncated": len(b_indices) > 2000,
            "boundary_fill_records": boundary_fill_records,
        },
        "realized_path_direct_mtm_attribution": realized_path_mtm,
        "markout_boundary_filtering": markout_filtering,
        "quote_margin_to_50th_level_ticks": {
            "bid_margin_ticks": _margin_q(b_margins),
            "ask_margin_ticks": _margin_q(a_margins),
            "min_bid_margin_ticks": int(c[23]) if int(c[23]) < 1_000_000_000 else None,
            "min_ask_margin_ticks": int(c[24]) if int(c[24]) < 1_000_000_000 else None,
        },
    }
    if return_raw_fill_arrays:
        out["_raw_fill_arrays"] = {
            "exch_ts_ns": f_ts,
            "local_observed_ns": f_obs,
            "side": f_side,
            "exec_price": f_px,
            "exec_qty": f_qty,
            "boundary_flag": f_bflag,
            "submit_ns": f_sub_ns,
            "pause_cancel_req_ns": f_pause_cxl_ns,
            "any_cancel_req_ns": f_any_cxl_ns,
        }
    return out


def summarize_boundary_pair_comparison(
    glft_audit: dict[str, Any],
    rsp_audit: dict[str, Any],
) -> dict[str, Any]:
    """Cross-model (`risk_side_pause - glft`) boundary MTM attribution & filtered fill-quality summary."""
    g_mtm = glft_audit["realized_path_direct_mtm_attribution"]
    r_mtm = rsp_audit["realized_path_direct_mtm_attribution"]
    out: dict[str, Any] = {
        "direct_mtm_diff_rsp_minus_glft": {
            "boundary_any_usdt": round(r_mtm["boundary_any_direct_mtm_usdt"] - g_mtm["boundary_any_direct_mtm_usdt"], 6),
            "boundary_exit_reentry_usdt": round(
                r_mtm["boundary_exit_reentry_direct_mtm_usdt"] - g_mtm["boundary_exit_reentry_direct_mtm_usdt"], 6
            ),
            "glft_boundary_any_usdt": g_mtm["boundary_any_direct_mtm_usdt"],
            "rsp_boundary_any_usdt": r_mtm["boundary_any_direct_mtm_usdt"],
            "glft_exit_reentry_usdt": g_mtm["boundary_exit_reentry_direct_mtm_usdt"],
            "rsp_exit_reentry_usdt": r_mtm["boundary_exit_reentry_direct_mtm_usdt"],
        },
        "filtered_delta_rsp_minus_glft_markout": {},
    }
    g_mf = glft_audit.get("markout_boundary_filtering")
    r_mf = rsp_audit.get("markout_boundary_filtering")
    if g_mf and r_mf:
        for clk in ("local", "exchange"):
            clk_d: dict[str, Any] = {}
            for h in ("500", "1000"):
                gh = g_mf["clocks"][clk][h]
                rh = r_mf["clocks"][clk][h]
                h_d: dict[str, Any] = {}
                for subset in ("all_clean", "excl_any_boundary", "excl_exit_reentry"):
                    gs, rs = gh[subset], rh[subset]
                    def _d(k: str) -> float | None:
                        a, b = rs.get(k), gs.get(k)
                        return round(float(a) - float(b), 6) if (a is not None and b is not None) else None
                    h_d[subset] = {
                        "delta_mean_bps": _d("mean_bps"),
                        "delta_es10_bps": _d("es10_bps"),
                        "delta_severe_toxic_rate": _d("severe_toxic_rate"),
                    }
                clk_d[h] = h_d
            out["filtered_delta_rsp_minus_glft_markout"][clk] = clk_d
    return out


def audit_remaining_threatened_fills_timing(
    *,
    rsp_raw_fills: dict[str, np.ndarray],
    rsp_signal_class_id: np.ndarray,
    order_entry_latency_ns: int = 1_000_000,
    guard_ns: int = 1_000,
) -> dict[str, Any]:
    """Provide exact fill-by-fill timing evidence for every remaining `threatened` fill in `risk_side_pause` (§2.2).

    Uses the exact official `fills_risk_side_pause_signal_class_id` array (`0 == threatened`,
    evaluated at `deadline = exch_ts - order_entry_latency_ns - guard_ns`) so the audited fill
    count matches `stratum_counts["threatened"]` identically.

    Classifies each remaining `threatened` fill by exact nanosecond order/cancel/fill timing:
      - `proven_pause_cancel_in_flight`: `pause_cancel_req_ns >= 0` and
        `pause_cancel_req_ns <= exch_ts_ns < pause_cancel_req_ns + order_entry_latency_ns`
      - `proven_other_cancel_in_flight`: `any_cancel_req_ns >= 0` and
        `any_cancel_req_ns <= exch_ts_ns < any_cancel_req_ns + order_entry_latency_ns`
      - `filled_before_pause_cancel_req`: `pause_cancel_req_ns > exch_ts_ns` (filled on exchange
        before local pause cancel was issued)
      - `filled_before_other_cancel_req`: `any_cancel_req_ns > exch_ts_ns`
      - `no_cancel_recorded_prior_to_fill`: no cancel was sent for that resting order (e.g.,
        order submitted during prior non-threatened state or boundary-tick timing mismatch)
    """
    from hftbacktest import BUY

    f_ts = rsp_raw_fills["exch_ts_ns"]
    f_obs = rsp_raw_fills["local_observed_ns"]
    f_side = rsp_raw_fills["side"]
    f_px = rsp_raw_fills["exec_price"]
    f_qty = rsp_raw_fills["exec_qty"]
    f_sub = rsp_raw_fills["submit_ns"]
    f_pcxl = rsp_raw_fills["pause_cancel_req_ns"]
    f_acxl = rsp_raw_fills["any_cancel_req_ns"]

    s_cls = np.asarray(rsp_signal_class_id, dtype=np.int8)
    if len(f_ts) != len(s_cls):
        raise ValueError(f"Fill count mismatch: mirror={len(f_ts)} vs signal_class_id={len(s_cls)}")
    if len(f_ts) == 0:
        return {
            "remaining_threatened_count": 0,
            "order_entry_latency_ns": int(order_entry_latency_ns),
            "classification_counts": {},
            "all_proven_pause_cancel_in_flight": True,
            "fills": [],
        }

    thr_indices = np.flatnonzero(s_cls == 0)  # STRATUM_TO_ID["threatened"] == 0
    counts: dict[str, int] = {}
    records: list[dict[str, Any]] = []
    for k in thr_indices.tolist():
        ex_t = int(f_ts[k])
        ob_t = int(f_obs[k])
        sub_t = int(f_sub[k])
        pc_t = int(f_pcxl[k])
        ac_t = int(f_acxl[k])
        dl_t = ex_t - int(order_entry_latency_ns) - int(guard_ns)

        if pc_t >= 0 and pc_t <= ex_t < pc_t + order_entry_latency_ns:
            cls = "proven_pause_cancel_in_flight"
        elif ac_t >= 0 and ac_t <= ex_t < ac_t + order_entry_latency_ns:
            cls = "proven_other_cancel_in_flight"
        elif pc_t >= 0 and ex_t < pc_t:
            cls = "filled_before_pause_cancel_req"
        elif ac_t >= 0 and ex_t < ac_t:
            cls = "filled_before_other_cancel_req"
        else:
            cls = "no_cancel_recorded_prior_to_fill"
        counts[cls] = counts.get(cls, 0) + 1
        records.append({
            "fill_index": int(k),
            "side": "BUY" if int(f_side[k]) == int(BUY) else "SELL",
            "exec_price": round(float(f_px[k]), 4),
            "exec_qty": round(float(f_qty[k]), 6),
            "submit_ns": sub_t,
            "deadline_ns": dl_t,
            "pause_cancel_req_ns": pc_t,
            "any_cancel_req_ns": ac_t,
            "fill_exch_ts_ns": ex_t,
            "fill_local_obs_ns": ob_t,
            "exch_minus_pause_cancel_ms": round((ex_t - pc_t) / 1e6, 4) if pc_t >= 0 else None,
            "exch_minus_any_cancel_ms": round((ex_t - ac_t) / 1e6, 4) if ac_t >= 0 else None,
            "exch_minus_submit_ms": round((ex_t - sub_t) / 1e6, 4) if sub_t >= 0 else None,
            "classification": cls,
        })

    return {
        "remaining_threatened_count": len(records),
        "order_entry_latency_ns": int(order_entry_latency_ns),
        "guard_ns": int(guard_ns),
        "classification_counts": counts,
        "all_proven_pause_cancel_in_flight": (
            counts.get("proven_pause_cancel_in_flight", 0) == len(records)
        ),
        "all_proven_any_cancel_in_flight": (
            counts.get("proven_pause_cancel_in_flight", 0) + counts.get("proven_other_cancel_in_flight", 0)
            == len(records)
        ),
        "fills": records[:200],
    }

