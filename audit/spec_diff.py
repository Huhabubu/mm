"""Contract specification raw-JSON diff helper (D07 Black Box #4).

Compares archived raw REST contract-spec snapshots under `meta/specs/` (in particular
the 2026-11-26T00:00Z vs 2026-11-26T06:09:05Z simultaneous spec_change_events across
all 4 exchanges) without downloading any raw market `.tsv.zst` files.

Separates:
  1. Top-level volatile fields (e.g., `serverTime`, `time`, `requestTime`).
  2. Economic / non-economic field diffs on the 6 target symbols (BTC/ETH/SOL/DOGE/XRP/SUI).
  3. Changes confined strictly to non-target symbols.
"""
from __future__ import annotations

from collections import Counter
import hashlib
import json
from pathlib import Path
import tempfile
import time
from typing import Any

from scripts.tokyo_l2_raw_audit import (
    ALL_EXCHANGES,
    ALL_SYMBOLS,
    BINANCE,
    BITGET,
    BYBIT,
    GATE,
    norm_base_symbol,
)

# Economic fields that affect orderbook pricing, lot sizing, contract value, or fee accounting
ECONOMIC_FIELD_HINTS = frozenset({
    "tickSize", "stepSize", "minQty", "maxQty", "minNotional", "contractType", "status",
    "pricePrecision", "quantityPrecision", "baseAsset", "quoteAsset", "marginAsset",
    "order_price_round", "quanto_multiplier", "order_size_min", "order_size_max",
    "maker_fee_rate", "taker_fee_rate", "in_delisting", "enable_decimal",
    "priceFilter", "lotSizeFilter", "contractType", "settleCoin", "baseCoin", "quoteCoin",
    "pricePlace", "priceEndStep", "volumePlace", "sizeMultiplier", "minTradeNum",
    "symbolStatus", "makerFeeRate", "takerFeeRate", "priceScale",
})


def _extract_top_and_symbol_map(exchange: str, raw: Any) -> tuple[dict[str, Any], dict[str, dict[str, Any]]]:
    """Return `(top_level_scalars, {native_symbol: symbol_obj})` for an exchange spec JSON."""
    top: dict[str, Any] = {}
    sym_map: dict[str, dict[str, Any]] = {}
    if exchange == BINANCE and isinstance(raw, dict):
        for k, v in raw.items():
            if k != "symbols":
                top[k] = v
        for item in raw.get("symbols") or ():
            if isinstance(item, dict) and item.get("symbol"):
                sym_map[str(item["symbol"])] = item
    elif exchange == GATE:
        rows = raw if isinstance(raw, list) else (raw.get("data") or raw.get("contracts") or [])
        if isinstance(raw, dict):
            top = {k: v for k, v in raw.items() if k not in ("data", "contracts")}
        for item in rows:
            if isinstance(item, dict) and item.get("name"):
                sym_map[str(item["name"])] = item
    elif exchange == BYBIT and isinstance(raw, dict):
        for k, v in raw.items():
            if k != "result":
                top[k] = v
        res = raw.get("result") or {}
        if isinstance(res, dict):
            for k, v in res.items():
                if k != "list":
                    top[f"result.{k}"] = v
            for item in res.get("list") or ():
                if isinstance(item, dict) and item.get("symbol"):
                    sym_map[str(item["symbol"])] = item
    elif exchange == BITGET and isinstance(raw, dict):
        for k, v in raw.items():
            if k != "data":
                top[k] = v
        for item in raw.get("data") or ():
            if isinstance(item, dict) and item.get("symbol"):
                sym_map[str(item["symbol"])] = item
    return top, sym_map


def _diff_flat_dict(a: dict[str, Any], b: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Field-level diff between two JSON objects (returns `{field: {before, after}}`)."""
    diffs: dict[str, dict[str, Any]] = {}
    for k in sorted(set(a.keys()) | set(b.keys())):
        va = a.get(k)
        vb = b.get(k)
        if va != vb:
            diffs[k] = {"before": va, "after": vb}
    return diffs


def _canonical_target_native_map(sym_map: dict[str, dict[str, Any]]) -> dict[str, tuple[str, dict[str, Any]]]:
    """Map normalized base symbol (BTC..SUI) to `(native_symbol, raw_obj)` for USDT linear perp."""
    out: dict[str, tuple[str, dict[str, Any]]] = {}
    for native, obj in sym_map.items():
        # Prefer standard USDT perpetual naming (BTCUSDT, BTC_USDT) over delivery/USDC contracts
        if not (native.endswith("USDT") or native.endswith("_USDT")):
            continue
        if "-" in native:
            continue
        base = norm_base_symbol(native)
        if base in ALL_SYMBOLS and base not in out:
            out[base] = (native, obj)
    return out


def diff_spec_snapshots(
    exchange: str,
    before_raw: Any,
    after_raw: Any,
    *,
    before_label: str = "before",
    after_label: str = "after",
) -> dict[str, Any]:
    """Compare two raw exchange contract-spec JSON payloads."""
    top_a, map_a = _extract_top_and_symbol_map(exchange, before_raw)
    top_b, map_b = _extract_top_and_symbol_map(exchange, after_raw)

    top_diffs_raw = _diff_flat_dict(top_a, top_b)
    top_changed_keys = sorted(top_diffs_raw.keys())
    top_scalar_diffs = {
        k: v
        for k, v in top_diffs_raw.items()
        if not isinstance(v.get("before"), (list, dict)) and not isinstance(v.get("after"), (list, dict))
    }

    target_a = _canonical_target_native_map(map_a)
    target_b = _canonical_target_native_map(map_b)

    target_diffs: dict[str, Any] = {}
    target_economic_changed = 0
    target_any_changed = 0
    for base in ALL_SYMBOLS:
        na, oa = target_a.get(base, (None, None))
        nb, ob = target_b.get(base, (None, None))
        if oa is None and ob is None:
            target_diffs[base] = {"status": "missing_in_both"}
            continue
        if oa is None or ob is None:
            target_any_changed += 1
            target_economic_changed += 1
            target_diffs[base] = {"status": "added_or_removed", "before_native": na, "after_native": nb}
            continue
        d = _diff_flat_dict(oa, ob)
        if d:
            target_any_changed += 1
            econ_keys = [k for k in d if k in ECONOMIC_FIELD_HINTS or k == "filters"]
            if econ_keys:
                target_economic_changed += 1
            target_diffs[base] = {
                "native_symbol": nb,
                "changed_fields_count": len(d),
                "changed_fields": d,
                "economic_keys_changed": econ_keys,
            }
        else:
            target_diffs[base] = {
                "native_symbol": nb,
                "changed_fields_count": 0,
                "economic_keys_changed": [],
            }

    target_natives = {v[0] for v in target_a.values()} | {v[0] for v in target_b.values()}
    non_target_a = {k: v for k, v in map_a.items() if k not in target_natives}
    non_target_b = {k: v for k, v in map_b.items() if k not in target_natives}
    added_non_target = sorted(set(non_target_b.keys()) - set(non_target_a.keys()))
    removed_non_target = sorted(set(non_target_a.keys()) - set(non_target_b.keys()))
    non_target_field_counts: Counter[str] = Counter()
    non_target_changed_syms = 0
    for k in set(non_target_a.keys()) & set(non_target_b.keys()):
        d = _diff_flat_dict(non_target_a[k], non_target_b[k])
        if d:
            non_target_changed_syms += 1
            for fk in d:
                non_target_field_counts[fk] += 1

    return {
        "exchange": exchange,
        "before_label": before_label,
        "after_label": after_label,
        "total_symbols_before": len(map_a),
        "total_symbols_after": len(map_b),
        "top_level_changed_keys": top_changed_keys,
        "top_level_scalar_diffs": top_scalar_diffs,
        "target_symbols_any_changed": target_any_changed,
        "target_symbols_economic_changed": target_economic_changed,
        "target_symbols": target_diffs,
        "non_target_summary": {
            "added_count": len(added_non_target),
            "added_sample": added_non_target[:10],
            "removed_count": len(removed_non_target),
            "removed_sample": removed_non_target[:10],
            "changed_symbols_count": non_target_changed_syms,
            "top_changed_fields": dict(non_target_field_counts.most_common(12)),
        },
    }


def evaluate_spec_change_isolation(
    exchange: str,
    before_raw: Any,
    after_raw: Any,
    *,
    observed_wall_ns: int | None = None,
    isolation_half_window_ns: int | None = None,
    before_label: str = "before",
    after_label: str = "after",
) -> dict[str, Any]:
    """Evaluate whether a raw contract-spec hash diff requires isolation (Requirement 4).

    Rules:
      1. First inspect actual field-level economic diffs on the 6 target symbols.
      2. NEVER fabricate an isolation interval solely because the raw JSON SHA-256 changed
         (e.g., `serverTime`, dynamic mark/funding fields, or non-target symbol listings).
      3. Only when >= 1 target symbol has an actual economic spec change is `isolation_required`
         set to True, scoped strictly to ONLY the affected target symbol(s).
      4. Even when `isolation_required` is True, intervals are emitted ONLY if both
         `observed_wall_ns` and an explicit `isolation_half_window_ns > 0` are provided;
         never silently invent an arbitrary 60s outage.
    """
    diff = diff_spec_snapshots(
        exchange, before_raw, after_raw, before_label=before_label, after_label=after_label
    )
    affected_target_symbols: list[str] = []
    affected_economic_fields: dict[str, list[str]] = {}
    for sym in ALL_SYMBOLS:
        sd = diff["target_symbols"].get(sym) or {}
        econ = list(sd.get("economic_keys_changed") or ())
        if sd.get("status") == "added_or_removed":
            affected_target_symbols.append(sym)
            affected_economic_fields[sym] = ["symbol_added_or_removed"]
        elif econ:
            affected_target_symbols.append(sym)
            affected_economic_fields[sym] = econ

    isolation_required = len(affected_target_symbols) > 0
    isolation_intervals_by_symbol: dict[str, list[tuple[int, int]]] = {}
    if (
        isolation_required
        and observed_wall_ns is not None
        and isolation_half_window_ns is not None
        and isolation_half_window_ns > 0
    ):
        s_ns = int(observed_wall_ns) - int(isolation_half_window_ns)
        e_ns = int(observed_wall_ns) + int(isolation_half_window_ns)
        for sym in affected_target_symbols:
            isolation_intervals_by_symbol[sym] = [(s_ns, e_ns)]

    return {
        "exchange": exchange,
        "isolation_required": isolation_required,
        "affected_target_symbols": affected_target_symbols,
        "affected_economic_fields": affected_economic_fields,
        "isolation_intervals_by_symbol": isolation_intervals_by_symbol,
        "reason": (
            "target_symbol_economic_spec_changed"
            if isolation_required
            else "no_target_economic_spec_change_raw_hash_diff_only"
        ),
        "diff": diff,
    }


def inspect_remote_spec_event(
    remote: str,
    meta_dir: Path,
    *,
    event_ts_token: str = "20261126T060905Z",
) -> dict[str, Any]:
    """Download the before/after raw spec JSONs around `event_ts_token` for all 4 exchanges and diff them."""
    import hourly_incremental_qa as archive

    specs_dir = Path(meta_dir) / "specs"
    results: dict[str, Any] = {}
    for ex in ALL_EXCHANGES:
        metas = []
        for p in sorted(specs_dir.glob(f"{ex}_*.meta.json")):
            m = json.loads(p.read_text(encoding="utf-8"))
            metas.append((int(m.get("reply_wall_ns") or 0), p.name, m))
        metas.sort(key=lambda x: (x[0], x[1]))

        idx_after = next((i for i, (_, name, _) in enumerate(metas) if event_ts_token in name), None)
        if idx_after is None:
            results[ex] = {
                "status": "event_snapshot_not_found",
                "available_meta_files": [name for _, name, _ in metas],
            }
            continue
        if idx_after == 0:
            results[ex] = {
                "status": "no_prior_snapshot_before_event",
                "event_meta_file": metas[idx_after][1],
            }
            continue

        _, before_name, before_meta = metas[idx_after - 1]
        _, after_name, after_meta = metas[idx_after]
        before_raw_name = str(before_meta["raw_file"])
        after_raw_name = str(after_meta["raw_file"])

        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            local_b = specs_dir / before_raw_name
            local_a = specs_dir / after_raw_name
            dl_bytes = 0
            if local_b.is_file():
                b_bytes = local_b.read_bytes()
            else:
                bp = tdp / before_raw_name
                archive._download_with_retry(remote, "meta/specs/" + before_raw_name, bp, retries=3, sleeper=time.sleep)
                b_bytes = bp.read_bytes()
                dl_bytes += len(b_bytes)
            if local_a.is_file():
                a_bytes = local_a.read_bytes()
            else:
                ap = tdp / after_raw_name
                archive._download_with_retry(remote, "meta/specs/" + after_raw_name, ap, retries=3, sleeper=time.sleep)
                a_bytes = ap.read_bytes()
                dl_bytes += len(a_bytes)
            if hashlib.sha256(b_bytes).hexdigest() != before_meta["sha256"]:
                raise ValueError(f"{ex} before spec sha256 mismatch: {before_raw_name}")
            if hashlib.sha256(a_bytes).hexdigest() != after_meta["sha256"]:
                raise ValueError(f"{ex} after spec sha256 mismatch: {after_raw_name}")
            iso = evaluate_spec_change_isolation(
                ex,
                json.loads(b_bytes),
                json.loads(a_bytes),
                observed_wall_ns=after_meta.get("reply_wall_ns"),
                before_label=before_name,
                after_label=after_name,
            )
            diff = dict(iso["diff"])
            diff["isolation_required_verified"] = iso["isolation_required"]
            diff["isolation_reason"] = iso["reason"]
            diff["affected_target_symbols"] = iso["affected_target_symbols"]
            diff["before_raw_sha256"] = before_meta["sha256"]
            diff["after_raw_sha256"] = after_meta["sha256"]
            diff["before_reply_wall_ns"] = before_meta.get("reply_wall_ns")
            diff["after_reply_wall_ns"] = after_meta.get("reply_wall_ns")
            diff["bytes_downloaded"] = dl_bytes
            results[ex] = diff
    return {
        "schema": "tokyo_l2_spec_diff_v1",
        "event_ts_token": event_ts_token,
        "exchanges": results,
    }


def resolve_verified_day_spec_isolations(
    remote: str,
    meta_dir: Path,
    exchange: str,
    date_utc: str,
    *,
    isolation_half_window_ns: int | None = None,
) -> dict[str, Any]:
    """Verify any intra-day spec hash changes via field-level target economic diff (never raw hash alone)."""
    import hourly_incremental_qa as archive
    from scripts.tokyo_l2_raw_audit import day_bounds_ns

    day_s, day_e = day_bounds_ns(date_utc)
    specs_dir = Path(meta_dir) / "specs"
    metas: list[tuple[int, str, dict[str, Any]]] = []
    if specs_dir.is_dir():
        for p in sorted(specs_dir.glob(f"{exchange}_*.meta.json")):
            m = json.loads(p.read_text(encoding="utf-8"))
            metas.append((int(m.get("reply_wall_ns") or 0), p.name, m))
    metas.sort(key=lambda x: (x[0], x[1]))

    isolations_by_symbol: dict[str, list[tuple[int, int]]] = {s: [] for s in ALL_SYMBOLS}
    verified_events: list[dict[str, Any]] = []
    for i in range(1, len(metas)):
        prev_ns, prev_name, prev_m = metas[i - 1]
        curr_ns, curr_name, curr_m = metas[i]
        if not (day_s <= curr_ns < day_e):
            continue
        if prev_m.get("sha256") == curr_m.get("sha256"):
            continue
        b_raw_name = str(prev_m["raw_file"])
        a_raw_name = str(curr_m["raw_file"])
        with tempfile.TemporaryDirectory() as td:
            tdp = Path(td)
            lb = specs_dir / b_raw_name
            la = specs_dir / a_raw_name
            if lb.is_file():
                b_bytes = lb.read_bytes()
            else:
                bp = tdp / b_raw_name
                archive._download_with_retry(remote, "meta/specs/" + b_raw_name, bp, retries=3, sleeper=time.sleep)
                b_bytes = bp.read_bytes()
            if la.is_file():
                a_bytes = la.read_bytes()
            else:
                ap = tdp / a_raw_name
                archive._download_with_retry(remote, "meta/specs/" + a_raw_name, ap, retries=3, sleeper=time.sleep)
                a_bytes = ap.read_bytes()
            if hashlib.sha256(b_bytes).hexdigest() != prev_m["sha256"]:
                raise ValueError(f"{exchange} before spec sha256 mismatch: {b_raw_name}")
            if hashlib.sha256(a_bytes).hexdigest() != curr_m["sha256"]:
                raise ValueError(f"{exchange} after spec sha256 mismatch: {a_raw_name}")
            iso = evaluate_spec_change_isolation(
                exchange,
                json.loads(b_bytes),
                json.loads(a_bytes),
                observed_wall_ns=curr_ns,
                isolation_half_window_ns=isolation_half_window_ns,
                before_label=prev_name,
                after_label=curr_name,
            )
            verified_events.append({
                "before_meta": prev_name,
                "after_meta": curr_name,
                "observed_wall_ns": curr_ns,
                "isolation_required": iso["isolation_required"],
                "affected_target_symbols": iso["affected_target_symbols"],
                "reason": iso["reason"],
            })
            for sym, ivs in (iso.get("isolation_intervals_by_symbol") or {}).items():
                if sym in isolations_by_symbol:
                    isolations_by_symbol[sym].extend(ivs)
    return {
        "isolations_by_symbol": isolations_by_symbol,
        "verified_events": verified_events,
    }
