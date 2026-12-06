#!/usr/bin/env python3
"""Strict cache-only Bybit priority group empirical runner (Paper Sections 5.1, 5.2, 5.3, 5.5).

Consumes ONLY the 84 verified decoupled v2 caches persisted in `gdrive_cache`
(`reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv`), NEVER downloads
raw `.tsv.zst` archives, and NEVER reconverts market data.

Key design invariants:
  - Hard-blocks `>= 2026-11-30` holdout dates.
  - Verifies the three converter files match the frozen 84-cache `converter_sha256`.
  - Caches Drive archive index & per-date `meta/` once per date to avoid rate limits.
  - Passes `cross_day_seed_sha256` for `2026-11-25` Bybit and asserts computed
    cache keys match `merged_84_cache_inventory.csv` 100%.
  - Passes frozen `connection_gap_intervals.csv` rows into
    `build_strategy_isolation_intervals` so 11-24 Bybit ~7.7ms unrebuildable,
    11-25 Binance 2.22s gap, 11-26 Binance 1.42s gaps, and planned rotations are
    all isolated identically across all 4 core models with explicit source labels.
  - Persists `<date>_<symbol>_summary.json` + `<date>_<symbol>_curves.npz` +
    `batch_progress.json` immediately after each market-day and cleans local NPZs.
"""
from __future__ import annotations

import argparse
import csv
import gc
import importlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import traceback
from typing import Any

CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
for _p in (
    CODE / "repo" / "kaggle" / "tasks",
    CODE / "repo" / "scripts",
    CODE / "collector" / "python",
    Path(__file__).resolve().parent,
    Path(__file__).resolve().parents[2] / "scripts",
):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

import unified_backtest as ub  # noqa: E402

EXPECTED_CONVERTER_SHA256 = "c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647"
ALL_BYBIT_DATES = (
    "2026-11-23",
    "2026-11-24",
    "2026-11-25",
    "2026-11-26",
    "2026-11-27",
    "2026-11-28",
    "2026-11-29",
)
ALL_BYBIT_SYMBOLS = ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")
SIGNAL_EXCHANGE = "binance_futures"
MAKING_EXCHANGE = "bybit_linear"


def _sanitize_secrets(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            if k in ("root_folder_id", "expected_folder_id") and isinstance(v, str) and v:
                out[k] = "<REDACTED_GDRIVE_CACHE_FOLDER_ID>"
            else:
                out[k] = _sanitize_secrets(v)
        return out
    if isinstance(obj, list):
        return [_sanitize_secrets(x) for x in obj]
    return obj


def _write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(_sanitize_secrets(payload), indent=2, ensure_ascii=False, default=str) + "\n",
        encoding="utf-8",
    )


def _resolve_repo_file(rel_or_abs: str | Path) -> Path:
    p = Path(rel_or_abs)
    if p.is_file():
        return p
    for base in (CODE / "repo", Path(__file__).resolve().parents[2], Path.cwd()):
        cand = base / rel_or_abs
        if cand.is_file():
            return cand
    raise FileNotFoundError(f"required file not found: {rel_or_abs}")


def load_cache_inventory_map(inventory_csv: Path) -> dict[tuple[str, str, str], dict[str, str]]:
    """Index merged_84_cache_inventory.csv by (date_utc, exchange, base_symbol)."""
    out: dict[tuple[str, str, str], dict[str, str]] = {}
    with Path(inventory_csv).open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            key = (str(row["date_utc"]), str(row["exchange"]), str(row["base_symbol"]).upper())
            out[key] = dict(row)
    return out


DEFAULT_CORE_MODELS = ("glft", "both_1p0", "defensive_1p0", "risk_side_pause")


def _assert_empirical_date_allowed(date_utc: str, *, allow_stage5c_holdout_20261130: bool = False) -> None:
    from tokyo_l2_eligibility import assert_not_holdout_date

    dt = str(date_utc).strip()
    if dt >= "2026-12-01":
        raise ValueError(
            f"Date {dt} >= 2026-12-01 is strictly prohibited (incomplete / unauthorized holdout)."
        )
    if allow_stage5c_holdout_20261130 and dt == "2026-11-30":
        assert_not_holdout_date(dt, stage5c_authorized=True)
        return
    assert_not_holdout_date(dt, stage5c_authorized=False)


def _merge_dependent_continuity_unverified_intervals(
    iso_tuples: list[tuple[int, int]],
    iso_records: list[dict[str, Any]],
    *,
    signal_exchange: str,
    making_exchange: str,
    base_symbol: str,
    day_start_ns: int,
    day_end_ns: int,
    audit_gap_rows: list[dict[str, Any]] | None,
    date_utc: str,
    unplanned_recovery_ns: int,
    planned_recovery_ns: int,
    include_planned_depth_clears: bool = True,
) -> tuple[list[tuple[int, int]], list[dict[str, Any]]]:
    """Merge strategy-dependent-channel `continuity_unverified` audit rows into isolation windows.

    Preserves `tokyo_l2_eligibility.py` bit-for-bit (frozen lock) while ensuring that:
      - Strategy-dependent channels (`binance_futures:bookTicker`,
        `bybit_linear:orderbook.1/orderbook.50/publicTrade`) receive their exact
        frozen recovery buffer (`500 ms` planned / `1000 ms` unplanned).
      - Unused channels (`binance_futures:depth@100ms`, `binance_futures:aggTrade`)
        are strictly excluded via `is_strategy_dependent_channel`.
    """
    from tokyo_l2_eligibility import _norm_sym, is_strategy_dependent_channel

    base = _norm_sym(base_symbol)
    raw_items: list[tuple[int, int, list[str], list[str], bool]] = []
    for rec in iso_records or ():
        raw_items.append((
            int(rec["start_ns"]),
            int(rec["end_ns"]),
            list(rec.get("sources") or ()),
            list(rec.get("channels") or ()),
            bool(rec.get("any_unplanned", False)),
        ))

    for row in audit_gap_rows or ():
        if date_utc and str(row.get("date_utc") or "") != date_utc:
            continue
        ex = str(row.get("exchange") or "")
        if ex not in (signal_exchange, making_exchange):
            continue
        sym = _norm_sym(row.get("symbol"))
        if sym not in ("ALL", base):
            continue
        ch = str(row.get("channel") or "")
        if not is_strategy_dependent_channel(ex, ch):
            continue
        cat = str(row.get("category") or "")
        if cat != "continuity_unverified":
            continue
        planned = str(row.get("planned") or "").lower() == "true"
        if planned and not include_planned_depth_clears:
            continue
        s_raw = row.get("start_wall_ns")
        e_raw = row.get("end_wall_ns")
        if not s_raw:
            continue
        s_str = str(s_raw).strip()
        s_ns = int(s_str) if s_str.lstrip("-").isdigit() else int(float(s_str))
        if e_raw not in (None, ""):
            e_str = str(e_raw).strip()
            e_ns = int(e_str) if e_str.lstrip("-").isdigit() else int(float(e_str))
        else:
            e_ns = s_ns
        s_clamped = max(int(day_start_ns), s_ns)
        e_base = max(s_clamped, e_ns)
        rec_ns = int(planned_recovery_ns if planned else unplanned_recovery_ns)
        e_clamped = min(int(day_end_ns), e_base + max(0, rec_ns))
        if e_clamped <= s_clamped:
            e_clamped = min(int(day_end_ns), s_clamped + 1)
        if s_clamped < int(day_end_ns):
            raw_items.append((
                s_clamped,
                e_clamped,
                [f"audit:{ex}:{ch}:{cat}:{row.get('reason', '')}"],
                [f"{ex}:{ch}"],
                not planned,
            ))

    raw_items.sort(key=lambda x: (x[0], x[1]))
    merged_records: list[dict[str, Any]] = []
    for s, e, tags, ch_tags, any_unplanned in raw_items:
        if merged_records and s <= merged_records[-1]["end_ns"] + 5_000_000:
            rec = merged_records[-1]
            rec["end_ns"] = max(rec["end_ns"], e)
            rec["duration_ms"] = round((rec["end_ns"] - rec["start_ns"]) / 1e6, 3)
            for tag in tags:
                if tag not in rec["sources"]:
                    rec["sources"].append(tag)
            for ch_tag in ch_tags:
                if ch_tag not in rec["channels"]:
                    rec["channels"].append(ch_tag)
            rec["any_unplanned"] = bool(rec["any_unplanned"] or any_unplanned)
        else:
            merged_records.append({
                "index": len(merged_records),
                "start_ns": s,
                "end_ns": e,
                "duration_ms": round((e - s) / 1e6, 3),
                "channels": list(dict.fromkeys(ch_tags)),
                "sources": list(dict.fromkeys(tags)),
                "any_unplanned": bool(any_unplanned),
            })

    merged_tuples = [(m["start_ns"], m["end_ns"]) for m in merged_records]
    return merged_tuples, merged_records


def build_frozen_bybit_config(
    symbol: str,
    date_utc: str,
    cross_day_seed_sha256: str | None,
    *,
    models: list[str] | None = None,
    stage5c_holdout: bool = False,
) -> dict[str, Any]:
    """Build the frozen research configuration matching Day-1 acceptance (`98d0e14b`) & docs/研究说明.md."""
    selected_models = list(models) if models else list(DEFAULT_CORE_MODELS)
    invalid_models = [m for m in selected_models if m not in DEFAULT_CORE_MODELS]
    if invalid_models:
        raise ValueError(f"Unsupported models: {invalid_models}; allowed={DEFAULT_CORE_MODELS}")
    if "glft" not in selected_models:
        raise ValueError(f"Baseline 'glft' must be included in models: {selected_models}")
    seed_map = {date_utc: cross_day_seed_sha256} if cross_day_seed_sha256 else {}
    return {
        "experiment_name": (
            f"tokyo_l2_{date_utc.replace('-', '')}_binance_bybit_{symbol.lower()}_holdout_stage5c_v2"
            if stage5c_holdout
            else f"tokyo_l2_{date_utc.replace('-', '')}_binance_bybit_{symbol.lower()}_empirical_v2"
        ),
        "data_source": "google_drive_tokyo_l2",
        "signal_exchange": SIGNAL_EXCHANGE,
        "making_exchange": MAKING_EXCHANGE,
        "symbol": symbol.upper(),
        "dates": {
            "eval_dates": [] if stage5c_holdout else [date_utc],
            "train_dates": [],
            "holdout_dates": [date_utc] if stage5c_holdout else [],
            "holdout_chronology": "forward_oos",
        },
        "contract_spec": {
            "mode": "auto_live",
            "quote_tick_mult": 1,
            "hbt_tick_size_override": None,
            "explicit": None,
        },
        "strategy": {
            "target_notional_usdt": 80.0,
            "risk_aversion_per_usdt": 50.0,
            "inventory_multiple": 20,
            "train_minutes": 10,
            "trade_minutes": 1430,
            "recalibration_interval_seconds": 5,
            "fit_mode": "physical_1tick_poisson",
            "sigma_threshold": 1.645,
            "beta": 1.0,
            "wait_book_after_fill": True,
            "post_only_clamp_mode": "unified",
            "cap_depth_at_visible_levels": False,
            "cross_timestamp_tie_mode": "microsecond",
        },
        "latency": {
            "binance_extra_visible_delay_ns": 0,
            "order_entry_latency_ns": 1_000_000,
            "order_response_latency_ns": 1_000_000,
            "order_latency_assumption_note": "Uniform 1ms one-way simulated assumption; not measured live exchange order latency",
        },
        "order_controls": {
            "min_requote_ns": 0,
            "native_order_modify_enabled": False,
            "stage3_guard_ns": 1_000,
        },
        "models": selected_models,
        "stages": ["stage1", "stage2", "stage3", "stage5a", "stage5b"],
        "stage4": {
            "authorized": False,
            "lock_file": None,
            "widen_ratios": [0.10, 0.25, 0.50, 1.00],
            "vol_quantiles": [0.55, 0.70, 0.85, 0.95],
        },
        "stage5c": {
            "authorized": bool(stage5c_holdout),
            "lock_file": "reports/holdout_20261130_audit/FROZEN_CONFIG_STAGE5C_LOCK.json" if stage5c_holdout else None,
            "selection_metric": "gross_marked_pnl_usdt",
            "rank_order": ["both_1p0", "defensive_1p0", "risk_side_pause"],
            "rms_multiplier_cap": 1.25,
        },
        "fees": {
            "primary_zero_fee": True,
            "engine_maker_fee_rate": 0.0002,
            "engine_taker_fee_rate": 0.0005,
            "supplementary_maker_rates_bps": [2.0, -0.5],
        },
        "cache": {
            "schema": "v2",
            "tier": "formal",
            "reuse_converted": True,
            "require_cache_hit": True,
            "cache_input_dir": None,
            "converter_version": "stream_convert_v3",
            "cross_day_seed_sha256_by_date": seed_map,
        },
        "isolation": {
            "enabled": True,
            "unplanned_recovery_ns": 1_000_000_000,
            "planned_recovery_ns": 500_000_000,
            "include_planned_depth_clears": True,
        },
        "execution": {
            "batch_windows": 8,
            "download_workers": 8,
            "diagnostic_allow_known_gaps": False,
        },
    }


class PerDateMetadataCache:
    """Fetches Drive archive index ONCE and per-date meta/ ONCE per unique date."""

    def __init__(self, collector_cfg: dict[str, Any], dates: list[str], meta_base: Path) -> None:
        import hourly_incremental_qa as archive
        from tokyo_l2_bt_fetch import WINDOWS_PER_DAY_15M, day_start_s, fetch_meta, find_day_report, integrity_gate
        from data_coverage import effective_config_hash

        self._collector_cfg = collector_cfg
        self._cfg_hash = effective_config_hash(collector_cfg)
        self._meta_base = Path(meta_base)
        self._meta_base.mkdir(parents=True, exist_ok=True)
        self._meta_by_date: dict[str, tuple[Path, list[str]]] = {}
        self._qa_by_date: dict[str, tuple[str, dict[str, Any]]] = {}

        unique_dates = sorted(set(dates))
        min_date = unique_dates[0]
        min_start_s = day_start_s(min_date)

        t0 = time.time()
        candidates, disc_mode, warnings, _, index_run_id = archive._discover_verified_candidates(
            ub.REMOTE, collector_cfg, since_date=min_date, since_start_s=min_start_s,
            run_id_filter=None, download_retries=3, sleeper=time.sleep,
        )
        if disc_mode != "archive_manifest_index":
            raise RuntimeError(f"verified archive index unavailable: mode={disc_mode}, warnings={warnings}")
        self.index_run_id = index_run_id
        self.index_discover_elapsed_s = round(time.time() - t0, 2)

        self._cands_by_date_ex: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for dt in unique_dates:
            for ex in (SIGNAL_EXCHANGE, MAKING_EXCHANGE):
                lst = sorted(
                    [c for c in candidates if c["exchange"] == ex and c["date_utc"] == dt],
                    key=lambda x: str(x["window_id"]),
                )
                if len(lst) != WINDOWS_PER_DAY_15M:
                    raise RuntimeError(
                        f"Incomplete archive windows for ({dt}, {ex}): {len(lst)} != {WINDOWS_PER_DAY_15M}"
                    )
                self._cands_by_date_ex[(dt, ex)] = lst

            # Pre-load QA day report if present locally
            qa_info: dict[str, Any] = {"present": False}
            run_id = ""
            if ub.QA_DAYS.is_dir():
                try:
                    rpath = find_day_report(ub.QA_DAYS, dt, None)
                    day_doc = json.loads(rpath.read_text(encoding="utf-8"))
                    run_id = str(day_doc["run_id"])
                    gate = integrity_gate(day_doc, (SIGNAL_EXCHANGE, MAKING_EXCHANGE), self._cfg_hash, dt)
                    qa_info = {
                        "present": True,
                        "report_file": rpath.name,
                        "run_id": run_id,
                        "production_qa_status_all_exchanges": day_doc.get("qa_status"),
                        "strategy_exchanges_gate": gate,
                    }
                except Exception as exc:
                    qa_info = {"present": False, "error": f"{type(exc).__name__}: {exc}"}
            self._qa_by_date[dt] = (run_id, qa_info)

        self._fetch_meta = fetch_meta
        print(
            "METADATA_INDEX_CACHED",
            f"dates={len(unique_dates)}",
            f"elapsed_s={self.index_discover_elapsed_s}",
            flush=True,
        )

    def get_cands(self, date_utc: str, exchange: str) -> list[dict[str, Any]]:
        return self._cands_by_date_ex[(date_utc, exchange)]

    def get_qa(self, date_utc: str) -> tuple[str, dict[str, Any]]:
        return self._qa_by_date[date_utc]

    def get_meta_dir(self, date_utc: str) -> tuple[Path, list[str]]:
        if date_utc not in self._meta_by_date:
            t0 = time.time()
            mroot = self._meta_base / date_utc
            mroot.mkdir(parents=True, exist_ok=True)
            mfiles = self._fetch_meta(ub.REMOTE, date_utc, (SIGNAL_EXCHANGE, MAKING_EXCHANGE), mroot)
            self._meta_by_date[date_utc] = (mroot / "meta", mfiles)
            print("META_FETCHED_ONCE", date_utc, f"files={len(mfiles)}", f"elapsed_s={time.time() - t0:.2f}", flush=True)
        return self._meta_by_date[date_utc]


def _fetch_verified_pair_strict_cache_only(
    *,
    date_utc: str,
    symbol: str,
    meta_cache: PerDateMetadataCache,
    inv_map: dict[tuple[str, str, str], dict[str, str]],
    remote_cache: Any,
    conv_sha: str,
    day_scratch: Path,
    cache_input_dir: Path | None = None,
    allow_stage5c_holdout_20261130: bool = False,
) -> dict[str, Any]:
    """Strict cache-only fetch of (signal_bbo, maker_market) v2 caches + exact key assertion."""
    import numpy as np
    from hftbacktest import event_dtype
    from hftbacktest.data.validation import validate_event_order
    from tokyo_l2_bt_cache import (
        CACHE_SCHEMA_V2,
        compute_exchange_cache_key,
        source_partitions_digest,
        verify_exchange_cache_dir,
    )
    from tokyo_l2_bt_fetch import day_start_s
    from tokyo_l2_exchange_adapters import contract_spec_digest, load_live_contract_from_meta

    _assert_empirical_date_allowed(date_utc, allow_stage5c_holdout_20261130=allow_stage5c_holdout_20261130)
    sym = symbol.upper()
    mak_native = f"{sym}USDT"
    day_start_sec = day_start_s(date_utc)
    day_start_ns = day_start_sec * ub.NS
    day_end_ns = day_start_ns + ub.DAY_NS
    conv_ver = "stream_convert_v3_v2"
    tier = "formal"

    sig_inv = inv_map.get((date_utc, SIGNAL_EXCHANGE, sym))
    mak_inv = inv_map.get((date_utc, MAKING_EXCHANGE, sym))
    if sig_inv is None or mak_inv is None:
        raise KeyError(f"Missing inventory entry for ({date_utc}, {sym}) in cache inventory CSV")
    expected_sig_key = str(sig_inv["cache_key"]).strip()
    expected_mak_key = str(mak_inv["cache_key"]).strip()
    mak_seed_sha = str(mak_inv.get("cross_day_seed_sha256") or "").strip() or None

    sig_cands = meta_cache.get_cands(date_utc, SIGNAL_EXCHANGE)
    mak_cands = meta_cache.get_cands(date_utc, MAKING_EXCHANGE)
    run_id, qa_day_info = meta_cache.get_qa(date_utc)

    cands_by_window: dict[str, list[dict[str, Any]]] = {}
    for c in sig_cands + mak_cands:
        cands_by_window.setdefault(str(c["window_id"]), []).append(c)
    protocol_audit = ub._audit_staged_protocol(cands_by_window, run_id, SIGNAL_EXCHANGE, MAKING_EXCHANGE, sym)

    meta_dir, meta_files = meta_cache.get_meta_dir(date_utc)
    live = load_live_contract_from_meta(
        ub.REMOTE, meta_dir, MAKING_EXCHANGE, mak_native, day_start_ns,
        quote_tick_mult=1, hbt_tick_size_override=None,
    )
    contract_spec = live["contract"]
    contract_provenance = {
        "mode": "auto_live",
        "meta_file": live["meta_file"],
        "reply_wall_ns": live["reply_wall_ns"],
        "raw_sha256": live["raw_sha256"],
        "spec_sha256": live["spec_sha256"],
    }

    sig_src_sha = source_partitions_digest(sig_cands)
    mak_src_sha = source_partitions_digest(mak_cands)
    spec_sha = contract_spec_digest(contract_spec)

    sig_key = compute_exchange_cache_key(
        exchange=SIGNAL_EXCHANGE, cache_role="signal_bbo", base_symbol=sym, date_utc=date_utc,
        source_sha256=sig_src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
        contract_spec_sha256="", tier=tier,
    )
    mak_key = compute_exchange_cache_key(
        exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=sym, date_utc=date_utc,
        source_sha256=mak_src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
        contract_spec_sha256=spec_sha, tier=tier, cross_day_seed_sha256=mak_seed_sha,
    )

    if sig_key != expected_sig_key:
        raise RuntimeError(
            f"STRICT CACHE KEY MISMATCH for signal ({date_utc}, {sym}): "
            f"computed={sig_key} != inventory={expected_sig_key}"
        )
    if mak_key != expected_mak_key:
        raise RuntimeError(
            f"STRICT CACHE KEY MISMATCH for maker ({date_utc}, {sym}): "
            f"computed={mak_key} != inventory={expected_mak_key} (seed={mak_seed_sha})"
        )

    def _resolve_strict(
        exchange: str, role: str, src_sha: str, cspec_sha: str, key: str, c_seed_sha: str | None
    ) -> tuple[Path, dict[str, Any], str, dict[str, Any] | None]:
        local_dst = day_scratch / f"v2_{role}_{key}"
        if cache_input_dir is not None:
            for cand_dir in (
                Path(cache_input_dir) / exchange / sym / date_utc / key,
                Path(cache_input_dir) / key,
            ):
                ok, reason, man = verify_exchange_cache_dir(
                    cand_dir,
                    exchange=exchange, cache_role=role, base_symbol=sym, date_utc=date_utc,
                    source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
                    contract_spec_sha256=cspec_sha, tier=tier, cross_day_seed_sha256=c_seed_sha,
                )
                if ok and man is not None:
                    return cand_dir, man, reason, None
        if remote_cache is None:
            raise RuntimeError(f"STRICT CACHE-ONLY ERROR: remote_cache disabled and local cache missing for {exchange} {sym} {date_utc}")
        ok_r, r_reason, r_man, r_stats = remote_cache.try_fetch_verified_exchange_cache(
            local_dst,
            exchange=exchange, cache_role=role, base_symbol=sym, date_utc=date_utc,
            source_sha256=src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
            contract_spec_sha256=cspec_sha, tier=tier, cross_day_seed_sha256=c_seed_sha,
        )
        if not (ok_r and r_man is not None):
            raise RuntimeError(
                f"STRICT CACHE-ONLY MISS/VERIFY FAILED for {exchange} {sym} {date_utc} ({role}, key={key}): {r_reason}"
            )
        print("STRICT_CACHE_HIT", date_utc, sym, role, key, flush=True)
        return local_dst, r_man, r_reason, r_stats

    sig_dir, sig_man, sig_reason, sig_rstats = _resolve_strict(SIGNAL_EXCHANGE, "signal_bbo", sig_src_sha, "", sig_key, None)
    mak_dir, mak_man, mak_reason, mak_rstats = _resolve_strict(MAKING_EXCHANGE, "maker_market", mak_src_sha, spec_sha, mak_key, mak_seed_sha)

    arts = {
        "binance_bbo": sig_dir / sig_man["artifacts"]["binance_bbo"]["file"],
        "follower_l2_hbt": mak_dir / mak_man["artifacts"]["follower_l2_hbt"]["file"],
        "follower_l1_bbo": mak_dir / mak_man["artifacts"]["follower_l1_bbo"]["file"],
    }
    if "follower_l2_edges" in mak_man["artifacts"]:
        arts["follower_l2_edges"] = mak_dir / mak_man["artifacts"]["follower_l2_edges"]["file"]

    with np.load(arts["follower_l2_hbt"], allow_pickle=False) as zh:
        hd = zh["data"]
        if hd.dtype != event_dtype:
            raise ValueError(f"v2 follower_l2_hbt dtype mismatch: {hd.dtype}")
        validate_event_order(hd)

    sig_report = json.loads((sig_dir / sig_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
    mak_report = json.loads((mak_dir / mak_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
    merged_stream_report = {
        **mak_report,
        "gaps": {**(sig_report.get("gaps") or {}), **(mak_report.get("gaps") or {})},
        "switches": {**(sig_report.get("switches") or {}), **(mak_report.get("switches") or {})},
        "exch_ahead_of_local": {
            **(mak_report.get("exch_ahead_of_local") or {}),
            "binance_bbo": int((sig_report.get("exch_ahead_of_local") or {}).get(sym, 0)),
        },
        "signal_bbo_report": {
            "status": sig_report.get("status"),
            "failed_items": sig_report.get("failed_items"),
        },
    }

    return {
        "date_utc": date_utc,
        "symbol": sym,
        "day_start_ns": day_start_ns,
        "day_end_ns": day_end_ns,
        "contract_spec": contract_spec,
        "contract_provenance": contract_provenance,
        "artifacts": arts,
        "stream_report": merged_stream_report,
        "protocol_audit": protocol_audit,
        "qa_day_info": qa_day_info,
        "cache": {
            "schema": CACHE_SCHEMA_V2,
            "tier": tier,
            "strict_cache_only": True,
            "cache_hit": True,
            "signal_cache_hit": True,
            "maker_cache_hit": True,
            "signal_cache_key": sig_key,
            "maker_cache_key": mak_key,
            "expected_signal_key_matched": True,
            "expected_maker_key_matched": True,
            "cross_day_seed_sha256": mak_seed_sha,
            "converter_sha256": conv_sha,
            "signal_reason": sig_reason,
            "maker_reason": mak_reason,
            "signal_remote_fetch": sig_rstats,
            "maker_remote_fetch": mak_rstats,
            "raw_download_elapsed_s": 0.0,
            "convert_elapsed_s": 0.0,
        },
    }


def _run_one_market_day(
    *,
    date_utc: str,
    symbol: str,
    meta_cache: PerDateMetadataCache,
    inv_map: dict[tuple[str, str, str], dict[str, str]],
    audit_gap_rows: list[dict[str, Any]],
    remote_cache: Any,
    conv_sha: str,
    out_days_dir: Path,
    cache_input_dir: Path | None = None,
    reference_map: dict[tuple[str, str, str], dict[str, Any]] | None = None,
    models: list[str] | None = None,
    allow_stage5c_holdout_20261130: bool = False,
    include_dependent_continuity_unverified: bool = False,
) -> dict[str, Any]:
    from tokyo_l2_eligibility import build_strategy_isolation_intervals
    from tokyo_l2_research_stages import run_models_on_arrays

    t_day = time.time()
    sym = symbol.upper()
    day_scratch = ub.SCRATCH / f"emp_{date_utc}_{sym}"
    day_scratch.mkdir(parents=True, exist_ok=True)
    curves_path = out_days_dir / f"{date_utc}_{sym}_curves.npz"
    summary_path = out_days_dir / f"{date_utc}_{sym}_summary.json"

    try:
        prep = _fetch_verified_pair_strict_cache_only(
            date_utc=date_utc,
            symbol=sym,
            meta_cache=meta_cache,
            inv_map=inv_map,
            remote_cache=remote_cache,
            conv_sha=conv_sha,
            day_scratch=day_scratch,
            cache_input_dir=cache_input_dir,
            allow_stage5c_holdout_20261130=allow_stage5c_holdout_20261130,
        )
        is_holdout = bool(allow_stage5c_holdout_20261130 and date_utc == "2026-11-30")
        cfg = build_frozen_bybit_config(
            sym,
            date_utc,
            prep["cache"]["cross_day_seed_sha256"],
            models=models,
            stage5c_holdout=is_holdout,
        )

        anom_diag, episodes, roi_low, roi_high = ub._inspect_anomalies_and_book(
            prep["artifacts"]["follower_l2_hbt"],
            prep["stream_report"],
            prep["protocol_audit"].get("strategy_channel_intervals") or [],
            SIGNAL_EXCHANGE,
            MAKING_EXCHANGE,
            prep["day_start_ns"],
            prep["day_end_ns"],
        )
        iso_tuples, iso_records = build_strategy_isolation_intervals(
            signal_exchange=SIGNAL_EXCHANGE,
            making_exchange=MAKING_EXCHANGE,
            base_symbol=sym,
            day_start_ns=prep["day_start_ns"],
            day_end_ns=prep["day_end_ns"],
            stream_report=prep["stream_report"],
            protocol_intervals=prep["protocol_audit"].get("strategy_channel_intervals") or [],
            audit_gap_rows=audit_gap_rows,
            date_utc=date_utc,
            unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
            planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
            include_planned_depth_clears=bool(cfg["isolation"]["include_planned_depth_clears"]),
        )
        if include_dependent_continuity_unverified:
            iso_tuples, iso_records = _merge_dependent_continuity_unverified_intervals(
                iso_tuples,
                iso_records,
                signal_exchange=SIGNAL_EXCHANGE,
                making_exchange=MAKING_EXCHANGE,
                base_symbol=sym,
                day_start_ns=prep["day_start_ns"],
                day_end_ns=prep["day_end_ns"],
                audit_gap_rows=audit_gap_rows,
                date_utc=date_utc,
                unplanned_recovery_ns=int(cfg["isolation"]["unplanned_recovery_ns"]),
                planned_recovery_ns=int(cfg["isolation"]["planned_recovery_ns"]),
                include_planned_depth_clears=bool(cfg["isolation"]["include_planned_depth_clears"]),
            )
        anom_diag["isolation_enabled"] = True
        anom_diag["include_dependent_continuity_unverified"] = bool(include_dependent_continuity_unverified)
        anom_diag["isolation_intervals"] = iso_records

        arrays = ub._load_converted_arrays(prep["artifacts"])
        import numpy as np
        with np.load(prep["artifacts"]["follower_l1_bbo"], allow_pickle=False) as zl:
            maker_l1_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
            maker_l1_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
            maker_l1_bid_qty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
            maker_l1_ask_qty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

        research = run_models_on_arrays(
            config=cfg,
            date_utc=date_utc,
            hbt_path=arrays["hbt_path"],
            bbo_local_ns=arrays["bbo_local_ns"],
            bbo_mid=arrays["bbo_mid"],
            maker_l1_local_ns=arrays["maker_l1_local_ns"],
            maker_l1_exch_ns=arrays["maker_l1_exch_ns"],
            maker_l1_mid=arrays["maker_l1_mid"],
            contract_spec=prep["contract_spec"],
            day_start_ns=prep["day_start_ns"],
            day_end_ns=prep["day_end_ns"],
            roi_low=roi_low,
            roi_high=roi_high,
            episodes=episodes,
            isolation_intervals=iso_tuples,
            enable_empirical_v2_analytics=True,
            isolation_records=iso_records,
            curves_out_path=curves_path,
            maker_l1_bid=maker_l1_bid,
            maker_l1_ask=maker_l1_ask,
            maker_l1_bid_qty=maker_l1_bid_qty,
            maker_l1_ask_qty=maker_l1_ask_qty,
        )

        ref_check = None
        if reference_map is not None:
            ref_check = _verify_day_against_reference(date_utc, sym, research, reference_map)
            if not ref_check["passed"]:
                raise RuntimeError(
                    f"TRADING-PATH PARITY FAILURE vs historical reference on ({date_utc}, {sym}): "
                    f"{json.dumps(ref_check['diffs'], ensure_ascii=False)}"
                )
            print("REFERENCE_TRADING_PATH_VERIFIED", date_utc, sym, f"models={len(ref_check['models_checked'])}", flush=True)

        day_summary = {
            "schema": "bybit_empirical_v2_day_summary",
            "evaluation_protocol": "audited_scheme_b_v2",
            "status": "complete",
            "date_utc": date_utc,
            "symbol": sym,
            "signal_exchange": SIGNAL_EXCHANGE,
            "making_exchange": MAKING_EXCHANGE,
            "elapsed_s": round(time.time() - t_day, 2),
            "peak_rss_mb": ub.peak_rss_mb(),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "contract_provenance": prep["contract_provenance"],
            "cache": prep["cache"],
            "qa_day_info": prep["qa_day_info"],
            "anomalies": anom_diag,
            "reference_parity_check": ref_check,
            "research": research,
        }
        _write_json(summary_path, day_summary)
        w_gate = (
            (research["empirical_v2"].get("audited_eval_v2") or {})
            .get("audit_2_3_warmup_boundary", {})
            .get("strict_warmup_gate_passed")
        )
        print(
            "MARKET_DAY_COMPLETE", date_utc, sym,
            f"elapsed_s={day_summary['elapsed_s']}",
            f"rss_mb={day_summary['peak_rss_mb']}",
            f"iso_windows={len(iso_records)}",
            f"shadow_5d={research['empirical_v2']['shadow_full_5d_parity']['parity_verified']}",
            f"warmup_strict_ok={w_gate}",
            flush=True,
        )
        return day_summary
    finally:
        shutil.rmtree(day_scratch, ignore_errors=True)
        gc.collect()


def _load_reference_map(ref_path: Path) -> dict[tuple[str, str, str], dict[str, Any]]:
    """Load historical official trading-path reference metrics from JSON or CSV."""
    p = _resolve_repo_file(ref_path)
    out: dict[tuple[str, str, str], dict[str, Any]] = {}
    if p.suffix.lower() == ".json":
        doc = json.loads(p.read_text(encoding="utf-8"))
        sym = str(doc.get("symbol") or "").upper()
        for dt, m_dict in (doc.get("models_by_date") or {}).items():
            for mname, vals in m_dict.items():
                out[(str(dt), sym, str(mname))] = dict(vals)
        return out
    with p.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            key = (str(row["date_utc"]), str(row["symbol"]).upper(), str(row["model"]))
            out[key] = dict(row)
    return out


def _verify_day_against_reference(
    date_utc: str,
    symbol: str,
    research: dict[str, Any],
    ref_map: dict[tuple[str, str, str], dict[str, Any]],
) -> dict[str, Any]:
    """Verify strict trading-path invariance against a historical official run."""
    import math
    s5a_map = {r["model"]: r for r in (research.get("stage5a") or {}).get("table") or ()}
    s1_map = (research.get("stage1") or {}).get("models") or {}
    models_map = research.get("models") or {}
    diffs: dict[str, dict[str, Any]] = {}
    checked: list[str] = []

    for mname, mobj in models_map.items():
        ref = ref_map.get((date_utc, symbol.upper(), mname))
        if ref is None:
            continue
        checked.append(mname)
        r5a = s5a_map[mname]
        r1 = s1_map[mname]
        tr = mobj["trading"]
        m_diffs: dict[str, Any] = {}

        int_checks = [
            ("fills", int(r5a["fills"]), ("fills",)),
            ("buy_fills", int(r5a["buy_fills"]), ("buy_fills",)),
            ("sell_fills", int(r5a["sell_fills"]), ("sell_fills",)),
            ("submissions", int(r5a["submits"]), ("submissions", "submits")),
            ("cancel_requests", int(r5a["cancels"]), ("cancel_requests", "cancels")),
            ("max_ops_per_sec", int(r5a["max_order_ops_per_s"]), ("max_ops_per_sec", "max_ops_per_s")),
            ("decisions", int(mobj["decisions"]), ("decisions",)),
        ]
        for label, actual_i, keys in int_checks:
            for rk in keys:
                if rk in ref and ref[rk] not in (None, ""):
                    exp_i = int(float(ref[rk]))
                    if actual_i != exp_i:
                        m_diffs[label] = {"actual": actual_i, "reference": exp_i, "diff": actual_i - exp_i}
                    break

        float_checks = [
            ("turnover_usdt", float(r5a["turnover_usdt"]), ("turnover_usdt",), 1e-4),
            ("gross_marked_pnl_usdt", float(r5a["gross_marked_pnl_usdt"]), ("gross_marked_pnl_usdt", "gross_pnl_usdt"), 1e-5),
            ("net_marked_pnl_usdt_2bps", float(tr["net_marked_pnl_usdt_2bps"]), ("net_marked_pnl_usdt_2bps", "net_pnl_plus2bps_usdt"), 1e-5),
            ("fee_usdt_2bps", float(tr["fee_usdt_2bps"]), ("fee_usdt_2bps",), 1e-5),
            ("balance_usdt", float(tr["balance_usdt"]), ("balance_usdt",), 1e-5),
            ("end_position_contracts", float(r5a["end_position_contracts"]), ("end_position_contracts",), 1e-9),
            ("rms_inventory_contracts", float(r5a["rms_inventory_contracts"]), ("rms_inventory_contracts",), 1e-7),
            ("max_abs_position_contracts", float(r5a["max_abs_position_contracts"]), ("max_abs_position_contracts",), 1e-9),
            ("spread_capture_a_usdt", float(r1["spread_capture_usdt"]), ("spread_capture_a_usdt",), 1e-5),
            ("inventory_pnl_a_usdt", float(r1["inventory_price_pnl_usdt"]), ("inventory_pnl_a_usdt",), 1e-5),
        ]
        for label, actual_f, keys, tol in float_checks:
            for rk in keys:
                if rk in ref and ref[rk] not in (None, ""):
                    exp_f = float(ref[rk])
                    if not math.isclose(actual_f, exp_f, rel_tol=0.0, abs_tol=tol):
                        m_diffs[label] = {"actual": actual_f, "reference": exp_f, "diff": actual_f - exp_f}
                    break
        if m_diffs:
            diffs[mname] = m_diffs

    return {
        "date_utc": date_utc,
        "symbol": symbol.upper(),
        "models_checked": checked,
        "passed": len(checked) > 0 and len(diffs) == 0,
        "diffs": diffs,
    }


def _run_market_stats_only_day(
    *,
    date_utc: str,
    symbol: str,
    meta_cache: PerDateMetadataCache,
    inv_map: dict[tuple[str, str, str], dict[str, str]],
    audit_gap_rows: list[dict[str, Any]],
    remote_cache: Any,
    conv_sha: str,
    out_stats_dir: Path,
    cache_input_dir: Path | None = None,
) -> dict[str, Any]:
    """Read-only v2 maker-cache scan for uniform market microstructure statistics (ZERO strategy replay)."""
    import numpy as np
    from bybit_empirical_analytics import annotate_isolation_records, compute_market_microstructure_metrics
    import btc_short_horizon_and_random_pause as bsrp
    from tokyo_l2_bt_cache import compute_exchange_cache_key, source_partitions_digest, verify_exchange_cache_dir
    from tokyo_l2_bt_fetch import day_start_s
    from tokyo_l2_eligibility import assert_not_holdout_date, build_strategy_isolation_intervals
    from tokyo_l2_exchange_adapters import contract_spec_digest, load_live_contract_from_meta

    t0 = time.time()
    assert_not_holdout_date(date_utc, stage5c_authorized=False)
    sym = symbol.upper()
    mak_native = f"{sym}USDT"
    day_start_ns = day_start_s(date_utc) * ub.NS
    day_end_ns = day_start_ns + ub.DAY_NS
    trade_start_ns = day_start_ns + 600 * ub.NS
    trade_stop_ns = min(day_end_ns, trade_start_ns + 1430 * 60 * ub.NS)
    conv_ver = "stream_convert_v3_v2"
    tier = "formal"

    mak_inv = inv_map[(date_utc, MAKING_EXCHANGE, sym)]
    expected_mak_key = str(mak_inv["cache_key"]).strip()
    mak_seed_sha = str(mak_inv.get("cross_day_seed_sha256") or "").strip() or None

    sig_cands = meta_cache.get_cands(date_utc, SIGNAL_EXCHANGE)
    mak_cands = meta_cache.get_cands(date_utc, MAKING_EXCHANGE)
    run_id, _ = meta_cache.get_qa(date_utc)
    cands_by_window: dict[str, list[dict[str, Any]]] = {}
    for c in sig_cands + mak_cands:
        cands_by_window.setdefault(str(c["window_id"]), []).append(c)
    protocol_audit = ub._audit_staged_protocol(cands_by_window, run_id, SIGNAL_EXCHANGE, MAKING_EXCHANGE, sym)

    meta_dir, _ = meta_cache.get_meta_dir(date_utc)
    live = load_live_contract_from_meta(
        ub.REMOTE, meta_dir, MAKING_EXCHANGE, mak_native, day_start_ns,
        quote_tick_mult=1, hbt_tick_size_override=None,
    )
    spec_sha = contract_spec_digest(live["contract"])
    mak_src_sha = source_partitions_digest(mak_cands)
    mak_key = compute_exchange_cache_key(
        exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=sym, date_utc=date_utc,
        source_sha256=mak_src_sha, converter_sha256=conv_sha, converter_version=conv_ver,
        contract_spec_sha256=spec_sha, tier=tier, cross_day_seed_sha256=mak_seed_sha,
    )
    if mak_key != expected_mak_key:
        raise RuntimeError(f"STRICT CACHE KEY MISMATCH (market_stats_only) for ({date_utc}, {sym}): {mak_key} != {expected_mak_key}")

    day_scratch = ub.SCRATCH / f"mstats_{date_utc}_{sym}"
    day_scratch.mkdir(parents=True, exist_ok=True)
    try:
        local_dst = day_scratch / f"v2_maker_market_{mak_key}"
        mak_dir = None
        mak_man = None
        if cache_input_dir is not None:
            for cand_dir in (
                Path(cache_input_dir) / MAKING_EXCHANGE / sym / date_utc / mak_key,
                Path(cache_input_dir) / mak_key,
            ):
                ok, _, man = verify_exchange_cache_dir(
                    cand_dir, exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=sym,
                    date_utc=date_utc, source_sha256=mak_src_sha, converter_sha256=conv_sha,
                    converter_version=conv_ver, contract_spec_sha256=spec_sha, tier=tier,
                    cross_day_seed_sha256=mak_seed_sha,
                )
                if ok and man is not None:
                    mak_dir, mak_man = cand_dir, man
                    break
        if mak_dir is None:
            ok_r, r_reason, r_man, _ = remote_cache.try_fetch_verified_exchange_cache(
                local_dst, exchange=MAKING_EXCHANGE, cache_role="maker_market", base_symbol=sym,
                date_utc=date_utc, source_sha256=mak_src_sha, converter_sha256=conv_sha,
                converter_version=conv_ver, contract_spec_sha256=spec_sha, tier=tier,
                cross_day_seed_sha256=mak_seed_sha,
            )
            if not (ok_r and r_man is not None):
                raise RuntimeError(f"STRICT CACHE MISS (market_stats_only) {date_utc} {sym}: {r_reason}")
            mak_dir, mak_man = local_dst, r_man

        mak_report = json.loads((mak_dir / mak_man["aux_files"]["stream_report"]["file"]).read_text(encoding="utf-8"))
        _, iso_records = build_strategy_isolation_intervals(
            signal_exchange=SIGNAL_EXCHANGE, making_exchange=MAKING_EXCHANGE, base_symbol=sym,
            day_start_ns=day_start_ns, day_end_ns=day_end_ns,
            stream_report=mak_report,
            protocol_intervals=protocol_audit.get("strategy_channel_intervals") or [],
            audit_gap_rows=audit_gap_rows, date_utc=date_utc,
            unplanned_recovery_ns=1_000_000_000, planned_recovery_ns=500_000_000,
            include_planned_depth_clears=True,
        )
        annotated_iso = annotate_isolation_records(iso_records)
        channel_ivs = bsrp.build_channel_interval_sets(annotated_iso)

        l1_path = mak_dir / mak_man["artifacts"]["follower_l1_bbo"]["file"]
        with np.load(l1_path, allow_pickle=False) as zl:
            m_loc = zl["local_ts_ns"].copy()
            m_mid = zl["mid_px"].copy()
            m_bid = zl["bid_px"].copy() if "bid_px" in zl.files else None
            m_ask = zl["ask_px"].copy() if "ask_px" in zl.files else None
            m_bqty = zl["bid_qty"].copy() if "bid_qty" in zl.files else None
            m_aqty = zl["ask_qty"].copy() if "ask_qty" in zl.files else None

        mstats = compute_market_microstructure_metrics(
            date_utc=date_utc, symbol=sym,
            maker_l1_local_ns=m_loc, maker_l1_mid=m_mid,
            maker_l1_bid=m_bid, maker_l1_ask=m_ask,
            maker_l1_bid_qty=m_bqty, maker_l1_ask_qty=m_aqty,
            trade_start_ns=trade_start_ns, trade_stop_ns=trade_stop_ns,
            maker_invalid_intervals=channel_ivs["maker_invalid_intervals"],
        )
        payload = {
            "schema": "bybit_market_stats_readonly_day",
            "status": "complete",
            "date_utc": date_utc,
            "symbol": sym,
            "strategy_executed": False,
            "maker_cache_key": mak_key,
            "cross_day_seed_sha256": mak_seed_sha,
            "converter_sha256": conv_sha,
            "elapsed_s": round(time.time() - t0, 2),
            "market_microstructure": mstats,
        }
        out_path = out_stats_dir / f"{date_utc}_{sym}_market_stats.json"
        _write_json(out_path, payload)
        print("MARKET_STATS_ONLY_DONE", date_utc, sym, f"elapsed_s={payload['elapsed_s']}", flush=True)
        return payload
    finally:
        shutil.rmtree(day_scratch, ignore_errors=True)
        gc.collect()


def run_empirical_job(
    *,
    mode: str,
    batch_label: str,
    dates: list[str],
    symbols: list[str],
    out_dir: Path = ub.WORK,
    inventory_csv: Path = Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"),
    gap_csv: Path = Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"),
    collector_config_path: Path = ub.DEFAULT_COLLECTOR_CONFIG,
    cache_input_dir: Path | None = None,
    cache_rclone_conf: Path | None = None,
    skip_kaggle_setup: bool = False,
    skip_pairs: list[str] | None = None,
    reference_path: Path | None = None,
    market_stats_only_symbols: list[str] | None = None,
    models: list[str] | None = None,
    allow_stage5c_holdout_20261130: bool = False,
    include_dependent_continuity_unverified: bool = False,
) -> dict[str, Any]:
    ub._ensure_sys_path()
    out_dir = Path(out_dir)
    out_days_dir = out_dir / "days"
    out_days_dir.mkdir(parents=True, exist_ok=True)
    t_all = time.time()

    selected_models = list(models) if models else list(DEFAULT_CORE_MODELS)
    progress: dict[str, Any] = {
        "task": f"bybit_empirical_v2_{mode}",
        "mode": mode,
        "batch_label": batch_label,
        "status": "started",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "dates": list(dates),
        "symbols": [s.upper() for s in symbols],
        "models": selected_models,
        "allow_stage5c_holdout_20261130": bool(allow_stage5c_holdout_20261130),
        "include_dependent_continuity_unverified": bool(include_dependent_continuity_unverified),
        "setup": {},
        "converter_sha256": None,
        "sizing_check_6sym": {},
        "market_days": {},
        "acceptance_checks": {},
        "summary": {},
    }
    prog_path = out_dir / "batch_progress.json"
    _write_json(prog_path, progress)

    try:
        if not skip_kaggle_setup:
            progress["setup"] = ub.setup_kaggle_env()
            importlib.invalidate_caches()

        from tokyo_l2_bt_cache import converter_code_sha256
        from tokyo_l2_exchange_adapters import compute_strategy_scenario
        import tokyo_l2_bt_stream_convert as _sc_mod
        import numpy as np

        for d in dates:
            _assert_empirical_date_allowed(d, allow_stage5c_holdout_20261130=allow_stage5c_holdout_20261130)

        scripts_dir = Path(_sc_mod.__file__).resolve().parent
        conv_sha = converter_code_sha256([
            scripts_dir / "tokyo_l2_bt_stream_convert.py",
            scripts_dir / "tokyo_l2_bt_convert.py",
            scripts_dir / "tokyo_l2_exchange_adapters.py",
        ])
        progress["converter_sha256"] = conv_sha
        if conv_sha != EXPECTED_CONVERTER_SHA256:
            raise RuntimeError(
                f"RED-LINE VIOLATION: converter_sha256={conv_sha} != frozen 84-cache SHA={EXPECTED_CONVERTER_SHA256}"
            )

        remote_cache, remote_cache_info = ub.setup_remote_gdrive_cache(
            {"remote_gdrive_cache": {"enabled": True, "upload_on_miss": False}},
            explicit_conf=cache_rclone_conf,
            disable=False,
        )
        progress["setup"]["remote_gdrive_cache"] = remote_cache_info

        inv_path = _resolve_repo_file(inventory_csv)
        gap_path = _resolve_repo_file(gap_csv)
        inv_map = load_cache_inventory_map(inv_path)
        with gap_path.open("r", encoding="utf-8", newline="") as fh:
            audit_gap_rows = list(csv.DictReader(fh))

        collector_cfg = json.loads(Path(collector_config_path).read_text(encoding="utf-8"))
        ub.SCRATCH.mkdir(parents=True, exist_ok=True)
        meta_dates = sorted(set(dates) | ({"2026-11-24", "2026-11-25", "2026-11-26"} if mode == "focused_acceptance" else set()))
        meta_cache = PerDateMetadataCache(collector_cfg, meta_dates, ub.SCRATCH / "meta_cache")

        if mode == "focused_acceptance":
            # Gate 1: Verify all 6 symbols contract spec, actual sizing, & 11-25 cross-day seeded cache hit!
            sizing_table: dict[str, Any] = {}
            for sym in ALL_BYBIT_SYMBOLS:
                s_scratch = ub.SCRATCH / f"sizing_2026-11-25_{sym}"
                s_scratch.mkdir(parents=True, exist_ok=True)
                try:
                    prep = _fetch_verified_pair_strict_cache_only(
                        date_utc="2026-11-25",
                        symbol=sym,
                        meta_cache=meta_cache,
                        inv_map=inv_map,
                        remote_cache=remote_cache,
                        conv_sha=conv_sha,
                        day_scratch=s_scratch,
                        cache_input_dir=cache_input_dir,
                    )
                    with np.load(prep["artifacts"]["follower_l1_bbo"], allow_pickle=False) as zl:
                        m_loc = zl["local_ts_ns"]
                        m_mid = zl["mid_px"]
                        pre_mid = float(np.median(m_mid[m_loc < prep["day_start_ns"] + 600 * ub.NS]))
                    scen = compute_strategy_scenario(
                        pre_mid, prep["contract_spec"],
                        target_notional_usdt=80.0, risk_aversion_per_usdt=50.0, inventory_multiple=20,
                    )
                    sizing_table[sym] = {
                        "date_utc": "2026-11-25",
                        "cache_key_signal": prep["cache"]["signal_cache_key"],
                        "cache_key_maker": prep["cache"]["maker_cache_key"],
                        "cross_day_seed_sha256": prep["cache"]["cross_day_seed_sha256"],
                        "scenario": scen,
                    }
                    print("SIZING_6SYM_OK", sym, json.dumps({
                        "qty": scen["qty"], "notional": scen["approx_order_notional_usdt"],
                        "cap": scen["position_cap"], "gamma_code": scen["gamma_code"],
                        "tick": scen["tick"], "lot": scen["lot"],
                    }), flush=True)
                finally:
                    shutil.rmtree(s_scratch, ignore_errors=True)
                    gc.collect()
            progress["sizing_check_6sym"] = sizing_table
            _write_json(prog_path, progress)

            # Gates 2-6: Full end-to-end verification on 3 anomaly/scale-diverse real market-days
            targets = [
                ("2026-11-24", "SUI"),
                ("2026-11-25", "BTC"),
                ("2026-11-26", "DOGE"),
            ]
        else:
            skip_set: set[tuple[str, str]] = set()
            for item in (skip_pairs or []):
                tok = str(item).strip()
                if not tok:
                    continue
                sep = ":" if ":" in tok else "_"
                d_part, s_part = tok.split(sep, 1)
                skip_set.add((d_part.strip(), s_part.strip().upper()))
            targets = [
                (d, s.upper())
                for s in symbols
                for d in dates
                if (d, s.upper()) not in skip_set
            ]

        reference_map = _load_reference_map(reference_path) if reference_path is not None else None
        progress["reference_path"] = str(reference_path) if reference_path is not None else None
        progress["skip_pairs"] = list(skip_pairs or [])
        progress["market_stats_only"] = {}

        completed = 0
        failed = 0
        for dt, sym in targets:
            key = f"{dt}_{sym}"
            summary_path = out_days_dir / f"{key}_summary.json"
            curves_path = out_days_dir / f"{key}_curves.npz"
            if summary_path.is_file() and curves_path.is_file():
                existing = json.loads(summary_path.read_text(encoding="utf-8"))
                if existing.get("status") == "complete":
                    print("MARKET_DAY_RESUME_SKIP", dt, sym, flush=True)
                    progress["market_days"][key] = _compact_day_index_entry(existing, summary_path.name, curves_path.name)
                    completed += 1
                    _write_json(prog_path, progress)
                    continue

            try:
                day_sum = _run_one_market_day(
                    date_utc=dt,
                    symbol=sym,
                    meta_cache=meta_cache,
                    inv_map=inv_map,
                    audit_gap_rows=audit_gap_rows,
                    remote_cache=remote_cache,
                    conv_sha=conv_sha,
                    out_days_dir=out_days_dir,
                    cache_input_dir=cache_input_dir,
                    reference_map=reference_map,
                    models=selected_models,
                    allow_stage5c_holdout_20261130=allow_stage5c_holdout_20261130,
                    include_dependent_continuity_unverified=include_dependent_continuity_unverified,
                )
                progress["market_days"][key] = _compact_day_index_entry(day_sum, summary_path.name, curves_path.name)
                completed += 1
            except Exception as exc:
                failed += 1
                progress["market_days"][key] = {
                    "status": "failed",
                    "date_utc": dt,
                    "symbol": sym,
                    "error": f"{type(exc).__name__}: {exc}"[:2000],
                    "trace": traceback.format_exc()[-3000:],
                }
                print("MARKET_DAY_FAILED", dt, sym, f"{type(exc).__name__}: {exc}", flush=True)
            _write_json(prog_path, progress)

        mstats_completed = 0
        mstats_failed = 0
        if market_stats_only_symbols:
            out_stats_dir = out_dir / "market_stats"
            out_stats_dir.mkdir(parents=True, exist_ok=True)
            for sym_raw in market_stats_only_symbols:
                sym = str(sym_raw).upper()
                for dt in dates:
                    key = f"{dt}_{sym}"
                    try:
                        ms_res = _run_market_stats_only_day(
                            date_utc=dt,
                            symbol=sym,
                            meta_cache=meta_cache,
                            inv_map=inv_map,
                            audit_gap_rows=audit_gap_rows,
                            remote_cache=remote_cache,
                            conv_sha=conv_sha,
                            out_stats_dir=out_stats_dir,
                            cache_input_dir=cache_input_dir,
                        )
                        progress["market_stats_only"][key] = {
                            "status": "complete",
                            "file": f"market_stats/{key}_market_stats.json",
                            "maker_cache_key": ms_res["maker_cache_key"],
                            "elapsed_s": ms_res["elapsed_s"],
                        }
                        mstats_completed += 1
                    except Exception as exc:
                        mstats_failed += 1
                        progress["market_stats_only"][key] = {
                            "status": "failed",
                            "error": f"{type(exc).__name__}: {exc}"[:2000],
                        }
                        print("MARKET_STATS_ONLY_FAILED", dt, sym, f"{type(exc).__name__}: {exc}", flush=True)
                    _write_json(prog_path, progress)

        if mode == "focused_acceptance":
            checks = _evaluate_focused_acceptance(progress, out_days_dir)
            progress["acceptance_checks"] = checks
            all_ok = all(checks.values()) and failed == 0 and mstats_failed == 0
        else:
            all_ok = (completed == len(targets)) and (failed == 0) and (mstats_failed == 0)

        progress["status"] = "complete" if all_ok else "failed"
        progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        progress["elapsed_s"] = round(time.time() - t_all, 1)
        progress["peak_rss_mb"] = ub.peak_rss_mb()
        progress["summary"] = {
            "mode": mode,
            "batch_label": batch_label,
            "evaluation_protocol": "audited_scheme_b_v2",
            "targets_total": len(targets),
            "completed": completed,
            "failed": failed,
            "market_stats_only_completed": mstats_completed,
            "market_stats_only_failed": mstats_failed,
            "all_ok": all_ok,
            "index_discover_elapsed_s": meta_cache.index_discover_elapsed_s,
            "disk_free_gib": {
                p: round(shutil.disk_usage(p).free / (2 ** 30), 2)
                for p in ("/kaggle/working", "/tmp") if Path(p).exists()
            },
        }
        _write_json(prog_path, progress)
        print("EMPIRICAL_BATCH_DONE", json.dumps(progress["summary"], ensure_ascii=False), flush=True)
        if not all_ok:
            raise RuntimeError(f"Empirical job did not pass all checks: summary={progress['summary']}, checks={progress.get('acceptance_checks')}")
        return progress
    except Exception as exc:
        if progress.get("status") != "failed":
            progress["status"] = "failed"
            progress["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            progress["elapsed_s"] = round(time.time() - t_all, 1)
            progress["error"] = f"{type(exc).__name__}: {exc}"[:2000]
            progress["trace"] = traceback.format_exc()[-4000:]
            _write_json(prog_path, progress)
        raise
    finally:
        shutil.rmtree(ub.AUTH, ignore_errors=True)
        shutil.rmtree(ub.CACHE_AUTH, ignore_errors=True)
        shutil.rmtree(ub.SCRATCH, ignore_errors=True)


def _compact_day_index_entry(day_sum: dict[str, Any], summary_file: str, curves_file: str) -> dict[str, Any]:
    res = day_sum["research"]
    emp = res["empirical_v2"]
    s5a = {r["model"]: r for r in (res.get("stage5a") or {}).get("table") or ()}
    iso_cats = [r.get("isolation_category") for r in emp["isolation_provenance"]["intervals"]]
    aud_v2 = emp.get("audited_eval_v2") or {}
    w_aud = aud_v2.get("audit_2_3_warmup_boundary") or {}
    frz = emp.get("frozen_public_signal") or {}
    return {
        "status": "complete",
        "evaluation_protocol": emp.get("evaluation_protocol", "legacy"),
        "date_utc": day_sum["date_utc"],
        "symbol": day_sum["symbol"],
        "elapsed_s": day_sum["elapsed_s"],
        "peak_rss_mb": day_sum["peak_rss_mb"],
        "summary_file": f"days/{summary_file}",
        "curves_file": f"days/{curves_file}",
        "signal_cache_key": day_sum["cache"]["signal_cache_key"],
        "maker_cache_key": day_sum["cache"]["maker_cache_key"],
        "cross_day_seed_sha256": day_sum["cache"]["cross_day_seed_sha256"],
        "isolation_categories": iso_cats,
        "shared_four_model_isolation_identical": emp["isolation_provenance"]["shared_four_model_isolation_windows_identical"],
        "shadow_5d_parity_verified": emp["shadow_full_5d_parity"]["parity_verified"],
        "mechanism_blocked": emp["mechanism_analysis_blocked"],
        "strict_warmup_gate_passed": w_aud.get("strict_warmup_gate_passed"),
        "reference_parity_passed": (day_sum.get("reference_parity_check") or {}).get("passed"),
        "accounting_all_closed": all(
            bool(m.get("accounting_closed")) for m in (res.get("stage1") or {}).get("models", {}).values()
        ),
        "signal_activations": emp["signal_health_native_bbo"]["episodes"]["total_activations"],
        "signal_duty_cycle_native_bbo": emp["signal_health_native_bbo"]["session"]["duty_cycle"],
        "signal_duty_cycle_engine": (frz.get("durations_seconds") or {}).get("duty_cycle_over_evaluable"),
        "gross_pnl_by_model": {m: round(float(r["gross_marked_pnl_usdt"]), 6) for m, r in s5a.items()},
        "fills_by_model": {m: int(r["fills"]) for m, r in s5a.items()},
    }


def _evaluate_focused_acceptance(progress: dict[str, Any], out_days_dir: Path) -> dict[str, bool]:
    sizing = progress.get("sizing_check_6sym") or {}
    md = progress.get("market_days") or {}

    def _load(key: str) -> dict[str, Any]:
        return json.loads((out_days_dir / f"{key}_summary.json").read_text(encoding="utf-8"))

    checks: dict[str, bool] = {
        "gate1_all_6_symbols_sizing_and_1125_seeded_cache_verified": (
            len(sizing) == 6
            and all(
                bool(sizing[s].get("cross_day_seed_sha256"))
                and float(sizing[s]["scenario"]["qty"]) >= float(sizing[s]["scenario"]["min_order_size"]) - 1e-12
                and float(sizing[s]["scenario"]["approx_order_notional_usdt"]) > 0.0
                for s in ALL_BYBIT_SYMBOLS
            )
        ),
        "gate2_all_3_target_days_completed": all(
            (md.get(k) or {}).get("status") == "complete"
            for k in ("2026-11-24_SUI", "2026-11-25_BTC", "2026-11-26_DOGE")
        ),
    }
    if not checks["gate2_all_3_target_days_completed"]:
        return checks

    d24 = _load("2026-11-24_SUI")
    d25 = _load("2026-11-25_BTC")
    d26 = _load("2026-11-26_DOGE")

    iso24 = [r["isolation_category"] for r in d24["research"]["empirical_v2"]["isolation_provenance"]["intervals"]]
    iso25 = [r["isolation_category"] for r in d25["research"]["empirical_v2"]["isolation_provenance"]["intervals"]]
    iso26 = [r["isolation_category"] for r in d26["research"]["empirical_v2"]["isolation_provenance"]["intervals"]]

    checks["gate3_1124_bybit_unrebuildable_isolated"] = "maker_book_anomaly" in iso24
    checks["gate3_1125_binance_gap_isolated"] = any("signal_gap" in c for c in iso25)
    checks["gate3_1126_binance_gaps_isolated"] = sum(1 for c in iso26 if "signal_gap" in c) >= 2
    checks["gate2_1125_cross_day_seed_consumed_full_day"] = (
        bool(d25["cache"].get("cross_day_seed_sha256"))
        and float(d25["research"]["initial_book_check"]["first_snapshot_offset_from_day_start_ms"]) <= 10.0
    )
    checks["gate4_signal_health_and_toxicity_computed"] = all(
        d["research"]["empirical_v2"]["signal_health_native_bbo"]["episodes"]["total_activations"] > 0
        and d["research"]["empirical_v2"]["toxicity_diagnostics"]["horizons"]["500"]["evaluated_fills"] > 0
        for d in (d24, d25, d26)
    )
    checks["gate5_shadow_5d_parity_verified_all"] = all(
        bool(d["research"]["empirical_v2"]["shadow_full_5d_parity"]["parity_verified"])
        for d in (d24, d25, d26)
    )
    checks["gate6_common_signal_and_4model_isolation_uniform"] = all(
        bool(d["research"]["empirical_v2"]["isolation_provenance"]["shared_four_model_isolation_windows_identical"])
        and d["research"]["empirical_v2"]["common_signal_stratification"]["models"]["glft"]["stratum_counts"]
        == d["research"]["empirical_v2"]["toxicity_diagnostics"]["stratum_counts"]
        and all(
            m in d["research"]["empirical_v2"]["shared_and_unique_fills"]["vs_models"]
            for m in ("both_1p0", "defensive_1p0", "risk_side_pause")
        )
        for d in (d24, d25, d26)
    )
    checks["gate_accounting_and_causality_all_passed"] = all(
        all(bool(m["accounting_closed"]) for m in d["research"]["stage1"]["models"].values())
        and all(all(m["causality_checks"].values()) for m in d["research"]["models"].values())
        for d in (d24, d25, d26)
    )
    return checks


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--mode", choices=("focused_acceptance", "batch"), required=True)
    ap.add_argument("--batch-label", required=True)
    ap.add_argument("--dates", nargs="+", default=list(ALL_BYBIT_DATES))
    ap.add_argument("--symbols", nargs="+", default=list(ALL_BYBIT_SYMBOLS))
    ap.add_argument("--models", nargs="+", default=None)
    ap.add_argument("--skip-pairs", nargs="*", default=[])
    ap.add_argument("--reference-json", type=Path, default=None)
    ap.add_argument("--market-stats-only-symbols", nargs="*", default=[])
    ap.add_argument("--out-dir", type=Path, default=ub.WORK)
    ap.add_argument("--inventory-csv", type=Path, default=Path("reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv"))
    ap.add_argument("--gap-csv", type=Path, default=Path("reports/data_audit_20261123_20261129/connection_gap_intervals.csv"))
    ap.add_argument("--collector-config", type=Path, default=ub.DEFAULT_COLLECTOR_CONFIG)
    ap.add_argument("--cache-input-dir", type=Path, default=None)
    ap.add_argument("--cache-rclone-conf", type=Path, default=None)
    ap.add_argument("--skip-kaggle-setup", action="store_true")
    ap.add_argument(
        "--allow-stage5c-holdout-20261130",
        action="store_true",
        help="Explicitly authorize Stage 5C formal holdout backtest on 2026-11-30 ONLY (>=2026-12-01 remains hard-blocked).",
    )
    ap.add_argument(
        "--include-dependent-continuity-unverified",
        action="store_true",
        help="Merge strategy-dependent-channel continuity_unverified audit rows (with frozen 500ms/1000ms recovery buffers) into isolation windows.",
    )
    args = ap.parse_args(argv)

    run_empirical_job(
        mode=args.mode,
        batch_label=args.batch_label,
        dates=list(args.dates),
        symbols=list(args.symbols),
        out_dir=args.out_dir,
        inventory_csv=args.inventory_csv,
        gap_csv=args.gap_csv,
        collector_config_path=args.collector_config,
        cache_input_dir=args.cache_input_dir,
        cache_rclone_conf=args.cache_rclone_conf,
        skip_kaggle_setup=args.skip_kaggle_setup,
        skip_pairs=list(args.skip_pairs),
        reference_path=args.reference_json,
        market_stats_only_symbols=list(args.market_stats_only_symbols),
        models=list(args.models) if args.models else None,
        allow_stage5c_holdout_20261130=bool(args.allow_stage5c_holdout_20261130),
        include_dependent_continuity_unverified=bool(args.include_dependent_continuity_unverified),
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
