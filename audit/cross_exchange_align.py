#!/usr/bin/env python3
"""Zero-rescan cross-exchange simultaneous mid-price & basis alignment verifier (D07).

Consumes compact `mid_grid_<exchange>_<date>.json.gz` outputs produced during the
single-pass scan and computes:
  - Simultaneous basis `(m_target - m_binance) / m_binance * 10000` (bps) quantiles
  - Price ratio bounds `min/max(m_target / m_binance)` (catches unit/multiplier/decimal shifts)
  - Cross-exchange 1-second log-return Pearson correlation
  - Extreme basis outlier seconds (`|basis| > 50 bps`, `> 100 bps`)
"""
from __future__ import annotations

import argparse
import gzip
import json
import math
from pathlib import Path
from typing import Any

from audit import AUDIT_SCHEMA_VERSION
from scripts.tokyo_l2_raw_audit import ALL_SYMBOLS, BINANCE


def load_mid_grid(path: Path) -> dict[str, Any]:
    path = Path(path)
    if path.suffix == ".gz":
        with gzip.open(path, "rb") as gz:
            return json.loads(gz.read().decode("utf-8"))
    return json.loads(path.read_text(encoding="utf-8"))


def _quantile_sorted(sv: list[float], q: float) -> float | None:
    if not sv:
        return None
    idx = min(len(sv) - 1, max(0, int(math.ceil(q * len(sv))) - 1))
    return round(sv[idx], 4)


def align_day_grids(
    date_utc: str,
    grids_by_exchange: dict[str, dict[str, Any]],
    *,
    ref_exchange: str = BINANCE,
    outlier_bps: float = 50.0,
) -> dict[str, Any]:
    """Compare all target exchanges against `ref_exchange` on identical UTC seconds."""
    if ref_exchange not in grids_by_exchange:
        raise ValueError(f"Reference exchange {ref_exchange!r} missing from grids")
    ref_grid = grids_by_exchange[ref_exchange]
    pairs: dict[str, dict[str, Any]] = {}
    anomalies: list[dict[str, Any]] = []

    for ex, tgt_grid in sorted(grids_by_exchange.items()):
        if ex == ref_exchange:
            continue
        per_sym: dict[str, Any] = {}
        for sym in ALL_SYMBOLS:
            r_arr = (ref_grid.get("symbols") or {}).get(sym, {}).get("mid_1s") or []
            t_arr = (tgt_grid.get("symbols") or {}).get(sym, {}).get("mid_1s") or []
            n = min(len(r_arr), len(t_arr))
            basis_vals: list[float] = []
            ratio_min = math.inf
            ratio_max = -math.inf
            gt_50 = 0
            gt_100 = 0
            outlier_samples: list[dict[str, Any]] = []

            # 1s log-return correlation accumulators
            r_ret_n = 0
            sum_x = sum_y = sum_xx = sum_yy = sum_xy = 0.0

            for k in range(n):
                rv = r_arr[k]
                tv = t_arr[k]
                if rv is None or tv is None or rv <= 0.0 or tv <= 0.0:
                    continue
                ratio = tv / rv
                if ratio < ratio_min:
                    ratio_min = ratio
                if ratio > ratio_max:
                    ratio_max = ratio
                bps = (tv - rv) / rv * 10000.0
                basis_vals.append(bps)
                ab = abs(bps)
                if ab > 50.0:
                    gt_50 += 1
                    if ab > 100.0:
                        gt_100 += 1
                    if ab > outlier_bps and len(outlier_samples) < 20:
                        outlier_samples.append({
                            "second_of_day": k,
                            "target_mid": tv,
                            "ref_mid": rv,
                            "basis_bps": round(bps, 3),
                        })

                if k > 0:
                    rp = r_arr[k - 1]
                    tp = t_arr[k - 1]
                    if rp is not None and tp is not None and rp > 0.0 and tp > 0.0:
                        x = math.log(rv / rp)
                        y = math.log(tv / tp)
                        r_ret_n += 1
                        sum_x += x
                        sum_y += y
                        sum_xx += x * x
                        sum_yy += y * y
                        sum_xy += x * y

            if not basis_vals:
                per_sym[sym] = {"aligned_seconds": 0}
                continue

            sv = sorted(basis_vals)
            mean_b = sum(sv) / len(sv)
            var_b = sum((v - mean_b) ** 2 for v in sv) / max(1, len(sv) - 1) if len(sv) > 1 else 0.0
            corr: float | None = None
            if r_ret_n > 2:
                num = r_ret_n * sum_xy - sum_x * sum_y
                den_x = r_ret_n * sum_xx - sum_x * sum_x
                den_y = r_ret_n * sum_yy - sum_y * sum_y
                if den_x > 0.0 and den_y > 0.0:
                    corr = round(num / math.sqrt(den_x * den_y), 6)

            unit_scale_ok = (0.95 <= ratio_min <= 1.05) and (0.95 <= ratio_max <= 1.05)
            per_sym[sym] = {
                "aligned_seconds": len(sv),
                "aligned_coverage": round(len(sv) / 86_400.0, 6),
                "basis_bps_mean": round(mean_b, 4),
                "basis_bps_std": round(math.sqrt(var_b), 4),
                "basis_bps_min": round(sv[0], 4),
                "basis_bps_p01": _quantile_sorted(sv, 0.01),
                "basis_bps_p05": _quantile_sorted(sv, 0.05),
                "basis_bps_p50": _quantile_sorted(sv, 0.50),
                "basis_bps_p95": _quantile_sorted(sv, 0.95),
                "basis_bps_p99": _quantile_sorted(sv, 0.99),
                "basis_bps_max": round(sv[-1], 4),
                "ratio_min": round(ratio_min, 6),
                "ratio_max": round(ratio_max, 6),
                "unit_scale_ok": unit_scale_ok,
                "abs_basis_gt_50bps_seconds": gt_50,
                "abs_basis_gt_100bps_seconds": gt_100,
                "ret_1s_aligned_pairs": r_ret_n,
                "ret_1s_pearson_corr": corr,
                "outlier_samples": outlier_samples,
            }
            if not unit_scale_ok or gt_100 > 0:
                anomalies.append({
                    "exchange": ex,
                    "ref_exchange": ref_exchange,
                    "date_utc": date_utc,
                    "symbol": sym,
                    "unit_scale_ok": unit_scale_ok,
                    "ratio_min": round(ratio_min, 6),
                    "ratio_max": round(ratio_max, 6),
                    "abs_basis_gt_100bps_seconds": gt_100,
                })
        pairs[ex] = per_sym

    return {
        "schema": AUDIT_SCHEMA_VERSION,
        "kind": "cross_exchange_price_alignment",
        "date_utc": date_utc,
        "ref_exchange": ref_exchange,
        "pairs": pairs,
        "anomalies": anomalies,
    }


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--date-utc", required=True)
    ap.add_argument("--grid-dir", type=Path, required=True)
    ap.add_argument("--out-json", type=Path, required=True)
    args = ap.parse_args()

    grids: dict[str, dict[str, Any]] = {}
    for p in sorted(args.grid_dir.glob(f"mid_grid_*_{args.date_utc}.json*")):
        g = load_mid_grid(p)
        grids[str(g["exchange"])] = g
    res = align_day_grids(args.date_utc, grids)
    args.out_json.parent.mkdir(parents=True, exist_ok=True)
    args.out_json.write_text(json.dumps(res, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
