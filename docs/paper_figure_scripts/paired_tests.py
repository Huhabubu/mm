"""Exact two-sided paired tests, seven UTC days. No backtest."""
import csv
from itertools import product
from pathlib import Path
from statistics import mean, stdev
from math import isfinite

ROOT = Path(__file__).resolve().parents[1] / "paper_figure_data"
DATES = [f"2026-11-{d}" for d in range(23, 30)]

def read(path):
    with (ROOT / path).open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))

def exact_tests(differences):
    # Drop exact zeros for both tests; average ranks for tied absolute differences.
    d = [x for x in differences if x != 0]
    n = len(d)
    a = [abs(x) for x in d]
    ranks = [1 + sum(y < x for y in a) + (sum(y == x for y in a) - 1) / 2 for x in a]
    pos = sum(x > 0 for x in d)
    total = sum(ranks)
    wplus = sum(r for r, x in zip(ranks, d) if x > 0)
    w = min(wplus, total - wplus)
    sign_count = rank_count = 0
    for signs in product((0, 1), repeat=n):
        k = sum(signs)
        t = sum(r * z for r, z in zip(ranks, signs))
        sign_count += min(k, n-k) <= min(pos, n-pos)
        rank_count += min(t, total-t) <= w + 1e-12
    return n, pos, n-pos, sign_count / 2**n, w, rank_count / 2**n

def value(rows, date, model, field):
    match = [r for r in rows if r["date_utc"] == date and
             (r["model"].startswith(model) if model.endswith("_seed_") else r["model"] == model)]
    if model.endswith("_seed_"):
        assert {r["model"] for r in match} == {model + str(i) for i in range(10)}
    assert len(match) == (10 if model.endswith("_seed_") else 1)
    vals = [float(r[field]) for r in match]
    assert all(isfinite(v) for v in vals)
    return mean(vals)

def compute():
    core = read("btc_7day/btc_core_model_days_28.csv")
    direction = read("btc_direction_controls_5_4/direction_controls_daily_all.csv")
    pause = read("btc_short_horizon_and_random_pause/exp_b_daily_all.csv")
    mark = [r for r in read("btc_short_horizon_and_random_pause/exp_a_8horizon_markout_daily.csv")
            if r["clock"] == "local" and r["horizon_ms"] == "500"]
    comparisons = [(m, "glft", core) for m in ("both_1p0", "defensive_1p0", "risk_side_pause")]
    comparisons += [("both_1p0", "reverse_direction", direction),
                    ("both_1p0", "random_direction_seed_", direction),
                    ("both_side_pause", "random_time_pause_seed_", pause)]
    results = []
    for model, ref, table in comparisons:
        for metric in ("gross_pnl_usdt", "gross_pnl_bps", "tm_500ms_bps"):
            source, field = (mark, "mean_bps") if metric == "tm_500ms_bps" else (table, metric)
            d = [value(source, date, model, field)-value(source, date, ref, field) for date in DATES]
            n, pos, neg, sign_p, w, wilcoxon_p = exact_tests(d)
            results.append(dict(model=model, reference=ref.replace("_seed_", "_10seed_mean") if ref.endswith("_seed_") else ref,
                metric=metric, n_days=7, n_nonzero=n, n_positive=pos, n_negative=neg, n_zero=7-n,
                mean_diff=mean(d), std_diff=stdev(d), min_diff=min(d), max_diff=max(d),
                sign_p_two_sided=sign_p, wilcoxon_W=w, wilcoxon_p_two_sided=wilcoxon_p, **dict(zip(DATES,d))))
    return results

if __name__ == "__main__":
    rows = compute()
    path = ROOT / "btc_7day_paired_tests.csv"
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} comparisons written to {path}")
