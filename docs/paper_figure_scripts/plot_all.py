"""Re-render frozen paper figures without running a backtest."""
import argparse
import json
from pathlib import Path
from typing import Any
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from style import RC, DPI, FORMATS, color as palette_color

DATA = Path(__file__).resolve().parents[1] / "paper_figure_data"
MODELS = ("glft", "both_1p0", "defensive_1p0", "risk_side_pause")
COLORS = {m: palette_color(c) for m,c in zip(MODELS, (palette_color("#2c3e50"),palette_color("#1f77b4"),palette_color("#2ca02c"),palette_color("#d62728")))}
RANDOM_SEEDS = range(10)
HORIZONS_8 = (1,5,10,20,50,100,500,1000)

def save(fig, path):
    for ext in FORMATS:
        fig.savefig(path.with_suffix("." + ext), dpi=DPI, bbox_inches="tight")

def plot_core(out):
    meta = json.loads((DATA / "core_plot_provenance.json").read_text())
    dates = meta["dates_utc"]
    with np.load(DATA / "figure_3_1.npz", allow_pickle=False) as z:
        edges = z[f"{dates[0]}_edges"]
        counts = sum(z[f"{d}_bin_weights"] for d in dates)
        total = sum(float(z[f"{d}_bin_weights"].sum()+z[f"{d}_below_min_weight"]+z[f"{d}_above_max_weight"]) for d in dates)
        fig, ax = plt.subplots(figsize=(8.5,4.8))
        ax.bar((edges[1:]+edges[:-1])/2, counts/total/np.diff(edges),width=np.diff(edges)*0.92,color=palette_color("#34495e"))
        for threshold, c, ls in [(1,palette_color("#27ae60"),"--"),(-1,palette_color("#27ae60"),"--"),(1.645,palette_color("#c0392b"),"-"),(-1.645,palette_color("#c0392b"),"-")]:
            ax.axvline(threshold,color=palette_color(c),linestyle=ls)
        ax.set(xlim=(-6,6),xlabel="Standardized abnormal spread",ylabel="Density",title="BTC abnormal spread distribution")
        save(fig,out/"figure_3_1_btc_abnormal_spread.png"); plt.close(fig)
    with np.load(DATA / "figure_5_1.npz", allow_pickle=False) as z:
        fig, axes = plt.subplots(2,2,figsize=(13.5,7.8),sharex="col")
        for j,date in enumerate(meta["typical_dates"]):
            for m in MODELS:
                prefix=f"{date}_{m}_"
                t=z[prefix+"t_s"]/3600
                axes[0,j].plot(t,z[prefix+"gross_pnl_usdt"],label=m,color=COLORS[m],lw=1.25)
                axes[1,j].plot(t,z[prefix+"pos_contracts"],label=m,color=COLORS[m],lw=.95)
            axes[0,j].set(title=f"{date}: Δ={meta['daily_pnl_deltas'][date]:+.2f} USDT",ylabel="Cumulative gross PnL (USDT)")
            axes[1,j].set(xlabel="UTC hour",ylabel="Inventory (contracts)")
            axes[0,j].legend(fontsize=8)
        for ax in axes.flat:
            ax.axhline(0,color=palette_color("#95a5a6"),ls="--",lw=.8); ax.grid(alpha=.25)
        fig.tight_layout(); save(fig,out/"figure_5_1_btc_pnl_inventory.png"); plt.close(fig)
    with np.load(DATA / "figure_5_2.npz",allow_pickle=False) as z:
        fig,axes=plt.subplots(2,2,figsize=(13.5,7.8))
        for j,h in enumerate((500,1000)):
            # Reconstruct the exact empirical distribution, not individual trade records.
            p={m:np.concatenate([np.repeat(z[f"{d}_{m}_{h}_values"],z[f"{d}_{m}_{h}_counts"]) for d in dates]) for m in MODELS}
            p01,p10,p99=np.quantile(p["glft"],[.01,.10,.99])
            bins_full=np.linspace(p01,p99,80); bins_tail=np.linspace(p01,min(0.,p10+1.),50)
            for m,v in p.items():
                axes[j,0].hist(v,bins=bins_full,density=True,histtype="step",color=COLORS[m],label=f"{m} (mean={v.mean():+.2f})")
                axes[j,1].hist(v[v<=bins_tail[-1]],bins=bins_tail,density=True,histtype="step",color=COLORS[m],label=f"{m} (p10={np.quantile(v,.1):+.2f})")
            for k in range(2):
                ax=axes[j,k]; ax.axvline(p10,color=palette_color("#c0392b"),ls=":",label=f"GLFT p10={p10:.2f}")
                ax.set(title=f"{h}ms "+("Full body" if k==0 else "Left tail"),xlabel="Total Markout (bps)",ylabel="Density" if k==0 else "Conditional tail density")
                ax.legend(fontsize=8); ax.grid(alpha=.25)
        fig.tight_layout(); save(fig,out/"figure_5_2_btc_markout_distribution.png"); plt.close(fig)

def _generate_figures(
    *,
    dates: list[str],
    by_day_model: dict[tuple[str, str], dict[str, Any]],
    seed_7day: list[dict[str, Any]],
    table54_map: dict[str, dict[str, Any]],
    fig_dir: Path,
) -> dict[str, str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig_dir.mkdir(parents=True, exist_ok=True)
    x = np.arange(len(dates))
    short_dates = [d[5:] for d in dates]

    # Fig 5-4a: Daily paired differences vs glft across all 7 dates
    fig, axes = plt.subplots(3, 1, figsize=(12.5, 10.2), sharex=True)
    series_specs = [
        ("both_1p0", "Real direction (both_1p0)", palette_color("#1f77b4"), "-o", 2.0),
        ("reverse_direction", "Reverse direction", palette_color("#d62728"), "--s", 1.8),
        ("symmetric_widen", "Symmetric widen (directionless)", palette_color("#2ca02c"), "-^", 1.8),
        ("both_side_pause", "Both-side pause (directionless)", palette_color("#9467bd"), "-d", 1.8),
    ]
    panels = [
        (axes[0], "delta_vs_glft_gross_usdt", "Δ Zero-Fee Gross PnL vs glft (USDT)"),
        (axes[1], "delta_vs_glft_bps", "Δ Gross PnL / Turnover vs glft (bps)"),
        (axes[2], "tm_500ms_mean", "Δ Total Markout 500ms vs glft (bps)"),
    ]
    for ax, col, ylabel in panels:
        # Random 10-seed band (min..max + mean)
        r_means, r_mins, r_maxs = [], [], []
        for dt in dates:
            g_tm5 = float(by_day_model[(dt, "glft")]["tm_500ms_mean"])
            vals = []
            for s in RANDOM_SEEDS:
                row = by_day_model.get((dt, f"random_direction_seed_{s}"))
                if row is not None and row[col] is not None:
                    v = float(row[col]) - (g_tm5 if col == "tm_500ms_mean" else 0.0)
                    vals.append(v)
            r_means.append(float(np.mean(vals)) if vals else np.nan)
            r_mins.append(float(np.min(vals)) if vals else np.nan)
            r_maxs.append(float(np.max(vals)) if vals else np.nan)
        ax.fill_between(x, r_mins, r_maxs, color=palette_color("#ff7f0e"), alpha=0.22, label="Random direction (10 seeds min–max)")
        ax.plot(x, r_means, color=palette_color("#ff7f0e"), linestyle=":", marker="x", linewidth=1.7, label="Random direction (10-seed mean)")

        for mkey, lbl, color, fmt, lw in series_specs:
            ys = []
            for dt in dates:
                g_tm5 = float(by_day_model[(dt, "glft")]["tm_500ms_mean"])
                row = by_day_model.get((dt, mkey))
                if row is not None and row[col] is not None:
                    v = float(row[col]) - (g_tm5 if col == "tm_500ms_mean" else 0.0)
                    ys.append(v)
                else:
                    ys.append(np.nan)
            ax.plot(x, ys, fmt, color=color, linewidth=lw, label=lbl, markersize=5.5)

        ax.axhline(0.0, color=palette_color("#34495e"), linewidth=1.0, linestyle="-")
        ax.set_ylabel(ylabel, fontsize=9.5)
        ax.grid(alpha=0.25)
    axes[0].legend(fontsize=8.5, ncol=3, loc="best")
    axes[-1].set_xticks(x)
    axes[-1].set_xticklabels(short_dates)
    axes[-1].set_xlabel("UTC Date (2026)")
    fig.suptitle("Fig 5-4A: BTC Daily Paired Differences vs Baseline GLFT (Direction Controls, 2026-11-23..29)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p_a = fig_dir / "figure_5_4_btc_direction_daily.png"
    save(fig, p_a)
    plt.close(fig)

    # Fig 5-4B: Position of real direction (`both_1p0`) in the 10-seed random distribution
    fig, axes = plt.subplots(2, 2, figsize=(13.5, 8.2))
    metric_specs = [
        (axes[0, 0], "mean_gross_pnl_usdt", "7-Day Mean Zero-Fee Gross PnL (USDT)"),
        (axes[0, 1], "mean_gross_pnl_bps", "7-Day Mean Gross PnL / Turnover (bps)"),
        (axes[1, 0], "mean_tm_500ms_bps", "7-Day Mean Total Markout 500ms (bps)"),
        (axes[1, 1], "mean_tm_500ms_worst10_bps", "7-Day Mean 500ms Worst10 Markout (bps)"),
    ]
    ref_lines = [
        ("glft", "glft (baseline)", palette_color("#2c3e50"), "--"),
        ("both_1p0", "both_1p0 (real dir)", palette_color("#1f77b4"), "-"),
        ("reverse_direction", "reverse_direction", palette_color("#d62728"), "-."),
        ("symmetric_widen", "symmetric_widen", palette_color("#2ca02c"), ":"),
        ("both_side_pause", "both_side_pause", palette_color("#9467bd"), ":"),
    ]
    for ax, col, title in metric_specs:
        s_vals = [float(r[col]) for r in seed_7day if r[col] is not None]
        s_ids = [int(r["seed"]) for r in seed_7day if r[col] is not None]
        ax.scatter(s_vals, s_ids, color=palette_color("#ff7f0e"), s=55, zorder=4, label="Random seeds (0..9)")
        if s_vals:
            ax.axvspan(min(s_vals), max(s_vals), color=palette_color("#ff7f0e"), alpha=0.14)
            ax.axvline(float(np.mean(s_vals)), color=palette_color("#ff7f0e"), linestyle="--", linewidth=1.3, label=f"Random mean ({np.mean(s_vals):.3f})")
        for mkey, lbl, col_hex, ls in ref_lines:
            v = table54_map.get(mkey, {}).get(col)
            if v is not None:
                ax.axvline(float(v), color=col_hex, linestyle=ls, linewidth=2.0, label=f"{lbl} ({float(v):.3f})")
        ax.set_yticks(list(RANDOM_SEEDS))
        ax.set_yticklabels([f"seed {s}" for s in RANDOM_SEEDS], fontsize=8)
        ax.set_title(title, fontsize=10, fontweight="bold")
        ax.grid(alpha=0.25)
        ax.legend(fontsize=7.5, loc="best")
    fig.suptitle("Fig 5-4B: Position of Real Direction (`both_1p0`) vs 10-Seed Random Distribution & Controls (BTC 7d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p_b = fig_dir / "figure_5_5_btc_direction_random.png"
    save(fig, p_b)
    plt.close(fig)

    return {"fig5_4a": p_a.name, "fig5_4b": p_b.name}


def plot_direction(out):
    root=DATA/"btc_direction_controls_5_4"
    d=pd.read_csv(root/"direction_controls_daily_all.csv")
    _generate_figures(dates=sorted(d.date_utc.unique()),by_day_model={(r["date_utc"],r["model"]):r for r in d.to_dict("records")},
        seed_7day=pd.read_csv(root/"random_seeds_10_summary.csv").to_dict("records"),
        table54_map={r["model"]:r for r in pd.read_csv(root/"table_5_4_paper_summary.csv").to_dict("records")},fig_dir=out)

def plot_supplement(fig_dir):
    root=DATA/"btc_short_horizon_and_random_pause"
    df_exp_a_summary=pd.read_csv(root/"exp_a_8horizon_markout_summary.csv")
    df_tox_sum=pd.read_csv(root/"exp_a_toxicity_8horizon_summary.csv")
    df_rt_sum=pd.read_csv(root/"exp_b_fixed_baseline_risk_timing_summary.csv")
    df_rp_10=pd.read_csv(root/"exp_b_random_time_pause_10seed_summary.csv").sort_values("seed")
    df=pd.read_csv(root/"exp_b_daily_all.csv")
    glft_sub=df[df.model=="glft"]
    bsp_sub=df[df.model=="both_side_pause"]
    n_days=df.date_utc.nunique()
    # Fig A1: 8-Horizon Markout Curves (all valid + updated only) + Signal Duration Reference
    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.2), dpi=180)
    x_pos = np.arange(len(HORIZONS_8))
    x_lbl = [f"{h}ms" for h in HORIZONS_8]
    styles = [
        ("glft", "glft (baseline)", palette_color("#1f2937"), "--", "o"),
        ("both_1p0", "both_1p0 (real dir)", palette_color("#1f77b4"), "-", "o"),
        ("defensive_1p0", "defensive_1p0", palette_color("#0ea5e9"), "-", "^"),
        ("risk_side_pause", "risk_side_pause", palette_color("#14b8a6"), "-", "v"),
        ("symmetric_widen", "symmetric_widen", palette_color("#2ca02c"), ":", "s"),
        ("both_side_pause", "both_side_pause", palette_color("#9467bd"), ":", "D"),
        ("random_direction_10seed_mean", "random_dir (10-seed)", palette_color("#ff7f0e"), "-.", "x"),
        ("reverse_direction", "reverse_direction", palette_color("#d62728"), "--", "s"),
    ]
    loc_sum = df_exp_a_summary[df_exp_a_summary["clock"] == "local"]
    for mkey, lbl, col, ls, mk in styles:
        sub = loc_sum[loc_sum["model_group"] == mkey].sort_values("horizon_ms")
        if len(sub) != len(HORIZONS_8):
            continue
        axes[0].plot(x_pos, sub["mean_bps"], label=lbl, color=col, linestyle=ls, marker=mk, lw=1.8, ms=4.5)
        axes[1].plot(x_pos, sub["updated_mean_bps"], label=lbl, color=col, linestyle=ls, marker=mk, lw=1.8, ms=4.5)
    # Signal episode duration median marker (~14ms sits between 10ms (idx 2) and 20ms (idx 3))
    med_durs = pd.read_csv(DATA / "btc_direction_controls_5_4/frozen_public_signal_summary_7day.csv")["ep_duration_p50_ms"].tolist()
    mean_med_dur = float(np.mean(med_durs))
    for ax_i, title in ((0, "All Clean Valid Fills: Mean TM (bps)"), (1, "Future Quote Updated Only: Mean TM (bps)")):
        axes[ax_i].axvspan(2.0, 3.0, color=palette_color("#fef3c7"), alpha=0.55, label=f"Signal ep p50 ({mean_med_dur:.1f}ms)" if ax_i == 0 else None)
        axes[ax_i].set_xticks(x_pos)
        axes[ax_i].set_xticklabels(x_lbl, rotation=30)
        axes[ax_i].set_title(title, fontsize=10.5, fontweight="bold")
        axes[ax_i].set_ylabel("Total Markout (bps)")
        axes[ax_i].grid(alpha=0.25)
    axes[0].legend(fontsize=7.5, loc="lower left")

    # Panel 3: Future Quote Updated Rate & Coverage across 8 horizons (`glft` & `both_1p0`)
    for mkey, lbl, col, mk in (("glft", "glft updated rate", palette_color("#1f2937"), "o"), ("both_1p0", "both_1p0 updated rate", palette_color("#1f77b4"), "^")):
        sub = loc_sum[loc_sum["model_group"] == mkey].sort_values("horizon_ms")
        axes[2].plot(x_pos, 100.0 * sub["updated_rate"], label=lbl, color=col, marker=mk, lw=2.0)
    axes[2].axvspan(2.0, 3.0, color=palette_color("#fef3c7"), alpha=0.55)
    axes[2].set_xticks(x_pos)
    axes[2].set_xticklabels(x_lbl, rotation=30)
    axes[2].set_title("Future Quote Updated Rate (%)", fontsize=10.5, fontweight="bold")
    axes[2].set_ylabel("Updated Quotes (%)")
    axes[2].set_ylim(0, 105)
    axes[2].grid(alpha=0.25)
    axes[2].legend(fontsize=8.5, loc="lower right")
    fig.suptitle(f"Experiment A: BTC 8-Horizon Total Markout & Quote-Update Coverage ({n_days}d, Local Clock)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    save(fig, fig_dir / "figure_5_6_btc_markout_horizons.png")
    plt.close(fig)

    # Fig A2: Toxicity Precision & Recall across 8 horizons
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=180)
    t_loc = df_tox_sum[df_tox_sum["clock"] == "local"].sort_values("horizon_ms")
    t_exc = df_tox_sum[df_tox_sum["clock"] == "exchange"].sort_values("horizon_ms")
    axes[0].plot(x_pos, 100 * t_loc["norm_precision"], "o-", color=palette_color("#1f77b4"), label="Normal Precision (local)")
    axes[0].plot(x_pos, 100 * t_loc["norm_base_rate"], "o--", color=palette_color("#6b7280"), label="Normal Base Rate (local)")
    axes[0].plot(x_pos, 100 * t_exc["norm_precision"], "s:", color=palette_color("#0ea5e9"), label="Normal Precision (exch)")
    axes[0].set_xticks(x_pos); axes[0].set_xticklabels(x_lbl, rotation=30)
    axes[0].set_title("Normal Toxicity (TM < 0) Precision vs Base Rate", fontweight="bold")
    axes[0].set_ylabel("Rate (%)"); axes[0].grid(alpha=0.25); axes[0].legend(fontsize=8)

    axes[1].plot(x_pos, 100 * t_loc["sev_precision"], "o-", color=palette_color("#d62728"), label="Severe Precision (local)")
    axes[1].plot(x_pos, 100 * t_loc["sev_recall"], "^-", color=palette_color("#2ca02c"), label="Severe Recall (local)")
    axes[1].plot(x_pos, 100 * t_loc["sev_base_rate"], "--", color=palette_color("#6b7280"), label="Severe Base Rate (10%)")
    axes[1].set_xticks(x_pos); axes[1].set_xticklabels(x_lbl, rotation=30)
    axes[1].set_title("Severe Toxicity (<= Daily GLFT p10) Precision & Recall", fontweight="bold")
    axes[1].set_ylabel("Rate (%)"); axes[1].grid(alpha=0.25); axes[1].legend(fontsize=8)
    fig.suptitle(f"Experiment A: Cross-Exchange Signal Toxicity Identification vs Horizon (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    save(fig, fig_dir / "figure_5_3_btc_toxicity_horizon.png")
    plt.close(fig)

    # Fig B1: Real `both_side_pause` vs 10-seed `random_time_pause` distribution
    fig, axes = plt.subplots(2, 2, figsize=(13.0, 8.2), dpi=180)
    panels = [
        ("gross_pnl_usdt", "Mean Zero-Fee Gross PnL (USDT)", axes[0, 0]),
        ("gross_pnl_bps", "Mean Gross PnL / Turnover (bps)", axes[0, 1]),
        ("tm_500ms_bps", "Mean Total Markout 500ms (bps)", axes[1, 0]),
        ("tm_500ms_worst10_bps", "Mean 500ms Worst10 Markout (bps)", axes[1, 1]),
    ]
    y_seeds = np.arange(len(df_rp_10))
    for col, title, ax in panels:
        mc = f"mean_{col}"
        vals = df_rp_10[mc].to_numpy(dtype=float)
        glft_v = float(glft_sub[col].mean())
        bsp_v = float(bsp_sub[col].mean())
        ax.axvspan(vals.min(), vals.max(), color=palette_color("#ff7f0e"), alpha=0.14)
        ax.scatter(vals, y_seeds, color=palette_color("#ff7f0e"), s=55, zorder=4, label="Random-time pause seeds (0..9)")
        ax.axvline(vals.mean(), color=palette_color("#ff7f0e"), ls="--", lw=1.6, label=f"Random-time mean ({vals.mean():.3f})")
        ax.axvline(glft_v, color=palette_color("#1f2937"), ls="--", lw=1.8, label=f"glft baseline ({glft_v:.3f})")
        ax.axvline(bsp_v, color=palette_color("#9467bd"), ls="-", lw=2.3, label=f"both_side_pause real ({bsp_v:.3f})")
        ax.set_yticks(y_seeds)
        ax.set_yticklabels([f"seed {s}" for s in df_rp_10["seed"]])
        ax.set_title(title, fontsize=10.5, fontweight="bold")
        ax.grid(alpha=0.25)
        ax.legend(fontsize=7.8, loc="best")
    fig.suptitle(f"Experiment B: Real Signal Pause (`both_side_pause`) vs 10-Seed Random-Time Pause (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    save(fig, fig_dir / "figure_5_7_btc_random_pause.png")
    plt.close(fig)

    # Fig B2: Fixed-Baseline GLFT Risk-Timing Identification (Real vs Random Pause Windows)
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 4.8), dpi=180)
    r_real = df_rt_sum[df_rt_sum["window_group"] == "real_pause"].sort_values("horizon_ms")
    r_rand = df_rt_sum[df_rt_sum["window_group"] == "random_pause_10seed_mean"].sort_values("horizon_ms")
    axes[0].plot(x_pos, 100 * r_real["sev_recall"], "o-", color=palette_color("#9467bd"), lw=2.2, label="Real signal pause (severe recall)")
    axes[0].plot(x_pos, 100 * r_rand["sev_recall"], "s--", color=palette_color("#ff7f0e"), lw=2.0, label="Random-time pause 10-seed mean")
    axes[0].plot(x_pos, 100 * r_real["covered_fill_fraction"], "^:", color=palette_color("#6b7280"), lw=1.5, label="Real pause all-fill coverage")
    axes[0].plot(x_pos, 100 * r_rand["covered_fill_fraction"], "v:", color=palette_color("#d97706"), lw=1.5, label="Random pause all-fill coverage")
    axes[0].set_xticks(x_pos); axes[0].set_xticklabels(x_lbl, rotation=30)
    axes[0].set_title("Fixed GLFT Fill Set: Severe Toxic Recall & Fill Coverage (%)", fontweight="bold")
    axes[0].set_ylabel("Share of Baseline GLFT Fills (%)"); axes[0].grid(alpha=0.25); axes[0].legend(fontsize=7.8)

    axes[1].plot(x_pos, r_real["covered_mean_tm_bps"], "o-", color=palette_color("#9467bd"), lw=2.2, label="Real pause covered fills TM")
    axes[1].plot(x_pos, r_rand["covered_mean_tm_bps"], "s--", color=palette_color("#ff7f0e"), lw=2.0, label="Random pause covered fills TM")
    axes[1].plot(x_pos, r_real["uncovered_mean_tm_bps"], "^:", color=palette_color("#1f2937"), lw=1.5, label="Outside real pause TM")
    axes[1].set_xticks(x_pos); axes[1].set_xticklabels(x_lbl, rotation=30)
    axes[1].set_title("Fixed GLFT Fill Set: Mean TM Inside vs Outside Pause Window", fontweight="bold")
    axes[1].set_ylabel("Total Markout (bps)"); axes[1].grid(alpha=0.25); axes[1].legend(fontsize=8)
    fig.suptitle(f"Experiment B: Fixed-Baseline Risk-Timing Identification Across Horizons (BTC {n_days}d)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    save(fig, fig_dir / "figure_5_8_btc_risk_timing.png")
    plt.close(fig)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir",type=Path,default=Path("paper_figures_rendered"))
    args=parser.parse_args()
    args.output_dir.mkdir(parents=True,exist_ok=True)
    with plt.rc_context(RC):
        plot_core(args.output_dir)
        plot_direction(args.output_dir)
        plot_supplement(args.output_dir)
    for path in sorted(args.output_dir.glob("figure_5_*.png")):
        print(path)
    assert len(list(args.output_dir.glob("figure_5_*.png")))==8

if __name__=="__main__":
    main()
