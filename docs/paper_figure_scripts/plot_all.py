"""从冻结的统计结果独立重绘论文图件，不运行回测。"""
import argparse
import json
import warnings
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from style import RC, DPI, FORMATS, NAMES, color, require_chinese_font

DATA = Path(__file__).resolve().parents[1] / "paper_figure_data"
MODELS = ("glft", "both_1p0", "defensive_1p0", "risk_side_pause")
H = (1, 5, 10, 20, 50, 100, 500, 1000)
S = {
    "glft": ("#1f2937", "--", "o"),
    "both_1p0": ("#1f77b4", "-", "o"),
    "defensive_1p0": ("#0ea5e9", "-", "^"),
    "risk_side_pause": ("#14b8a6", "-", "v"),
    "symmetric_widen": ("#2ca02c", ":", "s"),
    "both_side_pause": ("#9467bd", "-.", "D"),
    "random_direction": ("#ff7f0e", ":", "x"),
    "random_direction_10seed_mean": ("#ff7f0e", ":", "x"),
    "reverse_direction": ("#d62728", "--", "s"),
    "random_time_pause": ("#ff7f0e", "--", "s"),
}
FILES = {
    "3_1": "figure_3_1_btc_abnormal_spread",
    "5_1": "figure_5_1_btc_pnl_inventory",
    "5_2": "figure_5_2_btc_markout_distribution",
    "5_3": "figure_5_3_btc_toxicity_horizon",
    "5_4": "figure_5_4_btc_direction_daily",
    "5_5": "figure_5_5_btc_direction_random",
    "5_6": "figure_5_6_btc_markout_horizons",
    "5_7": "figure_5_7_btc_random_pause",
    "5_8": "figure_5_8_btc_risk_timing",
}

def line(ax, x, y, model, label=None, **kwargs):
    c, ls, mk = S[model]
    options = dict(color=color(c), ls=ls, marker=mk, lw=1.7, ms=4.5)
    options.update(kwargs)
    return ax.plot(x, y, label=label or NAMES[model], **options)

def shared_legend(fig, ncol=3):
    # 图例置于整张图外侧下方，避免覆盖任何数据区域。
    handles = {}
    for ax in fig.axes:
        hs, ls = ax.get_legend_handles_labels()
        for h, l in zip(hs, ls):
            if l not in handles:
                handles[l] = h
    if handles:
        fig.legend(list(handles.values()), list(handles), loc="outside lower center",
                   ncols=ncol, columnspacing=1.3, handlelength=2.2)

def save(fig, out, key, formats, legend_cols=3):
    shared_legend(fig, legend_cols)
    # Constrained layout allocates space for the external legend and all axis labels.
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    for legend in fig.legends:
        box = legend.get_window_extent(renderer)
        for ax in fig.axes:
            assert not box.overlaps(ax.get_window_extent(renderer)), f"{key}: legend overlaps data"
    assert fig._suptitle is None, f"{key}: unexpected top-level title"
    for ext in formats:
        fig.savefig(out / (FILES[key] + "." + ext), dpi=DPI, bbox_inches="tight")
    plt.close(fig)

def horizons(ax, ylabel):
    ax.set(xticks=range(len(H)), xticklabels=[str(h) for h in H],
           xlabel="观察期限（ms）", ylabel=ylabel)

def plot_core(out, formats):
    meta = json.loads((DATA / "core_plot_provenance.json").read_text(encoding="utf-8"))
    dates = meta["dates_utc"]
    with np.load(DATA / "figure_3_1.npz", allow_pickle=False) as z:
        edges = z[f"{dates[0]}_edges"]
        assert all(np.array_equal(edges, z[f"{d}_edges"]) for d in dates)
        counts = sum(z[f"{d}_bin_weights"] for d in dates)
        total = sum(float(z[f"{d}_bin_weights"].sum() + z[f"{d}_below_min_weight"] + z[f"{d}_above_max_weight"]) for d in dates)
        fig, ax = plt.subplots(figsize=(8.6, 4.8), layout="constrained")
        ax.axvspan(-1, 1, color="#D5E9E3", alpha=.65, label=r"正常锚刷新带（$\pm1\sigma$）")
        ax.bar((edges[1:]+edges[:-1])/2, counts/total/np.diff(edges),
               width=np.diff(edges)*.95, color="#46677D", alpha=.90, label="标准化异常价差分布")
        for t in (-1, 1):
            ax.axvline(t, color="#268578", ls="--", lw=1.5)
        for j,t in enumerate((-1.645, 1.645)):
            ax.axvline(t, color="#C53B38", ls="-.", lw=1.7,
                       label=r"信号激活门槛（$\pm1.645\sigma$）" if j==0 else None)
        ax.set(xlim=(-6,6), xlabel="标准化异常价差（z值）", ylabel="概率密度")
        save(fig,out,"3_1",formats)
    with np.load(DATA / "figure_5_1.npz", allow_pickle=False) as z:
        fig, axes = plt.subplots(2,2,figsize=(12.3,7.6),sharex="col",layout="constrained")
        for j,date in enumerate(meta["typical_dates"]):
            for m in MODELS:
                prefix=f"{date}_{m}_"
                t=z[prefix+"t_s"]/3600
                for i,field in enumerate(("gross_pnl_usdt","pos_contracts")):
                    line(axes[i,j],t,z[prefix+field],m,marker=None,lw=1.1)
            axes[0,j].set(title=f"{date}（配对改善 {meta['daily_pnl_deltas'][date]:+.2f} USDT）",
                          ylabel="累计毛损益（USDT）")
            axes[1,j].set(xlabel="UTC 时刻（小时）",ylabel="库存（BTC）")
        for ax in axes.flat:
            ax.axhline(0,color="#9CA3AF",ls="--",lw=.7)
        save(fig,out,"5_1",formats,4)
    with np.load(DATA / "figure_5_2.npz",allow_pickle=False) as z:
        fig,axes=plt.subplots(2,2,figsize=(12.2,7.5),layout="constrained")
        for j,h in enumerate((500,1000)):
            p={m:np.concatenate([np.repeat(z[f"{d}_{m}_{h}_values"],z[f"{d}_{m}_{h}_counts"]) for d in dates]) for m in MODELS}
            p01,p10,p99=np.quantile(p["glft"],[.01,.10,.99])
            bins_full=np.linspace(p01,p99,80)
            bins_tail=np.linspace(p01,min(0.,p10+1.),50)
            for m,v in p.items():
                c,ls,_=S[m]
                axes[j,0].hist(v,bins=bins_full,density=True,histtype="step",color=color(c),ls=ls,lw=1.4,label=NAMES[m])
                axes[j,1].hist(v[v<=bins_tail[-1]],bins=bins_tail,density=True,histtype="step",color=color(c),ls=ls,lw=1.4,label=NAMES[m])
            for k in range(2):
                ax=axes[j,k]
                ax.axvline(p10,color="#C53B38",ls=":",label="基准 GLFT 的10%分位数")
                ax.set(title=f"{h} ms · "+("主体分布" if k==0 else "左尾放大"),
                       xlabel="总 Markout（bps）",ylabel="概率密度" if k==0 else "条件尾部密度")
        save(fig,out,"5_2",formats,3)

def plot_direction(out, formats):
    root=DATA/"btc_direction_controls_5_4"
    d=pd.read_csv(root/"direction_controls_daily_all.csv")
    seeds=pd.read_csv(root/"random_seeds_10_summary.csv").sort_values("seed")
    summary=pd.read_csv(root/"table_5_4_paper_summary.csv").set_index("model")
    dates=sorted(d.date_utc.unique())
    x=np.arange(len(dates))
    fig, axes=plt.subplots(3,1,figsize=(10.8,9.2),sharex=True,layout="constrained")
    for ax,col,ylabel in zip(axes,("delta_vs_glft_gross_usdt","delta_vs_glft_bps","tm_500ms_mean"),
                             ("毛损益配对差（USDT）","单位成交额毛损益差（bps）","500 ms 总 Markout 差（bps）")):
        pivot=d.pivot(index="date_utc",columns="model",values=col).loc[dates]
        if col=="tm_500ms_mean":
            pivot=pivot.sub(pivot["glft"],axis=0)
        random=pivot[[f"random_direction_seed_{i}" for i in range(10)]]
        ax.fill_between(x,random.min(axis=1).to_numpy(),random.max(axis=1).to_numpy(),
                        color=color("#ff7f0e"),alpha=.18,label="随机方向（10种子范围）")
        line(ax,x,random.mean(axis=1),"random_direction_10seed_mean")
        for m in ("both_1p0","reverse_direction","symmetric_widen","both_side_pause"):
            line(ax,x,pivot[m],m)
        ax.axhline(0,color="#6B7280",lw=.9)
        ax.set_ylabel(ylabel)
    axes[-1].set(xticks=x,xticklabels=[v[5:] for v in dates],xlabel="日期（UTC）")
    save(fig,out,"5_4",formats,3)

    fig,axes=plt.subplots(2,2,figsize=(12.2,7.5),layout="constrained")
    metrics=("mean_gross_pnl_usdt","mean_gross_pnl_bps","mean_tm_500ms_bps","mean_tm_500ms_worst10_bps")
    labels=("日均毛损益（USDT）","单位成交额毛损益（bps）","500 ms 平均总 Markout（bps）","500 ms 最差10%均值（bps）")
    for ax,col,title in zip(axes.flat,metrics,labels):
        vals=seeds[col].to_numpy()
        ax.axvspan(vals.min(),vals.max(),color=color("#ff7f0e"),alpha=.13)
        ax.scatter(vals,seeds.seed,color=color("#ff7f0e"),s=24,label="随机方向（各种子）",zorder=4)
        ax.axvline(vals.mean(),color=color("#ff7f0e"),ls="--",lw=1.4,label="随机方向（10种子均值）")
        for m in ("glft","both_1p0","reverse_direction","symmetric_widen","both_side_pause"):
            c,ls,_=S[m]
            ax.axvline(summary.loc[m,col],color=color(c),ls=ls,lw=1.8,label=NAMES[m])
        ax.set(yticks=range(10),ylabel="随机种子",xlabel=title)
    save(fig,out,"5_5",formats,3)

def plot_supplement(out, formats):
    root=DATA/"btc_short_horizon_and_random_pause"
    mark=pd.read_csv(root/"exp_a_8horizon_markout_summary.csv")
    tox=pd.read_csv(root/"exp_a_toxicity_8horizon_summary.csv")
    rt=pd.read_csv(root/"exp_b_fixed_baseline_risk_timing_summary.csv")
    seeds=pd.read_csv(root/"exp_b_random_time_pause_10seed_summary.csv").sort_values("seed")
    daily=pd.read_csv(root/"exp_b_daily_all.csv")
    x=np.arange(len(H))
    loc=tox[tox.clock=="local"].sort_values("horizon_ms")
    exc=tox[tox.clock=="exchange"].sort_values("horizon_ms")
    fig,axes=plt.subplots(1,2,figsize=(11.7,4.8),layout="constrained")
    axes[0].plot(x,100*loc.norm_precision,"o-",color=color("#1f77b4"),label="普通毒性预警精确率（本地）")
    axes[0].plot(x,100*loc.norm_base_rate,"o--",color="#6B7280",label="普通毒性基准发生率（本地）")
    axes[0].plot(x,100*exc.norm_precision,"s:",color=color("#0ea5e9"),label="普通毒性预警精确率（交易所）")
    axes[1].plot(x,100*loc.sev_precision,"o-",color=color("#d62728"),label="严重毒性预警精确率（本地）")
    axes[1].plot(x,100*loc.sev_recall,"^-",color=color("#2ca02c"),label="严重毒性捕获率（本地）")
    axes[1].plot(x,100*loc.sev_base_rate,"--",color="#6B7280",label="严重毒性基准发生率（本地）")
    for ax,title in zip(axes,("普通毒性成交","严重毒性成交")):
        horizons(ax,"比例（%）")
        ax.set_title(title)
    save(fig,out,"5_3",formats,2)

    fig,axes=plt.subplots(1,3,figsize=(15.6,5.1),layout="constrained")
    local=mark[mark.clock=="local"]
    order=(*MODELS,"symmetric_widen","both_side_pause","random_direction_10seed_mean","reverse_direction")
    for m in order:
        sub=local[local.model_group==m].sort_values("horizon_ms")
        assert tuple(sub.horizon_ms)==H
        line(axes[0],x,sub.mean_bps,m)
        line(axes[1],x,sub.updated_mean_bps,m)
    med=pd.read_csv(DATA/"btc_direction_controls_5_4/frozen_public_signal_summary_7day.csv").ep_duration_p50_ms.mean()
    for ax in axes:
        ax.axvspan(2,3,color="#F6DDA4",alpha=.32,label=f"信号持续时间中位数的日均值（{med:.1f} ms）")
    for ax,title in zip(axes[:2],("全部有效成交（本地时间）","未来报价已更新子集（本地时间）")):
        horizons(ax,"总 Markout（bps）")
        ax.set_title(title)
        ax.axhline(0,color="#6B7280",lw=.8)
    for m in ("glft","both_1p0"):
        sub=local[local.model_group==m].sort_values("horizon_ms")
        line(axes[2],x,100*sub.updated_rate,m)
    horizons(axes[2],"报价更新率（%）")
    axes[2].set(title="未来报价更新比例",ylim=(0,105))
    save(fig,out,"5_6",formats,3)

    fig,axes=plt.subplots(2,2,figsize=(12.2,7.5),layout="constrained")
    for ax,col,title in zip(axes.flat,("gross_pnl_usdt","gross_pnl_bps","tm_500ms_bps","tm_500ms_worst10_bps"),
                           ("日均毛损益（USDT）","单位成交额毛损益（bps）","500 ms 平均总 Markout（bps）","500 ms 最差10%均值（bps）")):
        vals=seeds["mean_"+col].to_numpy()
        ax.axvspan(vals.min(),vals.max(),color=color("#ff7f0e"),alpha=.13)
        ax.scatter(vals,seeds.seed,color=color("#ff7f0e"),s=24,label="随机时点双边暂停（各种子）",zorder=4)
        ax.axvline(vals.mean(),color=color("#ff7f0e"),ls="--",lw=1.4,label="随机时点双边暂停（10种子均值）")
        for m in ("glft","both_side_pause"):
            c,ls,_=S[m]
            ax.axvline(daily.loc[daily.model==m,col].mean(),color=color(c),ls=ls,lw=1.8,label=NAMES[m])
        ax.set(yticks=range(10),ylabel="随机种子",xlabel=title)
    save(fig,out,"5_7",formats,2)

    fig,axes=plt.subplots(1,2,figsize=(12,4.8),layout="constrained")
    real=rt[rt.window_group=="real_pause"].sort_values("horizon_ms")
    rand=rt[rt.window_group=="random_pause_10seed_mean"].sort_values("horizon_ms")
    for m,sub in (("both_side_pause",real),("random_time_pause",rand)):
        line(axes[0],x,100*sub.sev_recall,m,NAMES[m]+"：严重毒性捕获率")
        line(axes[0],x,100*sub.covered_fill_fraction,m,NAMES[m]+"：全部成交覆盖率",ls=":",marker="^")
        line(axes[1],x,sub.covered_mean_tm_bps,m,NAMES[m]+"：窗口内")
    line(axes[1],x,real.uncovered_mean_tm_bps,"glft","真实信号窗口外",ls=":")
    horizons(axes[0],"基准成交占比（%）")
    horizons(axes[1],"总 Markout（bps）")
    axes[0].set_title("风险覆盖与毒性捕获")
    axes[1].set_title("窗口内外成交质量")
    save(fig,out,"5_8",formats,2)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir",type=Path,default=Path("paper_figures_rendered"))
    parser.add_argument("--formats",nargs="+",choices=FORMATS,default=FORMATS)
    args=parser.parse_args()
    args.output_dir.mkdir(parents=True,exist_ok=True)
    require_chinese_font()
    warnings.filterwarnings("error",message=r"Glyph .* missing from font")
    warnings.filterwarnings("error",message=r"constrained_layout not applied.*")
    with plt.rc_context(RC):
        plot_core(args.output_dir,args.formats)
        plot_direction(args.output_dir,args.formats)
        plot_supplement(args.output_dir,args.formats)
    for name in FILES.values():
        for ext in args.formats:
            path=args.output_dir/(name+"."+ext)
            assert path.is_file() and path.stat().st_size>0
    print(f"Validated {len(FILES)} figures in {', '.join(args.formats)}")

if __name__=="__main__":
    main()
