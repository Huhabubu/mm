# 论文图件重绘

源数据冻结于实验提交 `1fa537fc0da139df7e669ea9b6159d3e7ea5e316`，原始核心回放 Run 47111165444 / artifact 15740407710。四个报告目录的 CSV/JSON/MD 为字节级复制，共 62 个文件、2823243 字节（含 ETH 后续拓展统计）。不含原始行情、逐笔受限交易记录或凭据。

| 论文图号 | 输入（相对于 docs/paper_figure_data） |
|---|---|
| 图3-1（备选） | figure_3_1.npz：逐日标准化异常价差加权直方图 |
| 图3-2、4-1 | docs/paper_figures 下原 SVG，直接编辑矢量源文件 |
| 图5-1 | figure_5_1.npz / core_plot_provenance.json：七天四模型原采样损益、库存时间序列 |
| 图5-2 | figure_5_2.npz：逐日、模型及期限的精确 Markout 数值频数表，无逐笔关联；可重构分布、直方图、箱线图、分位数或ECDF |
| 图5-3 | btc_short_horizon_and_random_pause/exp_a_toxicity_8horizon_summary.csv |
| 图5-4 | btc_direction_controls_5_4/direction_controls_daily_all.csv |
| 图5-5 | btc_direction_controls_5_4/random_seeds_10_summary.csv + table_5_4_paper_summary.csv |
| 图5-6 | btc_short_horizon_and_random_pause/exp_a_8horizon_markout_summary.csv + btc_direction_controls_5_4/frozen_public_signal_summary_7day.csv |
| 图5-7 | btc_short_horizon_and_random_pause/exp_b_random_time_pause_10seed_summary.csv + exp_b_daily_all.csv |
| 图5-8 | btc_short_horizon_and_random_pause/exp_b_fixed_baseline_risk_timing_summary.csv |

重绘（在仓库根目录运行）：

```sh
python -m pip install numpy pandas matplotlib
python docs/paper_figure_scripts/plot_all.py --output-dir paper_figures_rendered
```

默认 PNG/SVG/PDF 三种格式，输出到独立目录，不覆盖论文原图。字体、配色映射、DPI、输出格式在 style.py；面板、图例文字、图尺寸在 plot_all.py 调整。图5-1保留全部原采样点；图5-2为原核心回放有效成交分布，不与后续异常窗口修正统计混用；图5-3至5-8直接使用已归档汇总表。图5-6原图为本地时间三面板（交易所时间数据亦已归档，可扩展重绘）。重绘保留原数值及面板含义，不要求像素级一致。附加图3-1仅作为备选，不改论文正文。

prepare_core_data.py 可从冻结 ZIP 离线重建 NPZ 并校验原 ZIP SHA256；首次归档需执行一次，完成后日常重绘无需原 ZIP、行情或回测环境。

## 第6章图表源数据（2026-12-09）

第6章七组正式实验数据已集中复制至 `docs/paper_figure_data/`，详见 [第6章图表源数据索引](../paper_figure_data/CHAPTER6_INDEX.md)（17个表格面板、13幅图片）。原实验绘图参考脚本放在 `chapter6_reference/`，原入口可能依赖完整实验目录；现有 `plot_all.py` 仍只负责第3—5章。本次不新增独立第6章绘图入口，也不覆盖论文图件。
