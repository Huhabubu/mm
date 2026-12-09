# 第6章图表源数据索引

适用正文：`../跨交易所领先滞后信号与高频做市逆向选择缓解研究_1209.md`（归档前正文 blob `3da4748fd6cc67f6f77fae43682f100430191995`）。沿用第3—5章的 `paper_figure_data` 结构。本目录新增七组正式汇总归档，共104个 CSV/JSON/MD 文件，覆盖第6章17个表格面板和13幅图片。第7章无新增图表。使用源 Git blob 原样复制，不重新计算、不四舍五入、不重跑实验；不含原始行情、逐笔大体积回放、备用图片及未经采用的单币种子目录。

## 来源版本

| 本地子目录 | 源实验提交及目录 | 文件数 |
|---|---|---:|
| [holdout_20261130_btc/](holdout_20261130_btc/) | [731a8a5b](https://github.com/Huhabubu/mm/tree/731a8a5b7617baa91f485ac95244678241156b0f/reports/bybit_empirical_v2/holdout_20261130_btc/) | 11 |
| [cross_exchange_6_2/](cross_exchange_6_2/) | [3647b3ee](https://github.com/Huhabubu/mm/tree/3647b3eef7f7e2b074cd2b9b6eef5854c20c66f5/reports/cross_exchange_6_2/bitget_bybit_btc_7day/) | 23 |
| [cross_asset_6_3/](cross_asset_6_3/) | [913aa3f8](https://github.com/Huhabubu/mm/tree/913aa3f8e76f1b70d722fcc331164fe255a966d7/reports/bybit_empirical_v2/cross_asset_6_3/) | 20 |
| [latency_sensitivity_6_4/](latency_sensitivity_6_4/) | [731a8a5b](https://github.com/Huhabubu/mm/tree/731a8a5b7617baa91f485ac95244678241156b0f/reports/bybit_empirical_v2/latency_sensitivity_6_4/) | 9 |
| [queue_sensitivity_6_4/](queue_sensitivity_6_4/) | [731a8a5b](https://github.com/Huhabubu/mm/tree/731a8a5b7617baa91f485ac95244678241156b0f/reports/bybit_empirical_v2/queue_sensitivity_6_4/) | 8 |
| [fee_sensitivity_6_5/](fee_sensitivity_6_5/) | [3647b3ee](https://github.com/Huhabubu/mm/tree/3647b3eef7f7e2b074cd2b9b6eef5854c20c66f5/reports/fee_sensitivity_6_5/) | 14 |
| [parameter_robustness_6_6/](parameter_robustness_6_6/) | [ac76d265](https://github.com/Huhabubu/mm/tree/ac76d26579e65a3cd677f07d1f4a67e4081eba02/reports/parameter_robustness_6_6/) | 19 |

留出目录额外包含 [冻结配置](https://github.com/Huhabubu/mm/blob/731a8a5b7617baa91f485ac95244678241156b0f/reports/holdout_20261130_audit/FROZEN_CONFIG_STAGE5C_LOCK.json) 与 [勘误](https://github.com/Huhabubu/mm/blob/731a8a5b7617baa91f485ac95244678241156b0f/reports/holdout_20261130_audit/FROZEN_CONFIG_ADDENDUM_ERRATUM.md)。跨币种以正式修订归档为准，尤其 ETH 使用审计后数据而非旧 `eth_7day/`。保留原报告相对路径及配置内容，原报告中指向未复制的图片、原始实验目录等链接可能需在原实验提交打开。

## 图表与输入文件对应关系

各行列出主要输入及必要的逐日/补充核验表；所有文件相对于本目录。表格显示值由正文按指标定义、配对比较、单位换算及舍入整理，源 CSV 不等于最终排版表。图6-2的绘图函数还接收八期限逐日数据，已一并保留于对应目录。

| 图表 | 内容 | 主要数据文件 |
|---|---|---|
| 表 6-1 | 主实证与留出日 | [btc_7day_summary.csv](btc_7day/btc_7day_summary.csv)；[btc_core_model_days_28.csv](btc_7day/btc_core_model_days_28.csv)；[cross_asset_6sym_summary.csv](cross_asset_6_3/cross_asset_6sym_summary.csv)；[holdout_btc_core_models_2.csv](holdout_20261130_btc/holdout_btc_core_models_2.csv)；[holdout_btc_8horizon_markout.csv](holdout_20261130_btc/holdout_btc_8horizon_markout.csv)；[holdout_btc_toxicity.csv](holdout_20261130_btc/holdout_btc_toxicity.csv)；[holdout_btc_market_and_signal.csv](holdout_20261130_btc/holdout_btc_market_and_signal.csv) |
| 表 6-2（A） | 合约规格与市场微结构 | [daily_contract_specs_and_sizing_14.csv](cross_exchange_6_2/daily_contract_specs_and_sizing_14.csv)；[market_microstructure_7day_summary.csv](cross_exchange_6_2/market_microstructure_7day_summary.csv) |
| 表 6-2（B） | 经济表现与风险 | [summary_7day_economic_comparison.csv](cross_exchange_6_2/summary_7day_economic_comparison.csv)；[core_model_market_days_28.csv](cross_exchange_6_2/core_model_market_days_28.csv) |
| 表 6-2（C） | 信号及机制 | [mechanism_toxicity_and_shared_unique_summary.csv](cross_exchange_6_2/mechanism_toxicity_and_shared_unique_summary.csv)；[market_microstructure_7day_summary.csv](cross_exchange_6_2/market_microstructure_7day_summary.csv)；[remaining_threatened_fills_timing_7day.csv](cross_exchange_6_2/remaining_threatened_fills_timing_7day.csv) |
| 表 6-3（A） | 跨币种市场及信号 | [cross_asset_market_and_signal_6sym.csv](cross_asset_6_3/cross_asset_market_and_signal_6sym.csv)；[cross_asset_market_and_signal_daily_42.csv](cross_asset_6_3/cross_asset_market_and_signal_daily_42.csv) |
| 表 6-3（B） | 六币种毛损益与改善 | [cross_asset_6sym_summary.csv](cross_asset_6_3/cross_asset_6sym_summary.csv)；[cross_asset_core_model_days_168.csv](cross_asset_6_3/cross_asset_core_model_days_168.csv) |
| 表 6-3（C） | 单位成交额与总 Markout | [cross_asset_6sym_summary.csv](cross_asset_6_3/cross_asset_6sym_summary.csv)；[cross_asset_core_model_days_168.csv](cross_asset_6_3/cross_asset_core_model_days_168.csv) |
| 表 6-3（D） | 尾部风险、库存与操作负荷 | [cross_asset_6sym_summary.csv](cross_asset_6_3/cross_asset_6sym_summary.csv)；[cross_asset_mechanism_toxicity_6sym.csv](cross_asset_6_3/cross_asset_mechanism_toxicity_6sym.csv)；[cross_asset_core_model_days_168.csv](cross_asset_6_3/cross_asset_core_model_days_168.csv) |
| 表 6-4（A） | 额外信号延迟 | [latency_6_4_exp_a_signal_delay_7day.csv](latency_sensitivity_6_4/latency_6_4_exp_a_signal_delay_7day.csv)；[latency_6_4_daily_84.csv](latency_sensitivity_6_4/latency_6_4_daily_84.csv) |
| 表 6-4（B） | 订单执行延迟 | [latency_6_4_exp_b_order_latency_7day.csv](latency_sensitivity_6_4/latency_6_4_exp_b_order_latency_7day.csv)；[latency_6_4_daily_84.csv](latency_sensitivity_6_4/latency_6_4_daily_84.csv)；[iso_boundary_forensic_20261126_ord20.json](queue_sensitivity_6_4/iso_boundary_forensic_20261126_ord20.json) |
| 表 6-4（C） | 队列敏感性 | [queue_6_4_summary_7day.csv](queue_sensitivity_6_4/queue_6_4_summary_7day.csv)；[queue_6_4_daily_21.csv](queue_sensitivity_6_4/queue_6_4_daily_21.csv)；[queue_6_4_paired_tests_bonf9.csv](queue_sensitivity_6_4/queue_6_4_paired_tests_bonf9.csv) |
| 表 6-5（A） | 四模型费率敏感性 | [bybit_btc_4model_7day_summary.csv](fee_sensitivity_6_5/bybit_btc_4model_7day_summary.csv)；[breakeven_fee_rates_summary.csv](fee_sensitivity_6_5/breakeven_fee_rates_summary.csv)；[fee_sensitivity_daily_182x9.csv](fee_sensitivity_6_5/fee_sensitivity_daily_182x9.csv) |
| 表 6-5（B） | 交叉费率 | [strategy_crossover_fee_rates.csv](fee_sensitivity_6_5/strategy_crossover_fee_rates.csv)；[strategy_crossover_fee_rates_daily.csv](fee_sensitivity_6_5/strategy_crossover_fee_rates_daily.csv) |
| 表 6-5（C） | 跨市场返佣及净损益 | [cross_market_fee_sensitivity_summary.csv](fee_sensitivity_6_5/cross_market_fee_sensitivity_summary.csv)；[breakeven_fee_rates_summary.csv](fee_sensitivity_6_5/breakeven_fee_rates_summary.csv)；[strategy_crossover_fee_rates.csv](fee_sensitivity_6_5/strategy_crossover_fee_rates.csv) |
| 表 6-6（A） | 单因素参数表现 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv)；[sec66_paired_scenario_days_70.csv](parameter_robustness_6_6/sec66_paired_scenario_days_70.csv) |
| 表 6-6（B） | 阈值权衡 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv)；[sec66_signal_and_toxicity_mechanism_summary.csv](parameter_robustness_6_6/sec66_signal_and_toxicity_mechanism_summary.csv)；[sec66_paired_scenario_days_70.csv](parameter_robustness_6_6/sec66_paired_scenario_days_70.csv) |
| 表 6-6（C） | 报价与库存 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv)；[sec66_glft_calibration_and_spread_summary.csv](parameter_robustness_6_6/sec66_glft_calibration_and_spread_summary.csv) |
| 图 6-1（A） | 两所经济表现 | [summary_7day_economic_comparison.csv](cross_exchange_6_2/summary_7day_economic_comparison.csv) |
| 图 6-1（B） | 逐日配对改善 | [core_model_market_days_28.csv](cross_exchange_6_2/core_model_market_days_28.csv) |
| 图 6-1（C） | 双时钟 Markout 与深度边界 | [markout_8horizon_dual_clock_summary.csv](cross_exchange_6_2/markout_8horizon_dual_clock_summary.csv)；[depth_boundary_50lvl_filtering_7day.csv](cross_exchange_6_2/depth_boundary_50lvl_filtering_7day.csv) |
| 图 6-2（A） | 信号延迟响应 | [latency_6_4_daily_84.csv](latency_sensitivity_6_4/latency_6_4_daily_84.csv)；[latency_6_4_exp_a_signal_delay_7day.csv](latency_sensitivity_6_4/latency_6_4_exp_a_signal_delay_7day.csv)；[latency_6_4_signal_health_7day.csv](latency_sensitivity_6_4/latency_6_4_signal_health_7day.csv) |
| 图 6-2（B） | 订单延迟响应 | [latency_6_4_daily_84.csv](latency_sensitivity_6_4/latency_6_4_daily_84.csv)；[latency_6_4_exp_b_order_latency_7day.csv](latency_sensitivity_6_4/latency_6_4_exp_b_order_latency_7day.csv) |
| 图 6-2（C） | 队列经济表现 | [queue_6_4_daily_21.csv](queue_sensitivity_6_4/queue_6_4_daily_21.csv)；[queue_6_4_summary_7day.csv](queue_sensitivity_6_4/queue_6_4_summary_7day.csv) |
| 图 6-3（A） | 净损益与费用分解 | [gross_vs_fee_effect_decomposition_summary.csv](fee_sensitivity_6_5/gross_vs_fee_effect_decomposition_summary.csv)；[strategy_crossover_fee_rates.csv](fee_sensitivity_6_5/strategy_crossover_fee_rates.csv) |
| 图 6-3（B） | 费率响应曲线 | [bybit_btc_4model_7day_summary.csv](fee_sensitivity_6_5/bybit_btc_4model_7day_summary.csv)；[breakeven_fee_rates_summary.csv](fee_sensitivity_6_5/breakeven_fee_rates_summary.csv) |
| 图 6-3（C） | 跨市场盈亏平衡返佣 | [breakeven_fee_rates_summary.csv](fee_sensitivity_6_5/breakeven_fee_rates_summary.csv) |
| 图 6-4（A） | 毛损益与保留率 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv) |
| 图 6-4（B） | 单位成交额与 Markout | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv) |
| 图 6-4（C） | 信号阈值与毒单权衡 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv)；[sec66_signal_and_toxicity_mechanism_summary.csv](parameter_robustness_6_6/sec66_signal_and_toxicity_mechanism_summary.csv) |
| 图 6-4（D） | 风险厌恶、窗口与库存 | [sec66_scenario_7day_summary_10.csv](parameter_robustness_6_6/sec66_scenario_7day_summary_10.csv)；[sec66_glft_calibration_and_spread_summary.csv](parameter_robustness_6_6/sec66_glft_calibration_and_spread_summary.csv) |

## 绘图参考代码与注意事项

五份原始实验汇总脚本复制至 [`../paper_figure_scripts/chapter6_reference/`](../paper_figure_scripts/chapter6_reference/)，保留原逻辑供读取绘图函数、面板定义、单位及颜色映射。脚本原始入口可能依赖完整实验目录/批次 JSON，**不是新的独立重绘入口**；日常重绘应直接读取本目录对应 CSV 并调用或移植绘图部分。既有第3—5章 `plot_all.py` 不变。本轮只做源数据归档和索引，未重绘图片、未运行绘图或回测，正文图片链接仍指向原冻结提交。

- 6.6 窗口组以 P0-W 为匹配对照；累计减亏比例与日度相对减亏均值不可混用，库存差值的符号以原 CSV 字段及勘误说明为准。
- 6.5 的费用计算为固定成交路径上的静态会计分析；6.4 的延迟分为额外可见延迟及订单入站/回报延迟，注意原始基准与增量区别。
- 第5章原始 Markout 分布图5-2的 NPZ 与后续异常窗口清理后统计口径不同，详见现有绘图 README。
