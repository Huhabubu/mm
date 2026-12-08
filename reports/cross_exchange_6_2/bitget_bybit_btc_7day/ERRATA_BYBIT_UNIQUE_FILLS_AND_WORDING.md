# 第 6.2 节归档勘误记录：Bybit 独有成交分类映射修复与两处表述收紧

- **勘误基线**：`7130ec78b60acf2c7eb8766e15ab19e2fbabb763`（分支 `exp/bybit-v2-backtest-acceptance`）
- **改动性质**：仅修复汇总脚本 `scripts/aggregate_cross_exchange_6_2_7day.py` 的分类键名映射、补加显式完整性与数量闭合校验、并收紧两处报告表述；**未重新运行任何策略回测，未改动任何原始行情或缓存**。

## 一、已定位并修复的问题

1. **Bybit 独有成交分类名不匹配（原第 931 行）**：
   - 原代码使用 `byb_su_all.get((d, h, "model_only"), {})` 读取 `reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_shared_unique_daily.csv`，但该文件实际桶名为 `signal_model_only`，导致 7 天 Bybit `risk_side_pause` 独有成交笔数与平均 Markout 均被 `.get(..., 0)` 静默填零。
   - **修复措施**：改为严格读取 `signal_model_only`，移除所有 `.get(..., 0)` 静默回退；对 Bybit（`shared_baseline_side` / `baseline_only` / `signal_model_only`）与 Bitget（`shared_baseline` / `baseline_only` / `model_only`）均新增缺失即报错的完整性检查，并在全部 7 天 × 2 期限 × 2 交易所（28 组）上强制断言数量闭合：
     - `shared_fills + glft_only_fills == glft_total_fills`
     - `shared_fills + rsp_only_fills == rsp_total_fills`
2. **两处报告表述收紧**：
   - 第六节配对统计检验：删除“最高可观测显著性”表述，直接如实报告全部 6 项比较的原始 $p = 0.015625$、Bonferroni-6 校正后 $p = 0.093750$ 及 $N=7$ 离散下限说明。
   - 第七节 50 档有限深度边界诊断：在非反事实口径声明中明确补充“直接日终盯市归因仅属于实际路径下的直接账务分解，**不能证明**有限深度边界排队误差不会通过后续库存变化与报价偏移路径间接影响策略损益”。

## 二、修复前后数值对照

### 2.1 七日等权汇总对比（`mechanism_toxicity_and_shared_unique_summary.csv`）

| 交易所 | 期限 | 修订前 `mean_rsp_only_tm_bps` | 修订后 `mean_rsp_only_tm_bps` | 独立复算基准值 |
|---|---:|---:|---:|---:|
| `bybit_linear` | `500 ms` | `0.0`（错误填零） | **`-0.681474`** | `-0.6814742111` |
| `bybit_linear` | `1000 ms` | `0.0`（错误填零） | **`-0.710423`** | `-0.7104229677` |
| `bitget_v3` | `500 ms` | `-0.609688` | `-0.609688`（不变） | — |
| `bitget_v3` | `1000 ms` | `-0.625763` | `-0.625763`（不变） | — |

### 2.2 Bybit 逐日数量闭合与独有成交明细（`mechanism_toxicity_and_shared_unique_daily.csv`）

| 日期 (UTC) | GLFT 总成交 | 共享成交 | GLFT 独有 | RSP 独有（原误填 `0`） | 闭合核验 (`sh+bo=glft`, `sh+mo=rsp`) | RSP 独有 500ms Markout (bps) | RSP 独有 1000ms Markout (bps) |
|---|---:|---:|---:|---:|:---:|---:|---:|
| `2026-11-23` | `41,350` | `33,344` | `8,006` | `2,631` | `True` (`41,350` / `35,975`) | `-0.585383` | `-0.575082` |
| `2026-11-24` | `39,399` | `32,343` | `7,056` | `2,398` | `True` (`39,399` / `34,741`) | `-0.679506` | `-0.761416` |
| `2026-11-25` | `50,787` | `39,472` | `11,315` | `3,521` | `True` (`50,787` / `42,993`) | `-0.589383` | `-0.609723` |
| `2026-11-26` | `18,918` | `15,314` | `3,604` | `1,390` | `True` (`18,918` / `16,704`) | `-0.638238` | `-0.593139` |
| `2026-11-27` | `26,581` | `20,512` | `6,069` | `2,087` | `True` (`26,581` / `22,599`) | `-0.725571` | `-0.789413` |
| `2026-11-28` | `9,681` | `7,162` | `2,519` | `897` | `True` (`9,681` / `8,059`) | `-0.729915` | `-0.768813` |
| `2026-11-29` | `16,005` | `11,899` | `4,106` | `1,400` | `True` (`16,005` / `13,299`) | `-0.822323` | `-0.875375` |

## 三、未受影响范围核验

- 经 `git diff --stat` 核实，除 `mechanism_toxicity_and_shared_unique_daily.csv`、`mechanism_toxicity_and_shared_unique_summary.csv`、`CROSS_EXCHANGE_6_2_BITGET_BYBIT_BTC_7DAY_REPORT.md` 与汇总脚本 `scripts/aggregate_cross_exchange_6_2_7day.py` 外，**全部核心毛损益表、8 期限双时钟 Markout 表、库存风险、配对统计检验、50 档边界诊断、A/B 隔离与因果表、准入清单及原始回放归档均逐字节未变**。
- **图件未重绘说明**：经核查，`figures/fig1_core_economic_comparison.png`（引自核心经济汇总）、`figures/fig2_daily_paired_improvements.png`（引自核心 28 日表）及 `figures/fig3_markout_8h_and_boundary_diag.png`（引自 8 期限 Markout 与 50 档边界过滤表）均**未引用** Bybit 独有成交字段，故使用 `--skip-figures` 保留三幅原图逐字节不变，避免无谓二进制改动。
