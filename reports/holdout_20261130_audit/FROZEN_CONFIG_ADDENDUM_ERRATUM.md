# 策略冻结记录补充更正说明（Erratum / Addendum）

> **原则声明**：本说明作为既有冻结清单 [`FROZEN_CONFIG_STAGE5C_LOCK.json`](FROZEN_CONFIG_STAGE5C_LOCK.json)（提交 `6b91fdbd`，留出解封前完成）的独立补充更正件；**原始冻结文件原样保留、不做改写，不重新选择策略，不调整任何冻结参数**。

## 1. 关于 BTC 实验 B `6.00×` 减亏倍数的归属更正

- 在 `FROZEN_CONFIG_STAGE5C_LOCK.json` 的 `selection_basis_evidence` 中，`vs_random_time_pause_ratio: 6.00` 一项系误记于 `risk_side_pause` 条目下。
- **更正说明**：BTC 主实验补充（实验 B，[`reports/bybit_empirical_v2/btc_short_horizon_and_random_pause/`](../bybit_empirical_v2/btc_short_horizon_and_random_pause/)）中的 **`6.00×`** 减亏倍数，严格对应**真实信号双边暂停（`both_side_pause`，相对 `glft` 日均减亏 `+21.70 USDT`）**与**10 种子分小时循环平移随机双边暂停（`random_time_pause`，相对 `glft` 日均减亏 `+3.62 ± 0.13 USDT`）**之间的对照结果（逐日 `4.64×–7.60×`），而非 `risk_side_pause` 与随机时点暂停的直接对照。
- 本轮未对 `risk_side_pause` 额外运行单侧随机时点暂停对照，亦不因此改变既定策略冻结选择。

## 2. 关于 `risk_side_pause` 满足 1.25 倍库存约束的明确核验

依据 `2026-11-23` 至 `2026-11-29` BTC 七日等权主实验正式结果（[`reports/bybit_empirical_v2/cross_asset_6_3/cross_asset_6sym_summary.csv`](../bybit_empirical_v2/cross_asset_6_3/cross_asset_6sym_summary.csv) 与 [`reports/bybit_empirical_v2/btc_7day/btc_7day_summary.csv`](../bybit_empirical_v2/btc_7day/btc_7day_summary.csv)）：

| 策略 | 日均库存 RMS（合约数） | 标准化库存 RMS（×单笔委托量） | 相对 `both_1p0` 的库存 RMS 比值 | 既定库存约束（≤ 1.25×） |
|---|---:|---:|---:|---|
| `glft`（无信号基准） | `0.00080102` | `0.801` | `1.0668` | 参考基准 |
| `both_1p0`（双边平移） | `0.00075089` | `0.751` | `1.0000` | 约束基准 |
| `defensive_1p0`（单侧防御） | `0.00074195` | `0.742` | `0.9881` | 满足 |
| **`risk_side_pause`（风险侧暂停，冻结主策略）** | **`0.00073891`** | **`0.739`** | **`0.9841`（≈ `0.984`）** | **严格满足（`< 1.00 < 1.25`）** |

- `risk_side_pause` 相对于双边平移 `both_1p0` 的 BTC 七日库存 RMS 比值为 **`0.984055`（约 `0.984`）**，严格低于 `1.25` 倍库存约束上限（且同时低于 `both_1p0`、`defensive_1p0` 与基准 `glft`）。

## 3. 关于冻结记录中风险厌恶系数换算公式（`gamma_code_formula`）的更正

- 在原始冻结清单 `FROZEN_CONFIG_STAGE5C_LOCK.json` 的 `frozen_parameters.gamma_code_formula` 中，文字误记为 `"50.0 * contract_value * pretrade_mid_usdt"`。
- **更正说明**：实际冻结代码 [`scripts/tokyo_l2_exchange_adapters.py`](../../scripts/tokyo_l2_exchange_adapters.py) 第 633 行（函数 `compute_strategy_scenario`）及论文正文口径均为：
  $$\gamma_{\text{code}} = \text{risk\_aversion\_per\_usdt} \times \text{contract\_value} \times \text{legal\_tick}$$
- 对于 Bybit `BTCUSDT` 永续合约（`risk_aversion_per_usdt = 50.0 / USDT`、`contract_value = 1.0`、`legal_tick = 0.1 USDT`），实际代码参数恒为 **`gamma_code = 5.0`**，在第五章七日主实验、第 6.3 节六币种检验、第 6.1 节 `2026-11-30` 独立历史留出检验及第 6.4 节延迟敏感性检验中**前后完全一致，从未变更**。

## 4. 冻结维持确认

- 最终冻结验证策略维持 **`risk_side_pause`**（对照基准 `glft`），全部实验参数、Scheme B 评价口径及 15 份核心脚本 SHA-256 与 Commit `6b91fdbd` 保持完全一致；原始 `FROZEN_CONFIG_STAGE5C_LOCK.json` 保持原样未改动。
