# 第6.1节独立历史留出检验（2026-11-30）策略冻结与原始数据质量审计报告

> **阶段边界与红线声明**：本轮仅完成**策略与配置正式冻结**、**2026-11-30 独立历史留出日原始数据全量只读审计（Binance & Bybit）**、**11-29 → 11-30 跨日盘口衔接核查**、**样本准入评估与异常处理方案**，以及**11-30 之后远端文件清单盘点**。本轮**未转换任何正式缓存（`cache_conversion_executed = false`）**、**未运行任何策略回测（`backtest_executed = false`）**、**未进行 11-30 之后任何信号或行情分析**、**未修改既有质检规则、样本准入逻辑、数据转换器（`converter_sha256` 未变）、核心策略代码或受保护说明/论文文档**。

---

## 1. 策略与实验配置正式冻结记录（留出解封前完成）

- **冻结提交（严格早于 2026-11-30 数据接触）**：`6b91fdbd050fe7a7a6909326d44fd033f6c62646`（分支 `exp/bybit-v2-backtest-acceptance`），冻结清单归档于 [`FROZEN_CONFIG_STAGE5C_LOCK.json`](FROZEN_CONFIG_STAGE5C_LOCK.json)。
- **冻结基线版本**：
  - 实验分支基线：`exp/bybit-v2-backtest-acceptance @ 913aa3f8e76f1b70d722fcc331164fe255a966d7`
  - 论文分支参考：`origin/paper/research-v1 @ 28f5e6b80f1583ac76fc3a0dd09862b5bfc61427`
  - 采集器冻结版本：`78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`
  - 红线转换器摘要：`converter_sha256 = c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`
  - 15 份核心策略、规则、GLFT 校准、信号、评价、质检与转换脚本的逐文件 SHA-256 均已锁定在 `FROZEN_CONFIG_STAGE5C_LOCK.json`。
- **冻结策略选择**：主验证策略锁定为 **`risk_side_pause`**（对照无信号基准 **`glft`**）。
  - **选择依据（严格基于 2026-11-23..29 BTC 主实验与既定库存约束）**：在零手续费 7 日等权主口径下，`risk_side_pause` 录得 `-105.20 USDT`（较 `glft` `-126.76 USDT` 改善 `+21.56 USDT/日`、`+0.0243 bps`、500ms TM `+0.0240 bps`，7/7 日一致改善，精确符号检验与 Wilcoxon `p = 0.015625`），在四核心模型中同时实现最优零费毛损益、最优两套费用情景（`+2 bps` / `-0.5 bps`）、最优 500ms/1000ms 左尾 ES10（`-3.6709` / `-4.6379 bps`）、最低标准化库存 RMS（`0.739 × 单笔` vs `glft` `0.801`）与最低单秒峰值挂撤量（`243 ops/s` vs `glft` `299 ops/s`），且在实验 B 随机时点暂停对照中达到 `6.00×` 减亏倍数。
- **冻结参数口径**：单笔目标名义 `80 USDT`、库存上限 `20 × order_qty`、经济风险厌恶 `50 / USDT`（`gamma_code = 50 × contract_value × pretrade_mid_usdt`）、`physical_1tick_poisson`、滚动窗口 `600s`、更新间隔 `5s`、信号阈值 `1.645σ`、`β = 1.0`、信号失效 `250 ms`、Binance 额外延迟 `0 ms`、订单入站/回报延迟各 `1 ms`、最小改撤间隔 `0 ms`、原生改单关闭、成交后盘口同步开启、`unified` 合法报价限制、`PowerProbQueueModel2(exp=2.0)`、`NoPartialFillExchange`、零手续费主口径（附 `+2.0 / -0.5 bps`）与 **Scheme B (`audited_scheme_b_v2`)** 统一评价口径。

---

## 2. 2026-11-30 原始行情独立全量 EOF 审计（Run `47643083177`）

- **运行来源**：GHA Run [`47643083177`](https://github.com/Huhabubu/mm/actions/runs/47643083177)（Commit `dfbb582f`，只读 Google Drive `[qa]`，仅通过显式参数 `--allow-holdout-audit-20261130` 放行 `2026-11-30`，`2026-12-01` 及之后日期仍硬拦截）。
- **基础归档与序列完整性（100% 完整无损）**：

| 交易所 | 归档分区 | 压缩体积 (GiB) | 扫描总行数 | SHA-256 / 解压 / Manifest 失败 | `rx_seq` 逆序/重复/跨窗断裂 | 单调时钟回退 / 窗外时间戳 | 本地丢包 | 双连中断 (`dual_gap`) | Chrony 认证 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| `binance_futures` | **96 / 96** | 5.8237 | 150,864,547 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 | 0 | **0** | 1440/1440 通过 (`max err = 0.2165 ms`) |
| `bybit_linear` | **96 / 96** | 1.8596 | 29,954,401 | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 | 0 | **0** | 1440/1440 通过 (`max err = 0.2165 ms`) |

- **合约规格核验（6 币种经济规格零变化）**：
  - `binance_futures` 在 `2026-11-30T00:00:00.0395Z` 记录到 1 次例行 `utc_midnight` `exchangeInfo` 整表 JSON 哈希变化，但经逐币种比对 `2026-11-29` 与 `2026-11-30` 历史规格快照，目标 6 币种（BTC/ETH/SOL/XRP/DOGE/SUI）的 `price_tick`、`qty_step`、`min_qty`、`contract_multiplier` 均**完全一致**（`economic_spec_equal = True`）。
  - `bybit_linear` 当日 `spec_change_events = 0`，6 币种经济合约规格与 11-23..29 完全一致。

- **策略依赖频道逐币种质量（完整 36 频道明细见 [`holdout_20261130_channel_quality.csv`](holdout_20261130_channel_quality.csv)）**：

| 币种 | Binance `bookTicker` (信号) 有效率 / 异常 | Binance `bookTicker` P50/P99 延迟 (ms) | Bybit 交易段有效率 | Bybit `orderbook.50` 链断 / 交叉 / 初始未锚(ms) | Bybit `orderbook.1` P50/P99 延迟 (ms) | 1s 波动率 Bybit (bps) |
|---|---|---:|---:|---|---:|---:|
| **BTC** | **99.999997%**（05:05Z 非计划切主 `2.816 ms`） | 1.42 / 4.99 | **99.999571%** | 0 / 0 / `419.4 ms`（预热内自然快照） | 6.25 / 12.00 | 0.928 |
| ETH | **99.999997%**（05:05Z `2.817 ms`） | 1.32 / 4.88 | **99.999916%** | 0 / 0 / `419.5 ms` | 6.81 / 12.57 | 1.039 |
| SOL | **99.999997%**（05:05Z `2.833 ms`） | 1.47 / 7.24 | **99.999348%** | 0 / 0 / `421.1 ms` | 7.05 / 16.50 | 1.046 |
| XRP | **99.999997%**（05:05Z `2.819 ms`） | 1.44 / 6.08 | **99.999384%** | 0 / 0 / `420.0 ms` | 7.20 / 16.52 | 0.951 |
| DOGE | **99.999993%**（05:05Z `5.674 ms`） | 1.34 / 7.14 | **99.999852%** | 0 / 0 / `421.2 ms` | 7.69 / 16.90 | 1.090 |
| SUI | **99.999995%**（05:05Z `4.299 ms`） | 1.35 / 7.41 | **99.996433%** | 0 / 0 / `422.0 ms` | 7.58 / 17.81 | 1.088 |

- **负延迟、非法价量、盘口交叉、内部成交、重复冲突**：Binance 与 Bybit 全部 36 个频道日上述异常计数均为 **`0`**。

- **异常区间详查与生产 QA 差异对账**：
  1. **`bybit_linear`（做市市场）**：全天 **0 次非计划切换、0 次双连中断、0 个生产 QA 损坏窗口**。仅存在例行 `00:00:00.411Z`（预热期内，L2 计划清空 `8.0–10.5 ms`）与 `12:00:00.411Z`（交易期内，L2 计划清空 `15.7–17.9 ms`、`publicTrade` 连续性未验证 `71.7–3060.1 ms`，BTC 为 `367.98 ms`）两次计划轮换。
  2. **`binance_futures`（信号市场）**：全天 **0 次双连中断**，存在 2 次 `binance_market` 例行计划轮换（`00:00Z`/`12:00Z`）及 1 次 `binance_public` 非计划切主（`2026-11-30T05:05:54.312593Z`，`ws_read_error: Connection reset without closing handshake`，由 `B` 切至 `A`）。
     - 对策略唯一依赖的 **`bookTicker`** 频道：仅造成 **`2.816 ms`（BTC）至 `5.674 ms`（DOGE）** 的 `continuity_unverified` 极短窗口，预热期覆盖率 `100.0000%`、交易期覆盖率 `99.999993%–99.999997%`。
     - 对策略**不使用**的 **`depth@100ms`** 频道（如实披露并完成与 `origin/tokyo-l2-qa-state` 对账）：因 `00:00Z` 仅轮换备连，`depth@100ms` 在 `00:00Z–05:05:54Z`（约 `5.10 h`）为 `initial_state_unverified`；`05:05:54Z` 切主后 ETH/SOL/XRP/SUI 在 `0.13–1.46 s` 内通过 REST 快照恢复，但 **BTC（`missing_anchor = 666,674`）与 DOGE（`missing_anchor = 600,731`）** 未能完成快照桥接直至当日结束（与 11-25 BTC、11-26 BTC/SOL 已知采集器行为同类）。生产 QA 日报 `2026-11-30_p15m.day.qa.json` 标记的 6 个 `failed_windows` 中，5 个（`12:45Z`/`14:45Z`/`16:00Z`/`17:15Z`/`19:15Z`）完全属于 `bitget_v3`，仅 `05:00Z` 属于此次 `binance_futures depth@100ms` 事件，不影响 `bookTicker` 信号频道。

---

## 3. 2026-11-29 → 2026-11-30 跨日盘口衔接专项核查

完整逐币种核查明细见 [`holdout_20261130_cross_day_handoff_summary.csv`](holdout_20261130_cross_day_handoff_summary.csv) 及 `raw_audits/cross_day_handoff_*_2026-11-29_to_2026-11-30.json`。

- **结论：`2026-11-30` 不需要沿用 `2026-11-25` 的跨日盘口种子机制。**
- **实测依据**：
  - **Bybit (`orderbook.50`)**：跨午夜 `2026-11-29T23:45Z → 2026-11-30T00:00Z` 满足 `boot_id_match = True`、`rx_seq_gap = 0`、`economic_spec_equal = True`、`same_conn_and_epoch = True`、`u_delta = 1`；更关键的是，在 **`00:00:00.411444 UTC`（+411.4 ms）** Bybit 执行了例行主备计划轮换（`SWITCH: planned_rotation`），全部 6 币种在 **`+419.437 ms`（BTC）至 `+421.991 ms`（SUI）** 均收到了**全新自然 L2 快照与 `DEPTH_RECOVERED`**，完全落在 600 秒预热窗最前端（与 `11-23, 24, 26, 27, 28, 29` 常规非种子日机制一致，不同于 `11-25` 长达 12 小时的无快照区间）。因此后续若授权转换 `2026-11-30` 缓存，直接沿用标准自然快照转换路径即可，无需额外导出或注入 `11-29` 跨日种子。
  - **Binance (`bookTicker` / `depth@100ms`)**：`boot_id_match = True`、`rx_seq_gap = 0`、`economic_spec_equal = True`、`same_conn_and_epoch = True`。策略信号所用的 `bookTicker` 为无状态逐帧全量顶档报价，跨午夜无缝衔接（未使用的 `depth@100ms` 亦满足 `pu == prev_u` 6/6 连续）。

---

## 4. 样本准入评估与异常处理方案

- **准入结论（沿用既有冻结 Bybit v2 规则，见 [`holdout_20261130_eligibility_assessment.csv`](holdout_20261130_eligibility_assessment.csv)）**：
  - **`2026-11-30` 全部 6 币种（主留出目标 BTC 及其余 5 币种）均评估为 `tier1_formal_eligible`**，质量与 `2026-11-23`、`2026-11-29` 处于同一最高洁净等级（零双连中断、零本地丢包、零盘口链断、无需跨日种子）。
- **既定异常处理与隔离方案（若获授权进入后续缓存转换与回测阶段）**：
  1. **沿用既有隔离引擎 `build_strategy_isolation_intervals`**：将 [`holdout_20261130_connection_gap_intervals.csv`](holdout_20261130_connection_gap_intervals.csv) 输入既有隔离构造器（不改规则），自动隔离：(a) Bybit `00:00:00.411Z`（预热内）与 `12:00:00.411Z` 计划轮换窗口（恢复缓冲 `500 ms`）；(b) Binance `bookTicker` `05:05:54.312Z` 非计划切主 `2.8–5.7 ms` 窗口（恢复缓冲 `1000 ms`）。
  2. **按 Scheme B 频道依赖规则评价**：`05:05:54Z` 仅属 Binance 信号侧极短切主（且由统一隔离覆盖），Bybit 目标盘口全交易段仅在 `12:00:00.411Z` 有 `~16 ms` 计划轮换，确保隔离内零成交、Clean Markout 覆盖率接近 100%。
  3. **不重跑、不触碰旧日缓存**：维持红线 `converter_sha256` 严格不变。

---

## 5. 2026-11-30 之后已采集自然日及文件覆盖盘点（仅文件清单，零下载/零信号分析）

完整清单见 [`post_20261130_file_inventory.csv`](post_20261130_file_inventory.csv) 及 `raw_audits/post_holdout_inventory_after_2026-11-30.json`（`raw_files_downloaded = 0`、`signal_analysis_executed = false`）。

- **远端 `qa:raw/` 观测到的全部日期范围**：`2026-11-21` 至 **`2026-12-01`**（11 个日期）。
- **`2026-11-30` 之后观测到的日期**：**仅 `2026-12-01`（不完整自然日）**；`2026-12-02` 及之后无任何原始归档文件。
- **`2026-12-01` 各交易所覆盖明细**（采集于 `2026-12-01T11:15Z` 前停止，`run_id = trial15_20261122T0745Z`）：

| 日期 (UTC) | 交易所 | `.tsv.zst` / `.manifest.json` 配对数 | 索引已验证分区数 | 缺失 15m 窗口数 | 缺失时段 | 压缩体积 (GiB) | 完整 96 窗自然日 | Chrony / Spec 元数据 |
|---|---|---:|---:|---:|---|---:|---|---|
| `2026-12-01` | `binance_futures` | 45 / 45 | 45 | 51 | `11:15Z–23:45Z` | 2.510 | **否** | 有 / 16 份 |
| `2026-12-01` | `bybit_linear` | 45 / 45 | 45 | 51 | `11:15Z–23:45Z` | 0.817 | **否** | 有 / 16 份 |
| `2026-12-01` | `bitget_v3` | 45 / 45 | 45 | 51 | `11:15Z–23:45Z` | 0.847 | **否** | 有 / 16 份 |
| `2026-12-01` | `gate_futures` | 45 / 45 | 45 | 51 | `11:15Z–23:45Z` | 0.585 | **否** | 有 / 16 份 |

- **盘点结论**：`2026-11-30` 之后**共有 `0` 个完整（96/96 分区）自然日**；`2026-12-01` 仅覆盖 `00:00Z–11:15Z` 共 45 个 15 分钟分区（约 11.25 小时）。因此，**`2026-11-30` 是当前采集归档中唯一完整的独立历史留出自然日**。

---

## 6. 归档清单与暂停状态

- 归档目录 `reports/holdout_20261130_audit/`：
  - `FROZEN_CONFIG_STAGE5C_LOCK.json`（留出解封前正式冻结清单，Commit `6b91fdbd`）
  - `HOLDOUT_20261130_AUDIT_AND_FREEZE_REPORT.md`（本报告）
  - `holdout_20261130_channel_quality.csv`、`holdout_20261130_connection_gap_intervals.csv`、`holdout_20261130_cross_day_handoff_summary.csv`、`holdout_20261130_eligibility_assessment.csv`、`post_20261130_file_inventory.csv`
  - `raw_audits/`（6 份脱敏原始审计、跨日衔接与盘点 JSON）
- **当前状态**：**已完成数据准备阶段并暂停**，未进行 `2026-11-30` 正式缓存转换或策略回测，等待用户验收与授权下一步行动。
