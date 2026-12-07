# 第 6.2 节跨交易所检验——第一阶段：已有审计复用与回测准入专项诊断报告

> **范围与边界声明**：本报告固定覆盖 `binance_futures` BTCUSDT 信号指导 `gate_futures` BTC 与 `bitget_v3` BTC 做市的 **14 个候选目标市场日**（2026-11-23 至 2026-11-29 UTC）。本阶段**仅开展只读数据质量取证、零报单 GLFT 成交强度估计污染诊断及最小工程适配方案设计**；**未生成任何正式缓存、未执行任何策略回测或 PnL 计算、未修改论文正文、未触碰 2026-11-30 独立留出数据、未放开既有 `tokyo_l2_eligibility.py` 正式准入门禁**。
>
> **冻结核心核验**：`scripts/tokyo_l2_bt_stream_convert.py`、`scripts/tokyo_l2_bt_convert.py` 与 `scripts/tokyo_l2_exchange_adapters.py` 保持字节级零改动，联合 `converter_sha256` 严格锁定为 `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`；`core_glft_engine.py`、`glft_calibration.py`、`tokyo_l2_eligibility.py` 及全部受保护文档均未修改。

---

## 执行摘要

1. **三所 BTC 合约规格与 80 USDT 目标下单量换算（零额外扫描）**：在 7 个实验日 BTC 盘前中间价 `59,313.95–61,198.85 USDT` 区间内，三所最小价格跳动均为 `0.1 USDT`，但最小下单步长存在结构性差异——Bybit 为 `0.001 BTC`（单步约 `$60`），而 Gate（`lot=1, ctval=0.0001 BTC`）与 Bitget（`lot=0.0001 BTC, ctval=1.0`）均为 `0.0001 BTC`（单步约 `$6`）。按冻结的 80 USDT 目标下单量与 `risk_aversion_per_usdt=50.0` 换算，Bybit 全 7 日锁定为 **`0.001 BTC`（`$59.31–$61.20`，偏离目标 `-23.5%` 至 `-25.9%`，`gamma_code × qty = 0.0050`）**，而 Gate 与 Bitget 均为 **`0.0013 BTC`（`$77.11–$79.56`，偏离目标 `-0.55%` 至 `-3.61%`，`gamma_code × qty = 0.0065`）**——**Gate/Bitget 单笔名义规模及库存上限固定较 Bybit 高 `+30.00%`**。未来跨所实证必须以**成交额 bps、单位名义风险暴露及标准化库存指标**为主对照口径。
2. **Gate BTC（7 日 225 段 `≥1s` 积压、356 次整数 ID 缺口、22 次 `≥1s` BBO/L2 偏离）**：
   - **ID 缺口高度集中于积压区间**：7 日全部 `356` 次 BTC 整数成交 ID 缺口事件（`474` 个缺失槽位）中，**`344` 次（`96.6%`，对应 `421/474 = 88.8%` 缺失槽位）严格发生于 `≥1s` 推送积压片段内部**（`11-23` 为 `184/185`，`11-29` 为 `143/143 = 100%`），证实丢成交与交易所侧 WS 成交推送队列过载高度共生。
   - **GLFT 成交强度估计污染呈现“不对称单频道滞后 → 严重参数失真”**：因 Gate `futures.obu`（L2）保持实时更新而 `futures.trades` 发生高达 `66.5 s` 的交易所内部积压，现行引擎规则 **A** 在 `2026-11-23` 积压期将 30–60 秒前成交与当前最新盘口做差，导致 **`95.39%`（买方）/ `97.73%`（卖方）有效 100ms 跳动落出网格（`≥34.5` ticks，中位 `549.0` ticks、最大 `7,708.5` ticks）**，压塌到达率 $A$（`1.315` vs 事后基准 B `3.414`）与衰减率 $k$（`0.0109` vs `0.0160`），将最优半价差 `p90` 推爆至 **`433.7` ticks（相对基准 B 的 `p90` 误差 `+254.5%`，`43.8%` 校准点失真 `>25%`，`39.2%` 失真 `>50%`）**，并在积压结束后 `0–60 s` 内仍残留 `9.82%`（`>25%`）与 `9.23%`（`>50%`）严重污染。
   - **因果修正对比（C1 vs C2）**：简单因果丢弃迟到成交（**C1**：`lag > 500ms` 剔除）在 `11-23` 严重积压期**仍残留 `32.0%` 的 `>50%` 严重失真（`p90` 误差 `+121.5%`）**，原因是连续数十秒丢弃成交制造了到达率空洞（$A$ 坍缩至 `0.557`）而实时 L2 波动率 $\sigma$ 仍处于高位；相反，**严格因果窗口内历史盘口重归档（C2：`250ms < lag ≤ 600s` 按成交事件时间映射回已发生的 100ms 历史槽位并相对当时已观测本地 L2 中间价计跳，零未来信息）**将 `11-23` 积压期 `>50%` 严重失真降至 **`0.00%`**（`p90` 误差由 `254.5%` 降至 `20.8%`），积压后 `0–60 s` 内 `>25%` 失真归零（`0.00%`）。
   - **结论**：**不建议在现有估计器下直接放行 Gate BTC 正式回测**；重度污染日（`11-23, 11-27, 11-29`）应暂缓或拒绝，其余 4 日（含最轻日 `11-28`）仅可作为后续批准因果重归档估计器（C2）及积压隔离规则后的诊断/试点候选。
3. **Bitget BTC（7 日 0 RPI、0 ID 缺口、网络对称突发延迟、但存在两项关键转换器阻塞缺陷）**：
   - **RPI 彻底清零（零额外扫描即证实 + 单遍复核一致）**：从冻结统一审计底层产物（GHA `46791790641` & `46792289206`）与单遍扫描交叉核对，Bitget BTC 7 日全部 `9,298,307` 笔有效成交 **`100.000000%` 为 `explicit_false`**（`explicit_true=0, absent=0, invalid_value=0`），不存在可过滤 RPI 成交，无需对 BTC 引入 RPI 过滤规则。
   - **网络对称延迟的深刻机制发现**：Bitget 延迟几乎全部来自接收端/网络突发（`exch_internal_lag p99` 仅 `6.9–12.4 ms`，`net_recv_lag` 在 `11-25` 峰值 `19.3 s`、`11-29` 峰值 `20.1 s`），且 `books1`、`books50` 与 `publicTrade` **同连接同步卡顿与同步恢复**。因此现行引擎规则 **A** 在 Bitget 全部 7 天内保持天然自洽——**7 天全部 120,127 次校准中 `>25%` 半价差失真占比为 `0.00%`**（即使在 `11-25` 积压期 `p90` 误差亦仅 `10.9%`）。反而若盲目对 Bitget 套用 Gate 的 C2 历史重归档，会将 `11-25` 积压期 `>25%` 失真恶化至 `13.9%`（因网络卡顿期间本地历史盘口已冻结）。**Bitget 真正需要的是“网络突发/断连窗口隔离”与“重连后 5s 历史成交回补治理”，而非套用 C2**。
   - **第六节代码审计发现两项 Bitget 正式转换硬阻塞**：
     1. **`books50` 全量快照爆炸与确认锁永久挂起（致命阻塞）**：Bitget `books50` 7 日共 `24,325,534` 帧 **`100%` 为 `action=="snapshot"`（`0` 帧增量）**。现行冻结转换器若直接运行，每帧发射 `1 DEPTH_CLEAR_EVENT + 100 DEPTH_SNAPSHOT_EVENT`，单日将产生 **`306.6M–393.2M` 条原始 HBT 行（排序拆分后 `36.55–46.88 GiB` 内存，必然在 30 GiB Kaggle VM 上 OOM 崩溃）**、每日 350 万次全量清盘彻底破坏 `hftbacktest` 排队位置追踪，且 `tokyo_l2_bt_stream_convert.py:773-784` 的 `pending_confirmation="snapshot_awaiting_contiguous_delta"` 将因永无增量帧而**全天 24 小时无法关闭**！经实测，采用**连续快照增量差分（Snapshot-to-Delta Diff）**可将 HBT 行数削减 **`88.5%`（`8.7×`，降至 `28.2M–48.9M` 行/日、`3.36–5.83 GiB`）**，与 Bybit 同量级并完整保持队列连续性。
     2. **`books1` 零量防御缺失**：`tokyo_l2_exchange_adapters.py:336-354` 未像 Bybit 适配器那样过滤 `qty <= 0` 或校验 `bid < ask`；虽 7 日 `37,903,358` 帧 Bitget BTC `books1` 实测全部为干净快照（`0` 次零量），仍必须在未来授权的新版独立转换器中补齐 `qty > 0 & bid < ask` 防御护栏。
4. **BBO vs 重建 L2 持续 `>1s` 偏离（零截断 26/26 全量取证）**：Gate BTC 全部 `22/22` 与 Bitget BTC 全部 `4/4` 持续 `>1s` 偏离均为**高波动或网络突发期跨频道推送异步**（`0` 例永久性盘口损坏，`26/26` 均自行重对齐），且方向截然相反——Gate **`18/22` 为 `stale_bbo_catchup`**（`futures.book_ticker` 落后 L2 最高 `-2,861 ms`），而 Bitget **`4/4` 全部为 `stale_l2_catchup`**（`books50` 落后 `books1`）。
5. **14 个候选市场日准入结论与推进优先级**：在**不改动现行门禁**前提下，建议第二阶段**优先推进 Bitget BTC（7/7 日为“隔离后可正式准入候选”，其中 `11-23, 24, 26, 27, 28, 29` 6 日质量优良、`11-25` 需叠加多秒网络突发隔离）**，前置条件为经批准立项的独立版本 Bitget 转换器（`books50` 增量差分 + `books1` 零量护栏 + 独立 `cache_key`）；**Gate BTC 暂缓正式准入**（`11-23, 27, 29` 建议暂缓/拒绝，`11-24, 25, 26, 28` 仅列为诊断候选，待因果重归档估计器 C2 与积压隔离策略获批后再评估）。

---

## 一、已有审计成果复用清单与新增扫描成本核算

按照“优先复用已有成果、仅对缺失指标实施单遍只读扫描、同一日期绝不重复下载”原则，本次工作严格区分既有证据与新增只读扫描证据（明细见 [`reuse_and_gap_inventory.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/reuse_and_gap_inventory.csv)）：

| 证据项 | 来源类型 | 溯源路径 / Run ID | 覆盖范围与复用内容 | 新增原始下载 (GiB) |
|---|---|---|---|---:|
| 七天统一增量审计总表 | 复用本地 | `audit/reports/unified_7day_final/` | 28 交易所日 / 2,688 分区；BTC 延迟分解、Gate 356 次 ID 缺口/474 槽位、22 Gate / 4 Bitget `div>1s` 计数、Bitget BTC 0 RPI | 0.0000 |
| 统一审计底层 GHA 产物 | 复用 GHA 产物 | Run `46791790641` (`11-23..26`) & `46792289206` (`11-27..29`) | 提取全部 7 日 Bitget BTC `isRPI` 四态分布（`9,298,307` 笔 100% `explicit_false`）、Gate 356 条 `trade_gap_events` 明细、三所合约规格；核实 Gate `anomaly_index` 500 条/日截断导致漏记 7 段 `div>1s` | 0.0000 |
| 既有连接断档与 Gate 11-23/29 诊断 | 复用本地 | `reports/data_audit_20261123_20261129/` | 复用 `connection_gap_intervals.csv`、`market_eligibility.csv` 及 Gate `11-23`/`11-29` 全所 6 币种片段诊断（核实其缺少 BTC 单独名义额与 ID 缺口位置联动） | 0.0000 |
| Binance 7 日 BBO 缓存与 Bybit 基准 | 复用本地 | `reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv` & `reports/bybit_empirical_v2/btc_7day/` | 核验 7/7 日 Binance BTC `signal_bbo` v2 缓存完整可用（`reuse_verified=True`）；复用 Bybit BTC 7 日盘前中间价与参数完成三所规格换算表 | 0.0000 |
| **Gate BTC 7 日单遍合并扫描** | **新增只读 Kaggle 扫描** | GHA Run `47764960751` (`cross_exchange_6_2_admission_diag.py`) | 合并完成 **3.1（BTC 片段统计与缺口联动）+ 3.2（零报单 GLFT A/B/C 污染）+ 第五节（22/22 零截断 BBO/L2 取证）**；`672` 唯一分区、`189,693,923` 行、每日期仅下载 1 遍 | **8.7880** |
| **Bitget BTC 7 日单遍合并扫描** | **新增只读 Kaggle 扫描** | GHA Run `47768382924` (`cross_exchange_6_2_admission_diag.py`) | 合并完成 **4.1（isRPI 复核）+ 4.2（多频道突发、重连回补、恢复顺序、GLFT A/B/C）+ 第五节（4/4 零截断 BBO/L2 取证）+ 第六节（`books1` 零量 & `books50` 行数差分审计）**；`672` 唯一分区、`245,018,005` 行、每日期仅下载 1 遍 | **12.5305** |
| **合计新增扫描成本** | — | 2 个只读任务，零缓存写入，零回测，`2026-11-30` 硬阻断 | `1,344` 唯一分区，`434,711,928` 行，重复下载 `0` 次，Gate 总墙钟 `24.5 min`（各日合计 `2,346s`），Bitget 总墙钟 `71.5 min`（各日合计 `7,450s`），单进程峰值内存 `553–637 MiB` | **21.3185** |

---

## 二、三所 BTC 合约规格与 80 USDT 目标下单量换算对比（补充一）

直接基于统一审计已核验的每日合约规格（7 日经济字段变更数为 `0`）、Bybit 正式实验 7 日 BTC 盘前中间价（`btc_glft_params_and_sizing_7.csv`）及冻结公式 [`compute_strategy_scenario`](file:///home/antigravity/Huhabubu/mm/scripts/tokyo_l2_exchange_adapters.py#L601-L655)（`target_notional_usdt = 80.0`, `risk_aversion_per_usdt = 50.0`, `inventory_multiple = 20`, `gamma_code = risk_aversion_per_usdt × contract_value × legal_tick`），零额外原始下载生成完整 21 行换算表 [`three_exchange_btc_specs_and_order_size.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/three_exchange_btc_specs_and_order_size.csv)：

| 交易所 | 合约代码 | 最小价跳 (`tick`) | 下单步长 (`lot`) | 合约乘数 (`ctval`) | 最小 BTC 步长 (单步名义额) | 7 日计算下单量 (`qty` / BTC) | 实际单笔名义额 (USDT) | 相对 80 USDT 偏差 | **相对 Bybit 单笔名义额差异** | 库存上限 (`20×`, BTC / USDT) | `gamma_code` | `gamma_code × qty` | API 费率 (Maker / Taker bps) |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|---|---:|---:|---|
| `bybit_linear` | `BTCUSDT` | 0.1 | 0.001 | 1.0 | `0.001 BTC` (`$59.31–$61.20`) | `0.001` (`0.0010 BTC`) | `$59.31–$61.20` | `-25.86% .. -23.50%` | 基准 (`0.00%`) | `0.020 BTC` (`$1,186–$1,224`) | `5.0` | `0.0050` | `0.0 / 0.0` (REST 缺省) |
| `gate_futures` | `BTC_USDT` | 0.1 | 1.0 | 0.0001 | `0.0001 BTC` (`$5.93–$6.12`) | `13.0` (`0.0013 BTC`) | `$77.11–$79.56` | `-3.61% .. -0.55%` | **`+30.00%`** | `0.026 BTC` (`$1,542–$1,591`) | `0.0005` | `0.0065` | `-1.0 / +7.5` |
| `bitget_v3` | `BTCUSDT` | 0.1 | 0.0001 | 1.0 | `0.0001 BTC` (`$5.93–$6.12`) | `0.0013` (`0.0013 BTC`) | `$77.11–$79.56` | `-3.61% .. -0.55%` | **`+30.00%`** | `0.026 BTC` (`$1,542–$1,591`) | `5.0` | `0.0065` | `+2.0 / +6.0` |

**方法学启示**：
1. **Gate 与 Bitget 经济规模完全一致，但二者相对 Bybit 均存在精确的 `+30.00%` 步长离散放大效应**：在 7 日全部 BTC 价格水平（`$59.3k–$61.2k`）下，Bybit `0.001 BTC` 粗步长将 80 USDT 目标四舍五入至 `1` 步（`0.001 BTC`），而 Gate/Bitget `0.0001 BTC` 细步长精确落至 `13` 步（`0.0013 BTC`）。
2. **不仅影响绝对 PnL，还通过 $u = \gamma_{\text{code}} \cdot q / k$ 进入 GLFT 定价公式**：虽然三所 `risk_aversion_per_usdt = 50.0` 完全一致，但因 `qty` 放大 1.3 倍，Gate/Bitget 的有效无量纲风险厌恶乘积 `gamma_code × qty = 0.0065` 亦较 Bybit 的 `0.0050` 高 `+30.0%`（使 GLFT 半价差与库存偏斜项略微右移）。因此，后续跨交易所比较中，**绝不可直接横向比较未归一化的绝对 USDT 盈亏**，必须以**每单位成交额 bps、单位名义风险暴露收益率**为主指标，并在需要时于附录补充匹配 `0.001 BTC` 口径敏感性核验（本阶段未改动冻结参数）。

---

## 三、Gate BTC：成交推送积压、ID 缺口联动与 GLFT 估计污染诊断

### 3.1 七日 BTC 片段级积压统计与整数 ID 缺口联动（补齐 11-24..28 并统一 11-23/29 口径）

既有 `gate_trade_latency_diag_{2026-11-23,2026-11-29}.json` 仅按全所 6 币种合并聚合片段，缺少 BTC 单独名义额、事件时间跨度及与整数 ID 缺口的精确位置映射。本次单遍扫描（Run `47764960751`）与统一审计 7 日有效成交数（`9,066,467` 笔）及 `356` 次 BTC 整数 ID 缺口（`474` 缺失槽位）实现 **100% 精确逐笔吻合**（明细见 [`gate_btc_backlog_daily_summary.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/gate_btc_backlog_daily_summary.csv) 与 [`gate_btc_backlog_episodes_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/gate_btc_backlog_episodes_7day.csv)，共 `225` 段 BTC `≥1s` 积压片段）：

| 日期 (UTC) | BTC 有效成交 | `≥1s` 成交笔数 (占比) | `≥1s` 积压名义额 (M USDT) | 延迟 `p99` / 最大 (ms) | `exch_int p99` / `net_recv p99` (ms) | BTC 积压片段数 (总本地时长 s) | ID 缺口事件 (缺失槽位) | **缺口位于积压片段内** (`±30s` / 片段外) | 严重程度分级 |
|---|---:|---:|---:|---|---|---:|---:|---|---|
| `2026-11-23` | 1,673,818 | 130,636 (`7.80%`) | 601.72 | `47,518 / 66,484` | `47,507 / 95` | `32` (`582.2 s`) | `185` (`220`) | **`184`** (`0` / `1`) | **重度退化** |
| `2026-11-24` | 1,537,931 | 43,043 (`2.80%`) | 113.67 | `16,347 / 23,751` | `16,337 / 78` | `28` (`193.8 s`) | `4` (`4`) | **`1`** (`1` / `2`) | 中度退化 |
| `2026-11-25` | 1,898,828 | 52,216 (`2.75%`) | 161.76 | `3,239 / 17,482` | `3,225 / 121` | `47` (`242.4 s`) | `5` (`5`) | **`5`** (`0` / `0`) | 中度退化 |
| `2026-11-26` | 883,392 | 21,636 (`2.45%`) | 61.12 | `4,203 / 7,291` | `4,167 / 305` | `13` (`79.1 s`) | `10` (`40`) | **`5`** (`0` / `5`) | 轻中度退化 |
| `2026-11-27` | 1,387,477 | 95,304 (`6.87%`) | 288.51 | `7,486 / 13,650` | `7,452 / 400` | `49` (`496.0 s`) | `9` (`21`) | **`6`** (`1` / `2`) | **重度退化** |
| `2026-11-28` | 601,940 | 9,525 (`1.58%`) | 28.73 | `1,650 / 4,244` | `1,634 / 45` | `14` (`26.7 s`) | `0` (`0`) | **`0`** (`0` / `0`) | 最轻日 |
| `2026-11-29` | 1,083,081 | 118,010 (`10.90%`) | 308.01 | `42,737 / 50,635` | `42,728 / 74` | `42` (`449.6 s`) | `143` (`184`) | **`143`** (`0` / `0`) | **重度退化** |
| **7 日合计** | **9,066,467** | **470,370 (`5.19%`)** | **1,563.52** | — | 交易所侧主导 | **`225` (`2,069.8 s`)** | **`356` (`474`)** | **`344` (`96.6%`)** / `2` / `10` | — |

**关键机理与积压解除动力学**：
1. **ID 缺口与推送队列过载高度共生**：全部 `356` 次 BTC 整数 ID 缺口中，**`344` 次（`96.6%`）事件、`421 / 474`（`88.8%`）缺失槽位严格落入 `≥1s` 积压片段内部**，仅 `10` 次（`2.8%`）发生在非积压稳态。
2. **典型积压解除过程（单调 FIFO 排空，无逆序乱序）**：高波动行情触发交易所成交推送服务排队长尾积压，延迟单调爬升至峰值（如 `11-23 13:55–13:58Z` 达 `66.5 s`，`11-29 08:22–08:25Z` 达 `50.6 s`），并发期 BBO/L2 仅短时抖动但总体保持秒级内同步；积压排空阶段单帧批量（`batch_len`）和每秒接收笔数骤升，按 FIFO 顺序快速吐出历史积压成交（全 7 日 BTC `tid` 逆序极少），延迟单调回落并在排空结束后数秒内恢复至 `<100 ms`。

### 3.2 零报单 GLFT 成交强度估计污染定量诊断（A vs B vs C1 vs C2）

严格按 `scripts/core_glft_engine.py` 与 `scripts/glft_calibration.py`（100ms 采样、`600 s` 滚动窗、`5 s` 更新、`fit_physical_1tick_poisson` 0.5–34.5 ticks 网格与精确每日 `gamma_code`/`order_qty`），在**零报单、零回测**条件下并行对比现行规则 **A**、事后事件时间基准 **B**（仅作诊断真值参考，严禁在线输入）、因果迟到过滤 **C1**（`250 / 500 / 1000 ms`）与严格因果历史盘口重归档 **C2**（详见 [`glft_intensity_contamination_abc.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/glft_intensity_contamination_abc.csv) 与 [`glft_jump_distributions_abc.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/glft_jump_distributions_abc.csv)）：

#### （1）100ms 方向跳动分布污染（以重度日 `2026-11-23` 为例）

| 估计路径 | `delayed_ge_1s_steps` 买方跳出网格 (`≥34.5t`) | 买方跳动 `p50` / `p99` / 最大 (ticks) | 卖方跳出网格 (`≥34.5t`) | 卖方跳动 `p99` / 最大 (ticks) |
|---|---:|---|---:|---|
| **A：现行引擎（本地到达）** | **`95.39%`** | **`549.0` / `5,554.9` / `5,934.5`** | **`97.73%`** | **`7,030.1` / `7,708.5`** |
| **B：事后事件时间基准** | `59.00%` | `51.5` / `687.7` / `2,011.0` | `57.01%` | `573.0` / `1,399.0` |
| **C1：因果剔除 `>500ms`** | `0.00%` (样本全弃) | `None` (制造到达率空洞) | `0.00%` | `None` |
| **C2：因果重归档（过去本地中价）** | **`63.47%`** | **`60.5` / `966.3` / `2,011.0`** | **`60.89%`** | **`599.3` / `1,322.0`** |

#### （2）积压期与积压后 600s 滚动窗口持续污染（关键代表日对比）

| 日期 / 状态 (`5s` 校准点数) | 路径 | 有效率 | 到达率 $A$ (`p50`) | 衰减 $k$ (`p50`) | 半价差 `p50` / `p90` (ticks) | 超网格数 (`ext` 均值) | 相对 B 半价差 `p90` 误差 | **失真 `>25%` 占比** | **失真 `>50%` 占比** |
|---|---|---:|---:|---:|---|---:|---:|---:|---:|
| **`11-23` `active_backlog`** (`n=153`) | **A（现行）** | 1.000 | `1.315` | `0.0109` | `138.9` / **`433.7`** | `1,471.1` | **`254.5%`** | **`43.79%`** | **`39.22%`** |
| | B（事后基准） | 1.000 | `3.414` | `0.0160` | `120.1` / `127.3` | `1,973.1` | — | — | — |
| | C1（丢 `>500ms`） | 1.000 | `0.557` | `0.0197` | `131.6` / `270.6` | `905.7` | `121.5%` | `39.22%` | `32.03%` |
| | **C2（因果重归档）** | 1.000 | **`2.625`** | **`0.0148`** | **`125.1` / `149.5`** | `1,780.7` | **`20.8%`** | **`1.96%`** | **`0.00%`** |
| **`11-23` `post_0_60s`** (`n=336`) | **A（现行）** | 1.000 | `1.751` | `0.0146` | `101.5` / `148.7` | `1,690.2` | `17.9%` | **`9.82%`** | **`9.23%`** |
| | B（事后基准） | 1.000 | `1.737` | `0.0152` | `100.8` / `123.7` | `1,865.1` | — | — | — |
| | C1（丢 `>500ms`） | 1.000 | `1.419` | `0.0164` | `98.4` / `138.0` | `1,347.5` | `12.6%` | `9.82%` | `8.04%` |
| | **C2（因果重归档）** | 1.000 | **`1.743`** | **`0.0152`** | **`99.8` / `124.6`** | `1,837.8` | **`7.6%`** | **`0.00%`** | **`0.00%`** |
| **`11-29` `active_backlog`** (`n=129`) | **A（现行）** | 1.000 | `0.441` | `0.0179` | `90.3` / **`225.6`** | `388.8` | **`59.8%`** | **`25.58%`** | `12.40%` |
| | B（事后基准） | 1.000 | `0.554` | `0.0169` | `95.5` / `139.9` | `459.5` | — | — | — |
| | C1（丢 `>500ms`） | 1.000 | `0.289` | `0.0226` | `82.9` / `149.7` | `190.1` | `16.5%` | `2.33%` | `0.00%` |
| | **C2（因果重归档）** | 1.000 | **`0.450`** | **`0.0194`** | **`86.2` / `146.2`** | `369.5` | **`11.9%`** | **`1.55%`** | **`0.00%`** |
| **`11-28`（最轻日）`active`** (`n=19`) | A / B / C1 / C2 | 1.000 | `0.25/0.26/0.24/0.25` | `0.022/0.021/0.023/0.023` | `69.5/71.1/66.7/67.2` | `227/235/197/221` | `8.1% / — / 10.5% / 7.3%` | `0.00%` | `0.00%` |

> **注（稳态 ~5.5% 时钟对齐基线差）**：即使在完全无积压的 `normal_clean_600s`（如 `11-28`），本地时钟路径 A/C1/C2 与事后事件时钟基准 B 之间存在恒定约 `-5.5%` 至 `-6.9%` 的半价差基线偏移（$\sigma$ 几乎完全一致 `30.12` vs `29.99`，偏差源自 Gate `futures.obu` 100ms 周期推送与 `futures.trades` 事件推送在本地接收时刻上的微秒/毫秒边界对齐差异）。因此评估积压污染应重点看**相对于 `normal_clean_600s` 的尾部跃升（`p90` 误差及 `>25%` / `>50%` 失真率）**。

![Gate BTC 7 日积压严重度、ID 缺口联动与日内 GLFT 半价差污染对比](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/figures/fig1_gate_backlog_and_glft_contamination.png)

### 3.3 Gate 数据准入与估计层处置方案建议

1. **原始双时钟流不可直接喂入现行 GLFT 估计层**：`11-23, 24, 29` 在积压期与积压后 0–60 s 内出现高达 `59.8%–254.5%` 的半价差尾部爆表；同时全天高达 `4.9%–22.4%` 的 600 s 校准窗口暴露于 `≥1s` 迟到成交记忆中。
2. **仅做交易隔离无法消除残留窗口污染**：即使对全部 `≥1s` 积压片段执行强制撤单隔离，由于 `core_glft_engine.py` 在隔离期仍持续按 100ms 采样成交进入 600 s 滚动环，**隔离解除后的 600 s 内（尤其是前 0–180 s）策略仍会使用被假极大跳动污染的 $A, k$ 报价**（`11-23` `post_0_60s` 仍有 `9.23%` 校准点失真 `>50%`）。
3. **若后续批准纳入 Gate，必须采用“双机制联动”而非简单剔除 C1**：
   - **估计层必须采用严格因果历史盘口重归档（C2）**：单纯过滤 C1 会在严重积压期造成到达率空洞（`11-23` 仍有 `32.0%` 的 `>50%` 失真）；C2 将 `250ms < lag ≤ 600s` 成交在到达时刻因果回填至其对应历史 100ms 槽位并相对当时已记录本地 L2 中间价计跳，在零未来信息约束下把 `>50%` 严重失真彻底压降至 `0.00%`。
   - **执行层须同步隔离重度积压与 ID 缺口窗口**（及并发 `stale_bbo_catchup` 偏离窗口）。
4. **当前阶段明确建议**：因修改 GLFT 估计器超出现行冻结基线且会引入跨所方法差异，**建议现阶段暂缓将 Gate BTC 纳入正式回测主表**，优先完成 Bitget BTC 的跨交易所正式检验；若导师/研究计划后续批准 Gate 专项稳健性测试，再按独立版本启用 C2 估计器与分层准入（`11-28` 最轻日先行试点）。

---

## 四、Bitget BTC：RPI 四态核验、网络突发/重连回补与 GLFT 影响诊断

### 4.1 RPI 四态分布核验（零额外扫描确证 + 单遍交叉复核）

从统一审计底层产物（GHA `46791790641` & `46792289206`）与本次 Bitget 单遍扫描（Run `47768382924`）双重核验，Bitget BTC 7 日有效成交共计 **`9,298,307` 笔（名义额 `202.34 亿 USDT`）**，每日 `isRPI` 字段四态分布完全一致（明细见 [`bitget_btc_rpi_and_wire_audit_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bitget_btc_rpi_and_wire_audit_7day.csv)）：
- `explicit_false`：**`9,298,307`（`100.000000%`）**；
- `explicit_true`：**`0`**；`absent`：**`0`**；`invalid_value`：**`0`**。

同一原始流中 `SOL/XRP/DOGE/SUI` 均检出 `3.39%–9.52%` 的 `explicit_true` RPI 成交（`invalid_value=0`），充分证明协议解析与字段语义完全有效。**结论：Bitget BTC 7 日不存在任何可过滤 RPI 成交，RPI 核验在此终止（不扩展至其他币种），BTC 准入无需额外 RPI 过滤规则**。

### 4.2 网络接收抖动、非计划切换、重连回补与恢复顺序取证

汇总 7 日 `380` 段多频道 `≥1s` 延迟突发（[`bitget_btc_network_episodes_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bitget_btc_network_episodes_7day.csv)）及 `connection_gap_intervals.csv` BTC 专属事件：

| 日期 (UTC) | `trade p99` / 最大 (ms) | `exch_int p99` / `net_recv p99` (ms) | `≥1s` 成交占比 | 多频道 `≥1s` 片段数 (总时长 s) | `books50` 不可用次数 / 总时长 (ms) | 重连后 5s 成交 (`≥1s` / 逆序 `exch_ts` / 最大延迟 ms) | 关键事件特征 |
|---|---|---|---:|---:|---|---|---|
| `2026-11-23` | `792.8 / 6,086.2` | `9.9 / 791.7` | `0.83%` | `30` (`86.7 s`) | `17 / 10,789` | `16,020` (`654 / 353 / 2,804`) | 中等网络抖动；1 次 `div>1s` |
| `2026-11-24` | `952.4 / 9,334.9` | `10.3 / 948.4` | `0.94%` | `82` (`435.4 s`) | `9 / 3,239` | `5,947` (`368 / 123 / 1,845`) | 网络抖动 + 08:24/16:17 短时所内推送延迟 (`1.4–1.6s`) |
| `2026-11-25` | **`3,921.5 / 19,302.0`** | `10.7 / 3,912.9` | **`2.68%`** | **`236` (`3,208.9 s`)** | **`4 / 14,537`** | `3,278` (`2,494 / 130 / 4,839`) | **全周最差网络突发日**：`03:01` (`19.3s` + `7.2s` 断档)、`13:31` (`6.9s` 断档) 及 10+ 段 `10–19.2s` 无断连 TCP 卡顿；3 次 `div>1s` |
| `2026-11-26` | `735.3 / 4,256.3` | `6.9 / 732.7` | `0.59%` | `16` (`62.2 s`) | `3 / 1,129` | `1,136` (`0 / 21 / 742`) | 08:10/08:31 短时所内推送延迟 (`1.3–2.8s`)；整体较净 |
| `2026-11-27` | `361.4 / 5,402.0` | `11.1 / 351.9` | `0.18%` | `7` (`26.0 s`) | `5 / 2,866` | `7,235` (`1,252 / 222 / 1,275`) | 干净日（仅 7 段短时突发） |
| `2026-11-28` | **`181.9 / 5,733.2`** | `9.8 / 178.6` | **`0.01%`** | **`1` (`11.6 s`)** | `3 / 1,652` | `876` (`0 / 11 / 103`) | **最干净日**（全天仅 `01:00Z` 1 次 5.7s 突发） |
| `2026-11-29` | `385.7 / 20,078.9` | `12.4 / 380.4` | `0.39%` | `8` (`35.3 s`) | `15 / 6,042` | `13,874` (`424 / 498 / 3,120`) | 全天稳态良好，唯 **`08:28:02Z` 单次 `20.08 s` TCP 断开重连突发** (`SWITCH: Connection reset`) |

**四项核心机理分辨**：
1. **以接收端/网络对称卡顿为主，但存在少量交易所内部推送抖动**：95%+ 多秒尖峰呈现 `exch_internal ≈ 0–4 ms` 而 `net_recv ≈ 10–20.1 s`，且 `books1`/`books50`/`publicTrade` 三频道峰值毫秒级一致（如 `11-29 08:28:02Z` 三频道分别 `20,078.9 / 20,082.7 / 20,078.9 ms`；`11-25 03:01:28Z` 分别 `19,316.0 / 19,306.0 / 19,302.0 ms`）。仅 `11-24` 与 `11-26` 存在少量 `1.3–2.8 s` 交易所内部推送抖动。
2. **明确检出重连后历史成交回补**：在 `SWITCH`/`GAP_END` 后的 `5 s` 窗口内，每日观测到 `11–498` 笔 `exch_ts` 逆序成交及高达 `2,494` 笔（`11-25`）延迟 `≥1s` 的回补成交（峰值 `4.84 s`），说明 Bitget 切主/重连后会向 `publicTrade` 推送短时历史成交回补。
3. **三频道恢复顺序清晰可预测**：在绝大多数多秒突发排空后，**`books50`（`l2`）与 `books1`（`bbo`）率先恢复 `<100 ms`（`l2 -> bbo -> trade` 或 `bbo -> l2 -> trade`），`publicTrade` 最后恢复**；而发生 `SWITCH` 时 `books50` 需等待新连接首个快照（`DEPTH_UNAVAILABLE` 通常 `0.3–7.2 s`）。
4. **对 GLFT 跳动估计的影响与 Gate 截然相反（对称延迟自洽性）**：
   - 因 Bitget 多秒卡顿同步作用于 `books50` 与 `publicTrade`，现行规则 **A** 收到迟到成交时对应 L2 盘口同样处于相同时刻，因此 **Bitget 全部 7 天内规则 A 的 `>25%` 半价差失真率为 `0.00%`**（最差日 `11-25` 积压期 `p90` 误差仅 `10.9%`）。
   - 反之，若对 Bitget 强行启用 **C2** 因果历史盘口重归档，会将 `11-25` 积压期 `p90` 误差恶化至 **`28.3%`**（`>25%` 失真升至 `13.94%`），因为 TCP 卡顿期内的本地历史盘口已冻结在卡顿前价格！
   - **关键启示**：Bitget 不可套用 Gate 的 C2 规则，而应保持现行估计器 **A**（或温和过滤重连后回补成交），并在执行层**对 BTC 频道显式叠加“META 断档/不可用隔离 + 多秒实时馈送陈旧隔离（如 `local_ts - exch_ts > 1s` 触发暂停新单与撤单，恢复 `<100ms` 后再加 `1,000 ms` 缓冲）”**；尤其 `2026-11-25` 存在 10+ 次无 META 断连事件的 `10–19.2 s` TCP 卡顿，单靠 META 隔离无法覆盖！

![Gate 严重积压日 vs Bitget 峰值网络突发日 600s 滚动窗口尾部污染衰减对比](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/figures/fig2_glft_600s_persistence_and_abc_comparison.png)

![Bitget BTC 7 日延迟分解与 books50 原始行数爆炸 vs 增量差分对比](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/figures/fig3_bitget_network_and_books50_rows.png)

---

## 五、Gate 与 Bitget BBO vs 重建 L2 持续 `>1s` 偏离取证与回测影响

本次单遍扫描解除统一审计 `anomaly_index` 每类 500 条/日上限，**零截断完整提取全部 `26` 段 BTC `≥1s` 偏离事件（Gate `22/22`、Bitget `4/4`，Bybit `0`）**（完整逐段明细见 [`bbo_l2_divergence_gt1s_episodes.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv)）：

| 交易所 | `≥1s` 偏离总数 | 持续时长范围 (ms) | 最大价差范围 (ticks / bps) | 根因分类分布 | 交易所时钟差 `bbo_exch - l2_exch` | 与 `≥1s` 成交延迟重叠 | 恢复方式 |
|---|---:|---|---|---|---:|---:|---|
| `gate_futures` | **22** (`11-23:5, 24:4, 25:2, 26:0, 27:4, 28:2, 29:5`) | `1,006–2,978` | `111–3,183` ticks (`2.3–53.9 bps`) | `stale_bbo_catchup`: **18**; `stale_l2_catchup`: 2; `cadence_async_high_vol`: 2 | `-2,861 .. +1,891 ms` (18/22 为负) | **`22/22` (`100%`)** | `22/22` 自愈 `realigned` (`0` 永久损坏) |
| `bitget_v3` | **4** (`11-23:1, 11-25:3`, 其余 5 日均为 0) | `1,104–1,499` | `562–1,019` ticks (`9.1–17.6 bps`) | **`stale_l2_catchup`: 4 (`100%`)** | `+20 .. +150 ms` (全正) | **`4/4` (`100%`)** | `4/4` 自愈 `realigned` (`0` 永久损坏) |

**对回测四大环节的影响评估**：
1. **撮合引擎（`ROIVectorMarketDepthBacktest` 使用 L2）**：两所均确认 `0` 例真实盘口断链或永久状态损坏。Gate 多数偏离系 `futures.book_ticker`（BBO）落后于实时更新的 `futures.obu`（L2），故 L2 撮合盘口本身反而较新；Bitget 4 次偏离均为 `books50` 短暂停推（`0–1` 帧/秒）而 `books1` 持续更新（`13–39` 帧/秒），该 1.1–1.5 s 窗口内 L2 撮合深度呈陈旧状态（且 4/4 均伴随网络突发，会被突发隔离覆盖）。
2. **跨所信号计算（`binance_bbo` vs `maker_l2`）**：`core_glft_engine.py` 使用做市所 L2 中间价与 Binance BBO 计算基差；Bitget 4 次 `stale_l2_catchup` 若未隔离会制造 `9–18 bps` 假基差触发误暂停，隔离后可完全消除。
3. **成交后同步解锁（`wait_book_after_fill` 依赖 `follower_l1_bbo`）**：Gate `18/22` 偏离期间 BBO 交易所时间戳滞后达 `-0.4` 至 `-2.9 s`，会人为拖长 Gate 成交后锁仓解锁等待时间；Bitget `books1` 在 `4/4` 偏离期间保持鲜活更新，不存在 BBO 滞后锁死问题。
4. **双时钟 L1 Markout 评价**：Gate 18 次 `stale_bbo_catchup` 与成交积压并发，可能污染高波动秒级 L1 Markout；在执行积压/突发隔离后，两所稳态 L1 Markout 均高度可信。

---

## 六、冻结转换器代码硬约束审计与最小适配方案设计（仅设计，未改代码）

经逐行核查 `scripts/tokyo_l2_exchange_adapters.py`、`scripts/tokyo_l2_bt_stream_convert.py` 与 `collector/python/qa_convert.py`（`@ 78f7a69a`），在不改动任何冻结文件的前提下，针对四项必查问题输出精准代码证据与最小适配设计：

### 6.1 代码级专项核查结论

| 核查项目 | 代码位置与现行行为 | 7 日实测证据与工程风险 |
|---|---|---|
| **(a) Bitget `books1` 零量档位是否会进入有效 BBO** | `scripts/tokyo_l2_exchange_adapters.py:336-354` (`_parse_bitget_payload`) 直接取 `bids[0]` 与 `asks[0]`，**未过滤 `qty <= 0` / `px <= 0`，也未校验 `bid_px < ask_px`**（反观 Bybit `:240-247` 与统一审计 `audit/stream_reader.py:904-922` 均有完整零量删除与交叉过滤）。 | 存在真实代码防御缺陷；但本次全 7 日实测 Bitget BTC 共 `37,903,358` 帧 `books1` **`100%` 为 `action=="snapshot"`、`0` 帧 `update`、`0` 帧 `qty <= 0`**。实盘 7 日数据干净，但新版转换器仍必须补齐 `qty > 0 & bid < ask` 护栏。 |
| **(b) Bitget `books50` 快照语义、状态重建与转换资源开销** | `qa_convert.py:494-502` (`_emit_depth_batch`) 对每帧 `is_snapshot=True` 发射 `1 DEPTH_CLEAR_EVENT + 100 DEPTH_SNAPSHOT_EVENT`；`tokyo_l2_bt_stream_convert.py:773-784` 在每帧 `is_full=True` 时开启 `pending_confirmation="snapshot_awaiting_contiguous_delta"` 且**仅在收到非快照增量帧时关闭**！ | **两项致命硬阻塞**：(1) 7 日 Bitget BTC 共 `24,325,534` 帧 `books50` **`100%` 为全量快照（`0` 帧增量）**，现行转换器单日将生成 **`306.6M–393.2M` 条原始 HBT 行（排序拆分后 `36.55–46.88 GiB` 内存，必然 OOM 崩溃）**，且每日 350 万次 `DEPTH_CLEAR_EVENT` 将不断清零 `hftbacktest` 挂单排队位置！(2) `pending_confirmation` **全天 24 小时永不关闭**，导致 `export_cross_day_seed` 必然报错拒绝！ |
| **(c) Gate 单品种与多品种转换器兼容性** | `tokyo_l2_bt_stream_convert.py:1669-1670` (`MultiSymbolFollowerConverter.__init__`) 显式 `raise ValueError("MultiSymbolFollowerConverter is for non-Gate exchanges")`；且单品种路径 `_gate_depth` (`:672-711`) 与通用路径 `_apply_generic_depth` (`:740-785`) 实现分叉（前者缺少 `last_book_exch_ts`、`first_real_snapshot_wall_ns` 及 `allow_midday_snapshot_init`）。 | 当前 Gate 仅支持单品种 `StreamConverter`（可用 `include_leader=False` 复用已有 Binance 缓存，但无法直接走 `MultiSymbolFollowerConverter` 批量转换，且跨日种子/午间初始化字段不完整）。 |
| **(d) 既有 84 份 + 11-30 缓存隔离保护** | `tokyo_l2_bt_cache.py` 通过 `converter_code_sha256` 将缓存键与三份转换源码强绑定（当前锁定 `c7b01b52...`）。 | **绝不可直接修改现有三份转换文件**，否则会破坏全部已验收的 84 份 Bybit/Binance 缓存与 11-30 留出缓存的 SHA-256 绑定关系。 |

### 6.2 最小增量适配方案（提案待审批，本阶段零代码改动）

若批准进入第 6.2 节第二阶段（优先 Bitget BTC），建议采用**“完全旁路、独立版本、零侵入冻结核”**的最小适配架构：
1. **新建独立转换模块 `scripts/tokyo_l2_bitget_stream_convert_v3.py`（不触碰三份冻结转换文件）**：
   - **保持三份冻结核 `converter_sha256 == c7b01b52...` 永久不变**，从而 100% 保留既有 84 份 + `11-30` 缓存校验与回读兼容；新模块使用独立 `converter_version = "bitget_snapshot_diff_v3"` 与独立 `converter_sha256`、`cache_key` 命名空间，只作用于 `bitget_v3` 做市缓存（信号端直接零拷贝复用已验收的 7 份 Binance BTC `signal_bbo` v2 缓存）。
   - **`books50` 快照转增量差分（Snapshot-to-Delta Diff）**：仅在连接首帧或 `SWITCH`/`GAP_START`/`DEPTH_UNAVAILABLE` 后的恢复首帧发射 `DEPTH_CLEAR_EVENT + 100 DEPTH_SNAPSHOT_EVENT`；同一稳态连接内的后续连续 `books50` 快照，与内存中当前 50 档薄逐价位比对，仅对**数量变化的新增/修改档位**和**退出 50 档窗口的档位（`qty=0`）**发射 `DEPTH_EVENT`。经本次 7 日全量实测，该算法将单日原始 HBT 行数由 **`306.6M–393.2M` 行直降至 `28.2M–48.9M` 行（压缩率 `88.5%`，排序内存由 `40–47 GiB` 降至 `3.4–5.8 GiB`）**，且完整保持 `hftbacktest` 挂单队列位置不中断、严格等价还原全部 50 档盘口状态！
   - **`books50` 确认状态语义修正**：对于全量快照流（`books50`），有效快照落地本身即完整确立盘口锚点，当帧直接关闭 `pending_confirmation`（不再等待永远不会到来的增量帧）。
   - **`books1` 零量护栏**：复用统一审计 `audit/stream_reader.py:904-922` 的有状态更新 + `px > 0, qty > 0, bid_px < ask_px` 过滤，彻底杜绝零量进入 `follower_l1_bbo`。
2. **Bitget BTC 专属隔离规则（作为独立隔离构建器参数传入 `core_glft_engine.py`，不改策略核）**：
   - 合并 **(i)** 既定 BTC 频道 META 断档/不可用窗口（`books1`/`books50`/`publicTrade` 的 `dual_conn_gap` + `depth_unavailable`，加 `1,000 ms` 非计划 / `500 ms` 计划恢复缓冲）与 **(ii)** 实时可观测因果陈旧馈送隔离（任一 BTC 频道 `local_ts - exch_ts ≥ 1,000 ms` 时触发隔离，恢复至 `<100 ms` 后再加 `1,000 ms` 恢复缓冲，覆盖 `11-25` 无 META 断连的 TCP 卡顿与 4 次 `stale_l2_catchup` 偏离）。
3. **Gate BTC 后续可选适配（仅在获批后启动）**：若未来批准 Gate 实证，须独立新增可选估计层参数（如 `late_trade_mode="causal_rebucket_250ms_600s"`，默认关闭保持冻结核行为 100% 不变），并单独验证 Gate 单品种缓存与跨日种子字段补齐。

---

## 七、14 个候选目标市场日准入分层评估表

**重要声明**：下表严格区分**既有正式规则状态**（`scripts/tokyo_l2_eligibility.py` 中 14 日均维持 `deferred_venue_pending_policy`，**本阶段未修改或放开任何正式门禁**）与**基于本次专项诊断提出的候选分级建议**（详见 [`candidate_14_market_days_admission.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/candidate_14_market_days_admission.csv)）：

| 做市所 | 日期 (UTC) | 既有正式门禁状态 | **候选建议分级（四级分类）** | 成交 `p99` / 最大 (ms) | `≥1s` 占比 | ID 缺口 | `div>1s` | META 隔离 / 突发时长 (s) | 隔离后有效覆盖率 | 600s 窗暴露占比 | 现行 A 暴露期 `half` 误差中位 (`p90` / `>25%`) | 进入第二阶段前置条件 |
|---|---|---|---|---|---:|---:|---:|---|---:|---:|---|---|
| `bitget_v3` | `11-23` | `deferred` | **隔离后正式准入候选** | `793 / 6,086` | `0.83%` | 0 | 1 | `29.8 / 86.7` | `99.87%` | `15.5%` | `4.4%` (`7.8%` / `0%`) | 批准 Bitget v3 转换器 + 频道/突发隔离 |
| `bitget_v3` | `11-24` | `deferred` | **隔离后正式准入候选** | `952 / 9,335` | `0.94%` | 0 | 0 | `11.2 / 435.4` | `99.48%` | `21.8%` | `4.4%` (`8.2%` / `0%`) | 同上 |
| `bitget_v3` | `11-25` | `deferred` | **隔离后正式准入候选（高突发关注）** | `3,922 / 19,302` | `2.68%` | 0 | 3 | `22.9 / 3,208.9` | `96.26%` | `27.4%` | `3.9%` (`10.9%` / `0%`) | 同上 + 强制启用无 META 网络卡顿隔离 |
| `bitget_v3` | `11-26` | `deferred` | **隔离后正式准入候选** | `735 / 4,256` | `0.59%` | 0 | 0 | `5.7 / 62.2` | `99.92%` | `6.7%` | `4.0%` (`6.7%` / `0%`) | 批准 Bitget v3 转换器 + 频道/突发隔离 |
| `bitget_v3` | `11-27` | `deferred` | **隔离后正式准入候选** | `361 / 5,402` | `0.18%` | 0 | 0 | `8.1 / 26.0` | `99.96%` | `3.9%` | `2.3%` (`5.1%` / `0%`) | 同上 |
| `bitget_v3` | `11-28` | `deferred` | **隔离后正式准入候选（近全日基准）** | `182 / 5,733` | `0.01%` | 0 | 0 | `4.2 / 11.6` | `99.98%` | `0.7%` | `5.8%` (`9.2%` / `0%`) | 同上（全周最净日，首选验收日） |
| `bitget_v3` | `11-29` | `deferred` | **隔离后正式准入候选** | `386 / 20,079` | `0.39%` | 0 | 0 | `21.9 / 35.3` | `99.93%` | `5.3%` | `3.6%` (`11.1%` / `0%`) | 同上（重点隔离 `08:28Z` 20.1s 断连） |
| `gate_futures` | `11-23` | `deferred` | **暂缓/拒绝（现行估计器不可信）** | `47,518 / 66,484` | `7.80%` | **185** | 5 | `1.0 / 582.2` | `99.32%` | `13.4%` | `16.3%*` (**`254.5%`** / **`43.8%`**) | 重度积压 + 185 缺口 + GLFT 爆表；需先批 C2 |
| `gate_futures` | `11-24` | `deferred` | **仅诊断 / 暂缓** | `16,347 / 23,751` | `2.80%` | 4 | 4 | `1.0 / 193.8` | `99.77%` | `13.4%` | `3.6%*` (**`29.2%`** / **`13.6%`**) | 需批准因果重归档 C2 + 积压隔离 |
| `gate_futures` | `11-25` | `deferred` | **仅诊断 / 暂缓** | `3,239 / 17,482` | `2.75%` | 5 | 2 | `4.2 / 242.4` | `99.71%` | `20.5%` | `3.2%*` (`6.2%` / `0%`) | 同上（`20.5%` 窗口暴露 + 5 缺口） |
| `gate_futures` | `11-26` | `deferred` | **仅诊断 / 暂缓** | `4,203 / 7,291` | `2.45%` | 10 | 0 | `9.0 / 79.1` | `99.90%` | `4.9%` | `7.9%*` (`11.2%` / `0%`) | 同上（10 次缺口/40 缺失槽位） |
| `gate_futures` | `11-27` | `deferred` | **暂缓/拒绝（现行估计器不可信）** | `7,486 / 13,650` | `6.87%` | 9 | 4 | `3.1 / 496.0` | `99.42%` | `18.4%` | `3.4%*` (`9.1%` / `0%`) | 高积压占比（`6.87%`）+ 9 缺口 + 4 `div>1s` |
| `gate_futures` | `11-28` | `deferred` | **仅诊断候选（Gate 最轻试点日）** | `1,650 / 4,244` | `1.58%` | **0** | 2 | `1.0 / 26.7` | `99.97%` | `8.0%` | `3.0%*` (`8.1%` / `0%`) | Gate 唯一 0 ID 缺口日，可作 C2 试点对照 |
| `gate_futures` | `11-29` | `deferred` | **暂缓/拒绝（现行估计器不可信）** | `42,737 / 50,635` | `10.90%` | **143** | 5 | `1.0 / 449.6` | `99.48%` | `22.4%` | `7.4%*` (**`59.8%`** / **`25.6%`**) | 重度积压（`10.9%`）+ 143 缺口 + GLFT 爆表 |

> `*` Gate 列显示 `active_backlog` 活跃积压期误差统计；完整全 8 区间统计见 `glft_intensity_contamination_abc.csv`。

![BBO/L2 >=1s 偏离取证散点与 14 候选市场日准入分层矩阵](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/figures/fig4_bbo_l2_and_14day_admission_matrix.png)

---

## 八、归档产物清单与下一阶段审批请示

本阶段全部结构化产物与图表均已归档于 `reports/cross_exchange_6_2/data_admission/`：
- [`CROSS_EXCHANGE_6_2_PHASE1_ADMISSION_REPORT.md`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/CROSS_EXCHANGE_6_2_PHASE1_ADMISSION_REPORT.md)：本专项诊断主报告
- [`reuse_and_gap_inventory.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/reuse_and_gap_inventory.csv)：已有成果复用与新增扫描成本清单
- [`three_exchange_btc_specs_and_order_size.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/three_exchange_btc_specs_and_order_size.csv)：三所 BTC 合约规格与 80 USDT 目标下单量换算表
- [`gate_btc_backlog_daily_summary.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/gate_btc_backlog_daily_summary.csv) & [`gate_btc_backlog_episodes_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/gate_btc_backlog_episodes_7day.csv)：Gate BTC 7 日及 225 段积压片段与 ID 缺口联动表
- [`glft_intensity_contamination_abc.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/glft_intensity_contamination_abc.csv) & [`glft_jump_distributions_abc.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/glft_jump_distributions_abc.csv)：Gate & Bitget 7 日 × 6 路径 × 8 状态 GLFT 污染与跳动分布完整表
- [`bitget_btc_rpi_and_wire_audit_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bitget_btc_rpi_and_wire_audit_7day.csv) & [`bitget_btc_network_episodes_7day.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bitget_btc_network_episodes_7day.csv)：Bitget BTC RPI 四态、协议行审计与 380 段多频道突发明细
- [`bbo_l2_divergence_gt1s_episodes.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/bbo_l2_divergence_gt1s_episodes.csv)：Gate（22/22）与 Bitget（4/4）零截断 BBO/L2 `≥1s` 偏离逐段取证表
- [`candidate_14_market_days_admission.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/candidate_14_market_days_admission.csv) & [`phase1_master_summary.json`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/phase1_master_summary.json)：14 候选市场日准入评估总表与汇总 JSON
- `figures/`：4 张出版级诊断图（均经逐图视觉验收）

**等待审批事项（暂停不启动第二阶段）**：
1. 验收本第一阶段诊断结论及 14 个候选市场日分层评估；
2. 审批是否优先启动 **Bitget BTC 独立版本转换器（`books50` 快照转增量差分 + `books1` 零量护栏 + 独立 `cache_key`，零改动既有冻结核 `c7b01b52...`）** 及基于 `2026-11-28` 单日验收的 Bitget 7 日缓存转换与正式策略回测；
3. 明确 **Gate BTC** 处置路线：维持暂缓正式准入，或在论文中作为交易所推送积压反例/后续可选 C2 因果重归档稳健性试点。
