# 第 6.2 节第一阶段报告勘误与口径补充（Phase 1 Errata Addendum）

> **说明**：本文件依据第 6.2 节第二阶段指令（第八节）对第一阶段已归档报告 [`CROSS_EXCHANGE_6_2_PHASE1_ADMISSION_REPORT.md`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/CROSS_EXCHANGE_6_2_PHASE1_ADMISSION_REPORT.md) 作四项正式勘误与口径澄清。保留原第一阶段归档文件不变，以本勘误补充文件作为正式对照依据。

---

## 勘误 #1：Bitget BTC `isRPI` 原始扫描计数与去重后有效成交数区分

- **原第一阶段表述差异**：在第一阶段汇总表中，`bitget_btc_rpi_and_wire_audit_7day.csv` 同时保留了统一审计去重后的 `btc_valid_trades`（7 日合计 **`9,298,307`** 笔）与单遍原始流解析的 `scan_isRPI_explicit_false`（7 日合计 **`9,299,048`** 条）。二者相差 **`741`** 条，源自连接切主/重连窗口内的重复推送副本（去重前原始扫描记录数 vs 按 `trade_id` 去重后的唯一有效成交数）。
- **正式更正口径**：
  - 7 日原始扫描 `isRPI == explicit_false` 记录总数为 **`9,299,048`** 条（其中 `2026-11-28` 为 `505,605` 条）；
  - 经 `trade_id` 去重后的 7 日唯一有效成交总数为 **`9,298,307`** 笔（其中 `2026-11-28` 为 `505,453` 笔，去重副本 `152` 条）；
  - 逐日差值：`11-23` (`63`)、`11-24` (`320`)、`11-25` (`29`)、`11-26` (`2`)、`11-27` (`0`)、`11-28` (`152`)、`11-29` (`175`)，合计 `741` 条重复副本；
  - 无论去重前后，`explicit_true = 0`、`absent = 0`、`invalid_value = 0` 结论均完全成立。

---

## 勘误 #2：隔离有效覆盖率由粗略累加估算升级为严格区间并集计算

- **原第一阶段局限**：`candidate_14_market_days_admission.csv` 中 `eff_cov_meta_plus_burst_iso` 采用 META 隔离时长与多频道突发时长的简单相加以做保守上界估算，未对重叠区间求并集。
- **正式更正口径**：第二阶段及后续全部正式报告严格采用**排序不交区间并集（`merge_disjoint_intervals` / `compute_union_coverage_stats`）**计算总隔离时长与有效覆盖率，且明确区分：
  - **A 类（严格因果执行隔离窗口）**：仅依据策略当时可观测信息触发，供交易引擎执行；
  - **B 类（事后评价有效性窗口）**：含事后审计回溯起点、策略依赖频道断档及异常偏离的并集，仅用于 Markout 与微观结构指标有效性筛选。

---

## 勘误 #3：快照差分（Snapshot-to-Delta Diff）的队列连续性表述修正

- **原第一阶段表述过强之处**：第一阶段第六节将 `books50` 快照转增量差分表述为“完整保持队列连续性”。
- **正式更正口径**：将快照差分的队列连续性界定为**待真实 `hftbacktest==2.4.4` 回放验证的工程目标**，而非先验成立的假设。尤其针对 50 档有限可见深度边界：
  - 经逐行核查 `hftbacktest==2.4.4` Rust 源码（`queue.rs` 与 `nopartialfillexchange.rs`），当价位退出 50 档可见范围而输出 `qty=0.0` 的 `DEPTH_EVENT` 时，`ProbQueueModel::depth` 会将挂在该价位上的未成交订单 `front_q_qty` 截断为 `0.0`，若该价位随后重新进入可见范围，队列位置将留在队首；
  - 因此必须通过真实 `hftbacktest` 队列单元测试及 §10.3 有限深度边界专项实证统计（挂单触及 50 档边界次数、位于 50 档外时长、重入队列状态及受影响成交笔数与名义额）逐日核验是否存在实质性撮合偏差。

---

## 勘误 #4：三所合约规格换算表参考价格口径澄清

- **原第一阶段做法**：第一阶段 [`three_exchange_btc_specs_and_order_size.csv`](file:///home/antigravity/Huhabubu/mm/reports/cross_exchange_6_2/data_admission/three_exchange_btc_specs_and_order_size.csv) 在未转换 Bitget/Gate 缓存前，统一借用 Bybit 当日盘前中间价作为共同参考价格估算三所 80 USDT 目标下单量。
- **正式更正口径**：共同参考价格仅用于第一阶段跨所合约粒度（步长差异 `+30%`）的横向对比示意；第二阶段及后续所有正式回测严格按照各做市市场**当日自身实际盘前 600s L1 中间价中位数**与实时 REST 合约规格换算实际下单数量 `order_qty` 与代码风险厌恶系数 `gamma_code`（绝不借用 Bybit 盘前中间价，也不硬编码固定值）。
