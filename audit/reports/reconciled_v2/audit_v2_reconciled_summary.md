# 统一数据源审计修正汇总报告（2026-11-23 至 2026-11-29 UTC，v2 自动生成）

> 本报告由 `audit/aggregator.py` 严格依据 `audit_v2_reconciled_summary_source.json` 自动渲染生成，禁止手动修改数值；不修改正式样本准入门禁。

## 1. 基础扫描与修正概览

- 权威原始审计 JSON：`28` / `28` 个交易所日（`2688` 分区，`1,697,535,194` 行）。
- 区间重叠去重：旧汇总中 `126` / `126` 个市场日存在跨频道/跨类别区间重叠重复计数，累计消除重叠时长 `439816.0964 ms`。
- 计划轮换事件修正：重分类部署版采集器（`78f7a69a`）中 `70` 条 `STANDBY_DISCONNECT`（`cmd_reconnect: planned_rotation` / `planned_standby_rotation`）为计划事件；修正后总计划切换 `61`、计划备连断开 `70`、非计划切换 `54`、非计划备连断开 `82`。
- 旧报告 vs 旧 CSV 核对：发现 `4` 处数值不一致（见下表）。

## 2. 修正后五类异常分级汇总（126 个目标市场日，仅采集/归档层策略依赖频道并集）

| 异常分级 (`audit_anomaly_class`) | 市场日数 |
|---|---:|
| `confirmed_missing_data` | 0 |
| `dual_conn_outage` | 60 |
| `book_unreconstructable` | 18 |
| `continuity_unverified_unplanned` | 24 |
| `planned_rotation_or_initial_unverified` | 24 |
| `clean_verified` | 0 |

### 2.1 重要口径隔离披露：采集/归档层 `confirmed_missing_data=0` ≠ 交易所成交无缺失

- **旧 28 份 JSON 重分类口径范围**：仅覆盖本地采集器与归档层（`LOCAL_LOSS`、SHA-256/解压/manifest 失败、缺失分区、冲突重复成交），不包含交易所 WS 上游成交漏推检测。
- **独立 Gate 官方成交 REST 核验结果**（来源：`origin/audit/gate-official-trades-20261201:reports/gate_official_trade_crosscheck_v2_20261201.json`）：样本核验 `13/13` 通过；在 `10` 个双边界确认的 ID 跳号窗口中，已证实本地缺失 `719` 笔官方真实成交（分布在 `4` 个 `ETH_USDT` 窗口：`256+74+96+293` 笔）。
- **禁止误读声明**：旧 28 份审计 JSON 重分类得到的 confirmed_missing_data=0 仅代表本地采集器/归档层未发生 LOCAL_LOSS、SHA-256/解压/manifest 损坏或分区缺失，绝不代表交易所成交无真实缺失；独立 Gate 官方 REST 成交核验已证实 10 个双边界 ID 跳号窗口中存在 719 笔真实成交缺失（4 个 ETH_USDT 多笔缺口：256+74+96+293 笔）。两类口径必须分开披露。

## 3. Gate BTC 逐日修正对比（严格并集去重 + 五类分离，采集/归档层）

| UTC日期 | 异常分级 | 采集层漏采(ms) | 双连中断(ms) | 盘口不可重建(ms) | 非计划连续未验(ms) | 日初未验(ms) | 计划轮换(ms) | 总不可用并集(ms) | 消除重叠(ms) | 全天覆盖率 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-11-23 | `continuity_unverified_unplanned` | 0.0000 | 0.0000 | 0.0000 | 0.5689 | 414.1874 | 422.8383 | 834.8903 | 72.6522 | 0.99999034 |
| 2026-11-24 | `planned_rotation_or_initial_unverified` | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 420.3114 | 53.3718 | 464.9036 | 50.5969 | 0.99999462 |
| 2026-11-25 | `dual_conn_outage` | 0.0000 | 2217.4312 | 0.0000 | 32.9277 | 420.7695 | 487.8733 | 3150.6479 | 383.9883 | 0.99996353 |
| 2026-11-26 | `dual_conn_outage` | 0.0000 | 1420.6075 | 46.9142 | 2156.5297 | 426.9489 | 138.4126 | 4127.0103 | 396.9341 | 0.99995223 |
| 2026-11-27 | `book_unreconstructable` | 0.0000 | 0.0000 | 5.5871 | 523.8029 | 421.2550 | 574.6051 | 1510.5927 | 170.4427 | 0.99998252 |
| 2026-11-28 | `planned_rotation_or_initial_unverified` | 0.0000 | 0.0000 | 0.0000 | 0.0000 | 421.9555 | 377.4281 | 789.5093 | 81.8319 | 0.99999086 |
| 2026-11-29 | `continuity_unverified_unplanned` | 0.0000 | 0.0000 | 0.0000 | 1.0377 | 425.0984 | 634.5264 | 1047.3673 | 80.8580 | 0.99998788 |

## 4. 底层 28 份 JSON 透出关键指标汇总（此前未完整透出项）

| 指标 | 七天四所合计 |
|---|---:|
| `bbo_seq_regressions` | 6 |
| `bbo_crossed` | 0 |
| `bbo_invalid_px_qty` | 0 |
| `l2_chain_breaks` | 0 |
| `l2_missing_anchor` | 762643 |
| `l2_crossed` | 0 |
| `l2_non_decimal_size_count` | 0 |
| `trade_valid_count` | 106149399 |
| `trade_rpi_count` | 199423 |
| `trade_bt_count` | 0 |
| `trade_internal_count` | 0 |
| `trade_invalid_count` | 0 |
| `trade_dup_handover` | 2713 |
| `trade_dup_same_conn` | 0 |
| `trade_dup_other_conn_late` | 0 |
| `trade_dup_conflict` | 0 |

## 5. 旧版 Markdown 报告 vs CSV 数值差异清查记录

| 表 | UTC日期 | 字段 | 旧 MD 数值 | 旧 CSV 数值 |
|---|---|---|---:|---:|
| Gate BTC eligibility | 2026-11-25 | `strategy_unplanned_unverified_ms` | 4.9182 | 32.9277 |
| Gate BTC eligibility | 2026-11-26 | `strategy_unplanned_unverified_ms` | 556.835 | 2425.3535 |
| Gate BTC eligibility | 2026-11-27 | `strategy_unplanned_unverified_ms` | 523.7023 | 548.6693 |
| Gate BTC eligibility | 2026-11-29 | `strategy_unplanned_unverified_ms` | 0.4832 | 1.0377 |
