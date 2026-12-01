# Phase 2 真实行情小样本验收与审计逻辑修复报告

> **状态声明**：本报告归档独立审计分支 `audit/unified-incremental-audit` 的 Phase 2 四家交易所真实行情小样本验收及 8 项审计逻辑修复结果。**尚未启动七天全量扫描**（等待独立代码审查）；Gate Trade 专项排查继续暂缓；未修改任何正式说明文档（`docs/`、`README.md`、`AGENTS.md`）、未修改生产采集/转换/回测代码、未调整正式样本准入门禁、未触碰 `2026-11-30` 独立留出日。

---

## 1. 验收运行溯源与资源消耗统计

| 项目 | 实测值 / 版本 |
|---|---|
| 独立审计分支 | `audit/unified-incremental-audit` |
| 验收代码提交 (`git_sha`) | `fb01c11c`（含 `41ddfe95`、`2d1ffcaf`、`7888fa54`） |
| 隔离 GitHub Actions 验收运行 | Run [`46645758104`](https://github.com/Huhabubu/mm/actions/runs/46645758104)（`ubuntu-24.04`，Python 3.12，`orjson==3.13.0`，`zstandard==0.25.0`） |
| 冻结 Collector 版本与配置 | `78f7a69ac070cdb1d823e93a871b0801c4a1e3b7` / `collector/specs/config.trial_15m.json` / `run_id=trial15_20261122T0745Z` |
| 归档访问权限 | 只读 Google Drive（`qa:`，`scope=drive.readonly`），三方校验（`archive_manifest_index.json` + `.manifest.json` + SHA-256） |
| 留出日保护 | `2026-11-30` 及之后日期在 `audit/runner.py` 硬拦截（单测已验证） |
| **总墙钟耗时** | **`233.024 s`（3m53s）**（含索引发现 `2.760 s`、批量元数据拉取、9 分区下载、四所旧版等价复核、真实 2 分区断点续跑与规格比对） |
| **内存峰值（Peak RSS）** | **`154.6 MB`** |
| **原始行情下载量** | **`250.705 MiB`**（`262,883,761 bytes`，9 个唯一 15 分钟 `.tsv.zst` + `.manifest.json` 分区） |
| **元数据与合约规格下载量** | **`82.766 MiB`**（`86,786,363 bytes`，单次批量 `rclone copy` 拉取 `meta/chrony` + `meta/specs`） |
| **唯一扫描总行数** | **`5,283,828` 行** |
| **远端重复下载次数 (`duplicate_remote_downloads`)** | **`0`** |
| **统一扫描重复扫描分区次数 (`duplicate_partition_scans`)** | **`0`** |
| 敏感信息与受限数据扫描 | `scan_outputs_for_secrets` 零命中；每个 `.tsv.zst` 扫描后立即删除，仓库仅归档脱敏汇总 JSON/CSV/MD |

---

## 2. 四家交易所真实行情小样本验收明细（Run `46645758104`）

### 2.1 Suite A：四所并发正常锚定窗口（`2026-11-28T12:00Z`，含 12:00Z 计划轮换与全币种快照）

| 交易所 | 行数 | 压缩体积 (MB) | 新统一扫描 (s) | 旧扫描对照 (s) | 新旧指标差异 | JSON 解析错误 | BTC BBO vs L2 精确匹配 / 节拍容差匹配 | BTC 中间价差 p99 (bps) | BTC 持续偏离>1s / 鬼影交叉 | 计划事件分类 (`switch_boundary`) |
|---|---:|---:|---:|---:|---:|---:|---|---:|---|---|
| `binance_futures` | 950,211 | 42.93 | 12.41 | 6.59 | **0** | 0 | `100.00%` / `100.00%` | `0.0000` | `0` / `0` | 计划切换 `2`、计划备连断开 `2`、计划深度不可用 `6`（非计划 `0`） |
| `gate_futures` | 218,495 | 10.39 | 3.87 | 2.08 | **0** | 0 | `99.19%` / `99.29%` | `0.0100` | `0` / `0`（ETH/SOL 各 1 次 `319.5ms` 短暂交叉） | 计划切换 `1`、计划备连断开 `1`、计划深度不可用 `6`（非计划 `0`） |
| `bybit_linear` | 256,435 | 15.94 | 5.14 | 2.88 | **0** | 0 | `98.58%` / `98.64%` | `0.1050` | `0` / `0` | 计划切换 `1`、计划备连断开 `1`、计划深度不可用 `6`（非计划 `0`） |
| `bitget_v3` | 260,887 | 15.01 | 12.46 | 10.11 | **0** | 0 | `99.93%` / `99.94%` | `0.0099` | `0` / `0` | 计划切换 `1`、计划备连断开 `1`、计划深度不可用 `6`（非计划 `0`） |

- **协议解析与新旧口径一致性**：四所共 1,686,028 行真实消息，`archive_integrity`、`connection_summary` 与全 6 币种 × (`bbo_quality`, `l2_quality`, `trade_quality`, `volatility_1s`, `strategy_coverage`, `channels.*`) 与旧版 `ExchangeDayAuditor` 达到 **`0` 差异**。
- **跨所 1 秒中间价同步对齐（`2026-11-28T12:00Z`）**：18 个（做市所 × 币种）组合均准确对齐 `899 / 900` 秒，所有组合 `unit_scale_ok = True`、`abs_basis_gt_50bps_seconds = 0`，中位基差处于 `-1.51 bps` 至 `+0.24 bps` 区间，1 秒对数收益相关系数 `0.768–0.936`（BTC `0.906–0.918`、ETH `0.926–0.936`），无单位或合约乘数偏差。
- **时间戳拆解（BTC，正常窗）**：
  - Binance：BBO `p50=1.52ms / p99=8.23ms`（`exch_int=0ms`，`net_recv p99=8.23ms`）；L2 `p50=2.44ms / p99=6.04ms`；aggTrade `p50=2.54ms / p99=152.25ms`（`exch_int p99=151.0ms`，符合 100ms 聚合成交推送节奏）。
  - Gate：BBO `p50=6.75ms / p99=13.92ms`；L2 `p50=2.45ms / p99=4.27ms`；Trade `p50=10.83ms / p99=482.67ms`（`exch_int p99=480.0ms`，`net_recv p99=9.50ms`）。
  - Bybit：BBO `p50=5.03ms / p99=29.56ms`；L2 `p50=5.38ms / p99=9.80ms`；Trade `p50=6.57ms / p99=212.84ms`。
  - Bitget：BBO `p50=8.72ms / p99=75.43ms`；L2 `p50=6.63ms / p99=43.60ms`；Trade `p50=15.95ms / p99=104.40ms`。
- **四态特殊成交标记真实线缆验证（需求 6）**：
  - **Gate `is_internal`**：BTC `absent=9,199 / explicit_false=0 / explicit_true=0 / invalid_value=0`；SUI `absent=240 / 0 / 0 / 0`（实证 Gate v4 WS 正常公开成交省略该字段，未与 `explicit_false` 静默合并）。
  - **Bybit `BT` / `RPI`**：BTC `BT explicit_false=19,156 (absent=0, invalid=0)`、`RPI explicit_false=19,156 (absent=0, invalid=0)`；SUI 同为 100% `explicit_false`。
  - **Bitget `isRPI`**：100% 显式给出（`absent=0, invalid_value=0`）：BTC `explicit_false=8,196, explicit_true=0`；SOL `explicit_true=122 (8.98%)`，其中 **`65` 笔（占全部成交 `4.79%`）触及或穿透被动做市盘口（`rpi_touch_or_through_maker_count`）**；SUI `explicit_true=11 (3.57%)`，其中 `7` 笔（`2.27%`）触及或穿透盘口。

### 2.2 Suite B：真实行情 2 分区断点续跑验收（`gate_futures 2026-11-28T12:00Z + 12:15Z`）

- 连续扫描 2 分区（`392,151` 行）与在分区 1 结束处写入检查点（`752.8 KB`）后 `--resume` 续跑分区 2 对比：
  - `resumed_bit_exact = True`（`archive_integrity`、`core_book_integrity`、`anomaly_summary` 及全部 6 个检查模块输出 100% 比特级一致）。
  - `full_duplicate_partition_scans = 0`，`resumed_duplicate_partition_scans = 0`。

### 2.3 Suite C：四家交易所代表性真实异常窗口验收

| 交易所 / 异常窗口 | 场景 | 行数 / 下载 | 统一审计检出实证 | Phase 4 证据落盘 |
|---|---|---:|---|---|
| `binance_futures 2026-11-26T12:00Z` | QA-001 双连中断 + BTC 缺失快照锚点 | 1,712,812 / 67.46 MiB | 扫描至 EOF 无早停；`core_book_integrity.BTC.l2_missing_anchor = 8,812`；捕获 `switch_boundary.unclosed_depth_unavail_meta_timeline`（`899,546.5ms`，根因 `binance depth bridge failed`）与完整 META 时间线；其余 5 币种 BBO vs L2 维持 `100%` 匹配 | `anomaly_index` (1), `rest_trade_samples` (18), `mid_grid`, `day_end_checkpoint` |
| `bybit_linear 2026-11-24T20:45Z` | `Connection reset by peer` 非计划切换 | 332,039 / 21.65 MiB | 准确分类 `unplanned_switch=1`, `depth_unavailable_unplanned=6`；BBO vs L2 交叉核验 `0` 持续偏离>250ms、`0` 鬼影交叉（最大偏离 `20.02ms`），证实切换前后 Bybit L2 盘口未静默漏帧漂移 | `rest_trade_samples` (18), `mid_grid`, `day_end_checkpoint` |
| `bitget_v3 2026-11-25T03:00Z` | 19.3s 延迟尖峰 + 7.2s `books50` 断档 + RPI | 534,219 / 28.23 MiB | 检出全部 6 币种 `7,233.8–7,234.0ms` `long_depth_unavail_meta_timeline`（`post_failover_fresh_anchor`）、BBO/L2/Trade 各 `11` 次延迟尖峰、18 次短暂 BBO vs L2 失步（SUI 最大 `1,046.4ms`）；SOL RPI `241` 笔 (`6.74%`，触碰盘口 `151` 笔)、SUI RPI `35` 笔 (`4.89%`，触碰盘口 `28` 笔)，`invalid_value=0` | `anomaly_index` (57), `rest_trade_samples` (39), `mid_grid`, `day_end_checkpoint` |
| `gate_futures 2026-11-23T14:30Z` | `futures.trades` 34s 积压 + 成交 ID 缺口 | 845,074 / 45.34 MiB | 独立测得成交尖峰峰值 **`34,256.0ms`**（`exch_int=34,230.0ms`, `net_recv=26.017ms`, `dominant=exchange_internal`, 持续 `94,922.4ms`）、BBO 峰值 `5,590.8ms`、L2 峰值 `3,849.5ms`，与既有专项诊断 `gate_trade_latency_diag_2026-11-23.json` 毫秒级完全一致；精准捕获 `2` 处成交 ID 缺口（BTC `892777626->892777628`、ETH `990903609->990903611`），与官方 REST 核验记录一致 | `anomaly_index` (11), `trade_gaps` (2), `rest_trade_samples` (24), `mid_grid`, `day_end_checkpoint` |

### 2.4 Suite D：`2026-11-26T06:09:05Z` 四所同时合约规格变更原始 JSON 逐字段核实

直接对 `qa:meta/specs/` 下 `20261126T000000Z` 与 `20261126T060905Z` 原始 REST JSON 进行 SHA-256 校验与逐字段比对（[`spec_diff.py`](file:///home/antigravity/Huhabubu/mm/audit/spec_diff.py)）：

| 交易所 | 顶层变动字段 | 6 个目标合约任意字段变动 | 6 个目标合约经济字段变动 | 非目标合约变动 | 修正后隔离判定 (`evaluate_spec_change_isolation`) |
|---|---|---:|---:|---|---|
| `binance_futures` | `['serverTime']` | `0` | **`0`** | `0` | **`isolation_required = False`**（仅时间戳刷新） |
| `gate_futures` | `[]` | `6`（仅实时行情/资金费率动态字段：`funding_rate`, `mark_price`, `index_price`, `last_price`, `orderbook_id`, `trade_id`, `position_size` 等） | **`0`** | `1,036` 币种同类动态行情字段 | **`isolation_required = False`**（`order_price_round`/`quanto_multiplier`/`order_size_min`/`maker_fee_rate` 全零变动） |
| `bybit_linear` | `['pages']` | `0` | **`0`** | `0` | **`isolation_required = False`**（仅分页元数据） |
| `bitget_v3` | `['requestTime']` | `0` | **`0`** | `1` 个非目标币种 `fundInterval` | **`isolation_required = False`** |

---

## 3. 八项补充审计逻辑修复验收汇总（复用 28 份历史 JSON + 单遍扫描增强）

| 需求项 | 修复内容与代码位置 | 真实数据 / 28 份 JSON 实证与测试验证 |
|---|---|---|
| 1. 区间重叠去重 | [`aggregator.py`](file:///home/antigravity/Huhabubu/mm/audit/aggregator.py) 使用 `clip_and_merge_intervals` 对各类别分别合并重叠区间，并按所有相关区间并集计算 `total_unavailable_ms_union` | 实证旧版 `market_eligibility.csv` 中 **`126 / 126`** 行均存在重复计数，累计消除重叠时长 **`439,816.0964 ms`**（如 `11-23 Bybit BTC` 计划轮换由 `65.59ms` 修正为 `23.01ms`）；单测 `test_interval_overlap_union_merging_eliminates_double_counting` 通过 |
| 2. 修正异常分类 | [`aggregator.py`](file:///home/antigravity/Huhabubu/mm/audit/aggregator.py) 建立五类分离：`confirmed_missing_data`、`dual_conn_outage`、`book_unreconstructable`、`continuity_unverified`、`planned_rotation`；不再将 `post_failover_fresh_anchor` 短时重抓快照直接判为真实漏采 | 原 `78` 个 `confirmed_real_gap` 清晰拆分为 **`0` `confirmed_missing_data`、`60` `dual_conn_outage`、`18` `book_unreconstructable`**（例如 `11-27 Gate BTC` 的 `5.5871ms` 为 `post_failover_fresh_anchor` 盘口重锚，非真实漏采）；单测通过 |
| 3. 核对 MD/CSV 差异并建统一数据源 | [`aggregator.py`](file:///home/antigravity/Huhabubu/mm/audit/aggregator.py) 产出唯一 JSON 数据源（[`audit_v2_reconciled_summary_source.json`](file:///home/antigravity/Huhabubu/mm/audit/reports/reconciled_v2/audit_v2_reconciled_summary_source.json)），自动渲染 CSV 与 [`audit_v2_reconciled_summary.md`](file:///home/antigravity/Huhabubu/mm/audit/reports/reconciled_v2/audit_v2_reconciled_summary.md) 并内置 `verify_markdown_csv_consistency` | 清查出旧版 `data_audit_report.md` 与 `market_eligibility.csv` 存在 **4 处** Gate BTC `strategy_unplanned_unverified_ms` 不一致（`11-25`: `4.9182` vs `32.9277`；`11-26`: `556.835` vs `2425.3535`；`11-27`: `523.7023` vs `548.6693`；`11-29`: `0.4832` vs `1.0377`）；v2 自动生成报告校验 **`0` 差异**且篡改任意数字即触发报错 |
| 4. 合约规格隔离逻辑 | [`spec_diff.py`](file:///home/antigravity/Huhabubu/mm/audit/spec_diff.py) 新增 `evaluate_spec_change_isolation`：先逐字段核实 6 个目标合约经济字段，再按受影响币种精确界定范围，禁止根据原始哈希变动构造隔离窗 | `2026-11-26T06:09:05Z` 四所真实原始 JSON 均判定 `isolation_required = False`；单测验证非目标变动不隔离、单币种 `tickSize` 变动仅隔离该币种 |
| 5. 透出底层 28 JSON 隐藏指标 | [`aggregator.py`](file:///home/antigravity/Huhabubu/mm/audit/aggregator.py) 产出 [`audit_v2_hidden_metrics.csv`](file:///home/antigravity/Huhabubu/mm/audit/reports/reconciled_v2/audit_v2_hidden_metrics.csv) 并在自动 MD 中透出全量统计 | 完整透出：`bbo_seq_regressions = 6`（`11-23 Binance` 全部 6 币种各 1 次）、`l2_missing_anchor = 762,643`、`trade_rpi_count = 199,423`、`trade_bt_count = 0`、`trade_internal_count = 0`、`trade_invalid_count = 0`、`trade_dup_handover = 2,713`、`trade_dup_same_conn = 0`、`trade_dup_other_conn_late = 0`、`trade_dup_conflict = 0` |
| 6. 四态特殊成交标记 | [`shared_state.py`](file:///home/antigravity/Huhabubu/mm/audit/shared_state.py) + [`stream_reader.py`](file:///home/antigravity/Huhabubu/mm/audit/stream_reader.py) + [`trade_integrity.py`](file:///home/antigravity/Huhabubu/mm/audit/checks/trade_integrity.py) 严格区分 `absent`、`explicit_false`、`explicit_true`、`invalid_value` 并附官方协议默认语义，非法值写入异常索引 | 已在单测验证三所全部 4 态及非法值告警，并在 Run `46645758104` 真实数据上验证 Gate `is_internal`（100% `absent`）、Bybit `BT/RPI`（100% `explicit_false`）、Bitget `isRPI`（100% 显式真/假，0 非法值） |
| 7. 部署采集器计划轮换分类 | 核对 `78f7a69a:collector/src/causal_selector.rs`，在 [`shared_state.py`](file:///home/antigravity/Huhabubu/mm/audit/shared_state.py) 实现 `classify_collector_planned_event` 覆盖 `SWITCH(planned_rotation)`、`DEPTH_UNAVAILABLE(planned=true/planned_rotation/planned_depth_refresh)`、`STANDBY_DISCONNECT(cmd_reconnect: planned_rotation / planned_standby_rotation)`、`ROTATION_DEFERRED` | 在 28 份历史 JSON 中识别并重分类 **`70` 条**原被硬编码为 `planned=False` 的计划备连断开事件（`61` 条 `cmd_reconnect: planned_rotation` + `9` 条 `cmd_reconnect: planned_standby_rotation`）；真实样本 Suite A 四所计划轮换分类零误报，单测全覆盖 |
| 8. 数据访问成本控制 | 需求 1/2/3/5/7 在 28 份既有 JSON 上零重扫完成；需求 6 及 D03–D08 增量原始检查已统一并入单遍流式扫描器 | 零重复扫描既有 16.98 亿行；真实小样本验收 `duplicate_remote_downloads = 0`、`duplicate_partition_scans = 0` |

---

## 4. 全量扫描纳入状态与检查项清单（已实现 / 已验证 / 尚未解决）

### 4.1 确认已全部纳入统一单遍扫描流程的原始行情检查与 Phase 4 证据
以下全部依赖原始 `.tsv.zst` 的检查均在 [`UnifiedStreamReader`](file:///home/antigravity/Huhabubu/mm/audit/stream_reader.py) 单遍解码中共享同一份盘口与成交状态执行，且每个 `(exchange, date_utc)` 自动输出后续 Phase 4 官方交叉核验所需的 5 类脱敏证据：
- 统一扫描检查模块：`base_parity`（可选对比）、`cross_channel`（节拍补偿 BBO vs L2 + 成交价 vs 盘口 + 延迟成交历史 BBO 回溯）、`trade_integrity`（成交 ID 连续性与缺口定位、去重冲突、四态特殊成交标记、Bitget RPI 触碰/穿透盘口虚高评估、REST 核验样本采集）、`timestamp_decomp`（`exch_internal_lag` vs `net_recv_lag` vs `total_lat` 及 ≥1s 尖峰归因）、`switch_boundary`（三频道切换窗毫秒画像、跨日 `rx_seq` + 盘口拼接校验、长时断锚 META 时间线、部署采集器计划事件分类）、`price_grid`（1 秒中间价网格，屏蔽 Chrony 未认证与规格隔离区间）+ 常驻 `core_stream` 盘口合法性及 JSON 坏行隔离。
- Phase 4 落盘证据（均已在 Run `46645758104` 真实样本验收中验证非空且格式合法）：
  1. `anomaly_index_<exchange>_<date>.jsonl`（统一异常索引）
  2. `trade_gaps_<exchange>_<date>.jsonl`（含左右边界 ID、时间戳、价格、数量、连接状态）
  3. `rest_trade_samples_<exchange>_<date>.jsonl`（`control` / `delayed` / `rpi` 抽样）
  4. `mid_grid_<exchange>_<date>.json.gz`（供 [`cross_exchange_align.py`](file:///home/antigravity/Huhabubu/mm/audit/cross_exchange_align.py) 做 7 天全量跨所 1s 对齐）
  5. `day_end_checkpoint_<exchange>_<date>.json.gz`（供跨日 `11-23->11-24`、`11-24->11-25` 盘口与 `rx_seq` 拼接验证）

### 4.2 项目状态总览

| 状态分类 | 具体项目 | 证据来源 |
|---|---|---|
| **已实现且通过真实数据验证** | 统一流式架构、有界有序预取、断点续跑（真实 2 分区比特一致）、四所协议解析与新旧 0 差异对齐、节拍补偿 BBO vs L2 与成交 vs 盘口（含 Bybit 静默漏帧与 Bitget 异常窗验证）、四态特殊成交标记（Gate/Bybit/Bitget 实测）、Bitget RPI 触碰/穿透盘口量化、时间戳三段拆解（复现 Gate `34,256.0ms` 峰值）、`2026-11-26 06:09:05Z` 四所合约规格原始 JSON 核实（全零目标经济字段变动）、跨所 1s 中间价对齐（`2026-11-28T12:00Z` 899s 全对齐）、28 份历史 JSON 重叠去重/五类异常分离/MD-CSV 一致性自动生成/隐藏指标透出/70 条计划备连断开重分类、27 项单元与异常测试全部通过 | Run [`46645758104`](https://github.com/Huhabubu/mm/actions/runs/46645758104)、[`phase2_real_sample_acceptance.json`](file:///home/antigravity/Huhabubu/mm/audit/reports/phase2_real_sample_acceptance.json)、[`audit_v2_reconciled_summary.md`](file:///home/antigravity/Huhabubu/mm/audit/reports/reconciled_v2/audit_v2_reconciled_summary.md) |
| **已实现并通过合成测试，待全量扫描实跑验证** | 1. 7 天全量（2,688 分区）增量单遍扫描（含全 7 天 BBO vs L2、全 7 天四态标记统计、全 7 天跨所 1s 中间价对齐、全 7 天计划/非计划切换窗分布）；<br>2. 跨自然日 12 小时真实拼接验证（`Binance 11-23 -> 11-24` 与 `Bybit 11-24 -> 11-25` 的 `00:00–12:00Z` 锚定盘口拼接与首快照 top-1/5/10 逐档比对，依赖前一日完整扫描生成的 `day_end_checkpoint`） | 逻辑与单元测试已就绪（[`test_unified_audit.py`](file:///home/antigravity/Huhabubu/mm/audit/tests/test_unified_audit.py)）；**按要求暂未启动七天全量扫描，等待独立代码审查** |
| **尚未解决 / 按纪律暂缓或超出本阶段边界** | 1. **Phase 4 外部官方 REST 批量交叉核验**：待 7 天全量扫描生成完整 `trade_gaps_*.jsonl` 与 `rest_trade_samples_*.jsonl` 后定向拉取官方数据对照；<br>2. **Gate Trade 专项深挖**：按用户指令继续暂缓（已复用既有 `11-23/11-29` 诊断与 `gate_official_trade_crosscheck_v2_20261201.json` 结论）；<br>3. **`2026-11-30` 独立留出日审计**：按实验纪律严禁提前触碰；<br>4. **回测辅助数据边界**：资金费率历史序列、标记价格与实际 VIP 手续费档位不在当前原始 WS 行情审计归档覆盖内，后续回测阶段需单独补充来源核验；<br>5. **正式样本准入门禁制定**：按要求暂不修改正式准入规则，待全量审计得出最终可信质量结果后再按目标所/币种/日期及实际依赖频道单独制定 | 明确证据边界，不伪造确定性 |
