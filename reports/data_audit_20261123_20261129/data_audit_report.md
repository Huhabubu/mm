# 七天全市场原始数据独立审计报告（2026-11-23 至 2026-11-29 UTC）

> **当前阶段说明（成果归档与暂停交接）**：本报告归档 2026-11-23 至 2026-11-29（UTC）全市场原始数据的独立 EOF 审计结果、全部 28 份独立原始审计 JSON（及 3 份已被 v19 取代的 v18 首日副本）、完整异常披露以及 Actions Run `46578194621` 失败核实结果。本轮**不启动新的 Kaggle 任务、不修改质检逻辑、不放宽样本准入规则、不继续缓存转换、不运行任何策略回测**。所有未经过异常专项复核与人工审批的日期，均**不得**标记为已批准的正式研究样本。

---

## 1. 审计范围、版本绑定与独立原始审计批次溯源

- **数据窗口（UTC）**：`[2026-11-23 00:00:00 UTC, 2026-11-30 00:00:00 UTC)`（严格排除 2026-11-30 独立留出样本及 12 月 1 日及之后数据）。
- **覆盖范围**：四家交易所（`binance_futures`、`gate_futures`、`bybit_linear`、`bitget_v3`）× 六种 USDT 永续合约（`BTC, ETH, SOL, XRP, DOGE, SUI`）× 三频道（BBO、L2、Trade）= `24` 个市场、`168` 个市场日、`504` 个频道日。
- **独立原始扫描完成度**：`28 / 28` 个交易所日、`2,688 / 2,688` 个 15 分钟 `.tsv.zst` 归档分区，总压缩体量 `75.077 GiB`，流式扫描至 EOF 总行数 `1,697,535,194` 行。
- **生产 QA 快照绑定**：`origin/tokyo-l2-qa-state @ cb953c92a90bf277dad3d4ea08620dcbd58a89d4`；`origin/main @ 2b2cd1045629d63c56174a24653c2437e8001794`；协议规则摘要 `9e9dfb0f32482e3d0cc93fb66a05ff08963aed0f9d3d06ba889554f3bd1f9274`（`672 / 672` 协议窗口全部匹配）。
- **固定 Collector 与最新生产代码语义差异核查（`78f7a69ac070` vs `2e97490c`）**：
  - `collector/specs/`：零改动。
  - `collector/python/qa_convert.py`：仅新增 Binance `aggTrade` 的 `seen_agg_trade_ids` 去重（不影响 `bookTicker` 或目标所 L2/BBO/Trade 转换）。
  - `collector/python/hourly_incremental_qa.py`：新增 Bitget `books50` 计划轮换快照恢复判定、memoization 重验开关与 `--exit-zero-on-clean-execution`，但 **`len(problems) >= 20` 提前 `break` 缺陷在 `2e97490c` 仍未修复**。
  - 结论：未擅自升级固定 `COLLECTOR_SHA = 78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`。

### 1.1 全部 28 份独立原始审计 JSON 批次溯源（含重复审计版本区分）

全部 28 份权威原始审计 JSON 归档于 `reports/data_audit_20261123_20261129/raw_audits/`，逐文件 SHA-256、字节数与来源记录见 `reports/data_audit_20261123_20261129/raw_audit_provenance.json`。对于首日（2026-11-23）存在重复审计的非 Binance 三所文件，已明确区分版本：v18 原始产物保留于 `raw_audits_superseded_v18/` 并标注 `superseded_by_v19`，**未参与**任何 CSV 汇总；v19 产物作为权威版本归档于 `raw_audits/`。

| 批次 | Kaggle 版本 | 提交/拉取 Actions Run ID | 代码提交 (`git_sha`) | Collector SHA | Bundle SHA-256（前16位） | 扫描范围 | 耗时(s) | 权威归档状态 |
|---|---|---|---|---|---|---|---:|---|
| Batch 1 | `asgx1224/tokyo-l2-glft` **v18** | 提交 `46464094892` / 拉取 `46497716347` | `4f8c4e42a4b7` | `78f7a69ac070` | `57ecdf5f0fa111cb` | 2026-11-23 四所（384 分区） | 23,198.5 | **仅 `audit_binance_futures_2026-11-23.json` 为权威版**（聚合器已剔除 v18 遗留的 60s 周期 spec 轮询伪事件）；同日非 Binance 三所已被 v19 取代并隔离归档于 `raw_audits_superseded_v18/` |
| Batch 2 | `asgx1224/tokyo-l2-glft` **v19** | `46534586176` | `85a5a9844a3f` | `78f7a69ac070` | `7a38f4f5c2e6b600` | 2026-11-23..29 Gate/Bybit/Bitget（21 交易所日，2,016 分区） | 9,856.6 | **全部 21 份为权威版**（已修复 Gate `quanto_multiplier` / `contract_value` 乘数与 `spec_change_events` 过滤，取代 v18 首日非 Binance 3 份） |
| Batch 3 | `asgx1224/tokyo-l2-glft` **v20** | `46557878702` | `593812407f86` | `78f7a69ac070` | `aff0af3afa194b01` | 2026-11-24..26 Binance（3 交易所日，288 分区） | 5,477.3 | **全部 3 份为权威版** |
| Batch 4 | `asgx1224/tokyo-l2-glft` **v21** | `46569714007` | `be9d0113613e` | `78f7a69ac070` | `377fc2a550c3e208` | 2026-11-27..29 Binance（3 交易所日，288 分区） | 3,733.3 | **全部 3 份为权威版** |

---

## 2. `hourly_incremental_qa.py` 提前退出缺陷独立复核（QA-001）

在全部 `2,688` 份生产逐文件 QA 报告中，命中 `len(problems) >= 20` 或 manifest 计数差异的疑似早停分区共 `1` 个：

- **受影响分区**：`binance_futures` `2026-11-26T12:00Z`（压缩大小 `70,734,520 bytes`）。
- **生产 QA 旧报告误报**：`problems = 37`、`data_records = 7,289`、`tail_gap = 896.895767s` 及 manifest 计数不匹配。
- **独立全 EOF 扫描复核结果**（Batch 3 / v20 / `audit_binance_futures_2026-11-26.json`）：
  - `sha256_ok = True`、`decompress_ok = True`、`data_lines = 1,712,789`、`meta_lines = 23`、`first_rx_seq = 761,072,343`、`last_rx_seq = 762,785,154`、`tail_gap_ms = 1.494 ms`、`manifest_mismatches = []`。
- **结论区分**：
  1. 生产报告中的「896.9s 尾部缺失」与「manifest 计数不符」**确认为 `hourly_incremental_qa.py` 提前退出缺陷导致的误报**；文件本身完整覆盖至 12:15 UTC。
  2. 但该窗内部**确实发生了真实双连中断与盘口恢复失败**：`12:00:00.452016388Z -> 12:00:01.166694670Z`（`714.678 ms`，`binance depth bridge failed: U=12247739057975 > snapshot S=12247739001781`），且 `BTC` 在该次中断后直至当日结束未能再收到有效快照锚点（详见第 4.4.3 节）。

---

## 3. 全市场基础完整性与连接汇总（全部 28 个交易所日）

基础完整性全量汇总（全部 168 市场日 / 504 频道日）：

- 分区完整度：`2,688 / 2,688`（`100%`）；SHA-256 失败：`0`；解压失败：`0`；manifest 计数/序列不匹配：`0`。
- 序列号与本地时钟：`rx_seq` 逆序 `0`、重复 `0`、跨窗断裂 `0`；单调时钟回退 `0`；窗口外时间戳 `0`；本地丢包（`local_loss_events`）`0`；Chrony 时钟偏差认证 `28 / 28` 全部通过（日最大误差均 `<= 0.17 ms`）。
- 盘口与成交基础校验：非法价格/数量 `0`；BBO 买卖交叉 `0`；L2 买卖交叉 `0`；非十进制数量 `0`；L2 增量链条断裂（`l2_chain_breaks`）`0`；同连接重复成交 `0`；成交冲突 `0`；无效时间戳 `0`；**负延迟消息总数 `0`（504 频道日全为零）**。
- **已检出的非零盘口锚点异常（`l2_missing_anchor`）**：共 `3` 个市场日、累计 `762,643` 条无锚点增量（均为 Binance）：
  - `2026-11-25` `binance_futures` `BTC`：`43,249` 条
  - `2026-11-26` `binance_futures` `SOL`：`295,892` 条
  - `2026-11-26` `binance_futures` `BTC`：`423,502` 条

| UTC日期 | 交易所 | 分区数 | 压缩(GiB) | 总行数 | SHA256异常 | 切换(计划/非计划) | 双连中断次数 | 本地丢包 | Chrony认证 |
|---|---|---:|---:|---:|---:|---|---:|---:|---|
| 2026-11-23 | `binance_futures` | 96/96 | 7.54 | 199,762,247 | 0 | 6 (4/2) | 0 | 0 | True |
| 2026-11-23 | `gate_futures` | 96/96 | 1.57 | 33,168,346 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-23 | `bybit_linear` | 96/96 | 2.24 | 33,606,182 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-23 | `bitget_v3` | 96/96 | 2.23 | 44,577,308 | 0 | 15 (1/14) | 3 | 0 | True |
| 2026-11-24 | `binance_futures` | 96/96 | 7.45 | 197,807,637 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-24 | `gate_futures` | 96/96 | 1.52 | 31,825,273 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-24 | `bybit_linear` | 96/96 | 2.13 | 32,556,776 | 0 | 3 (2/1) | 0 | 0 | True |
| 2026-11-24 | `bitget_v3` | 96/96 | 2.10 | 41,512,248 | 0 | 9 (2/7) | 0 | 0 | True |
| 2026-11-25 | `binance_futures` | 96/96 | 8.36 | 223,470,370 | 0 | 4 (4/0) | 1 | 0 | True |
| 2026-11-25 | `gate_futures` | 96/96 | 1.65 | 34,335,875 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-25 | `bybit_linear` | 96/96 | 2.35 | 34,761,506 | 0 | 1 (1/0) | 0 | 0 | True |
| 2026-11-25 | `bitget_v3` | 96/96 | 2.19 | 43,263,598 | 0 | 4 (0/4) | 1 | 0 | True |
| 2026-11-26 | `binance_futures` | 96/96 | 4.55 | 114,146,409 | 0 | 4 (4/0) | 2 | 0 | True |
| 2026-11-26 | `gate_futures` | 96/96 | 1.03 | 23,032,603 | 0 | 6 (1/5) | 0 | 0 | True |
| 2026-11-26 | `bybit_linear` | 96/96 | 1.46 | 24,713,624 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-26 | `bitget_v3` | 96/96 | 1.60 | 30,453,233 | 0 | 3 (2/1) | 0 | 0 | True |
| 2026-11-27 | `binance_futures` | 96/96 | 5.67 | 145,715,375 | 0 | 4 (4/0) | 0 | 0 | True |
| 2026-11-27 | `gate_futures` | 96/96 | 1.24 | 26,972,761 | 0 | 4 (2/2) | 0 | 0 | True |
| 2026-11-27 | `bybit_linear` | 96/96 | 1.84 | 29,143,391 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-27 | `bitget_v3` | 96/96 | 1.68 | 32,889,915 | 0 | 4 (1/3) | 1 | 0 | True |
| 2026-11-28 | `binance_futures` | 96/96 | 3.11 | 72,547,157 | 0 | 4 (4/0) | 0 | 0 | True |
| 2026-11-28 | `gate_futures` | 96/96 | 0.78 | 17,881,132 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-28 | `bybit_linear` | 96/96 | 1.22 | 21,899,231 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-28 | `bitget_v3` | 96/96 | 1.19 | 22,754,131 | 0 | 3 (1/2) | 2 | 0 | True |
| 2026-11-29 | `binance_futures` | 96/96 | 4.32 | 107,255,669 | 0 | 5 (4/1) | 0 | 0 | True |
| 2026-11-29 | `gate_futures` | 96/96 | 1.00 | 22,477,933 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-29 | `bybit_linear` | 96/96 | 1.52 | 25,437,692 | 0 | 2 (2/0) | 0 | 0 | True |
| 2026-11-29 | `bitget_v3` | 96/96 | 1.54 | 29,567,572 | 0 | 14 (2/12) | 3 | 0 | True |

---

## 4. 全市场异常完整披露（按交易所 × 日期 × 币种 × 频道）

`connection_gap_intervals.csv` 共记录 `3,186` 条明细（不设错误上限提前截断），严格按五类机制区分：

| 类别 (`category`) | `planned` | 记录条数 | 含义说明 |
|---|---:|---:|---|
| `dual_conn_gap` | `False` | 151 | **已确认数据缺失**（主备双连接同时不可用，共 13 次独立事件；含端点级与分币种/分频道展开） |
| `depth_unavailable_unplanned` | `False` | 367 | **非计划盘口无法重建**（双连中断后或非计划切换后等待新有效快照锚点期间） |
| `depth_unavailable_planned` | `True` | 286 | 计划轮换（`00:00/12:00 UTC`）后等待新有效快照锚点期间 |
| `initial_state_unverified` | `False` | 168 | **日初初始状态未验证**（UTC `00:00:00` 至当日首个有效 L2 快照锚点到达前；每市场日 1 条） |
| `continuity_unverified` | `False` | 1,070 | **非计划连续性未验证**（非计划单连接故障切换或 `GAP_END` 后等待首帧期间） |
| `continuity_unverified` | `True` | 864 | 计划轮换（`00:00/12:00 UTC`）期间的连续性未验证窗口 |
| `unplanned_switch` / `planned_rotation_switch` | `False`/`True` | 54 / 61 | 连接切换时间点事件（无时长） |
| `single_conn_disconnect` / `single_conn_invalid` | `False` | 152 / 13 | 单连接断开或备连无效诊断点事件（主连仍在线或触发切换） |

> **严格口径声明**：下述披露中，**绝不**将 `initial_state_unverified` 或 `continuity_unverified` 直接等同于真实丢包，也**绝不**对任何未验证区间或异常擅自豁免。

### 4.1 已确认数据缺失区间全清单（全部 13 次 `dual_conn_gap`；`local_loss = 0`）

7 天全市场共检出 **13 次** 已确认主备双连接同时不可用事件（`binance_futures` 3 次、`bitget_v3` 10 次；`gate_futures` 与 `bybit_linear` 均 `0` 次），全部 `recovery_known = True`，无本地丢包（`local_loss = 0`）：

| # | UTC日期 | 交易所 | 端点 | 影响币种 | 影响频道 | 开始时间 (UTC) | 结束时间 (UTC) | 持续时长(ms) | 触发原因 |
|---:|---|---|---|---|---|---|---|---:|---|
| 1 | 2026-11-23 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-23T13:56:28.696182638Z` | `2026-11-23T13:56:29.952302151Z` | 1,256.120 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 2 | 2026-11-23 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-23T13:56:32.408082297Z` | `2026-11-23T13:56:33.633213306Z` | 1,225.131 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 3 | 2026-11-23 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-23T13:58:27.523876116Z` | `2026-11-23T13:58:29.722975721Z` | 2,199.100 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 4 | 2026-11-25 | `binance_futures` | `binance_public` | 全部 6 币种 | `bookTicker`, `depth@100ms`（注：`aggTrade` 在独立 `binance_market` 端点，无双连中断） | `2026-11-25T10:46:26.411502196Z` | `2026-11-25T10:46:28.628933413Z` | 2,217.431 | `watchdog_connection_wedged`（伴随备连 A 6 次 `binance depth bridge failed`） |
| 5 | 2026-11-25 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-25T01:32:19.699646515Z` | `2026-11-25T01:32:19.828064763Z` | 128.418 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 6 | 2026-11-26 | `binance_futures` | `binance_public` | 全部 6 币种 | `bookTicker`, `depth@100ms` | `2026-11-26T03:14:30.629876805Z` | `2026-11-26T03:14:31.335806054Z` | 705.929 | `binance pu mismatch: got pu=12244479447844, expected prev_u=Some(12244479394192)` |
| 7 | 2026-11-26 | `binance_futures` | `binance_public` | 全部 6 币种 | `bookTicker`, `depth@100ms` | `2026-11-26T12:00:00.452016388Z` | `2026-11-26T12:00:01.166694670Z` | 714.678 | `binance depth bridge failed: U=12247739057975 > snapshot S=12247739001781`（QA-001 窗） |
| 8 | 2026-11-27 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-27T02:26:18.317786383Z` | `2026-11-27T02:26:19.096521978Z` | 778.736 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 9 | 2026-11-28 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-28T13:41:14.592998200Z` | `2026-11-28T13:41:15.236016066Z` | 643.018 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 10 | 2026-11-28 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-28T16:47:12.989808852Z` | `2026-11-28T16:47:13.532865812Z` | 543.057 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 11 | 2026-11-29 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-29T08:22:30.712242062Z` | `2026-11-29T08:22:31.081287201Z` | 369.045 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 12 | 2026-11-29 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-29T11:30:41.363285694Z` | `2026-11-29T11:30:41.867516760Z` | 504.231 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |
| 13 | 2026-11-29 | `bitget_v3` | `bitget_public` | 全部 6 币种 | `books1`, `books50`, `publicTrade` | `2026-11-29T23:07:16.191850046Z` | `2026-11-29T23:07:16.822423744Z` | 630.574 | `ws_read_error: WebSocket protocol error: Connection reset without closing handshake` |

### 4.2 非计划盘口无法重建区间全清单（`depth_unavailable_unplanned`）

#### (A) 小时级 / 重大盘口无法重建异常（均为 `binance_futures` `depth@100ms`）

| UTC日期 | 交易所 | 币种 | 频道 | 开始时间 (UTC) | 结束时间 (UTC) | 持续时长 | `recovery_known` | 无锚点增量条数 | 触发原因 |
|---|---|---|---|---|---|---:|---|---:|---|
| 2026-11-25 | `binance_futures` | **BTC** | `depth@100ms` | `2026-11-25T10:46:26.411502196Z` | `2026-11-25T12:00:00.944304010Z` | **4,414.533 s（1.226 h）** | `True` | 43,249 | `gap_start:watchdog_connection_wedged` 后未能收到新快照，直至 `12:00Z` 计划轮换才恢复（同次事件其余 5 币种在 `2.312–2.794 s` 恢复） |
| 2026-11-26 | `binance_futures` | **SOL** | `depth@100ms` | `2026-11-26T03:14:30.629876805Z` | `2026-11-26T12:00:01.497964086Z` | **31,530.868 s（8.759 h）** | `True` | 295,892 | `gap_start:binance pu mismatch` 后未能收到新快照，直至 `12:00Z` 计划轮换才恢复（同次事件其余 5 币种在 `0.778–1.259 s` 恢复） |
| 2026-11-26 | `binance_futures` | **BTC** | `depth@100ms` | `2026-11-26T12:00:00.452016388Z` | `2026-11-27T00:00:00.000000000Z` | **43,199.548 s（12.000 h）** | **`False`** | 423,502 | `gap_start:binance depth bridge failed` 后直至当日 UTC 结束无新快照（`unclosed_at_day_end`；同次事件其余 5 币种在 `0.81–1.29 s` 恢复） |

#### (B) 全部短时非计划盘口无法重建事件（Binance / Bybit / Gate / Bitget，均 `recovery_known = True`）

| UTC日期 | 交易所 | 频道 | 影响币种 | 事件次数 | 起止时间 (UTC) | 持续时长范围(ms) | 触发原因 |
|---|---|---|---|---:|---|---|---|
| 2026-11-23 | `binance_futures` | `depth@100ms` | 全部 6 币种 | 1 | `14:27:13.764Z -> 14:27:13.781Z..14.376Z` | 17.006 – 612.020 | `post_failover_fresh_anchor`（单连切换） |
| 2026-11-25 | `binance_futures` | `depth@100ms` | ETH/XRP/SOL/DOGE/SUI（5 币种） | 1 | `10:46:26.412Z -> 10:46:28.723Z..29.205Z` | 2,311.812 – 2,793.850 | `gap_start:watchdog_connection_wedged`（BTC 见上表 A） |
| 2026-11-26 | `binance_futures` | `depth@100ms` | BTC/ETH/XRP/DOGE/SUI（5 币种） | 1 | `03:14:30.630Z -> 03:14:31.408Z..31.889Z` | 777.770 – 1,258.717 | `gap_start:binance pu mismatch`（SOL 见上表 A） |
| 2026-11-29 | `binance_futures` | `depth@100ms` | 全部 6 币种 | 1 | `19:33:21.330Z -> 19:33:21.347Z..21.944Z` | 16.905 – 613.574 | `post_failover_fresh_anchor`（单连切换） |
| 2026-11-24 | `bybit_linear` | `orderbook.50` | 全部 6 币种 | 1 | `20:51:21.858Z -> 20:51:21.865Z..21.866Z` | 7.381 – 7.892 | `post_failover_fresh_anchor`（`Connection reset by peer`） |
| 2026-11-26 | `gate_futures` | `futures.obu` | 全部 6 币种 | 5 | `07:57:48.819Z`, `08:02:25.613Z`, `08:03:57.513Z`, `08:05:33.030Z`, `08:07:04.871Z` | 1.448 – 24.916 | `post_failover_fresh_anchor`（5 次 `ws_read_error` 单连切换） |
| 2026-11-27 | `gate_futures` | `futures.obu` | 全部 6 币种 | 2 | `07:36:51.778Z`, `07:39:57.484Z` | 2.027 – 4.863 | `post_failover_fresh_anchor`（2 次 `ws_read_error` 单连切换） |
| 2026-11-23 | `bitget_v3` | `books50` | 全部 6 币种 | 16 | 含 `13:58:24.845Z -> 13:58:30.019Z`（**4.88–5.17 s**）、`14:37:01.689Z`（1.87 s）、`13:56:28.696Z`（1.26–1.90 s）、`13:56:32.408Z`（1.23–1.36 s）等 16 次 | 23.905 – 5,174.204 | 3 次双连 `gap_start` + 13 次 `post_failover_fresh_anchor` |
| 2026-11-24 | `bitget_v3` | `books50` | 全部 6 币种 | 7 | 含 `20:50:01.118Z`（1.74–1.75 s）等 7 次 | 28.871 – 1,749.938 | `post_failover_fresh_anchor`（6 次 `ws_read_error` + 1 次 `watchdog`） |
| 2026-11-25 | `bitget_v3` | `books50` | 全部 6 币种 | 5 | 含 `03:01:28.184Z -> 03:01:35.418Z`（**7.234 s**）、`13:31:05.679Z -> 13:31:12.606Z`（**6.927 s**）等 5 次 | 33.833 – 7,233.995 | 1 次双连 `gap_start` + 4 次 `post_failover_fresh_anchor` |
| 2026-11-26 | `bitget_v3` | `books50` | 全部 6 币种 | 1 | `18:27:37.478Z -> 18:27:38.139Z` | 661.330 – 661.679 | `post_failover_fresh_anchor` |
| 2026-11-27 | `bitget_v3` | `books50` | 全部 6 币种 | 4 | 含 `02:07:26.944Z -> 02:07:29.152Z`（**1.020–2.208 s**）、`02:26:18.318Z`（0.78–1.24 s）等 4 次 | 12.588 – 2,208.457 | 1 次双连 `gap_start` + 3 次 `post_failover_fresh_anchor` |
| 2026-11-28 | `bitget_v3` | `books50` | 全部 6 币种 | 2 | `13:41:14.577Z`（0.66–0.77 s）、`16:47:12.857Z`（0.68–0.82 s） | 658.721 – 819.839 | `post_failover_fresh_anchor`（伴随 2 次双连中断） |
| 2026-11-29 | `bitget_v3` | `books50` | 全部 6 币种 | 14 | 含 `15:29:46.009Z -> 15:29:49.216Z`（**3.206 s**）等 14 次 | 13.792 – 3,206.640 | 3 次双连 `gap_start` + 11 次 `post_failover_fresh_anchor` |

*注：全部计划轮换 `depth_unavailable_planned`（`286` 条）时长分布：`binance_futures` `7.8–2,419.4 ms`、`gate_futures` `2.7–107.4 ms`、`bybit_linear` `2.7–18.3 ms`、`bitget_v3` `28.8–454.7 ms`（明细均保留于 `connection_gap_intervals.csv`）。*

### 4.3 连续性未验证区间全清单（`initial_state_unverified` 与 `continuity_unverified`）

#### (A) 日初初始状态未验证（`initial_state_unverified`, `reason = before_first_day_snapshot`）

| 类别 | UTC日期 | 交易所 | 频道 | 影响币种 | 起止时间 (UTC) | 持续时长 | `recovery_known` | 说明 |
|---|---|---|---|---|---|---:|---|---|
| **12 小时重大未验证** | **2026-11-24** | `binance_futures` | `depth@100ms` | 全部 6 币种 | `00:00:00Z -> 12:00:01.604Z..01.992Z` | **43,201.604 – 43,201.992 s（~12.00 h）** | `True` | `00:00Z` 仅执行备连轮换，未切主连、未发日内首快照（详见 4.4.1 节） |
| **12 小时重大未验证** | **2026-11-25** | `bybit_linear` | `orderbook.50` | 全部 6 币种 | `00:00:00Z -> 12:00:00.417Z..00.418Z` | **43,200.417 – 43,200.418 s（~12.00 h）** | `True` | `00:00Z` 仅执行备连轮换，未切主连、未发日内首快照（详见 4.4.4 节） |
| 常规日初首快照前 | 其余 6 日 | `binance_futures` | `depth@100ms` | 全部 6 币种 | `00:00:00Z -> 00:00:00.420Z..02.832Z` | 419.865 – 2,831.828 ms | `True` | `00:00Z` 计划主连切换后等待 REST 快照锚点 |
| 常规日初首快照前 | 全部 7 日 | `gate_futures` | `futures.obu` | 全部 6 币种 | `00:00:00Z -> 00:00:00.414Z..00.430Z` | 414.187 – 429.787 ms | `True` | `00:00Z` 计划轮换首快照前 |
| 常规日初首快照前 | 其余 6 日 | `bybit_linear` | `orderbook.50` | 全部 6 币种 | `00:00:00Z -> 00:00:00.418Z..00.426Z` | 417.565 – 425.621 ms | `True` | `00:00Z` 计划轮换首快照前 |
| 常规日初首快照前 | 全部 7 日 | `bitget_v3` | `books50` | 全部 6 币种 | `00:00:00Z -> 00:00:00.002Z..00.079Z` | 1.639 – 79.211 ms | `True` | 首个全量/周期快照前 |

#### (B) 非计划连续性未验证汇总（`continuity_unverified`, `planned = False`, 共 `1,070` 条）

- **`binance_futures`**（`0` 次跨日遗漏，均 `recovery_known = True`）：
  - `2026-11-23`：`13:56:32.350Z`（`binance_market` `A->B` `ws_read_error`）致 `aggTrade` 未验证 `0.336–17.232 ms`；`14:27:13.764Z`（`binance_public` `A->B` `ws_read_error`）致 `bookTicker` 未验证 `0.561–0.749 ms`、`depth@100ms` 未验证 `17.006–612.020 ms`。
  - `2026-11-25`：`10:46:28.629Z` 双连 `GAP_END` 后等待首帧致 `bookTicker` 未验证 `4.438–48.121 ms`。
  - `2026-11-26`：`03:14:31.336Z` 与 `12:00:01.167Z` 两次双连 `GAP_END` 后等待首帧致 `bookTicker` 分别未验证 `0.257–12.473 ms`、`0.002–4.983 ms`。
  - `2026-11-29`：`19:33:21.330Z`（`binance_public` `A->B` `ws_read_error`）致 `bookTicker` 未验证 `0.476–9.632 ms`、`depth@100ms` 未验证 `16.905–613.574 ms`。
  - `2026-11-24 / 27 / 28`：非计划 `continuity_unverified` 均 `0` 条。
- **`gate_futures`**：
  - `2026-11-26`：`07:57:48Z–08:07:04Z` 5 次 `ws_read_error` 非计划切换，致 `futures.book_ticker` 未验证 `2.546–2,492.414 ms`、`futures.obu` 未验证 `1.448–24.916 ms`、`futures.trades` 未验证 `92.530–32,223.905 ms`（最长 `32.224 s` 为低频品种等待切换后首笔自然成交，不直接等同真实丢包）。
  - `2026-11-27`：`07:36:51Z` 与 `07:39:57Z` 2 次 `ws_read_error` 非计划切换，致 `futures.book_ticker` 未验证 `0.636–596.665 ms`、`futures.obu` 未验证 `2.027–4.863 ms`、`futures.trades` 未验证 `24.122–15,216.081 ms`。
  - 其余 5 日（`11-23/24/25/28/29`）：非计划 `continuity_unverified` 均 `0` 条。
- **`bybit_linear`**：
  - `2026-11-24`：`20:51:21.858Z` 1 次 `Connection reset by peer` 非计划切换，致 `orderbook.1` 未验证 `7.147–535.671 ms`、`orderbook.50` 未验证 `7.381–7.892 ms`、`publicTrade` 未验证 `0.746–1,624.442 ms`。
  - 其余 6 日（`11-23/25/26/27/28/29`）：非计划 `continuity_unverified` 均 `0` 条。
- **`bitget_v3`**：
  - 全部 7 日均存在频繁 `ws_read_error` / `watchdog_connection_wedged` 非计划切换（7 日合计 `43` 次非计划切换 + `10` 次双连 `GAP_END` 等帧）：`books1` 未验证单次 `0.001–1,051.579 ms`，`books50` 未验证单次 `12.588–7,233.995 ms`，`publicTrade` 等待首帧未验证单次最高达 `21,276.043 ms`（`2026-11-29T06:14:38Z` `watchdog` 切换，受低频币种自然成交间隔叠加）。
- **计划轮换连续性未验证（`continuity_unverified`, `planned = True`, 共 `864` 条）**：来自每日 `00:00/12:00 UTC` 计划轮换，BBO 频道最长 `binance 108.2 ms / bybit 202.5 ms / bitget 279.3 ms / gate 1,076.5 ms`，Trade 频道因低频币种自然等待首笔成交最长可达 `3.9–12.7 s`（属未验证等待区间，不直接判定丢包）。

---

### 4.4 五项重点异常专项核对与证据边界

#### 4.4.1 Binance `2026-11-24`：约 12 小时 L2 初始盘口未验证（全部 6 币种）

- **核对状态**：已准确记录于 `audit_binance_futures_2026-11-24.json`、`connection_gap_intervals.csv` 与 `daily_channel_quality.csv`。
- **触发机制与精确区间**：
  - `2026-11-24T00:00:00.411626607Z`（`binance_public`）与 `00:00:00.411830838Z`（`binance_market`）执行的是 `cmd_reconnect: planned_standby_rotation`（**仅轮换备连 A，主连 B 未切换**），因此未触发当日 `REST_SNAPSHOT_ANCHOR`。
  - 直至 `12:00:00.411448329Z` 执行 `B->A` 计划主连切换后，6 币种才首次收到当日 `REST_SNAPSHOT_ANCHOR`：
    - `BTC`：`00:00:00Z -> 12:00:01.603929074Z`（**`43,201.604 s`**，初始无锚点增量 `423,475` 条）
    - `ETH`：`00:00:00Z -> 12:00:01.645548092Z`（**`43,201.646 s`**，初始无锚点增量 `422,668` 条）
    - `XRP`：`00:00:00Z -> 12:00:01.673013214Z`（**`43,201.673 s`**，初始无锚点增量 `410,662` 条）
    - `SOL`：`00:00:00Z -> 12:00:01.745902928Z`（**`43,201.746 s`**，初始无锚点增量 `410,075` 条）
    - `DOGE`：`00:00:00Z -> 12:00:01.849060904Z`（**`43,201.849 s`**，初始无锚点增量 `384,410` 条）
    - `SUI`：`00:00:00Z -> 12:00:01.991904814Z`（**`43,201.992 s`**，初始无锚点增量 `372,059` 条）
- **当前证据能够支持的结论**：
  - 当日 Binance `dual_gap_count = 0`、`local_loss = 0`、全部 6 币种 L2 `l2_chain_breaks = 0`、`l2_missing_anchor = 0`（无中断后失锚），证明 00:00–12:00 UTC 期间逐帧 `pu` 增量链自身连续，并非已确认丢包。
  - 策略主信号频道 Binance `bookTicker` 不依赖 L2 快照，当日无非计划切换、无双连中断（有效覆盖率 `> 0.999999`）。
- **尚未确认的问题**：
  - 因独立日审计按单个 UTC 自然日切分，**尚未执行 `2026-11-23 23:59Z -> 2026-11-24 00:00Z` 跨日状态拼接回放**以验证 11-23 末帧盘口状态能否无断层延续至 11-24 `12:00Z`。因此维持 `initial_state_unverified` 定性，既不认定为真实丢包，也不擅自豁免。

#### 4.4.2 Binance `2026-11-25`：约 1.23 小时 BTC L2 盘口无法重建异常

- **核对状态**：已准确记录于 `audit_binance_futures_2026-11-25.json`、`connection_gap_intervals.csv` 与 `daily_market_quality.csv`。
- **触发机制与精确区间**：
  - `10:46:25.411782368Z` 备连 A 触发 `cmd_reconnect: watchdog_connection_wedged`；`10:46:26.411502196Z -> 10:46:28.628933413Z` 发生 `binance_public` **已确认双连中断**（`2,217.431 ms`），期间 `10:46:27.890Z–27.982Z` 连续记录 6 次 `STANDBY_INVALID`（`binance depth bridge failed: U > snapshot S`）。
  - 双连恢复后，ETH/XRP/SOL/DOGE/SUI 均在 `2.312–2.794 s` 内获得新 `REST_SNAPSHOT_ANCHOR` 恢复有效盘口；但 **BTC 未获得此次恢复快照**（当日全所仅 `17` 份 `REST_SNAPSHOT_ANCHOR` 而非 `18` 份），导致 BTC L2 持续处于无法重建状态直至 `12:00:00.944304010Z` 计划轮换恢复：
    - `BTC` `depth@100ms`（`depth_unavailable_unplanned`, `recovery_known = True`）：`2026-11-25T10:46:26.411502196Z -> 2026-11-25T12:00:00.944304010Z`，持续 **`4,414.533 s`（`1.2263 h`）**，`l2_missing_anchor = 43,249` 条。
- **当前证据能够支持的结论**：
  - `10:46:26Z` 的 `2,217.431 ms` 为已确认真实双连数据缺失（影响 Binance 全部 6 币种 `bookTicker` 与 `depth@100ms`），当日全部以 Binance 为信号所的目标市场日均属于 `confirmed_real_gap`。
  - BTC `1.2263 h` L2 盘口无法重建为已确认事实（有明确 `DEPTH_UNAVAILABLE` 及 `43,249` 条无锚点增量证据）。
- **尚未确认的问题**：
  - 采集器在 `10:46:28Z` 恢复后唯独 BTC 未再次触发/成功桥接 REST 快照的具体采集端根因（例如 REST 限流、桥接重试退避耗尽或状态机卡死），需待后续对 `2026-11-25T10:45Z` 原始 META 帧专项复核。

#### 4.4.3 Binance `2026-11-26`：午后约 12 小时 BTC L2 异常 + 凌晨约 8.76 小时 SOL L2 异常

- **核对状态**：已准确记录于 `audit_binance_futures_2026-11-26.json`、`connection_gap_intervals.csv` 与 `daily_market_quality.csv`。
- **触发机制与精确区间**（当日共 `2` 次 `binance_public` 双连中断，均引发单币种长时失锚）：
  1. **午后 BTC ~12 小时异常（QA-001 窗）**：
     - `12:00:00.452016388Z -> 12:00:01.166694670Z` 发生双连中断（`714.678 ms`，`binance depth bridge failed: U=12247739057975 > snapshot S=12247739001781`）。
     - ETH/SOL/XRP/DOGE/SUI 随后恢复锚点，但 **BTC 直至当日 UTC 结束未收到新有效快照**：
       - `BTC` `depth@100ms`（`depth_unavailable_unplanned`, **`recovery_known = False`**, `unclosed_at_day_end`）：`2026-11-26T12:00:00.452016388Z -> 2026-11-27T00:00:00.000000000Z`，持续 **`43,199.548 s`（`11.9999 h`）**，`l2_missing_anchor = 423,502` 条。
  2. **凌晨 SOL ~8.76 小时异常（同步完整披露）**：
     - `03:14:30.629876805Z -> 03:14:31.335806054Z` 发生双连中断（`705.929 ms`，`binance pu mismatch: got pu=12244479447844, expected prev_u=Some(12244479394192)`；先伴随备连 A 6 次 `pu mismatch` 及 1 次 `depth bridge failed`）。
     - BTC/ETH/XRP/DOGE/SUI 在 `0.778–1.259 s` 恢复，但 **SOL 直至 `12:00:01.497964086Z` 计划轮换才恢复**：
       - `SOL` `depth@100ms`（`depth_unavailable_unplanned`, `recovery_known = True`）：`2026-11-26T03:14:30.629876805Z -> 2026-11-26T12:00:01.497964086Z`，持续 **`31,530.868 s`（`8.7586 h`）**，`l2_missing_anchor = 295,892` 条。
- **当前证据能够支持的结论**：
  - 两次 `binance_public` 双连中断（累计 `1,420.608 ms`）及 BTC `12.00 h`、SOL `8.76 h` L2 盘口无法重建均为已确认事实；同时证明 QA-001 中生产报告的 `896.9s` 文件截断属早停误报。
- **尚未确认的问题**：
  - BTC 在 `12:00:01Z` 之后整整 12 小时未重新锚定、以及 `2026-11-27T00:00:00Z` 跨日首快照是否彻底恢复（`11-27` 日初 `initial_state_unverified` 仅 `0.43–1.02s`，说明 `11-27T00:00Z` 计划切换后已重锚），仍需专项核查 `11-26T12:00Z` 原始 META 序列以确认采集器状态机缺口。

#### 4.4.4 Bybit `2026-11-25`：约 12 小时 L2 初始盘口未验证（全部 6 币种）

- **核对状态**：已准确记录于 `audit_bybit_linear_2026-11-25.json`、`connection_gap_intervals.csv` 与 `daily_channel_quality.csv`。
- **触发机制与精确区间**：
  - `2026-11-25T00:00:00.412577234Z` 仅执行 `cmd_reconnect: planned_standby_rotation`（备连 A 轮换，主连 B 保持连续），因此未产生当日 `orderbook.50` 初始快照；直至 `12:00:00.411688202Z` 计划主连切换 `B->A` 后才收到首快照：
    - `BTC`：`00:00:00Z -> 12:00:00.416698350Z`（**`43,200.417 s`**，初始无锚点增量 `1,857,698` 条）
    - `ETH`：`00:00:00Z -> 12:00:00.416736784Z`（**`43,200.417 s`**，初始无锚点增量 `1,989,080` 条）
    - `XRP`：`00:00:00Z -> 12:00:00.416981654Z`（**`43,200.417 s`**，初始无锚点增量 `1,771,616` 条）
    - `SOL`：`00:00:00Z -> 12:00:00.417394993Z`（**`43,200.417 s`**，初始无锚点增量 `1,435,918` 条）
    - `DOGE`：`00:00:00Z -> 12:00:00.417513152Z`（**`43,200.418 s`**，初始无锚点增量 `1,148,516` 条）
    - `SUI`：`00:00:00Z -> 12:00:00.417607490Z`（**`43,200.418 s`**，初始无锚点增量 `1,021,422` 条）
- **当前证据能够支持的结论**：
  - 当日 Bybit `dual_gap_count = 0`、`switches_unplanned = 0`、`local_loss = 0`、全部 6 币种 `l2_chain_breaks = 0`、`l2_missing_anchor = 0`、`l2_crossed = 0`，没有已确认的 Bybit 侧数据缺失。
  - 同时，因 `2026-11-25` 信号源 Binance 已存在 `10:46Z` 真实双连中断，当日全部 Bybit 目标市场日仍独立归类为 `confirmed_real_gap`。
- **尚未确认的问题**：
  - 与 Binance `11-24` 相同，尚未执行 `2026-11-24 -> 2026-11-25` 跨日订单簿状态拼接验证；维持 `initial_state_unverified`，不认定为丢包，也不擅自豁免。

#### 4.4.5 Gate 成交频道（`futures.trades`）全 7 日秒级长尾延迟

- **核对状态**：已准确记录于全部 7 份 `audit_gate_futures_2026-11-23..29.json` 及 `daily_channel_quality.csv`（全部 42 个币种日均存在，无一例外）。
- **逐日量化表现（`latency = recv_wall_ns - create_time_ms * 1e6`）**：

| UTC日期 | Gate `futures.trades` P50 范围(ms) | P95 范围(ms) | **P99 范围(ms)** | **Max 范围(ms)** | 最严重币种（P99 / Max） | 同期 Gate BBO P99 范围(ms) | 同期 Gate L2 P99 范围(ms) |
|---|---:|---:|---:|---:|---|---:|---:|
| 2026-11-23 | 3.21 – 11.92 | 4,442.6 – 26,266.2 | **9,738.1 – 74,844.9** | **12,262.1 – 86,265.3** | ETH `74.84 s / 86.27 s`; BTC `47.90 s / 66.48 s` | 39.4 – 99.3 | 28.2 – 70.7 |
| 2026-11-24 | 3.21 – 8.73 | 263.0 – 1,040.0 | **9,283.1 – 16,221.4** | **13,886.7 – 23,750.5** | BTC `16.22 s / 23.75 s`; ETH `12.78 s / 21.57 s` | 29.5 – 54.2 | 13.2 – 31.7 |
| 2026-11-25 | 3.87 – 9.86 | 323.5 – 1,040.0 | **3,319.7 – 7,189.2** | **11,469.5 – 17,482.2** | ETH `7.19 s / 15.64 s`; BTC `3.32 s / 17.48 s` | 24.0 – 54.2 | 10.6 – 29.8 |
| 2026-11-26 | 3.83 – 12.63 | 284.7 – 585.1 | **3,123.8 – 5,161.0** | **6,718.9 – 10,012.5** | ETH `5.16 s / 10.01 s`; SOL `4.53 s / 8.20 s` | 54.0 – 129.1 | 18.3 – 57.7 |
| 2026-11-27 | 2.91 – 19.61 | 1,426.7 – 2,964.6 | **5,855.3 – 10,935.2** | **9,439.5 – 14,049.6** | ETH `10.94 s / 14.05 s`; BTC `7.47 s / 13.65 s` | 142.3 – 294.7 | 69.8 – 188.7 |
| 2026-11-28 | 3.18 – 10.17 | 121.4 – 295.9 | **1,228.4 – 2,918.3** | **4,237.6 – 6,259.6** | SOL `2.92 s / 6.26 s`; ETH `2.57 s / 6.23 s` | 13.8 – 31.9 | 4.1 – 13.0 |
| 2026-11-29 | 4.09 – 17.80 | 6,523.8 – 12,491.2 | **22,416.7 – 46,144.7** | **25,919.5 – 53,227.1** | ETH `46.14 s / 53.23 s`; BTC `38.12 s / 50.64 s` | 18.3 – 46.7 | 13.6 – 22.4 |

- **当前证据能够支持的结论**：
  - 并非本地时钟偏差（Chrony 日最大误差 `<= 0.17 ms`，且 7 日全市场负延迟 `0` 条）。
  - 并非本地采集进程整体阻塞（同一时间窗内同一 WebSocket 连接上的 Gate `futures.book_ticker` 与 `futures.obu` 频道 P99 绝大多数时间维持在 `4–100 ms`，显著低于 `futures.trades`）。
  - **已排除 `is_internal = true` 内部成交假说**：7 日全部 `20,784,559` 笔 Gate 成交中 `trade_internal_count = 0`（`0.00%`）。
- **尚未确认的问题（高优先级，直接影响后续 Gate 成交撮合回测可信度）**：
  - 尚未对原始 `futures.trades` 载荷做专项字段拆解，无法确认该秒级长尾究竟源自：(a) Gate 交易所侧 `futures.trades` 推送队列在高波动时段堆积（`time_ms` 外层推送时间 vs `create_time_ms` 撮合成交时间之差）；(b) 订阅/切换后历史成交回补重放；或 (c) 交易所批次延迟打包。在完成原始载荷专项复核前，不得将 Gate 成交时间戳直接视为亚十毫秒级实时到达流。

### 4.5 其他交易所跨日延迟尖峰与连接稳定性披露

除上述 5 项重点异常外，独立审计还检出以下跨市场异常特征（完整明细见 `daily_channel_quality.csv`）：

1. **`bitget_v3` 多日全频道秒级延迟尖峰与高频断连**：
   - `2026-11-25`：全部 6 币种三频道 `P99` 飙升至 **`2.71–4.52 s`**、`Max` 达 **`18.14–19.33 s`**。
   - `2026-11-29`：全部 6 币种三频道 `Max` 达 **`13.71–20.10 s`**（`publicTrade` P99 `0.36–1.50 s`），并伴随 `12` 次非计划切换与 `3` 次双连中断。
   - 其余日期（`11-23/24/26/27/28`）：`Max` 亦持续位于 `3.19–9.36 s`；7 日共发生 `43` 次非计划切换与 `10` 次双连中断，整体稳定性显著弱于其余三所。
2. **`bybit_linear` `2026-11-24` 延迟尖峰与非计划切换**：
   - 当日 `20:51:21.858Z` 发生 1 次 `Connection reset by peer` 非计划切换；同时当日全部 6 币种三频道出现 `Max = 4.88–7.40 s` 尖峰（但 `P50 = 6.25–13.49 ms`、`P99 = 8.7–77.5 ms`，属短时尖峰）。其余 6 日 Bybit 三频道 `Max` 均 `< 2 s`。
3. **`gate_futures` BBO / L2 短时最大延迟尖峰**：
   - 除 `futures.trades` 外，Gate `futures.book_ticker` / `futures.obu` 在 `11-23/24/25/26/27/29` 存在单次短时 `Max = 2.03–7.27 s` 尖峰（`P50 = 1.47–7.61 ms`），且 `11-27` BBO `P99` 抬升至 `142.3–294.7 ms`（与同日 `07:36/07:39Z` 非计划切换同日，需核查是否集中在特定时段）。
4. **`binance_futures` 延迟表现**：
   - 全部 7 日 × 6 币种 × 3 频道 `P99 <= 178.79 ms`（其中 `bookTicker` `P50 = 1.34–1.62 ms, P99 = 4.90–68.90 ms, Max <= 670.51 ms`；`depth@100ms` `P99 <= 102.85 ms, Max <= 649.21 ms`；`aggTrade` `P99 <= 178.79 ms, Max <= 1,724.08 ms`），未出现超过 `2 s` 的延迟尖峰。

---

## 5. 样本准入矩阵与门禁冲突说明（尚未批准任何正式样本）

- **冲突机制核实**：
  1. `tokyo_l2_bt_fetch.py:integrity_gate` 仅检查策略所需两所的日度基础 QA，容忍 Binance `depth_unavailable`（策略仅用 Binance `@bookTicker`），且允许 `00:00/12:00 UTC` 计划轮换。
  2. `unified_backtest.py:_audit_staged_protocol` 中的 `stage3_strict_qa_passed` 同时要求：(a) **全四所合并协议状态** `statuses['passed'] == 96`（只要无关的 Bitget 当日有一窗失败，Gate/Bybit 即连坐失败）；(b) 策略频道零非 `verified_usable` 区间（而每日 `00:00`/`12:00 UTC` 计划轮换必然产生微秒至毫秒级 `unverified(switch)` 或 `planned_depth_refresh`）。
- **门禁执行原则**：本轮严格**不放宽任何正式准入门禁**；在 `market_eligibility.csv` 中，全部 `126` 个候选目标市场日（3 目标所 × 6 币种 × 7 日）当前 `strict_formal_eligible = False`、`stage3_strict_qa_passed = False`：
  - `confirmed_real_gap`：**78** / 126
  - `planned_rotation_continuity_unverified`：**24** / 126
  - `unplanned_failover_continuity_unverified`：**24** / 126

### Gate BTC 主实证候选日逐日准入详情（供后续人工决策，当前均未批准）

| UTC日期 | 审计分级 (`eligibility_category`) | 严格无未验证 | `integrity_gate` | `stage3_strict` | 确认缺失(ms) | 非计划未验证(ms) | 计划轮换未验证(ms) | 日初未验证(ms) | 全天有效覆盖率 | 交易期覆盖率 |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|
| 2026-11-23 | `unplanned_failover_continuity_unverified` | False | True | False | 0.0 | 0.5689 | 492.7863 | 414.1874 | 0.99999034 | 0.99999567 |
| 2026-11-24 | `planned_rotation_continuity_unverified` | False | True | False | 0.0 | 0.0000 | 95.1891 | 420.3114 | 0.99999462 | 0.99999971 |
| 2026-11-25 | `confirmed_real_gap` | False | False | False | 2,217.4312 | 4.9182 | 863.5079 | 420.7695 | 0.99996353 | 0.99997121 |
| 2026-11-26 | `confirmed_real_gap` | False | False | False | 1,467.5219 | 556.8350 | 204.1205 | 426.9489 | 0.99995223 | 0.99995830 |
| 2026-11-27 | `confirmed_real_gap` | False | False | False | 5.5871 | 523.7023 | 705.5239 | 421.2550 | 0.99998252 | 0.99999294 |
| 2026-11-28 | `planned_rotation_continuity_unverified` | False | True | False | 0.0 | 0.0000 | 449.3858 | 421.9555 | 0.99999086 | 0.99999915 |
| 2026-11-29 | `unplanned_failover_continuity_unverified` | False | True | False | 0.0 | 0.4832 | 702.0891 | 425.0984 | 0.99998788 | 0.99999511 |

---

## 6. 第四章市场描述统计口径说明

- 完整逐市场日结果见 `market_statistics.csv`（168 行），逐频道质量统计见 `daily_channel_quality.csv`（504 行）。
- **时间戳语义**：`recv_wall_ns - exch_ts_ns`（Binance `bookTicker` 取 `E` 回退 `T`，`depth@100ms`/`aggTrade` 取 `T` 回退 `E`；Gate 取 `t`/`create_time_ms`；Bybit 取 `cts` 回退 `ts`/`T`；Bitget 取 `ts`/`T`）。负延迟数量、比例及负值分位数均已完整保留，未静默裁切（7 日实际负延迟为 `0`）。
- **价差与深度**：仅在有效且未交叉盘口及已验证区间内做时间加权平均；Gate 合约数量统一按历史 `quanto_multiplier`（`contract_value`）换算为名义 USDT，Binance/Bybit/Bitget 乘数为 `1.0`。
- **1 秒波动率**：在整数 UTC 秒网格采样有效 BBO 中间价，任何触及缺口或未验证区间的秒均打断收益序列，严格不跨缺口计算对数收益率。
- **成交口径**：Binance 为 `aggTrade`（100ms 聚合成交，不拆造逐笔）；Gate `futures.trades` 将 `is_internal=true` 内部成交与外部成交分别统计（7 日内 `internal = 0`）。
- **留存边界**：异常价差信号分布及有效信号覆盖率按计划留至第 5.1 节；本轮未运行任何策略回测，未接触 11 月 30 日留出样本。

---

## 7. Google Drive NPZ 缓存状态与 Actions Run `46578194621`（v23）失败核实

- **当前缓存持久化总状态**：`incomplete_paused`（**已暂停，未重新派发任务**；详见 `converted_cache_index.json`）。
- **Google Drive 远端现状**（`gdrive_cache`，`scope=drive.file`，根目录 ID `1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd`）：
  1. **已持久化条目（仅 1 条，属诊断工程验收缓存，非正式研究样本）**：
     - Kaggle **v17**（Actions 拉取 `46455976435`，`git_sha = 339d43b901ff`）：`npz_cache/2026-11-23/gate_futures/BTC/e756e240b9dd47835bf99879`（v1 双所耦合架构，6 文件共 `956,089,655 bytes` / `911.80 MiB`，上传 MD5/大小校验与回读复用校验通过，tier = `diagnostic_engineering_v17`）。**严禁将其标记为已批准的正式研究样本。**
  2. **最新缓存任务 Actions Run `46578194621`（Kaggle v23）失败核实**：
     - 完整脱敏失败报告已归档至 `reports/convert_and_cache_v2_20261123_24_v23_failed.json`。
     - 运行信息：`dispatch_id = convert-cache-v2-gate-btc-20261123-24-02`，`git_sha = a34b41e484f8`，`collector_sha = 78f7a69ac070`，`returncode = 1`，总耗时 `8,182.3 s`（`2026-12-01T04:48:32Z -> 07:04:54Z`），`backtest_executed = false`。
     - 尝试转换 4 个解耦 v2 条目：`2026-11-23` Binance BTC (`signal_bbo`) / Gate BTC (`maker_market`) 与 `2026-11-24` Binance BTC (`signal_bbo`) / Gate BTC (`maker_market`)。
     - **失败阶段与根因**：4 个条目均完成原始下载、流式转换与 manifest 生成后，在**上传前本地回读校验阶段**（`kaggle/tasks/convert_and_cache.py:276`, `_validate_reloaded_npz_bundle`）抛出：
       `ImportError: cannot import name 'validate_event_order' from 'hftbacktest'`（`hftbacktest==2.4.4` 中该函数位于 `hftbacktest.data.validation` 而非顶层包）。
     - **持久化核实结果**：`completed_entries = 0 / 4`，`converted_and_uploaded = 0`，**`total_remote_bytes = 0`**，4 个条目均已清理本地临时目录（`local_temp_cleaned = true`）。**确认 Run `46578194621` 未向 Google Drive 持久化任何 v2 缓存文件。**
     - 本轮按指令**未修复代码、未重新派发任务**，待异常专项复核与样本准入决策明确后再行处理。
