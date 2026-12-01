# 独立代码审查修复汇总与 D01–D08 最终覆盖矩阵（7 天全量扫描前置门禁）

- **分支**：`audit/unified-incremental-audit`
- **前置验收基准**：Phase 2 真实行情小样本验收已通过（GitHub Actions Run `46645758104`，commit `744763aa`，本次不无理由重跑已通过基准）
- **边界声明**：本提交仅包含 `audit/` 审计代码修复、针对性回归测试及修正汇总报告；**未启动 7 天全量扫描**，**未修改正式准入门禁**，**未触碰 `2026-11-30` 独立留出日**，**未修改受保护文档或生产/转换/回测代码**，**Gate Trade 专项排查继续暂缓**。

---

## 一、独立代码审查 9 项剩余问题修复与回归验证汇总

| # | 审查问题 | 修改文件 | 核心修复内容 | 针对性回归测试 | 状态 |
|---|---|---|---|---|---|
| 1 | `anomaly_index.py` 成交缺口静默截断 | `audit/anomaly_index.py`, `audit/stream_reader.py`, `audit/runner.py` | 移除 `max_trade_gaps` 上限（`trade_gaps_truncated` 恒为 `False`）；新增按分区原子流式落盘（`.trade_gap_stream_<ex>_<date>/<window_id>.jsonl` -> 合并输出 `trade_gap_events_*.jsonl`）与无损最终缺口输出 `trade_gaps_*.jsonl`；普通异常保留每类样本上限但强制在 `anomaly_summary` 披露 `any_category_truncated`、`total_omitted_records`、`truncated_categories`（精确 `counted/stored/omitted/limit`） | `test_review1_lossless_trade_gap_streaming_and_anomaly_truncation_disclosure` | 通过 |
| 2 | `trade_integrity.py` 迟到成交核销与乱序边界污染 | `audit/checks/trade_integrity.py` | 新增有序紧凑区间表 `open_gaps` 对迟到成交进行 `O(log G)` 核销/拆分，明确区分 `transient_id_gap_*`（临时跳号）、`late_reconciled_*`（迟到补齐槽位及完全核销事件）与 `final_missing_*`（最终缺失）；修复乱序成交（`num_id < max_num_id`）覆盖 `prev_wall_ns`/`prev_price`/`prev_qty` 的缺陷，仅在创新高 `max_num_id` 时更新 `max_id_*`，并在迟到成交缩窄/拆分缺口时同步修正左右边界价格与数量 | `test_review2_late_trade_reconciliation_and_out_of_order_boundary_metadata` | 通过 |
| 3 | `shared_state.py` / `stream_reader.py` 完整订阅深度边界与全快照事件序对比 | `audit/shared_state.py`, `audit/stream_reader.py`, `audit/runner.py` | 补齐目标所完整订阅深度（Gate/Bybit/Bitget 50 档；Binance 全簿无硬上限）边界统计（`l2_max/min_bid/ask_levels`、`l2_exceeds_subscribed_depth`、`l2_depth_below_10/50`、`core_stream.l2_exceeds_subscribed_depth` 告警）；将 `compare_book_against_snapshot` 扩展至**全订阅深度（top-50，而非仅 top-10）**且覆盖**每次快照**，并严格按事件序分类为 `exact_same_seq`、`comparable_near_time`、`snapshot_older_than_book`、`not_comparable_time_gap`、`prior_book_unanchored`，仅在 `exact_same_seq` 不一致时报错 | `test_review3_full_50_level_depth_bounds_and_ordered_snapshot_comparisons` | 通过 |
| 4 | `cross_channel.py` Top-1 数量一致性、双时间口径、覆盖率与检测边界 | `audit/checks/cross_channel.py`, `audit/shared_state.py`, `audit/stream_reader.py` | 补齐同价时 BBO vs L2 买一/卖一数量一致率、相对误差分布及持续 `>=1s` 且偏差 `>10%` 告警（`sustained_top1_qty_div_gt_1s`）；新增 `event_time_bbo_vs_l2`（基于 `exch_ts_ns` 对齐，容差 Binance 100ms / 他所 25ms）与 `recv_time` 双口径并列输出；新增 `valid_comparison_coverage`（帧覆盖率、秒级时间覆盖率及跳过计数）；在输出中显式披露 `detection_boundaries.known_blind_spots` | `test_review4_cross_channel_top1_qty_dual_time_bases_coverage_and_boundaries` | 通过 |
| 5 | `checkpoint.py` / `runner.py` 检查点版本绑定与严格跨日种子校验 | `audit/checkpoint.py`, `audit/shared_state.py`, `audit/stream_reader.py`, `audit/runner.py` | 运行检查点绑定 `code_version`、`input_version`、`contract_specs_sha256` 及 `completed_partition_digests`，恢复时任意不匹配立即拒绝；新增 `validate_cross_day_seed` 严格校验日期相邻（`D -> D+1`）、前日完整 96 分区（生产默认 `allow_partial_seed_for_test=False`）、前日零归档错误、合约规格一致及逐币种盘口有效（未交叉/非空/无未关闭 `depth_unavail`）；Day D+1 首行若 `boot_id` 变化或 `rx_seq != seed_last_rx_seq + 1`，立即调用 `revoke_cross_day_seed()` 吊销初始盘口并记录告警 | `test_review5_checkpoint_version_binding_and_strict_cross_day_seed_validation` | 通过 |
| 6 | `runner.py` 全日模式严格 96 唯一分区核对 | `audit/runner.py`, `audit/cli.py` | 新增 `expected_utc_day_window_ids(date_utc)` 与 `full_day_mode`（CLI 未指定 `--window-filter` 时默认开启），严格核对 96 个唯一标准分区（`00:00Z..23:45Z`）、零重复扫描及首尾覆盖完整 `[day_start_ns, day_end_ns)`；区分 `complete_source_windows`（已发现子集扫完）与 `complete_96_windows`（完整自然日），全日模式缺失分区时置 `status="incomplete_day"` 并发出 `critical` 级 `core_stream.incomplete_full_day` 告警 | `test_review6_full_day_mode_requires_96_unique_windows` | 通过 |
| 7 | Binance `aggTrade` 首末原始成交 ID `f`/`l` 完整性检查 | `audit/stream_reader.py`, `audit/checks/trade_integrity.py` | 提取 Binance `aggTrade` 的 `f`（首原始成交 ID）与 `l`（末原始成交 ID），校验单条 `f <= l` 合法性、跨条 `curr.f == prev_l + 1` 连续性（含迟到核销）、重叠区间 `agg_fl_overlaps` 及总原始成交笔数 `agg_raw_trades_total`；未核销的原始 ID 缺口以 `id_kind="agg_raw_fl_id"` 无损落盘至 `trade_gaps_*.jsonl` | `test_review7_binance_aggtrade_fl_integrity` | 通过 |
| 8 | Bybit / Bitget 非连续编号成交官方核验方案与口径限制 | `audit/checks/trade_integrity.py` | 固化 `VENUE_COMPLETENESS_PROTOCOLS` 并在报告中强制输出：明确 Bybit（UUID）首选官方日级全量成交归档（`public.bybit.com`）做全天集合比对、REST 仅限近期抽样；Bitget（64-bit snowflake）基于 `/api/v2/mix/market/fills-history` 开展异常/切换/RPI/对照窗口分层抽样集合核验；对两所均明示 `sampling_proves_full_day_completeness=False`，强制披露已核验时间与成交覆盖率，**严禁仅凭抽样宣称全天成交完整**；同时在单遍扫描中额外采集 `switch_window` 分层样本 | `test_review8_bybit_bitget_completeness_protocol_forbids_sampling_full_day_claim` | 通过 |
| 9 | 旧报告重分类 `confirmed_missing_data=0` 与 Gate 官方 719 笔成交缺失分开披露 | `audit/aggregator.py`, `audit/reports/reconciled_v2/*` | 在 `audit_v2_reconciled_summary_source.json` 与自动渲染的 `audit_v2_reconciled_summary.md` 中新增 `external_trade_loss_disclosure` 独立披露节：明确旧 28 份 JSON 重分类的 `confirmed_missing_data=0` **仅限采集器/归档层**（`LOCAL_LOSS`/SHA-256/manifest/分区完整性），单独列示 Gate 官方 REST 核验已证实的 **10 个双边界窗口共 719 笔真实缺失成交**（`origin/audit/gate-official-trades-20261201:reports/gate_official_trade_crosscheck_v2_20261201.json`），并在 `verify_markdown_csv_consistency` 中自动化校验该披露不被篡改或遗漏 | `test_review9_reconciled_summary_discloses_gate_official_719_missing_trades_separately` | 通过 |

---

## 二、测试验证结果（本地全量单元与回归测试）

执行命令：
```bash
python3 -W default -m unittest -v audit/tests/test_unified_audit.py scripts/test_tokyo_l2_raw_audit.py
```

- **结果**：`Ran 36 tests in 5.076s — OK`（`30` 项统一审计单测与回归测试 + `6` 项旧审计基准单测，**全部通过，零警告，零跳过**）。
- **修正汇总一致性校验**：`verify_markdown_csv_consistency(Path("audit/reports/reconciled_v2"))` 返回 `[]`（0 差异）。
- **凭据/敏感信息扫描**：`scan_outputs_for_secrets(Path("audit"))` 返回 `[]`（0 泄露）。

---

## 三、D01–D08 最终覆盖矩阵（面向 7 天统一单遍增量扫描与 Phase 4 核验）

| 审计编号 | 审计目标与黑箱项 | 执行阶段与复用策略 | 对应实现模块 / 字段 | 当前已验证证据 | 7 天单遍增量扫描产出（待批准后执行） | 限制与 Phase 4 外部核验边界 |
|---|---|---|---|---|---|---|
| **D01** | 基础归档、序列、连接、异常分类与旧汇总一致性（含重叠去重、计划轮换修正、隐藏指标透出） | **Phase 1 直接复用 28 份权威 JSON**（不重扫基础指标）+ 单遍扫描做全量分区完整性与 `full_day_mode` 96 分区核验 | `audit/aggregator.py`, `audit/runner.py`, `audit/shared_state.py` (`classify_collector_planned_event`), `audit/reports/reconciled_v2/*` | 28 份 JSON / 2,688 分区 / 16.98 亿行重算完成；MD/CSV 0 差异；`confirmed_missing_data=0`（采集/归档层）与 Gate 官方 719 笔缺失已分开披露；Phase 2 真实样本与旧审计 0 parity 差异 | 每交易所日校验 96 唯一标准分区、SHA-256、manifest、完整 UTC 时间边界与 `core_book_integrity` | 不修改正式样本准入门禁；待 7 天单遍增量扫描完成后再独立评审准入规则 |
| **D02** | 合约规格变更黑箱（`2026-11-26T06:09:05Z` 四所同时触发 `spec_change_events`）与隔离逻辑修复 | **Phase 1 复用元数据分析**（无需下载行情）+ 经济字段级比对 | `audit/spec_diff.py` (`diff_spec_snapshots`, `build_verified_spec_isolations`), `audit/reports/phase2_real_sample_acceptance.json` (`suite_d`) | Phase 2 已基于真实元数据证实 `2026-11-26T06:09:05Z` 四所 6 个目标合约经济字段变化为 `0`（原触发源自非目标合约或动态字段哈希差异）；隔离逻辑已修复为仅对发生真实经济字段变化的目标合约生效 | 全量扫描自动携带 `contract_specs_sha256` 绑定检查点与跨日种子校验 | 辅助交易数据（资金费率、标记价格、实际费率档位）属独立外部采集范畴，不在原始行情审计内 |
| **D03** | **跨频道一致性黑箱**：BBO vs 重建 L2（价格+Top-1 数量+双时间口径+覆盖率）& 成交价 vs 盘口价 & 全订阅深度 50 档边界与全快照事件序对比 | **Phase 3 单遍增量扫描新增核心模块** | `audit/checks/cross_channel.py`, `audit/shared_state.py`, `audit/stream_reader.py` | Phase 2 四所真实小样本验收通过；Review Items 3 & 4 回归测试全部通过（含 50 档越界、level-25 精确同序快照差异、乱序旧快照豁免、Top-1 持续数量偏差、event_time/recv_time 双口径、覆盖率与盲区披露） | 7 天 × 4 所 × 6 币种全量输出 BBO vs L2 价格/数量一致率、鬼影价位/交叉事件、成交偏离分布及全快照对比统计 | 明确披露近期 BBO 括号窗口（250ms/500ms）对窗口内往复震荡的检测边界，须联合 `event_time_bbo_vs_l2` 与快照比对共同判读 |
| **D04** | **成交完整性黑箱**：整数 ID 连续性、迟到核销、无损缺口流式落盘、Binance `aggTrade` `f`/`l`、Bybit/Bitget 非连续 ID 官方核验方案 | **Phase 3 单遍增量扫描**（全量无损索引 + 样本采集）+ **Phase 4 官方数据交叉核验** | `audit/checks/trade_integrity.py`, `audit/anomaly_index.py` | Review Items 1, 2, 7, 8 回归测试全部通过（无损流式落盘、迟到核销、防乱序边界污染、Binance `f`/`l`、Bybit/Bitget 协议限制） | 7 天全量无损输出 `trade_gaps_*.jsonl`、`trade_gap_events_*.jsonl` 与分层 `rest_trade_samples_*.jsonl` | Binance/Gate 可通过整数 ID + 缺失窗口 REST 核验达到全天闭环；Bybit 需官方日归档全天集合比对、Bitget 需分层抽样并披露时间/成交覆盖率（禁止仅凭抽样宣称全天完整） |
| **D05** | **Gate 成交延迟根因黑箱**：三段时间戳拆解（撮合 `create_time_ms` vs 外层推送 `time_ms` vs 接收 `recv_wall_ns`）与历史 BBO 对齐 | **Phase 3 单遍增量扫描**（附带全量三段延迟统计） | `audit/checks/timestamp_decomp.py`, `audit/checks/cross_channel.py` (`delayed_trade_hist_bbo_alignment`) | 单元与 Phase 2 真实样本已验证三段延迟拆解与历史 BBO 回溯对齐；Gate Trade 专项深挖按指令继续暂缓 | 7 天全量自动统计 `exch_to_outer` / `outer_to_recv` / `total_lat` 分位数及延迟成交对齐比例，不增加额外下载 | Gate Trade 专项根因排查与回测重排处置方案按当前指令暂缓，待全量数据客观统计出炉后专项决策 |
| **D06** | **特殊成交标记黑箱**：Bitget `isRPI`、Bybit `RPI`/`BT`、Gate `is_internal` 四态语义与 `hftbacktest` 挂单被动成交虚高量化 | **Phase 3 单遍增量扫描**（全量精确四态与盘口触及统计） | `audit/checks/trade_integrity.py`, `audit/shared_state.py` (`classify_flag_4state`, `PROTOCOL_SPECIAL_FLAG_SPECS`) | 4 态分类（`absent` / `explicit_false` / `explicit_true` / `invalid_value`）与 `rpi_touch_or_through_maker` 已在单元及 Phase 2 真实样本验证 | 7 天全量输出四态计数、24 小时 RPI 占比曲线、价内/触及挂单笔数与名义金额占比 | 仅做客观数据量化与证据留存，暂不修改转换脚本或 `hftbacktest` 撮合过滤规则 |
| **D07** | **跨日拼接与计划/故障切换毫秒窗黑箱**：`initial_state_unverified`（如 Binance 11-24、Bybit 11-25）与 `00:00/12:00 UTC` 毫秒窗成交/盘口连续性 | **Phase 3 单遍增量扫描**（严格校验跨日种子衔接 + 切换窗统计） | `audit/checks/switch_boundary.py`, `audit/checkpoint.py` (`validate_cross_day_seed`), `audit/shared_state.py` | 严格跨日校验（相邻日、96 分区、零归档错、盘口合法、首行 `rx_seq`/`boot_id` 连续性吊销）及计划/非计划切换窗恢复耗时统计已通过回归测试 | 7 天按日期顺序单遍串行执行 `D -> D+1` 跨日种子验证，精确核查跨日首快照一致率及全部毫秒切换窗内是否有成交/跳号 | 切换毫秒窗的回测处理规则待全量统计完成后再统一制定，不在此阶段擅改策略或回测口径 |
| **D08** | **跨所同时刻价格对齐黑箱**：验证单所价格单位/乘数隐性偏差与跨所基差合理性 | **Phase 3 单遍增量扫描**（产出 1s 中间价网格）+ 后置轻量化对齐脚本 | `audit/checks/price_grid.py`, `audit/cross_exchange_align.py` | 1s 网格构造（含 chrony/spec 屏蔽及实际扫描边界截断）及 10x 单位异常检测已在单元与 Phase 2 四所并发窗口验收通过 | 7 天每日产出 `mid_grid_<ex>_<date>.json.gz`，完成后直接离线运行跨所 1s 对齐与基差分布检验（零重新下载） | 跨所基差检验仅覆盖 2026-11-23 至 2026-11-29；`2026-11-30` 独立留出日严格保持未触碰 |
