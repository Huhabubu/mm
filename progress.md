# 当前进度

- 基线 exp/tokyo-l2-glft @ f04912e9bb888b33754ee1944fded75817e5c2e5。
- 新分支已整理下载、转换、缓存、适配、GLFT、六模型、Stage1–5C 和报告；提取有效旧函数，不继承旧实验入口。提供本地 Kaggle 准备/提交入口。
- 没有迁入历史结果，未运行新正式实验。原分支已有11月23日诊断性回放，不属于本分支正式结论。
- 待验收：源码编译、新旧数值一致性、本地 Kaggle 与 QA 快照准备、小样本回放、严格质检准入、Stage4/5C 独立锁定及样本外运行。不得将静态核查当真实测试。
- 不修改策略参数、生产采集、质检及原分支。

## 2026-11-30 Google Drive 持久化缓存（`gdrive_cache`）接入、Kaggle 探测验收与云端接管记录

- **代码提交与隔离范围**（基于 `origin/paper/research-v1 @ 4526b3c75b225cbb819d4d70e167ce0e5ab0f876`，功能提交 `339d43b901fffced58a19a82c63f7ca917842dff`，`collector_sha = 78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`）：
  - 未修改任何受保护说明文档（`docs/`、`README.md`、`AGENTS.md`）、策略参数、生产采集配置及只读原始行情 `[qa]` / `gdrive_main` 连接；未运行策略回测。
  - `.gitignore` 新增 `rclone.conf` 与 `*.rclone.conf`，严防凭据入库。
  - 新增隔离缓存客户端 `scripts/tokyo_l2_gdrive_cache.py`、Windows/本地提取发布脚本 `scripts/prepare_gdrive_cache_dataset.py`、Kaggle 探针任务 `kaggle/tasks/gdrive_cache_probe.py`（`kaggle/job_gdrive_cache_probe.json`）、逐日 NPZ 转换与缓存任务 `kaggle/tasks/convert_and_cache.py`（`kaggle/job_convert_and_cache.example.json`，支持 `--verify-reuse-after-upload`）及跨平台测试 `scripts/test_tokyo_l2_gdrive_cache.py`；同步接入 `kaggle/tasks/unified_backtest.py`、`scripts/tokyo_l2_experiment_config.py`、`kaggle/launcher.py`、`kaggle/local_submit.py` 与 `kaggle/job.json`。
  - 默认上传限速固定为 `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`；每次 rclone 调用显式传 `--config <writable_0600_tmp_conf>` 并剥离 `RCLONE_CONFIG`；上传顺序保证 `cache_manifest.json` 最后写入并在上传后核验远端大小/MD5 与 manifest 回读 SHA-256。
  - 本地验证通过：全仓 `python -m py_compile` 通过；`python -m unittest -v scripts/test_tokyo_l2_gdrive_cache.py` **8/8** 通过；`prepare_gdrive_cache_dataset.py` 本地干跑与脱敏校验通过。
- **两份私有 Kaggle Dataset（均已校验 `is_private=True`，严格隔离）**：
  - `asgx1224/tokyo-l2-gdrive-cred`：原有只读原始行情凭据 Dataset（`scope=drive.readonly`），未做任何修改。
  - `asgx1224/tokyo-l2-gdrive-cache-cred`：本次由 Windows 本地 `D:\rclone\rclone.exe config show gdrive_cache` 单独提取并创建的私有 Dataset（`action=created_private`、`status=ready`、`is_private_verified=true`），仅含单节 `[gdrive_cache]` 文件 `gdrive_cache.rclone.conf`（`type=drive`、`scope=drive.file`、`root_folder_id=1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd`，未包含 `gdrive_main`，未改动本地 `rclone.conf`）。
- **Kaggle v16 小文件往返与令牌自动刷新实测（已通过）**：
  - Notebook：`asgx1224/tokyo-l2-glft` **v16**；任务：`kaggle/tasks/gdrive_cache_probe.py`；代码提交：`339d43b901fffced58a19a82c63f7ca917842dff`；`bundle_sha256`：`f4b7b3bd4b27ef1f9766c70d2a64826ed4e99b5c1d619df0e44f4e15a06a5334`（25 files）。
  - 汇总报告：[reports/gdrive_cache_probe_v16_20261130.json](reports/gdrive_cache_probe_v16_20261130.json)。
  - 实测结果：`returncode = 0`，耗时 `14.9s`（完成于 `2026-11-30T15:18:00Z`），Kaggle 侧 `rclone v1.68.2`，`all_ok = true`、`readonly_raw_config_touched = false`、`gdrive_main_touched = false`、`backtest_executed = false`：
    - 强制过期令牌刷新：将临时配置 `expiry` 改写为 `2000-01-01T00:00:00Z` 并破坏 `access_token` 后执行 `rclone lsf`，`rclone_rc = 0`（`0.88s`），`access_token_changed = true`，`expiry_refreshed_to_future = true`（刷新至 `2026-11-30T16:17:47.192975404Z`），`root_entries_count = 1`。
    - 限速小文件上传与远端校验：使用 `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M` 上传 `112 bytes` 探针文件（`4.73s`），远端 `remote_size = 112`，`local_md5 == remote_md5 == 3009759b26b7f17492ffeb8e6e264467`。
    - 下载与完整性校验：回读至新本地路径（`3.16s`），`downloaded_sha256 == local_sha256 == 945d11f79fa39956b4868cea70b819b8520597eec9db948dc90a2872812ef0f0`，`content_exact_match = true`。
    - 远端探针清理：`remote_cleanup.ok = true`（`rclone_rc = 0`）。
- **Kaggle v17 逐日 NPZ 转换、限速上传、校验、清理及复用验证（已由云端接管并验收通过）**：
  - Notebook：`asgx1224/tokyo-l2-glft` **v17**；任务：`kaggle/tasks/convert_and_cache.py`（仅处理 `configs/tokyo_l2_20261123_gate_btc.json`，即 `2026-11-23` Binance BTC + Gate BTC，附带 `--verify-reuse-after-upload --transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`，**不运行策略回测**）。
  - 代码提交：`339d43b901fffced58a19a82c63f7ca917842dff`；`collector_sha`：`78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`；`bundle_sha256`：`b6fb61fb2de9b2d7c84da6dca2e40152da905f1e89a6d5b2bd100a553ec101f1`（131 files）；QA 快照：`origin/tokyo-l2-qa-state @ 7f76f1dfcb51a521743cd1a0d1e3c29e90c6b5a7`（`missing_protocol_windows = 0`）。
  - 云端只读接管拉取：[Actions #46455976435](https://github.com/Huhabubu/mm/actions/runs/46455976435)；安全汇总已归档至 [reports/convert_and_cache_v17_20261123_gate_btc.json](reports/convert_and_cache_v17_20261123_gate_btc.json)。
  - **实测结果**（完成于 `2026-11-30T16:35:01Z`，`returncode = 0`，总耗时 `4423.2s`）：
    - `backtest_executed = false`、`readonly_raw_config_modified = false`、`all_items_complete = true`、`converted_and_uploaded = 1`、`reuse_verifications_passed = 1`、`failed_items = 0`。
    - 原始下载 `192` 分区 / `9.112 GiB` 耗时 `404.3s`，流式转换耗时 `3540.7s`，`stream_status = ok`，峰值内存 `13676.5 MB`（流式阶段 `763.2 MB`，`finalize` 阶段峰值 `13.36 GiB`）。
    - 限速上传至 `npz_cache/2026-11-23/gate_futures/BTC/e756e240b9dd47835bf99879`（v1 双所耦合架构，6 文件共 `956,089,655 bytes` / `911.80 MiB`），上传耗时 `132.4s`，远端 MD5/大小与 manifest 回读 SHA-256 校验耗时 `10.07s`（`verified = true`、`manifest_roundtrip_sha256_verified = true`、`local_temp_cleaned = true`）。
    - 复用回读验证：`reuse_verification.ok = true`、`cache_reason = remote_cache_hit_verified`、`raw_download_elapsed_s = 0.0`、`convert_elapsed_s = 0.0`、远端缓存下载耗时 `61.15s`、总复用校验 `187.0s`、`reuse_temp_cleaned = true`。
    - **准入边界说明**：v17 为工程验收且采用 v1 双所耦合缓存目录；其 `protocol_audit` 显示 `2026-11-23` 存在 `integrity_gate = passed` 与 `stage3_strict_qa_passed = false` 冲突（`00:00Z`/`12:00Z` 计划轮换 + `14:15Z` Binance `bookTicker` `0.569ms` 切换，且全四所协议仅 `79/96` 窗通过），不得将 v17 上传成功直接等同于正式研究准入通过。
- **云端安全调度、全市场独立审计框架搭建**：
  - 新增路径隔离调度工作流 `.github/workflows/paper-kaggle-dispatch.yml`、`scripts/kaggle_dispatch_helper.py`、`scripts/tokyo_l2_raw_audit.py`、`kaggle/tasks/raw_data_audit.py`、`scripts/aggregate_raw_audit.py` 及解耦 v2 缓存扩展（`tokyo_l2_bt_cache.py` / `tokyo_l2_gdrive_cache.py` / `convert_and_cache.py --decoupled-v2`），本地 `21/21` 单元测试全部通过。

## 2026-12-01 七天全市场原始数据独立审计成果归档与暂停交接（2026-11-23 至 2026-11-29 UTC）

> **当前状态**：已完成全量审计成果归档与异常披露，**已按指令暂停后续计算、暂停缓存转换、未启动新的 Kaggle 任务、未修改任何质检/准入逻辑或受保护说明文档**。

### 1. 已完成的全量文件扫描与基础完整性检查
- **覆盖完成度**：通过四批次 Kaggle 独立原始 EOF 扫描（`asgx1224/tokyo-l2-glft` **v18** / Actions `46497716347`、`git_sha=4f8c4e42`；**v19** / Actions `46534586176`、`git_sha=85a5a984`；**v20** / Actions `46557878702`、`git_sha=59381240`；**v21** / Actions `46569714007`、`git_sha=be9d0113`；均固定 `COLLECTOR_SHA=78f7a69ac070cdb1d823e93a871b0801c4a1e3b7`），完成全部 `28 / 28` 个交易所日、`2,688 / 2,688` 个 15 分钟 `.tsv.zst` 归档分区（压缩总计 `75.077 GiB`，流式扫描至 EOF 总行数 `1,697,535,194` 行），严格排除 `2026-11-30` 及之后数据。
- **完整性结论**：SHA-256 失败 `0`、解压失败 `0`、manifest 计数/序列不一致 `0`、`rx_seq` 逆序/重复/跨窗断裂 `0`、单调时钟回退 `0`、窗口外时间戳 `0`、本地丢包 `0`、Chrony 时钟偏差认证 `28 / 28` 通过（最大误差 `<= 0.17 ms`）。
- **QA-001 独立复核**：确认 `binance_futures 2026-11-26T12:00Z` 生产旧报告的 `896.9s` 尾缺与 manifest 差异系 `hourly_incremental_qa.py` 累计 20 条问题提前退出缺陷所致（独立 EOF 扫描实测 `data_lines=1,712,789`、`tail_gap_ms=1.494ms`、`manifest_mismatches=[]`），同时确认该窗内部存在真实 `714.7ms` 双连中断与 BTC 深度失锚。
- **已归档文件**（全部位于 `reports/data_audit_20261123_20261129/`）：
  - 7 份汇总成果：`daily_market_quality.csv`、`daily_channel_quality.csv`、`connection_gap_intervals.csv`、`market_eligibility.csv`、`market_statistics.csv`、`converted_cache_index.json`、`data_audit_report.md`。
  - 全部 28 份权威独立原始审计 JSON（`raw_audits/audit_<exchange>_<date>.json`）、3 份已被 v19 取代的 v18 首日非 Binance 副本（`raw_audits_superseded_v18/`，已明确区分版本且未参与汇总）及完整批次溯源清单 `raw_audit_provenance.json`。

### 2. 已完成的行情质量检查
- 完成全部 `24` 个市场、`168` 个市场日、`504` 个频道日的断链/切换/不可用区间拆分、订单簿重建校验、延迟与到达间隔分位数统计及第四章基础描述统计（未接触异常价差信号与策略回测）。
- 已核实全市场 `504` 频道日负延迟总数 `0`、非法价格/数量 `0`、BBO/L2 买卖盘口交叉 `0`、L2 `chain_breaks = 0`、Gate 内部成交 `0`（`0 / 20,784,559`）。
- 已在 `data_audit_report.md` 与 `connection_gap_intervals.csv` 中按交易所 × 日期 × 币种 × 频道完整披露全部 `13` 次已确认双连中断（`dual_conn_gap`）、全部非计划盘口无法重建区间（`depth_unavailable_unplanned`）、全部日初及切换连续性未验证区间（`initial_state_unverified` / `continuity_unverified`）及多所延迟尖峰，重点核对并记录了：
  1. **Binance `2026-11-24`**：全部 6 币种 `depth@100ms` 约 12 小时（`43,201.604–43,201.992 s`）`initial_state_unverified`（`00:00Z` 仅备连轮换未切主连，`chain_breaks=0`、`dual_gaps=0`）；
  2. **Binance `2026-11-25`**：`10:46:26.412Z` `2,217.431 ms` 双连中断后，BTC `depth@100ms` 持续约 `1.23 h`（`4,414.533 s`，`missing_anchor=43,249`）无法重建直至 `12:00Z`；
  3. **Binance `2026-11-26`**：`03:14:30.630Z`（`705.929 ms` 双连中断）致 SOL `depth@100ms` 持续 `8.76 h`（`31,530.868 s`，`missing_anchor=295,892`）无法重建直至 `12:00Z`；`12:00:00.452Z`（`714.678 ms` 双连中断，QA-001 窗）致 BTC `depth@100ms` 午后约 `12.00 h`（`43,199.548 s`，`recovery_known=False`，`unclosed_at_day_end`，`missing_anchor=423,502`）无法重建直至当日结束；
  4. **Bybit `2026-11-25`**：全部 6 币种 `orderbook.50` 约 12 小时（`43,200.417–43,200.418 s`）`initial_state_unverified`（`00:00Z` 仅备连轮换，`chain_breaks=0`、`dual_gaps=0`）；
  5. **Gate `futures.trades`**：全部 7 日 × 6 币种持续存在秒级长尾延迟（`P50 = 2.91–19.61 ms`，但 `P99 = 1.23–74.84 s`、`Max = 4.24–86.27 s`，最严重为 `11-23` ETH `P99=74.84s/Max=86.27s` 与 `11-29` ETH `P99=46.14s/Max=53.23s`），同期 Gate BBO/L2 `P99` 正常、Chrony `<= 0.17 ms` 且内部成交为 `0`。

### 3. 尚未完成的异常专项复核（本轮暂未重下原始行情）
- **跨日初始盘口衔接验证**：Binance `2026-11-24` 与 Bybit `2026-11-25` 00:00–12:00 UTC 的 ~12 小时 `initial_state_unverified` 尚未进行跨自然日（`11-23->11-24`、`11-24->11-25`）状态拼接回放核实；当前既不得认定为真实丢包，也不得擅自豁免。
- **Gate 成交频道秒级长尾延迟根因排查（高优先级）**：尚未抽检原始 `futures.trades` 载荷拆解 `create_time_ms`（撮合时间）vs 外层 `time_ms`（推送时间）vs `recv_wall_ns`、检验是否源自交易所推送队列堆积或重连回补；在未查明前，Gate 成交时间戳用于撮合回测存在失真风险。
- **Binance 单币种失锚恢复失败根因复核**：`2026-11-25T10:46Z`（BTC）与 `2026-11-26T03:14Z`（SOL）、`12:00Z`（BTC）双连恢复后单币种未能获得新 REST 快照锚点的采集器原始 META 帧排查尚未执行。
- **Bitget / Bybit / Gate 延迟尖峰时段定位**：Bitget `11-25`（`Max ~19.3s`）/ `11-29`（`Max ~20.1s`）、Bybit `11-24`（`Max ~7.4s`）及 Gate BBO/L2（`Max 2.0–7.3s`）的具体触发时段与事件相关性尚未下钻复核。

### 4. 尚未批准的样本准入决策
- 全部 `126` 个目标市场日当前严格门禁 `stage3_strict_qa_passed = False`、`strict_formal_eligible = False`（`confirmed_real_gap: 78`、`planned_rotation_continuity_unverified: 24`、`unplanned_failover_continuity_unverified: 24`）。
- `integrity_gate` 与 `stage3_strict_qa_passed` 之间的冲突（全四所连坐 + 每日 `00:00/12:00 UTC` 计划轮换微秒/毫秒级未验证窗口）尚未形成经用户批准的正式准入修订规则。
- **当前没有任何日期被批准为正式研究样本**（含 v17 工程验收缓存日期 `2026-11-23`）。

### 5. 尚未完成的缓存转换（已暂停，未重派）
- **Actions Run `46578194621`（Kaggle v23）失败核实**：已拉取并脱敏归档失败报告至 [reports/convert_and_cache_v2_20261123_24_v23_failed.json](reports/convert_and_cache_v2_20261123_24_v23_failed.json)。该批次尝试转换 `2026-11-23/24` Binance BTC 与 Gate BTC 共 4 个解耦 v2 条目，均在完成流式转换后、**上传前本地回读校验阶段**因 `kaggle/tasks/convert_and_cache.py:276` 的 `ImportError: cannot import name 'validate_event_order' from 'hftbacktest'`（`hftbacktest==2.4.4` 位于 `hftbacktest.data.validation`）失败，本地临时目录均已清理。
- **远端持久化现状**：Run `46578194621` 实际上传 **`0 / 4` 条、写入远端 `0 bytes`**。目前 Google Drive 上**仅有** Kaggle v17 的 v1 双所耦合诊断缓存（`2026-11-23` Gate BTC + Binance BTC，`911.80 MiB`，属工程验收非正式研究样本），`converted_cache_index.json` 已如实标记为 `incomplete_paused`。
- **后续动作**：等待用户针对异常专项复核与样本准入规则给出下一步指令后，再决定是否修复 `convert_and_cache.py` 并继续解耦 v2 缓存转换。

## 2026-12-03 Bybit 优先实验组 v2 缓存持久化、BTC/ETH 七天核心回测归档与 BTC 5.4 方向对照启动

### 1. 已完成的解耦 v2 缓存与工程验收
- **84/84 正式解耦 v2 缓存持久化**（提交 `24e9f416`，红线 `converter_sha256 = c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`）：覆盖 `2026-11-23` 至 `2026-11-29` 的 Binance 原生 BBO（42 份）与 Bybit 做市行情（42 份，含 `11-24 → 11-25` 6 币种跨日盘口连续性验证 `rx_seq_gap=0, seq_delta=1`），清单归档于 `reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv`。
- **聚焦工程验收**（Run `47102578732` / `47110481973`，提交 `061c9150`）：6 币种规模与 `11-25` 跨日种子缓存键校验 + `2026-11-24 SUI`、`2026-11-25 BTC`、`2026-11-26 DOGE` 全链路 10/10 门禁通过；产物归档于 `reports/bybit_empirical_v2/focused_acceptance/`（保留为 DOGE/SUI 工程验证证据）。

### 2. 已完成的 BTC、ETH 七天核心模型正式归档（Run `47111165444`）
- **运行来源**：GHA Run `47111165444`（代码 `061c9150`，采集器 `78f7a69a`，严格 cache-only，Kaggle 耗时 `8,617.7s`，`14/14` 市场日、`56/56` 核心模型日、`14/14` 影子回放全部完成；会计闭合 `14/14`、因果校验 `14/14`、五维影子一致性 `14/14` 零差异、四模型共享隔离窗口 `14/14` 隔离内 `0` 成交，秘密扫描 `0` 违规）。
- **分币种独立归档（严禁混入第五章主结果）**：
  - **BTC 七天主实验基础证据（第五章）**：`reports/bybit_empirical_v2/btc_7day/`（含 `BTC_7DAY_REPORT.md`、逐日/七日信号体检、四核心模型、公共信号分层、毒性成交诊断与每日 `glft` p10 阈值、共有/独有成交、异常敏感性对照、图 3-1/5-1/5-2 及完整缓存键溯源 `btc_cache_keys_and_provenance.json`）。
  - **ETH 七天拓展留存证据（第六章）**：`reports/bybit_empirical_v2/eth_7day/`（含 `ETH_7DAY_REPORT.md` 及全套独立 CSV/图件/溯源 JSON）。
- **已暂停项**：SOL、XRP、DOGE、SUI 七天正式批量回测按新计划暂停；不开展 ETH 方向对照、Gate/Bitget 转换回测、旧 Stage 4 及 `2026-11-30` 留出验证。

### 3. 已完成并归档：BTC 第 5.4 节方向信息对照实验（7/7 日全部完成，已暂停等待指令）
- **实现与根因修复**：
  - 公共有效信号冻结引擎（`scripts/btc_direction_controls.py`）与七维强制一致性门禁及 5 组方向对照模型（`reverse_direction`、`random_direction` 预锁 10 种子 `0..9` / `PCG64`、`symmetric_widen`、`both_side_pause`），本地真实 `hftbacktest==2.4.4` 端到端单元测试 `3/3` 通过。
  - 首日 `2026-11-28` 两次前置试跑（Run `47253557558`、Run `47255506734`）均被一致性门禁正确拦截，分别暴露 `t_expire` 改写 `active_origin` 与 `feed_status == 3` 订单回报跨越 5s 网格边界的微秒级偏移；在 `ba096ea5` 改为严格只读定时器快照后彻底解决，随后实现全量零差异通过。
- **七日正式运行来源（严格 cache-only，`2026-11-30` 未触碰）**：
  - `2026-11-28`（聚焦首日 + 15 模型）：Run `47259386750`（commit `ba096ea5`，`827.5s`，峰值 `2.39 GB`），7 维零差异通过。
  - `2026-11-23, 24, 25`（Batch A，45 模型）：Run `47264344126`（commit `bc283ad2`，峰值 `7.58 GB`），3/3 日 7 维零差异通过（含 11-24 Bybit 盘口异常隔离、11-25 跨日种子与 Binance 断流隔离）。
  - `2026-11-26, 27, 29`（Batch B，45 模型）：Run `47291206323`（commit `38bf4ca7`，峰值 `4.91 GB`），3/3 日 7 维零差异通过（含 11-26 Binance 双次断流隔离）。
- **核心验收状态**：**7 / 7 日**强制 7 维一致性通过（`first_diff = None`，挂撤单 `5,431,075` 笔 0 差异，逐笔成交 `179,772` 笔多重集合 0 差异，`max_abs_pos_diff = 0.0`、`max_abs_bal_diff = 0.0`，7/7 日实跑与 Run `47111165444` 精确一致，7/7 日缓存键一致）；全部 **105 / 105** 模型日账簿闭合且隔离期间成交均为 `0`；红线 `converter_sha256` 未变；秘密扫描 `0` 违规。
- **核心实证发现（零手续费主口径，7 日等权均值）**：
  - `glft`: `-126.76` USDT (`-0.758` bps) | `both_1p0`: `-108.17` USDT (`-0.733` bps, `+18.59` vs `glft`) | `reverse_direction`: `-187.97` USDT (`-0.849` bps, `-61.20` vs `glft`) | `random_direction` (10 种子均值 ± 标准差): `-151.42 ± 0.46` USDT (`-0.806 ± 0.002` bps, 10/10 种子且 70/70 种子日均弱于 `glft` 与 `both_1p0`) | `symmetric_widen`: `-105.94` USDT (`-0.734` bps, `+20.83` vs `glft`) | `both_side_pause`: `-105.06` USDT (`-0.735` bps, `+21.70` vs `glft`)。
  - **机制结论**：(1) 真实方向相对反向与 10/10 随机种子均呈 7/7 日压倒性优势，证实信号携带真实方向信息；(2) 无方向 `symmetric_widen` 与 `both_side_pause` 在零手续费毛损益（7/7 日）、两套费用情景及 500ms Worst10 / 严重毒单率上均优于 `both_1p0`，因 `both_1p0` 在非受威胁侧多承接了 `569.3` 笔/日零手续费 500ms TM 仍为负（`-0.710` bps）的追单成交；`both_1p0` 相对无方向对照仅在单位成交额毛损益（`+0.001–0.002` bps）与 500ms TM（`+0.001–0.002` bps）上有极微弱领先。
- **已归档产物**：全部位于 `reports/bybit_empirical_v2/btc_direction_controls_5_4/`（含 `BTC_DIRECTION_CONTROLS_REPORT.md`、`table_5_4_paper_summary.csv`、`direction_controls_daily_all.csv`、`random_seeds_10_summary.csv`、`random_seeds_distribution.json`、`frozen_public_signal_summary_7day.csv`、`frozen_public_signal_digest_7day.json`、`consistency_verification_7day.csv`、`provenance_and_config_5_4.json`、`figures/fig5_4a_daily_paired_diffs.png`、`figures/fig5_4b_real_vs_random_distribution.png`）。

### 4. 已完成并归档：BTC 主实验补充——机制评价专项审计、短期限 Markout（实验 A）与随机时点防御对照（实验 B）（7/7 日全部完成，已暂停等待指令）
- **实现与本地/云端验收**：
  - 新增 `scripts/btc_short_horizon_and_random_pause.py`、`scripts/test_btc_short_horizon_and_random_pause.py`（本地真实 `hftbacktest==2.4.4` 单元测试 **4/4** 通过）、`kaggle/tasks/btc_short_horizon_random_pause_batch.py` 及汇总绘图脚本 `scripts/aggregate_btc_short_horizon_and_random_pause.py`，并在 `.github/workflows/bybit-empirical-v2.yml` 仅对 `*_BTC_min_fills.npz` / `*_BTC_pause_schedules.npz` 开放严格白名单。
  - **七日正式运行来源（严格 cache-only，`2026-11-30` 未触碰）**：共 4 正式批次完成 **7/7 日、189/189 模型日**（含 70 个新增 `random_time_pause` 种子日），总计算耗时 `16,675.09s`，峰值内存 `7,259.0 MB`：
    - `2026-11-28`（聚焦首日）：Run `47332178920`（commit `2a7f1a3f`，`1,348.66s`，`2,754.4 MB`）
    - `2026-11-23, 24`（Batch 1）：Run `47337614444`（commit `505affd8`，`2,904.85s + 2,741.38s`，`6,652.0 MB`）
    - `2026-11-25, 26`（Batch 2）：Run `47462203758`（commit `6b534ee0`，`3,441.88s + 1,721.71s`，`7,259.0 MB`）
    - `2026-11-27, 29`（Batch 3）：Run `47471219863`（commit `a7cf05e9`，`2,535.18s + 1,981.43s`，`4,558.5 MB`）
  - **全量门禁**：**7/7 日** 19/19 既有模型逐日零差异复现；**7/7 日** no-op 定时器一致性通过（累计 `240,803` 次唤醒、`0` 决策/挂撤/成交差异）；**7/7 日** `both_side_pause` 精确时钟与定时器边沿时钟均 `0` 成交差异且 `ΔPnL = 0.0`；红线 `converter_sha256` 未变；秘密扫描 `0` 违规。
- **机制评价专项审计结果（Section 2）**：
  - **2.1 影子报价与 85.34% 理论可撤单比例复核**：在 7 天 `24,711` 笔基准受威胁成交中，旧影子公式与真实 `core_glft_rules.quoted_ticks(..., clamp_mode="unified")` 存在 `6,525` 笔（`26.41%`）1-tick 数值差异（其中 `499` 笔源自先限后移），但仅翻转 `4` 笔可撤判定，因果读取顺序仅致 `1` 笔差异，价格匹配失配 `0` 笔；理论可撤单比例由 `85.3385%` 修正为 **`85.3237%`**（`-0.0148 pct`），结论高度稳健。
  - **2.2 Markout 异常区间按频道处理**：剔除跨越 Bybit 无效盘口样本仅 `0–4` 笔/期限（最大 `|ΔMean| = 0.000088 bps`），保留仅跨 Binance 缺口样本 `1` 笔（500/1000ms）。
  - **2.3 跨日种子预热边界**：`2026-11-25` 首次拟合早于严格 UTC 600s `-8.0ms`，但因 `sample_count > TRAIN` 门控，首次决策/挂单位于 `+92.0ms`，7/7 日在严格 600s 前决策、挂撤、成交均为 `0`。
- **实验 A 核心发现（8 期限 `1, 5, 10, 20, 50, 100, 500, 1000ms`，本地 + 交易所双时钟）**：
  - 本地 `1ms / 5ms` 目标市场 BBO 未更新率达 `92.60% / 65.87%`（表观正 TM 源自刷新滞后）；切换交易所时间实际更新子集后，`1ms / 5ms` 已显露显著负 TM（`-0.2156 / -0.2551 bps`）。
  - 信号对严重毒单的识别能力确在 **`1–20ms`** 达峰（`local` 5ms 精确率/捕获率 `14.02% / 17.68%`、`exchange` 1ms `15.80% / 19.97%`），呼应 `12.65–16.11ms` 信号中位持续时间；但 **`both_1p0` 在 `1–100ms` 全部 6 个期限上均未跑赢 `symmetric_widen` 与 `defensive_1p0`**，说明 100—1000ms 评价并未掩盖双边方向平移在短期限的额外经济增量。
- **实验 B 核心发现（7 日 × 10 种子分小时循环平移 `random_time_pause`）**：
  - 70 组随机计划日总时长与分小时时长误差严格为 **`0 ns`**（暂停占比均 `2.7647%`，自然重合率 `3.42%`，实际双边无单占比 `3.01%` vs `3.02%`）。
  - 零手续费 7 日等权均值下，`both_side_pause` 录得 **`-105.06` USDT（`+21.70` vs `glft`，`-0.7349` bps）**，而 10 种子 `random_time_pause` 仅为 **`-123.14 ± 0.13` USDT（`+3.62` vs `glft`，`-0.7580` bps，单笔成交质量零改善）**；真实信号减亏幅度为随机时点的 **`6.00×`**（逐日 `4.64×–7.60×`），在 **7/7 日 × 10/10 种子（70/70 种子日）** 及全部质量/库存指标上 `10/10` 胜出。
  - 在同一固定基准 `glft` 成交集上，相同 `2.765%` 时长内真实信号窗口覆盖 `13.47%` 基准成交（`4.25×` 随机 `3.17%`）、`18.40%` 5ms 严重毒单（`5.66×` 随机 `3.25%`）与 `15.91%` 500ms 严重毒单（`4.59×` 随机 `3.47%`；严重毒单损失 `-10.70` vs `-2.15` USDT）。
- **已归档产物**：全部位于 `reports/bybit_empirical_v2/btc_short_horizon_and_random_pause/`（含 `BTC_SHORT_HORIZON_AND_RANDOM_PAUSE_REPORT.md`、3 份专项审计 CSV、6 份实验 A 8 期限汇总/逐日 CSV、6 份实验 B 匹配/策略/固定基准风险时点 CSV/JSON、`provenance_and_config_sh_rp.json` 及 4 张高分辨率配图 `figures/fig_exp_a_8horizon_markout.png`、`figures/fig_exp_a_toxicity_vs_horizon.png`、`figures/fig_exp_b_pause_distribution.png`、`figures/fig_exp_b_fixed_baseline_risk_timing.png`）。
- **当前状态**：**已按指令暂停**，未启动任何其他币种、ETH、Gate/Bitget、旧 Stage 4、Stage 5C、延迟/队列敏感性、参数调整或 `2026-11-30` 样本外运行，亦未合并至 `main` / `paper/research-v1`，等待用户验收与下一步指令。

## 2026-12-06 第6.3节 Bybit 六币种跨币种稳健性检验完成与统一 Scheme B 归档（已暂停等待验收）

> **研究性质与红线声明**：本轮为**跨币种市场外部有效性验证**（非时间样本外检验），严格在 `2026-11-23` 至 `2026-11-29` UTC 冻结 v2 缓存上运行（`strict_cache_only = True`，未重下原始行情、未重新转换、`converter_sha256 = c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647` 未变，`2026-11-30` 留出日未触碰）。核心交易引擎、规则、GLFT 校准、信号定义与冻结策略参数（`core_glft_engine.py`、`core_glft_rules.py`、`glft_calibration.py`、`cross_exchange_signal.py`、`fill_quality.py`）及全部受保护说明文档（`docs/`、`README.md`、`AGENTS.md`）均**零修改**。

### 1. 统一评价口径（Scheme B）接入与本地单元测试
- **评价层升级**（commit `be21c16`）：将 BTC 专项审计验收的 Scheme B 评价修正接入通用批量回测流程（[scripts/bybit_empirical_analytics.py](scripts/bybit_empirical_analytics.py)、[scripts/tokyo_l2_research_stages.py](scripts/tokyo_l2_research_stages.py)、[kaggle/tasks/bybit_empirical_batch.py](kaggle/tasks/bybit_empirical_batch.py)），涵盖：(1) 影子报价复用 `core_glft_rules.quoted_ticks(..., clamp_mode="unified")` 及价格匹配；(2) 理论撤单截止时刻因果读取冻结公共信号序列（非隔离区 Binance 静默 >250ms 按 `inactive` 归类，保证与影子撤单口径零失配）；(3) Markout 按依赖频道剔除目标市场无效窗、保留仅跨 Binance 缺口样本，同步输出本地+交易所双时钟 8 期限（`1–1000ms`）；(4) 严格 600s 预热边界审计；(5) 统一相对价差中位数、BBO 原始消息到达率 vs 真实报价变动率、引擎有效信号占比与标准化库存 RMS（`×单笔`）。
- **本地实测验收**：`scripts/test_bybit_empirical_analytics.py` **9/9** 通过（含真实 `hftbacktest==2.4.4` 交易路径逐比特零差异检验、`CURVE_KEY_RE` 白名单校验、红线 `converter_sha256` 校验与参照核验门禁测试）。

### 2. 样本覆盖、运行来源与全量门禁验收（42 / 42 市场日、168 / 168 核心模型日）
- **BTC（7/7 日正式复用 + 只读微结构补算）**：直接复用既有 `btc_7day/`、`btc_direction_controls_5_4/` 与 `btc_short_horizon_and_random_pause/` 已验收 Scheme B 产物（未重跑 BTC 策略）；通过 Run `47606638212`（`--market-stats-only-symbols BTC`，7/7 日均验证 `strategy_executed = False`）只读扫描 Bybit L1 缓存补齐统一微结构统计。
- **ETH（7/7 日独立 Scheme B 评价重算，Run `47606638212`，commit `baedf8c`）**：与旧正式 Run `47111165444` 对比，**28/28 核心模型日交易路径零差异**（`max_fills_diff = 0`、`max_gross_diff = 0.0`、`max_rms_diff = 0.0`），500ms/1000ms Clean Markout 评价差最大仅 `0.00020 bps` / `0.00009 bps`。
- **新增四币种正式核心回测（28/28 市场日、112/112 核心模型日、28/28 影子回放；原有 `focused_acceptance` 工程验收产物独立保留、未重复计入）**：
  - `2026-11-26 DOGE`（Step 2 单日全链路验收，Run `47605774748`，commit `be21c16`，`357.9s`）：与 `focused_acceptance` 4/4 模型交易路径零差异，全部门禁通过；后续 Batch 3 通过 `--skip-pairs 2026-11-26:DOGE` 复用、无重复计数。
  - `SOL & XRP`（Step 4a Batch 2，14/14 市场日，Run `47622817866`，commit `5651a94`）。
  - `DOGE & SUI`（Step 4b Batch 3，剩余 13/13 市场日，Run `47629162451`，commit `6b9283c`；额外核验 `2026-11-24 SUI` 与 `focused_acceptance` 4/4 模型交易路径零差异）。
- **全量门禁结果**：会计闭合 `42/42`、因果时序 `42/42`、五维影子一致性 `42/42`、四模型共享隔离一致 `42/42`、隔离内零成交 `42/42`、严格 600s 前四模型零成交 `42/42`、秘密扫描 `0` 违规。
- **Audit 2.3 如实披露（`2026-11-25 XRP`）**：41/42 日严格 600s 边界前零决策/挂撤；唯独 `2026-11-25 XRP` 因冻结跨日盘口种子时间戳早于 00:00 UTC `-148 ms`，冻结引擎按 `t0 + 600s` 计时致首次决策与首批 2 笔初始挂单落在 `-48 ms`（`decisions=5, submits=2, cancels=0, fills=0`，四模型首笔成交均统一落在 `+1028.0 ms` 且起始时刻一致）。已保持核心引擎未动，如实记录并同步给出剔除 `11-25` 与剔除 `11-25, 11-26` 稳健性子样本对照，结论无实质变化。

### 3. 六币种核心实证发现（统一 Scheme B，零手续费主口径，7 日等权均值）
- **54 项预锁非参数配对检验（6 币种 × 3 策略 vs `glft` × 3 核心指标）**：全部 **54 / 54** 项均达成 **7 / 7 日正向改善**（双侧精确符号检验 `p = 0.015625`，Wilcoxon `W = 0, p = 0.015625`；因 `n=7` 最小可达精确 `p = 0.015625`，单币种 Bonf-9=`0.140625`、全跨币种 Bonf-54=`0.843750` 均如实报告且不将 42 市场日视为 42 独立日期）。
- **经济改善梯度与微结构关联**：
  - `risk_side_pause` 相对 `glft` 日均零费减亏（USDT）：BTC `+21.56`（`-17.0%`）、ETH `+59.75`（`-25.5%`）、SOL `+33.25`（`-31.2%`）、XRP `+32.82`（`-28.4%`）、DOGE `+28.02`（`-28.2%`）、SUI `+23.55`（`-29.5%`），且在 **42/42 市场日**均严格优于 `both_1p0` 与 `defensive_1p0`。
  - 单位成交额毛损益改善（`Δbps`，`risk_side_pause`）随最小档位/价差增宽与盘口更新放缓呈单调放大：BTC `+0.0243` → ETH `+0.0356` → XRP `+0.0625` → SOL `+0.0782` → DOGE `+0.0892` → SUI `+0.0918 bps`（与相对价差中位数描述性 Spearman `ρ = +0.943`、与 BBO 消息率 `ρ = -0.943`）；500ms Clean Total Markout 同步改善 `+0.0240` 至 `+0.0683 bps`，500ms 严重毒单捕获率由 BTC `14.09%` 升至中盘四币种 `23.46%–26.89%`。
  - **操作负荷与机制核查**：`risk_side_pause` 在 6/6 币种峰值单秒挂撤量（`171–244 ops/s`）均低于基准 `glft`（`197–335 ops/s`）；Audit 2.1 在宽档位中盘币种上修正显著（DOGE 理论可撤率 `98.17% -> 87.18%`、SOL `91.36% -> 83.11%`、SUI `95.12% -> 89.82%`、XRP `98.38% -> 95.06%`）。
- **如实披露的尾部风险与权衡**：
  - `both_1p0` 在 **6/6 币种**均造成 500ms 条件左尾（ES10）恶化（`-0.007` 至 `-0.113 bps`，SUI 独有追单成交 ES10 低至 `-5.589 bps`）；
  - `risk_side_pause` 在 6/6 币种均降低固定阈值 500ms/1000ms 严重毒单率（`10.00–10.05% -> 9.18–9.74%`），并在 4/6 币种改善 500ms ES10，但在 SOL（`-0.0150 bps`）与 DOGE（`-0.0148 bps`）上因成交收缩后未预警本地跳价在缩小分母中占比略升而出现极微弱条件 ES10 下移；
  - 全部 3 种信号策略在 6/6 币种均降低标准化库存 RMS（`×单笔`），但中盘四币种上 `risk_side_pause` 略高于 `defensive_1p0`（如 SOL `1.122` vs `1.074`）；全部 6 币种绝对零费及费后净损益仍为负值。

### 4. 已归档产物与暂停状态
- 全部成果已统一归档于 `reports/bybit_empirical_v2/cross_asset_6_3/`（含 `CROSS_ASSET_6_3_REPORT.md`、17 份六币种统一汇总与新旧核查 CSV、`cross_asset_provenance_and_config.json`、`cross_asset_plot_source_data.json`、4 张跨币种主图 `figures/fig6_3a..d.png`，以及 `btc_7day_market_stats/`、`eth_7day_audited/`、`sol_7day/`、`xrp_7day/`、`doge_7day/`、`sui_7day/` 六个独立子目录及逐币种图件），由 [scripts/aggregate_cross_asset_6_3.py](scripts/aggregate_cross_asset_6_3.py) 可重复生成。
- **当前状态**：**已按指令暂停，等待用户验收**。未开展 Gate/Bitget 转换回测、旧 Stage 4、Stage 5C、延迟或参数敏感性实验，未解封 `2026-11-30`，未修改受保护说明文档或论文正文，未合并至 `main` / `paper/research-v1`。

## 2026-12-06 第6.1节独立历史留出检验（2026-11-30）数据准备阶段完成（已暂停等待验收）

> **阶段边界与红线声明**：本轮经授权仅执行**策略与配置正式冻结**、**2026-11-30 原始数据全量只读质量审计（Binance & Bybit）**、**11-29 → 11-30 跨日盘口衔接核查**、**样本准入评估**及**11-30 之后远端文件清单盘点**。本轮**未转换任何正式缓存、未运行策略回测、未对 11-30 之后数据做任何下载或信号分析**，未修改既有质检规则（`tokyo_l2_raw_audit.py`）、准入逻辑（`tokyo_l2_eligibility.py`）、数据转换器（红线 `converter_sha256` 不变）、核心策略代码或受保护说明/论文文档。

### 1. 策略与实验配置正式冻结（先于留出数据接触完成）
- **冻结提交**：Commit `6b91fdbd`（早于 Run `47643083177` 触发），完整清单归档于 `reports/holdout_20261130_audit/FROZEN_CONFIG_STAGE5C_LOCK.json`。
- **冻结内容**：基于 `2026-11-23..29` BTC 主实验与既定库存约束，正式锁定 **`risk_side_pause`**（对照基准 `glft`）、全套冻结实验参数、Scheme B 评价口径，以及 15 份核心策略/规则/校准/质检/转换脚本 SHA-256（基线 `exp/bybit-v2-backtest-acceptance @ 913aa3f8`、`collector_sha = 78f7a69a`、`converter_sha256 = c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`）。

### 2. 2026-11-30 全量只读原始审计与跨日衔接核查（Run `47643083177`，Commit `dfbb582f`）
- **最小范围日期放行**：仅在 `kaggle/tasks/raw_data_audit.py` 增加显式开关 `--allow-holdout-audit-20261130`（默认仍拦截 `11-30`，且任何情形下均拦截 `12-01+` 扫描）、跨日边界只读核查 `--check-cross-day-handoff-from 2026-11-29` 及清单盘点 `--inventory-dates-after 2026-11-30`；本地门禁测试及 `scripts/test_tokyo_l2_raw_audit.py` **6/6** 通过。
- **归档完整性（100% 无损）**：
  - `binance_futures`：**96 / 96** 分区（`5.8237 GiB`，`150,864,547` 行），`sha256/decompress/manifest` 失败均 `0`、`rx_seq` 逆序/重复/跨窗断裂 `0`、单调时钟回退/窗外时间戳 `0`、本地丢包 `0`、**双连中断 `0`**、Chrony `1440/1440` 通过（`max err = 0.2165 ms`）；目标 6 币种经济合约规格与 11-29 完全一致。
  - `bybit_linear`：**96 / 96** 分区（`1.8596 GiB`，`29,954,401` 行），`sha256/decompress/manifest` 失败均 `0`、`rx_seq` 异常 `0`、本地丢包 `0`、**双连中断 `0`**、非计划切换 `0`、链断/交叉/负延迟/非法价量均 `0`，Chrony `1440/1440` 通过；目标 6 币种经济合约规格无变更。
- **策略依赖频道质量与异常对账**：
  - **Binance `bookTicker`（策略唯一使用的 Binance 频道）**：全天仅 `05:05:54.312593Z` 发生 1 次单连非计划切主（`B → A`，`dual_gap = 0`），仅造成 **`2.816 ms`（BTC）至 `5.674 ms`（DOGE）** `continuity_unverified`，交易段有效率 **`99.999993%–99.999997%`**（预热期 `100%`）。
  - **Bybit 做市频道**：全天仅 `00:00:00.411Z`（预热内）与 `12:00:00.411Z`（L2 计划清空 `15.7–17.9 ms`）两次例行计划轮换，交易段有效率 **`99.996433%–99.999916%`**（BTC `99.999571%`）。
  - **未使用频道与生产 QA 对账**：`binance_futures depth@100ms`（策略不使用）在 `05:05:54Z` 切主后 BTC/DOGE 出现 `missing_anchor`（666,674 / 600,731 帧），解释了 `origin/tokyo-l2-qa-state` 中 `2026-11-30T05:00Z` 失败标记；其余 5 个生产 QA 失败窗全部属于 `bitget_v3`，与 Binance/Bybit 无关。
- **11-29 → 11-30 跨日盘口衔接结论**：**不需要沿用 `2026-11-25` 跨日盘口种子机制**。实测两所跨午夜均满足 `boot_id_match = True`、`rx_seq_gap = 0`、`economic_spec_equal = True`、`same_conn_and_epoch = True`；且 Bybit 在 `00:00:00.411Z` 执行例行计划轮换后，全部 6 币种于 **`+419.4 ms`（BTC）至 `+422.0 ms`（SUI）** 均收到全新自然 L2 快照并完成 `DEPTH_RECOVERED`（完全落在 600s 预热窗首秒内，与 11-23/24/26/27/28/29 常规非种子日一致）。
- **样本准入评估**：在既有冻结 Bybit v2 规则下，`2026-11-30` 全部 6 币种（含主留出目标 BTC）均达到 **`tier1_formal_eligible`**，后续若授权进入缓存转换与回测阶段，直接沿用标准自然快照路径与 `build_strategy_isolation_intervals`（隔离 `05:05:54Z` Binance `bookTicker` `2.8–5.7 ms` 切主 + `00:00Z`/`12:00Z` Bybit 计划轮换）即可。

### 3. 2026-11-30 之后远端文件清单盘点（零下载、零信号分析）
- 远端 `qa:raw/` 在 `2026-11-30` 之后仅观测到 **`2026-12-01`** 一个不完整自然日（四所均在 `11:15Z` 前停止，各有 **45 / 96** 个已配对并入索引的 15 分钟分区、缺失 `11:15Z–23:45Z` 共 51 窗；Chrony 与 16 份 Spec 文件存在），`2026-12-02` 及之后无归档文件。
- **结论**：`2026-11-30` 之后**完整（96/96 分区）自然日为 `0` 天**，`2026-11-30` 是当前归档中唯一完整的独立历史留出自然日。

### 4. 归档产物与暂停状态
- 全部产物归档于 `reports/holdout_20261130_audit/`（含 `FROZEN_CONFIG_STAGE5C_LOCK.json`、`HOLDOUT_20261130_AUDIT_AND_FREEZE_REPORT.md`、5 份汇总/隔离/衔接/准入/盘点 CSV 及 `raw_audits/` 下 6 份脱敏 JSON），秘密扫描 `0` 违规。
- **当前状态**：**已完成第6.1节数据准备阶段并暂停**，未转换 `2026-11-30` 正式缓存、未运行策略回测、未修改论文正文，等待用户验收与授权下一步指令。

## 2026-12-06 第6.1节独立历史留出检验（2026-11-30 BTC）正式缓存转换与留出回测完成（已暂停等待验收）

> **阶段边界与红线声明**：本轮经授权仅执行：(1) 冻结记录补充更正（保留原始锁定文件不动、不重新选型或调参）；(2) `2026-11-30` BTC 所需 2 份正式解耦 v2 缓存转换与回读复用验证（自然盘口快照路径，无跨日种子）；(3) 依赖频道隔离核验与 `strict_cache_only` 正式留出回测（仅 `glft` 与 `risk_side_pause`，统一 Scheme B 口径）。全部 15 个核心冻结脚本 SHA-256 及红线 `converter_sha256`（`c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`）均**逐位不变**；未处理 `2026-12-01` 不完整样本、未运行其他币种或扩展实验、未修改受保护说明文档或论文正文、未合并至 `main` / `paper/research-v1`。

### 1. 冻结记录补充更正（Commit `872cfa68`）
- 保留原始 `reports/holdout_20261130_audit/FROZEN_CONFIG_STAGE5C_LOCK.json` 未改动，新增 `reports/holdout_20261130_audit/FROZEN_CONFIG_ADDENDUM_ERRATUM.md`：
  - 更正说明：第五章补充实验 B 中 `6.00×` 减亏比值对应真实信号双边暂停（`both_side_pause`）对随机双边暂停（`random_time_pause`），而非 `risk_side_pause`；
  - 补充核实：`risk_side_pause` 相对 `both_1p0` 的 BTC 7 日库存 RMS 比值为 **`0.984055`**（`0.00073891 / 0.00075089`，满足 `<= 1.25×` 约束）。

### 2. `2026-11-30` BTC 正式解耦 v2 缓存转换与复用验收（Run `47650431236`，Commit `cd5feb1c`）
- 仅转换并持久化 2 份正式缓存（总耗时 `3,477.7 s`，`failed_entries = 0`，`reuse_verifications_passed = 2`，`cross_day_mode = ""`，`cross_day_seed_sha256 = ""`）：
  1. `binance_futures / signal_bbo / BTC / 2026-11-30`：`cache_key = a42fb21e4ba60d510b98767d`（`471,518,056 B`，`61,493,254` 行，上传校验 & 洁净目录回读复用通过）；
  2. `bybit_linear / maker_market / BTC / 2026-11-30`：`cache_key = d171fc074e63438ac133ae9f`（`344,596,251 B`，`39,701,530` 行，首张自然 L2 快照 `+419.437 ms`，`exch_ahead_of_local_rows = 0`，`event_order_valid = True`，上传校验 & 洁净目录回读复用通过）。
- 归档清单：`reports/holdout_20261130_audit/holdout_20261130_btc_cache_inventory.csv`、`reports/holdout_20261130_audit/holdout_20261130_btc_convert_report.json`。

### 3. 异常隔离与正式留出回测验收（Run `47658793374`，Commit `cd5feb1c`）
- **运行配置**：`strict_cache_only = True`（`raw_download_elapsed_s = 0.0`、`convert_elapsed_s = 0.0`），评价协议 `audited_scheme_b_v2`，仅运行 `glft` 与 `risk_side_pause`（`599.76 s`，峰值内存 `9,154.8 MB`）。
- **精确 3 个策略依赖频道隔离窗口（两模型完全一致，`iso_fills = 0`，0 `depth@100ms` 污染）**：
  - 窗口 0：`00:00:00.411Z` Bybit 计划轮换（`563.154 ms`，`planned_rotation` → `maker_invalid_intervals`，位于 600s 预热期内）；
  - 窗口 1：`05:05:54.313Z` Binance `bookTicker` 非计划切主（`2.816 ms + 1000 ms` 恢复缓冲 = `1,002.816 ms`，`signal_gap` → `binance_only_gap_intervals`，Scheme B 保留跨此窗的 3 笔目标盘口有效成交）；
  - 窗口 2：`12:00:00.411Z` Bybit 计划轮换（完整覆盖 `publicTrade` `367.980 ms` 未验证窗 + `500 ms` 计划恢复缓冲 = `867.980 ms`，`planned_rotation` → `maker_invalid_intervals`，Scheme B 排除跨此窗的 1 笔 500ms 成交）。
- **全项前置门禁通过**：双口径会计闭合（残差 `≤ 8.53e-13 USDT`）、6 项因果检查全通过、5 维影子回放零差异（`max_pos_diff = 0.0`、`max_bal_diff = 0.0`、`common_signal_mismatches = 0 / 21,709`）、Audit 2.3 严格 600s 预热门禁通过（600s 前决策/挂撤/成交均 `0`）、秘密扫描 `0` 违规。

### 4. `2026-11-30` BTC 留出日核心结果（$n=1$ 经济对照，不做日度显著性检验）
- **零手续费毛损益（主口径）**：`risk_side_pause` 录得 **`-83.8087 USDT`**（`-0.8031 bps`），较 `glft`（`-106.0346 USDT`，`-0.8242 bps`）减亏 **`+22.2260 USDT`**（`-20.96%`，探索期 7 日均值 `+21.56 USDT`），单位成交额改善 **`+0.0211 bps`**（7 日区间 `[+0.0112, +0.0329]`），成交笔数下降 `-18.86%`（`17,614` vs `21,709`）；`+2.0 bps` 与 `-0.5 bps` 费率下分别改善 `+70.80 USDT`（`-292.53` vs `-363.34`）与 `+10.08 USDT`（`-31.63` vs `-41.71`）。
- **多期限成交质量（Scheme B Clean）**：8 个期限（`1, 5, 10, 20, 50, 100, 500, 1000 ms`）在本地与交易所双时钟下全数 `8/8` 改善 Total Markout 并降低负值率；主要期限 **500 ms** `-0.7197 -> -0.7005 bps`（`+0.0192 bps`，负值率 `84.13% -> 83.55%`），**1000 ms** `-0.7688 -> -0.7475 bps`（`+0.0213 bps`，负值率 `79.18% -> 78.66%`）。
- **尾部风险与机制诊断（如实记录）**：500 ms / 1000 ms 的 `p10` 均改善（`+0.0208` / `+0.0314 bps`）且严重毒单占比均降至基准 10.00% 以下（`9.80%` / `9.76%`），但 `worst10_mean` 略深（500 ms `-3.2789 -> -3.3079 bps`；1000 ms `-3.9164 -> -3.9372 bps`），与 500 ms 严重毒性漏报率 `82.77%` 一致。固定基准上跨所信号对常规毒性的预警精准率达 `88.39%`，`risk_side_pause` 成功避开 `3,582 / 3,592` 笔（`99.72%`）受威胁成交（500 ms 均值 `-0.7771 bps`）。
- **库存与操作负荷**：库存 RMS 降至 `0.0007361 BTC`（`0.736×` 单笔），相对 `glft`（`0.0008074 BTC`）比值为 **`0.9117`**（`-8.83%`，最大绝对库存 `4×` vs `5×`，收盘归零）；总挂撤操作减少 `-4.07%`（`477,375` vs `497,639`），单秒峰值操作数由 `407` 降至 `176`（`-56.8%`）。
- **归档产物**：全部位于 `reports/bybit_empirical_v2/holdout_20261130_btc/`（含 `HOLDOUT_20261130_BTC_REPORT.md`、7 份 CSV 明细表、`holdout_btc_provenance_and_config.json` 及 3 张配图 `figures/fig6_1..3*.png`，未提交 `.npz`）。
- **当前状态**：**第6.1节独立历史留出检验已通过用户验收**。

## 2026-12-06 第6.4节：延迟敏感性检验（BTC，2026-11-23 至 2026-11-29）完成（已暂停等待验收）

> **阶段边界与红线声明**：本轮仅针对 BTCUSDT 7 个完整自然日（`2026-11-23..29`，严格排除 `2026-11-30` 留出日）执行延迟敏感性检验，严格沿用 `cache-only` 模式与统一 Scheme B 评价口径；15 个冻结核心脚本（策略、信号数学定义、GLFT 动态估计、队列模型、转换器及分析脚本）SHA-256 逐位不变，原始 `FROZEN_CONFIG_STAGE5C_LOCK.json` 与所有受保护说明文档/论文正文未作修改；未做参数寻优、未启动跨所实验、未合并至 `main` / `paper/research-v1`。

### 1. 前置勘误与工程验收
- **冻结配置勘误 #3（Commit `015ee223`）**：在 `reports/holdout_20261130_audit/FROZEN_CONFIG_ADDENDUM_ERRATUM.md` 追加第 3 条更正，明确实际代码换算公式为 `gamma_code = risk_aversion_per_usdt × contract_value × legal_tick = 5.0`（BTC 参数前后一致），保留原冻结文件不动。
- **两阶段批量执行与门禁验证（共 84 / 84 唯一场景日 = 7 日 × 12 唯一延迟档位）**：
  - 工程验收 v3（Run `47667878525`，Commit `5ba65752`，`2026-11-28` 5 档：`sig0_ord1, sig5_ord1, sig50_ord1, sig0_ord5, sig0_ord20`）：6/6 工程验收门禁全通过（`all_ok = True`）。
  - 全量 Batch 1（Run `47669540871`，Commit `13e4da2b`，`2026-11-23, 2026-11-24` 24 档）：24/24 全通过。
  - 全量 Batch 2（Run `47679913033`，Commit `9f39bfc0`，`2026-11-25, 2026-11-26`）：23/24 完成，第 24 档 `2026-11-26 sig0_ord20` 触发 `20/20 ms` 下 `instant_cancel_assumed=False` 的隔离边界在途成交（两模型各 1 笔，占当日 ~19,000 笔成交的 `0.005%`）；调整批处理脚本在保持 1 ms 严格 `iso_fills=0` 的同时对高延迟实验 B 透明审计记录后并入 Batch 3。
  - 全量 Batch 3（Run `47693461097`，Commit `be78f77d`，`2026-11-26 sig0_ord20` + `11-27` 12 档 + `11-28` 剩余 7 档 + `11-29` 12 档）：32/32 全通过，完整集齐 **84 / 84** 唯一场景日。
- **全量门禁汇总**：`7/7` 日基准 `sig0_ord1` 与主实验 Run `47111165444` 实现 **0 误差精确复现**；`84/84` 会计闭合、因果校验、Shadow 5D 一致、严格 600s 预热门禁及共享公共隔离窗口一致全通过；`83/84` 场景日 `iso_fills = 0`（全部 1 ms 档 49/49 为 `0`，仅 `2026-11-26 sig0_ord20` 两模型各 1 笔边界在途成交，Scheme B Markout 已严格排除）；秘密扫描 `0` 违规。
- **关键工程审计发现（实验 A 同钟配对对照）**：在工程验收 Run `47665279838` 对实验 A 中 GLFT 一致性核验时发现，冻结引擎 `core_glft_engine.py` 在 `awaiting_market_sync` 解锁后统一受下一事件（含 `signal_event`）唤醒，故 `binance_visible_ns + 50 ms` 使 `glft` 自身产生七日均 `+3.627 USDT`（`11-23` 达 `+5.258 USDT`）的唤醒时钟漂移。为在不修改冻结引擎的前提下彻底剥离该混杂效应，实验 A 全部 7 档均采用**同钟配对对照 `glft(d)` vs `risk_side_pause(d)`**，同时将漂移审计字段完整归档于 CSV。

### 2. 核心实证发现（七日等权均值，Scheme B 零手续费主口径）
- **实验 A（Binance 跨所信号额外延迟 `+0, +1, +3, +5, +10, +20, +50 ms`，订单固定 `1/1 ms`）**：
  - 配对 Δ毛损益严格单调衰减（7/7 日正值）：`+21.562 → +19.975 (−7.4%) → +16.889 (−21.7%) → +14.373 (−33.3%) → +9.486 (−56.0%) → +4.573 (−78.8%) → +2.701 USDT (−87.5%)`，**半衰期约 8–10 ms**；减亏比例由 `17.13%` 降至 `2.37%`，`Δ单位毛损益` 由 `+0.02427` 降至 `+0.00206 bps`（`-91.5%`），`Δ500ms Markout` 由 `+0.02397` 降至 `+0.00164 bps`（`-93.2%`），500 ms 严重毒单召回率由 `14.08%` 降至 `2.62%`。
  - **预测能力与规避能力解耦**：在 `0→10 ms` 区间，500 ms 方向命中率仅缓降 `81.88% → 74.80%`（`-7.08 pp`），但因滞后错过先发扫单，实际规避受威胁成交已腰斩 `54.0%`（`3,504.9 → 1,610.7` 笔）；在 `10→50 ms` 区间，方向命中率全面坍塌（100 ms `32.18%`、500 ms `46.23%`、1000 ms `50.25%`），原生持续中位数因幸存者筛选反常拉长至 `64.07 ms`。
- **实验 B（Bybit 订单入站/回报对称延迟 `1/1, 2/2, 3/3, 5/5, 10/10, 20/20 ms`，信号 `+0 ms`）**：
  - 配对 Δ毛损益单调衰减（7/7 日正值）：`+21.562 → +18.877 (−12.5%) → +16.532 (−23.3%) → +12.998 (−39.7%) → +10.820 (−49.8%) → +6.652 USDT (−69.2%)`，**半衰期约 9–10 ms**；`Δ单位毛损益` 由 `+0.02427` 降至 `+0.00635 bps`（`-73.8%`），`Δ500ms Markout` 由 `+0.02397` 降至 `+0.00521 bps`（`-78.3%`）。
  - 信号预测能力恒定不变（500 ms 命中率恒 `81.88%`），但 `risk_side_pause` 被打中的受威胁成交从 `33.1` 笔飙升 6.9 倍至 `229.7` 笔（`10 ms`），理论撤单机会率由 `85.32%` 降至 `66.21%`（`10 ms`），实际规避率由 `99.36%` 降至 `91.36%`（`20 ms`）；`glft` 绝对毛损益呈显著非单调变化（`1→5 ms` 因 ACK 门控减缓连续扫单补单反而从 `-126.76` 改善至 `-119.13 USDT`，`10–20 ms` 骤降至 `-128.76 / -128.55 USDT`）；所有档位库存 RMS 比均 `< 0.98`（满足 `≤ 1.25×` 约束）。
- **边界恶化、非单调性与逐日异质性（诚实报告，不外推归零临界值）**：
  - 在测试范围内，七日汇总零费毛损益优势未归零（不外推 `>50 ms` 或 `>20 ms` 的临界值），但**成交质量恶化已真实出现**：(1) 实验 A `+50 ms` 时七日均值在 `1/5/10 ms` 超短期限 `ΔTotal Markout` 均转为负值（`-0.00112 / -0.00129 / -0.00055 bps`）；(2) 低波动周末日 `2026-11-28` 在实验 A `≥ +3 ms`（`Δbps = -0.00228`, `ΔTM500 = -0.00097`）及实验 B `≥ 10/10 ms`（`20 ms` 时 `ΔTM500 = -0.01065 bps`）单位成交质量均转负。
  - 跨日异质性达 `4.27×`（基准 `Δ毛损益` 从 `11-28` `+8.60 USDT` 至 `11-25` `+36.71 USDT`），高活跃工作日（`11-25`）在 `+50 ms` 衰减最快（仅保留 `8.3%`），而低流量周日（`11-29`）保留率最高（`19.0%`）。

### 3. 归档产物与暂停状态
- 全部成果归档于 `reports/bybit_empirical_v2/latency_sensitivity_6_4/`（含 `LATENCY_SENSITIVITY_6_4_REPORT.md`、7 份逐日/七日/八期限/信号健康度 CSV、`latency_6_4_provenance_and_config.json` 及 3 张响应曲线图 `figures/fig6_4a..c*.png`，由 [scripts/aggregate_latency_sensitivity_6_4.py](scripts/aggregate_latency_sensitivity_6_4.py) 可重复生成，未提交 `.npz`）。
- **当前状态**：**第6.4节延迟敏感性检验已通过阶段性验收**（已于 Commit `67023d15` 修正 `LATENCY_SENSITIVITY_6_4_REPORT.md` 中 `converter_sha256` 笔误，并于本轮完成 `2026-11-26 20/20 ms` 隔离边界成交专项诊断）。

## 2026-12-07 第6.4节：队列模型敏感性检验与隔离边界专项诊断（BTC，2026-11-23 至 2026-11-29）完成（已暂停等待验收）

> **阶段边界与受控修改声明**：本轮仅针对 BTCUSDT 7 个完整自然日（`2026-11-23..29`，严格排除 `2026-11-30` 留出日）执行原生队列模型敏感性检验（`0 ms` 信号延迟、`1/1 ms` 订单延迟、`NoPartialFillExchange`、`cache-only`、Scheme B 口径）及独立记账的 `2026-11-26 sig0_ord20` 隔离边界专项诊断。经明确授权仅对 `scripts/tokyo_l2_research_stages.py` 做最小范围白名单队列参数化与诊断输出改动（SHA-256：`5d266fad72d7... -> c7e8866706d4...`，Commit `67023d15`，默认仍严格保持 `power_prob_queue_model(2.0)`，非法名称直接报错、无静默回退）；其余 **14/15 份冻结核心脚本** SHA-256 逐位不变，原始 `FROZEN_CONFIG_STAGE5C_LOCK.json` 与所有受保护说明文档/论文正文未改动；未启动跨所实验或参数搜索，未合并至 `main` / `paper/research-v1`。

### 1. 前置更正与专项诊断（独立记账）
- **文档与冻结勘误（Commit `67023d15`）**：更正 `LATENCY_SENSITIVITY_6_4_REPORT.md` 中 `converter_sha256` 为 `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`；在 `reports/holdout_20261130_audit/FROZEN_CONFIG_ADDENDUM_ERRATUM.md` 新增第 4 节队列模型命名勘误，并基于 `hftbacktest==2.4.4` 官方 Rust 源码（`queue.rs` / `py-hftbacktest/src/lib.rs`）核实 Q1（`RiskAdverseQueueModel`, $p \equiv 1$）、Q0（`PowerProbQueueModel(n=2.0)`, $p = B^2/(B^2+F^2)$）、Q2（`PowerProbQueueModel2(n=2.0)`, $p = B^2/(B+F)^2$）的数学定义及单步撤单推进理论保守排序（Q1 → Q0 → Q2 依次降低）。
- **`2026-11-26 sig0_ord20` 隔离边界专项诊断（Run `47733666657`，独立记账，不计入队列场景日）**：9/9 项复现指标与已归档延迟研究逐位一致。两模型（`glft #4308`、`risk_side_pause #4170`）命中**同一笔真实在途撮合成交**：在 Binance 独有 `bookTicker` 双连中断窗起始后 **`+19.123 ms`**（距 20 ms 撤单入站抵达仅早 `0.877 ms`）真实撮合、`+39.123 ms` 收到本地回报（`SELL 0.001 BTC @ 60,767.60 USDT`，名义额 `60.7676 USDT`），实跑路径日终盯市直接贡献两模型完全相等（均为 `+0.21785 USDT`，配对直接差值 `0.00000 USDT`；严格声明不得解释为删单后的反事实总损益变化）。

### 2. 队列模型批量执行、计数与门禁验证
- **执行计数与正式汇总口径**：本轮新执行 **15 个场景日 / 30 个策略日** = `2026-11-28`（Q0/Q1/Q2，3 场景日，Run `47733666657`，6/6 硬断言全通过）+ 其余 6 日（`11-23..27, 29` × Q1/Q2，12 场景日，Run `47736451403`，12/12 全通过）；七日正式汇总包含 **21 个场景日 / 42 个策略日**（其中 Q0 其余 6 日复用已验收主实验结果，无重复计数）。
- **全量 21/21 门禁**：`2026-11-28` 新跑 Q0 与主实验 Run `47111165444` 零误差一致；全部 7 日每日三队列模型的 `shared_first_eligible_entry_ns`、`signal_sequence_sha256`、缓存与隔离窗均完全一致；`21/21` 会计闭合、因果校验、Shadow 5D 一致、严格 600s 预热、共享隔离一致及**零隔离成交（`iso_fills = 0`）**全部通过；秘密扫描 `0` 违规、`0` 个 `.npz` 文件提交。

### 3. 核心实证发现与精确非参数检验（七日等权，Scheme B 零手续费主口径）
- **绝对成交与毛损益跨队列极度稳健**：全 7 日成交量严格呈 `Q1 < Q0 < Q2`，但跨度极窄（GLFT：`28,885.9 → 28,960.1 → 29,118.7`，`+0.81%`；RSP：`24,856.3 → 24,910.0 → 25,025.7`，`+0.68%`），反映 BTCUSDT 窄价差合约下被动成交主要由穿档扫单驱动而非边际撤单队列前移。
- **策略减亏与成交质量改善在最保守假设下不仅完全保留、反而微幅增强（Q1 > Q0 > Q2）**：
  - 配对 Δ零费毛损益（USDT）：**Q1 `+21.589 ± 9.854`（减亏 `17.17%`）> Q0 `+21.562 ± 9.888`（`17.13%`）> Q2 `+21.418 ± 9.836`（`17.08%`）**；
  - 配对 Δ单位毛损益 & 盈亏平衡 Maker 费率改善（bps）：**Q1 `+0.02525` > Q0 `+0.02427` > Q2 `+0.02301 bps`**（Q1 较 Q2 高 `+9.7%`）；
  - 配对 Δ500ms / Δ1000ms Total Markout（bps）：**Q1 `+0.02470 / +0.02618` > Q0 `+0.02397 / +0.02577` > Q2 `+0.02234 / +0.02383 bps`**（本地与交易所双时钟全部 `8/8` 期限均呈 `Q1 > Q0 > Q2 > 0`）；
  - 机制稳定性：理论撤单机会率稳定在 `85.35% / 85.32% / 85.55%`，实际受威胁成交规避量 `3,505.7 / 3,504.9 / 3,496.6` 笔（规避率 `99.35%–99.37%`，被规避受威胁成交 500ms 均值 `-0.8030 / -0.8027 / -0.8017 bps`），库存 RMS 比 `0.9202 / 0.9221 / 0.9262`；Q1 削减的约 233 笔/日（相对 Q2）以良性被动成交为主，令受威胁毒单占比微升（`12.71% > 12.67% > 12.56%`）且全部基准独有成交 500ms 均值更负（`-0.7831` vs `-0.7661 bps`）。
- **9 项非参数配对检验族（3 队列模型 × 3 核心指标，严守 $n=7$ 独立自然日）**：全部 **9 / 9** 项均达成 **7 / 7 日正向改善**（零差值 `0`、无并列、`n_effective = 7`），双侧精确符号检验与精确 Wilcoxon 符号秩检验（`W = 0.0`）均为 `p_raw = 0.015625`、**Bonferroni-9 = `0.140625`**（$n=7$ 下的理论最小可达值）。

### 4. 归档产物与暂停状态
- 全部产物归档于 `reports/bybit_empirical_v2/queue_sensitivity_6_4/`（含 `QUEUE_SENSITIVITY_6_4_REPORT.md`、5 份 CSV、`queue_6_4_provenance_and_config.json`、独立记账的 `iso_boundary_forensic_20261126_ord20.json` 及 2 张配图 `figures/fig6_4q_a..b*.png`，由 [scripts/aggregate_queue_sensitivity_6_4.py](scripts/aggregate_queue_sensitivity_6_4.py) 可重复生成，未提交 `.npz`）。
- **当前状态**：**已完成第6.4节队列模型敏感性检验与隔离边界专项诊断并暂停**，等待用户验收与下一步指令。

## 2026-12-07 第6.2节跨交易所检验——第一阶段：已有审计复用与回测准入专项诊断（Gate / Bitget BTC，2026-11-23 至 2026-11-29）完成（已暂停等待验收）

> **阶段边界与红线声明**：本阶段以基线 `731a8a5b` 为起点，仅针对 Binance BTC 信号指导 Gate (`gate_futures`)、Bitget (`bitget_v3`) BTC 做市的 **14 个候选目标市场日**（`2026-11-23..29`）执行已有审计复用、只读单遍诊断、GLFT 成交强度污染实验、BBO/L2 偏离零截断取证与转换器源码审计。严格遵守红线：**零正式缓存转换、零策略盈亏回测、零论文正文修改、零 `2026-11-30` 留出日访问、未放宽既有 `tokyo_l2_eligibility.py` 正式门禁**；冻结转换器三文件联合 `converter_sha256 == c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647` 与 `core_glft_engine.py`、`glft_calibration.py`、`tokyo_l2_eligibility.py`、`FROZEN_CONFIG_STAGE5C_LOCK.json` 及所有受保护说明文档逐位未动。

### 1. 已有成果复用与单遍只读扫描账目
- **零重算复用**：直接复用统一七日审计产物（`audit/reports/unified_7day_final/` 及 GHA Runs `46791790641` / `46792289206`）、`reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv`（Binance BTC 7/7 日原生 BBO v2 缓存 `reuse_verified=True`）及 `reports/data_audit_20261123_20261129/`；零原档下载即核闭 Bitget BTC 全 7 日 `isRPI` 四态为 `9,298,307 / 9,298,307`（`100.000000%`）`explicit_false`（`0` 笔 RPI），并完成补充 #1 三所 BTC 合约规格与 `80 USDT` 下单口径核对。
- **两次单遍只读 Kaggle 扫描（每市场日严格单遍流式下载，`duplicate_raw_downloads = 0`）**：
  - **Gate BTC 七日单遍诊断**（任务 `cross_exchange_6_2_gate_7day_v2`，GHA Run `47764960751`，Commit `685f2fe0`，耗时 `24.5 min`）：`672 / 672` 分区，`8.7880 GiB`，`189,693,923` 行，`0` 失败；与统一审计 100% 一致（`9,066,467` 有效成交、`356 / 356` 笔 BTC 整数 ID 缺口 / `474` 缺失槽位、`22 / 22` 次 `≥1s` BBO/L2 偏离）。
  - **Bitget BTC 七日单遍诊断**（任务 `cross_exchange_6_2_bitget_7day_v1`，GHA Run `47768382924`，Commit `becaeddd`，耗时 `71.5 min`）：`672 / 672` 分区，`12.5305 GiB`，`245,018,005` 行，`0` 失败；与统一审计 100% 一致（`9,298,307` 有效成交 `100% explicit_false`、`0` ID 缺口、`4 / 4` 次 `≥1s` BBO/L2 偏离）。
  - 总计新增原始下载 `21.3185 GiB`（`1,344` 唯一分区、`0` 重复下载、`0` `.npz` 缓存生成）。

### 2. 核心实证与工程诊断结论
- **三所 BTC 合约规格与下单名义口径（补充 #1）**：在 `80 USDT` 目标名义额与 `pretrade_mid $59.3k–$61.2k` 下，Bybit（`lot=0.001, ctval=1.0`）受粒度限制仅下 `0.001 BTC`（`$59.31–$61.20`，低于目标 `23.5%–25.9%`，`gamma_code=5.0, gamma*qty=0.0050`）；而 Gate（`lot=1, ctval=0.0001`）与 Bitget（`lot=0.0001, ctval=1.0`）均取 `0.0013 BTC`（`$77.11–$79.56`，单笔名义额与库存上限较 Bybit **严格大 `+30.00%`**，`gamma*qty=0.0065`），后续跨所对比需固定报告单位成交额（bps）及等效下单名义敏感性说明。
- **Gate BTC 推送积压与 GLFT 参数污染（第三节）**：
  - 7 日共检出 `225` 个 `≥1s` 积压片段，`344 / 356`（`96.6%`）次 BTC ID 缺口事件（`421 / 474 = 88.8%` 缺失槽位）严格发生在积压片段内部（`11-23` `184/185`、`11-29` `143/143`）。
  - 因仅 `futures.trades` 积压（最高 `66.5 s`）而 `futures.obu` 盘口实时更新，**方案 A（现行冻结引擎）**在 `11-23` 延迟步将 `95.39%`（买）/ `97.73%`（卖）的 100ms 跳变推至截断边界外（`≥34.5` ticks，中位 `549`、最大 `7,708.5` ticks），导致 `active_backlog` 期 `half_p90` 飙升至 `433.7` ticks（相对事后参照 B 的 `p90` 误差 **`+254.5%`**，`>25%` 占 `43.8%`、`>50%` 占 `39.2%`），且污染通过 600s 滚动窗口延续至 `post_0_60s`（`>50%` 仍达 `9.2%`）。
  - **方案 C1（`500 ms` 朴素因果丢弃）**在 `11-23` 仍产生 `32.0%` 的 `>50%` 严重失真（`p90` `+121.5%`），原因在于整段丢弃延迟成交制造了到达率空洞（`A=0.557` vs `3.414`）而 `sigma` 仍处高位。
  - **方案 C2（严格因果窗内历史回桶）**将 `11-23` `active_backlog` 与 `post_0_60s` 的 `>50%` 严重失真同时压降至 **`0.00%`**（`active p90 = 20.8%`，`post_0_60s >25% = 0.00%`）。建议在现行未改动估计器下**暂缓 Gate BTC 正式回测准入**（`11-23, 27, 29` 暂缓/剔除；`11-24, 25, 26, 28` 仅列为须审批 C2 + 积压隔离后的诊断候选）。
- **Bitget BTC RPI 结案、网络对称性与两项转换器硬阻塞（第四、六节）**：
  - `isRPI` 已确认 `0 / 9,298,307` 笔 RPI 成交（BTC 维度结案）。
  - 延迟属多频道对称 TCP/采集侧抖动（`exch_int p99 = 6.9–12.4 ms`，`net_recv` 峰值 `19.3 s` / `20.1 s`；`11-25` 存在多段 `10–19.2 s` 无 WS 断连日志的静默网络冻结；断连重连后 5s 存在回补与 `11–498` 笔/日 `exch_ts` 逆序）。因盘口与成交同步冻结/泄洪，**现行方案 A 在全 7 日实现 `0.00%` 的 `>25%` 失真**，而强行套用 Gate 的 C2 反而令 `11-25` `active` 失真升至 `13.9%`——证明**两所不可混用同一估计器改造**。
  - **转换器源码审计查明两项 Bitget 阻塞（不得改动冻结 `c7b01b52...`）**：(1) `books50` 全 7 日 `24,325,534` 帧 **`100%` 为 `action=="snapshot"`（`0` 更新帧）**，冻结转换器将展开 `306.6M–393.2M` 行/日（`36.55–46.88 GiB`，Kaggle 必 OOM，且每日 `3.5M` 次 `DEPTH_CLEAR_EVENT` 抹除排队位置并使 `pending_confirmation` 全天悬挂）；建议新增独立版本的 **Snapshot-to-Delta Diff 适配器**，实测可压缩 **`88.5%`**（`8.7×`）至 `28.2M–48.9M` 行/日（`3.36–5.83 GiB`）。(2) `books1` 全 7 日 `37,903,358` 帧零量帧虽为 `0`，但 `_parse_bitget_payload` 缺 `qty > 0` 与 `bid < ask` 护栏，应一并纳入独立 Bitget 转换器版本。
- **BBO/L2 `≥1s` 偏离零截断全量取证（第五节）**：恢复并全量取证全部 **`26 / 26`** 次事件（Gate `22` 次含此前被 500/日上限截断的 `7` 次，Bitget `4` 次）：`0` 次持久盘口损坏（`26/26` 均自愈重对齐），`26/26` 与 `≥1s` 成交延迟重叠；Gate 以 `stale_bbo_catchup` 为主（`18/22`），Bitget 全部为 `stale_l2_catchup`（`4/4`）。
- **14 个候选市场日准入结论（第七节）**：保持 `tokyo_l2_eligibility.py` 现有正式门禁 `deferred_venue_pending_policy` 原封不动；提出候选分层——**优先推进 Bitget BTC**（`7/7` 日 `isolated_formal_candidate`，以 `11-28` 为最洁净验收日、`11-25` 须叠加网络抖动隔离，前置审批独立 Bitget Snapshot-Diff 转换器），**暂缓 Gate BTC 正式主检验**（若后续开展，须先行审批 C2 因果回桶与积压隔离并作为独立稳健性子节）。

### 3. 归档产物与暂停状态
- 全部报告、明细表、汇总 JSON 与 4 张视觉核查配图归档于 `reports/cross_exchange_6_2/data_admission/`（核心报告 `CROSS_EXCHANGE_6_2_PHASE1_ADMISSION_REPORT.md`、10 份 CSV、`phase1_master_summary.json`、`figures/fig1..4*.png`），诊断脚本 [kaggle/tasks/cross_exchange_6_2_admission_diag.py](kaggle/tasks/cross_exchange_6_2_admission_diag.py) 与汇总绘图脚本 [scripts/aggregate_cross_exchange_6_2_admission.py](scripts/aggregate_cross_exchange_6_2_admission.py) 均已可复现归档（未提交任何 `.npz` 或凭据）。
- **当前状态**：**已完成第6.2节第一阶段（已有审计复用与回测准入专项诊断）并暂停**，等待用户验收及关于 Bitget 独立转换器与 Gate 处理口径的下一步授权。

## 2026-12-07 第6.2节跨交易所检验——第二阶段：Bitget 独立转换器（`bitget_snapshot_diff_v3`）与 2026-11-28 单日验收完成（已暂停等待审批）

> **阶段边界与红线声明**：以 `5dca98fa6ab434c6cd3773eee8c563678f217544` 为基线，仅完成 Bitget BTC 独立 Snapshot-to-Delta Diff 转换器（`bitget_snapshot_diff_v3`）、双版本独立缓存验签与准入隔离守卫、A/B 两类异常隔离（Class A 在线因果执行 + Class B 事后评估有效性）、全套单元与真实 `hftbacktest==2.4.4` 队列语义测试、`2026-11-28` 单日候选缓存转换及严格 `cache-only` 策略回放验收（含 `§10.3` 50 档有限深度边界专项审计、`§10.1` Bybit 默认参数向后兼容验证及第一阶段报告四项勘误补充）。严格遵守红线：**原冻结转换器三文件（联合哈希 `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`）、`core_glft_engine.py`、`glft_calibration.py`、`tokyo_l2_eligibility.py`、`FROZEN_CONFIG_STAGE5C_LOCK.json` 及所有受保护说明文档逐字节未变**；`scripts/tokyo_l2_research_stages.py` 仅作授权最小向后兼容改动（`+12/-1` 行，SHA-256 `c7e88667... -> 259ec7bb...`，新增可选 `eval_isolation_records=None`）；未重下或重转 Binance 原始行情、未碰 Gate BTC、未碰其余 6 日、未碰 `2026-11-30` 留出日、未修改论文正文。

### 1. 独立转换器、前置实机测试与 2026-11-28 候选缓存转换验收（Job 1 v3，GHA Run `47797708298`）
- **新增独立模块**：[scripts/tokyo_l2_bitget_stream_convert_v3.py](scripts/tokyo_l2_bitget_stream_convert_v3.py)（`converter_version = "bitget_snapshot_diff_v3"`，独立 `converter_sha256 = 65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229`）、[scripts/bitget_isolation_v3.py](scripts/bitget_isolation_v3.py)、[scripts/bitget_depth_boundary_audit.py](scripts/bitget_depth_boundary_audit.py)、[scripts/test_bitget_v3_converter_and_isolation.py](scripts/test_bitget_v3_converter_and_isolation.py) 及 Kaggle 入口 [kaggle/tasks/bitget_pilot_convert.py](kaggle/tasks/bitget_pilot_convert.py) / [kaggle/tasks/bitget_pilot_replay.py](kaggle/tasks/bitget_pilot_replay.py)。
- **前置测试 12/12 全绿**（Kaggle `hftbacktest==2.4.4`，`9.47 s`）：10 项 Part A（冻结哈希守卫、零 diff 稳态、逐级重构、50 档滑出/重入、`books50`/`books1` 护栏、显式 `SWITCH` 连续性、`publicTrade` 特殊标志 fail-closed、Class A 前缀不变性与静默超时防误触、Class B 并集覆盖、双版本缓存与 `§10.4` 准入守卫）+ 2 项 Part B（真实 `.tsv.zst -> .npz` 流式簿面一致 + 真实 `PowerProbQueueModel(2.0)` 排队/内部撤单/50 档滑出归零重入队首语义/1ms 在途成交）。
- **`2026-11-28` 单日 Bitget BTC 候选缓存质量与远端复用**：
  - Binance BTC `signal_bbo` 直接复用既有已验收缓存（`stream_convert_v3_v2`，`c7b01b52...`，key `9385cde058cb60515f2e4a7f`，`binance_raw_downloaded = False`）。
  - Bitget BTC 96 分区（`1.1942 GiB`）：`books50` 原生全量快照等价 `367,412,144` 行压减 **`92.331%`**（比率 `0.076687`）至 `28,175,712` 深度行（最终 `follower_l2_hbt = 28,740,532` 行 / `221.68 MB`，`validate_event_order` 通过），全天仅 **`4`** 次全量锚定、`85,688` 相同帧发射 `0` 行、**`3,552,052 / 3,552,052` 帧簿面重建零误差**、`books1` `0` 无效帧、`publicTrade` `505,453` 笔去重发射（去除 `152` 笔重叠）且 **`0` 条特殊/RPI 违规**、`raw_local_ts_reversals = 0`、`exch_ahead_of_local = 0`、`bounded_gap_formal_gate_passed = True`。
  - 限速上传（`--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`）至 `converted_hbt/bitget_v3/BTC/2026-11-28/1561f1ae8e21513b6db3d27a`（标记 `eligibility_status = "bitget_pilot_candidate_pending_approval"`），清目录远端复用校验通过（`reuse_verification.ok = True`），且实测验证正式批量入口拒绝未批准候选缓存（`formal_batch_rejection_verified = True`）。
- **`§10.2` 通道正常节奏定标（纯数据质量依据，不以策略 PnL 调参）**：`books50` 清洁间隔 `3,637,740` 个中 `p99 ≤ 150 ms`、`p99.99 ≤ 300 ms`、清洁最大 **`520.805 ms`**、`>1000 ms` 为 **`0`** 次；同期 `books1` 清洁 `>1500 ms` 达 `602` 次（最大 `6.32 s`）、`publicTrade` 清洁 `>1500 ms` 达 `17,266` 次（最大 `27.00 s`）。据此定标 `books50_silent_timeout_ms = 1500`（`~2.88×` 清洁最大值，`2026-11-28` 上 `0` 误报）。

### 2. 2026-11-28 严格 `cache-only` 回放验收与专项审计（Job 2 v3，GHA Run `47808814666`）
- **工程与一致性门禁全绿**：`strict_cache_only = True`（`raw_download_elapsed_s = 0.0`，`convert_elapsed_s = 0.0`）；Class A 在线因果隔离在实流 `73 / 73` 个截断点通过前缀不变性验证（5 窗 `15.415 s`，有效覆盖 `99.9820%`，零静默超时误报，捕获 `01:02Z` 突发拥塞、`12:00Z` 计划轮换及 `13:41Z`/`16:47Z` 故障）；Class B 事后并集 6 窗（全天 `16.016 s`，交易期 5 窗 `15.516 s`）；`§10.1` Bybit `2026-11-28` BTC 默认参数回放与归档官方成交路径 + Legacy/Q0 Audited Clean Markout **`all_exact_match = True`**；5D Shadow `100%` 一致；两模型账务闭环均 `True`、`iso_fills = 0`。
- **单日回放经济与机制表现（`N = 1` 仅作工程验收与描述性参考，不做显著性检验）**：Bitget 实盘 `pretrade_mid = 59,954.95 USDT`、`tick = 0.1`、`lot = 0.0001`，`80 USDT` 目标对应 `order_qty = 0.0013 BTC`（单笔 `$77.9414`，较 Bybit `0.001 BTC` 大 `1.300×`）。`glft`：`8,540` 笔成交、毛损益 `-57.1843 USDT`（`-0.8660 bps`）、`500/1000 ms` local Clean Markout `-0.7263 / -0.7613 bps`、归一化 RMS 库存 `0.829×`；`risk_side_pause`：`5,955` 笔成交（`-30.3%`）、毛损益 `-37.8216 USDT`（`-0.8215 bps`，`+19.3627 USDT` / `+0.0444 bps`）、`500/1000 ms` Clean Markout `-0.6897 / -0.7200 bps`（双时钟全部 `8 / 8` 期限一致改善）、归一化 RMS 库存 `0.669×`（`-19.2%`）；跨所信号 `500 ms` 同向命中率 `86.64%`，受威胁成交 `2,254 -> 8` 笔（`-99.65%`），五条件撤单机会率 `93.79%`。
- **`§10.3` 50 档有限深度边界专项审计**：双模型只读镜像与冻结引擎 `100%` 逐笔一致（`parity = True`）。中位报价距第 50 档余量 `+70–73` ticks；含任意边界标记的实际成交占比不足 `1%`（`glft`: `79/8,540 = 0.925%` / `$6,110.22`；`risk_side_pause`: `15/5,955 = 0.252%` / `$1,160.42`），其中经历“滑出归零 + 重入排至队首”的成交仅 **`7` 笔（`0.082%`）** 与 **`3` 笔（`0.050%`）**，已完整定量披露。

### 3. 归档产物与暂停状态
- 全部成果归档于 `reports/cross_exchange_6_2/bitget_pilot/`（含 `BITGET_PILOT_20261128_ACCEPTANCE_REPORT.md`、`PHASE1_REPORT_ERRATA_ADDENDUM.md`、`bitget_pilot_cache_admission_manifest.json`、`bitget_pilot_provenance_and_hashes.json`、`bitget_pilot_unit_tests_report.json`、`bitget_pilot_depth_boundary_audit_20261128.json`、7 份 CSV 及 2 张视觉核查配图 `figures/fig1..2*.png`，由 [scripts/aggregate_bitget_pilot_20261128.py](scripts/aggregate_bitget_pilot_20261128.py) 可重复生成，未提交任何 `.npz` 或凭据）。
- **当前状态**：**已完成第6.2节第二阶段（Bitget 独立转换器与 2026-11-28 单日验收）并暂停**，等待用户审阅验收后决定是否批准进入第三阶段（Bitget 其余 6 日批量转换与七日正式跨所实证回测）。

## 2026-12-08 第6.2节跨交易所检验——第三阶段：单日补核勘误与 Bitget vs Bybit BTC 七日正式实证完成（已暂停等待验收）

> **阶段边界与红线声明**：以 `3afbced13d79410fff676202149139eaf76254b3` 为基线，在 `exp/bybit-v2-backtest-acceptance` 分支完成 2026-11-28 端到端因果补核、表 5.2 勘误与 50 档有限深度边界专项诊断，并在全部工程门禁通过后直接推进 Bitget 剩余六日（`2026-11-23..27, 29`）串行转换与七日正式 `cache-only` 策略回测及跨交易所实证汇总。严格遵守红线：**原冻结三转换文件（联合 SHA-256 `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647`）、Bitget 独立转换器 `tokyo_l2_bitget_stream_convert_v3.py`（SHA-256 `65da5500eef0a7ba687d8dceeebbbaeee4c09329009633964188d9070f514229`）、`core_glft_engine.py`、`core_glft_rules.py`、`glft_calibration.py`、`cross_exchange_signal.py`、`fill_quality.py`、`tokyo_l2_eligibility.py`、`tokyo_l2_research_stages.py`、`FROZEN_CONFIG_STAGE5C_LOCK.json`、原第二阶段报告 `BITGET_PILOT_20261128_ACCEPTANCE_REPORT.md`、远程 `2026-11-28` 缓存 `1561f1ae8e21513b6db3d27a` 及所有受保护说明文档（`docs/`、`README.md`、`AGENTS.md`）均逐字节未变**；零 Binance 原始行情下载、未重跑 Bybit 正式实验、未触碰 `2026-11-30` 留出日、暂缓 Gate、未开发 C2 估计器、未修改论文正文。

### 1. 2026-11-28 单日补核、勘误与有限深度边界专项诊断（GHA Run `47844117534`，Commit `e051192`）
- **端到端因果性改造（第 2.1 节）**：在 [scripts/bitget_isolation_v3.py](scripts/bitget_isolation_v3.py) 新增全缓存零前视流式隔离器 `replay_causal_isolator_from_full_cache()`、Numba 精确镜像 `_compile_numba_full_cache_isolator()`、真实 `follower_l2_hbt` 双时间戳抽取 `extract_books50_frames_from_hbt()`、`exch_ts_known=False` 零延迟近似禁令、恢复期 `books1` 陈旧取消恢复修复、Binance `stream_report.json` 实时 META 事件解析 `extract_binance_causal_meta_events()` 及覆盖原始数组截断 + 未来行情追加扰动的 `verify_end_to_end_causal_prefix_invariance()`。
- **单日实测验证**：扩展单测与真实 `hftbacktest 2.4.4` 测试 **15/15 全部通过**（Part A 12/12 含全部 6 类合成场景并复现旧压缩流 300ms 提前恢复缺陷 + Part B 3/3）。在 `2026-11-28` 真实全缓存流（`3,551,305` 条 `books50` 真实双时间戳帧 + `757` 条遥测帧 + `85,685` 条零差异保活帧 + `2,977,779` 条全量 `books1` 帧）上，新旧 Class A 5/5 窗口起止与恢复时刻 **0 ns 差异**，通过 **73/73** 原始截断与未来追加扰动端到端前缀一致性及 Numba 逐事件一致验证，回放结果与第二阶段逐笔逐分一致（`glft`: `8,540` 笔 / `-57.18427 USDT`；`risk_side_pause`: `5,955` 笔 / `-37.821615 USDT`）。
- **Bybit 对照表勘误与受威胁成交逐笔证据（第 2.2 节）**：已移除 [scripts/aggregate_bitget_pilot_20261128.py](scripts/aggregate_bitget_pilot_20261128.py) 中表 5.2 的硬编码 Bybit 数值并修正三处措辞（保留原第二阶段报告不动），全部由官方 CSV 动态读取；对 `2026-11-28` `risk_side_pause` 剩余 `8` 笔受威胁成交逐笔时序审计确认其中 **5 笔为严格撤单在途**（撤单发出后 `0.15–0.77 ms` 成交）、**3 笔为挂单提交后 2ms 确认周期内撤单发出前 `0.09–0.57 ms` 撮合**。
- **50 档边界专项诊断与正式准入（第 3–4 节）**：镜像审计整数精确相等、浮点账务在指定容差内一致、日终盯市闭环误差 `<= 3.6e-13 USDT`；在固定基准 `glft` p10 阈值下剔除全部边界成交（`glft` 79 / `rsp` 15）或仅剔除滑出重入成交（`7 / 3`），500/1000ms 双时钟 ΔMarkout 保留 **90.3%–101.2%** 且方向全不变，直接日终盯市归因 `rsp - glft = -6.5849 USDT`（未虚增暂停策略收益）。已归档 [SINGLE_DAY_20261128_REVERIFY_AND_ERRATA_REPORT.md](reports/cross_exchange_6_2/bitget_bybit_btc_7day/SINGLE_DAY_20261128_REVERIFY_AND_ERRATA_REPORT.md) 并通过专用准入清单 [bitget_7day_formal_admission_manifest.json](reports/cross_exchange_6_2/bitget_bybit_btc_7day/bitget_7day_formal_admission_manifest.json) 正式批准 `1561f1ae8e21513b6db3d27a`。

### 2. Bitget 剩余六日串行转换与七日正式 `cache-only` 回测（7/7 日全部合格）
- **两批串行转换（零 Binance 原始下载，7/7 日质量门禁 100% 通过）**：
  - **转换第一批（`2026-11-23、24、25`）**：GHA Run `47847622011`（Commit `d260025`，`8,335 s`，峰值 RSS `17.68 GB`）——缓存键 `b3387f28cb7a4d52b14110bc` / `6352ee68c64e45084fd3db22` / `83b496d4f908df52e9e7c582`，3/3 `bounded_gap_formal_gate_passed=True`、`books50_parity_checks_failed=0`、`event_order_valid=True`、节流上传 SHA-256 与清目录复用全通过。
  - **转换第二批（`2026-11-26、27、29`）**：GHA Run `47961812451`（Commit `852fe42`，`2h07m`，峰值 RSS `13.80 GB`）——缓存键 `ee0428f64d49a72949f520e8` / `e890136e52b317018310f706` / `122cc799c9551e247a493cb1`，3/3 全通过质量门禁与清目录复用。
- **两批严格 `cache-only` 正式回放（合并 11-28 共 14 个 Bitget 策略日 + 复用 14 个 Bybit 策略日 = 28 策略日）**：
  - **回放第一批（`2026-11-23、24、25`）**：GHA Run `47984265615`（Commit `fde243f`，修复 `strict_warmup_gate_passed` 键名后 3/3 全通过，`6,205 s`）。
  - **回放第二批（`2026-11-26、27、29`）**：GHA Run `48005226337`（Commit `91c8410`，3/3 全通过，`2,236 s`）。
  - **全部 7 日工程门禁全绿**：`strict_cache_only=True`（`raw_download_elapsed_s=0.0`、`convert_elapsed_s=0.0`）、`warmup_600s_exact=True`、`accounting_closed=True`、`shadow_5d_parity=True`、全缓存端到端前缀与未来扰动一致性 `True`（`73–4,503` 截断点，Numba 一致 `True`）、A/B 隔离分离 `True`（`iso_fills=0`）、Binance 全 3 次断连实测 META 均与审计 CSV 次数一致（`Δ <= 116 ns` 浮点 ULP）、双模型镜像与盯市闭环全 `True`。

### 3. 七日跨交易所核心实证结果与统计检验（`reports/cross_exchange_6_2/bitget_bybit_btc_7day/`）
- **核心经济表现（7 日等权均值，主口径零手续费毛损益；统一 `80 USDT` 目标名义额，Bybit 实下 `0.001 BTC` / `~60.3 USDT`，Bitget 实下 `~0.0013 BTC` / `~78.4 USDT`）**：
  - **Bybit BTC（官方归档复用）**：`glft` 日均 `-126.7608 USDT`（`-0.7578 bps`，标准化 RMS 库存 `0.8015×`，500ms 本地 Markout `-0.7017 bps`）→ `risk_side_pause` 日均 `-105.1983 USDT`（`-0.7335 bps`，RMS `0.7389×`，500ms Markout `-0.6777 bps`）；日均增厚 **`+21.5625 USDT`**（总亏损缩减 **`17.01%`**，单位毛损益 **`+0.0243 bps`**，500ms Markout **`+0.0240 bps`**），**三项指标均 7/7 天同向改善**。等权/加权盈亏平衡返佣率 `0.7335 / 0.7008 bps`。
  - **Bitget v3 BTC（七日正式实证）**：`glft` 日均 `-108.6065 USDT`（`-0.7611 bps`，标准化 RMS 库存 `0.6748×`，500ms 本地 Markout `-0.6840 bps`）→ `risk_side_pause` 日均 `-66.6934 USDT`（`-0.7103 bps`，RMS `0.5400×`，500ms Markout `-0.6410 bps`）；日均增厚 **`+41.9130 USDT`**（总亏损缩减 **`38.59%`**，单位毛损益 **`+0.0508 bps`**，500ms Markout **`+0.0430 bps`**），**三项指标均 7/7 天同向改善**。等权/加权盈亏平衡返佣率 `0.7103 / 0.6906 bps`；`+2 bps` 与 `-0.5 bps` 费率下均保持同向减亏。
- **配对非参数检验（Bonferroni-6 家族：2 所 × 3 核心指标）**：全部 **6/6** 项比较均为 **7/7 天全正**，双侧精确符号检验与双侧精确 Wilcoxon 符号秩检验（$W_+ = 28.0, T = 0.0$）均达 $N=7$ 理论最小原始 $p_{\text{raw}} = 0.015625$（`< 0.05`）与理论最小校正 $p_{\text{Bonf-6}} = 0.09375$（按补充细则 #4 明确披露：$N=7$ 离散下限理论上无法在 `0.05` 下拒绝，但在 `0.10` 水平全项达最高可观测显著性）。
- **机制与 50 档有限深度边界诊断（Bitget 7 日合计）**：受威胁成交由 `31,880` 降至 `56` 笔（`-99.82%`），56 笔经逐笔时序拆分为 `32` 笔严格撤单在途 + `22` 笔确认前暂停撤单前成交 + `2` 笔确认在途期成交（零策略漏撤）；50 档任意边界标记成交占 `glft 2.036%`（`2,675/131,414`、滑出重入 `0.122%`）与 `rsp 0.822%`（`709/86,262`、滑出重入 `0.068%`）；固定基准 `glft` p10 阈值剔除后，500ms 本地 ΔMarkout 由 `+0.0430 bps` 变为 `+0.0396 bps`（剔除全部边界，保留 `92.0%`）与 `+0.0432 bps`（仅剔除滑出重入，`100.5%`），直接日终盯市归因累计 `glft +77.3072` vs `rsp +18.1964 USDT`（`rsp - glft = -59.1108 USDT`，未虚增暂停策略优势；仅作已实现路径归因，非反事实收益）。
- **归档产物与当前状态**：完整报告、18 份明细与汇总 CSV、溯源 JSON 及 3 张配图均已由零硬编码脚本 [scripts/aggregate_cross_exchange_6_2_7day.py](scripts/aggregate_cross_exchange_6_2_7day.py) 生成并归档至 `reports/cross_exchange_6_2/bitget_bybit_btc_7day/`（主报告 [CROSS_EXCHANGE_6_2_BITGET_BYBIT_BTC_7DAY_REPORT.md](reports/cross_exchange_6_2/bitget_bybit_btc_7day/CROSS_EXCHANGE_6_2_BITGET_BYBIT_BTC_7DAY_REPORT.md)、单日补核报告 [SINGLE_DAY_20261128_REVERIFY_AND_ERRATA_REPORT.md](reports/cross_exchange_6_2/bitget_bybit_btc_7day/SINGLE_DAY_20261128_REVERIFY_AND_ERRATA_REPORT.md)）。**第 6.2 节第三阶段已全部完成，现暂停等待用户验收与论文正文写作授权。**

## 2026-12-08 第6.2节归档勘误与第6.5节交易费用敏感性分析完成（已暂停等待验收）

> **任务边界声明**：以 `7130ec78b60acf2c7eb8766e15ab19e2fbabb763` 为基线，纯本地完成两项独立工作：(1) 第 6.2 节汇总脚本 Bybit 独有成交分类映射勘误与两处报告表述收紧；(2) 基于既有冻结成交路径的第 6.5 节静态交易费用敏感性分析与正式归档。**未启动任何新回测或 Kaggle 任务、未下载或转换行情、未修改冻结策略与转换器、未开展第 6.6 节参数实验、未修改任何受保护说明文档与论文正文**。

### 1. 第 6.2 节归档勘误（独立提交，改动仅限汇总层）
- **根因与修复**：修正 [scripts/aggregate_cross_exchange_6_2_7day.py](scripts/aggregate_cross_exchange_6_2_7day.py) 读取 Bybit 独有成交桶名错误（`model_only` → `signal_model_only`），移除 `.get(..., 0)` 静默填零回退，新增缺失桶显式报错检查与全 28 组（7 日 × 2 期限 × 2 所）共同/独有成交数量闭合断言（`shared + glft_only == glft_total`、`shared + rsp_only == rsp_total` 全部精确通过）。
- **修正后 Bybit `risk_side_pause` 独有成交 7 日等权 Markout**：`500 ms = -0.681474 bps`（独立复算 `-0.6814742111`）、`1000 ms = -0.710423 bps`（独立复算 `-0.7104229677`），与复算基准完全一致。
- **两处表述收紧**：主报告删除“最高可观测显著性”表述（直接报告原始 `p = 0.015625` 与 Bonferroni-6 校正 `p = 0.093750`），并在 50 档有限深度边界非反事实声明中补充“直接盯市归因仅属于实际路径分解，不能证明排队误差不会通过后续库存与报价路径间接影响策略损益”。
- **严格隔离未受影响产物**：经 `git diff --stat` 确认仅更新 `mechanism_toxicity_and_shared_unique_daily.csv`、`mechanism_toxicity_and_shared_unique_summary.csv`、`CROSS_EXCHANGE_6_2_BITGET_BYBIT_BTC_7DAY_REPORT.md`、汇总脚本及新增勘误记录 [ERRATA_BYBIT_UNIQUE_FILLS_AND_WORDING.md](reports/cross_exchange_6_2/bitget_bybit_btc_7day/ERRATA_BYBIT_UNIQUE_FILLS_AND_WORDING.md)；核心毛损益、总体 Markout、库存风险、统计检验、准入清单及 3 幅未引用独有成交字段的原 PNG 图件（`--skip-figures`）均逐字节未变。

### 2. 第 6.5 节静态交易费用敏感性分析（`reports/fee_sensitivity_6_5/`）
- **可复现计算与十项验收全通过**（脚本 [scripts/analyze_fee_sensitivity_6_5.py](scripts/analyze_fee_sensitivity_6_5.py)，验收审计 [fee_sensitivity_verification_audit.json](reports/fee_sensitivity_6_5/fee_sensitivity_verification_audit.json)）：
  - 主样本严格去重合并为 **`182`** 个唯一模型-市场-交易日（Bybit 6 币种 × 4 模型 × 7 日 = `168` + Bitget BTC × 2 模型 × 7 日 = `14`；`28` 条 Bybit BTC 重叠误差 `0.00e+00`，`14` 条第 6.2 节重叠误差 `<= 4.85e-7 USDT`，全部保留全精度 `btc_core_model_days_28.csv` 为权威源）；独立留出样本 `2026-11-30`（`2` 模型日）严格隔离单独分析。
  - 9 档假设费率情景（`-1.50, -1.00, -0.75, -0.50, -0.25, 0.00, +0.50, +1.00, +2.00 bps`）的 `0 / +2 / -0.5 bps` 复现、线性斜率、盈亏平衡点零残差（`<= 1.14e-13 USDT`）、策略交叉点等净损益与 `f_cross ± 0.05 bps` 胜负方向数值验向（`<= 2.27e-13 USDT`）、毛损益/费用双效应分解闭合（`<= 1.71e-13 USDT`）、等权与成交额加权区分及不重复开展费率网格显著性检验十项全部通过。
- **核心实证发现**：
  - **Bybit BTC 四模型主分析**：`risk_side_pause` 相对 `glft` 在 `0 bps` 增厚 `+21.56 USDT/日`（7/7 天），`+2.00 bps` 下缩量节费放大净改善至 `+70.29 USDT/日`（费用效应 `+48.72 USDT/日` 占 `69.3%`），`-0.50 bps` 返佣下虽损失 `-12.18 USDT/日` 返佣仍保留 `+9.38 USDT/日` 净优势（7/7 天）；累计策略交叉点 `f_cross(rsp, glft) = -0.8851 bps`（`f > -0.8851` 时 `risk_side_pause` 占优，`f < -0.8851` 时 `glft` 占优）；`risk_side_pause` 相对 `both_1p0` / `defensive_1p0` 交叉费率分别为 `-0.6404` / `-0.6634 bps`（返佣深于 `-0.66 bps` 后缩量更轻的平移/外移模型逐步反超暂停模型）。
  - **盈亏平衡返佣依赖（区分带符号 `f*` 与正数需返佣幅度）**：Bybit BTC 成交额加权带符号 `f_agg*` 由 `glft -0.7265 bps` 收窄至 `risk_side_pause -0.7008 bps`（需返佣降低 `+0.0257 bps` / `3.54%`）；Bitget BTC 由 `-0.7383 bps` 收窄至 `-0.6906 bps`（降低 `+0.0478 bps` / `6.47%`）；Bybit 其余五币种（ETH/SOL/XRP/DOGE/SUI）需返佣降低 `+0.0372` 至 `+0.1025 bps`（`+4.5%` 至 `+8.9%`），交叉费率区间 `-0.949` 至 `-1.610 bps`。
  - **独立留出日 `2026-11-30`（Bybit BTC）**：`glft` / `risk_side_pause` 盈亏平衡费率 `-0.8242 / -0.8031 bps`，交叉点 `f_cross = -0.9151 bps`（`f > -0.9151` 时 `risk_side_pause` 占优），与七日主样本一致。
- **归档交付物**：完整报告 [FEE_SENSITIVITY_6_5_REPORT.md](reports/fee_sensitivity_6_5/FEE_SENSITIVITY_6_5_REPORT.md)、11 份正式 CSV、2 份审计与溯源 JSON 及 3 幅由正式 CSV 自动生成并经视觉核查的临时编号图件 `figures/fig_temp1..3*.png`。**当前暂停等待验收，未自动启动第 6.6 节参数敏感性实验。**




## 2026-12-08 第6.6节参数稳健性检验（单因素，Bybit BTC，2026-11-23 至 2026-11-29）完成（已暂停等待验收）

> **任务边界声明**：以 `3647b3eef7f7e2b074cd2b9b6eef5854c20c66f5` 为基线，事前提交预注册网格（`dab310f`，早于任何新增经济结果），仅做默认值逐位兼容的最小参数化改造（`2eb00a4`），全部复用既有正式 v2 行情缓存（零下载、零转换）。仅 Binance→Bybit BTCUSDT 永续、`glft` 与 `risk_side_pause`、零手续费毛损益主口径；未涉及其他币种、Bitget、Gate、`2026-11-30` 留出日，未做多因素排列、寻优或事后替换 P0。冻结转换器（`c7b01b52...`、`65da5500...`）、`tokyo_l2_eligibility.py`、`FROZEN_CONFIG_*` 及受保护说明文档（`docs/`、`README.md`、`AGENTS.md`）均未改动，论文正文未改。

### 1. 工程门禁与正式批处理
- **Job 1 门禁**：GHA Run `48053192958`，10/10 合成单元测试通过；`2026-11-28` 默认 P0 回归与正式归档 0 差异（核心指标、校准、信号健康、5D 影子、192 项 Markout；5 个 int64 纳秒时间戳 0 ns）。此前两次失败（`48031002905` `KeyError: 'p50'`；`48043866333` `KeyError: 'local_250ms'`）均为验证脚本读取键错误，已修复。
- **正式批次**（63 个新增配对场景日、126 个模型日，一次通过、0 失败、0 重试）：Run `48055334387`（11-23/24，18/18）、`48080152168`（11-25/26，18/18）、`48205097043`（11-27/28/29，27/27）。63/63 通过 5D 影子与严格预热门禁；28/28 零污染核验通过（`T1/T2` 的 `glft` 与 `P0` 逐笔一致，`S1/S2` 的 `glft` 与 `P0-W` 一致）；窗口组 7/7 日起止时间及活跃样本数逐纳秒对齐。

### 2. 核心结果（7 日等权，风险侧暂停减 GLFT，零手续费）
- 毛损益改善（USDT/日；保留率相对匹配基准）：P0 `+21.562`；G1 `+24.054`（111.6%）；G2 `+19.354`（89.8%）；T1 `+31.294`（145.1%）；T2 `+14.433`（66.9%）；P0-W `+21.468`；S1 `+22.381`（104.3%）；S2 `+20.992`（97.8%）；C1 `+21.369`（99.5%）；C2 `+21.601`（100.6%）。
- 70/70 个配对场景日的三项主指标（日毛损益、单位成交额毛损益、500ms 本地时钟总 Markout）全部为正。两个滚动窗口参数的保留率位于 97.8%–104.3%；阈值是最敏感的参数（T1 成交额降幅 21.21%，FPR 14.84%；T2 FPR 6.88%，Precision 与 P0 基本持平）。
- 24 项配对检验（8 个场景 × 3 个指标）：原始 p 值均为 `0.015625`（N=7 时的理论下限），Bonferroni-24 校正后均为 `0.375`，在 0.05 水平下不显著，结论以效应量与方向一致性为主。按事前冻结纪律，不因 T1 改善更大而替换 P0 的 `1.645σ`。
- 说明：预注册 JSON 草稿把第 3 项主指标写为 RMS 库存，执行时按任务书第 8 节使用 500ms Markout；预注册 JSON 保持原样，此差异已在 `sec66_provenance_and_audit.json` 中披露，RMS 库存仍在汇总表中报告。

### 3. 归档与限制
- 归档位置：`reports/parameter_robustness_6_6/`（报告、预注册配置、门禁 JSON、11 份 CSV、溯源 JSON、4 幅经视觉核查的图件 `figures/fig_temp1..4*.png`）；汇总脚本 `scripts/aggregate_parameter_robustness_6_6.py`（只读取本地下载的批次 JSON，不重新回测）。
- 限制：仅 7 个自然日、单币种、单做市所；各场景复用同一组行情，不构成独立样本；费用部分为冻结成交路径上的静态补充计算。**当前暂停等待第 6.6 节验收。**

## 2026-12-09 第6.6节最终验收勘误与实验归档收尾完成

> **任务边界与红线声明**：以 `exp/bybit-v2-backtest-acceptance @ 34598e2d9c5c9d97741cbb9b639c3b43bc4cf92b` 为基线，纯本地完成第 6.6 节统计口径补充、报告与图件精度勘误及最终实验归档收尾。**未启动 Kaggle、未重新回测、未下载或转换行情、未修改策略代码、冻结配置、参数网格、原预注册 JSON、原有 14 份第 6.6 节归档 CSV/JSON（含 `sec66_paired_scenario_days_70.csv` 原符号列与 `sec66_statistical_tests_24.csv`）、历史正式实验归档、`2026-11-30` 留出样本、8 项冻结转换器/准入锁文件、受保护说明文档（`docs/`、`README.md`、`AGENTS.md`）及论文正文**。

### 1. 补充原预注册统计检验与双口径归档
- 直接只读 `reports/parameter_robustness_6_6/sec66_paired_scenario_days_70.csv`（保持原列 `delta_rms_inventory_contracts = RSP − GLFT` 符号与文件 SHA-256 `b85614ef...` 不变），在新表与报告中统一定义库存风险改善为 `GLFT库存RMS − 风险侧暂停库存RMS`（正值表示库存风险下降）。
- 新增 [sec66_inventory_rms_statistical_tests_8.csv](reports/parameter_robustness_6_6/sec66_inventory_rms_statistical_tests_8.csv)（8 个参数变动场景 `G1..C2`，标准化口径 `×单笔` 及原合约口径 `BTC` 并列核验；全 140 模型日固定 `order_qty_btc = 0.001 BTC`，两口径精确 Sign 与 Wilcoxon $p$ 值 `8/8` 完全一致）与 [sec66_preregistered_statistical_tests_24.csv](reports/parameter_robustness_6_6/sec66_preregistered_statistical_tests_24.csv)（原预注册三指标：日度毛损益、500ms 平均总 Markout、库存 RMS × 8 场景），同时完整保留原 [sec66_statistical_tests_24.csv](reports/parameter_robustness_6_6/sec66_statistical_tests_24.csv)（正式任务书第 8 节口径）。
- 8 个场景的库存 RMS 改善均为 **`7/7` 日正向改善**（`0` 持平、`0` 恶化），Sign 与 Wilcoxon 原始 $p$ 值均为 **`0.015625`**；两套 24 项检验共享 16 项重叠比较（不得解释为 48 项独立检验），两套 **Bonferroni-24 均为 `0.375`**，全部 4 种指标构成的 **32 项唯一比较整体校正 Bonferroni-32 均为 `0.500`**。原预注册 JSON 保持未变，口径差异已在主报告、勘误报告与 [sec66_provenance_and_audit.json](reports/parameter_robustness_6_6/sec66_provenance_and_audit.json) 中完整披露。

### 2. 报告统计口径、参数显示精度与风险指标稳健性补充
- **双口径相对减亏**：主报告第 2 节汇总表并列展示 7 日等权日均相对减亏（`P0 = 17.13%`）与 7 日累计毛损益相对减亏（`P0 = 17.01%`）及公式，注明与第 5 章、第 6.2 节及第 6.3 节跨节对比主要采用累计口径（`17.01%`），不删除 `17.13%`。
- **真实参数精度恢复**：通过 `_fmt_sigma()` 统一恢复主报告第 2 节、第 3.2 节表格及重绘的 [fig_temp3_threshold_signal_toxicity_tradeoff.png](reports/parameter_robustness_6_6/figures/fig_temp3_threshold_signal_toxicity_tradeoff.png) 横轴为 `1.28 / 1.645 / 2.00`（经视觉核查无重叠；其余 3 幅图件未改）。
- **日均范围与单日范围区分**：明确列示 `-0.50 bps` 返佣情景下 10 场景 7 日日均净损益改善范围 **`6.47—13.09 USDT`** vs 全部 70 配对场景日实际单日改善范围 **`2.58—18.96 USDT`**（同步核对 `+2.00 bps`、0 bps 毛损益及成交额降幅双口径）。
- **70 配对场景日方向复算与信号阈值多维权衡**：毛损益 `70/0/0`、单位成交额毛损益 `70/0/0`、500ms 平均总 Markout `70/0/0`、标准化库存 RMS `70/0/0`、`-0.50 bps` 净损益 `70/0/0`，但 500ms ES10 仅 **`50/0/20`**、500ms 严重毒单率下降为 **`62/0/8`**。阈值组 `T1 (1.28σ) / P0 (1.645σ) / T2 (2.00σ)` 呈现清晰权衡：500ms 平均 Markout 改善 `0.03120 / 0.02397 / 0.01765 bps`，500ms ES10 改善 `0.00999 / 0.03949 / 0.05400 bps`，对应机制闭环为普通毒单精确率基本持平（`84.98% / 84.85% / 84.57%`）而 **500ms 重度毒单精确率单调上升（`10.50% → 11.24% → 12.56%`）**；不将 `T1` 解释为全维度占优，不改变原冻结基准阈值 `1.645`。

### 3. 可复现归档与最终验收状态
- 更新 [scripts/aggregate_parameter_robustness_6_6.py](scripts/aggregate_parameter_robustness_6_6.py)（新增 `--from-archived-csvs` 只读既有归档可重复生成模式并统一 `--raw-dir` 路径），实跑 `python3 -m py_compile` 及 `python3 scripts/aggregate_parameter_robustness_6_6.py --from-archived-csvs` 一次通过（`immutable_verified=14/14`、`all 8 frozen locks unchanged`）。
- 同步更新 [PARAMETER_ROBUSTNESS_6_6_REPORT.md](reports/parameter_robustness_6_6/PARAMETER_ROBUSTNESS_6_6_REPORT.md)、[sec66_provenance_and_audit.json](reports/parameter_robustness_6_6/sec66_provenance_and_audit.json)、[fig_temp3_threshold_signal_toxicity_tradeoff.png](reports/parameter_robustness_6_6/figures/fig_temp3_threshold_signal_toxicity_tradeoff.png)，并新增最终勘误与验收归档记录 [SECTION_6_6_FINAL_ERRATA_AND_ACCEPTANCE.md](reports/parameter_robustness_6_6/SECTION_6_6_FINAL_ERRATA_AND_ACCEPTANCE.md)。**第 6.6 节参数稳健性实验归档已全部收尾，不新增实验，不修改论文正文。**

