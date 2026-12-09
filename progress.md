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

## 2026-12-04 主实证定位与论文阶段性同步

- 经用户批准，第五章及相应独立留出、延迟与参数敏感性基准市场调整为 Binance BTC → Bybit BTC，Gate、Bitget 转入跨交易所拓展。对应正式计划变更提交 `5aea51eb71e5fe6fa6bda5525deb20390a21844c`，原策略、日期和评价口径不变。
- 实验分支 `exp/bybit-v2-backtest-acceptance @ ff5de54747e3d5d314a37783952876cfca6a5b8f` 已归档：Bybit 42个市场日的84份正式解耦 v2 缓存及全部复用验收（16.391 GiB）；11月24日至25日六币种跨日状态验证；Run `47111165444` 的 BTC/ETH 各7日四核心模型与影子回放；三个方向对照批次 `47259386750`、`47264344126`、`47291206323` 的 BTC 七日105个模型日及七维一致性验收。
- 论文 MD 第一批更新：同步封面日期、阶段性进度、第四章实际样本与参数、RTT汇总、订单执行与统计单位说明；第五章目录与表号按5.1–5.5既定顺序整理，原5.6并入5.3，保留 H1–H3 原文及原公式。第五章暂未填入结果正文，第6–7章与摘要定量结论待相应实验完成。
- 已批准的下一任务由实验分支开展：影子报价与理论可撤机会复核、预热和异常窗口评价边界、1–50ms短期限 Markout、分小时循环平移随机时点暂停对照。本次文档更新未执行该任务、未更改回测代码、数据准入程序或冻结参数。11月30日仍为预留样本。

## 2026-12-05 第五章主实证正文完成

- 实验分支补充机制结果已归档于 `1fa537fc0da139df7e669ea9b6159d3e7ea5e316`：BTC七日短期限Markout（1、5、10、20、50、100、500、1000ms）、双时钟与报价更新分层、统一报价复核、预热边界审计以及分小时匹配暂停时长的十种子随机时点对照。
- 论文分支提交 `14bbe554ae35cc03499ff04bd0a93714338cafd8`：补齐3.5与4.6方法，完成5.1—5.5正文、表5-1—5-5（分面板）及图5-1—5-8，同步附录A图表清单和附录B来源；H1—H3原文不变。采用现有主实验结果讨论信号预测能力、成交经济性、方向信息与风险时点价值，以及执行权衡。
- 本次仅更新论文及写作进度，不调整冻结参数、不启动新回测；第6—7章与摘要量化结论仍待后续检验。11月30日独立留出不变。

## 2026-12-05 论文图件源数据独立归档

- 经用户批准，将当前 BTC/ETH 实证报告与统计 CSV/JSON/MD（62份，2,823,243字节）复制至 `docs/paper_figure_data/`，冻结来源为实验分支 `1fa537fc0da139df7e669ea9b6159d3e7ea5e316`。
- 从 Run 47111165444 / artifact 15740407710 提取三份派生图件 NPZ（合计8,356,888字节），保留原采样损益与库存、按日/模型/期限的精确 Markout 数值频数及异常价差直方图；原始行情、逐笔关联记录与凭据均未提交。来源 SHA256 及数组清单见 `core_plot_provenance.json`。数据归档提交 `95370a299586a2e1c3d6038e9e5131aff802dc7c`。
- `docs/paper_figure_scripts/` 保存独立绘图脚本、样式配置及图号对应说明。Run `47499323762` 验证全部8幅第五章图及图3-1备选重绘通过，默认输出 PNG/SVG/PDF，不覆盖原论文图片。一次性归档工作流完成后删除；不改变论文正文、已有实证数字、策略、参数或数据准入，不执行回测。

## 2026-12-05 中文论文图件与七日配对统计

- 18项七日配对非参数检验（6组比较×3指标）已归档于 `docs/paper_figure_data/btc_7day_paired_tests.csv`；精确双侧符号及Wilcoxon符号秩检验均为0.015625，所有逐日差为正。随机对照按日先汇总10种子，500ms Markout使用异常窗口修正后的本地时间逐日统计。保留逐日差、样本标准差、极值与统计条件；原始p未做多重检验校正。Python独立复算验收通过（Run 47502957137）。写作计划进度已同步，原实验设计不变。
- 图3-1及图5-1—5-8的中文重绘通过Linux中文字体、缺字、图例与数据区不重叠及文件完整性校验；九图成品提交 `1e262fad3a83f69fdeb2d59f40ff8a25380236a3`，已检查九图缩略总览。图3-1插入正文并更新附录图表条目；图3-2理论示意图及其他正文不改。原图5-2分布口径与图5-6本地时间面板定义不变。临时绘图工作流完成后删除，未进行策略回测。
- 口径复核：双边平移/单侧防御外移/风险侧暂停日等权成交数变化分别为-11.600691%、-13.399942%、-14.359046%；日均笔数之比变化分别为-11.320485%、-13.158479%、-13.985231%。原生BBO、冻结引擎及计划暂停时长占比日等权分别为2.419518%、2.785046%、2.764744%，分母不同。仅核查报告，不改正文对应数字。
- 刘俊深圳大学硕士论文现列参考文献[29]，上传原PDF未载学位年份，公开检索未取得可核验学位记录，PDF创建于2025-03-03不能作为学位年份，保留待核标记。

## 2026-12-07 论文第 6.1、6.4 节正文同步

- 最新正文：`docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1207.md`，基于 `_1206_1.md`（原 blob `64f0ae41cf8fa9a5ef1bfae00869cba5c6f68479`）新建，正文提交 `d88ccef30680ea9e0285753a6be5b9f4f730ab2c`。实验数据固定于 `exp/bybit-v2-backtest-acceptance @ 731a8a5b7617baa91f485ac95244678241156b0f`。原 `_1206.md` 与 `_1206_1.md` 保留不变。
- 第 6.1 节完成：11 月 30 日 BTC 独立历史留出，风险侧暂停相对 GLFT 毛损益改善 22.22595 USDT（20.961%），以单日经济方向和效应量对照为主，取消额外时间前向采样计划。
- 第 6.4 节完成：84 个延迟场景日、21 个队列场景日（15 个新执行、6 个复用），信号额外可见延迟和单向订单延迟增量的经济价值半衰期分别约 8.7、9.1 ms（档位间线性插值）；三种队列模型日均减亏最大跨度约 0.79%。报告 9 项日度配对检验，保留七日统计单位及校正结果；采用实际诊断口径描述 20/20 ms 的隔离边界成交。基准队列模型统一为 PowerProbQueueModel (n=2.0)，Q2 单独使用 PowerProbQueueModel2 (n=2.0)。
- 同步摘要、第 4.2、4.3.1、4.4、4.5.2、4.6.3、5.5.2 节及附录 A/B；表 6-1 和表 6-3（A–C）依据归档 CSV 整理，图 6-1（A–C）引用实验分支固定版本的已有 PNG，未另行重绘。公式编号沿用正文原有格式，新增式（6-1）。第 6.3 节正文及第 6.2、6.5、6.6、7 章框架保持不变。
- 当前正文已完成第 1—5 章及第 6.1、6.3、6.4 节；后续第 6.2、6.5、6.6 节及第 7 章尚待相应研究结果与正文整合。本次仅修改论文分支文档，未启动新回测或修改实验代码。

## 2026-12-08 第 6.2 节跨交易所正文及章节同步

- 新建论文版本 `docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1208.md`，基于 `_1207.md`（原 blob `f0158fc8a96fd8f3aed159ff6b4d6c8bb1c3d7ca`），正文提交 `65e7560fccaf353254633cfd96dd3d39cfc3239b`。第 6.2 节数据固定于实验分支 `3647b3eef7f7e2b074cd2b9b6eef5854c20c66f5`（含 Bybit 独有成交分类勘误）。原 `_1207.md`、`_1206_1.md`、`_1206.md` 未改动。
- 完成 6.2.1—6.2.4：统一 80 USDT 目标委托金额并保留真实数量步长；Bybit/Bitget 7 日减亏 17.01%/38.59%，三项核心指标均七日同向改善，六项精确配对检验原始 p=0.015625、Bonferroni-6 p=0.09375，明确 N=7 离散下限及检验假设。讨论信号持续性（10.61/25.13 ms）、风险覆盖与撤单机会、有限深度边界过滤，并区分 BBO 消息频率与价格冲击消化速度的描述性证据。
- 同步压缩摘要，更新第 2.3、4.1、4.2.2、4.2.3、4.3.1、4.4、4.5.2、4.6.3 节及附录 A/B。七日正式样本 49 个目标市场日、182 个核心模型市场日（不含独立留出和衍生实验）。表 6-2（A–C）、图 6-1（A–C）对应第 6.2 节；第 6.3、6.4 节仅调整图表编号与交叉引用，原正文内容不变；第 6.5 节预留表 6-5、图 6-3。三幅新增图件引用固定版本原 PNG，中文统一重绘尚待最终整图。
- 回读核查 45 个目录锚点、旧版文件 blob、图件源文件及编号；第 6.6 节、第 7 章框架保持不变。实验分支已另行完成第 6.5 节静态费用分析，本次未写入该节结果，待独立验收后同步；第 6.6 节尚待实验。未启动回测或修改实验分支。

## 2026-12-08 第 6.5 节交易费用敏感性正文完成

- 新版正文：`docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1208_1.md`，基于 `_1208.md`（原 blob `d0f4bb7a728c4644945279bea5b79beebc755199`）新建，正文提交 `53b44d626ddf1da679e83cc62c6cd014b4877fa5`，文字校订提交 `6690dffba11ae7de36226cb16a02ffdb7fe83517`。费用分析来源固定为实验分支 `3647b3eef7f7e2b074cd2b9b6eef5854c20c66f5`，182 个唯一主样本模型市场日、独立留出 2 个模型日、9 档假设费率，未新增回测。
- 完成 6.5.1 费率情景与经济效应分解、6.5.2 策略排序与收益交叉费率、6.5.3 盈亏平衡返佣依赖及跨市场比较。新增式（6-2）—（6-5）、表 6-5（A–C）、图 6-3（A–C），明确同费率下单位成交额损益差不变，累计盈亏平衡与日等权口径有别。Bybit BTC 风险侧暂停相对 GLFT 在 +2/0/−0.5 bps 日均净改善 70.29/21.56/9.38 USDT，累计交叉费率 −0.8851 bps；连续费率上界依次由 GLFT、双边平移、风险侧暂停占据，切换点 −0.9428/−0.6404 bps，单侧防御外移未取得该区间最高总净损益。七市场风险侧暂停累计所需返佣均下降，独立留出交叉点 −0.9151 bps。
- 同步摘要、第 5.5 节原费率结论适用范围及附录 A/B。原第 4.6.1 节式（4-6）已定义统一 Maker 费率的静态净损益计算，无需重复修改；6.1—6.4、6.6、第7章保持原文。保留 45 个目录锚点与旧稿，三幅新增 PNG 引用固定版本实验归档，最终中文统一重绘待整图。第 6.6 节尚待实验，第7章待写作。未修改实验分支与冻结配置。

## 2026-12-09 第6.6节正文完成及第六章收尾

- 今日论文统一版本：`docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1209.md`，基于 `_1208_1.md`（原 blob `4af19eed23dd38fb4d4b5b1f9ce84a86f0868067`），正文提交 `03aa137a6620547285ffdaadb690f3422304810f`。实验数据固定于 `ac76d26579e65a3cd677f07d1f4a67e4081eba02`，含最终勘误与原预注册统计补充。
- 第6.6节按三个经济学结论组织：不同风险偏好下的信号增量价值、信号阈值的均值—尾部—成交机会权衡、双滚动估计窗口下的经济效果稳定性。Γ=100 时累计减亏 17.27%、单位成交额改善保留 98.1%；严重毒单精确率随阈值收紧由 10.50% 升至 12.56%，与 ES10 改善排序相吻合；双窗口变动毛损益效应保留率 97.8%—104.3%。保留 1.645 倍标准差基准，不重新选参。四类主要指标在 70 个配对场景日全部改善，尾部风险逐日改善不完全一致。
- 新增表6-6（A—C）、图6-4（A—D），以累计减亏比例作为正文主口径，日度相对减亏等权均值仅表注说明。正文简述小样本检验结果；两套统计协议及32项唯一比较校正、共同预热起点和工程验收细节集中附录B。摘要仅增一句参数稳健性实证结论，第四章4.4、4.6.3轻量同步，附录A/B更新。
- 回读核查通过：45个目录锚点、图表编号、源图文件、基准阈值精度、旧版文件及第1—3章、第5章、第6.1—6.5节、第7章、参考文献、附录C完整保留。实验分支未修改，未新增回测。4幅新增图仍采用固定实验归档PNG，中文图件统一重绘留待终稿阶段。
- 至此第1—6章阶段性正文及全部主要实证实验完成；下一步撰写第7章，随后全文学术审查、摘要与图表格式统校、Word终稿排版。今日后续修改直接在 `_1209.md` 继续，不另起日期内版本。

## 2026-12-09 第7章正文完成

- 今日统一稿仍为 `docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1209.md`，直接修改原文件，正文提交 `a7fc786dcb8c8aff09501ef07a59f193c9ccf009`（blob `89571e8148082bc1d55b2e7da15966abc8f2ab3f`）。第6.6.1节图表交叉引用此前已补齐，本轮保留；第6.6节收束句按用户指定措辞调整。
- 第7章完成7.1主要研究结论（5段）、7.2实践启示（3段）、7.3研究局限与未来展望（4段）；合计3929个汉字，4319个非空白字符。H1为方向一致的样本内支持，H2获得支持但尾部改善非全覆盖，H3部分支持，区分方向防错价值、风险时点识别及无方向防御对照。累计减亏、延迟增量半衰期、静态费率边界与第1—6章口径一致。
- 固定提交回读验证通过：除6.6指定收束句和第7章外，其他正文、摘要、参考文献及附录逐字不变；45个目录锚点保留。不新增回测、不修改实验分支。
- 第1—7章阶段性正文全部完成。下一轮进入全文学术审查、语言精修、文献核验、图表及单位格式统校（含附录A去掉“预计”及规划性质表述），随后制作Word终稿。今天仍只使用 `_1209.md`，不另起日内版本。

## 2026-12-09 全文首轮格式统校与文献占位清理

- 仍直接修改 `docs/跨交易所领先滞后信号与高频做市逆向选择缓解研究_1209.md`，正文提交 `922ecf4aabc91e85bd13acb0d874b999332c8c22`（blob `3da4748fd6cc67f6f77fae43682f100430191995`）。刘俊论文原始 PDF 封面未载年份，2022 年仅为实证数据日期、2025 年为 PDF 生成日期，公开书目检索未核得授予年份；按用户备选方案移除该条文献及第2.1节对应综述句，原[30]软件文档顺延为[29]，不臆填年份。
- 修复第6.3节两处裸 p 公式、阶段性稿标识、附录A标题与引言、未使用 h29 锚点；统一52个图表标题与附录图表编号的空格、24幅图的居中HTML嵌入语法（保留原图链接与既有760/900宽度）、5处风险厌恶单位数学格式及相关时间单位/alt文字；保留API频道名 `depth@100ms`。第7.1节五段加入顺序领起，第7.2节按用户指定措辞精修延迟链路表述。
- 固定提交回读一致，44个剩余目录锚点及全部目录链接有效，29条参考文献编号连续，无裸行内公式/年份占位/草稿标识，图件链接完全不变。未改实验数值、策略与实验分支。其他参考文献的逐条真实性核查、中文图件重绘、Word排版及全文学术审查仍待完成。

## 2026-12-09 第6章图表源数据集中归档

- 延续第3—5章的 `docs/paper_figure_data/`，复制七组正式归档共104个 CSV/JSON/MD 文件（留出11、跨所23、跨币种20、行情/订单延迟9、队列8、费用14、参数19），覆盖第6章17个表格面板及13幅图，源文件 Git blob 原样复用。
- 新增 `docs/paper_figure_data/CHAPTER6_INDEX.md`，列出图表与源数据、冻结来源版本、口径说明；五份实验绘图参考脚本归档于 `docs/paper_figure_scripts/chapter6_reference/`，既有绘图 README 补充索引。保留原脚本逻辑，未承诺独立运行；未新增回测或重绘、未复制原始行情和非正文单币种备用图。
- 正文 `_1209.md`、原图、旧第3—5章数据和实验分支保持不变。后续中文图件重绘可直接从论文分支数据读取，不依赖重新回测。
