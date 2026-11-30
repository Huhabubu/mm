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
- **云端安全调度、全市场独立审计与解耦 v2 缓存推进中**：
  - 新增路径隔离调度工作流 `.github/workflows/paper-kaggle-dispatch.yml`、`scripts/kaggle_dispatch_helper.py`、`scripts/tokyo_l2_raw_audit.py`、`kaggle/tasks/raw_data_audit.py`、`scripts/aggregate_raw_audit.py` 及解耦 v2 缓存扩展（`tokyo_l2_bt_cache.py` / `tokyo_l2_gdrive_cache.py` / `convert_and_cache.py --decoupled-v2`），本地 `21/21` 单元测试全部通过。
  - 已启动单日试跑（`2026-11-23` 四所全市场 384 分区独立 EOF 扫描），后续分批完成 `2026-11-24..29` 全市场审计与 Gate BTC 合格日解耦持久化。
