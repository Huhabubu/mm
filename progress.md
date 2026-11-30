# 当前进度

- 基线 exp/tokyo-l2-glft @ f04912e9bb888b33754ee1944fded75817e5c2e5。
- 新分支已整理下载、转换、缓存、适配、GLFT、六模型、Stage1–5C 和报告；提取有效旧函数，不继承旧实验入口。提供本地 Kaggle 准备/提交入口。
- 没有迁入历史结果，未运行新正式实验。原分支已有11月23日诊断性回放，不属于本分支正式结论。
- 待验收：源码编译、新旧数值一致性、本地 Kaggle 与 QA 快照准备、小样本回放、严格质检准入、Stage4/5C 独立锁定及样本外运行。不得将静态核查当真实测试。
- 不修改策略参数、生产采集、质检及原分支。

## 2026-11-30 Google Drive 持久化缓存（`gdrive_cache`）代码接入与本地验证（待 Windows 凭据上传与 Kaggle 实测）

- 基线 `paper/research-v1 @ 96a0e649a104660ae3650b3fa9c9198ae185ad1a`。
- **已完成代码与安全隔离（未修改受保护文档、策略参数、生产采集配置与原始行情只读 `[qa]` / `gdrive_main` 配置，未运行策略回测）**：
  - `.gitignore` 新增 `rclone.conf` 与 `*.rclone.conf`，防止本地配置入库。
  - 新增独立缓存模块 [scripts/tokyo_l2_gdrive_cache.py](scripts/tokyo_l2_gdrive_cache.py)：严格只接受单节 `[gdrive_cache]`（`type=drive`、`scope=drive.file`、`root_folder_id=1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd`、含有效 `refresh_token`，拒绝含 `gdrive_main`/`qa` 或其他节的配置）；运行时在 `/tmp` 生成 `0o600` 可写副本并以 `--config` 显式调用、剥离 `RCLONE_CONFIG` 环境变量；支持强制过期令牌自动刷新验证、原子提交顺序（`cache_manifest.json` 最后上传）、上传后远端大小/MD5 与 manifest 回读 SHA-256 校验，默认限速 `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`。
  - 新增 Windows/本地安全提取与私有 Dataset 发布脚本 [scripts/prepare_gdrive_cache_dataset.py](scripts/prepare_gdrive_cache_dataset.py)：仅通过 `rclone config show gdrive_cache` 提取单节配置并在仓库外临时目录上传为私有 Kaggle Dataset，校验 `is_private=True` 后立即清理临时目录。
  - 新增 Kaggle 独立探测任务 [kaggle/tasks/gdrive_cache_probe.py](kaggle/tasks/gdrive_cache_probe.py) 与任务定义 [kaggle/job_gdrive_cache_probe.json](kaggle/job_gdrive_cache_probe.json)（验证强制令牌自动刷新、限速小文件上传、远端 MD5、下载逐字节 SHA-256 校验与清理，不跑回测）。
  - 新增 Kaggle 逐日 NPZ 转换与缓存任务 [kaggle/tasks/convert_and_cache.py](kaggle/tasks/convert_and_cache.py) 与模板 [kaggle/job_convert_and_cache.example.json](kaggle/job_convert_and_cache.example.json)（支持逐日转换、限速上传、校验、缓存复用与临时文件清理，不跑策略回测），并同步接入 [kaggle/tasks/unified_backtest.py](kaggle/tasks/unified_backtest.py)（单日与批量模式均支持远端缓存命中跳过重转及未命中限速上传校验）与 [scripts/tokyo_l2_experiment_config.py](scripts/tokyo_l2_experiment_config.py)。
  - 扩展 [kaggle/launcher.py](kaggle/launcher.py) 与 [kaggle/local_submit.py](kaggle/local_submit.py) 支持可选第二个私有 Dataset `--cache-cred-dataset`（强制校验 `is_private=True`）及上述两项新任务。
- **已完成本地测试（合成/Mock 验证，非 Kaggle 真机实测）**：
  - 全仓 `python3 -m py_compile scripts/*.py kaggle/*.py kaggle/tasks/*.py` 通过。
  - 新增 [scripts/test_tokyo_l2_gdrive_cache.py](scripts/test_tokyo_l2_gdrive_cache.py) 共 **7/7** 项测试通过：多节/非 `drive.file`/错误文件夹拦截、强制过期令牌刷新+限速上传参数+MD5/SHA-256 往返校验与凭据脱敏、NPZ 缓存原子提交顺序与篡改拒绝、`prepare_gdrive_cache_dataset.py` 干跑脱敏、`launcher.py` 双私有 Dataset 打包及 `gdrive_cache_probe.py` CLI 端到端测试。
- **阻塞与待执行真机验收**：
  - 当前云端 Linux 环境无法访问 Windows 本地 `D:\rclone\rclone.exe` 配置及本地 Kaggle 凭据，因此**尚未**在 Kaggle 真机上完成 `gdrive_cache` 令牌自动刷新实测与真实逐日 NPZ 上传/复用验收。需由用户在 Windows 本地执行安全提取上传至私有 Kaggle Dataset，并依次运行 `job_gdrive_cache_probe.json` 与 `job_convert_and_cache.example.json`（均不跑策略回测），完成后补录真实 Kaggle 运行证据。

