# Bybit 优先实验组解耦 v2 批量数据转换与缓存持久化验收报告

> 本文档全部数值由已归档的 Kaggle 实跑 JSON/CSV 产物自动汇总生成，未经任何手工改写。`2026-11-30` 留出集严格未触碰；`audit/`、`docs/`、`README.md`、`AGENTS.md`、`collector/` 及 GLFT/跨所信号策略代码均零修改。

## 1. 分支、提交哈希与运行记录（Section 8.1）

| 项目 | 值 |
|---|---|
| 工作分支 | `exp/bybit-v2-backtest-acceptance` |
| 已验收首日起点基线 | `98d0e14b`（Day-1 `2026-11-28` BTC 验收 Run `46850974289`） |
| 批量转换与跨日种子核心提交 | `1974d6f4` → `61d07d71` → `e7f52d02` → `2c37d9a0` → `36798475` → `50511004` → `13812e4f` → `1f2da3e9` |
| 统一 `converter_sha256`（Batch A = Batch B） | `c7b01b52599a84b134fd3f309d75562655bd7555b1f8b66d51241a926450c647` |
| 真实行情 Focused Parity 验收（Section 6.1） | GHA Run `46878685663`（commit `2c37d9a0`，耗时 `282.5s`，6/6 币种通过） |
| Batch A（`2026-11-23..26`，48 份缓存 + `11-24→11-25` 跨日验证） | 提交 Run `46880147878`（`36798475`）→ 接续拉取 Run `46934662134`（`50511004`，`complete`，Kaggle 耗时 `33,604.1s`） |
| Batch B（`2026-11-27..29`，36 份缓存，含 `11-28` BTC 全日对齐） | 提交 Run `46978229778`（`13812e4f`）→ 接续拉取 Run `47063576511`（`1f2da3e9`，`complete`，Kaggle 耗时 `21,312.8s`） |
| 审计版本绑定 (`audit_digest`) | `unified_7day_final_e2b8c52b`（`audit/` 冻结于 `e2b8c52b`） |

## 2. 缓存完成度与 Google Drive 容量总览（Section 8.3 & 8.4）

| 指标 | 数值 |
|---|---:|
| 目标正式 v2 缓存总数（Binance 42 + Bybit 42） | **84** |
| 已完成并上传验证（formal） | **84 / 84** |
| 其中：新建转换并上传 (`converted_and_uploaded`) | **84**（统一新版 `converter_sha256` 生成，未复用旧 key） |
| 其中：命中已有缓存 (`cache_hits`) | **0** |
| 回拉复用校验通过 (`reuse_verified`) | **84 / 84** |
| 失败 (`failed`) / 未完成 (`pending`) / 半日诊断 (`diagnostic`) | **0 / 0 / 0** |
| 84 份正式 v2 缓存总占用（Google Drive `gdrive_cache`） | **17,599,615,727 bytes（16.391 GiB）** |
| `2026-11-24` Bybit 6 币种跨日种子占用（`_cross_day_seeds/`） | **33,721 bytes（32.93 KiB）** |
| 本轮新增 `gdrive_cache` 合计占用 | **17,599,649,448 bytes（16.391 GiB）** |
| 实际下载原始行情总量（14 个交易所日 × 96 分区） | **57,722,576,012 bytes（53.758 GiB）** |

> 注：Day-1 单币种验收（`98d0e14b`）产生的旧 `converter_sha256` 下 2 份 `2026-11-28` BTC 缓存（`381,149,432 bytes ≈ 363.5 MiB`）仍保留于 Drive 作为历史对照，未计入本轮 84 份统一 key 统计；Batch B 已在统一 `converter_sha256` 下重算并与旧版所有 NPZ 及 `contract_spec.json` 核对逐字节 SHA-256 完全一致。

## 3. Bybit `2026-11-24 → 2026-11-25` 跨日盘口连续性验证与种子溯源（Section 8.5）

**结论：6 / 6 币种（`BTC, ETH, SOL, XRP, DOGE, SUI`）全部通过五项跨日连续性验证**，且全部满足严格无间隙衔接（`rx_seq_gap = 0`、`seq_delta = +1`、干跑后 `50 / 50` 档未交叉、合约经济字段 5/5 一致、`0` 条 disqualifying META）。因此 `2026-11-25` 六个 Bybit 市场日全部生成绑定 `cross_day_seed_sha256` 的**完整日正式 v2 缓存**，无任何币种降级为 `12:00–24:00Z` 诊断半日缓存。

| 币种 | `11-24` 日终锚点 `(conn, epoch, seq)` | `11-24` 末帧 → `11-25` 首帧 `rx_seq` (`gap`) | `11-25` 首条深度 `seq` (`delta`) | 干跑后盘口（Bid / Ask，档位） | 验证模式 | `seed_payload_sha256`（前 16 位） | 种子远端路径（已校验） |
|---|---|---|---:|---|---|---|---|
| `BTC` | `(B, 7, 20060651)` | `83268686 → 83268687` (`0`) | `20060652` (`+1`) | `59798.1 / 59798.2` (`50/50`) | `cross_day_seed_verified` | `731ba1357af67604` | `converted_hbt/_cross_day_seeds/bybit_linear/BTC/2026-11-24/cross_day_seed_bybit_linear_BTC_2026-11-24.json` (`5561B`, verified=`True`) |
| `ETH` | `(B, 7, 21464218)` | `83268686 → 83268687` (`0`) | `21464219` (`+1`) | `1679.2 / 1679.21` (`50/50`) | `cross_day_seed_verified` | `9bdbc20ae8185606` | `converted_hbt/_cross_day_seeds/bybit_linear/ETH/2026-11-24/cross_day_seed_bybit_linear_ETH_2026-11-24.json` (`5478B`, verified=`True`) |
| `SOL` | `(B, 7, 18175667)` | `83268686 → 83268687` (`0`) | `18175668` (`+1`) | `69.64 / 69.65` (`50/50`) | `cross_day_seed_verified` | `bbf3a77332d6ef4c` | `converted_hbt/_cross_day_seeds/bybit_linear/SOL/2026-11-24/cross_day_seed_bybit_linear_SOL_2026-11-24.json` (`5417B`, verified=`True`) |
| `XRP` | `(B, 7, 19460397)` | `83268686 → 83268687` (`0`) | `19460398` (`+1`) | `0.9244 / 0.9245` (`50/50`) | `cross_day_seed_verified` | `576241d52c14c374` | `converted_hbt/_cross_day_seeds/bybit_linear/XRP/2026-11-24/cross_day_seed_bybit_linear_XRP_2026-11-24.json` (`5693B`, verified=`True`) |
| `DOGE` | `(B, 7, 15149364)` | `83268686 → 83268687` (`0`) | `15149365` (`+1`) | `0.05528 / 0.05529` (`50/50`) | `cross_day_seed_verified` | `1960b2678f131383` | `converted_hbt/_cross_day_seeds/bybit_linear/DOGE/2026-11-24/cross_day_seed_bybit_linear_DOGE_2026-11-24.json` (`5912B`, verified=`True`) |
| `SUI` | `(B, 7, 14008128)` | `83268686 → 83268687` (`0`) | `14008129` (`+1`) | `0.6481 / 0.6482` (`50/50`) | `cross_day_seed_verified` | `ef01a88c70974a20` | `converted_hbt/_cross_day_seeds/bybit_linear/SUI/2026-11-24/cross_day_seed_bybit_linear_SUI_2026-11-24.json` (`5660B`, verified=`True`) |

- **来源归档校验**：全部 6 份种子均源自同一 `bybit_linear 2026-11-24` 归档清单 `seed_source_sha256 = 04db5858ae1e1db0a002fac7d5172990598e972f0ee3fb9117d0ffeaf0967cfa`，同一采集进程 `boot_id = trial15_20261122T0745Z_1795333473410706867`。
- **回测端接入说明**：`2026-11-25` 六份 Bybit 正式缓存的 `cache_key` 已绑定各自 `cross_day_seed_sha256`，且 [`unified_backtest.py`](file:///home/antigravity/Huhabubu/mm/kaggle/tasks/unified_backtest.py) 已支持通过 `cross_day_seed_sha256_by_date` 精确命中对应带种正式缓存。

## 4. 优化前后对比：下载次数、扫描次数、耗时与资源消耗（Section 8.6）

### 4.1 2026-11-28 同日实测对比（单币种串行基线 vs 六币种单遍分组扇出）

| 维度 | 优化前（Day-1 `11-28` 单币种 BTC 实测） | 优化前推算（`11-28` 六币种独立跑） | 优化后（Batch B `11-28` 六币种分组单遍实测） | 改善倍数 |
|---|---:|---:|---:|---:|
| 原始分区下载次数 | `192`（96+96） | `1,152`（6×192） | **`192`**（96+96） | **6.00× 减少** |
| 原始分区解压扫描次数 | `192` | `1,152` | **`192`**（每分区严格 1 次） | **6.00× 减少** |
| 原始归档下载流量 | `4.33 GiB` | `26.01 GiB` | **`4.33 GiB`** | **6.00× 减少** |
| Binance 端到端耗时（含上传+回拉验证） | `1215.5s`（1 币种） | `~7293s`（6 币种） | **`2553.6s`**（6 币种） | **2.86× 加速** |
| Bybit 端到端耗时（含上传+回拉验证） | `778.2s`（1 币种） | `~4669s`（6 币种） | **`2983.0s`**（6 币种） | **1.57× 加速** |
| `2026-11-28` 合计耗时 | `1993.7s`（2 份缓存） | `~11962s`（~3.32h，12 份缓存） | **`5536.5s`**（~1.54h，12 份缓存） | **2.16× 加速** |
| 峰值 RSS 内存 | `6,602.1 MB`（1 币种） | `~6.6 GiB` | **`14,894.5 MB`**（6 币种并发状态，远低于 30 GiB 上限） | 可控安全 |

### 4.2 七日全量（`2026-11-23..29`，84 份缓存）汇总

| 指标 | 未优化基线（按币种逐条跑） | 优化后实测（Batch A + Batch B） |
|---|---:|---:|
| 原始分区下载总次数 | `8,064`（84×96） | **`1,344`**（14×96，**6.00× 减少**） |
| 原始分区扫描总次数 | `8,064` | **`1,344`**（每分区严格 1 遍，**6.00× 减少**） |
| 原始归档下载总流量 | `322.55 GiB` | **`53.76 GiB`**（节省 **`268.79 GiB`**） |
| Kaggle 累计运行耗时 | 估算 `~32–36h`（需 4–5 批） | **`54916.9s`（15h 15m）**：Batch A `33,604.1s`（9h20m）+ Batch B `21,312.8s`（5h55m） |
| 峰值 RSS / 剩余 `/kaggle/working` 磁盘 | — | Batch A `20,908.4 MB` / `19.5 GiB`；Batch B `14,894.5 MB` / `19.5 GiB`（每份缓存完成即清理临时盘） |

## 5. Section 6.1 定向测试与真实分区一致性验证结果（Section 8.8）

1. **本地单元测试**：[`test_batch_convert_v2.py`](file:///home/antigravity/Huhabubu/mm/scripts/test_batch_convert_v2.py)（5/5 通过）+ `scripts/test_tokyo_l2_*.py`（16/16 通过）= **21 / 21 全部通过**，覆盖多币种分组扇出一致性、Binance/Bybit 元数据隔离、跨日种子导出/注入与 5 项拒绝用例、`ok_with_known_gaps` 准入以及缓存 key 绑定。
2. **真实行情双分区 Focused Parity（Run `46878685663`，`2026-11-28T00:00Z` + `12:00Z`）**：
   - Binance 6 币种单遍 vs BTC 单币种：`btc_exact_array_equal = True`（6/6 币种 `ok`）；
   - Bybit 6 币种单遍 vs BTC 单币种：`btc_hbt_exact_equal = True`、`btc_l1_exact_equal = True`、`btc_edges_exact_equal = True`（6/6 通过 `validate_event_order` 与实时合约规格加载，6/6 导出种子 `book_valid = true`）。
3. **全日级逐字节一致性复核（Batch B `2026-11-28` BTC vs Day-1 验收基线 `98d0e14b`）**：

| 产出文件 | Day-1 单币种验收（`98d0e14b`） | Batch B 六币种单遍（`13812e4f`） | 是否逐字节一致 |
|---|---|---|---|
| `binance_bbo_BTC_20261128.npz` | `207,507,908B` / `5f4945c87b9d0c3d` | `207,507,908B` / `5f4945c87b9d0c3d` | **EXACT MATCH** |
| `bybit_linear_l1_BTC_20261128.npz` | `15,829,454B` / `40226bef85e9792f` | `15,829,454B` / `40226bef85e9792f` | **EXACT MATCH** |
| `bybit_linear_l2_edges_BTC_20261128.npz` | `17,813,523B` / `e75d922e63118b84` | `17,813,523B` / `e75d922e63118b84` | **EXACT MATCH** |
| `bybit_linear_l2_BTC_20261128.npz` | `139,764,091B` / `15a26bf7873f42e8` | `139,764,091B` / `15a26bf7873f42e8` | **EXACT MATCH** |
| `contract_spec.json` | `1,110B` / `e787faa880b059a9` | `1,110B` / `e787faa880b059a9` | **EXACT MATCH** |

## 6. 更新后的 Bybit 优先实验组候选市场日准入表与待观察风险（Section 8.7）

严格区分四个独立状态：**缓存转换完成**（42/42）、**数据准入状态**（42/42 全部达到 Tier-1 正式可回测：30 份全净 + 6 份 `11-25` 跨日种子衔接且含 Binance 2.22s 信号隔离缺口 + 6 份 `11-26` 含 Binance 1.42s 信号隔离缺口）、**正式回测确认**（仅 `2026-11-28 BTC` 完成首日工程验收，其余 41 份待多日回测验证）与**半日诊断**（0 份）。

| 日期 | 币种 | 原准入状态 | 缓存转换状态 | 数据准入状态 | 回测确认状态 | Binance `signal_bbo` Key (`stream_status`) | Bybit `maker_market` Key (`cross_day_mode`) |
|---|---|---|---|---|---|---|---|
| `2026-11-23` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `256f23d0a8d21acc46b1d9a1` (`ok`) | `7b3eecc9d0ade171061f2db0` (`-`) |
| `2026-11-23` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `62ec24f9fd6e82859ad7001b` (`ok`) | `2dc0bccc8694f970c945fb23` (`-`) |
| `2026-11-23` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `45180610b12e42d6574f1e3b` (`ok`) | `ce73651f2999cc4d7923b90b` (`-`) |
| `2026-11-23` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `8f2bfc4b652c999ed453c389` (`ok`) | `2296a3e3b2fe39944c17fbf2` (`-`) |
| `2026-11-23` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `a8bc9e696202d9ee4c9160d3` (`ok`) | `9156a4e9ece080a733ac822c` (`-`) |
| `2026-11-23` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `d1764846ab2e8d81aec533e2` (`ok`) | `912018fa1259928f4e51df45` (`-`) |
| `2026-11-24` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `31ba11aa91e954219b626bef` (`ok`) | `c74fff16d049703d03e2c5df` (`-`) |
| `2026-11-24` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `5e7bbf158282e5d20dd33ed4` (`ok`) | `d1f9385c0a6bf7f240e74eb2` (`-`) |
| `2026-11-24` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `a98c25f48b44a36f4b29880d` (`ok`) | `8e9cfc4c67080e23e56ff185` (`-`) |
| `2026-11-24` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `bb4d0b6e0feb5fb279c9a091` (`ok`) | `8639a8d51770a225307b7b73` (`-`) |
| `2026-11-24` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `a8a9b1e4d552aef8d5f82557` (`ok`) | `b792326e5d42e01c2cab48c8` (`-`) |
| `2026-11-24` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `3b6875a2900a9f9f760e8853` (`ok`) | `e9a58e5bcc0a35c9048afb5c` (`-`) |
| `2026-11-25` | `BTC` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `7fcf940b3c98dbb9fbeca67c` (`ok_with_known_gaps`) | `bdadcbe032a6a1b7422c1d3f` (`cross_day_seed_verified`) |
| `2026-11-25` | `ETH` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `9a30b89e09327929cdaaf205` (`ok_with_known_gaps`) | `429a44360babe01ce7391a5d` (`cross_day_seed_verified`) |
| `2026-11-25` | `SOL` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `883dd3023bcb0c3a8e349d23` (`ok_with_known_gaps`) | `12317d1cfc9595ac6bd60eed` (`cross_day_seed_verified`) |
| `2026-11-25` | `XRP` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `954950779956bb9c34def02a` (`ok_with_known_gaps`) | `364cbb68264a1bc6d1f1f0fe` (`cross_day_seed_verified`) |
| `2026-11-25` | `DOGE` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `34c1e5dd80b326815ce3f699` (`ok_with_known_gaps`) | `a8269224a1d662c8df4b9478` (`cross_day_seed_verified`) |
| `2026-11-25` | `SUI` | `pending_cross_day_stitch_1124_1125` | `complete_formal_verified` | `tier1_formal_eligible_cross_day_seeded` | `pending_formal_backtest` | `acf4e6ce9e2f6a64162bb5d9` (`ok_with_known_gaps`) | `86213ee4275efb103be4c877` (`cross_day_seed_verified`) |
| `2026-11-26` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `13eee639627723657de74202` (`ok_with_known_gaps`) | `b2df2f326dc57886616b098a` (`-`) |
| `2026-11-26` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `87ab3b41bfcd0603443d125d` (`ok_with_known_gaps`) | `09bbad1adfad87f3c3f86de7` (`-`) |
| `2026-11-26` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `1c6f05179844215478d575da` (`ok_with_known_gaps`) | `011aaa04d1c1793d9e16dd44` (`-`) |
| `2026-11-26` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `346619e76cc689c6f78cc0f2` (`ok_with_known_gaps`) | `7ce78a25526c4eddcf515aef` (`-`) |
| `2026-11-26` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `f4b95a9f6db7c0e79143c81f` (`ok_with_known_gaps`) | `26ee848ff42fdb33a935b707` (`-`) |
| `2026-11-26` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible_with_isolated_signal_gap` | `pending_formal_backtest` | `52acc055955b9cfaa8791f6c` (`ok_with_known_gaps`) | `39351d1f9b9f237c03b80a8e` (`-`) |
| `2026-11-27` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `edc37e511164434547dbd6b0` (`ok`) | `85c9da98a14abaadad2dc4e7` (`-`) |
| `2026-11-27` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `6d6265a42d92f51b88a88914` (`ok`) | `c5f197da1ae33fc84534d742` (`-`) |
| `2026-11-27` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `1bf7ef606ce56e2bde14e444` (`ok`) | `6aa2aef90a9062edd4f2d0b5` (`-`) |
| `2026-11-27` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `bb48641f34c400ad0fcd813a` (`ok`) | `06585210ada993b5f29fd43d` (`-`) |
| `2026-11-27` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `02cb34086006287a4f579083` (`ok`) | `73ee8799c6b4bb9a10c76624` (`-`) |
| `2026-11-27` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `b632ae5de65fa2b3f316d50c` (`ok`) | `795690c391ea6033758bf594` (`-`) |
| `2026-11-28` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `day1_acceptance_confirmed_run_46850974289` | `9385cde058cb60515f2e4a7f` (`ok`) | `4179794ca541e20b009cb5ad` (`-`) |
| `2026-11-28` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `db1fdbe19492565d1b6421c6` (`ok`) | `f88953104bb877c86a07fc06` (`-`) |
| `2026-11-28` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `892b41147e695a646c02dc71` (`ok`) | `afddb13451ec4cc41f25673b` (`-`) |
| `2026-11-28` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `b2ae51826b94cfa9482777f1` (`ok`) | `f3cc19617b42db970fa01869` (`-`) |
| `2026-11-28` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `b2f47b26034d116a6fb4c4b5` (`ok`) | `b9cd960047f543f6b0998d30` (`-`) |
| `2026-11-28` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `498b71f771530c3fe192a89a` (`ok`) | `8ce570b0773094a1f085f273` (`-`) |
| `2026-11-29` | `BTC` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `60e7719e882a7a4ebb420a67` (`ok`) | `49b6a6e0614a0293adf8eb2d` (`-`) |
| `2026-11-29` | `ETH` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `d2b0bf54e0bd15a58012b473` (`ok`) | `3404e4f86f5f61e57c1aa8c0` (`-`) |
| `2026-11-29` | `SOL` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `06940a9838f550e4d4a50571` (`ok`) | `9013ab2e6fcfe604aac79626` (`-`) |
| `2026-11-29` | `XRP` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `188b39db4a67e279f4e9d02b` (`ok`) | `d8cae2d92162b08f93bf3a8b` (`-`) |
| `2026-11-29` | `DOGE` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `72b6f31f3851ef695c4a2b98` (`ok`) | `c3dbf77728a6bcfe39787793` (`-`) |
| `2026-11-29` | `SUI` | `tier1_formal_eligible` | `complete_formal_verified` | `tier1_formal_eligible` | `pending_formal_backtest` | `fe36288e547814389888b5fd` (`ok`) | `83d573e5d81e2ffc5f8b0523` (`-`) |

### 后续多日多币种回测前需注意的残留风险
1. **Binance `2026-11-25`（2.22s）与 `2026-11-26`（1.42s）双连接短时中断隔离**：对应 12 个市场日的 Binance `signal_bbo` 缓存状态为 `ok_with_known_gaps`（零时钟未认证、零本地丢帧），`binance_bbo_report.json` 中已保留精确 `gaps` 区间；回测执行时必须启用信号缺口隔离/撤单保护，并在归因中标注隔离窗口。
2. **Bybit `2026-11-25` 跨日种子回测消费**：回测调用 [`_fetch_decoupled_v2_day`](file:///home/antigravity/Huhabubu/mm/kaggle/tasks/unified_backtest.py) 时需传入 `cross_day_seed_sha256_by_date`（可从 [`merged_84_cache_inventory.csv`](file:///home/antigravity/Huhabubu/mm/reports/batch_convert_bybit_v2/merged_84_cache_inventory.csv) 自动读取），以确保精确命中带种正式缓存；建议多日回测后将 `2026-11-25` 与其余 6 天做子样本敏感性对照。
3. **Bybit `2026-11-24` 短暂盘口不可重建（~7.7ms）与瞬时交叉**：缓存中保留完整事件流与盘口状态标记，回测阶段按统一异常区间规则隔离统计。
4. **多币种合约参数与 tick/lot 规模差异**：除 `2026-11-28 BTC` 外其余 41 个市场日（尤其低单价 `DOGE`、`SUI`、`XRP`）尚未完成实跑回测，正式多日回测启动前需核对策略最小下单量、持仓上限与 `contract_spec.json` 的映射一致性。
5. **留出集与非优先所隔离**：`2026-11-30` 严格未读取未转换；Bitget（待 RPI 过滤）与 Gate（待按日分级）未纳入本批缓存。

## 7. 全量 84 份缓存状态明细表（Section 8.2）

| # | `date` | `exchange` | `symbol` | `cache_key` | `remote_dir` | `bytes` | `status` | `stream_status` | `reuse_verified` |
|---:|---|---|---|---|---|---:|---|---|---|
| 1 | `2026-11-23` | `binance_futures` | `BTC` | `256f23d0a8d21acc46b1d9a1` | `converted_hbt/binance_futures/BTC/2026-11-23/256f23d0a8d21acc46b1d9a1` | `591,341,513` | `complete` (`formal`) | `ok` | `True` |
| 2 | `2026-11-23` | `binance_futures` | `ETH` | `62ec24f9fd6e82859ad7001b` | `converted_hbt/binance_futures/ETH/2026-11-23/62ec24f9fd6e82859ad7001b` | `549,617,345` | `complete` (`formal`) | `ok` | `True` |
| 3 | `2026-11-23` | `binance_futures` | `SOL` | `45180610b12e42d6574f1e3b` | `converted_hbt/binance_futures/SOL/2026-11-23/45180610b12e42d6574f1e3b` | `146,927,804` | `complete` (`formal`) | `ok` | `True` |
| 4 | `2026-11-23` | `binance_futures` | `XRP` | `8f2bfc4b652c999ed453c389` | `converted_hbt/binance_futures/XRP/2026-11-23/8f2bfc4b652c999ed453c389` | `157,466,109` | `complete` (`formal`) | `ok` | `True` |
| 5 | `2026-11-23` | `binance_futures` | `DOGE` | `a8bc9e696202d9ee4c9160d3` | `converted_hbt/binance_futures/DOGE/2026-11-23/a8bc9e696202d9ee4c9160d3` | `79,891,490` | `complete` (`formal`) | `ok` | `True` |
| 6 | `2026-11-23` | `binance_futures` | `SUI` | `d1764846ab2e8d81aec533e2` | `converted_hbt/binance_futures/SUI/2026-11-23/d1764846ab2e8d81aec533e2` | `64,633,706` | `complete` (`formal`) | `ok` | `True` |
| 7 | `2026-11-23` | `bybit_linear` | `BTC` | `7b3eecc9d0ade171061f2db0` | `converted_hbt/bybit_linear/BTC/2026-11-23/7b3eecc9d0ade171061f2db0` | `400,896,349` | `complete` (`formal`) | `ok` | `True` |
| 8 | `2026-11-23` | `bybit_linear` | `ETH` | `2dc0bccc8694f970c945fb23` | `converted_hbt/bybit_linear/ETH/2026-11-23/2dc0bccc8694f970c945fb23` | `424,003,787` | `complete` (`formal`) | `ok` | `True` |
| 9 | `2026-11-23` | `bybit_linear` | `SOL` | `ce73651f2999cc4d7923b90b` | `converted_hbt/bybit_linear/SOL/2026-11-23/ce73651f2999cc4d7923b90b` | `224,032,592` | `complete` (`formal`) | `ok` | `True` |
| 10 | `2026-11-23` | `bybit_linear` | `XRP` | `2296a3e3b2fe39944c17fbf2` | `converted_hbt/bybit_linear/XRP/2026-11-23/2296a3e3b2fe39944c17fbf2` | `285,697,116` | `complete` (`formal`) | `ok` | `True` |
| 11 | `2026-11-23` | `bybit_linear` | `DOGE` | `9156a4e9ece080a733ac822c` | `converted_hbt/bybit_linear/DOGE/2026-11-23/9156a4e9ece080a733ac822c` | `153,559,816` | `complete` (`formal`) | `ok` | `True` |
| 12 | `2026-11-23` | `bybit_linear` | `SUI` | `912018fa1259928f4e51df45` | `converted_hbt/bybit_linear/SUI/2026-11-23/912018fa1259928f4e51df45` | `144,695,777` | `complete` (`formal`) | `ok` | `True` |
| 13 | `2026-11-24` | `binance_futures` | `BTC` | `31ba11aa91e954219b626bef` | `converted_hbt/binance_futures/BTC/2026-11-24/31ba11aa91e954219b626bef` | `565,069,398` | `complete` (`formal`) | `ok` | `True` |
| 14 | `2026-11-24` | `binance_futures` | `ETH` | `5e7bbf158282e5d20dd33ed4` | `converted_hbt/binance_futures/ETH/2026-11-24/5e7bbf158282e5d20dd33ed4` | `591,320,826` | `complete` (`formal`) | `ok` | `True` |
| 15 | `2026-11-24` | `binance_futures` | `SOL` | `a98c25f48b44a36f4b29880d` | `converted_hbt/binance_futures/SOL/2026-11-24/a98c25f48b44a36f4b29880d` | `140,835,934` | `complete` (`formal`) | `ok` | `True` |
| 16 | `2026-11-24` | `binance_futures` | `XRP` | `bb4d0b6e0feb5fb279c9a091` | `converted_hbt/binance_futures/XRP/2026-11-24/bb4d0b6e0feb5fb279c9a091` | `150,482,661` | `complete` (`formal`) | `ok` | `True` |
| 17 | `2026-11-24` | `binance_futures` | `DOGE` | `a8a9b1e4d552aef8d5f82557` | `converted_hbt/binance_futures/DOGE/2026-11-24/a8a9b1e4d552aef8d5f82557` | `71,393,484` | `complete` (`formal`) | `ok` | `True` |
| 18 | `2026-11-24` | `binance_futures` | `SUI` | `3b6875a2900a9f9f760e8853` | `converted_hbt/binance_futures/SUI/2026-11-24/3b6875a2900a9f9f760e8853` | `56,562,723` | `complete` (`formal`) | `ok` | `True` |
| 19 | `2026-11-24` | `bybit_linear` | `BTC` | `c74fff16d049703d03e2c5df` | `converted_hbt/bybit_linear/BTC/2026-11-24/c74fff16d049703d03e2c5df` | `402,568,539` | `complete` (`formal`) | `ok` | `True` |
| 20 | `2026-11-24` | `bybit_linear` | `ETH` | `d1f9385c0a6bf7f240e74eb2` | `converted_hbt/bybit_linear/ETH/2026-11-24/d1f9385c0a6bf7f240e74eb2` | `420,533,611` | `complete` (`formal`) | `ok` | `True` |
| 21 | `2026-11-24` | `bybit_linear` | `SOL` | `8e9cfc4c67080e23e56ff185` | `converted_hbt/bybit_linear/SOL/2026-11-24/8e9cfc4c67080e23e56ff185` | `198,105,252` | `complete` (`formal`) | `ok` | `True` |
| 22 | `2026-11-24` | `bybit_linear` | `XRP` | `8639a8d51770a225307b7b73` | `converted_hbt/bybit_linear/XRP/2026-11-24/8639a8d51770a225307b7b73` | `278,754,405` | `complete` (`formal`) | `ok` | `True` |
| 23 | `2026-11-24` | `bybit_linear` | `DOGE` | `b792326e5d42e01c2cab48c8` | `converted_hbt/bybit_linear/DOGE/2026-11-24/b792326e5d42e01c2cab48c8` | `143,234,006` | `complete` (`formal`) | `ok` | `True` |
| 24 | `2026-11-24` | `bybit_linear` | `SUI` | `e9a58e5bcc0a35c9048afb5c` | `converted_hbt/bybit_linear/SUI/2026-11-24/e9a58e5bcc0a35c9048afb5c` | `126,718,415` | `complete` (`formal`) | `ok` | `True` |
| 25 | `2026-11-25` | `binance_futures` | `BTC` | `7fcf940b3c98dbb9fbeca67c` | `converted_hbt/binance_futures/BTC/2026-11-25/7fcf940b3c98dbb9fbeca67c` | `651,712,632` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 26 | `2026-11-25` | `binance_futures` | `ETH` | `9a30b89e09327929cdaaf205` | `converted_hbt/binance_futures/ETH/2026-11-25/9a30b89e09327929cdaaf205` | `658,453,492` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 27 | `2026-11-25` | `binance_futures` | `SOL` | `883dd3023bcb0c3a8e349d23` | `converted_hbt/binance_futures/SOL/2026-11-25/883dd3023bcb0c3a8e349d23` | `168,212,940` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 28 | `2026-11-25` | `binance_futures` | `XRP` | `954950779956bb9c34def02a` | `converted_hbt/binance_futures/XRP/2026-11-25/954950779956bb9c34def02a` | `151,955,080` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 29 | `2026-11-25` | `binance_futures` | `DOGE` | `34c1e5dd80b326815ce3f699` | `converted_hbt/binance_futures/DOGE/2026-11-25/34c1e5dd80b326815ce3f699` | `76,553,422` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 30 | `2026-11-25` | `binance_futures` | `SUI` | `acf4e6ce9e2f6a64162bb5d9` | `converted_hbt/binance_futures/SUI/2026-11-25/acf4e6ce9e2f6a64162bb5d9` | `64,831,567` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 31 | `2026-11-25` | `bybit_linear` | `BTC` | `bdadcbe032a6a1b7422c1d3f` | `converted_hbt/bybit_linear/BTC/2026-11-25/bdadcbe032a6a1b7422c1d3f` | `474,338,483` | `complete` (`formal`) | `ok` | `True` |
| 32 | `2026-11-25` | `bybit_linear` | `ETH` | `429a44360babe01ce7391a5d` | `converted_hbt/bybit_linear/ETH/2026-11-25/429a44360babe01ce7391a5d` | `484,815,374` | `complete` (`formal`) | `ok` | `True` |
| 33 | `2026-11-25` | `bybit_linear` | `SOL` | `12317d1cfc9595ac6bd60eed` | `converted_hbt/bybit_linear/SOL/2026-11-25/12317d1cfc9595ac6bd60eed` | `211,271,468` | `complete` (`formal`) | `ok` | `True` |
| 34 | `2026-11-25` | `bybit_linear` | `XRP` | `364cbb68264a1bc6d1f1f0fe` | `converted_hbt/bybit_linear/XRP/2026-11-25/364cbb68264a1bc6d1f1f0fe` | `295,648,404` | `complete` (`formal`) | `ok` | `True` |
| 35 | `2026-11-25` | `bybit_linear` | `DOGE` | `a8269224a1d662c8df4b9478` | `converted_hbt/bybit_linear/DOGE/2026-11-25/a8269224a1d662c8df4b9478` | `147,384,627` | `complete` (`formal`) | `ok` | `True` |
| 36 | `2026-11-25` | `bybit_linear` | `SUI` | `86213ee4275efb103be4c877` | `converted_hbt/bybit_linear/SUI/2026-11-25/86213ee4275efb103be4c877` | `123,405,498` | `complete` (`formal`) | `ok` | `True` |
| 37 | `2026-11-26` | `binance_futures` | `BTC` | `13eee639627723657de74202` | `converted_hbt/binance_futures/BTC/2026-11-26/13eee639627723657de74202` | `319,888,512` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 38 | `2026-11-26` | `binance_futures` | `ETH` | `87ab3b41bfcd0603443d125d` | `converted_hbt/binance_futures/ETH/2026-11-26/87ab3b41bfcd0603443d125d` | `336,617,102` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 39 | `2026-11-26` | `binance_futures` | `SOL` | `1c6f05179844215478d575da` | `converted_hbt/binance_futures/SOL/2026-11-26/1c6f05179844215478d575da` | `83,204,611` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 40 | `2026-11-26` | `binance_futures` | `XRP` | `346619e76cc689c6f78cc0f2` | `converted_hbt/binance_futures/XRP/2026-11-26/346619e76cc689c6f78cc0f2` | `87,535,149` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 41 | `2026-11-26` | `binance_futures` | `DOGE` | `f4b95a9f6db7c0e79143c81f` | `converted_hbt/binance_futures/DOGE/2026-11-26/f4b95a9f6db7c0e79143c81f` | `45,964,200` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 42 | `2026-11-26` | `binance_futures` | `SUI` | `52acc055955b9cfaa8791f6c` | `converted_hbt/binance_futures/SUI/2026-11-26/52acc055955b9cfaa8791f6c` | `37,934,649` | `complete` (`formal`) | `ok_with_known_gaps` | `True` |
| 43 | `2026-11-26` | `bybit_linear` | `BTC` | `b2df2f326dc57886616b098a` | `converted_hbt/bybit_linear/BTC/2026-11-26/b2df2f326dc57886616b098a` | `248,196,799` | `complete` (`formal`) | `ok` | `True` |
| 44 | `2026-11-26` | `bybit_linear` | `ETH` | `09bbad1adfad87f3c3f86de7` | `converted_hbt/bybit_linear/ETH/2026-11-26/09bbad1adfad87f3c3f86de7` | `286,633,777` | `complete` (`formal`) | `ok` | `True` |
| 45 | `2026-11-26` | `bybit_linear` | `SOL` | `011aaa04d1c1793d9e16dd44` | `converted_hbt/bybit_linear/SOL/2026-11-26/011aaa04d1c1793d9e16dd44` | `119,231,004` | `complete` (`formal`) | `ok` | `True` |
| 46 | `2026-11-26` | `bybit_linear` | `XRP` | `7ce78a25526c4eddcf515aef` | `converted_hbt/bybit_linear/XRP/2026-11-26/7ce78a25526c4eddcf515aef` | `201,461,214` | `complete` (`formal`) | `ok` | `True` |
| 47 | `2026-11-26` | `bybit_linear` | `DOGE` | `26ee848ff42fdb33a935b707` | `converted_hbt/bybit_linear/DOGE/2026-11-26/26ee848ff42fdb33a935b707` | `90,328,903` | `complete` (`formal`) | `ok` | `True` |
| 48 | `2026-11-26` | `bybit_linear` | `SUI` | `39351d1f9b9f237c03b80a8e` | `converted_hbt/bybit_linear/SUI/2026-11-26/39351d1f9b9f237c03b80a8e` | `73,550,239` | `complete` (`formal`) | `ok` | `True` |
| 49 | `2026-11-27` | `binance_futures` | `BTC` | `edc37e511164434547dbd6b0` | `converted_hbt/binance_futures/BTC/2026-11-27/edc37e511164434547dbd6b0` | `405,726,911` | `complete` (`formal`) | `ok` | `True` |
| 50 | `2026-11-27` | `binance_futures` | `ETH` | `6d6265a42d92f51b88a88914` | `converted_hbt/binance_futures/ETH/2026-11-27/6d6265a42d92f51b88a88914` | `435,409,165` | `complete` (`formal`) | `ok` | `True` |
| 51 | `2026-11-27` | `binance_futures` | `SOL` | `1bf7ef606ce56e2bde14e444` | `converted_hbt/binance_futures/SOL/2026-11-27/1bf7ef606ce56e2bde14e444` | `105,373,057` | `complete` (`formal`) | `ok` | `True` |
| 52 | `2026-11-27` | `binance_futures` | `XRP` | `bb48641f34c400ad0fcd813a` | `converted_hbt/binance_futures/XRP/2026-11-27/bb48641f34c400ad0fcd813a` | `113,425,250` | `complete` (`formal`) | `ok` | `True` |
| 53 | `2026-11-27` | `binance_futures` | `DOGE` | `02cb34086006287a4f579083` | `converted_hbt/binance_futures/DOGE/2026-11-27/02cb34086006287a4f579083` | `55,423,398` | `complete` (`formal`) | `ok` | `True` |
| 54 | `2026-11-27` | `binance_futures` | `SUI` | `b632ae5de65fa2b3f316d50c` | `converted_hbt/binance_futures/SUI/2026-11-27/b632ae5de65fa2b3f316d50c` | `41,482,779` | `complete` (`formal`) | `ok` | `True` |
| 55 | `2026-11-27` | `bybit_linear` | `BTC` | `85c9da98a14abaadad2dc4e7` | `converted_hbt/bybit_linear/BTC/2026-11-27/85c9da98a14abaadad2dc4e7` | `312,918,363` | `complete` (`formal`) | `ok` | `True` |
| 56 | `2026-11-27` | `bybit_linear` | `ETH` | `c5f197da1ae33fc84534d742` | `converted_hbt/bybit_linear/ETH/2026-11-27/c5f197da1ae33fc84534d742` | `352,776,191` | `complete` (`formal`) | `ok` | `True` |
| 57 | `2026-11-27` | `bybit_linear` | `SOL` | `6aa2aef90a9062edd4f2d0b5` | `converted_hbt/bybit_linear/SOL/2026-11-27/6aa2aef90a9062edd4f2d0b5` | `164,683,167` | `complete` (`formal`) | `ok` | `True` |
| 58 | `2026-11-27` | `bybit_linear` | `XRP` | `06585210ada993b5f29fd43d` | `converted_hbt/bybit_linear/XRP/2026-11-27/06585210ada993b5f29fd43d` | `239,725,587` | `complete` (`formal`) | `ok` | `True` |
| 59 | `2026-11-27` | `bybit_linear` | `DOGE` | `73ee8799c6b4bb9a10c76624` | `converted_hbt/bybit_linear/DOGE/2026-11-27/73ee8799c6b4bb9a10c76624` | `135,517,638` | `complete` (`formal`) | `ok` | `True` |
| 60 | `2026-11-27` | `bybit_linear` | `SUI` | `795690c391ea6033758bf594` | `converted_hbt/bybit_linear/SUI/2026-11-27/795690c391ea6033758bf594` | `112,147,188` | `complete` (`formal`) | `ok` | `True` |
| 61 | `2026-11-28` | `binance_futures` | `BTC` | `9385cde058cb60515f2e4a7f` | `converted_hbt/binance_futures/BTC/2026-11-28/9385cde058cb60515f2e4a7f` | `207,510,986` | `complete` (`formal`) | `ok` | `True` |
| 62 | `2026-11-28` | `binance_futures` | `ETH` | `db1fdbe19492565d1b6421c6` | `converted_hbt/binance_futures/ETH/2026-11-28/db1fdbe19492565d1b6421c6` | `192,975,243` | `complete` (`formal`) | `ok` | `True` |
| 63 | `2026-11-28` | `binance_futures` | `SOL` | `892b41147e695a646c02dc71` | `converted_hbt/binance_futures/SOL/2026-11-28/892b41147e695a646c02dc71` | `57,078,775` | `complete` (`formal`) | `ok` | `True` |
| 64 | `2026-11-28` | `binance_futures` | `XRP` | `b2ae51826b94cfa9482777f1` | `converted_hbt/binance_futures/XRP/2026-11-28/b2ae51826b94cfa9482777f1` | `60,367,055` | `complete` (`formal`) | `ok` | `True` |
| 65 | `2026-11-28` | `binance_futures` | `DOGE` | `b2f47b26034d116a6fb4c4b5` | `converted_hbt/binance_futures/DOGE/2026-11-28/b2f47b26034d116a6fb4c4b5` | `31,398,405` | `complete` (`formal`) | `ok` | `True` |
| 66 | `2026-11-28` | `binance_futures` | `SUI` | `498b71f771530c3fe192a89a` | `converted_hbt/binance_futures/SUI/2026-11-28/498b71f771530c3fe192a89a` | `24,480,795` | `complete` (`formal`) | `ok` | `True` |
| 67 | `2026-11-28` | `bybit_linear` | `BTC` | `4179794ca541e20b009cb5ad` | `converted_hbt/bybit_linear/BTC/2026-11-28/4179794ca541e20b009cb5ad` | `173,644,221` | `complete` (`formal`) | `ok` | `True` |
| 68 | `2026-11-28` | `bybit_linear` | `ETH` | `f88953104bb877c86a07fc06` | `converted_hbt/bybit_linear/ETH/2026-11-28/f88953104bb877c86a07fc06` | `215,904,693` | `complete` (`formal`) | `ok` | `True` |
| 69 | `2026-11-28` | `bybit_linear` | `SOL` | `afddb13451ec4cc41f25673b` | `converted_hbt/bybit_linear/SOL/2026-11-28/afddb13451ec4cc41f25673b` | `103,919,535` | `complete` (`formal`) | `ok` | `True` |
| 70 | `2026-11-28` | `bybit_linear` | `XRP` | `f3cc19617b42db970fa01869` | `converted_hbt/bybit_linear/XRP/2026-11-28/f3cc19617b42db970fa01869` | `156,172,081` | `complete` (`formal`) | `ok` | `True` |
| 71 | `2026-11-28` | `bybit_linear` | `DOGE` | `b9cd960047f543f6b0998d30` | `converted_hbt/bybit_linear/DOGE/2026-11-28/b9cd960047f543f6b0998d30` | `98,380,580` | `complete` (`formal`) | `ok` | `True` |
| 72 | `2026-11-28` | `bybit_linear` | `SUI` | `8ce570b0773094a1f085f273` | `converted_hbt/bybit_linear/SUI/2026-11-28/8ce570b0773094a1f085f273` | `85,836,895` | `complete` (`formal`) | `ok` | `True` |
| 73 | `2026-11-29` | `binance_futures` | `BTC` | `60e7719e882a7a4ebb420a67` | `converted_hbt/binance_futures/BTC/2026-11-29/60e7719e882a7a4ebb420a67` | `322,331,555` | `complete` (`formal`) | `ok` | `True` |
| 74 | `2026-11-29` | `binance_futures` | `ETH` | `d2b0bf54e0bd15a58012b473` | `converted_hbt/binance_futures/ETH/2026-11-29/d2b0bf54e0bd15a58012b473` | `283,538,353` | `complete` (`formal`) | `ok` | `True` |
| 75 | `2026-11-29` | `binance_futures` | `SOL` | `06940a9838f550e4d4a50571` | `converted_hbt/binance_futures/SOL/2026-11-29/06940a9838f550e4d4a50571` | `81,737,507` | `complete` (`formal`) | `ok` | `True` |
| 76 | `2026-11-29` | `binance_futures` | `XRP` | `188b39db4a67e279f4e9d02b` | `converted_hbt/binance_futures/XRP/2026-11-29/188b39db4a67e279f4e9d02b` | `83,627,355` | `complete` (`formal`) | `ok` | `True` |
| 77 | `2026-11-29` | `binance_futures` | `DOGE` | `72b6f31f3851ef695c4a2b98` | `converted_hbt/binance_futures/DOGE/2026-11-29/72b6f31f3851ef695c4a2b98` | `43,834,769` | `complete` (`formal`) | `ok` | `True` |
| 78 | `2026-11-29` | `binance_futures` | `SUI` | `fe36288e547814389888b5fd` | `converted_hbt/binance_futures/SUI/2026-11-29/fe36288e547814389888b5fd` | `32,347,931` | `complete` (`formal`) | `ok` | `True` |
| 79 | `2026-11-29` | `bybit_linear` | `BTC` | `49b6a6e0614a0293adf8eb2d` | `converted_hbt/bybit_linear/BTC/2026-11-29/49b6a6e0614a0293adf8eb2d` | `239,489,790` | `complete` (`formal`) | `ok` | `True` |
| 80 | `2026-11-29` | `bybit_linear` | `ETH` | `3404e4f86f5f61e57c1aa8c0` | `converted_hbt/bybit_linear/ETH/2026-11-29/3404e4f86f5f61e57c1aa8c0` | `284,532,154` | `complete` (`formal`) | `ok` | `True` |
| 81 | `2026-11-29` | `bybit_linear` | `SOL` | `9013ab2e6fcfe604aac79626` | `converted_hbt/bybit_linear/SOL/2026-11-29/9013ab2e6fcfe604aac79626` | `138,657,158` | `complete` (`formal`) | `ok` | `True` |
| 82 | `2026-11-29` | `bybit_linear` | `XRP` | `d8cae2d92162b08f93bf3a8b` | `converted_hbt/bybit_linear/XRP/2026-11-29/d8cae2d92162b08f93bf3a8b` | `182,013,622` | `complete` (`formal`) | `ok` | `True` |
| 83 | `2026-11-29` | `bybit_linear` | `DOGE` | `c3dbf77728a6bcfe39787793` | `converted_hbt/bybit_linear/DOGE/2026-11-29/c3dbf77728a6bcfe39787793` | `115,266,468` | `complete` (`formal`) | `ok` | `True` |
| 84 | `2026-11-29` | `bybit_linear` | `SUI` | `83d573e5d81e2ffc5f8b0523` | `converted_hbt/bybit_linear/SUI/2026-11-29/83d573e5d81e2ffc5f8b0523` | `102,489,303` | `complete` (`formal`) | `ok` | `True` |
