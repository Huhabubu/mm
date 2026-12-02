# Unified Backtest & Five-Stage Research Report: `tokyo_l2_20261128_binance_bybit_btc_day1_acceptance`

## 1. Experiment Configuration & Provenance

- **Data Source**: `google_drive_tokyo_l2`
- **Exchange Pair**: `binance_futures` (`BTCUSDT`) -> `bybit_linear` (`BTCUSDT`)
- **Base Symbol**: `BTC`
- **Eval Dates**: `['2026-11-28']` | **Train Dates**: `[]` | **Holdout Dates**: `[]`
- **Latency & Order Controls**: signal extra delay `0.000 ms`, order entry `1.000 ms`, order response `1.000 ms` (Uniform 1ms one-way simulated assumption; not measured live exchange order latency), min requote cooldown `0.000 ms`, native modify `0`
- **Config SHA-256**: `bd570f7de9aeea4f8bdda4e104652c01326a86b12a0c2c40a0107ae493b07dd7`
- **Status**: `complete` | **Started UTC**: `2026-12-02T10:02:43Z` | **Finished UTC**: `2026-12-02T10:10:52Z`

---
## 2. Trading Day: `2026-11-28`

- **Conversion Cache**: `hit=True` (`v2_decoupled_hit(signal=remote_cache_v2_hit_verified,maker=remote_cache_v2_hit_verified)`), key=`sig:11e7a7d968772d6a1decf3f5|mak:d333f404f4eee77cecd4d81a`
- **Archive & QA**: status=`ok`, failed_items=`[]`, partitions=`192`
- **Interruptions / Anomalies**: `2` episodes (diagnostic only; official HBT fills preserved)

- **Contract & Sizing**: tick=`0.1` (legal=`0.1`, mult=`1`), lot=`0.001`, ctval=`1.0`, qty=`0.001`, cap=`0.02`, gamma_code=`5.0`, shared_start_ns=`1795824600041000000`

### Stage 5A: Model Comparison (Zero-Fee Gross Primary + Fee Sensitivity)

| Model | Fills | Turnover (USDT) | Gross PnL (USDT) | Gross (bps) | Net +2bps (USDT) | TM 100ms | TM 500ms | TM 1000ms | Pos Std | Max Abs | Submits | Cancels | Max Ops/s |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `glft` | 9,681 | 575941.06 | -48.1195 | -0.8355 | -163.3077 | -0.6043 | -0.7273 | -0.7583 | 0.0009 | 0.0 | 122,563 | 105,860 | 299 |
| `both_1p0` | 8,313 | 494540.03 | -40.9006 | -0.8270 | -139.8087 | -0.5896 | -0.7149 | -0.7466 | 0.0008 | 0.0 | 133,568 | 122,302 | 265 |
| `defensive_1p0` | 8,213 | 488593.94 | -40.2162 | -0.8231 | -137.9349 | -0.5889 | -0.7142 | -0.7430 | 0.0008 | 0.0 | 128,080 | 116,961 | 254 |
| `risk_side_pause` | 8,059 | 479439.60 | -39.5201 | -0.8243 | -135.4080 | -0.5934 | -0.7151 | -0.7419 | 0.0008 | 0.0 | 114,985 | 105,110 | 162 |

### Stage 1: PnL Attribution & Accounting Closure (Conventions A & B)

| Model | Zero-Fee PnL | Spread Capture (A) | Inventory PnL (A) | Residual A | Spread Capture (B) | Inventory PnL (B) | Residual B | RMS Pos |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `glft` | -48.1195 | 27.1898 | -75.3092 | 0.000000 | -22.9042 | -25.2152 | 0.000000 | 0.0009 |
| `both_1p0` | -40.9006 | 23.7095 | -64.6102 | 0.000000 | -18.9563 | -21.9443 | -0.000000 | 0.0008 |
| `defensive_1p0` | -40.2162 | 23.9526 | -64.1688 | 0.000000 | -18.6513 | -21.5648 | 0.000000 | 0.0008 |
| `risk_side_pause` | -39.5201 | 22.5389 | -62.0590 | 0.000000 | -18.7752 | -20.7448 | 0.000000 | 0.0008 |

### Stage 2: Execution-Price Total Markout & Fill Quality (All / Buy / Sell / Tails)

| Model | Horizon | Fresh N | Mean (bps) | Notional-Wtd | Buy (bps) | Sell (bps) | Neg Frac | P10 (bps) | Worst10 (bps) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `glft` | 100ms | 9,680 | -0.6043 | -0.6043 | -0.6005 | -0.6081 | 0.9118 | -1.4074 | -2.1923 |
| `glft` | 500ms | 9,681 | -0.7273 | -0.7273 | -0.7339 | -0.7207 | 0.8862 | -1.7871 | -3.1211 |
| `glft` | 1000ms | 9,614 | -0.7583 | -0.7583 | -0.7675 | -0.7491 | 0.8596 | -2.0191 | -3.5917 |
| `both_1p0` | 100ms | 8,312 | -0.5896 | -0.5896 | -0.5904 | -0.5888 | 0.9021 | -1.3942 | -2.2184 |
| `both_1p0` | 500ms | 8,313 | -0.7149 | -0.7149 | -0.7189 | -0.7110 | 0.8756 | -1.7983 | -3.2136 |
| `both_1p0` | 1000ms | 8,264 | -0.7466 | -0.7466 | -0.7608 | -0.7325 | 0.8503 | -2.0400 | -3.6834 |
| `defensive_1p0` | 100ms | 8,212 | -0.5889 | -0.5889 | -0.5886 | -0.5892 | 0.9040 | -1.3942 | -2.2152 |
| `defensive_1p0` | 500ms | 8,213 | -0.7142 | -0.7141 | -0.7207 | -0.7077 | 0.8771 | -1.7966 | -3.2114 |
| `defensive_1p0` | 1000ms | 8,164 | -0.7430 | -0.7430 | -0.7604 | -0.7256 | 0.8515 | -2.0314 | -3.6541 |
| `risk_side_pause` | 100ms | 8,059 | -0.5934 | -0.5934 | -0.5918 | -0.5950 | 0.9057 | -1.4023 | -2.2283 |
| `risk_side_pause` | 500ms | 8,059 | -0.7151 | -0.7150 | -0.7234 | -0.7068 | 0.8789 | -1.7906 | -3.2005 |
| `risk_side_pause` | 1000ms | 8,010 | -0.7419 | -0.7419 | -0.7662 | -0.7176 | 0.8524 | -2.0189 | -3.6426 |

### Stage 3: Baseline GLFT Read-Only Shadow Signal Audit

- **Parity Verified**: `True` | **Total GLFT Fills**: `9681` | **Categories**: `{'inactive_or_no_effect': 8160, 'threatened': 1451, 'opposite': 70}`
- **Order Lifecycle & Price Consistency**: open_at_deadline=`0.9258`, cancellable=`0.9258`, price_exact_match_among_open=`1.0000`, threatened_theoretical_cancellable=`1254/1451` (`0.8642`)

| Category | Fills | Fraction | 100ms TM (bps) | 500ms TM (bps) | 1000ms TM (bps) | 500ms Neg Frac | 500ms Worst10 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `threatened` | 1,451 | 0.1499 | -0.6603 | -0.7695 | -0.7981 | 0.9290 | -2.8578 |
| `inactive_or_no_effect` | 8,160 | 0.8429 | -0.5913 | -0.7158 | -0.7445 | 0.8792 | -3.1213 |
| `opposite` | 70 | 0.0072 | -0.9640 | -1.1939 | -1.5380 | 0.8143 | -6.6849 |

### Stage 5B: Same-Fill Execution Economics Decomposition (500ms Horizon)

| Slice | Fills | Total Markout (bps) | TM - 2bps | TM + 0.5bps | Capture (bps) | Drift (bps) | Updated-Quote TM |
|---|---:|---:|---:|---:|---:|---:|---:|
| `all_fills` | 9,681 | -0.7273 | -2.7273 | -0.2273 | 0.3299 | -1.0574 | -0.7273 |
| `threatened` | 1,451 | -0.7695 | -2.7695 | -0.2695 | 0.3991 | -1.1688 | -0.7695 |
| `inactive_or_no_effect` | 8,160 | -0.7158 | -2.7158 | -0.2158 | 0.3182 | -1.0340 | -0.7158 |
| `opposite` | 70 | -1.1939 | -3.1939 | -0.6939 | 0.2495 | -1.4434 | -1.1939 |
| `threatened_cancellable` | 1,254 | -0.7770 | -2.7770 | -0.2770 | 0.4462 | -1.2236 | -0.7770 |
| `threatened_baseline_only_vs_both_1p0` | 1,390 | -0.7520 | -2.7520 | -0.2520 | 0.4030 | -1.1548 | -0.7520 |
| `threatened_baseline_only_vs_defensive_1p0` | 1,395 | -0.7549 | -2.7549 | -0.2549 | 0.4054 | -1.1601 | -0.7549 |
| `threatened_baseline_only_vs_risk_side_pause` | 1,439 | -0.7681 | -2.7681 | -0.2681 | 0.4033 | -1.1716 | -0.7681 |

### Stage 4 & Stage 5C Governance Status

- **Stage 4 (Non-Binance Controls)**: `status=pending_independent_training_date`, `executed=False` — No independent non-overlapping training date lock provided; refusing to train Stage 4 controls on evaluation date or reuse historical Tardis-trained parameters.
- **Stage 5C (Holdout Validation)**: `status=pending_authorized_holdout_date`, `executed=False` — No authorized untouched holdout date & pre-registered mode lock provided; refusing to run Stage 5C on explored evaluation date.

