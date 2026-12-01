# Independent Unified Incremental Data Audit (`audit/`)

Read-only incremental audit architecture for the 7-day Tokyo L2 archive (`2026-11-23` to `2026-11-29` UTC).
Does **not** perform NPZ conversion, strategy backtesting, production collector modifications, or formal eligibility gate changes. Strictly blocks `2026-11-30` (independent holdout) and later dates.

## Architecture & Module Map

- [`reuse_matrix.py`](reuse_matrix.py): Phase 1 zero-download evidence extractor & D01–D08 reuse matrix generator over the 28 authoritative raw audit JSONs, CSVs, and existing Gate diagnostics.
- [`prefetch.py`](prefetch.py): `PartitionSource` (`LocalPartitionSource` / `RemoteRcloneArchiveSource`) + `OrderedBoundedPrefetcher` overlapping download/staging threads with strict chronological single-consumer scanning and bounded disk footprint.
- [`stream_reader.py`](stream_reader.py): Single-pass `.tsv.zst` reader performing one streaming SHA-256 hash, one zstd decompression, one `orjson` parse per line, updating shared state once and invoking only subscribed check hooks.
- [`shared_state.py`](shared_state.py): Shared per-exchange, per-symbol orderbook (`FastDepthBook` reused verbatim from `scripts/tokyo_l2_raw_audit.py`), BBO, rolling historical BBO ring buffer, connection/gap state, and deterministic cross-process trade deduplication.
- [`checkpoint.py`](checkpoint.py): Atomic gzip-JSON state checkpointing & lossless `--resume` recovery, plus end-of-day book/sequence stitch checkpoints for cross-day stitching (`11-23 -> 11-24` Binance, `11-24 -> 11-25` Bybit).
- [`anomaly_index.py`](anomaly_index.py): Unified `AnomalyRecord` / `AnomalyIndex` (`.jsonl`) and `TradeGapRecord` index for Phase 4 targeted official REST crosschecks.
- [`checks/`](checks/): Independently toggleable check modules:
  - `base_parity`: 100% numeric parity with `scripts/tokyo_l2_raw_audit.py` (enabled in Phase 2; toggleable off in Phase 3 when reusing the 28 existing JSONs).
  - `cross_channel`: BBO vs reconstructed L2 top-of-book divergence & ghost-level cross detector (catches Bybit silent dropped frames) + Trade vs BBO/L2 & historical BBO alignment.
  - `trade_integrity`: Exchange-aware trade ID monotonicity & gap index + Bitget `isRPI` / Bybit `RPI`/`BT` / Gate `is_internal` notional and BBO price-position profiling.
  - `timestamp_decomp`: `inner` vs `outer` vs `recv_wall` latency decomposition + `>=1s` spike episode localization & META correlation.
  - `switch_boundary`: Cross-day stitching verification (`exact_top1/5/10_match` against first day-D+1 snapshot), planned/unplanned switch ms-window price/trade-gap profiling, and `>=5s` missing-anchor META timeline capture.
  - `price_grid`: Compact 1-second UTC integer-grid mid-price exporter (`mid_grid_<exchange>_<date>.json.gz`).
- [`cross_exchange_align.py`](cross_exchange_align.py): Zero-rescan simultaneous 1-second cross-exchange basis, price-ratio sanity, and log-return correlation verifier.
- [`runner.py`](runner.py) / [`cli.py`](cli.py): Orchestrator and CLI entrypoint.
- [`benchmark_phase2.py`](benchmark_phase2.py): Phase 2 small-scale old-vs-new parity, crash/resume, prefetch overlap, and isolated-subprocess throughput/RSS benchmark harness.

## Quick Local Verification

```bash
# Unit & integration tests (new unified + existing raw audit tests)
python3 -m unittest -v audit/tests/test_unified_audit.py scripts/test_tokyo_l2_raw_audit.py

# Phase 1 zero-download reuse matrix
python3 -m audit.reuse_matrix --out-json audit/reports/phase1_reuse_matrix.json

# Phase 2 local synthetic small-scale parity & performance benchmark
python3 -m audit.benchmark_phase2 --n-partitions 4 --events-per-partition 25000 \
  --out-json audit/reports/phase2_local_benchmark.json
```
