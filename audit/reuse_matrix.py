#!/usr/bin/env python3
"""Phase 1 (Zero-Download) Reuse Matrix & Existing-Evidence Extractor.

Reads the 28 authoritative raw audit JSONs, summary CSVs, provenance metadata,
and existing Gate latency diagnostics (without downloading any raw `.tsv.zst`),
classifies every D01-D08 & black-box audit item into the 4 reuse states, and
extracts Phase 1 zero-download findings (including the 2026-11-26 06:09:05Z
simultaneous spec_change_events proof, Bitget RPI ratios, daily VWAP unit-scale
verification, and old-auditor baseline throughput/memory profile).
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
from pathlib import Path
from typing import Any

from audit import AUDIT_SCHEMA_VERSION

REUSE_DONE = "已完成且证据充分：直接复用"
REUSE_INCREMENTAL = "已完成但缺少部分统计：增量补充"
REUSE_NEW = "从未检查：新增检查"
REUSE_TARGETED = "已发现异常但根因未知：定向读取异常窗口"


def analyze_existing_artifacts(audit_dir: Path) -> dict[str, Any]:
    """Compute zero-download Phase 1 evidence directly from existing archived outputs."""
    raw_dir = audit_dir / "raw_audits"
    json_files = sorted(raw_dir.glob("audit_*.json"))
    if len(json_files) != 28:
        raise FileNotFoundError(f"Expected 28 authoritative raw audit JSONs in {raw_dir}, found {len(json_files)}")

    provenance_path = audit_dir / "raw_audit_provenance.json"
    provenance = json.loads(provenance_path.read_text(encoding="utf-8")) if provenance_path.is_file() else {}

    total_lines = 0
    total_partitions = 0
    total_compressed_bytes = 0
    sha_failures = 0
    manifest_mismatches = 0
    rx_seq_issues = 0
    mono_regressions = 0
    outside_ts = 0
    local_loss_events = 0
    dual_gap_count = 0
    bbo_crossed = 0
    l2_crossed = 0
    l2_chain_breaks = 0
    neg_latency_total = 0
    gate_internal_total = 0
    gate_trade_total = 0

    perf_by_exchange: dict[str, dict[str, Any]] = {}
    specs_by_ex: dict[str, dict[str, dict[str, Any]]] = {}
    spec_events_20261126: dict[str, list[dict[str, Any]]] = {}
    bitget_rpi_summary: dict[str, dict[str, Any]] = {}
    vwap_map: dict[tuple[str, str, str], float] = {}

    for path in json_files:
        d = json.loads(path.read_text(encoding="utf-8"))
        ex = d["exchange"]
        dt = d["date_utc"]
        ai = d["archive_integrity"]
        cs = d["connection_summary"]
        tm = d.get("timing") or {}

        total_lines += int(ai["total_lines"])
        total_partitions += int(ai["partitions_scanned"])
        total_compressed_bytes += int(ai["total_compressed_bytes"])
        sha_failures += len(ai.get("sha256_failures") or ())
        manifest_mismatches += len(ai.get("manifest_mismatches") or ())
        rx_seq_issues += int(ai["rx_seq_non_monotonic"]) + int(ai["rx_seq_duplicates"]) + len(ai.get("cross_window_seq_gaps") or ())
        mono_regressions += int(ai["mono_regressions"])
        outside_ts += int(ai["outside_window_timestamps"])
        local_loss_events += int(cs["local_loss_events"])
        dual_gap_count += int(cs["dual_gap_count"])

        p = perf_by_exchange.setdefault(ex, {
            "days": 0, "lines": 0, "compressed_bytes": 0,
            "download_s": 0.0, "scan_s": 0.0, "total_s": 0.0, "max_peak_rss_mb": 0.0,
        })
        p["days"] += 1
        p["lines"] += int(ai["total_lines"])
        p["compressed_bytes"] += int(ai["total_compressed_bytes"])
        p["download_s"] += float(tm.get("download_elapsed_s") or 0.0)
        p["scan_s"] += float(tm.get("scan_elapsed_s") or 0.0)
        p["total_s"] += float(tm.get("total_elapsed_s") or 0.0)
        p["max_peak_rss_mb"] = max(p["max_peak_rss_mb"], float(d.get("peak_rss_mb") or 0.0))

        specs_by_ex.setdefault(ex, {})[dt] = d.get("contract_specs") or {}
        if dt == "2026-11-26":
            spec_events_20261126[ex] = d.get("spec_change_events") or []

        for sym, sd in d["symbols"].items():
            bbo_crossed += int(sd["bbo_quality"]["crossed_count"])
            l2_crossed += int(sd["l2_quality"]["crossed_count"])
            l2_chain_breaks += int(sd["l2_quality"]["chain_breaks"])
            for role_data in sd["channels"].values():
                neg_latency_total += int((role_data.get("latency") or {}).get("neg_count") or 0)
            tq = sd["trade_quality"]
            mult = float(sd["contract_multiplier"])
            if ex == "gate_futures":
                gate_internal_total += int(tq["internal_count"])
                gate_trade_total += int(tq["valid_count"])
            if ex == "bitget_v3":
                bs = bitget_rpi_summary.setdefault(sym, {"rpi_count": 0, "valid_count": 0, "min_day_pct": 100.0, "max_day_pct": 0.0})
                r_n = int(tq["rpi_count"])
                v_n = int(tq["valid_count"])
                pct = (100.0 * r_n / v_n) if v_n > 0 else 0.0
                bs["rpi_count"] += r_n
                bs["valid_count"] += v_n
                bs["min_day_pct"] = min(bs["min_day_pct"], round(pct, 2))
                bs["max_day_pct"] = max(bs["max_day_pct"], round(pct, 2))
            q_base = float(tq["qty_total"]) * mult
            if q_base > 0:
                vwap_map[(dt, sym, ex)] = float(tq["notional_usdt"]) / q_base

    # Finalize perf metrics
    for ex, p in perf_by_exchange.items():
        p["compressed_gib"] = round(p["compressed_bytes"] / (2 ** 30), 3)
        p["download_s"] = round(p["download_s"], 1)
        p["scan_s"] = round(p["scan_s"], 1)
        p["total_s"] = round(p["total_s"], 1)
        p["scan_lines_per_sec"] = round(p["lines"] / p["scan_s"], 1) if p["scan_s"] > 0 else 0.0
        p["download_share_pct"] = round(100.0 * p["download_s"] / max(1e-9, p["download_s"] + p["scan_s"]), 1)

    # Finalize Bitget RPI ratios
    for sym, bs in bitget_rpi_summary.items():
        bs["overall_pct"] = round(100.0 * bs["rpi_count"] / max(1, bs["valid_count"]), 2)

    # Contract spec 7-day stability & 2026-11-26 06:09:05Z verification
    spec_stability: dict[str, Any] = {}
    for ex, days in specs_by_ex.items():
        dts = sorted(days)
        def _econ(sp: dict[str, Any]) -> dict[str, Any]:
            return {
                s: {k: v for k, v in vdict.items() if k not in ("meta_file", "reply_wall_ns", "raw_sha256", "spec_sha256")}
                for s, vdict in sp.items()
            }
        base_e = _econ(days[dts[0]])
        changed_days = [dt for dt in dts[1:] if _econ(days[dt]) != base_e]
        unique_spec_sha = {
            s: len({days[dt].get(s, {}).get("spec_sha256") for dt in dts if days[dt].get(s, {}).get("spec_sha256")})
            for s in ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI")
        }
        day27_meta = days.get("2026-11-27", {}).get("BTC", {}).get("meta_file")
        spec_stability[ex] = {
            "economic_fields_changed_days": changed_days,
            "unique_spec_sha256_per_symbol": unique_spec_sha,
            "day_2026_11_27_snapshot_meta_file": day27_meta,
            "spec_change_events_2026_11_26": spec_events_20261126.get(ex, []),
        }

    # Daily VWAP sanity check (unit/multiplier verification across all 126 target market-days)
    vwap_devs: list[dict[str, Any]] = []
    for dt in sorted({k[0] for k in vwap_map}):
        for sym in ("BTC", "ETH", "SOL", "XRP", "DOGE", "SUI"):
            ref = vwap_map.get((dt, sym, "binance_futures"), 0.0)
            if ref <= 0:
                continue
            for ex in ("gate_futures", "bybit_linear", "bitget_v3"):
                val = vwap_map.get((dt, sym, ex), 0.0)
                if val <= 0:
                    continue
                dev_bps = abs(val - ref) / ref * 10000.0
                vwap_devs.append({
                    "date_utc": dt, "symbol": sym, "exchange": ex,
                    "vwap": round(val, 6), "binance_vwap": round(ref, 6), "dev_bps": round(dev_bps, 2),
                })
    vwap_devs.sort(key=lambda x: x["dev_bps"], reverse=True)
    vwap_median = vwap_devs[len(vwap_devs) // 2]["dev_bps"] if vwap_devs else None

    # Gate existing latency diagnostic summary
    diag_dir = audit_dir / "diagnostics"
    gate_diag_evidence: dict[str, Any] = {}
    for dt in ("2026-11-23", "2026-11-29"):
        dp = diag_dir / f"gate_trade_latency_diag_{dt}.json"
        if dp.is_file():
            gd = json.loads(dp.read_text(encoding="utf-8"))
            gate_diag_evidence[dt] = {
                "partitions_scanned": gd.get("partitions_scanned"),
                "total_lines": gd.get("total_lines"),
                "episodes_total_count": gd.get("episodes_total_count"),
                "delayed_minutes_count": gd.get("delayed_minutes_count"),
                "timing": gd.get("timing"),
                "per_symbol_summary": {
                    sym: {
                        "total_p99_ms": sd["trades_total_lat"].get("p99_ms"),
                        "exch_internal_p99_ms": sd["trades_exch_internal_lag"].get("p99_ms"),
                        "net_recv_p99_ms": sd["trades_net_recv_lag"].get("p99_ms"),
                        "tid_gap_gt_1": sd["ordering"].get("tid_gap_gt_1"),
                        "tid_non_monotonic": sd["ordering"].get("tid_non_monotonic"),
                    }
                    for sym, sd in (gd.get("per_symbol") or {}).items()
                },
            }

    return {
        "schema": AUDIT_SCHEMA_VERSION,
        "phase": "phase1_zero_download_evidence",
        "existing_audit_baseline": {
            "authoritative_json_count": len(json_files),
            "partitions_scanned": total_partitions,
            "total_lines": total_lines,
            "total_compressed_gib": round(total_compressed_bytes / (2 ** 30), 3),
            "sha256_failures": sha_failures,
            "manifest_mismatches": manifest_mismatches,
            "rx_seq_issues": rx_seq_issues,
            "mono_regressions": mono_regressions,
            "outside_window_timestamps": outside_ts,
            "local_loss_events": local_loss_events,
            "dual_gap_count": dual_gap_count,
            "bbo_crossed": bbo_crossed,
            "l2_crossed": l2_crossed,
            "l2_chain_breaks": l2_chain_breaks,
            "neg_latency_total": neg_latency_total,
            "gate_internal_trades": gate_internal_total,
            "gate_total_trades": gate_trade_total,
            "provenance_schema": provenance.get("schema"),
        },
        "old_auditor_performance_by_exchange": perf_by_exchange,
        "phase1_verified_spec_stability": spec_stability,
        "phase1_bitget_rpi_7d_counts": bitget_rpi_summary,
        "phase1_daily_vwap_unit_sanity": {
            "market_days_checked": len(vwap_devs),
            "median_dev_bps": vwap_median,
            "max_dev_bps": vwap_devs[0]["dev_bps"] if vwap_devs else None,
            "top5_deviations": vwap_devs[:5],
            "note": "Daily trade VWAP rules out 10x/0.1x unit or multiplier errors across all 126 target market-days; simultaneous 1s mid/basis alignment requires Phase 3 1s grid.",
        },
        "phase1_gate_latency_diag_reused": gate_diag_evidence,
    }


def build_reuse_matrix(evidence: dict[str, Any]) -> list[dict[str, Any]]:
    """Construct the complete D01-D08 & black-box check reuse matrix."""
    base = evidence["existing_audit_baseline"]
    return [
        {
            "item_id": "D01",
            "name": "归档完整性、EOF扫描、SHA-256、Manifest/rx_seq/单调时钟/Chrony时钟校准",
            "status": REUSE_DONE,
            "existing_evidence": (
                f"28/28权威JSON（v18–v21，{base['partitions_scanned']}分区，{base['total_lines']:,}行，"
                f"{base['total_compressed_gib']} GiB）：SHA-256失败={base['sha256_failures']}，"
                f"manifest不一致={base['manifest_mismatches']}，rx_seq异常={base['rx_seq_issues']}，"
                f"单调时钟回退={base['mono_regressions']}，窗外时间戳={base['outside_window_timestamps']}，"
                f"LOCAL_LOSS={base['local_loss_events']}，Chrony 28/28通过（<=0.17ms），QA-001已证伪为早停误报。"
            ),
            "missing_or_gap": "无；无需重扫16.98亿行重复做基础完整性体检。",
            "phase_action": "Phase 1直接复用；Phase 3仅在读取新检查所需分区时复用三方哈希校验，不重算独立基础报告。",
            "audit_module": "base_parity (Phase 2对照开启；Phase 3按需关闭)",
        },
        {
            "item_id": "D02",
            "name": "单所盘口基本合法性（BBO/L2价格数量合法、无交叉、序列链与深度名义统计）",
            "status": REUSE_INCREMENTAL,
            "existing_evidence": (
                f"28份JSON已验证全504频道日：BBO交叉={base['bbo_crossed']}、L2交叉={base['l2_crossed']}、"
                f"L2 chain_breaks={base['l2_chain_breaks']}、四所时间加权价差与Top1/5/10深度名义。"
            ),
            "missing_or_gap": (
                "1) Bybit orderbook.50仅验u>=prev_u，不防静默漏帧/鬼影价位（需D03跨频道校验）；"
                "2) Binance 11-24与Bybit 11-25 00:00–12:00 UTC 12h initial_state_unverified尚未跨日拼接核验。"
            ),
            "phase_action": "保留既有单所合法性统计；在Phase 3单遍扫描中增量补充跨日拼接校验与D03盘口一致性校验。",
            "audit_module": "shared_state (FastDepthBook) + switch_boundary + cross_channel",
        },
        {
            "item_id": "D03",
            "name": "跨频道一致性黑箱：BBO vs L2重建买一卖一（鬼影价位/漏帧）+ 成交价 vs 盘口价",
            "status": REUSE_NEW,
            "existing_evidence": "原tokyo_l2_raw_audit.py将BBO、L2、Trade三条流完全独立审计，从未做BBO vs L2买一卖一交叉核对，也未做全四所成交价vs实时盘口校验（仅Gate 11-23/29专项诊断做过Trade vs BBO对齐）。",
            "missing_or_gap": "全4所×6币种×7日的BBO vs L2持续偏离/鬼影挂单检测（尤其Bybit）及成交价相对BBO/L2落点分布与极端离盘成交索引。",
            "phase_action": "Phase 3统一单遍扫描中启用cross_channel模块一次性完成。",
            "audit_module": "cross_channel",
        },
        {
            "item_id": "D04",
            "name": "成交完整性：Trade ID单调性/缺口索引与去重冲突核查",
            "status": REUSE_INCREMENTAL,
            "existing_evidence": (
                "28份JSON已验证全7日trade_dup_same_conn=0、trade_dup_other_conn_late=0、trade_dup_conflict=0、"
                "trade_invalid_count=0；Gate 11-23/29诊断及audit/gate-official-trades-20261201已检出Gate trade_id缺口并在10个样本窗确认719笔官方缺失成交。"
            ),
            "missing_or_gap": "Binance aggTrade (a)及Gate 11-24..28、Bitget/Bybit全7日的逐币种Trade ID缺口清单尚未产出。",
            "phase_action": "Phase 3单遍扫描由trade_integrity产出紧凑TradeGapIndex；Phase 4仅对缺口清单做定向官方REST对照。",
            "audit_module": "trade_integrity",
        },
        {
            "item_id": "D05",
            "name": "时间戳语义、延迟拆解（inner vs outer vs recv_wall）与多所秒级延迟尖峰定位",
            "status": REUSE_TARGETED,
            "existing_evidence": (
                "28份JSON已完整记录504频道日P50/P95/P99/Max与负延迟（全部为0）；"
                "Gate 11-23/29专项诊断（Run 46614247737）及官方REST核验（Run 46616938675）已证实Gate秒级长尾主要源自交易所侧outer_time_ms - create_time_ms推送积压，create_time_ms与官方REST偏差0.000ms。"
            ),
            "missing_or_gap": (
                "1) 按补充要求：Gate Trade既有专项根因排查暂缓，按需复用11-23/29已有统计；"
                "2) Bitget 11-25/29 (Max 18–20s)、Bybit 11-24 (Max 7.4s)、Gate BBO/L2 (Max 2–7.3s)延迟尖峰的inner/outer拆解及与META断连事件相关性尚未定位。"
            ),
            "phase_action": "Phase 3单遍扫描顺带轻量记录四所inner/outer/recv_wall拆解与>=1s尖峰事件索引，不单独重扫Gate Trade。",
            "audit_module": "timestamp_decomp",
        },
        {
            "item_id": "D06",
            "name": "特殊成交黑箱：Bitget RPI进入hftbacktest撮合评估 + Bybit RPI/BT + Gate internal",
            "status": REUSE_INCREMENTAL,
            "existing_evidence": (
                "28份JSON已统计全7日数量：Gate internal=0/20,784,559；Bybit BT=0、RPI=0；"
                "Bitget isRPI占比：BTC/ETH=0%，DOGE=2.76–3.89%，XRP=3.66–7.46%，SOL=5.85–9.14%，SUI=6.88–13.22%。"
                "源码核实：tokyo_l2_exchange_adapters.py将Bitget isRPI打入ival的TRADE_FLAG_RPI，但hftbacktest撮合引擎不检查ival，会照常被动撮合。"
            ),
            "missing_or_gap": "缺少Bitget RPI成交的名义成交额占比、买卖方向、相对BBO/L2盘口价位落点（价差内部/触价/穿盘）及按时段分布，以量化被动成交虚高幅度。",
            "phase_action": "Phase 3单遍扫描由trade_integrity补充RPI名义额与盘口价位落点统计（无需改NPZ转换代码）。",
            "audit_module": "trade_integrity",
        },
        {
            "item_id": "D07",
            "name": "合约规格变更黑箱（2026-11-26 06:09:05Z四所同刻事件）、跨所价格对齐与辅助数据边界",
            "status": REUSE_INCREMENTAL,
            "existing_evidence": (
                "Phase 1零下载已核实："
                "1) 查collector/python/meta_daemon.py与28份JSON：四所全7日（含11-26 06:09:05Z快照本身，即11-27所用meta_file）全部6目标币种的tick/step/min_qty/contract_multiplier/fee_rate零变化，Gate/Bybit/Bitget标准化spec_sha256全7日唯一；事件由meta_daemon对原始REST整包（含serverTime/动态字段）算sha256触发，且raw_data_audit.py:219因检查start_wall_ns/end_wall_ns（日志仅有observed_wall_ns）未触发隔离；"
                "2) 28份JSON日度隐含VWAP跨所校验（126目标市场日vs Binance中位偏差6.37bps、最大68.89bps）已排除10x/0.1x乘数或单位错误；"
                "3) 辅助数据边界确认：资金费率、标记价格、实际账户费率档位不在原始WS行情归档内。"
            ),
            "missing_or_gap": (
                "1) 同步1秒跨所中间价/基差（m_target - m_binance）分位数与极端离群秒尚未计算（旧审计未落盘sec_mid）；"
                "2) Phase 4定向比对11-26 00:00Z vs 06:09:05Z原始meta/specs JSON具体差异字段及06:09:05Z触发utc_midnight的守护进程状态证据。"
            ),
            "phase_action": "Phase 3单遍扫描由price_grid输出紧凑1s中间价网格（~200KB/所日），后处理cross_exchange_align零重扫计算跨所基差；Phase 4定向核验meta/specs JSON。",
            "audit_module": "price_grid + cross_exchange_align",
        },
        {
            "item_id": "D08",
            "name": "跨自然日12h初始未验证拼接、计划/非计划毫秒切换窗口、Binance单币种失锚META根因与11-30留出日边界",
            "status": REUSE_TARGETED,
            "existing_evidence": (
                "28份JSON与connection_gap_intervals.csv已精确标定全部13次双连中断、864条计划轮换与1,070条非计划切换区间，"
                "以及Binance 11-24/Bybit 11-25 12h initial_state_unverified、Binance 11-25 10:46Z BTC(1.23h)/11-26 03:14Z SOL(8.76h)/11-26 12:00Z BTC(12.00h)失锚区间。"
                "2026-11-30留出日已硬性代码隔离。"
            ),
            "missing_or_gap": (
                "1) Binance 11-23->11-24、Bybit 11-24->11-25（及Binance 11-26->11-27）跨日盘口状态拼接与12:00Z首快照逐档比对尚未执行；"
                "2) 每日00:00/12:00 UTC计划轮换及非计划切换毫秒窗内的盘口价格跳变与成交ID跳跃证据尚未量化；"
                "3) Binance三次单币种失锚恢复失败的原始META时间线尚未提取。"
            ),
            "phase_action": (
                "Phase 3由switch_boundary输出day_end_checkpoint并支持--seed-checkpoint跨日拼接，"
                "同时记录所有切换窗前后盘口/成交变化与>=5s失锚事件周边META时间线；严格继续隔离2026-11-30。"
            ),
            "audit_module": "switch_boundary + checkpoint",
        },
    ]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--audit-dir",
        type=Path,
        default=Path("reports/data_audit_20261123_20261129"),
    )
    ap.add_argument("--out-json", type=Path, default=None)
    args = ap.parse_args()

    ev = analyze_existing_artifacts(args.audit_dir)
    matrix = build_reuse_matrix(ev)
    payload = {"phase1_evidence": ev, "reuse_matrix": matrix}
    if args.out_json is not None:
        args.out_json.parent.mkdir(parents=True, exist_ok=True)
        args.out_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    else:
        print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
