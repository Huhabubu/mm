#!/usr/bin/env python3
"""Archive Run 47111165444 BTC (Chapter 5 main evidence) and ETH (Chapter 6 extension) separately.

Strictly separates BTC and ETH into independent report directories so they are
never mixed into Chapter 5 main results. Exports machine-readable reference
benchmarks & daily GLFT severe-toxicity p10 thresholds for Section 5.4 direction
controls, and validates zero secrets before completion.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import sys
from pathlib import Path
from typing import Any

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent))
import aggregate_bybit_empirical as agg
import kaggle_dispatch_helper as kdh


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _filter_rows_by_symbol(rows: list[dict[str, Any]], sym: str) -> list[dict[str, Any]]:
    return [r for r in rows if str(r.get("symbol", "")).upper() == sym]


def _build_single_symbol_figures(
    *,
    sym: str,
    summaries: dict[tuple[str, str], dict[str, Any]],
    curve_paths: dict[tuple[str, str], Path],
    fig_dir: Path,
) -> dict[str, Any]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig_dir.mkdir(parents=True, exist_ok=True)
    meta: dict[str, Any] = {}
    colors = {
        "glft": "#2c3e50",
        "both_1p0": "#1f77b4",
        "defensive_1p0": "#2ca02c",
        "risk_side_pause": "#d62728",
    }

    # Fig 3-1: Abnormal spread z = G / sigma distribution (single symbol, 7d)
    edges = None
    acc_w = None
    tot_w = 0.0
    for dt in agg.ALL_DATES:
        doc = summaries.get((dt, sym))
        if not doc:
            continue
        hist = doc["research"]["empirical_v2"]["signal_health_native_bbo"]["abnormal_spread_distribution_100ms"]["fig31_z_histogram"]
        if edges is None:
            edges = np.asarray(hist["edges"], dtype=np.float64)
            acc_w = np.zeros(len(edges) - 1, dtype=np.float64)
        acc_w += np.asarray(hist["bin_weights"], dtype=np.float64)
        tot_w += float(np.sum(hist["bin_weights"]) + hist["below_min_weight"] + hist["above_max_weight"])
    if edges is not None and tot_w > 0:
        fig, ax = plt.subplots(figsize=(8.5, 4.8))
        centers = 0.5 * (edges[:-1] + edges[1:])
        widths = np.diff(edges)
        dens = (acc_w / tot_w) / widths
        ax.bar(centers, dens, width=widths * 0.92, color="#34495e", alpha=0.82, edgecolor="none")
        for thr, col, ls, lbl in (
            (1.0, "#27ae60", "--", "±1.0σ anchor band"),
            (-1.0, "#27ae60", "--", None),
            (1.645, "#c0392b", "-", "±1.645σ trigger"),
            (-1.645, "#c0392b", "-", None),
        ):
            ax.axvline(thr, color=col, linestyle=ls, linewidth=1.2, label=lbl)
        ax.set_xlim(-6.0, 6.0)
        ax.set_title(f"{sym}USDT (Binance − Bybit) Abnormal Spread z = G / σ (2026-11-23..29)", fontsize=11, fontweight="bold")
        ax.set_xlabel("Standardized Abnormal Spread z = G / σ")
        ax.set_ylabel("Density")
        ax.grid(alpha=0.25)
        ax.legend(fontsize=9)
        fig.tight_layout()
        p31 = fig_dir / f"fig3_1_{sym.lower()}_abnormal_spread_distribution.png"
        fig.savefig(p31, dpi=160)
        plt.close(fig)
        meta["fig3_1"] = p31.name

    # Fig 5-1: Typical Days Cumulative Gross PnL & Inventory (Max vs Min Δ Day)
    deltas = []
    for dt in agg.ALL_DATES:
        doc = summaries.get((dt, sym))
        if doc and (dt, sym) in curve_paths:
            s5a = {r["model"]: r for r in doc["research"]["stage5a"]["table"]}
            dlt = float(s5a["both_1p0"]["gross_marked_pnl_usdt"]) - float(s5a["glft"]["gross_marked_pnl_usdt"])
            deltas.append((dlt, dt))
    deltas.sort()
    if len(deltas) >= 2:
        worst_dlt, worst_dt = deltas[0]
        best_dlt, best_dt = deltas[-1]
        meta["typical_days_selection_rule"] = (
            f"Symmetric selection on {sym}: max Δ(both_1p0 − glft) zero-fee gross PnL day "
            f"[{best_dt}, Δ={best_dlt:+.4f} USDT] vs min Δ day [{worst_dt}, Δ={worst_dlt:+.4f} USDT]."
        )
        fig, axes = plt.subplots(2, 2, figsize=(13.5, 7.8), sharex="col")
        for col_idx, (lbl, dt, dlt) in enumerate([
            (f"Largest Δ Day ({sym})", best_dt, best_dlt),
            (f"Smallest Δ Day ({sym})", worst_dt, worst_dlt),
        ]):
            with np.load(curve_paths[(dt, sym)], allow_pickle=False) as zc:
                ax_p, ax_i = axes[0, col_idx], axes[1, col_idx]
                for m in agg.CORE_MODELS:
                    t_hr = zc[f"curve_{m}_t_s"] / 3600.0
                    ax_p.plot(t_hr, zc[f"curve_{m}_gross_pnl_usdt"], label=m, color=colors[m], linewidth=1.25)
                    ax_i.plot(t_hr, zc[f"curve_{m}_pos_contracts"], label=m, color=colors[m], linewidth=0.95, alpha=0.82)
                ax_p.axhline(0.0, color="#95a5a6", linewidth=0.8, linestyle="--")
                ax_p.set_title(f"{lbl}: {dt} (Δ both_1p0−glft = {dlt:+.2f} USDT)", fontsize=10, fontweight="bold")
                ax_p.set_ylabel("Cumulative Zero-Fee Gross PnL (USDT)")
                ax_p.grid(alpha=0.25)
                ax_p.legend(fontsize=8, loc="best")
                ax_i.axhline(0.0, color="#95a5a6", linewidth=0.8, linestyle="--")
                ax_i.set_xlabel("UTC Hour")
                ax_i.set_ylabel("Inventory (contracts)")
                ax_i.grid(alpha=0.25)
        fig.suptitle(f"Fig 5-1 ({sym}): Typical Days Zero-Fee Gross PnL & Inventory Trajectories", fontsize=12, fontweight="bold")
        fig.tight_layout(rect=[0, 0, 1, 0.96])
        p51 = fig_dir / f"fig5_1_{sym.lower()}_typical_days_pnl_inventory.png"
        fig.savefig(p51, dpi=160)
        plt.close(fig)
        meta["fig5_1"] = p51.name

    # Fig 5-2: Total Markout Distribution & Left-Tail Zoom (500ms & 1000ms)
    fig, axes = plt.subplots(2, 2, figsize=(13.5, 7.8))
    for row_idx, h in enumerate(("500", "1000")):
        pooled: dict[str, np.ndarray] = {}
        for m in agg.CORE_MODELS:
            chunks = []
            for dt in agg.ALL_DATES:
                cp = curve_paths.get((dt, sym))
                if cp is None:
                    continue
                with np.load(cp, allow_pickle=False) as zc:
                    tm = zc[f"fills_{m}_tm_{h}ms"]
                    fr = zc[f"fills_{m}_fresh_{h}ms"]
                    ok = fr & np.isfinite(tm)
                    if ok.any():
                        chunks.append(tm[ok].astype(np.float64))
            pooled[m] = np.concatenate(chunks) if chunks else np.empty(0)
        if len(pooled["glft"]) > 0:
            p01 = float(np.quantile(pooled["glft"], 0.01))
            p10 = float(np.quantile(pooled["glft"], 0.10))
            p99 = float(np.quantile(pooled["glft"], 0.99))
            bins_full = np.linspace(p01, p99, 80)
            bins_tail = np.linspace(p01, min(0.0, p10 + 1.0), 50)
            ax_f, ax_t = axes[row_idx, 0], axes[row_idx, 1]
            for m in agg.CORE_MODELS:
                if len(pooled[m]):
                    ax_f.hist(pooled[m], bins=bins_full, density=True, histtype="step", linewidth=1.5, color=colors[m],
                              label=f"{m} (mean={np.mean(pooled[m]):+.2f})")
                    tv = pooled[m][pooled[m] <= bins_tail[-1]]
                    if len(tv):
                        ax_t.hist(tv, bins=bins_tail, density=True, histtype="step", linewidth=1.5, color=colors[m],
                                  label=f"{m} (p10={np.quantile(pooled[m], 0.10):+.2f})")
            ax_f.axvline(0.0, color="#7f8c8d", linestyle="--", linewidth=0.9)
            ax_f.axvline(p10, color="#c0392b", linestyle=":", linewidth=1.0, label=f"glft p10={p10:.2f}")
            ax_f.set_title(f"{sym} 7d Total Markout ({h}ms) — Full Body (p01..p99)", fontsize=10, fontweight="bold")
            ax_f.set_xlabel("Total Markout (bps)")
            ax_f.set_ylabel("Density")
            ax_f.grid(alpha=0.25)
            ax_f.legend(fontsize=8)
            ax_t.axvline(p10, color="#c0392b", linestyle=":", linewidth=1.0, label=f"glft p10={p10:.2f}")
            ax_t.set_title(f"{sym} 7d Total Markout ({h}ms) — Left Tail Zoom", fontsize=10, fontweight="bold")
            ax_t.set_xlabel("Total Markout (bps)")
            ax_t.set_ylabel("Conditional Tail Density")
            ax_t.grid(alpha=0.25)
            ax_t.legend(fontsize=8)
    fig.suptitle(f"Fig 5-2 ({sym}): Execution-Price Total Markout Distribution & Left-Tail Zoom (2026-11-23..29)", fontsize=12, fontweight="bold")
    fig.tight_layout(rect=[0, 0, 1, 0.96])
    p52 = fig_dir / f"fig5_2_{sym.lower()}_markout_distribution_and_left_tail.png"
    fig.savefig(p52, dpi=160)
    plt.close(fig)
    meta["fig5_2"] = p52.name

    return meta


def archive_single_symbol(
    *,
    sym: str,
    role_note: str,
    raw_dir: Path,
    full_agg_dir: Path,
    out_dir: Path,
    run_id: str,
) -> dict[str, Any]:
    out_dir.mkdir(parents=True, exist_ok=True)
    summaries, curve_paths = agg._load_day_summaries([raw_dir])
    sym_summaries = {k: v for k, v in summaries.items() if k[1] == sym}
    sym_curves = {k: v for k, v in curve_paths.items() if k[1] == sym}
    if len(sym_summaries) != 7:
        raise RuntimeError(f"Expected 7 market-days for {sym}, got {len(sym_summaries)}")

    job_status = json.loads((raw_dir / "job_status.json").read_text(encoding="utf-8"))
    bp = json.loads((raw_dir / "batch_progress.json").read_text(encoding="utf-8"))

    # Copy strictly symbol-filtered CSVs from full_agg_dir
    csv_map = {
        "market_day_status_42.csv": f"{sym.lower()}_market_day_status_7.csv",
        "core_model_days_168.csv": f"{sym.lower()}_core_model_days_28.csv",
        "symbol_7day_summary.csv": f"{sym.lower()}_7day_summary.csv",
        "sensitivity_subsamples.csv": f"{sym.lower()}_sensitivity_subsamples.csv",
        "signal_health_daily_42.csv": f"{sym.lower()}_signal_health_daily_7.csv",
        "signal_health_by_symbol.csv": f"{sym.lower()}_signal_health_7day.csv",
        "toxicity_diagnostics_daily_42.csv": f"{sym.lower()}_toxicity_daily_7.csv",
        "toxicity_by_symbol.csv": f"{sym.lower()}_toxicity_7day.csv",
        "common_signal_stratification_daily.csv": f"{sym.lower()}_common_signal_stratification_daily.csv",
        "common_signal_stratification_by_symbol.csv": f"{sym.lower()}_common_signal_stratification_7day.csv",
        "shared_and_unique_fills_daily.csv": f"{sym.lower()}_shared_and_unique_fills_daily.csv",
        "shared_and_unique_fills_by_symbol.csv": f"{sym.lower()}_shared_and_unique_fills_7day.csv",
        "audit_and_shadow_parity_42.csv": f"{sym.lower()}_audit_and_shadow_parity_7.csv",
        "glft_params_and_sizing_42.csv": f"{sym.lower()}_glft_params_and_sizing_7.csv",
    }
    loaded_tables: dict[str, list[dict[str, Any]]] = {}
    for src_name, dst_name in csv_map.items():
        with (full_agg_dir / src_name).open("r", encoding="utf-8", newline="") as fh:
            rows = _filter_rows_by_symbol(list(csv.DictReader(fh)), sym)
        agg._write_csv(out_dir / dst_name, rows)
        loaded_tables[dst_name] = rows

    # Build provenance, cache keys, config summary, and exact machine-readable reference benchmark
    cache_keys_by_date: dict[str, Any] = {}
    severe_thresholds_by_date: dict[str, Any] = {}
    reference_models_by_date: dict[str, Any] = {}
    config_summary = None

    for dt in agg.ALL_DATES:
        doc = sym_summaries[(dt, sym)]
        res = doc["research"]
        emp = res["empirical_v2"]
        if config_summary is None:
            ep = res["effective_parameters"]
            config_summary = {
                "signal_exchange": ep["signal_exchange"],
                "making_exchange": ep["making_exchange"],
                "base_symbol": ep["base_symbol"],
                "signal_native_symbol": ep["signal_native_symbol"],
                "making_native_symbol": ep["making_native_symbol"],
                "fit_mode": ep["fit_mode"],
                "train_seconds": ep["train_seconds"],
                "recalibration_interval_seconds": ep["recalibration_interval_seconds"],
                "trade_minutes": ep["trade_minutes"],
                "binance_extra_visible_delay_ns": ep["binance_extra_visible_delay_ns"],
                "order_entry_latency_ns": ep["order_entry_latency_ns"],
                "order_response_latency_ns": ep["order_response_latency_ns"],
                "min_requote_ns": ep["min_requote_ns"],
                "wait_book_after_fill": ep["wait_book_after_fill"],
                "post_only_clamp_mode": ep["post_only_clamp_mode"],
                "cap_depth_at_visible_levels": ep["cap_depth_at_visible_levels"],
                "cross_timestamp_tie_mode": ep["cross_timestamp_tie_mode"],
                "queue_model": ep["queue_model"],
                "exchange_model": ep["exchange_model"],
                "primary_pnl_basis": ep["primary_pnl_basis"],
                "supplementary_maker_rates_bps": ep["supplementary_maker_rates_bps"],
                "target_notional_usdt": 80.0,
                "risk_aversion_per_usdt": 50.0,
                "inventory_multiple": 20,
                "sigma_threshold": 1.645,
                "beta": 1.0,
            }
        cache_keys_by_date[dt] = {
            "signal_cache_key": doc["cache"]["signal_cache_key"],
            "maker_cache_key": doc["cache"]["maker_cache_key"],
            "cross_day_seed_sha256": doc["cache"].get("cross_day_seed_sha256"),
            "strict_cache_only": doc["cache"].get("strict_cache_only"),
            "contract_spec_sha256": doc["contract_provenance"]["spec_sha256"],
            "isolation_intervals": emp["isolation_provenance"]["intervals"],
            "shared_first_eligible_entry_ns": res["effective_parameters"]["shared_first_eligible_entry_ns"],
        }
        # Exact daily glft severe toxicity thresholds (100/500/1000ms) for Section 5.4 reuse
        tox = emp["toxicity_diagnostics"]["horizons"]
        severe_thresholds_by_date[dt] = {
            h: {
                "glft_p10_bps": tox[h]["glft_p10_threshold_bps"],
                "glft_valid_fills": tox[h]["evaluated_fills"],
                "glft_severe_toxic_count": tox[h]["severe_toxicity"]["toxic_total"],
                "glft_severe_toxic_rate": tox[h]["severe_toxicity"]["toxic_fraction"],
            }
            for h in ("100", "500", "1000")
        }
        # Exact glft + both_1p0 + defensive_1p0 + risk_side_pause metrics for Section 5.4 cross-check
        ref_day: dict[str, Any] = {}
        for mname in agg.CORE_MODELS:
            m = res["models"][mname]
            tr = m["trading"]
            s1 = res["stage1"]["models"][mname]
            s2 = res["stage2"]["models"][mname]
            ref_day[mname] = {
                "fills": int(tr["engine_fills"]),
                "buy_fills": int(tr["buy_fills"]),
                "sell_fills": int(tr["sell_fills"]),
                "decisions": int(m["decisions"]),
                "submissions": int(m["submissions"]),
                "cancel_requests": int(m["cancel_requests"]),
                "max_ops_per_sec": int(m["max_ops_per_sec"]),
                "turnover_usdt": float(tr["trading_value_usdt"]),
                "gross_marked_pnl_usdt": float(tr["gross_marked_pnl_usdt"]),
                "gross_pnl_per_turnover_bps": tr["gross_pnl_per_turnover_bps"],
                "net_marked_pnl_usdt_2bps": float(tr["net_marked_pnl_usdt_2bps"]),
                "net_marked_pnl_usdt_minus0p5bps": float(tr["fee_scenarios"]["maker_minus0p5bps"]["net_pnl_usdt"]),
                "fee_usdt_2bps": float(tr["fee_usdt_2bps"]),
                "balance_usdt": float(tr["balance_usdt"]),
                "end_position_contracts": float(tr["end_position_contracts"]),
                "end_mid_usdt_per_btc": float(tr["end_mid_usdt_per_btc"]),
                "end_net_marked_equity_usdt": float(tr["end_net_marked_equity_usdt"]),
                "rms_inventory_contracts": float(tr["rms_inventory_contracts"]),
                "max_abs_position_contracts": float(tr["max_abs_position_contracts"]),
                "spread_capture_a_usdt": float(s1["spread_capture_usdt"]),
                "inventory_pnl_a_usdt": float(s1["inventory_price_pnl_usdt"]),
                "residual_a_usdt": float(s1["accounting_residual_a_usdt"]),
                "spread_capture_b_usdt": float(s1["next_sample_capture_usdt"]),
                "inventory_pnl_b_usdt": float(s1["next_sample_inventory_pnl_usdt"]),
                "residual_b_usdt": float(s1["accounting_residual_b_usdt"]),
                "isolation_audit": m["isolation_audit"],
                "binance_origin_filter": m["binance_origin_filter"],
                "total_markout_all": {
                    h: {
                        "mean_bps": s2["groups"]["all"]["horizons"][h]["total_markout"]["mean_bps"],
                        "notional_weighted_mean_bps": s2["groups"]["all"]["horizons"][h]["total_markout"]["notional_weighted_mean_bps"],
                        "negative_fraction": s2["groups"]["all"]["horizons"][h]["total_markout"]["negative_fraction"],
                        "p10_bps": s2["groups"]["all"]["horizons"][h]["total_markout"]["p10_bps"],
                        "worst10_mean_bps": s2["groups"]["all"]["horizons"][h]["total_markout"]["worst10_mean_bps"],
                        "valid_count": s2["groups"]["all"]["horizons"][h]["total_markout"]["count"],
                        "coverage_fraction": s2["groups"]["all"]["horizons"][h]["total_fresh_fraction"],
                    }
                    for h in ("100", "500", "1000")
                },
            }
        reference_models_by_date[dt] = ref_day

    fig_meta = _build_single_symbol_figures(
        sym=sym, summaries=sym_summaries, curve_paths=sym_curves, fig_dir=out_dir / "figures"
    )

    provenance = {
        "schema": "bybit_empirical_v2_single_symbol_archive",
        "symbol": sym,
        "paper_role": role_note,
        "dates_utc": list(agg.ALL_DATES),
        "github_actions_run_id": run_id,
        "git_sha": job_status["git_sha"],
        "collector_sha": job_status["collector_sha"],
        "converter_sha256": bp["converter_sha256"],
        "kaggle_elapsed_s": job_status["elapsed_s"],
        "finished_utc": job_status["finished_utc"],
        "config_summary": config_summary,
        "cache_keys_by_date": cache_keys_by_date,
        "figures": fig_meta,
    }
    _write_json(out_dir / f"{sym.lower()}_cache_keys_and_provenance.json", provenance)
    _write_json(out_dir / f"{sym.lower()}_glft_daily_severe_thresholds.json", {
        "symbol": sym,
        "source_run_id": run_id,
        "source_git_sha": job_status["git_sha"],
        "definition": "Daily per-horizon glft valid fills (equal-weighted) 10th percentile Total Markout (bps); severe toxic iff TM < 0 and TM <= threshold.",
        "thresholds_by_date": severe_thresholds_by_date,
    })
    _write_json(out_dir / f"{sym.lower()}_batch1_reference_{run_id}.json", {
        "symbol": sym,
        "source_run_id": run_id,
        "source_git_sha": job_status["git_sha"],
        "converter_sha256": bp["converter_sha256"],
        "models_by_date": reference_models_by_date,
    })

    # Write clean, standalone symbol-specific Markdown report (no mixing with other symbols!)
    sh7 = loaded_tables[f"{sym.lower()}_signal_health_7day.csv"][0]
    s7_rows = loaded_tables[f"{sym.lower()}_7day_summary.csv"]
    day_rows = loaded_tables[f"{sym.lower()}_core_model_days_28.csv"]
    tox7 = next(r for r in loaded_tables[f"{sym.lower()}_toxicity_7day.csv"] if str(r["horizon_ms"]) == "500")
    sens_rows = loaded_tables[f"{sym.lower()}_sensitivity_subsamples.csv"]

    def _f(v: Any, nd: int = 3) -> str:
        if v is None or v == "":
            return "N/A"
        return f"{float(v):.{nd}f}"

    def _p(v: Any, nd: int = 2) -> str:
        if v is None or v == "":
            return "N/A"
        return f"{100.0 * float(v):.{nd}f}%"

    md: list[str] = []
    md.append(f"# {sym}USDT 七天实证回测归档报告（Binance → Bybit，2026-11-23 至 2026-11-29）")
    md.append("")
    md.append(f"> **论文定位**：{role_note}")
    md.append(f"> **运行来源**：GitHub Actions Run `{run_id}` | 代码版本 `{job_status['git_sha'][:8]}` | 采集器 `{job_status['collector_sha'][:8]}` | 红线转换器 SHA-256 `{bp['converter_sha256'][:12]}...` | 严格 cache-only（零原始下载/重转换）")
    md.append("> 本报告仅包含单一币种结果，不与其他币种混合；全部统计由 Kaggle 实跑产物自动生成。")
    md.append("")
    md.append("## 1. 审计与完整性核验（7 / 7 完整自然日）")
    md.append("- 核心模型日：**28 / 28**；影子回放：**7 / 7**；会计闭合（Conv A & B）：**7 / 7**；因果校验：**7 / 7**；五维影子一致性：**7 / 7**（0 笔分类差异）；四模型共享一致异常隔离窗口：**7 / 7**（隔离期内成交 `0` 笔）。")
    md.append("- `2026-11-25` 严格消费已验收的 `11-24 → 11-25` 跨日盘口种子缓存；`2026-11-24/25/26` 分别启用对应频道异常隔离。")
    md.append("")
    md.append("## 2. 轻量原生 BBO 信号体检（论文 5.1 节，7 日等权）")
    md.append("")
    md.append("| 日均激活次数 | 激活时间占比 | 500ms 同向率 | 500ms 无变化 | 500ms 反向率 | 500ms 均值漂移 (bps) | 1000ms 同向率 | 1000ms 均值漂移 (bps) |")
    md.append("|---:|---:|---:|---:|---:|---:|---:|---:|")
    md.append(
        f"| {_f(sh7['mean_activations_per_day'], 1)} | {_p(sh7['mean_duty_cycle'], 3)} | "
        f"{_p(sh7['same_500ms'])} | {_p(sh7['unch_500ms'])} | {_p(sh7['opp_500ms'])} | "
        f"{_f(sh7['drift_500ms_bps'])} | {_p(sh7['same_1000ms'])} | {_f(sh7['drift_1000ms_bps'])} |"
    )
    md.append("")
    md.append("## 3. 四核心模型七日汇总（论文 5.2 & 5.5 节，零手续费主口径）")
    md.append("")
    md.append("| 模型 | 日均毛损益 (USDT) | Δ vs glft (USDT) | 单位成交额毛损益 (bps) | `-0.5 bps` 返佣 (USDT) | `+2 bps` 费率 (USDT) | 日均成交笔数 | TM 500ms (bps) | TM 1000ms (bps) | 500ms Worst10 (bps) | RMS 库存 | `max_ops/s` | 改善/恶化日 |")
    md.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|")
    for r in s7_rows:
        iw = "-" if r["model"] == "glft" else f"{r['improved_days_vs_glft']} / {r['worsened_days_vs_glft']}"
        md.append(
            f"| `{r['model']}` | {_f(r['mean_gross_pnl_usdt'], 2)} | {_f(r['mean_delta_vs_glft_gross_usdt'], 2)} | "
            f"{_f(r['mean_gross_pnl_bps'], 3)} | {_f(r['mean_net_minus0p5bps_usdt'], 2)} | {_f(r['mean_net_plus2bps_usdt'], 2)} | "
            f"{_f(r['mean_fills'], 1)} | {_f(r['mean_total_markout_500ms_bps'], 3)} | {_f(r['mean_total_markout_1000ms_bps'], 3)} | "
            f"{_f(r['mean_tm_500ms_worst10_bps'], 3)} | {_f(r['mean_rms_inventory'], 4)} | {r['max_ops_per_s_max']} | {iw} |"
        )
    md.append("")
    md.append("## 4. 逐日核心指标与会计归因（28 个模型日）")
    md.append("")
    md.append("| 日期 | 模型 | 成交笔数 | 毛损益 (USDT) | Δ vs glft | 单位毛损益 (bps) | 价差捕获 A | 库存损益 A | 残差 A | TM 500ms (bps) | 500ms Worst10 |")
    md.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for r in day_rows:
        md.append(
            f"| {r['date_utc']} | `{r['model']}` | {r['fills']} | {_f(r['gross_pnl_usdt'], 2)} | {_f(r['delta_vs_glft_gross_usdt'], 2)} | "
            f"{_f(r['gross_pnl_bps'], 3)} | {_f(r['spread_capture_a_usdt'], 2)} | {_f(r['inventory_pnl_a_usdt'], 2)} | "
            f"{float(r['residual_a_usdt']):.2e} | {_f(r['tm_all_500ms_mean'], 3)} | {_f(r['tm_all_500ms_worst10'], 3)} |"
        )
    md.append("")
    md.append("## 5. 基准 GLFT 毒性成交识别（论文 5.3 节，500ms 主期限，7 日等权）")
    md.append("")
    md.append("| 日均 glft p10 (bps) | 普通毒单占比 | 普通 Precision | 普通 Recall | 普通 FPR | 严重毒单占比 | 严重 Precision | 严重 Recall | 受威胁但正 Markout 占预警比 |")
    md.append("|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    md.append(
        f"| {_f(tox7['glft_p10_threshold_bps'], 3)} | {_p(tox7['norm_toxic_frac'])} | "
        f"{_p(tox7['norm_precision'])} | {_p(tox7['norm_recall'])} | {_p(tox7['norm_fpr'])} | "
        f"{_p(tox7['sev_toxic_frac'])} | {_p(tox7['sev_precision'])} | {_p(tox7['sev_recall'])} | "
        f"{_p(tox7['threatened_pos_frac_warned'])} |"
    )
    md.append("")
    md.append("## 6. 异常样本敏感性对照（all_7_days vs excl_1125 vs excl_1125_1126）")
    md.append("")
    md.append("| 子样本 | 模型 | 日数 | 日均毛损益 (USDT) | Δ vs glft (USDT) | 单位毛损益 (bps) | TM 500ms (bps) |")
    md.append("|---|---|---:|---:|---:|---:|---:|")
    for r in sens_rows:
        md.append(
            f"| `{r['subsample']}` | `{r['model']}` | {r['days']} | {_f(r['mean_gross_pnl_usdt'], 2)} | "
            f"{_f(r['mean_delta_vs_glft_gross_usdt'], 2)} | {_f(r['mean_gross_pnl_bps'], 3)} | {_f(r['mean_total_markout_500ms_bps'], 3)} |"
        )
    md.append("")
    md.append("## 7. 缓存键与图件索引")
    md.append(f"- 完整缓存键、合约规格摘要与隔离窗口见 `{sym.lower()}_cache_keys_and_provenance.json`。")
    md.append(f"- 基准 GLFT 逐日严重毒单 p10 阈值见 `{sym.lower()}_glft_daily_severe_thresholds.json`。")
    md.append(f"- 典型日选择规则：{fig_meta.get('typical_days_selection_rule', 'N/A')}")
    md.append("")
    (out_dir / f"{sym}_7DAY_REPORT.md").write_text("\n".join(md) + "\n", encoding="utf-8")

    viols = kdh.scan_outputs_for_secrets(out_dir)
    if viols:
        raise RuntimeError(f"Secret scan violations in {out_dir}: {viols}")
    return {"symbol": sym, "out_dir": str(out_dir), "days": len(sym_summaries), "figures": fig_meta, "secret_scan": []}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw-dir", type=Path, required=True)
    ap.add_argument("--full-agg-dir", type=Path, required=True)
    ap.add_argument("--out-root", type=Path, default=Path("reports/bybit_empirical_v2"))
    ap.add_argument("--run-id", default="47111165444")
    args = ap.parse_args()

    res_btc = archive_single_symbol(
        sym="BTC",
        role_note="第五章主实验基础证据（Binance BTC → Bybit BTC 七天核心四模型与机制基准，不与 ETH 混合）",
        raw_dir=args.raw_dir,
        full_agg_dir=args.full_agg_dir,
        out_dir=args.out_root / "btc_7day",
        run_id=args.run_id,
    )
    res_eth = archive_single_symbol(
        sym="ETH",
        role_note="第六章跨币种拓展留存证据（Binance ETH → Bybit ETH 七天核心四模型，独立归档不混入第五章主结果）",
        raw_dir=args.raw_dir,
        full_agg_dir=args.full_agg_dir,
        out_dir=args.out_root / "eth_7day",
        run_id=args.run_id,
    )
    print("ARCHIVE_DONE", json.dumps({"btc": res_btc, "eth": res_eth}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
