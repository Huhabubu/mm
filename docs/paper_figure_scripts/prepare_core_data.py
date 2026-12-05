"""Extract only plot inputs from the frozen core-run artifact (no raw market feed)."""
import argparse
import hashlib
import io
import json
from pathlib import Path
from zipfile import ZipFile
import numpy as np

DATA = Path(__file__).resolve().parents[1] / "paper_figure_data"
MODELS = ("glft", "both_1p0", "defensive_1p0", "risk_side_pause")
DATES = [f"2026-11-{d}" for d in range(23, 30)]
EXPECTED = "d0b1949f9b92c4e73821a86a7ea6c24802af55c3e4c4cc66d4eec5ad6c7819fc"

def prepare(archive):
    assert hashlib.sha256(archive.read_bytes()).hexdigest() == EXPECTED, "Artifact digest mismatch"
    curves, distributions, histograms, deltas = {}, {}, {}, {}
    DATA.mkdir(parents=True, exist_ok=True)
    with ZipFile(archive) as z:
        for date in DATES:
            prefix = f"days/{date}_BTC"
            doc = json.loads(z.read(prefix + "_summary.json"))
            rows = {x["model"]: x for x in doc["research"]["stage5a"]["table"]}
            deltas[date] = rows["both_1p0"]["gross_marked_pnl_usdt"] - rows["glft"]["gross_marked_pnl_usdt"]
            hist = doc["research"]["empirical_v2"]["signal_health_native_bbo"]["abnormal_spread_distribution_100ms"]["fig31_z_histogram"]
            for k in ("edges", "bin_weights", "below_min_weight", "above_max_weight"):
                histograms[f"{date}_{k}"] = np.asarray(hist[k])
            with np.load(io.BytesIO(z.read(prefix + "_curves.npz")), allow_pickle=False) as n:
                for m in MODELS:
                    for field in ("t_s", "gross_pnl_usdt", "pos_contracts"):
                        curves[f"{date}_{m}_{field}"] = n[f"curve_{m}_{field}"]
                    for h in (100, 500, 1000):
                        tm = n[f"fills_{m}_tm_{h}ms"]
                        valid = n[f"fills_{m}_fresh_{h}ms"] & np.isfinite(tm)
                        # Exact frequency table; no trade identifiers, prices, timestamps or per-trade associations.
                        values, counts = np.unique(tm[valid], return_counts=True)
                        distributions[f"{date}_{m}_{h}_values"] = values
                        distributions[f"{date}_{m}_{h}_counts"] = counts
        np.savez_compressed(DATA / "figure_5_1.npz", **curves)
        np.savez_compressed(DATA / "figure_5_2.npz", **distributions)
        np.savez_compressed(DATA / "figure_3_1.npz", **histograms)
    meta = {"artifact_id": 15740407710, "run_id": 47111165444, "artifact_sha256": EXPECTED,
            "execution_commit": "061c9150161a9c8e6c74a0f0c1c68fb28b3cf201",
            "dates_utc": DATES, "models": MODELS, "daily_pnl_deltas": deltas,
            "typical_dates": [max(deltas, key=deltas.get), min(deltas, key=deltas.get)],
            "markout": "Original core-run valid samples, exact empirical frequency distribution, per day/model/horizon; not the later abnormal-window-cleaned summaries.",
            "curve": "Original sampled equity and inventory series; no resampling."}
    for name in ("figure_5_1.npz", "figure_5_2.npz", "figure_3_1.npz"):
        path = DATA / name
        meta.setdefault("files", {})[name] = {"bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    (DATA / "core_plot_provenance.json").write_text(json.dumps(meta, indent=2) + "\n")
    assert len(curves) == 84 and len(distributions) == 168 and len(histograms) == 28
    print(json.dumps(meta["files"], indent=2))

if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive", type=Path)
    prepare(p.parse_args().archive)
