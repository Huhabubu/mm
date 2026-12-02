#!/usr/bin/env python3
"""Isolated Kaggle batch submitter & output fetcher for the 7-day unified incremental audit.

Strictly scoped to `audit/unified-incremental-audit` (zero edits to production `kaggle/` or
`scripts/` dispatchers). Supports:
  - `dry_run_prepare`: Builds & validates the bundle + notebook locally without submitting.
  - `submit`: Verifies private notebook & credential dataset, refuses to clobber active runs,
    pushes notebook with explicit `PYTHONPATH` (including `collector/python` for `spawn` workers)
    and optional prior-batch `day_end_checkpoint_*.json.gz` seeds, polls until done, fetches
    outputs, and scans outputs for secrets/forbidden files.
  - `status_and_fetch`: Polls an already-running Kaggle batch until terminal state, fetches
    outputs, and runs secret/artifact scanning.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
from typing import Any

from audit import ALLOWED_AUDIT_DATES
from audit.checks import ALL_CHECKS, DEFAULT_INCREMENTAL_CHECKS
from scripts.kaggle_dispatch_helper import (
    EXPECTED_CRED_DATASET,
    EXPECTED_NOTEBOOK,
    fetch_outputs,
    is_active_status,
    is_terminal_status,
    poll_until_terminal,
    query_status,
    scan_outputs_for_secrets,
)
from scripts.tokyo_l2_raw_audit import ALL_EXCHANGES

COLLECTOR_SHA = "78f7a69ac070cdb1d823e93a871b0801c4a1e3b7"
REQUIRED_SCRIPT_FILES = (
    "scripts/tokyo_l2_raw_audit.py",
    "scripts/tokyo_l2_exchange_adapters.py",
    "scripts/tokyo_l2_bt_fetch.py",
    "scripts/tokyo_l2_bt_cache.py",
    "scripts/tokyo_l2_gdrive_cache.py",
    "scripts/tokyo_l2_experiment_config.py",
)
REQUIRED_KAGGLE_TASK_FILES = (
    "kaggle/tasks/raw_data_audit.py",
    "kaggle/tasks/unified_backtest.py",
)
MAX_AUDIT_ARTIFACT_BYTES = 100 * 1024 * 1024  # 100 MiB safety ceiling per sanitized audit file

KAGGLE_CELL_TEMPLATE = r'''
import base64, io, json, os, subprocess, sys, tarfile, time
JOB = json.loads(__JOB__)
BUNDLE = "__BUNDLE__"
root = "/tmp/tokyo_l2_code"
os.makedirs(root, exist_ok=True)
with tarfile.open(fileobj=io.BytesIO(base64.b64decode(BUNDLE)), mode="r:gz") as tf:
    try:
        tf.extractall(root, filter="data")
    except TypeError:
        tf.extractall(root)
work = "/kaggle/working"
os.makedirs(work, exist_ok=True)
with open(os.path.join(work, "job_manifest.json"), "w") as fh:
    json.dump(JOB, fh, indent=2)

# Explicit PYTHONPATH so multiprocessing `spawn` children reliably import collector/python & repo modules
py_paths = [
    os.path.join(root, "collector", "python"),
    os.path.join(root, "repo", "scripts"),
    os.path.join(root, "repo", "kaggle", "tasks"),
    os.path.join(root, "repo"),
]
env = dict(
    os.environ,
    PYTHONUNBUFFERED="1",
    TOKYO_L2_CODE_ROOT=root,
    PYTHONPATH=os.pathsep.join(py_paths),
)
cmd = [sys.executable, "-u", "-m", "audit.scheduler", *JOB["args"]]
seeds_dir = os.path.join(root, "seeds")
if os.path.isdir(seeds_dir) and any(f.endswith(".json.gz") for f in os.listdir(seeds_dir)):
    cmd.extend(["--seed-dir", seeds_dir])

print("LAUNCH_CMD", json.dumps(cmd))
print("LAUNCH_PYTHONPATH", env["PYTHONPATH"])
t0 = time.time()
with open(os.path.join(work, "run.log"), "w") as log:
    proc = subprocess.Popen(
        cmd, cwd=work, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1
    )
    for line in proc.stdout:
        sys.stdout.write(line)
        log.write(line)
        log.flush()
    rc = proc.wait()

status = {
    "returncode": rc,
    "elapsed_s": round(time.time() - t0, 1),
    "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "batch_id": JOB.get("batch_id"),
    "git_sha": JOB.get("git_sha"),
    "collector_sha": JOB.get("collector_sha"),
}
with open(os.path.join(work, "job_status.json"), "w") as fh:
    json.dump(status, fh, indent=2)
print("JOB_STATUS", json.dumps(status))
if rc != 0:
    raise RuntimeError(f"Unified audit Kaggle batch failed with rc={rc}; artifacts & run.log preserved")
'''


def _git(repo_root: Path, *args: str) -> bytes:
    return subprocess.check_output(["git", "-C", str(repo_root), *args])


def _extract_git_paths(repo_root: Path, ref: str, dest: Path, paths: list[str]) -> None:
    dest.mkdir(parents=True, exist_ok=True)
    blob = _git(repo_root, "archive", "--format=tar", ref, "--", *paths)
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r:") as tf:
        tf.extractall(dest, filter="data")


def _add_file(tf: tarfile.TarFile, src: Path, arcname: str) -> int:
    tf.add(src, arcname=arcname)
    return 1


def build_audit_kaggle_bundle(
    *,
    repo_root: Path,
    git_sha: str,
    collector_sha: str,
    seed_dir: Path | None = None,
) -> tuple[bytes, int, list[str]]:
    """Build compact `.tar.gz` bundle with `audit/`, required `scripts/` & `kaggle/tasks/`, frozen collector, and optional seeds."""
    with tempfile.TemporaryDirectory(prefix="audit_kaggle_bundle_") as td:
        scratch = Path(td)
        repo_stage = scratch / "repo"
        coll_stage = scratch / "collector"
        _extract_git_paths(
            repo_root,
            git_sha,
            repo_stage,
            ["audit", *REQUIRED_SCRIPT_FILES, *REQUIRED_KAGGLE_TASK_FILES],
        )
        _extract_git_paths(
            repo_root,
            collector_sha,
            coll_stage,
            ["collector/python", "collector/specs"],
        )

        buf = io.BytesIO()
        n = 0
        bundled_seeds: list[str] = []
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            # 1) audit/ python modules only (skip reports/, tests/, __pycache__)
            for p in sorted((repo_stage / "audit").rglob("*.py")):
                rel_parts = p.relative_to(repo_stage / "audit").parts
                if "__pycache__" in rel_parts or rel_parts[0] in ("reports", "tests"):
                    continue
                n += _add_file(tf, p, f"repo/audit/{p.relative_to(repo_stage / 'audit').as_posix()}")

            # 2) required scripts/ and kaggle/tasks/ helpers
            for rel in (*REQUIRED_SCRIPT_FILES, *REQUIRED_KAGGLE_TASK_FILES):
                p = repo_stage / rel
                if not p.is_file():
                    raise FileNotFoundError(f"Missing required bundle file: {rel}")
                n += _add_file(tf, p, f"repo/{rel}")

            # 3) frozen collector code & specs
            for sub in ("collector/python", "collector/specs"):
                for p in sorted((coll_stage / sub).rglob("*")):
                    if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc":
                        n += _add_file(tf, p, f"{sub}/{p.relative_to(coll_stage / sub).as_posix()}")

            # 4) optional prior-batch day_end_checkpoint_*.json.gz seeds (e.g., Batch 1 -> Batch 2)
            if seed_dir is not None:
                sd = Path(seed_dir)
                if not sd.is_dir():
                    raise FileNotFoundError(f"Configured seed_dir does not exist: {sd}")
                for sp in sorted(sd.glob("day_end_checkpoint_*.json.gz")):
                    n += _add_file(tf, sp, f"seeds/{sp.name}")
                    bundled_seeds.append(sp.name)

        return buf.getvalue(), n, bundled_seeds


def validate_batch_trigger(cfg: dict[str, Any], repo_root: Path) -> dict[str, Any]:
    action = str(cfg.get("action") or "").strip()
    if action not in ("status_and_fetch", "dry_run_prepare", "submit"):
        raise ValueError(f"Invalid batch action: {action!r}")
    batch_id = str(cfg.get("batch_id") or "").strip()
    if not batch_id:
        raise ValueError("batch_id is required")
    notebook = str(cfg.get("notebook") or EXPECTED_NOTEBOOK).strip()
    if notebook != EXPECTED_NOTEBOOK:
        raise ValueError(f"notebook must be {EXPECTED_NOTEBOOK!r}, got {notebook!r}")
    cred_ds = str(cfg.get("cred_dataset") or EXPECTED_CRED_DATASET).strip()
    if cred_ds != EXPECTED_CRED_DATASET:
        raise ValueError(f"cred_dataset must be {EXPECTED_CRED_DATASET!r}, got {cred_ds!r}")

    dates = sorted({str(d) for d in (cfg.get("dates") or ())})
    if action in ("dry_run_prepare", "submit"):
        if not dates:
            raise ValueError("dates must be non-empty")
        for d in dates:
            if d not in ALLOWED_AUDIT_DATES:
                raise ValueError(f"Date {d!r} is outside allowed 7-day window; 2026-11-30 holdout blocked.")

    exchanges = list(cfg.get("exchanges") or ALL_EXCHANGES)
    for ex in exchanges:
        if ex not in ALL_EXCHANGES:
            raise ValueError(f"Unsupported exchange: {ex!r}")

    checks = list(cfg.get("checks") or DEFAULT_INCREMENTAL_CHECKS)
    for c in checks:
        if c not in ALL_CHECKS:
            raise ValueError(f"Unsupported check: {c!r}")
    if "base_parity" in checks and not bool(cfg.get("allow_base_parity", False)):
        raise ValueError("Redundant base_parity check must stay OFF for the 7-day unified incremental scan")

    seed_dir_raw = str(cfg.get("seed_dir") or "").strip()
    seed_dir_resolved: Path | None = None
    if seed_dir_raw:
        cand = (repo_root / seed_dir_raw).resolve()
        if not cand.is_relative_to(repo_root.resolve()) or not cand.is_dir():
            raise ValueError(f"Invalid seed_dir outside repo or missing: {seed_dir_raw!r}")
        seed_dir_resolved = cand

    return {
        "batch_id": batch_id,
        "action": action,
        "notebook": notebook,
        "cred_dataset": cred_ds,
        "dates": dates,
        "exchanges": exchanges,
        "checks": checks,
        "run_id": str(cfg.get("run_id") or "trial15_20261122T0745Z"),
        "checkpoint_every": max(1, int(cfg.get("checkpoint_every", 32))),
        "seed_dir": seed_dir_resolved,
        "poll_until_done": bool(cfg.get("poll_until_done", True)),
        "poll_timeout_minutes": min(max(int(cfg.get("poll_timeout_minutes", 330)), 1), 335),
        "poll_interval_seconds": max(int(cfg.get("poll_interval_seconds", 30)), 10),
        "note": str(cfg.get("note") or ""),
    }


def _verify_private_dataset(api: Any, dataset_ref: str) -> None:
    hits = [
        d
        for d in api.dataset_list(mine=True, search=dataset_ref.split("/", 1)[1])
        if str(getattr(d, "ref", "")) == dataset_ref
    ]
    if len(hits) != 1 or getattr(hits[0], "is_private", getattr(hits[0], "isPrivate", None)) is not True:
        raise RuntimeError(f"Cannot confirm credential dataset ({dataset_ref}) is private")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--trigger", type=Path, default=Path("audit/kaggle_batch_trigger.json"))
    ap.add_argument("--repo-root", type=Path, default=Path.cwd())
    ap.add_argument("--out-dir", type=Path, default=Path("kaggle_out"))
    ap.add_argument("--nb-dir", type=Path, default=Path("/tmp/audit_7day_kaggle_nb"))
    args = ap.parse_args(argv)

    repo_root = args.repo_root.resolve()
    cfg = validate_batch_trigger(json.loads(args.trigger.read_text(encoding="utf-8")), repo_root)
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)

    notebook = cfg["notebook"]
    action = cfg["action"]
    git_sha = _git(repo_root, "rev-parse", "HEAD").decode("utf-8").strip()

    forbidden_literals = [
        os.environ.get(k, "").strip()
        for k in ("TOKYO_L2_QA_GDRIVE_FOLDER_ID", "KAGGLE_API_TOKEN")
        if os.environ.get(k, "").strip()
    ]

    result: dict[str, Any] = {
        "batch_id": cfg["batch_id"],
        "action": action,
        "notebook": notebook,
        "git_sha": git_sha,
        "collector_sha": COLLECTOR_SHA,
        "dates": cfg["dates"],
        "exchanges": cfg["exchanges"],
        "checks": cfg["checks"],
        "submitted": False,
        "fetched": False,
    }

    if action == "status_and_fetch":
        state, raw = query_status(notebook)
        print(f"INITIAL_STATUS state={state} raw={raw}", flush=True)
        if is_active_status(state) and cfg["poll_until_done"]:
            state, raw = poll_until_terminal(
                notebook,
                timeout_seconds=cfg["poll_timeout_minutes"] * 60,
                poll_interval_seconds=cfg["poll_interval_seconds"],
                require_active_first=False,
            )
        result["final_state"] = state
        result["raw_status"] = raw
        if is_terminal_status(state):
            proc = fetch_outputs(notebook, out_dir)
            result["fetch_rc"] = proc.returncode
            result["fetched"] = proc.returncode == 0
            print((proc.stdout or "")[-2000:], flush=True)
            if proc.stderr:
                print((proc.stderr or "")[-1000:], file=sys.stderr, flush=True)
    else:
        pre_state, pre_raw = query_status(notebook)
        print(f"PRE_SUBMIT_STATUS state={pre_state} raw={pre_raw}", flush=True)
        if action == "submit" and is_active_status(pre_state):
            raise RuntimeError(f"Refusing to submit: notebook {notebook} is already {pre_state} ({pre_raw})")

        from kaggle.api.kaggle_api_extended import KaggleApi

        api = KaggleApi()
        api.authenticate()
        _verify_private_dataset(api, cfg["cred_dataset"])

        nb_dir = args.nb_dir.resolve()
        if nb_dir.exists():
            shutil.rmtree(nb_dir)
        nb_dir.mkdir(parents=True, exist_ok=True)
        subprocess.run(["kaggle", "kernels", "pull", notebook, "-p", str(nb_dir), "-m"], check=True)
        meta_path = nb_dir / "kernel-metadata.json"
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta.get("is_private") is not True or meta.get("id") != notebook:
            raise RuntimeError("Cannot confirm exact existing private notebook")

        bundle, n_files, bundled_seeds = build_audit_kaggle_bundle(
            repo_root=repo_root,
            git_sha=git_sha,
            collector_sha=COLLECTOR_SHA,
            seed_dir=cfg["seed_dir"],
        )
        sched_args = [
            "--source-mode", "rclone",
            "--remote", "qa:",
            "--collector-config", "/tmp/tokyo_l2_code/collector/specs/config.trial_15m.json",
            "--run-id", cfg["run_id"],
            "--dates", *cfg["dates"],
            "--exchanges", *cfg["exchanges"],
            "--checks", *cfg["checks"],
            "--out-dir", "/kaggle/working",
            "--stage-root", "/tmp/tokyo_l2_unified_audit_stage",
            "--checkpoint-every", str(cfg["checkpoint_every"]),
            "--full-day",
            "--git-sha", git_sha,
            "--collector-sha", COLLECTOR_SHA,
        ]
        run_job = {
            "batch_id": cfg["batch_id"],
            "args": sched_args,
            "git_sha": git_sha,
            "collector_sha": COLLECTOR_SHA,
            "bundle_sha256": hashlib.sha256(bundle).hexdigest(),
            "bundle_files": n_files,
            "bundled_seeds": bundled_seeds,
        }
        cell = (
            KAGGLE_CELL_TEMPLATE
            .replace("__JOB__", repr(json.dumps(run_job)))
            .replace("__BUNDLE__", base64.b64encode(bundle).decode("ascii"))
        )
        nb = {
            "cells": [
                {
                    "cell_type": "code",
                    "execution_count": None,
                    "metadata": {},
                    "outputs": [],
                    "source": cell.lstrip("\n"),
                }
            ],
            "metadata": {
                "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
                "language_info": {"name": "python"},
            },
            "nbformat": 4,
            "nbformat_minor": 4,
        }
        old = meta.get("code_file") or ""
        code_file = old if old.endswith(".ipynb") else "tokyo-l2-glft.ipynb"
        for p in nb_dir.iterdir():
            if p.is_file() and p.name != "kernel-metadata.json":
                p.unlink()
        (nb_dir / code_file).write_text(json.dumps(nb), encoding="utf-8")
        meta.update(
            code_file=code_file,
            language="python",
            kernel_type="notebook",
            is_private=True,
            enable_gpu=False,
            enable_tpu=False,
            enable_internet=True,
        )
        sources = list(meta.get("dataset_sources") or [])
        if cfg["cred_dataset"] not in sources:
            sources.append(cfg["cred_dataset"])
        meta["dataset_sources"] = sources
        meta_path.write_text(json.dumps(meta, indent=2), encoding="utf-8")
        print(
            "AUDIT_NOTEBOOK_BUILT",
            json.dumps({
                "batch_id": cfg["batch_id"],
                "bundle_bytes": len(bundle),
                "bundle_files": n_files,
                "bundled_seeds": bundled_seeds,
                "dataset_sources": sources,
            }, ensure_ascii=False),
            flush=True,
        )
        result["bundle_bytes"] = len(bundle)
        result["bundled_seeds"] = bundled_seeds

        if action == "dry_run_prepare":
            result["final_state"] = "prepared_only"
        else:
            subprocess.run(["kaggle", "kernels", "push", "-p", str(nb_dir)], check=True)
            result["submitted"] = True
            result["final_state"] = "submitted"
            if cfg["poll_until_done"]:
                state, raw = poll_until_terminal(
                    notebook,
                    timeout_seconds=cfg["poll_timeout_minutes"] * 60,
                    poll_interval_seconds=cfg["poll_interval_seconds"],
                    require_active_first=True,
                )
                result["final_state"] = state
                result["raw_status"] = raw
                if is_terminal_status(state):
                    proc = fetch_outputs(notebook, out_dir)
                    result["fetch_rc"] = proc.returncode
                    result["fetched"] = proc.returncode == 0
                    print((proc.stdout or "")[-2000:], flush=True)

    violations = _scan_audit_outputs_for_secrets(
        out_dir,
        forbidden_literals=forbidden_literals,
        max_file_bytes=MAX_AUDIT_ARTIFACT_BYTES,
    )
    result["secret_scan_violations"] = violations
    if violations:
        shutil.rmtree(out_dir, ignore_errors=True)
        raise RuntimeError(f"Refusing to preserve outputs due to security scan violations: {violations}")

    (out_dir / "dispatch_result.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    print("AUDIT_DISPATCH_RESULT", json.dumps(result, ensure_ascii=False), flush=True)
    if result.get("final_state") in ("error", "cancelled"):
        return 2
    return 0


def _scan_audit_outputs_for_secrets(
    out_dir: Path,
    *,
    forbidden_literals: list[str] | None = None,
    max_file_bytes: int = MAX_AUDIT_ARTIFACT_BYTES,
) -> list[str]:
    """Scan downloaded audit outputs, decompressing `.gz` files so real text is scanned cleanly."""
    import gzip
    from scripts.kaggle_dispatch_helper import FORBIDDEN_EXTS, FORBIDDEN_FILENAMES, SECRET_PATTERNS

    violations: list[str] = []
    out_dir = Path(out_dir)
    if not out_dir.exists():
        return violations
    literals = [s for s in (forbidden_literals or ()) if s and len(s) >= 6]
    for path in sorted(out_dir.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(out_dir).as_posix()
        name_low = path.name.lower()
        if name_low in FORBIDDEN_FILENAMES or name_low.endswith(".rclone.conf"):
            violations.append(f"forbidden_filename:{rel}")
            continue
        if path.suffix.lower() in FORBIDDEN_EXTS:
            violations.append(f"forbidden_extension:{rel}")
            continue
        size = path.stat().st_size
        if size > max_file_bytes:
            violations.append(f"file_too_large:{rel} ({size} bytes > {max_file_bytes})")
            continue
        try:
            if path.suffix.lower() == ".gz":
                text = gzip.decompress(path.read_bytes()).decode("utf-8", errors="ignore")
            else:
                text = path.read_text(encoding="utf-8", errors="ignore")
        except Exception as exc:
            violations.append(f"unreadable_file:{rel} ({type(exc).__name__})")
            continue
        for label, pat in SECRET_PATTERNS:
            if pat.search(text):
                violations.append(f"secret_pattern:{label}:{rel}")
        for idx, lit in enumerate(literals):
            if lit in text:
                violations.append(f"forbidden_literal_{idx}:{rel}")
    return violations


if __name__ == "__main__":
    raise SystemExit(main())
