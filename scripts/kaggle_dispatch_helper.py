#!/usr/bin/env python3
"""Safe GitHub Actions dispatch helper for paper/research-v1 Kaggle jobs.

Supports three explicit modes driven by `kaggle/dispatch.json`:
  - `status_and_fetch`: Read-only status query, optional polling until completion,
    output download, and secret/size scanning. Never modifies or pushes the notebook.
  - `dry_run_prepare`: Runs `kaggle/local_submit.py` WITHOUT `--submit` to validate
    bundle construction, private dataset/notebook checks, and QA staging.
  - `submit`: Refuses to proceed if the target notebook is running/queued, blocks
    strategy backtest tasks (`unified_backtest.py`), submits via `kaggle/local_submit.py
    --submit`, optionally polls until done, and downloads & scans outputs.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import Any, Callable

EXPECTED_NOTEBOOK = "asgx1224/tokyo-l2-glft"
EXPECTED_CRED_DATASET = "asgx1224/tokyo-l2-gdrive-cred"
EXPECTED_CACHE_CRED_DATASET = "asgx1224/tokyo-l2-gdrive-cache-cred"

ALLOWED_ACTIONS = frozenset({"status_and_fetch", "dry_run_prepare", "submit"})
ALLOWED_CLOUD_TASKS = frozenset({
    "kaggle/tasks/gdrive_cache_probe.py",
    "kaggle/tasks/convert_and_cache.py",
    "kaggle/tasks/raw_data_audit.py",
    "kaggle/tasks/gate_trade_latency_diag.py",
})

FORBIDDEN_EXTS = frozenset({".npz", ".zst", ".tsv", ".pkl"})
FORBIDDEN_FILENAMES = frozenset({"gdrive_cache.rclone.conf", "rclone.conf", "sa.json", "tokyo_l2_gdrive_sa.json"})
MAX_ARTIFACT_FILE_BYTES = 25 * 1024 * 1024  # 25 MiB per output file

SECRET_PATTERNS = (
    ("private_key_header", re.compile(r"BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY")),
    ("private_key_json", re.compile(r'"private_key"\s*:\s*"[^"]+"')),
    ("google_access_token", re.compile(r"\bya29\.[A-Za-z0-9._\-]+")),
    ("google_refresh_token", re.compile(r"\b1//[A-Za-z0-9._\-]+")),
    ("oauth_secret_json", re.compile(r'"(?:access_token|refresh_token|client_secret)"\s*:\s*"[^"]+"')),
    ("rclone_secret_ini", re.compile(r"^\s*(?:client_secret|token)\s*=\s*.+$", re.MULTILINE)),
)

SUMMARY_JSON_FILES = (
    "job_status.json",
    "secrets_precheck.json",
    "gdrive_cache_probe_report.json",
    "convert_and_cache_report.json",
    "raw_audit_summary.json",
    "gate_trade_latency_diag_summary.json",
)


def parse_kaggle_status(text: str) -> str:
    """Normalize `kaggle kernels status` CLI output into a canonical state token."""
    low = str(text or "").lower()
    if "running" in low:
        return "running"
    if "queued" in low:
        return "queued"
    if "complete" in low:
        return "complete"
    if "error" in low:
        return "error"
    if "cancel" in low:
        return "cancelled"
    return "unknown"


def is_active_status(state: str) -> bool:
    return state in ("running", "queued")


def is_terminal_status(state: str) -> bool:
    return state in ("complete", "error", "cancelled")


def validate_dispatch_config(cfg: dict[str, Any], repo_root: Path) -> dict[str, Any]:
    """Fail-closed validation of `kaggle/dispatch.json`."""
    if not isinstance(cfg, dict):
        raise ValueError("dispatch config must be a JSON object")
    action = str(cfg.get("action") or "").strip()
    if action not in ALLOWED_ACTIONS:
        raise ValueError(f"unsupported dispatch action {action!r}; allowed: {sorted(ALLOWED_ACTIONS)}")
    dispatch_id = str(cfg.get("dispatch_id") or "").strip()
    if not dispatch_id:
        raise ValueError("dispatch_id is required")
    notebook = str(cfg.get("notebook") or "").strip()
    if notebook != EXPECTED_NOTEBOOK:
        raise ValueError(f"notebook must be {EXPECTED_NOTEBOOK!r}, got {notebook!r}")

    cred_ds = str(cfg.get("cred_dataset") or EXPECTED_CRED_DATASET).strip()
    cache_cred_ds = str(cfg.get("cache_cred_dataset") or EXPECTED_CACHE_CRED_DATASET).strip()
    if cred_ds and cred_ds != EXPECTED_CRED_DATASET:
        raise ValueError(f"unexpected cred_dataset: {cred_ds!r}")
    if cache_cred_ds and cache_cred_ds != EXPECTED_CACHE_CRED_DATASET:
        raise ValueError(f"unexpected cache_cred_dataset: {cache_cred_ds!r}")

    validated: dict[str, Any] = {
        "dispatch_id": dispatch_id,
        "action": action,
        "notebook": notebook,
        "cred_dataset": cred_ds,
        "cache_cred_dataset": cache_cred_ds,
        "wait_if_running": bool(cfg.get("wait_if_running", True)),
        "wait_timeout_minutes": min(max(int(cfg.get("wait_timeout_minutes", 180)), 1), 330),
        "poll_until_done": bool(cfg.get("poll_until_done", True)),
        "poll_timeout_minutes": min(max(int(cfg.get("poll_timeout_minutes", 300)), 1), 330),
        "poll_interval_seconds": max(int(cfg.get("poll_interval_seconds", 30)), 5),
        "expected_git_sha": str(cfg.get("expected_git_sha") or "").strip(),
        "note": str(cfg.get("note") or "").strip(),
    }

    if action in ("dry_run_prepare", "submit"):
        job_file = str(cfg.get("job_file") or "").strip()
        if not job_file:
            raise ValueError(f"job_file is required for action={action!r}")
        job_path = (Path(repo_root) / job_file).resolve()
        if not job_path.is_relative_to(Path(repo_root).resolve()) or not job_path.is_file():
            raise ValueError(f"job_file does not exist inside repo: {job_file!r}")
        job_doc = json.loads(job_path.read_text(encoding="utf-8"))
        task = str(job_doc.get("task") or "").strip()
        if task not in ALLOWED_CLOUD_TASKS:
            raise ValueError(
                f"task {task!r} is not allowed in cloud audit/cache dispatch; allowed: {sorted(ALLOWED_CLOUD_TASKS)}"
            )
        validated["job_file"] = job_file
        validated["job_task"] = task
    return validated


def scan_outputs_for_secrets(
    out_dir: Path,
    *,
    forbidden_literals: list[str] | None = None,
    max_file_bytes: int = MAX_ARTIFACT_FILE_BYTES,
) -> list[str]:
    """Scan downloaded Kaggle output directory; returns list of violations (empty == safe)."""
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


def query_status(
    notebook: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> tuple[str, str]:
    proc = runner(
        ["kaggle", "kernels", "status", notebook],
        capture_output=True,
        text=True,
        check=False,
    )
    combined = ((proc.stdout or "") + "\n" + (proc.stderr or "")).strip()
    return parse_kaggle_status(combined), combined


def poll_until_terminal(
    notebook: str,
    *,
    timeout_seconds: int,
    poll_interval_seconds: int = 30,
    require_active_first: bool = False,
    min_wait_if_never_active_s: int = 180,
    status_fn: Callable[[str], tuple[str, str]] = query_status,
    sleep_fn: Callable[[float], None] = time.sleep,
    clock_fn: Callable[[], float] = time.time,
) -> tuple[str, str]:
    t0 = clock_fn()
    deadline = t0 + timeout_seconds
    seen_active = False
    last_state = "unknown"
    last_raw = ""
    while True:
        state, raw = status_fn(notebook)
        last_state, last_raw = state, raw
        elapsed = clock_fn() - t0
        print(f"[{time.strftime('%H:%M:%S', time.gmtime())}] status={state} elapsed={elapsed:.0f}s raw={raw}", flush=True)
        if is_active_status(state):
            seen_active = True
        if is_terminal_status(state):
            if not require_active_first or seen_active or elapsed >= min_wait_if_never_active_s:
                return state, raw
        if clock_fn() >= deadline:
            return "timeout", last_raw
        sleep_fn(poll_interval_seconds)


def fetch_outputs(
    notebook: str,
    out_dir: Path,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> subprocess.CompletedProcess[str]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    return runner(
        ["kaggle", "kernels", "output", notebook, "-p", str(out_dir)],
        capture_output=True,
        text=True,
        check=False,
    )


def write_step_summary(
    summary_path: Path | None,
    *,
    dispatch_cfg: dict[str, Any],
    final_state: str,
    out_dir: Path,
) -> None:
    lines = [
        f"### Paper Kaggle Dispatch: `{dispatch_cfg['dispatch_id']}`",
        f"- Action: `{dispatch_cfg['action']}` | Notebook: `{dispatch_cfg['notebook']}` | Final status: `{final_state}`",
    ]
    if dispatch_cfg.get("job_file"):
        lines.append(f"- Job: `{dispatch_cfg['job_file']}` (`{dispatch_cfg.get('job_task')}`)")
    if out_dir.is_dir():
        files = sorted(p.relative_to(out_dir).as_posix() for p in out_dir.rglob("*") if p.is_file())
        lines.append(f"- Output files ({len(files)}): " + ", ".join(f"`{f}`" for f in files[:30]))
        for fname in SUMMARY_JSON_FILES:
            fpath = out_dir / fname
            if fpath.is_file():
                lines.append(f"\n#### `{fname}`\n```json\n{fpath.read_text(encoding='utf-8', errors='replace')[:10000]}\n```")
    text = "\n".join(lines) + "\n"
    if summary_path is not None:
        with Path(summary_path).open("a", encoding="utf-8") as fh:
            fh.write(text)


def execute_dispatch(
    dispatch_path: Path,
    *,
    repo_root: Path,
    out_dir: Path,
    nb_dir: Path,
    qa_ref: str = "origin/tokyo-l2-qa-state",
    rules_ref: str = "origin/main",
    forbidden_literals: list[str] | None = None,
    summary_path: Path | None = None,
    status_fn: Callable[[str], tuple[str, str]] = query_status,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    raw_cfg = json.loads(Path(dispatch_path).read_text(encoding="utf-8"))
    cfg = validate_dispatch_config(raw_cfg, repo_root)
    notebook = cfg["notebook"]
    action = cfg["action"]

    result: dict[str, Any] = {
        "dispatch_id": cfg["dispatch_id"],
        "action": action,
        "notebook": notebook,
        "submitted": False,
        "fetched": False,
    }

    if action == "status_and_fetch":
        state, raw = status_fn(notebook)
        print(f"INITIAL_STATUS state={state} raw={raw}", flush=True)
        if is_active_status(state) and cfg["wait_if_running"]:
            state, raw = poll_until_terminal(
                notebook,
                timeout_seconds=cfg["wait_timeout_minutes"] * 60,
                poll_interval_seconds=cfg["poll_interval_seconds"],
                require_active_first=False,
                status_fn=status_fn,
                sleep_fn=sleep_fn,
            )
        result["final_state"] = state
        result["raw_status"] = raw
        if is_terminal_status(state):
            proc = fetch_outputs(notebook, out_dir, runner=runner)
            result["fetch_rc"] = proc.returncode
            result["fetched"] = proc.returncode == 0
            print((proc.stdout or "")[-2000:], flush=True)
            if proc.stderr:
                print((proc.stderr or "")[-1000:], file=sys.stderr, flush=True)
        else:
            print(f"Notebook still in non-terminal state {state!r}; skipping output fetch.", flush=True)

    elif action in ("dry_run_prepare", "submit"):
        pre_state, pre_raw = status_fn(notebook)
        print(f"PRE_SUBMIT_STATUS state={pre_state} raw={pre_raw}", flush=True)
        if action == "submit" and is_active_status(pre_state):
            raise RuntimeError(
                f"Refusing to submit: notebook {notebook} is already {pre_state} ({pre_raw})"
            )
        if nb_dir.exists():
            shutil.rmtree(nb_dir)
        nb_dir.mkdir(parents=True, exist_ok=True)
        cmd = [
            sys.executable,
            str(Path(repo_root) / "kaggle/local_submit.py"),
            "--job", str(Path(repo_root) / cfg["job_file"]),
            "--notebook", notebook,
            "--cred-dataset", cfg["cred_dataset"],
            "--cache-cred-dataset", cfg["cache_cred_dataset"],
            "--nb-dir", str(nb_dir),
            "--qa-ref", qa_ref,
            "--rules-ref", rules_ref,
        ]
        if action == "submit":
            cmd.append("--submit")
        proc = runner(cmd, cwd=str(repo_root), capture_output=False, text=True, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"local_submit.py failed with rc={proc.returncode}")
        result["submitted"] = action == "submit"
        result["final_state"] = "prepared_only" if action == "dry_run_prepare" else "submitted"

        if action == "submit" and cfg["poll_until_done"]:
            state, raw = poll_until_terminal(
                notebook,
                timeout_seconds=cfg["poll_timeout_minutes"] * 60,
                poll_interval_seconds=cfg["poll_interval_seconds"],
                require_active_first=True,
                status_fn=status_fn,
                sleep_fn=sleep_fn,
            )
            result["final_state"] = state
            result["raw_status"] = raw
            if is_terminal_status(state):
                fproc = fetch_outputs(notebook, out_dir, runner=runner)
                result["fetch_rc"] = fproc.returncode
                result["fetched"] = fproc.returncode == 0
                print((fproc.stdout or "")[-2000:], flush=True)

    violations = scan_outputs_for_secrets(out_dir, forbidden_literals=forbidden_literals)
    result["secret_scan_violations"] = violations
    if violations:
        shutil.rmtree(out_dir, ignore_errors=True)
        raise RuntimeError(f"Refusing to preserve outputs due to security scan violations: {violations}")

    if out_dir.exists():
        (out_dir / "dispatch_result.json").write_text(
            json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
    write_step_summary(summary_path, dispatch_cfg=cfg, final_state=str(result.get("final_state")), out_dir=out_dir)
    return result


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dispatch", type=Path, default=Path("kaggle/dispatch.json"))
    ap.add_argument("--repo-root", type=Path, default=Path.cwd())
    ap.add_argument("--out-dir", type=Path, default=Path("kaggle_out"))
    ap.add_argument("--nb-dir", type=Path, default=Path("/tmp/paper_kaggle_nb"))
    ap.add_argument("--qa-ref", default="origin/tokyo-l2-qa-state")
    ap.add_argument("--rules-ref", default="origin/main")
    args = ap.parse_args(argv)

    forbidden: list[str] = []
    for env_key in ("TOKYO_L2_QA_GDRIVE_FOLDER_ID", "KAGGLE_API_TOKEN"):
        val = os.environ.get(env_key, "").strip()
        if val:
            forbidden.append(val)
    summary_env = os.environ.get("GITHUB_STEP_SUMMARY", "").strip()
    summary_path = Path(summary_env) if summary_env else None

    result = execute_dispatch(
        args.dispatch,
        repo_root=args.repo_root,
        out_dir=args.out_dir,
        nb_dir=args.nb_dir,
        qa_ref=args.qa_ref,
        rules_ref=args.rules_ref,
        forbidden_literals=forbidden,
        summary_path=summary_path,
    )
    print("DISPATCH_RESULT", json.dumps(result, ensure_ascii=False), flush=True)
    # In submit mode with polling, fail the workflow if Kaggle ended in error/cancelled
    if result["action"] == "submit" and result.get("final_state") in ("error", "cancelled"):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
