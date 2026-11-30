#!/usr/bin/env python3
"""Safely extract ONLY `[gdrive_cache]` from local rclone config and publish to a PRIVATE Kaggle Dataset.

Never writes credentials into the Git repository, never modifies the local `rclone.conf`,
never includes `gdrive_main` or any other rclone remote, never prints token/client_secret
values, and refuses to upload unless Kaggle privacy (`is_private=True`) is verified.

Example (Windows PowerShell):
  # 1) Dry-run validation only (no upload):
  python scripts/prepare_gdrive_cache_dataset.py --rclone D:\\rclone\\rclone.exe

  # 2) Extract & upload to a PRIVATE Kaggle Dataset:
  python scripts/prepare_gdrive_cache_dataset.py --rclone D:\\rclone\\rclone.exe `
      --owner <kaggle_owner> --dataset-slug tokyo-l2-gdrive-cache-cred --upload
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import site
import subprocess
import sys
import tempfile
import time

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from tokyo_l2_gdrive_cache import (  # noqa: E402
    CACHE_CONF_FILENAME,
    CACHE_REMOTE_NAME,
    DEFAULT_CACHE_FOLDER_ID,
    extract_and_validate_cache_section,
    sanitize_rclone_output,
)


def default_rclone_path() -> str:
    if os.name == "nt" and Path(r"D:\rclone\rclone.exe").is_file():
        return r"D:\rclone\rclone.exe"
    return "rclone"


def find_kaggle_cli() -> str:
    found = shutil.which("kaggle")
    if found:
        return found
    ver = f"Python{sys.version_info.major}{sys.version_info.minor}"
    exe_name = "kaggle.exe" if os.name == "nt" else "kaggle"
    candidates = [
        Path(site.USER_BASE) / ver / "Scripts" / exe_name,
        Path(site.USER_BASE) / "bin" / exe_name,
        Path(sys.executable).resolve().parent / "Scripts" / exe_name,
        Path(sys.executable).resolve().parent / exe_name,
    ]
    for cand in candidates:
        if cand.is_file():
            return str(cand)
    return "kaggle"


def load_kaggle_auth_env(token_file: Path | None) -> None:
    """Load Kaggle credentials in-memory from a local token file without printing secrets."""
    if token_file is None:
        return
    p = Path(token_file)
    if not p.is_file():
        raise FileNotFoundError(f"Kaggle token file not found: {p}")
    lines = [ln.strip() for ln in p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    kgat = next((ln for ln in lines if ln.startswith("KGAT_")), "")
    if kgat:
        os.environ["KAGGLE_API_TOKEN"] = kgat
        return
    for ln in lines:
        if ln.startswith("{"):
            obj = json.loads(ln)
            if obj.get("username") and obj.get("key"):
                os.environ["KAGGLE_USERNAME"] = str(obj["username"])
                os.environ["KAGGLE_KEY"] = str(obj["key"])
                return
    raise ValueError(f"Unrecognized Kaggle credential format in {p.name}")


def extract_gdrive_cache_from_rclone(
    rclone_bin: str,
    *,
    rclone_config: Path | None = None,
    expected_folder_id: str | None = DEFAULT_CACHE_FOLDER_ID,
) -> tuple[str, dict, list[str]]:
    cmd = [rclone_bin]
    if rclone_config is not None:
        cmd.extend(["--config", str(rclone_config)])
    cmd.extend(["config", "show", CACHE_REMOTE_NAME])
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
    if proc.returncode != 0:
        err = sanitize_rclone_output(proc.stderr[-600:])
        raise RuntimeError(f"rclone config show {CACHE_REMOTE_NAME} failed rc={proc.returncode}: {err}")
    return extract_and_validate_cache_section(
        proc.stdout,
        expected_folder_id=expected_folder_id,
        inject_folder_id=expected_folder_id,
        require_single_section=True,
    )


def _confirm_dataset_private(dataset_ref: str) -> bool:
    from kaggle.api.kaggle_api_extended import KaggleApi

    api = KaggleApi()
    api.authenticate()
    slug = dataset_ref.split("/", 1)[1]
    hits = [
        d for d in api.dataset_list(mine=True, search=slug)
        if str(getattr(d, "ref", "")) == dataset_ref
    ]
    if len(hits) != 1:
        return False
    return getattr(hits[0], "is_private", getattr(hits[0], "isPrivate", None)) is True


def _dataset_exists(kaggle_bin: str, dataset_ref: str) -> bool:
    proc = subprocess.run(
        [kaggle_bin, "datasets", "files", dataset_ref],
        capture_output=True,
        text=True,
        timeout=60,
    )
    return proc.returncode == 0


def upload_private_dataset(
    canonical_ini: str,
    *,
    dataset_ref: str,
    version_message: str = "Update isolated gdrive_cache rclone config",
) -> dict:
    if "/" not in dataset_ref:
        raise ValueError("dataset_ref must be in owner/slug format")
    kaggle_bin = find_kaggle_cli()
    _, slug = dataset_ref.split("/", 1)
    exists = _dataset_exists(kaggle_bin, dataset_ref)
    if exists and not _confirm_dataset_private(dataset_ref):
        raise RuntimeError(f"refusing to update {dataset_ref}: cannot confirm existing dataset is PRIVATE")

    tmp_dir = Path(tempfile.mkdtemp(prefix="tokyo_l2_cache_ds_"))
    try:
        conf_path = tmp_dir / CACHE_CONF_FILENAME
        conf_path.write_text(canonical_ini, encoding="utf-8")
        try:
            conf_path.chmod(0o600)
        except Exception:
            pass
        (tmp_dir / "dataset-metadata.json").write_text(
            json.dumps(
                {
                    "title": slug,
                    "id": dataset_ref,
                    "licenses": [{"name": "other"}],
                },
                indent=2,
            ) + "\n",
            encoding="utf-8",
        )
        if exists:
            cmd = [kaggle_bin, "datasets", "version", "-p", str(tmp_dir), "-m", version_message, "-q"]
            action = "version_updated"
        else:
            # Never pass --public: Kaggle creates datasets private by default
            cmd = [kaggle_bin, "datasets", "create", "-p", str(tmp_dir), "-q"]
            action = "created_private"
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
        if proc.returncode != 0:
            raise RuntimeError(f"kaggle dataset upload failed rc={proc.returncode}: {(proc.stdout + proc.stderr)[-600:]}")

        status = ""
        for _ in range(30):
            sproc = subprocess.run(
                [kaggle_bin, "datasets", "status", dataset_ref],
                capture_output=True,
                text=True,
                timeout=60,
            )
            status = (sproc.stdout + sproc.stderr).strip().lower()
            if "ready" in status:
                break
            time.sleep(5)
        if "ready" not in status:
            raise RuntimeError(f"dataset {dataset_ref} did not become ready (last status: {status!r})")
        if not _confirm_dataset_private(dataset_ref):
            raise RuntimeError(f"post-upload privacy check failed for {dataset_ref}")
        return {
            "dataset_ref": dataset_ref,
            "action": action,
            "status": "ready",
            "is_private_verified": True,
            "staged_filename": CACHE_CONF_FILENAME,
        }
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--rclone", default=default_rclone_path(), help="Path to rclone executable")
    ap.add_argument("--rclone-config", type=Path, default=None, help="Optional explicit local rclone.conf path")
    ap.add_argument("--expected-folder-id", default=DEFAULT_CACHE_FOLDER_ID)
    ap.add_argument("--kaggle-token-file", type=Path, default=None,
                    help="Optional local Kaggle credential file (loaded in-memory only)")
    ap.add_argument("--owner", default="", help="Kaggle username/owner (required with --upload)")
    ap.add_argument("--dataset-slug", default="tokyo-l2-gdrive-cache-cred", help="Private Kaggle dataset slug")
    ap.add_argument("--upload", action="store_true", help="Create or update the PRIVATE Kaggle Dataset")
    args = ap.parse_args(argv)

    load_kaggle_auth_env(args.kaggle_token_file)

    canonical_ini, meta, _forbidden = extract_gdrive_cache_from_rclone(
        args.rclone,
        rclone_config=args.rclone_config,
        expected_folder_id=args.expected_folder_id or None,
    )
    out = {
        "extracted": True,
        "only_gdrive_cache_included": True,
        "gdrive_main_excluded": True,
        "metadata": meta,
        "upload": None,
    }
    if args.upload:
        if not args.owner.strip():
            raise SystemExit("--owner is required when --upload is set")
        dataset_ref = f"{args.owner.strip()}/{args.dataset_slug.strip()}"
        out["upload"] = upload_private_dataset(canonical_ini, dataset_ref=dataset_ref)
    else:
        out["upload"] = {"skipped": True, "reason": "dry_run_pass_--upload_to_publish_private_dataset"}
    print(json.dumps(out, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
