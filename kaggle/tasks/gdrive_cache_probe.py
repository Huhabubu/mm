#!/usr/bin/env python3
"""Standalone Kaggle probe for the isolated `gdrive_cache` OAuth rclone remote.

Verifies on Kaggle:
  1. `gdrive_cache.rclone.conf` is mounted from a private Kaggle Dataset and contains
     ONLY `[gdrive_cache]` (`scope=drive.file`, expected `root_folder_id`, valid `refresh_token`).
  2. Automatic OAuth2 token refresh succeeds when `expiry` is forced to the past and
     `access_token` is invalidated on a writable `0o600` temp config copy under `/tmp`.
  3. Small-file upload with `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`,
     remote MD5/size check, download byte-for-byte SHA-256 verification, and cleanup succeed.

Does not touch `gdrive_main`, does not touch read-only raw-data `[qa]` config,
does not print credentials, and does not run any strategy backtest.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
import urllib.request
import zipfile

CODE = Path(os.environ.get("TOKYO_L2_CODE_ROOT", "/tmp/tokyo_l2_code"))
for _p in (CODE / "repo" / "scripts", Path(__file__).resolve().parents[2] / "scripts"):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from tokyo_l2_gdrive_cache import (  # noqa: E402
    DEFAULT_CACHE_FOLDER_ID,
    DEFAULT_REMOTE_PREFIX,
    DEFAULT_UPLOAD_BWLIMIT,
    DEFAULT_UPLOAD_CHECKERS,
    DEFAULT_UPLOAD_TPSLIMIT,
    DEFAULT_UPLOAD_TRANSFERS,
    GDriveCacheClient,
    sanitize_rclone_output,
    stage_writable_cache_config,
)

RCLONE_VERSION = "v1.68.2"
RCLONE_DIR = Path("/tmp/rclone_bin")
WORK = Path("/kaggle/working")


def ensure_rclone(rclone_bin: str = "") -> str:
    if rclone_bin:
        return rclone_bin
    found = shutil.which("rclone")
    if found:
        return found
    exe = RCLONE_DIR / "rclone"
    if not exe.exists():
        blob, errors = None, []
        for url in (
            f"https://github.com/rclone/rclone/releases/download/{RCLONE_VERSION}/rclone-{RCLONE_VERSION}-linux-amd64.zip",
            f"https://downloads.rclone.org/{RCLONE_VERSION}/rclone-{RCLONE_VERSION}-linux-amd64.zip",
        ):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "curl/8.5.0"})
                with urllib.request.urlopen(req, timeout=120) as resp:
                    blob = resp.read()
                break
            except Exception as exc:
                errors.append(f"{url.split('/')[2]}: {type(exc).__name__}: {exc}")
        if blob is None:
            raise RuntimeError("; ".join(errors))
        zpath = Path("/tmp/rclone_cache_probe.zip")
        zpath.write_bytes(blob)
        RCLONE_DIR.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zpath) as z:
            member = next(m for m in z.namelist() if m.endswith("/rclone"))
            exe.write_bytes(z.read(member))
        exe.chmod(0o755)
        zpath.unlink(missing_ok=True)
    return str(exe)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--expected-folder-id", default=DEFAULT_CACHE_FOLDER_ID)
    ap.add_argument("--remote-prefix", default=DEFAULT_REMOTE_PREFIX)
    ap.add_argument("--transfers", type=int, default=DEFAULT_UPLOAD_TRANSFERS)
    ap.add_argument("--checkers", type=int, default=DEFAULT_UPLOAD_CHECKERS)
    ap.add_argument("--tpslimit", type=int, default=DEFAULT_UPLOAD_TPSLIMIT)
    ap.add_argument("--bwlimit", default=DEFAULT_UPLOAD_BWLIMIT)
    ap.add_argument("--input-root", type=Path, default=Path("/kaggle/input"))
    ap.add_argument("--cache-conf", type=Path, default=None, help="Optional explicit config path (for local tests)")
    ap.add_argument("--rclone-bin", default="", help="Optional explicit rclone path")
    ap.add_argument("--keep-remote-probe", action="store_true")
    ap.add_argument("--out-dir", type=Path, default=WORK)
    args = ap.parse_args(argv)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    report_path = args.out_dir / "gdrive_cache_probe_report.json"
    auth_dir = Path(tempfile.mkdtemp(prefix="tokyo_l2_cache_probe_auth_"))
    scratch_dir = Path(tempfile.mkdtemp(prefix="tokyo_l2_cache_probe_work_"))
    forbidden: list[str] = []

    report: dict = {
        "task": "tokyo_l2_gdrive_cache_probe",
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "readonly_raw_config_touched": False,
        "gdrive_main_touched": False,
        "backtest_executed": False,
    }
    try:
        rclone_exe = ensure_rclone(args.rclone_bin)
        ver = subprocess.check_output([rclone_exe, "version"], text=True, timeout=30).splitlines()[0]
        report["rclone_version"] = ver

        conf_path, meta, forbidden, _owns = stage_writable_cache_config(
            input_root=args.input_root,
            explicit_conf=args.cache_conf,
            auth_dir=auth_dir,
            expected_folder_id=args.expected_folder_id or None,
        )
        client = GDriveCacheClient(
            conf_path,
            rclone_bin=rclone_exe,
            remote_prefix=args.remote_prefix,
            transfers=args.transfers,
            checkers=args.checkers,
            tpslimit=args.tpslimit,
            bwlimit=args.bwlimit,
            forbidden_secrets=forbidden,
            credential_meta=meta,
        )
        probe_res = client.probe_token_refresh_and_roundtrip(
            scratch_dir,
            cleanup_remote=(not args.keep_remote_probe),
        )
        report.update(probe_res)
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        serialized = sanitize_rclone_output(json.dumps(report, indent=2, ensure_ascii=False) + "\n", forbidden)
        report_path.write_text(serialized, encoding="utf-8")
        print("GDRIVE_CACHE_PROBE_RESULT")
        print(serialized, end="", flush=True)
        return 0 if report.get("all_ok") else 2
    except Exception as exc:
        report["all_ok"] = False
        report["error"] = sanitize_rclone_output(f"{type(exc).__name__}: {exc}", forbidden)
        report["trace"] = sanitize_rclone_output(traceback.format_exc()[-2000:], forbidden)
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        serialized = sanitize_rclone_output(json.dumps(report, indent=2, ensure_ascii=False) + "\n", forbidden)
        report_path.write_text(serialized, encoding="utf-8")
        print("GDRIVE_CACHE_PROBE_ERROR")
        print(serialized, end="", flush=True)
        return 2
    finally:
        shutil.rmtree(auth_dir, ignore_errors=True)
        shutil.rmtree(scratch_dir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
