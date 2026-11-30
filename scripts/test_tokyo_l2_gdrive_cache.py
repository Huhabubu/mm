#!/usr/bin/env python3
"""Cross-platform unit and local integration tests for isolated Google Drive persistent cache."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import textwrap
import unittest

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))
sys.path.insert(0, str(REPO_ROOT / "kaggle"))
sys.path.insert(0, str(REPO_ROOT / "kaggle" / "tasks"))

import tokyo_l2_bt_cache as bt_cache  # noqa: E402
import tokyo_l2_gdrive_cache as gcache  # noqa: E402
import local_submit  # noqa: E402
import prepare_gdrive_cache_dataset as prep_ds  # noqa: E402

SAMPLE_SECRET_ACCESS = "ya29.FAKE_ACCESS_TOKEN_SECRET_999"
SAMPLE_SECRET_REFRESH = "1//0gFAKE_REFRESH_TOKEN_SECRET_888"
SAMPLE_CLIENT_ID = "1234567890-fakeclient.apps.googleusercontent.com"
SAMPLE_CLIENT_SECRET = "GOCSPX-FAKE_CLIENT_SECRET_777"


def _sample_cache_ini(
    *,
    scope: str = "drive.file",
    folder_id: str | None = gcache.DEFAULT_CACHE_FOLDER_ID,
    expiry: str = "2026-12-01T00:00:00.1234567+08:00",
) -> str:
    tok = json.dumps(
        {
            "access_token": SAMPLE_SECRET_ACCESS,
            "token_type": "Bearer",
            "refresh_token": SAMPLE_SECRET_REFRESH,
            "expiry": expiry,
        },
        separators=(",", ":"),
    )
    lines = [
        "[gdrive_cache]",
        "type = drive",
        f"client_id = {SAMPLE_CLIENT_ID}",
        f"client_secret = {SAMPLE_CLIENT_SECRET}",
        f"scope = {scope}",
    ]
    if folder_id is not None:
        lines.append(f"root_folder_id = {folder_id}")
    lines.append(f"token = {tok}")
    return "\n".join(lines) + "\n"


def _install_fake_rclone(
    bin_dir: Path,
    store_dir: Path,
    log_file: Path,
    *,
    show_folder_id: str | None = gcache.DEFAULT_CACHE_FOLDER_ID,
) -> Path:
    """Create a cross-platform executable Python stub imitating rclone."""
    py_script = textwrap.dedent(
        f"""\
        import hashlib, json, os, shutil, sys
        from pathlib import Path

        STORE = Path({str(store_dir)!r})
        LOG = Path({str(log_file)!r})

        argv = sys.argv[1:]
        with LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({{
                "argv": argv,
                "has_rclone_config_env": "RCLONE_CONFIG" in os.environ,
            }}) + "\\n")

        conf_path = None
        rest = []
        i = 0
        while i < len(argv):
            if argv[i] == "--config":
                conf_path = Path(argv[i + 1])
                i += 2
            else:
                rest.append(argv[i])
                i += 1

        cmd = rest[0]
        if cmd == "version":
            print("rclone v1.68.2-fake")
            sys.exit(0)

        if cmd == "config" and len(rest) >= 3 and rest[1] == "show":
            remote = rest[2]
            if remote == "gdrive_cache":
                sys.stdout.write({repr(_sample_cache_ini(folder_id=show_folder_id))})
                sys.exit(0)
            sys.exit(1)

        if conf_path is not None and conf_path.is_file():
            txt = conf_path.read_text(encoding="utf-8")
            lines = txt.splitlines()
            new_lines = []
            changed = False
            for ln in lines:
                if ln.strip().startswith("token = "):
                    tok = json.loads(ln.split("=", 1)[1].strip())
                    if str(tok.get("expiry", "")).startswith("2000-"):
                        if not tok.get("refresh_token"):
                            sys.stderr.write("missing refresh_token\\n")
                            sys.exit(1)
                        tok["access_token"] = "ya29.REFRESHED_TOKEN_LIVE_123456"
                        tok["expiry"] = "2099-01-01T00:00:00.1234567+00:00"
                        ln = "token = " + json.dumps(tok, separators=(",", ":"))
                        changed = True
                new_lines.append(ln)
            if changed:
                conf_path.write_text("\\n".join(new_lines) + "\\n", encoding="utf-8")

        def strip_flags(items):
            out = []
            j = 0
            val_flags = {{"--transfers", "--checkers", "--tpslimit", "--bwlimit", "--max-depth",
                          "--retries", "--low-level-retries", "--retries-sleep"}}
            bool_flags = {{"--hash", "--files-only"}}
            while j < len(items):
                if items[j] in val_flags:
                    j += 2
                elif items[j] in bool_flags:
                    j += 1
                else:
                    out.append(items[j])
                    j += 1
            return out

        def remote_to_path(spec):
            assert spec.startswith("gdrive_cache:"), f"unexpected remote: {{spec}}"
            rel = spec.split(":", 1)[1].lstrip("/")
            return STORE / rel if rel else STORE

        pos = strip_flags(rest[1:])
        if cmd == "mkdir":
            remote_to_path(pos[0]).mkdir(parents=True, exist_ok=True)
            sys.exit(0)
        if cmd == "lsf":
            d = remote_to_path(pos[0])
            d.mkdir(parents=True, exist_ok=True)
            for child in sorted(d.iterdir()):
                print(child.name + ("/" if child.is_dir() else ""))
            sys.exit(0)
        if cmd == "copyto":
            src, dst = pos[0], pos[1]
            if src.startswith("gdrive_cache:"):
                s = remote_to_path(src)
                if not s.is_file():
                    sys.stderr.write("object not found\\n")
                    sys.exit(3)
                d = Path(dst)
                d.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(s, d)
            else:
                s = Path(src)
                d = remote_to_path(dst)
                d.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(s, d)
            sys.exit(0)
        if cmd == "lsjson":
            d = remote_to_path(pos[0])
            if not d.is_dir():
                sys.exit(3)
            out = []
            for child in sorted(d.iterdir()):
                if child.is_file():
                    b = child.read_bytes()
                    out.append({{
                        "Name": child.name,
                        "Size": len(b),
                        "Hashes": {{"md5": hashlib.md5(b).hexdigest()}},
                    }})
            print(json.dumps(out))
            sys.exit(0)
        if cmd == "deletefile":
            p = remote_to_path(pos[0])
            if not p.is_file():
                sys.exit(3)
            p.unlink()
            sys.exit(0)
        sys.stderr.write(f"unsupported fake rclone cmd: {{cmd}}\\n")
        sys.exit(2)
        """
    )
    py_path = bin_dir / "fake_rclone_impl.py"
    py_path.write_text(py_script, encoding="utf-8")
    if os.name == "nt":
        wrapper = bin_dir / "fake_rclone.cmd"
        wrapper.write_text(f'@echo off\r\n"{sys.executable}" "{py_path}" %*\r\n', encoding="utf-8")
        return wrapper
    exe = bin_dir / "rclone"
    exe.write_text(f"#!{sys.executable}\n" + py_script, encoding="utf-8")
    exe.chmod(exe.stat().st_mode | stat.S_IXUSR)
    return exe


class TestTokyoL2GDriveCache(unittest.TestCase):
    def test_validate_cache_section_rejects_other_remotes_wrong_scope_and_supports_injection(self) -> None:
        ini, meta, forbidden = gcache.extract_and_validate_cache_section(_sample_cache_ini())
        self.assertIn("[gdrive_cache]", ini)
        self.assertTrue(meta["single_section_verified"])
        self.assertEqual(meta["scope"], "drive.file")
        self.assertEqual(meta["root_folder_id"], gcache.DEFAULT_CACHE_FOLDER_ID)
        self.assertFalse(meta["root_folder_id_injected"])
        self.assertIn(SAMPLE_SECRET_REFRESH, forbidden)
        self.assertNotIn(SAMPLE_SECRET_REFRESH, json.dumps(meta))
        self.assertNotIn(SAMPLE_CLIENT_SECRET, json.dumps(meta))

        # Without root_folder_id: rejected when inject_folder_id=None (Kaggle fail-closed)
        no_folder_ini = _sample_cache_ini(folder_id=None)
        with self.assertRaises(ValueError):
            gcache.extract_and_validate_cache_section(no_folder_ini, inject_folder_id=None)

        # Without root_folder_id: injected cleanly when inject_folder_id is given (local extraction)
        inj_ini, inj_meta, _ = gcache.extract_and_validate_cache_section(
            no_folder_ini,
            expected_folder_id=gcache.DEFAULT_CACHE_FOLDER_ID,
            inject_folder_id=gcache.DEFAULT_CACHE_FOLDER_ID,
        )
        self.assertIn(f"root_folder_id = {gcache.DEFAULT_CACHE_FOLDER_ID}", inj_ini)
        self.assertTrue(inj_meta["root_folder_id_injected"])

        # Must reject config containing gdrive_main
        with_main = "[gdrive_main]\ntype = drive\nscope = drive\n\n" + _sample_cache_ini()
        with self.assertRaises(ValueError):
            gcache.extract_and_validate_cache_section(with_main)

        # Must reject wrong scope
        with self.assertRaises(ValueError):
            gcache.extract_and_validate_cache_section(_sample_cache_ini(scope="drive"))

        # Must reject wrong folder ID even when inject_folder_id is set
        with self.assertRaises(ValueError):
            gcache.extract_and_validate_cache_section(
                _sample_cache_ini(folder_id="WRONG_FOLDER_ID"),
                expected_folder_id=gcache.DEFAULT_CACHE_FOLDER_ID,
                inject_folder_id=gcache.DEFAULT_CACHE_FOLDER_ID,
            )

    def test_parse_iso_utc_handles_go_rfc3339_nano(self) -> None:
        dt = gcache._parse_iso_utc("2026-11-30T23:30:45.3891267+08:00")
        self.assertIsNotNone(dt)
        self.assertEqual(dt.year, 2026)
        self.assertEqual(dt.hour, 15)
        self.assertEqual(dt.microsecond, 389126)

    def test_probe_token_refresh_roundtrip_and_redaction(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ds_dir = root / "input" / "tokyo-l2-gdrive-cache-cred"
            ds_dir.mkdir(parents=True)
            (ds_dir / gcache.CACHE_CONF_FILENAME).write_text(_sample_cache_ini(), encoding="utf-8")

            store = root / "remote_store"
            log_file = root / "rclone_calls.jsonl"
            fake_rclone = _install_fake_rclone(root, store, log_file)

            auth_dir = root / "auth"
            conf_path, meta, forbidden, _ = gcache.stage_writable_cache_config(
                input_root=root / "input",
                auth_dir=auth_dir,
            )
            client = gcache.GDriveCacheClient(
                conf_path,
                rclone_bin=str(fake_rclone),
                forbidden_secrets=forbidden,
                credential_meta=meta,
            )

            old_env = os.environ.get("RCLONE_CONFIG")
            os.environ["RCLONE_CONFIG"] = "/tmp/fake_qa_readonly.conf"
            try:
                res = client.probe_token_refresh_and_roundtrip(root / "work", cleanup_remote=True)
            finally:
                if old_env is None:
                    os.environ.pop("RCLONE_CONFIG", None)
                else:
                    os.environ["RCLONE_CONFIG"] = old_env

            self.assertTrue(res["all_ok"], res)
            self.assertTrue(res["token_refresh_test"]["ok"])
            self.assertTrue(res["token_refresh_test"]["access_token_changed"])
            self.assertTrue(res["token_refresh_test"]["expiry_refreshed_to_future"])
            self.assertTrue(res["upload_test"]["ok"])
            self.assertTrue(res["upload_test"]["md5_match"])
            self.assertTrue(res["download_verify"]["ok"])
            self.assertTrue(res["download_verify"]["content_exact_match"])
            self.assertTrue(res["remote_cleanup"]["ok"])

            serialized = json.dumps(res)
            for secret in (SAMPLE_SECRET_ACCESS, SAMPLE_SECRET_REFRESH, SAMPLE_CLIENT_SECRET, SAMPLE_CLIENT_ID):
                self.assertNotIn(secret, serialized)

            calls = [json.loads(ln) for ln in log_file.read_text(encoding="utf-8").splitlines()]
            self.assertTrue(all(not c["has_rclone_config_env"] for c in calls))
            upload_calls = [c["argv"] for c in calls if "copyto" in c["argv"] and c["argv"][-1].startswith("gdrive_cache:")]
            self.assertEqual(len(upload_calls), 1)
            for flag_pair in (("--transfers", "1"), ("--checkers", "2"), ("--tpslimit", "2"), ("--bwlimit", "10M")):
                idx = upload_calls[0].index(flag_pair[0])
                self.assertEqual(upload_calls[0][idx + 1], flag_pair[1])

    def test_npz_cache_upload_atomic_order_verify_reuse_and_corruption_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            conf_src = root / gcache.CACHE_CONF_FILENAME
            conf_src.write_text(_sample_cache_ini(), encoding="utf-8")
            store = root / "remote_store"
            log_file = root / "rclone_calls.jsonl"
            fake_rclone = _install_fake_rclone(root, store, log_file)

            conf_path, meta, forbidden, _ = gcache.stage_writable_cache_config(
                explicit_conf=conf_src,
                auth_dir=root / "auth",
            )
            client = gcache.GDriveCacheClient(
                conf_path,
                rclone_bin=str(fake_rclone),
                forbidden_secrets=forbidden,
                credential_meta=meta,
            )

            local_conv = root / "local_conv"
            local_conv.mkdir()
            arts_spec = []
            for kind, fname, payload in (
                ("binance_bbo", "binance_bbo_btc.npz", b"NPZ_BINANCE_BBO_DATA_001"),
                ("follower_l2_hbt", "gate_btc_l2_hbt.npz", b"NPZ_GATE_L2_HBT_DATA_002"),
                ("follower_l1_bbo", "gate_btc_l1_bbo.npz", b"NPZ_GATE_L1_BBO_DATA_003"),
            ):
                p = local_conv / fname
                p.write_bytes(payload)
                arts_spec.append({"kind": kind, "path": fname, "rows": 100, "sha256": hashlib.sha256(payload).hexdigest()})
            stream_report = {"status": "ok", "artifacts": arts_spec}
            (local_conv / "stream_report.json").write_text(json.dumps(stream_report, indent=2), encoding="utf-8")

            kw = dict(
                signal_exchange="binance_futures",
                making_exchange="gate_futures",
                base_symbol="BTC",
                date_utc="2026-11-23",
                source_sha256="a" * 64,
                converter_sha256="b" * 64,
                converter_version="stream_convert_v3",
                contract_spec_sha256="c" * 64,
            )
            manifest = bt_cache.write_cache_manifest(local_conv, stream_report=stream_report, **kw)

            up_res = client.upload_and_verify_cache_dir(local_conv, manifest=manifest)
            self.assertTrue(up_res["uploaded"])
            self.assertTrue(up_res["verified"])
            self.assertTrue(up_res["manifest_roundtrip_sha256_verified"])

            calls = [json.loads(ln)["argv"] for ln in log_file.read_text(encoding="utf-8").splitlines()]
            up_targets = [c[-1] for c in calls if "copyto" in c and c[-1].startswith("gdrive_cache:")]
            self.assertTrue(up_targets[-1].endswith("/cache_manifest.json"), up_targets)

            fetch_dir = root / "fetched_clean"
            ok, reason, fetched_man, stats = client.try_fetch_verified_cache(fetch_dir, **kw)
            self.assertTrue(ok, reason)
            self.assertEqual(reason, "remote_cache_hit_verified")
            self.assertEqual(fetched_man["cache_key"], manifest["cache_key"])
            self.assertEqual(len(stats["files_downloaded"]), 4)

            corrupted_remote = store / up_res["remote_dir"] / "gate_btc_l2_hbt.npz"
            corrupted_remote.write_bytes(b"TAMPERED_BYTES")
            fetch_dir2 = root / "fetched_corrupt"
            ok2, reason2, man2, _ = client.try_fetch_verified_cache(fetch_dir2, **kw)
            self.assertFalse(ok2)
            self.assertIn("corrupted_artifact_sha256", reason2)
            self.assertIsNone(man2)
            self.assertFalse(fetch_dir2.exists())

    def test_prepare_dataset_dry_run_injects_folder_and_excludes_secrets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_rclone = _install_fake_rclone(root, root / "store", root / "calls.jsonl", show_folder_id=None)
            proc = subprocess.run(
                [sys.executable, str(REPO_ROOT / "scripts" / "prepare_gdrive_cache_dataset.py"), "--rclone", str(fake_rclone)],
                capture_output=True,
                text=True,
                check=True,
            )
            data = json.loads(proc.stdout)
            self.assertTrue(data["extracted"])
            self.assertTrue(data["only_gdrive_cache_included"])
            self.assertTrue(data["gdrive_main_excluded"])
            self.assertEqual(data["metadata"]["scope"], "drive.file")
            self.assertEqual(data["metadata"]["root_folder_id"], gcache.DEFAULT_CACHE_FOLDER_ID)
            self.assertTrue(data["metadata"]["root_folder_id_injected"])
            for secret in (SAMPLE_SECRET_ACCESS, SAMPLE_SECRET_REFRESH, SAMPLE_CLIENT_SECRET, SAMPLE_CLIENT_ID):
                self.assertNotIn(secret, proc.stdout)

    def test_launcher_bundles_all_jobs_with_both_private_datasets(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            col_dir = root / "collector"
            (col_dir / "collector" / "python").mkdir(parents=True)
            (col_dir / "collector" / "specs").mkdir(parents=True)
            (col_dir / "collector" / "python" / "dummy.py").write_text("# dummy\n", encoding="utf-8")
            (col_dir / "collector" / "specs" / "dummy.json").write_text("{}\n", encoding="utf-8")

            for job_file in (
                "kaggle/job_gdrive_cache_probe.json",
                "kaggle/job_convert_and_cache.example.json",
                "kaggle/job.json",
            ):
                nb_dir = root / f"nb_{Path(job_file).stem}"
                nb_dir.mkdir()
                (nb_dir / "kernel-metadata.json").write_text(
                    json.dumps({"id": "owner/tokyo-l2-glft", "code_file": "tokyo-l2-glft.ipynb", "is_private": True}),
                    encoding="utf-8",
                )
                subprocess.run(
                    [
                        sys.executable,
                        str(REPO_ROOT / "kaggle" / "launcher.py"),
                        "--job", str(REPO_ROOT / job_file),
                        "--nb-dir", str(nb_dir),
                        "--repo", str(REPO_ROOT),
                        "--collector", str(col_dir),
                        "--git-sha", "0" * 40,
                        "--collector-sha", "1" * 40,
                        "--cred-dataset", "owner/tokyo-l2-gdrive-cred",
                        "--cache-cred-dataset", "owner/tokyo-l2-gdrive-cache-cred",
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                meta = json.loads((nb_dir / "kernel-metadata.json").read_text(encoding="utf-8"))
                self.assertEqual(
                    meta["dataset_sources"],
                    ["owner/tokyo-l2-gdrive-cred", "owner/tokyo-l2-gdrive-cache-cred"],
                )

    def test_local_submit_selected_dates_override(self) -> None:
        d1 = local_submit.selected_dates(REPO_ROOT, {"args": ["--config", "configs/tokyo_l2_20261123_gate_btc.json"]})
        self.assertEqual(d1, ["2026-11-23"])
        d2 = local_submit.selected_dates(
            REPO_ROOT,
            {"args": ["--config", "configs/tokyo_l2_20261123_gate_btc.json", "--dates", "2026-11-24", "2026-11-25"]},
        )
        self.assertEqual(d2, ["2026-11-24", "2026-11-25"])

    def test_gdrive_cache_probe_cli_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ds_dir = root / "input" / "tokyo-l2-gdrive-cache-cred"
            ds_dir.mkdir(parents=True)
            (ds_dir / gcache.CACHE_CONF_FILENAME).write_text(_sample_cache_ini(), encoding="utf-8")
            fake_rclone = _install_fake_rclone(root, root / "remote_store", root / "calls.jsonl")
            out_dir = root / "out"
            proc = subprocess.run(
                [
                    sys.executable,
                    str(REPO_ROOT / "kaggle" / "tasks" / "gdrive_cache_probe.py"),
                    "--input-root", str(root / "input"),
                    "--rclone-bin", str(fake_rclone),
                    "--out-dir", str(out_dir),
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            rep_file = out_dir / "gdrive_cache_probe_report.json"
            self.assertTrue(rep_file.is_file())
            rep = json.loads(rep_file.read_text(encoding="utf-8"))
            self.assertTrue(rep["all_ok"])
            self.assertFalse(rep["backtest_executed"])
            self.assertFalse(rep["readonly_raw_config_touched"])
            self.assertFalse(rep["gdrive_main_touched"])
            self.assertTrue(rep["token_refresh_test"]["ok"])
            self.assertTrue(rep["upload_test"]["ok"])
            self.assertTrue(rep["download_verify"]["ok"])
            for secret in (SAMPLE_SECRET_ACCESS, SAMPLE_SECRET_REFRESH, SAMPLE_CLIENT_SECRET, SAMPLE_CLIENT_ID):
                self.assertNotIn(secret, proc.stdout)
                self.assertNotIn(secret, rep_file.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
