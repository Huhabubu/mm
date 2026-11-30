#!/usr/bin/env python3
"""Unit tests for scripts/kaggle_dispatch_helper.py."""
from __future__ import annotations

import json
from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts import kaggle_dispatch_helper as kdh


class TestKaggleDispatchHelper(unittest.TestCase):
    def _make_repo(self, root: Path, task: str = "kaggle/tasks/convert_and_cache.py") -> Path:
        (root / "kaggle").mkdir(parents=True, exist_ok=True)
        job_path = root / "kaggle" / "test_job.json"
        job_path.write_text(json.dumps({"task": task, "args": [], "files": []}), encoding="utf-8")
        return job_path

    def test_parse_kaggle_status(self) -> None:
        self.assertEqual(kdh.parse_kaggle_status('asgx1224/tokyo-l2-glft has status "KernelWorkerStatus.RUNNING"'), "running")
        self.assertEqual(kdh.parse_kaggle_status('asgx1224/tokyo-l2-glft has status "KernelWorkerStatus.QUEUED"'), "queued")
        self.assertEqual(kdh.parse_kaggle_status('asgx1224/tokyo-l2-glft has status "KernelWorkerStatus.COMPLETE"'), "complete")
        self.assertEqual(kdh.parse_kaggle_status('asgx1224/tokyo-l2-glft has status "KernelWorkerStatus.ERROR"'), "error")
        self.assertEqual(kdh.parse_kaggle_status('asgx1224/tokyo-l2-glft has status "KernelWorkerStatus.CANCEL_ACKNOWLEDGED"'), "cancelled")

    def test_validate_blocks_backtest_task(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root, task="kaggle/tasks/unified_backtest.py")
            cfg = {
                "dispatch_id": "bad-01",
                "action": "submit",
                "notebook": kdh.EXPECTED_NOTEBOOK,
                "job_file": "kaggle/test_job.json",
            }
            with self.assertRaisesRegex(ValueError, "not allowed"):
                kdh.validate_dispatch_config(cfg, root)

    def test_validate_allows_audit_and_cache_tasks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for task in ("kaggle/tasks/raw_data_audit.py", "kaggle/tasks/convert_and_cache.py", "kaggle/tasks/gdrive_cache_probe.py"):
                self._make_repo(root, task=task)
                cfg = {
                    "dispatch_id": "ok-01",
                    "action": "submit",
                    "notebook": kdh.EXPECTED_NOTEBOOK,
                    "job_file": "kaggle/test_job.json",
                }
                v = kdh.validate_dispatch_config(cfg, root)
                self.assertEqual(v["job_task"], task)

    def test_submit_refuses_when_running(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_repo(root)
            dpath = root / "kaggle" / "dispatch.json"
            dpath.write_text(json.dumps({
                "dispatch_id": "sub-01",
                "action": "submit",
                "notebook": kdh.EXPECTED_NOTEBOOK,
                "job_file": "kaggle/test_job.json",
            }), encoding="utf-8")
            called = []

            def fake_runner(*args, **kwargs):
                called.append(args)
                return subprocess.CompletedProcess(args[0], 0, "", "")

            with self.assertRaisesRegex(RuntimeError, "already running"):
                kdh.execute_dispatch(
                    dpath,
                    repo_root=root,
                    out_dir=root / "out",
                    nb_dir=root / "nb",
                    status_fn=lambda nb: ("running", "RUNNING"),
                    runner=fake_runner,
                )
            self.assertEqual(called, [])

    def test_status_and_fetch_polls_and_fetches_without_submit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "kaggle").mkdir(parents=True, exist_ok=True)
            dpath = root / "kaggle" / "dispatch.json"
            dpath.write_text(json.dumps({
                "dispatch_id": "v17-fetch",
                "action": "status_and_fetch",
                "notebook": kdh.EXPECTED_NOTEBOOK,
                "wait_if_running": True,
                "wait_timeout_minutes": 10,
                "poll_interval_seconds": 5,
            }), encoding="utf-8")
            states = iter([("running", "RUNNING"), ("complete", "COMPLETE")])
            cmds = []

            def fake_status(nb: str):
                return next(states)

            def fake_runner(cmd, **kwargs):
                cmds.append(cmd)
                out_p = Path(cmd[cmd.index("-p") + 1])
                (out_p / "job_status.json").write_text('{"returncode": 0}\n', encoding="utf-8")
                return subprocess.CompletedProcess(cmd, 0, "downloaded", "")

            res = kdh.execute_dispatch(
                dpath,
                repo_root=root,
                out_dir=root / "out",
                nb_dir=root / "nb",
                status_fn=fake_status,
                runner=fake_runner,
                sleep_fn=lambda _: None,
            )
            self.assertFalse(res["submitted"])
            self.assertTrue(res["fetched"])
            self.assertEqual(res["final_state"], "complete")
            self.assertEqual(len(cmds), 1)
            self.assertEqual(cmds[0][:3], ["kaggle", "kernels", "output"])

    def test_secret_scanner_catches_leaks_and_allows_safe_reports(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            d = Path(tmp)
            # Safe report with boolean flags like has_access_token
            (d / "safe.json").write_text(json.dumps({
                "has_access_token": True,
                "has_refresh_token": True,
                "has_client_secret": True,
                "root_folder_id": "1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
            }), encoding="utf-8")
            self.assertEqual(kdh.scan_outputs_for_secrets(d, forbidden_literals=["SECRET_RAW_FOLDER_999"]), [])

            # Leak cases
            (d / "leak1.txt").write_text("token: ya29.a0AfH6SM_fake_token_value", encoding="utf-8")
            (d / "leak2.json").write_text('{"refresh_token": "1//0gFakeRefresh"}', encoding="utf-8")
            (d / "bad.npz").write_bytes(b"npz")
            (d / "raw_id.log").write_text("folder=SECRET_RAW_FOLDER_999", encoding="utf-8")
            violations = kdh.scan_outputs_for_secrets(d, forbidden_literals=["SECRET_RAW_FOLDER_999"])
            self.assertTrue(any("google_access_token" in v for v in violations))
            self.assertTrue(any("google_refresh_token" in v for v in violations))
            self.assertTrue(any("forbidden_extension:bad.npz" in v for v in violations))
            self.assertTrue(any("forbidden_literal_0:raw_id.log" in v for v in violations))


if __name__ == "__main__":
    unittest.main()
