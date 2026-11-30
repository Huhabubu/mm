#!/usr/bin/env python3
"""Focused unit tests for kaggle/tasks/gdrive_cache_write_test.py."""
from __future__ import annotations

import hashlib
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import urllib.error

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "kaggle" / "tasks"))

import gdrive_cache_write_test as mod  # noqa: E402


def _make_ephemeral_rsa_pem() -> str:
    try:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import rsa

        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        return key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode("ascii")
    except ImportError:
        out = subprocess.check_output(
            ["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt", "rsa_keygen_bits:2048"],
            stderr=subprocess.DEVNULL,
        )
        return out.decode("ascii")


class _FakeResponse:
    def __init__(self, status: int, body: bytes, headers: dict[str, str] | None = None):
        self.status = status
        self._body = body
        self.headers = headers or {"Content-Type": "application/json"}

    def read(self) -> bytes:
        return self._body

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def _http_error(url: str, status: int, body: bytes) -> urllib.error.HTTPError:
    return urllib.error.HTTPError(
        url=url,
        code=status,
        msg="Error",
        hdrs={"Content-Type": "application/json"},
        fp=io.BytesIO(body),
    )


class TestGDriveCacheWriteTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.test_pem = _make_ephemeral_rsa_pem()

    def _make_dataset_dir(self, tmp: Path) -> tuple[Path, dict]:
        ds = tmp / "tokyo-l2-gdrive-cred"
        ds.mkdir(parents=True, exist_ok=True)
        sa = {
            "type": "service_account",
            "project_id": "demo-project",
            "private_key_id": "fake-key-id-999999",
            "private_key": self.test_pem,
            "client_email": "tokyo-l2-backtest@demo-project.iam.gserviceaccount.com",
            "client_id": "123456789012345678901",
            "token_uri": "https://oauth2.googleapis.com/token",
        }
        (ds / "tokyo_l2_gdrive_sa.json").write_text(json.dumps(sa), encoding="utf-8")
        # Raw read-only folder ID file exists alongside SA JSON and must NEVER be read or leaked.
        (ds / "tokyo_l2_gdrive_folder_id.txt").write_text("SECRET_RAW_DATA_FOLDER_ID_DO_NOT_READ", encoding="utf-8")
        return tmp, sa

    def test_upload_and_download_verify_success(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            input_root, sa = self._make_dataset_dir(Path(td))
            uploaded_store: dict[str, bytes] = {}
            fake_token = "ya29.fake_access_token_value_123456789"

            def fake_opener(req, timeout):
                url = req.full_url
                if url == "https://oauth2.googleapis.com/token":
                    return _FakeResponse(
                        200,
                        json.dumps({"access_token": fake_token, "token_type": "Bearer", "expires_in": 3600}).encode(),
                    )
                assert req.get_header("Authorization") == f"Bearer {fake_token}"
                if "/drive/v3/about" in url:
                    return _FakeResponse(
                        200,
                        json.dumps({"storageQuota": {"limit": "0", "usage": "0"}, "user": {"kind": "drive#user", "me": True}}).encode(),
                    )
                if "/drive/v3/files/1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd?" in url:
                    return _FakeResponse(
                        200,
                        json.dumps(
                            {
                                "id": "1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
                                "name": "cache_test",
                                "mimeType": "application/vnd.google-apps.folder",
                                "driveId": "0AM_SHARED_DRIVE_ID",
                                "shared": True,
                                "trashed": False,
                                "capabilities": {"canAddChildren": True, "canEdit": True},
                                "owners": [],
                            }
                        ).encode(),
                    )
                if "/upload/drive/v3/files?" in url and req.get_method() == "POST":
                    body = req.data
                    # Extract second multipart part (the TXT payload)
                    ct = req.get_header("Content-type")
                    boundary = ct.split("boundary=")[1].encode("ascii")
                    parts = body.split(b"--" + boundary)
                    txt_part = parts[2].split(b"\r\n\r\n", 1)[1]
                    if txt_part.endswith(b"\r\n"):
                        txt_part = txt_part[:-2]
                    uploaded_store["file_abc"] = txt_part
                    return _FakeResponse(
                        200,
                        json.dumps(
                            {
                                "id": "file_abc",
                                "name": "probe.txt",
                                "mimeType": "text/plain",
                                "size": str(len(txt_part)),
                                "md5Checksum": hashlib.md5(txt_part).hexdigest(),
                                "parents": ["1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd"],
                                "driveId": "0AM_SHARED_DRIVE_ID",
                            }
                        ).encode(),
                    )
                if "/drive/v3/files/file_abc?" in url and "alt=media" in url:
                    return _FakeResponse(200, uploaded_store["file_abc"], {"Content-Type": "text/plain"})
                raise AssertionError(f"unexpected url: {url}")

            report = mod.run_probe(
                folder_id="1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
                input_root=input_root,
                opener=fake_opener,
            )
            serialized = json.dumps(report)
            self.assertTrue(report["credential"]["sa_email_prefix_matches_tokyo_l2_backtest"])
            self.assertFalse(report["credential"]["raw_folder_id_file_read"])
            self.assertTrue(report["upload_test"]["ok"])
            self.assertEqual(report["upload_test"]["http_status"], 200)
            self.assertTrue(report["download_verify"]["ok"])
            self.assertEqual(report["download_verify"]["http_status"], 200)
            self.assertTrue(report["download_verify"]["content_exact_match"])
            self.assertTrue(report["download_verify"]["md5_matches_drive_metadata"])
            self.assertFalse(report["verdict"]["storage_quota_exceeded"])
            # Ensure zero credentials or raw folder ID appear anywhere in serialized output
            self.assertNotIn(sa["client_email"], serialized)
            self.assertNotIn(sa["private_key_id"], serialized)
            self.assertNotIn("BEGIN PRIVATE KEY", serialized)
            self.assertNotIn(fake_token, serialized)
            self.assertNotIn("SECRET_RAW_DATA_FOLDER_ID_DO_NOT_READ", serialized)

    def test_storage_quota_exceeded_403_detected_and_redacted(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            input_root, sa = self._make_dataset_dir(Path(td))
            fake_token = "ya29.fake_access_token_value_987654321"

            def fake_opener(req, timeout):
                url = req.full_url
                if url == "https://oauth2.googleapis.com/token":
                    return _FakeResponse(
                        200,
                        json.dumps({"access_token": fake_token, "token_type": "Bearer", "expires_in": 3600}).encode(),
                    )
                if "/drive/v3/about" in url:
                    return _FakeResponse(200, json.dumps({"storageQuota": {"limit": "0", "usage": "0"}}).encode())
                if "/drive/v3/files/1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd?" in url:
                    return _FakeResponse(
                        200,
                        json.dumps(
                            {
                                "id": "1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
                                "name": "cache_test",
                                "mimeType": "application/vnd.google-apps.folder",
                                "shared": True,
                                "trashed": False,
                                "capabilities": {"canAddChildren": True, "canEdit": True},
                            }
                        ).encode(),
                    )
                if "/upload/drive/v3/files?" in url:
                    err_payload = {
                        "error": {
                            "code": 403,
                            "message": (
                                "Service Accounts do not have storage quota for "
                                f"{sa['client_email']}. Leverage shared drives."
                            ),
                            "errors": [
                                {
                                    "domain": "global",
                                    "reason": "storageQuotaExceeded",
                                    "message": "Service Accounts do not have storage quota.",
                                }
                            ],
                        }
                    }
                    raise _http_error(url, 403, json.dumps(err_payload).encode())
                raise AssertionError(f"unexpected url: {url}")

            report = mod.run_probe(
                folder_id="1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
                input_root=input_root,
                opener=fake_opener,
            )
            serialized = json.dumps(report)
            self.assertFalse(report["upload_test"]["ok"])
            self.assertEqual(report["upload_test"]["http_status"], 403)
            self.assertTrue(report["upload_test"]["storage_quota_exceeded"])
            self.assertEqual(report["upload_test"]["error_reasons"], ["storageQuotaExceeded"])
            self.assertTrue(report["download_verify"]["skipped"])
            self.assertTrue(report["verdict"]["storage_quota_exceeded"])
            self.assertEqual(report["verdict"]["upload_http_status"], 403)
            self.assertFalse(report["folder_metadata"]["in_shared_drive"])
            # Email echoed in Google's error message must be redacted
            self.assertNotIn(sa["client_email"], serialized)
            self.assertNotIn(fake_token, serialized)

    def test_non_quota_403_error(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            input_root, _ = self._make_dataset_dir(Path(td))
            fake_token = "ya29.fake_access_token_value_nonquota"

            def fake_opener(req, timeout):
                url = req.full_url
                if url == "https://oauth2.googleapis.com/token":
                    return _FakeResponse(
                        200,
                        json.dumps({"access_token": fake_token, "token_type": "Bearer", "expires_in": 3600}).encode(),
                    )
                if "/drive/v3/about" in url:
                    return _FakeResponse(200, json.dumps({"storageQuota": {}}).encode())
                if "/drive/v3/files/1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd?" in url:
                    raise _http_error(
                        url,
                        404,
                        json.dumps(
                            {
                                "error": {
                                    "code": 404,
                                    "message": "File not found",
                                    "errors": [{"domain": "global", "reason": "notFound", "message": "File not found"}],
                                }
                            }
                        ).encode(),
                    )
                if "/upload/drive/v3/files?" in url:
                    raise _http_error(
                        url,
                        403,
                        json.dumps(
                            {
                                "error": {
                                    "code": 403,
                                    "message": "Insufficient permissions for this file.",
                                    "errors": [
                                        {
                                            "domain": "global",
                                            "reason": "insufficientFilePermissions",
                                            "message": "Insufficient permissions for this file.",
                                        }
                                    ],
                                }
                            }
                        ).encode(),
                    )
                raise AssertionError(f"unexpected url: {url}")

            report = mod.run_probe(
                folder_id="1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd",
                input_root=input_root,
                opener=fake_opener,
            )
            self.assertFalse(report["folder_metadata"]["ok"])
            self.assertEqual(report["folder_metadata"]["http_status"], 404)
            self.assertFalse(report["upload_test"]["ok"])
            self.assertEqual(report["upload_test"]["http_status"], 403)
            self.assertFalse(report["verdict"]["storage_quota_exceeded"])
            self.assertEqual(report["verdict"]["error_reasons"], ["insufficientFilePermissions"])


if __name__ == "__main__":
    unittest.main()
