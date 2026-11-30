#!/usr/bin/env python3
"""Standalone Google Drive cache write-permission probe for Kaggle.

Reads ONLY `tokyo_l2_gdrive_sa.json` from the existing private Kaggle credential
dataset mounted under `/kaggle/input` (never reads `tokyo_l2_gdrive_folder_id.txt`
and never touches any existing read-only raw-data rclone config).

Establishes an independent Google Drive API v3 read-write OAuth2 connection
(`https://www.googleapis.com/auth/drive`), inspects target folder metadata and
service-account storage quota, attempts to upload one small test `.txt` file to
the target folder, downloads it back to verify byte-for-byte content equality,
and reports exact HTTP status codes and error reasons (specifically checking for
`storageQuotaExceeded`).

Never prints or writes service account credentials, private keys, client emails,
or OAuth access tokens.
"""
from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import traceback
from typing import Any, Callable
import urllib.error
import urllib.parse
import urllib.request
import uuid

DRIVE_RW_SCOPE = "https://www.googleapis.com/auth/drive"
DEFAULT_TOKEN_URI = "https://oauth2.googleapis.com/token"
SA_FILENAME = "tokyo_l2_gdrive_sa.json"
DEFAULT_WORK_DIR = Path("/kaggle/working")
DEFAULT_INPUT_ROOT = Path("/kaggle/input")
DEFAULT_HTTP_TIMEOUT_S = 60

_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9._\-+/=]+", re.IGNORECASE)
_YA29_RE = re.compile(r"\bya29\.[A-Za-z0-9._\-]+")
_PEM_RE = re.compile(
    r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----",
    re.DOTALL,
)


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def sanitize_text(text: str, forbidden_values: list[str] | None = None) -> str:
    """Scrub credentials, tokens, private keys, and email addresses from text."""
    out = str(text or "")
    for secret in forbidden_values or ():
        if secret and len(secret) >= 6:
            out = out.replace(secret, "[REDACTED]")
    out = _PEM_RE.sub("[REDACTED_PRIVATE_KEY]", out)
    out = _BEARER_RE.sub(r"\1[REDACTED_TOKEN]", out)
    out = _YA29_RE.sub("[REDACTED_ACCESS_TOKEN]", out)
    out = _EMAIL_RE.sub("[REDACTED_EMAIL]", out)
    return out


def sanitize_obj(obj: Any, forbidden_values: list[str] | None = None) -> Any:
    if isinstance(obj, str):
        return sanitize_text(obj, forbidden_values)
    if isinstance(obj, list):
        return [sanitize_obj(x, forbidden_values) for x in obj]
    if isinstance(obj, dict):
        return {str(k): sanitize_obj(v, forbidden_values) for k, v in obj.items()}
    return obj


def _assert_no_leaks(serialized: str, forbidden_values: list[str]) -> None:
    if "BEGIN PRIVATE KEY" in serialized or "BEGIN RSA PRIVATE KEY" in serialized or '"private_key"' in serialized:
        raise RuntimeError("refusing to write report: private key material detected")
    for secret in forbidden_values:
        if secret and len(secret) >= 6 and secret in serialized:
            raise RuntimeError("refusing to write report: credential string detected in output")


def find_service_account_json(input_root: Path = DEFAULT_INPUT_ROOT, sa_path: Path | None = None) -> tuple[Path, str]:
    """Locate `tokyo_l2_gdrive_sa.json` without touching any other credential file."""
    if sa_path is not None:
        p = Path(sa_path)
        if not p.is_file():
            raise FileNotFoundError(f"explicit service account file not found: {p.name}")
        return p, "explicit_path"
    root = Path(input_root)
    if not root.is_dir():
        raise FileNotFoundError(f"Kaggle input directory not present: {root}")
    hits = sorted(p for p in root.rglob(SA_FILENAME) if p.is_file())
    if not hits:
        mounted = sorted(p.name for p in root.iterdir())[:20]
        raise FileNotFoundError(
            f"{SA_FILENAME} not found under {root}; mounted_dirs={mounted}"
        )
    return hits[0], "private_dataset"


def sign_rs256(signing_input: bytes, private_key_pem: str) -> tuple[bytes, str]:
    """Sign JWT bytes with RS256 using cryptography, google.auth, or openssl."""
    try:
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding

        key = serialization.load_pem_private_key(private_key_pem.encode("utf-8"), password=None)
        sig = key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        return sig, "cryptography"
    except ImportError:
        pass

    try:
        from google.auth.crypt import RSASigner

        signer = RSASigner.from_string(private_key_pem)
        return signer.sign(signing_input), "google_auth_crypt"
    except ImportError:
        pass

    tmp_dir = Path(tempfile.mkdtemp(prefix="tokyo_l2_jwt_"))
    old_umask = os.umask(0o077)
    try:
        key_file = tmp_dir / "key.pem"
        key_file.write_text(private_key_pem, encoding="utf-8")
        key_file.chmod(0o600)
        proc = subprocess.run(
            ["openssl", "dgst", "-sha256", "-sign", str(key_file)],
            input=signing_input,
            capture_output=True,
            timeout=30,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"openssl sign failed rc={proc.returncode}")
        return proc.stdout, "openssl"
    finally:
        os.umask(old_umask)
        try:
            for child in tmp_dir.iterdir():
                child.unlink(missing_ok=True)
            tmp_dir.rmdir()
        except Exception:
            pass


def build_service_account_jwt(sa: dict[str, Any], scope: str, now_s: int | None = None) -> tuple[str, str]:
    now = int(time.time() if now_s is None else now_s)
    token_uri = str(sa.get("token_uri") or DEFAULT_TOKEN_URI)
    header: dict[str, Any] = {"alg": "RS256", "typ": "JWT"}
    if sa.get("private_key_id"):
        header["kid"] = str(sa["private_key_id"])
    claims = {
        "iss": str(sa["client_email"]),
        "scope": scope,
        "aud": token_uri,
        "iat": now,
        "exp": now + 3600,
    }
    signing_input = (
        f"{_b64url(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url(json.dumps(claims, separators=(',', ':')).encode('utf-8'))}"
    ).encode("ascii")
    sig, method = sign_rs256(signing_input, str(sa["private_key"]))
    return f"{signing_input.decode('ascii')}.{_b64url(sig)}", method


def http_request(
    url: str,
    *,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    data: bytes | None = None,
    timeout_s: int = DEFAULT_HTTP_TIMEOUT_S,
    opener: Callable[[urllib.request.Request, int], Any] | None = None,
) -> tuple[int, dict[str, str], bytes]:
    """Perform an HTTP request and always return (status_code, headers, body_bytes)."""
    req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
    do_open = opener or (lambda r, t: urllib.request.urlopen(r, timeout=t))
    try:
        with do_open(req, timeout_s) as resp:
            status = int(getattr(resp, "status", None) or resp.getcode())
            resp_headers = {k.lower(): v for k, v in dict(resp.headers.items()).items()} if getattr(resp, "headers", None) else {}
            return status, resp_headers, resp.read()
    except urllib.error.HTTPError as exc:
        body = b""
        try:
            body = exc.read()
        except Exception:
            pass
        resp_headers = {k.lower(): v for k, v in dict(exc.headers.items()).items()} if getattr(exc, "headers", None) else {}
        return int(exc.code), resp_headers, body


def parse_google_api_error(
    http_status: int,
    body: bytes,
    forbidden_values: list[str] | None = None,
) -> dict[str, Any]:
    """Extract structured Google Drive API error fields and `storageQuotaExceeded` flag."""
    raw_text = body.decode("utf-8", "replace")
    parsed: Any = None
    try:
        parsed = json.loads(raw_text) if raw_text.strip() else None
    except Exception:
        parsed = None

    err_obj = parsed.get("error") if isinstance(parsed, dict) else None
    error_code = None
    error_status = None
    error_message = None
    error_reasons: list[str] = []
    error_domains: list[str] = []
    error_items: list[dict[str, Any]] = []

    if isinstance(err_obj, dict):
        error_code = err_obj.get("code")
        error_status = err_obj.get("status")
        error_message = err_obj.get("message")
        for item in err_obj.get("errors") or ():
            if isinstance(item, dict):
                r = item.get("reason")
                d = item.get("domain")
                if r:
                    error_reasons.append(str(r))
                if d:
                    error_domains.append(str(d))
                error_items.append(
                    {
                        k: item.get(k)
                        for k in ("domain", "reason", "message", "location", "locationType")
                        if item.get(k) is not None
                    }
                )
    elif isinstance(parsed, dict):
        error_status = parsed.get("error")
        error_message = parsed.get("error_description")

    storage_quota_exceeded = (
        any(r.lower() == "storagequotaexceeded" for r in error_reasons)
        or ("storagequotaexceeded" in raw_text.lower())
    )

    return sanitize_obj(
        {
            "http_status": int(http_status),
            "error_code": error_code,
            "error_status": error_status,
            "error_message": error_message,
            "error_reasons": error_reasons,
            "error_domains": error_domains,
            "error_items": error_items,
            "storage_quota_exceeded": bool(storage_quota_exceeded),
            "raw_body_excerpt": raw_text[:1500],
        },
        forbidden_values,
    )


def build_multipart_related_body(
    metadata: dict[str, Any],
    content: bytes,
    *,
    content_type: str = "text/plain; charset=UTF-8",
    boundary: str | None = None,
) -> tuple[bytes, str]:
    b = boundary or f"tokyo_l2_probe_{uuid.uuid4().hex}"
    meta_bytes = json.dumps(metadata, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    body = (
        f"--{b}\r\n"
        "Content-Type: application/json; charset=UTF-8\r\n"
        "\r\n"
    ).encode("ascii") + meta_bytes + (
        f"\r\n--{b}\r\n"
        f"Content-Type: {content_type}\r\n"
        "\r\n"
    ).encode("ascii") + content + f"\r\n--{b}--\r\n".encode("ascii")
    return body, b


def run_probe(
    *,
    folder_id: str,
    input_root: Path = DEFAULT_INPUT_ROOT,
    sa_path: Path | None = None,
    opener: Callable[[urllib.request.Request, int], Any] | None = None,
) -> dict[str, Any]:
    started_utc = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    report: dict[str, Any] = {
        "probe": "tokyo_l2_gdrive_cache_write_test",
        "started_utc": started_utc,
        "target_folder_id": folder_id,
        "scope_requested": DRIVE_RW_SCOPE,
        "readonly_raw_config_modified": False,
        "backtest_executed": False,
        "other_data_uploaded": False,
    }
    forbidden: list[str] = []

    # Step 1: Load ONLY tokyo_l2_gdrive_sa.json from private dataset
    cred_file, cred_source = find_service_account_json(input_root=input_root, sa_path=sa_path)
    sa = json.loads(cred_file.read_text(encoding="utf-8"))
    for k in ("private_key", "private_key_id", "client_email", "client_id"):
        v = sa.get(k)
        if isinstance(v, str) and v:
            forbidden.append(v)
    if sa.get("type") != "service_account" or not sa.get("client_email") or not sa.get("private_key"):
        raise ValueError("tokyo_l2_gdrive_sa.json is not a valid service_account JSON")

    client_email = str(sa["client_email"])
    report["credential"] = {
        "source": cred_source,
        "dataset_dir": cred_file.parent.name,
        "filename": cred_file.name,
        "sa_type": sa.get("type"),
        "sa_key_present": True,
        "has_client_email": True,
        "sa_email_prefix_matches_tokyo_l2_backtest": client_email.startswith("tokyo-l2-backtest@"),
        "raw_folder_id_file_read": False,
    }

    # Step 2: Independent OAuth2 token exchange with read-write Drive scope
    token_uri = str(sa.get("token_uri") or DEFAULT_TOKEN_URI)
    assertion, sign_method = build_service_account_jwt(sa, DRIVE_RW_SCOPE)
    forbidden.append(assertion)
    form_body = urllib.parse.urlencode(
        {
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion,
        }
    ).encode("ascii")
    tok_status, _, tok_body = http_request(
        token_uri,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data=form_body,
        opener=opener,
    )
    if not (200 <= tok_status < 300):
        report["token_exchange"] = {
            "ok": False,
            "sign_method": sign_method,
            **parse_google_api_error(tok_status, tok_body, forbidden),
        }
        report["verdict"] = {
            "probe_completed": True,
            "upload_ok": False,
            "download_verified": False,
            "upload_http_status": None,
            "download_http_status": None,
            "storage_quota_exceeded": False,
            "summary": f"OAuth2 token exchange failed with HTTP {tok_status}",
        }
        report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        return sanitize_obj(report, forbidden)

    tok_json = json.loads(tok_body.decode("utf-8"))
    access_token = str(tok_json.get("access_token") or "")
    if not access_token:
        raise RuntimeError("OAuth2 token response missing access_token")
    forbidden.append(access_token)
    report["token_exchange"] = {
        "ok": True,
        "http_status": tok_status,
        "sign_method": sign_method,
        "token_type": tok_json.get("token_type"),
        "expires_in": tok_json.get("expires_in"),
    }

    auth_headers = {"Authorization": f"Bearer {access_token}"}

    # Step 3: Inspect Service Account Drive storage quota (about.get)
    about_url = "https://www.googleapis.com/drive/v3/about?" + urllib.parse.urlencode(
        {"fields": "storageQuota,user(kind,me)"}
    )
    about_status, _, about_body = http_request(about_url, headers=auth_headers, opener=opener)
    if 200 <= about_status < 300:
        about_json = json.loads(about_body.decode("utf-8"))
        report["service_account_about"] = sanitize_obj(
            {
                "ok": True,
                "http_status": about_status,
                "storageQuota": about_json.get("storageQuota"),
                "user": about_json.get("user"),
            },
            forbidden,
        )
    else:
        report["service_account_about"] = {
            "ok": False,
            **parse_google_api_error(about_status, about_body, forbidden),
        }

    # Step 4: Inspect target folder metadata & capabilities
    folder_fields = (
        "id,name,mimeType,driveId,shared,trashed,"
        "capabilities(canAddChildren,canListChildren,canEdit,canDelete,canTrash,canReadRevisions),"
        "owners(kind,me)"
    )
    folder_url = (
        f"https://www.googleapis.com/drive/v3/files/{urllib.parse.quote(folder_id, safe='')}?"
        + urllib.parse.urlencode({"fields": folder_fields, "supportsAllDrives": "true"})
    )
    fld_status, _, fld_body = http_request(folder_url, headers=auth_headers, opener=opener)
    if 200 <= fld_status < 300:
        fld_json = json.loads(fld_body.decode("utf-8"))
        report["folder_metadata"] = sanitize_obj(
            {
                "ok": True,
                "http_status": fld_status,
                "id": fld_json.get("id"),
                "name": fld_json.get("name"),
                "mimeType": fld_json.get("mimeType"),
                "driveId": fld_json.get("driveId"),
                "in_shared_drive": bool(fld_json.get("driveId")),
                "shared": fld_json.get("shared"),
                "trashed": fld_json.get("trashed"),
                "capabilities": fld_json.get("capabilities"),
                "owners_count": len(fld_json.get("owners") or ()),
                "owned_by_service_account": any(
                    bool(o.get("me")) for o in (fld_json.get("owners") or ()) if isinstance(o, dict)
                ),
            },
            forbidden,
        )
    else:
        report["folder_metadata"] = {
            "ok": False,
            **parse_google_api_error(fld_status, fld_body, forbidden),
        }

    # Step 5: Attempt to upload ONE small test TXT file via multipart upload
    nonce = uuid.uuid4().hex[:12]
    ts_compact = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    test_filename = f"tokyo_l2_cache_write_probe_{ts_compact}_{nonce}.txt"
    payload_text = (
        "tokyo-l2-gdrive-cache-write-permission-test\n"
        f"utc={ts_compact}\n"
        f"nonce={nonce}\n"
        f"folder_id={folder_id}\n"
    )
    payload_bytes = payload_text.encode("utf-8")
    payload_sha256 = hashlib.sha256(payload_bytes).hexdigest()
    payload_md5 = hashlib.md5(payload_bytes).hexdigest()

    mp_body, boundary = build_multipart_related_body(
        metadata={
            "name": test_filename,
            "parents": [folder_id],
            "mimeType": "text/plain",
        },
        content=payload_bytes,
    )
    upload_url = "https://www.googleapis.com/upload/drive/v3/files?" + urllib.parse.urlencode(
        {
            "uploadType": "multipart",
            "supportsAllDrives": "true",
            "fields": "id,name,mimeType,size,md5Checksum,parents,driveId",
        }
    )
    up_status, _, up_body = http_request(
        upload_url,
        method="POST",
        headers={
            **auth_headers,
            "Content-Type": f"multipart/related; boundary={boundary}",
            "Content-Length": str(len(mp_body)),
        },
        data=mp_body,
        opener=opener,
    )

    uploaded_file_id: str | None = None
    storage_quota_exceeded = False
    if 200 <= up_status < 300:
        up_json = json.loads(up_body.decode("utf-8"))
        uploaded_file_id = str(up_json.get("id") or "") or None
        report["upload_test"] = sanitize_obj(
            {
                "ok": True,
                "http_status": up_status,
                "storage_quota_exceeded": False,
                "test_filename": test_filename,
                "uploaded_bytes": len(payload_bytes),
                "uploaded_sha256": payload_sha256,
                "uploaded_md5": payload_md5,
                "response": {
                    "id": up_json.get("id"),
                    "name": up_json.get("name"),
                    "mimeType": up_json.get("mimeType"),
                    "size": up_json.get("size"),
                    "md5Checksum": up_json.get("md5Checksum"),
                    "parents": up_json.get("parents"),
                    "driveId": up_json.get("driveId"),
                },
            },
            forbidden,
        )
    else:
        err_info = parse_google_api_error(up_status, up_body, forbidden)
        storage_quota_exceeded = bool(err_info.get("storage_quota_exceeded"))
        report["upload_test"] = {
            "ok": False,
            "test_filename": test_filename,
            "uploaded_bytes": len(payload_bytes),
            "uploaded_sha256": payload_sha256,
            **err_info,
        }

    # Step 6: If upload succeeded, download and verify exact content match
    download_ok = False
    download_status: int | None = None
    if uploaded_file_id:
        dl_url = (
            f"https://www.googleapis.com/drive/v3/files/{urllib.parse.quote(uploaded_file_id, safe='')}?"
            + urllib.parse.urlencode({"alt": "media", "supportsAllDrives": "true"})
        )
        dl_status, _, dl_body = http_request(dl_url, headers=auth_headers, opener=opener)
        download_status = dl_status
        if 200 <= dl_status < 300:
            dl_sha256 = hashlib.sha256(dl_body).hexdigest()
            dl_md5 = hashlib.md5(dl_body).hexdigest()
            exact_match = dl_body == payload_bytes
            drive_md5 = report["upload_test"]["response"].get("md5Checksum")
            md5_matches_drive = (dl_md5 == drive_md5) if drive_md5 else None
            download_ok = bool(exact_match)
            report["download_verify"] = {
                "ok": download_ok,
                "skipped": False,
                "http_status": dl_status,
                "file_id": uploaded_file_id,
                "downloaded_bytes": len(dl_body),
                "downloaded_sha256": dl_sha256,
                "downloaded_md5": dl_md5,
                "content_exact_match": exact_match,
                "md5_matches_drive_metadata": md5_matches_drive,
            }
        else:
            report["download_verify"] = {
                "ok": False,
                "skipped": False,
                "file_id": uploaded_file_id,
                **parse_google_api_error(dl_status, dl_body, forbidden),
            }
    else:
        report["download_verify"] = {
            "ok": False,
            "skipped": True,
            "reason": "upload_failed",
        }

    upload_ok = bool(report["upload_test"]["ok"])
    if upload_ok and download_ok:
        summary = f"PASS: upload HTTP {up_status} and download HTTP {download_status} verified byte-for-byte."
    elif upload_ok and not download_ok:
        summary = f"PARTIAL: upload HTTP {up_status} succeeded, but download verification failed (HTTP {download_status})."
    elif storage_quota_exceeded:
        summary = (
            f"BLOCKED (storageQuotaExceeded): upload failed with HTTP {up_status}; "
            f"reasons={report['upload_test'].get('error_reasons')}."
        )
    else:
        summary = (
            f"UPLOAD_FAILED: HTTP {up_status}; "
            f"reasons={report['upload_test'].get('error_reasons')}; "
            f"storageQuotaExceeded=False."
        )

    report["verdict"] = {
        "probe_completed": True,
        "upload_ok": upload_ok,
        "download_verified": download_ok,
        "upload_http_status": up_status,
        "download_http_status": download_status,
        "storage_quota_exceeded": storage_quota_exceeded,
        "error_reasons": report["upload_test"].get("error_reasons", []),
        "error_message": report["upload_test"].get("error_message"),
        "summary": summary,
    }
    report["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    clean = sanitize_obj(report, forbidden)
    _assert_no_leaks(json.dumps(clean, ensure_ascii=False), forbidden)
    return clean


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Standalone Google Drive cache write-permission test")
    ap.add_argument("--folder-id", required=True, help="Target Google Drive folder ID")
    ap.add_argument("--input-root", type=Path, default=DEFAULT_INPUT_ROOT)
    ap.add_argument("--sa-path", type=Path, default=None, help="Optional explicit SA JSON path (for local tests)")
    ap.add_argument("--out-dir", type=Path, default=DEFAULT_WORK_DIR)
    args = ap.parse_args(argv)

    args.out_dir.mkdir(parents=True, exist_ok=True)
    report_path = args.out_dir / "gdrive_cache_write_test_report.json"
    probe_alias_path = args.out_dir / "probe_report.json"

    try:
        report = run_probe(
            folder_id=args.folder_id.strip(),
            input_root=args.input_root,
            sa_path=args.sa_path,
        )
        serialized = json.dumps(report, indent=2, ensure_ascii=False) + "\n"
        report_path.write_text(serialized, encoding="utf-8")
        probe_alias_path.write_text(serialized, encoding="utf-8")
        print("GDRIVE_CACHE_WRITE_TEST_RESULT")
        print(serialized, end="", flush=True)
        return 0
    except Exception as exc:
        err_report = {
            "probe": "tokyo_l2_gdrive_cache_write_test",
            "target_folder_id": args.folder_id.strip(),
            "finished_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "verdict": {
                "probe_completed": False,
                "upload_ok": False,
                "download_verified": False,
                "storage_quota_exceeded": False,
                "summary": sanitize_text(f"{type(exc).__name__}: {exc}"),
            },
            "trace": sanitize_text(traceback.format_exc()[-2000:]),
        }
        serialized = json.dumps(err_report, indent=2, ensure_ascii=False) + "\n"
        report_path.write_text(serialized, encoding="utf-8")
        probe_alias_path.write_text(serialized, encoding="utf-8")
        print("GDRIVE_CACHE_WRITE_TEST_ERROR")
        print(serialized, end="", flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
