"""Persistent Google Drive cache helper using an isolated `gdrive_cache` rclone remote.

Design guarantees:
- Strictly isolated from `gdrive_main` and the read-only raw-data `[qa]` rclone config:
  every rclone command passes `--config <writable_cache_conf>` explicitly and strips
  `RCLONE_CONFIG` from the child environment.
- Only accepts a single-section `[gdrive_cache]` config with `type = drive`,
  `scope = drive.file`, the expected cache `root_folder_id`, and a non-empty OAuth2
  `refresh_token` so Kaggle runs can auto-refresh short-lived access tokens onto a
  writable `0o600` temp config under `/tmp`.
- Initial upload throttling defaults to:
  `--transfers 1 --checkers 2 --tpslimit 2 --bwlimit 10M`
  to minimize interference with production collector uploads.
- Atomic remote cache commits: creates remote directory once, uploads `.npz` artifacts
  and `stream_report.json` first, uploads `cache_manifest.json` last, then verifies
  remote size + Drive MD5 against local files and re-downloads `cache_manifest.json`
  for byte-for-byte SHA-256 validation.
- Never prints or logs OAuth tokens, refresh tokens, client secrets, or raw config text.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
from typing import Any
import uuid

from tokyo_l2_bt_cache import (
    CACHE_MANIFEST_FILE,
    CACHE_SCHEMA_V2,
    REQUIRED_ARTIFACT_KINDS,
    REQUIRED_ARTIFACT_KINDS_BY_ROLE,
    compute_cache_key,
    compute_exchange_cache_key,
    sha256_file,
    verify_cache_dir,
    verify_exchange_cache_dir,
)

CACHE_REMOTE_NAME = "gdrive_cache"
CACHE_CONF_FILENAME = "gdrive_cache.rclone.conf"
EXPECTED_CACHE_SCOPE = "drive.file"
DEFAULT_CACHE_FOLDER_ID = "1ecNj9htsxGV2UgTUyPFZLV2-O2-eLaTd"
DEFAULT_REMOTE_PREFIX = "npz_cache"
FORMAL_DECOUPLED_PREFIX = "converted_hbt"
DIAGNOSTIC_DECOUPLED_PREFIX = "converted_hbt_diagnostic"

DEFAULT_UPLOAD_TRANSFERS = 1
DEFAULT_UPLOAD_CHECKERS = 2
DEFAULT_UPLOAD_TPSLIMIT = 2
DEFAULT_UPLOAD_BWLIMIT = "10M"

FORBIDDEN_REMOTE_NAMES = frozenset({"gdrive_main", "qa"})

_SECRET_PATTERNS = (
    re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.DOTALL),
    re.compile(r"(Bearer\s+)[A-Za-z0-9._\-+/=]+", re.IGNORECASE),
    re.compile(r"\bya29\.[A-Za-z0-9._\-]+"),
    re.compile(r"\b1//[A-Za-z0-9._\-]+"),
    re.compile(r'("(?:access_token|refresh_token|client_secret)"\s*:\s*")[^"]*(")'),
    re.compile(r"(^\s*(?:client_secret|token)\s*=\s*).*$", re.MULTILINE),
)
_FRAC_RE = re.compile(r"\.(\d+)")


def md5_file(path: Path) -> str:
    h = hashlib.md5()
    with Path(path).open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sanitize_rclone_output(text: str, forbidden: list[str] | None = None) -> str:
    """Scrub OAuth tokens, client secrets, and explicit secret strings from text."""
    out = str(text or "")
    for secret in forbidden or ():
        if secret and len(secret) >= 6:
            out = out.replace(secret, "[REDACTED]")
    out = _SECRET_PATTERNS[0].sub("[REDACTED_PRIVATE_KEY]", out)
    out = _SECRET_PATTERNS[1].sub(r"\1[REDACTED_TOKEN]", out)
    out = _SECRET_PATTERNS[2].sub("[REDACTED_ACCESS_TOKEN]", out)
    out = _SECRET_PATTERNS[3].sub("[REDACTED_REFRESH_TOKEN]", out)
    out = _SECRET_PATTERNS[4].sub(r"\1[REDACTED]\2", out)
    out = _SECRET_PATTERNS[5].sub(r"\1[REDACTED]", out)
    return out


def parse_rclone_ini(conf_text: str) -> dict[str, dict[str, str]]:
    """Parse rclone INI text preserving exact key case and raw token JSON values."""
    sections: dict[str, dict[str, str]] = {}
    current: str | None = None
    for raw_line in conf_text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or line.startswith(";"):
            continue
        if line.startswith("[") and line.endswith("]"):
            sec = line[1:-1].strip()
            if not sec:
                raise ValueError("empty section header in rclone config")
            if sec in sections:
                raise ValueError(f"duplicate section [{sec}] in rclone config")
            sections[sec] = {}
            current = sec
            continue
        if current is None:
            raise ValueError("key/value pair found outside any [section] in rclone config")
        if "=" not in line:
            raise ValueError(f"malformed line inside [{current}] in rclone config")
        k, v = line.split("=", 1)
        sections[current][k.strip()] = v.strip()
    return sections


def render_rclone_ini(section_name: str, kv: dict[str, str]) -> str:
    lines = [f"[{section_name}]"]
    for k, v in kv.items():
        lines.append(f"{k} = {v}")
    return "\n".join(lines) + "\n"


def extract_and_validate_cache_section(
    conf_text: str,
    *,
    expected_folder_id: str | None = DEFAULT_CACHE_FOLDER_ID,
    inject_folder_id: str | None = None,
    require_single_section: bool = True,
) -> tuple[str, dict[str, Any], list[str]]:
    """Validate and canonicalize ONLY the `[gdrive_cache]` section.

    When `inject_folder_id` is supplied (during local extraction from a host config
    where `root_folder_id` was not saved in `[gdrive_cache]`), it injects that folder ID
    into the extracted copy without modifying the host config. If `root_folder_id` is
    already present, it must match `expected_folder_id` (fail closed).

    Returns:
      (canonical_ini_text, safe_metadata_dict, forbidden_secret_values)
    """
    sections = parse_rclone_ini(conf_text)
    if not sections:
        raise ValueError("rclone cache config contains no sections")

    if require_single_section:
        other = sorted(set(sections.keys()) - {CACHE_REMOTE_NAME})
        if other:
            raise ValueError(
                f"refusing cache config containing non-cache remotes: {other}; "
                f"only [{CACHE_REMOTE_NAME}] is allowed"
            )
    if CACHE_REMOTE_NAME not in sections:
        raise ValueError(f"section [{CACHE_REMOTE_NAME}] not found in rclone config")

    kv = dict(sections[CACHE_REMOTE_NAME])
    rtype = kv.get("type", "").strip()
    if rtype != "drive":
        raise ValueError(f"[{CACHE_REMOTE_NAME}] type must be 'drive', got {rtype!r}")
    scope = kv.get("scope", "").strip()
    if scope != EXPECTED_CACHE_SCOPE:
        raise ValueError(
            f"[{CACHE_REMOTE_NAME}] scope must be {EXPECTED_CACHE_SCOPE!r}, got {scope!r}"
        )

    folder_id = kv.get("root_folder_id", "").strip()
    folder_injected = False
    if not folder_id and inject_folder_id:
        folder_id = str(inject_folder_id).strip()
        kv["root_folder_id"] = folder_id
        folder_injected = True
    if expected_folder_id and folder_id != expected_folder_id:
        raise ValueError(
            f"[{CACHE_REMOTE_NAME}] root_folder_id {folder_id!r} != expected {expected_folder_id!r}"
        )
    if not folder_id:
        raise ValueError(f"[{CACHE_REMOTE_NAME}] root_folder_id is required")

    token_raw = kv.get("token", "").strip()
    if not token_raw:
        raise ValueError(f"[{CACHE_REMOTE_NAME}] missing OAuth token JSON")
    try:
        tok_obj = json.loads(token_raw)
    except Exception as exc:
        raise ValueError(f"[{CACHE_REMOTE_NAME}] token is not valid JSON: {type(exc).__name__}") from exc
    if not isinstance(tok_obj, dict) or not str(tok_obj.get("refresh_token") or "").strip():
        raise ValueError(f"[{CACHE_REMOTE_NAME}] OAuth token JSON missing non-empty refresh_token")

    forbidden: list[str] = []
    for k in ("client_id", "client_secret", "token"):
        val = kv.get(k, "")
        if val:
            forbidden.append(val)
    for k in ("access_token", "refresh_token"):
        val = str(tok_obj.get(k) or "")
        if val:
            forbidden.append(val)

    safe_meta = {
        "remote_name": CACHE_REMOTE_NAME,
        "type": rtype,
        "scope": scope,
        "root_folder_id": folder_id,
        "root_folder_id_injected": folder_injected,
        "has_client_id": bool(kv.get("client_id", "").strip()),
        "has_client_secret": bool(kv.get("client_secret", "").strip()),
        "has_access_token": bool(str(tok_obj.get("access_token") or "").strip()),
        "has_refresh_token": True,
        "token_expiry_utc": tok_obj.get("expiry"),
        "single_section_verified": True,
    }
    return render_rclone_ini(CACHE_REMOTE_NAME, kv), safe_meta, forbidden


def find_cache_config_file(
    input_root: Path = Path("/kaggle/input"),
    explicit_conf: Path | None = None,
) -> tuple[Path | None, str]:
    if explicit_conf is not None:
        p = Path(explicit_conf)
        if not p.is_file():
            raise FileNotFoundError(f"explicit cache config file not found: {p.name}")
        return p, "explicit_path"
    root = Path(input_root)
    if not root.is_dir():
        return None, "input_root_missing"
    hits = sorted(p for p in root.rglob(CACHE_CONF_FILENAME) if p.is_file())
    if not hits:
        return None, "not_mounted"
    return hits[0], "private_dataset"


def stage_writable_cache_config(
    *,
    input_root: Path = Path("/kaggle/input"),
    explicit_conf: Path | None = None,
    auth_dir: Path | None = None,
    expected_folder_id: str | None = DEFAULT_CACHE_FOLDER_ID,
) -> tuple[Path, dict[str, Any], list[str], bool]:
    """Copy mounted read-only `gdrive_cache.rclone.conf` into a writable `0o600` temp file.

    Returns (writable_conf_path, safe_meta, forbidden_secrets, owns_auth_dir).
    """
    src, src_kind = find_cache_config_file(input_root=input_root, explicit_conf=explicit_conf)
    if src is None:
        raise FileNotFoundError(
            f"{CACHE_CONF_FILENAME} not found (source={src_kind}, root={input_root})"
        )
    raw_text = src.read_text(encoding="utf-8")
    canonical_ini, meta, forbidden = extract_and_validate_cache_section(
        raw_text,
        expected_folder_id=expected_folder_id,
        inject_folder_id=None,
        require_single_section=True,
    )
    meta["credential_source"] = src_kind
    meta["dataset_dir"] = src.parent.name

    owns_dir = auth_dir is None
    target_dir = Path(auth_dir) if auth_dir is not None else Path(tempfile.mkdtemp(prefix="tokyo_l2_cache_auth_"))
    old_umask = os.umask(0o077)
    try:
        target_dir.mkdir(parents=True, exist_ok=True)
        dst = target_dir / CACHE_CONF_FILENAME
        dst.write_text(canonical_ini, encoding="utf-8")
        try:
            dst.chmod(0o600)
        except Exception:
            pass
    finally:
        os.umask(old_umask)
    return dst, meta, forbidden, owns_dir


def _parse_iso_utc(ts: str | None) -> datetime | None:
    """Parse RFC3339 / Go RFC3339Nano timestamps (including 7-9 fractional digits) into UTC."""
    if not ts:
        return None
    s = str(ts).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    s = _FRAC_RE.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), s)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _read_token_state(conf_path: Path) -> dict[str, Any]:
    sections = parse_rclone_ini(conf_path.read_text(encoding="utf-8"))
    tok = json.loads(sections[CACHE_REMOTE_NAME]["token"])
    return {
        "access_token_sha256_prefix": hashlib.sha256(str(tok.get("access_token") or "").encode()).hexdigest()[:12],
        "has_access_token": bool(str(tok.get("access_token") or "").strip()),
        "has_refresh_token": bool(str(tok.get("refresh_token") or "").strip()),
        "expiry": tok.get("expiry"),
        "expiry_dt": _parse_iso_utc(tok.get("expiry")),
    }


def _make_forced_expired_config(src_conf: Path, dst_conf: Path) -> str:
    """Create a 0o600 copy with an intentionally expired access_token to force refresh."""
    sections = parse_rclone_ini(src_conf.read_text(encoding="utf-8"))
    kv = dict(sections[CACHE_REMOTE_NAME])
    tok = json.loads(kv["token"])
    sentinel = f"forced_expired_probe_token_{uuid.uuid4().hex[:8]}"
    tok["access_token"] = sentinel
    tok["expiry"] = "2000-01-01T00:00:00Z"
    kv["token"] = json.dumps(tok, separators=(",", ":"))
    old_umask = os.umask(0o077)
    try:
        dst_conf.parent.mkdir(parents=True, exist_ok=True)
        dst_conf.write_text(render_rclone_ini(CACHE_REMOTE_NAME, kv), encoding="utf-8")
        try:
            dst_conf.chmod(0o600)
        except Exception:
            pass
    finally:
        os.umask(old_umask)
    return hashlib.sha256(sentinel.encode()).hexdigest()[:12]


class GDriveCacheClient:
    """Isolated rclone client for the `gdrive_cache` persistent NPZ cache."""

    def __init__(
        self,
        conf_path: Path,
        *,
        rclone_bin: str = "rclone",
        remote_prefix: str = DEFAULT_REMOTE_PREFIX,
        transfers: int = DEFAULT_UPLOAD_TRANSFERS,
        checkers: int = DEFAULT_UPLOAD_CHECKERS,
        tpslimit: int = DEFAULT_UPLOAD_TPSLIMIT,
        bwlimit: str = DEFAULT_UPLOAD_BWLIMIT,
        forbidden_secrets: list[str] | None = None,
        credential_meta: dict[str, Any] | None = None,
    ) -> None:
        self.conf_path = Path(conf_path)
        self.rclone_bin = str(rclone_bin)
        self.remote_prefix = str(remote_prefix).strip("/")
        self.transfers = int(transfers)
        self.checkers = int(checkers)
        self.tpslimit = int(tpslimit)
        self.bwlimit = str(bwlimit).strip()
        self.forbidden_secrets = list(forbidden_secrets or ())
        self.credential_meta = dict(credential_meta or {})
        if self.transfers < 1 or self.checkers < 1 or self.tpslimit < 1:
            raise ValueError("rclone throttle settings transfers/checkers/tpslimit must be >= 1")

    def upload_throttle_flags(self) -> list[str]:
        flags = [
            "--transfers", str(self.transfers),
            "--checkers", str(self.checkers),
            "--tpslimit", str(self.tpslimit),
        ]
        if self.bwlimit:
            flags.extend(["--bwlimit", self.bwlimit])
        return flags

    def download_throttle_flags(self) -> list[str]:
        return [
            "--transfers", str(self.transfers),
            "--checkers", str(self.checkers),
            "--tpslimit", str(self.tpslimit),
        ]

    def _retry_flags(self) -> list[str]:
        return ["--retries", "5", "--low-level-retries", "10", "--retries-sleep", "5s"]

    def remote_cache_dir(
        self,
        *,
        date_utc: str,
        making_exchange: str,
        base_symbol: str,
        cache_key: str,
    ) -> str:
        parts = [p for p in (self.remote_prefix, date_utc, making_exchange, base_symbol, cache_key) if p]
        return "/".join(parts)

    def _run_rclone(
        self,
        args: list[str],
        *,
        conf_override: Path | None = None,
        timeout: int = 1800,
        check: bool = True,
    ) -> subprocess.CompletedProcess[str]:
        cfg = Path(conf_override) if conf_override is not None else self.conf_path
        cmd = [self.rclone_bin, "--config", str(cfg), *args]
        # Strip RCLONE_CONFIG so rclone can never accidentally fall back to [qa] or gdrive_main
        env = {k: v for k, v in os.environ.items() if k != "RCLONE_CONFIG"}
        proc = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=timeout)
        if check and proc.returncode != 0:
            err = sanitize_rclone_output(proc.stderr[-1000:], self.forbidden_secrets)
            raise RuntimeError(f"rclone {args[0]} failed rc={proc.returncode}: {err}")
        return proc

    def list_remote_files(
        self,
        remote_dir: str,
        *,
        conf_override: Path | None = None,
        timeout: int = 300,
    ) -> list[dict[str, Any]]:
        proc = self._run_rclone(
            [
                "lsjson",
                "--hash",
                "--files-only",
                *self.download_throttle_flags(),
                f"{CACHE_REMOTE_NAME}:{remote_dir}",
            ],
            conf_override=conf_override,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            return []
        try:
            data = json.loads(proc.stdout or "[]")
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def probe_token_refresh_and_roundtrip(
        self,
        work_dir: Path,
        *,
        cleanup_remote: bool = True,
    ) -> dict[str, Any]:
        """Verify OAuth2 token auto-refresh, throttled small-file upload, download, and integrity."""
        work_dir = Path(work_dir)
        probe_dir = work_dir / f"probe_{uuid.uuid4().hex[:8]}"
        probe_dir.mkdir(parents=True, exist_ok=True)
        forced_conf = probe_dir / "forced_expired.rclone.conf"
        report: dict[str, Any] = {
            "remote_name": CACHE_REMOTE_NAME,
            "upload_throttle_flags": self.upload_throttle_flags(),
            "credential_meta": dict(self.credential_meta),
        }
        try:
            # 1) Force token expiry and verify rclone auto-refreshes via refresh_token
            sentinel_hash = _make_forced_expired_config(self.conf_path, forced_conf)
            t_ref = time.time()
            ls_proc = self._run_rclone(
                ["lsf", f"{CACHE_REMOTE_NAME}:", "--max-depth", "1", *self.download_throttle_flags()],
                conf_override=forced_conf,
                timeout=180,
                check=False,
            )
            refresh_elapsed = round(time.time() - t_ref, 2)
            if ls_proc.returncode != 0:
                report["token_refresh_test"] = {
                    "ok": False,
                    "rclone_rc": ls_proc.returncode,
                    "elapsed_s": refresh_elapsed,
                    "error": sanitize_rclone_output(ls_proc.stderr[-1000:], self.forbidden_secrets),
                }
                report["all_ok"] = False
                return report

            after_state = _read_token_state(forced_conf)
            now_utc = datetime.now(timezone.utc)
            access_changed = (
                after_state["has_access_token"]
                and after_state["access_token_sha256_prefix"] != sentinel_hash
            )
            expiry_future = bool(after_state["expiry_dt"] and after_state["expiry_dt"] > now_utc)
            refresh_ok = bool(access_changed and expiry_future and after_state["has_refresh_token"])
            report["token_refresh_test"] = {
                "ok": refresh_ok,
                "rclone_rc": 0,
                "elapsed_s": refresh_elapsed,
                "forced_initial_expiry": "2000-01-01T00:00:00Z",
                "access_token_changed": access_changed,
                "expiry_refreshed_to_future": expiry_future,
                "refreshed_expiry_utc": after_state["expiry"],
                "root_entries_count": len([ln for ln in ls_proc.stdout.splitlines() if ln.strip()]),
            }

            # 2) Upload a small test TXT file using the freshly refreshed config & throttle flags
            nonce = uuid.uuid4().hex[:12]
            ts_compact = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
            fname = f"kaggle_cache_probe_{ts_compact}_{nonce}.txt"
            remote_rel = f"probe/{fname}"
            local_src = probe_dir / fname
            payload = (
                "tokyo-l2-gdrive-cache-kaggle-probe\n"
                f"utc={ts_compact}\n"
                f"nonce={nonce}\n"
                f"remote={CACHE_REMOTE_NAME}\n"
                f"scope={EXPECTED_CACHE_SCOPE}\n"
            ).encode("utf-8")
            local_src.write_bytes(payload)
            src_sha256 = hashlib.sha256(payload).hexdigest()
            src_md5 = hashlib.md5(payload).hexdigest()

            t_up = time.time()
            self._run_rclone(
                [
                    "copyto",
                    *self.upload_throttle_flags(),
                    *self._retry_flags(),
                    str(local_src),
                    f"{CACHE_REMOTE_NAME}:{remote_rel}",
                ],
                conf_override=forced_conf,
                timeout=300,
                check=True,
            )
            up_elapsed = round(time.time() - t_up, 2)

            # Verify remote metadata + Drive-computed MD5
            entries = self.list_remote_files("probe", conf_override=forced_conf)
            matched = [e for e in entries if e.get("Name") == fname]
            remote_entry = matched[0] if matched else None
            remote_size = int(remote_entry["Size"]) if remote_entry and remote_entry.get("Size") is not None else None
            remote_md5 = (
                str((remote_entry.get("Hashes") or {}).get("md5") or "").lower()
                if remote_entry
                else ""
            )
            remote_hash_ok = bool(
                remote_entry is not None
                and remote_size == len(payload)
                and (not remote_md5 or remote_md5 == src_md5)
            )
            report["upload_test"] = {
                "ok": remote_hash_ok,
                "remote_path": remote_rel,
                "bytes": len(payload),
                "local_sha256": src_sha256,
                "local_md5": src_md5,
                "remote_size": remote_size,
                "remote_md5": remote_md5 or None,
                "md5_match": (remote_md5 == src_md5) if remote_md5 else None,
                "elapsed_s": up_elapsed,
            }

            # 3) Download back to a fresh local path and verify byte-for-byte integrity
            local_dst = probe_dir / f"downloaded_{fname}"
            t_dl = time.time()
            self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{remote_rel}",
                    str(local_dst),
                ],
                conf_override=forced_conf,
                timeout=300,
                check=True,
            )
            dl_elapsed = round(time.time() - t_dl, 2)
            dl_bytes = local_dst.read_bytes()
            dl_sha256 = hashlib.sha256(dl_bytes).hexdigest()
            dl_md5 = hashlib.md5(dl_bytes).hexdigest()
            exact_match = dl_bytes == payload
            report["download_verify"] = {
                "ok": bool(exact_match and dl_sha256 == src_sha256 and dl_md5 == src_md5),
                "bytes": len(dl_bytes),
                "downloaded_sha256": dl_sha256,
                "downloaded_md5": dl_md5,
                "content_exact_match": exact_match,
                "elapsed_s": dl_elapsed,
            }

            # 4) Clean up remote probe file
            cleanup_ok = True
            if cleanup_remote:
                del_proc = self._run_rclone(
                    ["deletefile", f"{CACHE_REMOTE_NAME}:{remote_rel}", *self.download_throttle_flags()],
                    conf_override=forced_conf,
                    timeout=180,
                    check=False,
                )
                cleanup_ok = del_proc.returncode == 0
                report["remote_cleanup"] = {
                    "attempted": True,
                    "ok": cleanup_ok,
                    "rclone_rc": del_proc.returncode,
                }
            else:
                report["remote_cleanup"] = {"attempted": False, "ok": True}

            report["all_ok"] = bool(
                report["token_refresh_test"]["ok"]
                and report["upload_test"]["ok"]
                and report["download_verify"]["ok"]
                and cleanup_ok
            )
            return report
        finally:
            shutil.rmtree(probe_dir, ignore_errors=True)

    def try_fetch_verified_cache(
        self,
        local_dir: Path,
        *,
        signal_exchange: str,
        making_exchange: str,
        base_symbol: str,
        date_utc: str,
        source_sha256: str,
        converter_sha256: str,
        converter_version: str,
        contract_spec_sha256: str,
    ) -> tuple[bool, str, dict[str, Any] | None, dict[str, Any]]:
        """Attempt fail-closed download and SHA-256 verification of a cached day bundle."""
        local_dir = Path(local_dir)
        cache_key = compute_cache_key(
            signal_exchange=signal_exchange,
            making_exchange=making_exchange,
            base_symbol=base_symbol,
            date_utc=date_utc,
            source_sha256=source_sha256,
            converter_sha256=converter_sha256,
            converter_version=converter_version,
            contract_spec_sha256=contract_spec_sha256,
        )
        remote_dir = self.remote_cache_dir(
            date_utc=date_utc,
            making_exchange=making_exchange,
            base_symbol=base_symbol,
            cache_key=cache_key,
        )
        stats: dict[str, Any] = {
            "remote_dir": remote_dir,
            "cache_key": cache_key,
            "download_elapsed_s": 0.0,
            "downloaded_bytes": 0,
            "files_downloaded": [],
        }

        local_dir.mkdir(parents=True, exist_ok=True)
        t0 = time.time()
        manifest_local = local_dir / CACHE_MANIFEST_FILE
        proc = self._run_rclone(
            [
                "copyto",
                *self.download_throttle_flags(),
                f"{CACHE_REMOTE_NAME}:{remote_dir}/{CACHE_MANIFEST_FILE}",
                str(manifest_local),
            ],
            timeout=300,
            check=False,
        )
        if proc.returncode != 0 or not manifest_local.is_file():
            shutil.rmtree(local_dir, ignore_errors=True)
            stats["download_elapsed_s"] = round(time.time() - t0, 2)
            return False, "remote_cache_miss", None, stats

        # Pre-validate manifest metadata before downloading large NPZ files
        try:
            manifest = json.loads(manifest_local.read_text(encoding="utf-8"))
        except Exception as exc:
            shutil.rmtree(local_dir, ignore_errors=True)
            stats["download_elapsed_s"] = round(time.time() - t0, 2)
            return False, f"remote_unreadable_manifest:{type(exc).__name__}", None, stats

        expected_meta = {
            "schema": "tokyo_l2_converted_cache_v1",
            "cache_key": cache_key,
            "signal_exchange": signal_exchange,
            "making_exchange": making_exchange,
            "base_symbol": base_symbol,
            "date_utc": date_utc,
            "source_sha256": source_sha256,
            "converter_sha256": converter_sha256,
            "converter_version": converter_version,
            "contract_spec_sha256": contract_spec_sha256,
        }
        for k, exp in expected_meta.items():
            if manifest.get(k) != exp:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_cache_mismatch:{k}", None, stats

        artifacts = manifest.get("artifacts") or {}
        for req in REQUIRED_ARTIFACT_KINDS:
            if req not in artifacts:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_missing_artifact_entry:{req}", None, stats

        files_to_fetch = ["stream_report.json"]
        for kind, info in artifacts.items():
            fname = str(info.get("file") or "")
            if not fname or Path(fname).name != fname:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_unsafe_artifact_name:{kind}", None, stats
            files_to_fetch.append(fname)

        for fname in files_to_fetch:
            dst = local_dir / fname
            fproc = self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{fname}",
                    str(dst),
                ],
                timeout=1800,
                check=False,
            )
            if fproc.returncode != 0 or not dst.is_file():
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_download_failed:{fname}", None, stats
            stats["files_downloaded"].append(fname)
            stats["downloaded_bytes"] += dst.stat().st_size

        stats["download_elapsed_s"] = round(time.time() - t0, 2)
        ok, reason, verified_man = verify_cache_dir(
            local_dir,
            signal_exchange=signal_exchange,
            making_exchange=making_exchange,
            base_symbol=base_symbol,
            date_utc=date_utc,
            source_sha256=source_sha256,
            converter_sha256=converter_sha256,
            converter_version=converter_version,
            contract_spec_sha256=contract_spec_sha256,
        )
        if not ok or verified_man is None:
            shutil.rmtree(local_dir, ignore_errors=True)
            return False, f"remote_verify_failed:{reason}", None, stats
        return True, "remote_cache_hit_verified", verified_man, stats

    def upload_and_verify_cache_dir(
        self,
        local_dir: Path,
        *,
        manifest: dict[str, Any],
    ) -> dict[str, Any]:
        """Upload converted NPZ artifacts + stream_report + cache_manifest (last) and verify remotely."""
        local_dir = Path(local_dir)
        remote_dir = self.remote_cache_dir(
            date_utc=str(manifest["date_utc"]),
            making_exchange=str(manifest["making_exchange"]),
            base_symbol=str(manifest["base_symbol"]),
            cache_key=str(manifest["cache_key"]),
        )
        artifacts = manifest.get("artifacts") or {}
        data_files: list[str] = []
        for kind in sorted(artifacts.keys()):
            fname = str(artifacts[kind]["file"])
            if Path(fname).name != fname:
                raise ValueError(f"unsafe artifact filename: {fname!r}")
            data_files.append(fname)
        data_files.append("stream_report.json")
        # Upload cache_manifest.json LAST so incomplete uploads are never visible as valid hits
        ordered_files = [*data_files, CACHE_MANIFEST_FILE]

        local_meta: dict[str, dict[str, Any]] = {}
        for fname in ordered_files:
            fpath = local_dir / fname
            if not fpath.is_file():
                raise FileNotFoundError(f"missing local cache file before upload: {fpath}")
            local_meta[fname] = {
                "bytes": fpath.stat().st_size,
                "md5": md5_file(fpath),
                "sha256": sha256_file(fpath),
            }

        t0 = time.time()
        # Create target directory once before uploading files to avoid duplicate Drive folders
        self._run_rclone(
            ["mkdir", *self.download_throttle_flags(), f"{CACHE_REMOTE_NAME}:{remote_dir}"],
            timeout=300,
            check=True,
        )
        for fname in ordered_files:
            fpath = local_dir / fname
            self._run_rclone(
                [
                    "copyto",
                    *self.upload_throttle_flags(),
                    *self._retry_flags(),
                    str(fpath),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{fname}",
                ],
                timeout=3600,
                check=True,
            )
        upload_elapsed = round(time.time() - t0, 2)

        # Remote verification: check size & Drive-computed MD5 for every uploaded file
        t_ver = time.time()
        remote_entries = self.list_remote_files(remote_dir)
        by_name = {str(e.get("Name") or ""): e for e in remote_entries}
        verified_files: dict[str, dict[str, Any]] = {}
        for fname in ordered_files:
            entry = by_name.get(fname)
            if entry is None:
                raise RuntimeError(f"post-upload verification failed: missing remote file {remote_dir}/{fname}")
            r_size = int(entry.get("Size", -1))
            r_md5 = str((entry.get("Hashes") or {}).get("md5") or "").lower()
            exp = local_meta[fname]
            if r_size != exp["bytes"]:
                raise RuntimeError(
                    f"post-upload size mismatch for {fname}: remote={r_size} != local={exp['bytes']}"
                )
            if not r_md5 or r_md5 != exp["md5"]:
                raise RuntimeError(
                    f"post-upload MD5 mismatch for {fname}: remote={r_md5!r} != local={exp['md5']!r}"
                )
            verified_files[fname] = {
                "bytes": r_size,
                "md5": r_md5,
                "sha256": exp["sha256"],
                "verified": True,
            }

        # Re-download cache_manifest.json and verify byte-for-byte SHA-256 equality
        with tempfile.TemporaryDirectory(prefix="tokyo_l2_manifest_verify_") as td:
            dl_manifest = Path(td) / CACHE_MANIFEST_FILE
            self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{CACHE_MANIFEST_FILE}",
                    str(dl_manifest),
                ],
                timeout=300,
                check=True,
            )
            dl_sha256 = sha256_file(dl_manifest)
            if dl_sha256 != local_meta[CACHE_MANIFEST_FILE]["sha256"]:
                raise RuntimeError("post-upload manifest roundtrip SHA-256 mismatch")

        verify_elapsed = round(time.time() - t_ver, 2)
        return {
            "uploaded": True,
            "verified": True,
            "remote_dir": remote_dir,
            "cache_key": str(manifest["cache_key"]),
            "upload_throttle_flags": self.upload_throttle_flags(),
            "upload_elapsed_s": upload_elapsed,
            "verify_elapsed_s": verify_elapsed,
            "total_bytes": sum(v["bytes"] for v in verified_files.values()),
            "files": verified_files,
            "manifest_roundtrip_sha256_verified": True,
        }

    # ------------------------------------------------------------------
    # Decoupled per-exchange v2 cache (`converted_hbt/<exchange>/<symbol>/<date>/<key>`)
    # ------------------------------------------------------------------

    def remote_exchange_cache_dir(
        self,
        *,
        exchange: str,
        base_symbol: str,
        date_utc: str,
        cache_key: str,
        tier: str = "formal",
    ) -> str:
        prefix = FORMAL_DECOUPLED_PREFIX if tier == "formal" else DIAGNOSTIC_DECOUPLED_PREFIX
        return "/".join([prefix, exchange, base_symbol, date_utc, cache_key])

    def try_fetch_verified_exchange_cache(
        self,
        local_dir: Path,
        *,
        exchange: str,
        cache_role: str,
        base_symbol: str,
        date_utc: str,
        source_sha256: str,
        converter_sha256: str,
        converter_version: str,
        contract_spec_sha256: str | None = None,
        tier: str = "formal",
        expected_qa_rules_sha: str | None = None,
        cross_day_seed_sha256: str | None = None,
    ) -> tuple[bool, str, dict[str, Any] | None, dict[str, Any]]:
        """Fail-closed download and SHA-256 verification of a decoupled per-exchange v2 cache."""
        local_dir = Path(local_dir)
        seed_sha = str(cross_day_seed_sha256 or "")
        cache_key = compute_exchange_cache_key(
            exchange=exchange,
            cache_role=cache_role,
            base_symbol=base_symbol,
            date_utc=date_utc,
            source_sha256=source_sha256,
            converter_sha256=converter_sha256,
            converter_version=converter_version,
            contract_spec_sha256=contract_spec_sha256,
            tier=tier,
            cross_day_seed_sha256=seed_sha or None,
        )
        remote_dir = self.remote_exchange_cache_dir(
            exchange=exchange,
            base_symbol=base_symbol,
            date_utc=date_utc,
            cache_key=cache_key,
            tier=tier,
        )
        stats: dict[str, Any] = {
            "schema": CACHE_SCHEMA_V2,
            "tier": tier,
            "exchange": exchange,
            "cache_role": cache_role,
            "remote_dir": remote_dir,
            "cache_key": cache_key,
            "download_elapsed_s": 0.0,
            "downloaded_bytes": 0,
            "files_downloaded": [],
        }

        local_dir.mkdir(parents=True, exist_ok=True)
        t0 = time.time()
        manifest_local = local_dir / CACHE_MANIFEST_FILE
        proc = self._run_rclone(
            [
                "copyto",
                *self.download_throttle_flags(),
                f"{CACHE_REMOTE_NAME}:{remote_dir}/{CACHE_MANIFEST_FILE}",
                str(manifest_local),
            ],
            timeout=300,
            check=False,
        )
        if proc.returncode != 0 or not manifest_local.is_file():
            shutil.rmtree(local_dir, ignore_errors=True)
            stats["download_elapsed_s"] = round(time.time() - t0, 2)
            return False, "remote_cache_v2_miss", None, stats

        try:
            manifest = json.loads(manifest_local.read_text(encoding="utf-8"))
        except Exception as exc:
            shutil.rmtree(local_dir, ignore_errors=True)
            stats["download_elapsed_s"] = round(time.time() - t0, 2)
            return False, f"remote_v2_unreadable_manifest:{type(exc).__name__}", None, stats

        expected_meta = {
            "schema": CACHE_SCHEMA_V2,
            "tier": tier,
            "cache_key": cache_key,
            "exchange": exchange,
            "cache_role": cache_role,
            "base_symbol": base_symbol,
            "date_utc": date_utc,
            "source_sha256": source_sha256,
            "converter_sha256": converter_sha256,
            "converter_version": converter_version,
            "contract_spec_sha256": contract_spec_sha256 or "",
        }
        for k, exp in expected_meta.items():
            if manifest.get(k) != exp:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_v2_mismatch:{k}", None, stats

        if str(manifest.get("cross_day_seed_sha256") or "") != seed_sha:
            shutil.rmtree(local_dir, ignore_errors=True)
            stats["download_elapsed_s"] = round(time.time() - t0, 2)
            return False, "remote_v2_mismatch:cross_day_seed_sha256", None, stats

        if expected_qa_rules_sha:
            if (manifest.get("qa_binding") or {}).get("expected_protocol_rules_sha") != expected_qa_rules_sha:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, "remote_v2_mismatch:expected_protocol_rules_sha", None, stats

        artifacts = manifest.get("artifacts") or {}
        aux_files = manifest.get("aux_files") or {}
        for req in REQUIRED_ARTIFACT_KINDS_BY_ROLE[cache_role]:
            if req not in artifacts:
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_v2_missing_artifact:{req}", None, stats

        files_to_fetch: list[str] = []
        for group in (artifacts, aux_files):
            for kind, info in sorted(group.items()):
                fname = str(info.get("file") or "")
                if not fname or Path(fname).name != fname:
                    shutil.rmtree(local_dir, ignore_errors=True)
                    stats["download_elapsed_s"] = round(time.time() - t0, 2)
                    return False, f"remote_v2_unsafe_filename:{kind}", None, stats
                files_to_fetch.append(fname)

        for fname in files_to_fetch:
            dst = local_dir / fname
            fproc = self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{fname}",
                    str(dst),
                ],
                timeout=1800,
                check=False,
            )
            if fproc.returncode != 0 or not dst.is_file():
                shutil.rmtree(local_dir, ignore_errors=True)
                stats["download_elapsed_s"] = round(time.time() - t0, 2)
                return False, f"remote_v2_download_failed:{fname}", None, stats
            stats["files_downloaded"].append(fname)
            stats["downloaded_bytes"] += dst.stat().st_size

        stats["download_elapsed_s"] = round(time.time() - t0, 2)
        ok, reason, verified_man = verify_exchange_cache_dir(
            local_dir,
            exchange=exchange,
            cache_role=cache_role,
            base_symbol=base_symbol,
            date_utc=date_utc,
            source_sha256=source_sha256,
            converter_sha256=converter_sha256,
            converter_version=converter_version,
            contract_spec_sha256=contract_spec_sha256,
            tier=tier,
            expected_qa_rules_sha=expected_qa_rules_sha,
            cross_day_seed_sha256=seed_sha or None,
        )
        if not ok or verified_man is None:
            shutil.rmtree(local_dir, ignore_errors=True)
            return False, f"remote_v2_verify_failed:{reason}", None, stats
        return True, "remote_cache_v2_hit_verified", verified_man, stats

    def upload_and_verify_exchange_cache_dir(
        self,
        local_dir: Path,
        *,
        manifest: dict[str, Any],
    ) -> dict[str, Any]:
        """Upload decoupled per-exchange v2 cache atomically without silently overwriting existing versions."""
        local_dir = Path(local_dir)
        tier = str(manifest["tier"])
        remote_dir = self.remote_exchange_cache_dir(
            exchange=str(manifest["exchange"]),
            base_symbol=str(manifest["base_symbol"]),
            date_utc=str(manifest["date_utc"]),
            cache_key=str(manifest["cache_key"]),
            tier=tier,
        )
        data_files: list[str] = []
        for group in (manifest.get("artifacts") or {}, manifest.get("aux_files") or {}):
            for kind in sorted(group.keys()):
                fname = str(group[kind]["file"])
                if Path(fname).name != fname:
                    raise ValueError(f"unsafe v2 filename: {fname!r}")
                data_files.append(fname)
        ordered_files = [*data_files, CACHE_MANIFEST_FILE]

        local_meta: dict[str, dict[str, Any]] = {}
        for fname in ordered_files:
            fpath = local_dir / fname
            if not fpath.is_file():
                raise FileNotFoundError(f"missing local v2 cache file before upload: {fpath}")
            local_meta[fname] = {
                "bytes": fpath.stat().st_size,
                "md5": md5_file(fpath),
                "sha256": sha256_file(fpath),
            }

        # Guard against silent overwrite: inspect existing remote files first
        existing_entries = self.list_remote_files(remote_dir)
        if existing_entries:
            by_name_ex = {str(e.get("Name") or ""): e for e in existing_entries}
            if CACHE_MANIFEST_FILE in by_name_ex:
                all_match = True
                for fname in ordered_files:
                    ent = by_name_ex.get(fname)
                    exp = local_meta[fname]
                    r_size = int(ent.get("Size", -1)) if ent else -1
                    r_md5 = str((ent.get("Hashes") or {}).get("md5") or "").lower() if ent else ""
                    if r_size != exp["bytes"] or (r_md5 and r_md5 != exp["md5"]):
                        all_match = False
                        break
                if all_match:
                    return {
                        "uploaded": False,
                        "already_present": True,
                        "verified": True,
                        "schema": CACHE_SCHEMA_V2,
                        "tier": tier,
                        "remote_dir": remote_dir,
                        "cache_key": str(manifest["cache_key"]),
                        "upload_throttle_flags": self.upload_throttle_flags(),
                        "upload_elapsed_s": 0.0,
                        "verify_elapsed_s": 0.0,
                        "total_bytes": sum(v["bytes"] for v in local_meta.values()),
                        "files": {
                            f: {"bytes": m["bytes"], "md5": m["md5"], "sha256": m["sha256"], "verified": True}
                            for f, m in local_meta.items()
                        },
                        "manifest_roundtrip_sha256_verified": True,
                    }
                raise RuntimeError(
                    f"refusing to silently overwrite existing remote v2 cache with mismatched content: {remote_dir}"
                )

        t0 = time.time()
        self._run_rclone(
            ["mkdir", *self.download_throttle_flags(), f"{CACHE_REMOTE_NAME}:{remote_dir}"],
            timeout=300,
            check=True,
        )
        for fname in ordered_files:
            fpath = local_dir / fname
            self._run_rclone(
                [
                    "copyto",
                    *self.upload_throttle_flags(),
                    *self._retry_flags(),
                    str(fpath),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{fname}",
                ],
                timeout=3600,
                check=True,
            )
        upload_elapsed = round(time.time() - t0, 2)

        t_ver = time.time()
        remote_entries = self.list_remote_files(remote_dir)
        by_name = {str(e.get("Name") or ""): e for e in remote_entries}
        verified_files: dict[str, dict[str, Any]] = {}
        for fname in ordered_files:
            entry = by_name.get(fname)
            if entry is None:
                raise RuntimeError(f"post-upload v2 verification failed: missing {remote_dir}/{fname}")
            r_size = int(entry.get("Size", -1))
            r_md5 = str((entry.get("Hashes") or {}).get("md5") or "").lower()
            exp = local_meta[fname]
            if r_size != exp["bytes"]:
                raise RuntimeError(f"post-upload v2 size mismatch for {fname}: {r_size} != {exp['bytes']}")
            if not r_md5 or r_md5 != exp["md5"]:
                raise RuntimeError(f"post-upload v2 MD5 mismatch for {fname}: {r_md5!r} != {exp['md5']!r}")
            verified_files[fname] = {
                "bytes": r_size,
                "md5": r_md5,
                "sha256": exp["sha256"],
                "verified": True,
            }

        with tempfile.TemporaryDirectory(prefix="tokyo_l2_v2_manifest_verify_") as td:
            dl_manifest = Path(td) / CACHE_MANIFEST_FILE
            self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{remote_dir}/{CACHE_MANIFEST_FILE}",
                    str(dl_manifest),
                ],
                timeout=300,
                check=True,
            )
            if sha256_file(dl_manifest) != local_meta[CACHE_MANIFEST_FILE]["sha256"]:
                raise RuntimeError("post-upload v2 manifest roundtrip SHA-256 mismatch")

        verify_elapsed = round(time.time() - t_ver, 2)
        return {
            "uploaded": True,
            "already_present": False,
            "verified": True,
            "schema": CACHE_SCHEMA_V2,
            "tier": tier,
            "remote_dir": remote_dir,
            "cache_key": str(manifest["cache_key"]),
            "upload_throttle_flags": self.upload_throttle_flags(),
            "upload_elapsed_s": upload_elapsed,
            "verify_elapsed_s": verify_elapsed,
            "total_bytes": sum(v["bytes"] for v in verified_files.values()),
            "files": verified_files,
            "manifest_roundtrip_sha256_verified": True,
        }

    # ------------------------------------------------------------------
    # Cross-day verified L2 book seed persistence (`converted_hbt/_cross_day_seeds/...`)
    # ------------------------------------------------------------------

    def remote_cross_day_seed_dir(
        self,
        *,
        exchange: str,
        base_symbol: str,
        source_date_utc: str,
    ) -> str:
        return "/".join([FORMAL_DECOUPLED_PREFIX, "_cross_day_seeds", exchange, base_symbol, source_date_utc])

    def remote_cross_day_seed_file(
        self,
        *,
        exchange: str,
        base_symbol: str,
        source_date_utc: str,
    ) -> tuple[str, str]:
        rdir = self.remote_cross_day_seed_dir(
            exchange=exchange, base_symbol=base_symbol, source_date_utc=source_date_utc,
        )
        fname = f"cross_day_seed_{exchange}_{base_symbol}_{source_date_utc}.json"
        return rdir, fname

    def upload_and_verify_cross_day_seed(
        self,
        local_seed_path: Path,
        *,
        exchange: str,
        base_symbol: str,
        source_date_utc: str,
    ) -> dict[str, Any]:
        """Upload a verified end-of-day L2 seed JSON to `gdrive_cache` and verify MD5 + SHA-256."""
        local_seed_path = Path(local_seed_path)
        if not local_seed_path.is_file():
            raise FileNotFoundError(f"missing local cross-day seed file: {local_seed_path}")
        rdir, fname = self.remote_cross_day_seed_file(
            exchange=exchange, base_symbol=base_symbol, source_date_utc=source_date_utc,
        )
        local_bytes = local_seed_path.stat().st_size
        local_md5 = md5_file(local_seed_path)
        local_sha = sha256_file(local_seed_path)

        t0 = time.time()
        self._run_rclone(
            ["mkdir", *self.download_throttle_flags(), f"{CACHE_REMOTE_NAME}:{rdir}"],
            timeout=300,
            check=True,
        )
        self._run_rclone(
            [
                "copyto",
                *self.upload_throttle_flags(),
                *self._retry_flags(),
                str(local_seed_path),
                f"{CACHE_REMOTE_NAME}:{rdir}/{fname}",
            ],
            timeout=600,
            check=True,
        )
        upload_elapsed = round(time.time() - t0, 2)

        t_ver = time.time()
        remote_entries = self.list_remote_files(rdir)
        entry = next((e for e in remote_entries if str(e.get("Name") or "") == fname), None)
        if entry is None:
            raise RuntimeError(f"cross-day seed verification failed: missing {rdir}/{fname}")
        r_size = int(entry.get("Size", -1))
        r_md5 = str((entry.get("Hashes") or {}).get("md5") or "").lower()
        if r_size != local_bytes or (r_md5 and r_md5 != local_md5):
            raise RuntimeError(
                f"cross-day seed mismatch for {fname}: size={r_size}/{local_bytes}, md5={r_md5}/{local_md5}"
            )
        with tempfile.TemporaryDirectory(prefix="tokyo_l2_seed_verify_") as td:
            dl = Path(td) / fname
            self._run_rclone(
                [
                    "copyto",
                    *self.download_throttle_flags(),
                    *self._retry_flags(),
                    f"{CACHE_REMOTE_NAME}:{rdir}/{fname}",
                    str(dl),
                ],
                timeout=300,
                check=True,
            )
            if sha256_file(dl) != local_sha:
                raise RuntimeError(f"cross-day seed roundtrip SHA-256 mismatch for {fname}")
        return {
            "uploaded": True,
            "verified": True,
            "remote_path": f"{rdir}/{fname}",
            "bytes": local_bytes,
            "md5": local_md5,
            "file_sha256": local_sha,
            "upload_elapsed_s": upload_elapsed,
            "verify_elapsed_s": round(time.time() - t_ver, 2),
        }

    def try_fetch_verified_cross_day_seed(
        self,
        local_seed_path: Path,
        *,
        exchange: str,
        base_symbol: str,
        source_date_utc: str,
    ) -> tuple[bool, str, dict[str, Any] | None]:
        """Download a cross-day L2 seed JSON from `gdrive_cache` and verify its internal payload SHA-256."""
        local_seed_path = Path(local_seed_path)
        local_seed_path.parent.mkdir(parents=True, exist_ok=True)
        rdir, fname = self.remote_cross_day_seed_file(
            exchange=exchange, base_symbol=base_symbol, source_date_utc=source_date_utc,
        )
        proc = self._run_rclone(
            [
                "copyto",
                *self.download_throttle_flags(),
                *self._retry_flags(),
                f"{CACHE_REMOTE_NAME}:{rdir}/{fname}",
                str(local_seed_path),
            ],
            timeout=300,
            check=False,
        )
        if proc.returncode != 0 or not local_seed_path.is_file():
            if local_seed_path.exists():
                local_seed_path.unlink()
            return False, "remote_cross_day_seed_miss", None
        try:
            doc = json.loads(local_seed_path.read_text(encoding="utf-8"))
        except Exception as exc:
            local_seed_path.unlink(missing_ok=True)
            return False, f"unreadable_cross_day_seed:{type(exc).__name__}", None
        if doc.get("schema") != "tokyo_l2_cross_day_book_seed_v1":
            return False, f"invalid_seed_schema:{doc.get('schema')}", None
        if (
            doc.get("exchange") != exchange
            or doc.get("base_symbol") != base_symbol
            or doc.get("source_date_utc") != source_date_utc
        ):
            return False, "seed_identity_mismatch", None
        core = {k: doc[k] for k in sorted(doc.keys()) if k != "seed_payload_sha256"}
        calc = hashlib.sha256(
            json.dumps(core, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        ).hexdigest()
        if calc != str(doc.get("seed_payload_sha256") or ""):
            return False, "seed_payload_sha256_mismatch", None
        return True, "remote_cross_day_seed_verified", doc


