#!/usr/bin/env python3
"""Unit tests for decoupled per-exchange v2 cache (`tokyo_l2_converted_cache_v2`)."""
from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "scripts") not in sys.path:
    sys.path.insert(0, str(ROOT / "scripts"))

import tokyo_l2_bt_cache as btc  # noqa: E402
import tokyo_l2_gdrive_cache as gdc  # noqa: E402
from scripts.test_tokyo_l2_gdrive_cache import _install_fake_rclone  # noqa: E402


class TestDecoupledCacheV2(unittest.TestCase):
    def _sample_conf(self, tmp: Path) -> Path:
        tok = json.dumps({
            "access_token": "ya29.fake_access_token_123456",
            "refresh_token": "1//fake_refresh_token_abcdef",
            "token_type": "Bearer",
            "expiry": "2099-01-01T00:00:00Z",
        }, separators=(",", ":"))
        conf = tmp / "gdrive_cache.rclone.conf"
        conf.write_text(
            f"[gdrive_cache]\ntype = drive\nscope = drive.file\n"
            f"root_folder_id = {gdc.DEFAULT_CACHE_FOLDER_ID}\ntoken = {tok}\n",
            encoding="utf-8",
        )
        return conf

    def test_v2_decoupled_signal_and_maker_upload_reuse_and_no_silent_overwrite(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_s:
            tmp = Path(tmp_s)
            (tmp / "bin").mkdir()
            (tmp / "remote").mkdir()
            fake_rclone = _install_fake_rclone(tmp / "bin", tmp / "remote", tmp / "rclone.log")
            conf = self._sample_conf(tmp)
            client = gdc.GDriveCacheClient(conf, rclone_bin=str(fake_rclone))

            # 1) Signal BBO (Binance BTC) — shared across gate/bybit/bitget
            bin_dir = tmp / "bin_local"
            bin_dir.mkdir()
            (bin_dir / "binance_bbo_BTC_20261123.npz").write_bytes(b"FAKE_BINANCE_BBO_NPZ")
            (bin_dir / "binance_bbo_report.json").write_text('{"status": "ok"}\n', encoding="utf-8")
            bin_man = btc.write_exchange_cache_manifest(
                bin_dir,
                exchange="binance_futures",
                cache_role="signal_bbo",
                base_symbol="BTC",
                date_utc="2026-11-23",
                source_sha256="src_bin_sha",
                source_partition_count=96,
                converter_sha256="conv_sha",
                converter_version="stream_convert_v3_v2",
                artifacts_spec={"binance_bbo": {"file": "binance_bbo_BTC_20261123.npz", "rows": 123}},
                report_file="binance_bbo_report.json",
                stream_status="ok",
                tier="formal",
                archive_revision_digest="arch_rev_1",
                qa_binding={"expected_protocol_rules_sha": "rules_sha_1"},
                eligibility_status="formal_eligible",
            )

            up = client.upload_and_verify_exchange_cache_dir(bin_dir, manifest=bin_man)
            self.assertTrue(up["uploaded"])
            self.assertTrue(up["verified"])
            self.assertTrue(up["remote_dir"].startswith("converted_hbt/binance_futures/BTC/2026-11-23/"))

            # Idempotent re-upload of exact same content does NOT re-upload
            up2 = client.upload_and_verify_exchange_cache_dir(bin_dir, manifest=bin_man)
            self.assertFalse(up2["uploaded"])
            self.assertTrue(up2["already_present"])

            # Mutated local artifact with same cache_key must REFUSE silent overwrite!
            (bin_dir / "binance_bbo_BTC_20261123.npz").write_bytes(b"DIFFERENT_CONTENT_XXX")
            with self.assertRaisesRegex(RuntimeError, "silently overwrite"):
                client.upload_and_verify_exchange_cache_dir(bin_dir, manifest=bin_man)

            # Clean-dir fetch verifies SHA-256 and expected_qa_rules_sha
            dl_dir = tmp / "dl_bin"
            ok, reason, dl_man, _ = client.try_fetch_verified_exchange_cache(
                dl_dir,
                exchange="binance_futures",
                cache_role="signal_bbo",
                base_symbol="BTC",
                date_utc="2026-11-23",
                source_sha256="src_bin_sha",
                converter_sha256="conv_sha",
                converter_version="stream_convert_v3_v2",
                tier="formal",
                expected_qa_rules_sha="rules_sha_1",
            )
            self.assertTrue(ok, reason)
            self.assertEqual(reason, "remote_cache_v2_hit_verified")
            self.assertEqual(dl_man["cache_key"], bin_man["cache_key"])

            # QA rules digest mismatch must fail closed!
            dl_dir2 = tmp / "dl_bin_bad_rules"
            ok_bad, reason_bad, _, _ = client.try_fetch_verified_exchange_cache(
                dl_dir2,
                exchange="binance_futures",
                cache_role="signal_bbo",
                base_symbol="BTC",
                date_utc="2026-11-23",
                source_sha256="src_bin_sha",
                converter_sha256="conv_sha",
                converter_version="stream_convert_v3_v2",
                tier="formal",
                expected_qa_rules_sha="WRONG_RULES_SHA",
            )
            self.assertFalse(ok_bad)
            self.assertIn("expected_protocol_rules_sha", reason_bad)

    def test_v2_formal_vs_diagnostic_isolation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_s:
            d = Path(tmp_s)
            (d / "binance_bbo.npz").write_bytes(b"X")
            (d / "report.json").write_text('{"status":"ok_with_known_gaps"}\n', encoding="utf-8")
            # Formal tier refuses ok_with_known_gaps!
            with self.assertRaisesRegex(ValueError, "formal cache manifest"):
                btc.write_exchange_cache_manifest(
                    d,
                    exchange="binance_futures",
                    cache_role="signal_bbo",
                    base_symbol="BTC",
                    date_utc="2026-11-25",
                    source_sha256="s",
                    source_partition_count=96,
                    converter_sha256="c",
                    converter_version="v3",
                    artifacts_spec={"binance_bbo": {"file": "binance_bbo.npz", "rows": 1}},
                    report_file="report.json",
                    stream_status="ok_with_known_gaps",
                    tier="formal",
                )
            # Diagnostic tier allows it and produces a distinct cache_key & remote prefix!
            diag_man = btc.write_exchange_cache_manifest(
                d,
                exchange="binance_futures",
                cache_role="signal_bbo",
                base_symbol="BTC",
                date_utc="2026-11-25",
                source_sha256="s",
                source_partition_count=96,
                converter_sha256="c",
                converter_version="v3",
                artifacts_spec={"binance_bbo": {"file": "binance_bbo.npz", "rows": 1}},
                report_file="report.json",
                stream_status="ok_with_known_gaps",
                tier="diagnostic",
            )
            formal_key = btc.compute_exchange_cache_key(
                exchange="binance_futures", cache_role="signal_bbo", base_symbol="BTC",
                date_utc="2026-11-25", source_sha256="s", converter_sha256="c",
                converter_version="v3", tier="formal",
            )
            self.assertNotEqual(diag_man["cache_key"], formal_key)


if __name__ == "__main__":
    unittest.main()
