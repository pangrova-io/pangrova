"""Verify the external preflight entry point before any deployment publication request."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


def member(name, group, split, start, stop, **overrides):
    return {"sample_id": name, "group_id": group, "split": split, "start_ns": start, "stop_ns": stop,
            "source_id": "camera", "source_version": "v1", "source_clock": "utc",
            "sha256": hashlib.sha256(name.encode()).hexdigest(), "calibration_version": "c1",
            "label_version": "l1", "media_verified": True} | overrides


class ReleasePreflightTest(unittest.TestCase):
    script = Path(__file__).resolve().parents[3] / "examples/python/multimodal_release_preflight.py"

    def run_cli(self, rows, *, policy="p1"):
        with tempfile.TemporaryDirectory() as temp:
            work = Path(temp)
            inputs, rules, report = [work / name for name in ("members.json", "policy.json", "report.json")]
            inputs.write_text(rows if isinstance(rows, str) else json.dumps(rows), encoding="utf-8")
            rules.write_text(json.dumps({"version": policy, "allowed_sources": ["camera"]}), encoding="utf-8")
            run = subprocess.run([sys.executable, str(self.script), "--members", str(inputs),
                                  "--policy", str(rules), "--report", str(report)],
                                 capture_output=True, text=True, timeout=20)
            return run, json.loads(report.read_text()) if report.exists() else None

    def test_reproducible_digest_and_half_open_boundary(self):
        rows = [member("A", "drive-one", "train", 0, 10), member("B", "drive-two", "validation", 10, 20)]
        run, expected = self.run_cli(rows)
        self.assertEqual((run.returncode, expected["decision"], expected["issues"]), (0, "PASS", []))
        self.assertEqual(self.run_cli(list(reversed(rows)))[1], expected)
        changed_rows = [rows[0] | {"calibration_version": "c2"}, rows[1]]
        self.assertNotEqual(self.run_cli(changed_rows)[1]["candidate_sha256"], expected["candidate_sha256"])
        self.assertNotEqual(self.run_cli(rows, policy="p2")[1]["policy_sha256"], expected["policy_sha256"])

    def test_leakage_blocks_candidate_with_explicit_reasons(self):
        first = member("A", "episode-1", "train", 0, 99)
        second = member("B", "episode-2", "train", 10, 11)
        third = member("C", "episode-1", "validation", 25, 30, sha256=first["sha256"])
        fourth = member("D", "episode-4", "test", 0, 8, source_id="blocked-camera", media_verified=False)
        run, report = self.run_cli([first, second, third, fourth])
        self.assertNotEqual(run.returncode, 0)
        self.assertEqual(report["decision"], "BLOCK")
        self.assertEqual({(issue["code"], issue["sample_id"]) for issue in report["issues"]}, {
            ("group_across_splits", "C"), ("duplicate_bytes_across_splits", "C"),
            ("time_overlap_across_splits", "C"), ("unapproved_source", "D"), ("media_unverified", "D"),
        })

    def test_wrong_source_clock_is_not_silently_used_to_compare_event_ranges(self):
        rows = [member("A", "one", "train", 0, 10),
                member("B", "two", "validation", 0, 10, source_clock="device-clock")]
        run, payload = self.run_cli(rows)
        self.assertNotEqual(run.returncode, 0)
        self.assertEqual(payload["decision"], "BLOCK")
        self.assertEqual({item["code"] for item in payload["issues"]}, {"clock_mapping_missing_across_splits"})

    def test_malformed_ambiguous_or_overflowing_manifest_fails_before_report(self):
        sample = member("A", "episode-1", "train", 0, 99)
        duplicate_keys = json.dumps([sample]).replace('"sample_id": "A"', '"sample_id": "A", "sample_id": "X"')
        for manifest in ([sample, sample], [sample | {"start_ns": True}], [sample | {"stop_ns": 1 << 63}],
                         [sample | {"sha256": None}], [sample | {"untrusted": 1}], duplicate_keys):
            run, report = self.run_cli(manifest)
            self.assertNotEqual(run.returncode, 0)
            self.assertIsNone(report)
