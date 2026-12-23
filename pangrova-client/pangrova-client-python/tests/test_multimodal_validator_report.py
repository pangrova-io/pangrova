"""Cross-language producer report identity and bounded shape; no model execution claim."""

import hashlib
import json
from pathlib import Path
import subprocess
import struct
import sys
import tempfile
import unittest

_SCRIPT = Path(__file__).resolve().parents[3] / "examples/python/multimodal_validator_report.py"


def observation(member, sha, present, missing, clock, suffix):
    return {"memberId": member, "sliceSha256": sha * 64, "mediaValid": True, "sourceAllowed": True,
            "labelConsistent": True, "requiredFields": 10, "presentFields": present, "expectedSensors": 2,
            "missingSensors": missing, "clockDeviationNanos": clock, "category": "cat-" + suffix,
            "source": "src-" + suffix, "region": "region-" + suffix, "scene": "scene-" + suffix}


class ValidatorReportTest(unittest.TestCase):
    def setUp(self):
        producer = hashlib.sha256()
        for value in ("dataset-media-validator-producer-v1", "tenant-a", "fixture-owner"):
            data = value.encode("utf-8")
            producer.update(struct.pack(">i", len(data)))
            producer.update(data)
        self.spec = {"producerIdentitySha256": producer.hexdigest(),
                     "validatorArtifactSha256": "a" * 64,
                     "thresholds": {"minimumMemberRequiredPpm": 800000, "minimumRequiredPpm": 900000,
                                    "maximumMemberMissingSensorPpm": 500000, "maximumMissingSensorPpm": 250000,
                                    "maximumClockDeviationNanos": 5, "minimumCategories": 2, "minimumSources": 2,
                                    "minimumRegions": 2, "minimumScenes": 2},
                     "members": [observation("样本一", "1", 8, 1, 5, "a"),
                                 observation("sample-b", "2", 10, 0, 4, "b")]}

    def run_report(self):
        with tempfile.TemporaryDirectory() as directory:
            source, report = Path(directory) / "source.json", Path(directory) / "report.json"
            source.write_text(json.dumps(self.spec), encoding="utf-8")
            result = subprocess.run([sys.executable, str(_SCRIPT), "--observations", str(source), "--report",
                                     str(report)], check=False, capture_output=True, text=True, timeout=10)
            return result, json.loads(report.read_text(encoding="utf-8")) if report.exists() else None

    def test_canonical_golden_and_ordered_roster(self):
        result, report = self.run_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([row["memberId"] for row in report["members"]], ["sample-b", "样本一"])
        self.assertEqual(report["reportSha256"],
                         "c9e8784c4c65e4ff4e4262eb216c9deeb247a5075a1ec1d65b901400ddd97f75")
        self.spec["members"].reverse()
        replay, same = self.run_report()
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(report, same)
        self.spec["members"][0]["sourceAllowed"] = False
        changed, different = self.run_report()
        self.assertEqual(changed.returncode, 0, changed.stderr)
        self.assertNotEqual(report["reportSha256"], different["reportSha256"])
        # The producer serializer does not substitute its own publication decision.
        self.assertNotIn("decision", different)

    def test_time_coverage_golden_and_source_binding(self):
        self.spec["thresholds"]["timeCoverage"] = dict(windowStartEpochMillis=1000, windowEndEpochMillis=4000,
                                                          bucketMillis=1000, minimumBuckets=2)
        for item, epoch in zip(self.spec["members"], (1000, 2000)):
            item["eventTime"] = dict(epochMillis=epoch, evidenceSliceSha256=item["sliceSha256"])
        result, report = self.run_report()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(report["reportSha256"],
                         "c2c60aafea53ac4d550f48822dfb9712a4118c6247a8abf64fe00ceea668aab8")
        self.spec["members"][0]["eventTime"]["evidenceSliceSha256"] = "2" * 64
        self.assertNotEqual(self.run_report()[0].returncode, 0)
        del self.spec["members"][0]["eventTime"]
        self.assertNotEqual(self.run_report()[0].returncode, 0)

    def test_rejects_invalid_shapes_and_duplicate_observations(self):
        self.spec["members"][0]["requiredFields"] = True
        invalid, absent = self.run_report()
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIsNone(absent)
        self.spec["members"][0]["requiredFields"] = 10
        self.spec["members"].append(self.spec["members"][0])
        duplicate, absent = self.run_report()
        self.assertNotEqual(duplicate.returncode, 0)
        self.assertIsNone(absent)
