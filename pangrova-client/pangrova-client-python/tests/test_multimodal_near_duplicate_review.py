"""Exercise the real external review command with re-encoded, distinct image bytes."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from PIL import Image


class NearDuplicateReviewTest(unittest.TestCase):
    script = Path(__file__).resolve().parents[3] / "examples/python/multimodal_near_duplicate_review.py"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        original = Image.new("L", (64, 64))
        original.putdata([x * 4 for _ in range(64) for x in range(64)])
        original.save(self.root / "capture.png")
        original.save(self.root / "reencoded.jpg", quality=52, optimize=True)
        original.transpose(Image.Transpose.ROTATE_180).save(self.root / "rotated.png")
        similar = Image.new("RGB", original.size)
        similar.putdata([(x * 3, 30, 90) for _ in range(64) for x in range(64)])
        similar.save(self.root / "unrelated.png")
        filenames = ("capture.png", "reencoded.jpg", "rotated.png", "unrelated.png")
        self.spec = {
            "generation": "review-2026-12",
            "threshold": 4,
            "members": [{"id": name.split(".")[0], "name": name,
                         "sha256": hashlib.sha256((self.root / name).read_bytes()).hexdigest()}
                        for name in filenames],
            "reviews": [{"members": ["capture", "reencoded"], "duplicate": True},
                        {"members": ["capture", "rotated"], "duplicate": True},
                        {"members": ["capture", "unrelated"], "duplicate": False},
                        {"members": ["rotated", "unrelated"], "duplicate": False}],
        }

    def invoke(self, name):
        inp, out = self.root / "inputs.json", self.root / name
        inp.write_text(json.dumps(self.spec), encoding="utf-8")
        process = subprocess.run([sys.executable, str(self.script), "--source-dir", str(self.root),
                                  "--review", str(inp), "--report", str(out)],
                                 capture_output=True, text=True, timeout=20, check=False)
        return process, json.loads(out.read_text(encoding="utf-8")) if out.exists() else None

    def test_real_reencoding_collision_and_missed_duplicate(self):
        run, report = self.invoke("one.json")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertNotEqual(report["contentSha256"]["capture"], report["contentSha256"]["reencoded"])
        self.assertEqual(report["labeledNearDuplicateMetrics"], {
            "truePositive": 1, "falsePositive": 1, "falseNegative": 1, "trueNegative": 1,
            "precision": 0.5, "recall": 0.5,
        })
        self.assertEqual([cohort["members"] for cohort in report["cohorts"]],
                         [["capture", "reencoded"], ["capture", "rotated"]])
        self.assertTrue(all(cohort["kind"] == "REVIEWED_NEAR_DUPLICATE" for cohort in report["cohorts"]))
        self.spec["members"].reverse()
        self.spec["reviews"].reverse()
        for row in self.spec["reviews"]:
            row["members"].reverse()
        reordered, other = self.invoke("two.json")
        self.assertEqual(reordered.returncode, 0, reordered.stderr)
        self.assertEqual(report, other)
        self.spec["generation"] = "different-generation"
        changed, new = self.invoke("three.json")
        self.assertEqual(changed.returncode, 0, changed.stderr)
        self.assertNotEqual(report["cohorts"][0]["evidenceSha256"], new["cohorts"][0]["evidenceSha256"])

    def test_unreviewed_candidate_never_becomes_a_cohort_and_overflow_fails_closed(self):
        del self.spec["reviews"][2]
        run, report = self.invoke("unreviewed.json")
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertIn(["capture", "unrelated"], [item["members"] for item in report["candidates"]])
        self.assertNotIn("unrelated", {member for item in report["cohorts"] for member in item["members"]})
        self.assertEqual(report["labeledNearDuplicateMetrics"]["falsePositive"], 0)

        self.spec["members"] = [{"id": f"image{i}", "name": "capture.png", "sha256": "0" * 64}
                                for i in range(131)]
        self.spec["reviews"] = [{"members": ["image0", f"image{i}"], "duplicate": True}
                                for i in range(1, 130)]
        self.spec["reviews"].append({"members": ["image0", "image130"], "duplicate": False})
        overflow, report = self.invoke("overflow.json")
        self.assertNotEqual(overflow.returncode, 0)
        self.assertIn("frozen policy cohort limit", overflow.stderr)
        self.assertIsNone(report)
        self.spec["members"] = self.spec["members"] * 2
        overflow, report = self.invoke("roster-overflow.json")
        self.assertNotEqual(overflow.returncode, 0)
        self.assertIn("roster size", overflow.stderr)
        self.assertIsNone(report)

    def test_refuses_unexpected_bytes_or_unlabeled_truth(self):
        self.spec["members"][0]["sha256"] = "0" * 64
        run, report = self.invoke("invalid.json")
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("Image bytes do not match the frozen roster", run.stderr)
        self.assertIsNone(report)
        self.spec["reviews"] = self.spec["reviews"][:1]
        run, report = self.invoke("unlabeled.json")
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("both independent label classes", run.stderr)
        self.assertIsNone(report)
