from decimal import Decimal
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("qualification", Path(__file__).resolve().parents[3] / "pangrova-testing/pangrova-testing-benchmark/scripts/jmh-fork-qualification.py")
q = importlib.util.module_from_spec(spec)
spec.loader.exec_module(q)


class Qualification(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.a = Path(self.tmp.name) / "base.json"
        self.b = Path(self.tmp.name) / "candidate.json"
        self.a.write_text(json.dumps(self.case_list(100, 100)))

    def case_list(self, first, second, total=36):
        return [{
            "benchmark": f"Benchmark.case{i}", "mode": "thrpt",
            "jdkVersion": "17", "jmhVersion": "1.37", "vmName": "fixture", "vmVersion": "fixture",
            "warmupTime": "2 s", "measurementTime": "3 s",
            "threads": 1, "forks": 2, "warmupIterations": 2, "warmupBatchSize": 1,
            "measurementIterations": 3, "measurementBatchSize": 1, "jvmArgs": [],
            "primaryMetric": {"score": (first + second) / 2, "scoreUnit": "ops/s",
                              "rawData": [[first] * 3, [second] * 3]}
        } for i in range(total)]

    def run_case(self, a, b, same):
        self.a.write_text(json.dumps(self.case_list(*a)))
        self.b.write_text(json.dumps(self.case_list(*b)))
        return q.classify(self.a, self.b, same)

    def test_stability_target_and_literal_directional_threshold(self):
        self.assertEqual(self.run_case((100, 100), (105, 105), True)["outcome"], "PASS")
        self.assertEqual(self.run_case((100, 100), (110, 110), True)["outcome"], "MEASUREMENT_REVIEW_REQUIRED")
        self.assertEqual(self.run_case((100, 100), (89, 89), True)["outcome"], "MEASUREMENT_UNQUALIFIED")
        self.assertEqual(self.run_case((100, 100), (90, 90), False)["outcome"], "PASS")
        self.assertEqual(self.run_case((100, 100), (89, 89), False)["outcome"], "REGRESSION")

    def test_common_drift_is_not_hidden_by_identical_pooled_scores(self):
        for equivalent in (True, False):
            result = self.run_case((100, 60), (100, 60), equivalent)
            self.assertEqual(result["outcome"], "MEASUREMENT_UNQUALIFIED")
            self.assertTrue(result["cases"][0]["common_direction_over_10_percent"])
            self.assertEqual(result["cases"][0]["pooled_delta"], Decimal("0"))
        self.assertEqual(self.run_case((100, 60), (85, 49), False)["outcome"], "REGRESSION")
        self.assertEqual(self.run_case((100, 60), (85, 49), False)["qualification"], "MEASUREMENT_UNQUALIFIED")

    def test_positive_different_binary_does_not_fail_if_both_roles_stable(self):
        self.assertEqual(self.run_case((100, 100), (120, 120), False)["outcome"], "PASS")

    def test_cross_fork_boundary_and_missing_cases_never_pass(self):
        r = self.run_case((100, 104), (91, 95), False)
        self.assertEqual(r["outcome"], "MEASUREMENT_REVIEW_REQUIRED")
        self.assertTrue(r["cases"][0]["cross_fork_boundary_uncertain"])
        self.b.write_text(json.dumps(self.case_list(100, 100, total=35)))
        with self.assertRaisesRegex(ValueError, "BENCHMARK_SET_MISMATCH"):
            q.classify(self.a, self.b, True)

    def test_corrupt_pooled_score_fails(self):
        data = self.case_list(100, 100)
        data[0]["primaryMetric"]["score"] = 95
        self.b.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "pooled score differs"):
            q.classify(self.a, self.b, True)

    def test_forged_or_missing_phase_evidence_never_qualifies(self):
        directory = self.a.parent
        old, new = "a" * 64, "b" * 64
        (directory / "harness-sha256.txt").write_text(f"{old}  base.jar\n{new}  candidate.jar\n")
        roles = ("base", "candidate", "candidate", "base")
        phases = []
        for index, role in enumerate(roles, 1):
            name = f"phase{index}-{role}"
            phase = directory / f"{name}.resources.jsonl"
            rows = [
                {"metadata": {"phase": name, "jar_sha256": old if role == "base" else new,
                              "expected_cpu": 0, "collector_affinity": [0, 1]}},
                {"sample": {}},
                {"summary": {"status": 0, "sample_count": 2,
                             "available_samples": {"cpu_ticks": 2, "throttled_usec": 2}}},
            ]
            phase.write_text("".join(json.dumps(row) + "\n" for row in rows))
            phases.append((phase, rows))
        self.assertEqual(q.associated_hashes(directory), (old, new))
        phase, rows = phases[-1]
        rows[0]["metadata"]["jar_sha256"] = new
        phase.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaisesRegex(ValueError, "executable"):
            q.associated_hashes(directory)
        rows[0]["metadata"]["jar_sha256"] = old
        rows[0]["metadata"]["expected_cpu"] = 1
        phase.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaisesRegex(ValueError, "different logical CPUs"):
            q.associated_hashes(directory)
        rows[0]["metadata"]["expected_cpu"] = 0
        rows[-1]["summary"]["available_samples"]["throttled_usec"] = 0
        phase.write_text("".join(json.dumps(row) + "\n" for row in rows))
        with self.assertRaisesRegex(ValueError, "unavailable CPU or cgroup telemetry"):
            q.associated_hashes(directory)


if __name__ == "__main__":
    unittest.main()
