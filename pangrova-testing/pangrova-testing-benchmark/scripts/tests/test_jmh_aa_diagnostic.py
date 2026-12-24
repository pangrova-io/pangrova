import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SCRIPT = Path(__file__).resolve().parents[1] / "diagnose-jmh-aa.py"
SPEC = importlib.util.spec_from_file_location("jmh_aa_diagnostic", SCRIPT)
DIAG = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DIAG)


class DiagnosticTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.dir = Path(self.temp.name)
        self.base = self.dir / "base.jar"
        self.candidate = self.dir / "candidate.jar"
        self.base.write_bytes(b"exact")
        self.candidate.write_bytes(b"exact")
        cases = [{"benchmark": name, "params": {param: value}, "mode": "thrpt"}
                 for name, param, value, _ in DIAG.ROSTER]
        cases.extend({"benchmark": "org.example.Benchmark.case" + str(i), "params": {}, "mode": "thrpt"}
                     for i in range(33))
        self.schedule = {"schema": 1, "cpu": 0,
                         "jars": {"base.jar": DIAG.digest(self.base), "candidate.jar": DIAG.digest(self.candidate)},
                         "cases": cases}
        self.report = {"outcome": DIAG.QUALIFICATION, "byte_identical_jar_sha256": True,
                       "compared": 36, "regressions": 0, "unqualified": 1,
                       "cases": [{**case, "qualification": DIAG.QUALIFICATION if i == 0 else "PASS"}
                                 for i, case in enumerate(cases)]}

    def test_fixed_roster_counterbalanced(self):
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), DIAG.ROSTER)
        self.assertEqual([entry[3] for entry in DIAG.ROSTER], [(2, 6), (6, 2), (2, 6)])

    def test_shard_diagnostic_only_keeps_frozen_original_roster(self):
        self.schedule.update(schema=2, shard=0, shards=6)
        self.report.update(purpose="diagnostic_only", compared=6,
                           cases=self.report["cases"][::6])
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), DIAG.ROSTER[:1])
        self.report.pop("purpose")
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())
        self.report["purpose"] = "diagnostic_only"
        self.report["cases"][0] = self.schedule["cases"][1] | {"qualification": DIAG.QUALIFICATION}
        with self.assertRaisesRegex(ValueError, "roster"):
            DIAG.selected(self.report, self.base, self.candidate, self.schedule)

    def test_no_diagnostic_for_green_or_changed_jar(self):
        self.candidate.write_bytes(b"other")
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())
        self.candidate.write_bytes(b"exact")
        self.report["outcome"] = "PASS"
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())

    def test_no_diagnostic_for_regression_or_nonroster(self):
        self.report["regressions"] = 1
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())
        self.report["regressions"] = 0
        self.report["cases"][0]["qualification"] = "PASS"
        self.report["cases"][3]["qualification"] = DIAG.QUALIFICATION
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())

    def test_fixed_bloom_failure_alone_triggers_entire_predeclared_roster(self):
        self.report["cases"][0]["qualification"] = "PASS"
        self.report["cases"][2]["qualification"] = DIAG.QUALIFICATION
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), DIAG.ROSTER)
        name, param, value, _ = DIAG.ROSTER[2]
        argv = DIAG.command("java", self.candidate, 2, name, param, value, 2, self.dir / "bloom.json")
        self.assertEqual(argv[argv.index("-p") + 1], "filterSize=100000")

    def test_incomplete_or_duplicate_roster_rejected(self):
        self.report["cases"].pop()
        with self.assertRaisesRegex(ValueError, "roster"):
            DIAG.selected(self.report, self.base, self.candidate, self.schedule)
        self.report["cases"].append(self.report["cases"][0])
        with self.assertRaisesRegex(ValueError, "roster"):
            DIAG.selected(self.report, self.base, self.candidate, self.schedule)

    def test_wrong_schedule_harness_rejects_even_if_same_jars(self):
        self.schedule["jars"]["base.jar"] = "0" * 64
        self.assertEqual(DIAG.selected(self.report, self.base, self.candidate, self.schedule), ())

    def test_no_repeat_and_gate_unchanged(self):
        report = self.dir / "report.json"
        report.write_text(json.dumps(self.report))
        schedule = self.dir / "schedule.json"
        schedule.write_text(json.dumps(self.schedule))
        output = self.dir / "diagnostic"
        output.mkdir()
        original = DIAG.digest(report)
        with patch.object(DIAG.os, "sched_getaffinity", return_value={0}):
            with self.assertRaisesRegex(ValueError, "no repeat"):
                DIAG.run(self.base, self.candidate, report, schedule, self.dir / "identity.json", output, 0)
        self.assertEqual(DIAG.digest(report), original)

    def test_nonzero_process_retains_partial_report_and_warns_without_repeat(self):
        report = self.dir / "report.json"
        report.write_text(json.dumps(self.report))
        schedule = self.dir / "schedule.json"
        schedule.write_text(json.dumps(self.schedule))
        identity = self.dir / "identity.json"
        identity.write_text("{}")
        output = self.dir / "diagnostic-failed"
        original = DIAG.digest(report)
        with patch.object(DIAG.os, "sched_getaffinity", return_value={0}), \
                patch.object(DIAG, "java_identity", return_value=(Path("/java"), {}, "actual mock")), \
                patch.object(DIAG.subprocess, "Popen") as spawn:
            spawn.return_value.wait.return_value = 2
            with self.assertRaisesRegex(ValueError, "diagnostic incomplete"):
                DIAG.run(self.base, self.candidate, report, schedule, identity, output, 0)
            self.assertEqual(spawn.call_count, 1)
        self.assertEqual(DIAG.digest(report), original)
        summary = json.loads((output / "diagnostic-summary.json").read_text())
        self.assertFalse(summary["complete"])
        self.assertTrue(summary["gate_unchanged"])
        self.assertEqual(summary["entries"][0]["status"], 2)

    def test_command_keeps_original_measurement_and_adds_profiler_only(self):
        name, param, value, _ = DIAG.ROSTER[0]
        argv = DIAG.command("java", self.candidate, 2, name, param, value, 6, self.dir / "result.json")
        for key, value in (("-f", "2"), ("-wi", "6"), ("-i", "3"), ("-r", "3s"), ("-w", "2s"),
                           ("-t", "1"), ("-p", "batchSize=4096")):
            self.assertEqual(argv[argv.index(key) + 1], value)
        self.assertEqual(argv.count("-prof"), 2)
        self.assertIn("gc", argv)
        self.assertIn("comp", argv)

    def test_bad_results_fail_closed(self):
        result = self.dir / "result.json"
        name, param, value, _ = DIAG.ROSTER[0]
        row = {"benchmark": name, "params": {param: value}, "forks": 2, "threads": 1,
               "jmhVersion": "1.37", "mode": "thrpt",
               "jvmArgs": ["--add-opens=java.base/java.nio=ALL-UNNAMED", "-Xms512m", "-Xmx512m"],
               "warmupIterations": 2, "measurementIterations": 3, "warmupTime": "2 s",
               "measurementTime": "3 s", "primaryMetric": {"scoreUnit": "ops/us", "rawData": [[1, 2, 3], [1, 2, 3]]},
               "secondaryMetrics": {"gc.alloc.rate.norm": {"scoreUnit": "B/op", "rawData": [[3, 2, 1], [3, 4, 5]]},
                                    "compiler.time.profiled": {"scoreUnit": "ms", "rawData": [[0, 1, 2], [0, 2, 3]]}}}
        result.write_text(json.dumps([row]))
        DIAG.check_result(result, name, param, value, 2)
        del row["secondaryMetrics"]["compiler.time.profiled"]
        result.write_text(json.dumps([row]))
        with self.assertRaisesRegex(ValueError, "metrics absent"):
            DIAG.check_result(result, name, param, value, 2)


if __name__ == "__main__":
    unittest.main()
