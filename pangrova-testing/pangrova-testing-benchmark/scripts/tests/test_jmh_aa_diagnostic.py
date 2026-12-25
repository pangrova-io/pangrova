import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import os
import signal
import subprocess
import sys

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
        self.base.write_bytes(b"base")
        self.candidate.write_bytes(b"candidate")
        cases = [{"benchmark": "org.example.Benchmark.case" + str(i // 2),
                  "params": {"batchSize": str(i)} if i != 6 else {}, "mode": "thrpt"}
                 for i in range(36)]
        self.schedule = {"schema": 2, "cpu": 0, "campaign_sha256": "a" * 64, "shards": 6, "shard": 0,
                         "jars": {"base.jar": DIAG.digest(self.base), "candidate.jar": DIAG.digest(self.candidate)},
                         "cases": cases}
        self.report = {"purpose": "diagnostic_only", "campaign_sha256": "a" * 64, "shard": 0,
                       "outcome": DIAG.QUALIFICATION, "qualification": DIAG.QUALIFICATION, "byte_identical_jar_sha256": False,
                       "compared": 6, "regressions": 0, "unqualified": 2, "review_required": 1,
                       "jdk_file_sha256": {},
                       "cases": [{**case, "qualification": flag, "unit": "ops/ms" if i == 0 else "ops/us",
                                  "directional_regression": False}
                                 for i, (case, flag) in enumerate(zip(cases[::6],
                                     [DIAG.REVIEW, DIAG.QUALIFICATION, DIAG.QUALIFICATION,
                                      "PASS", "PASS", "PASS"]))]}
        self.identity = {"purpose": "diagnostic_only", "jars": {
                         "base_sha256": DIAG.digest(self.base), "candidate_sha256": DIAG.digest(self.candidate)},
                         "host": {"selected_measurement_cpu": 0}, "jdk_file_sha256": {}}

    def files(self):
        sch = self.dir / "schedule.json"
        sch.write_text(json.dumps(self.schedule))
        self.report["schedule_sha256"] = DIAG.digest(sch)
        rep = self.dir / "report.json"
        rep.write_text(json.dumps(self.report))
        identity = self.dir / "identity.json"
        identity.write_text(json.dumps(self.identity))
        return rep, sch, identity

    def select(self):
        _, sch, _ = self.files()
        return DIAG.selected(self.report, self.base, self.candidate, self.schedule, DIAG.digest(sch))

    def test_detached_guest_requires_independent_identity_and_exact_inputs(self):
        self.report["measurement_runner_sha256"] = "a" * 64
        current = {**self.identity, "host": {"selected_measurement_cpu": 2, "collector_affinity": [2, 3]}}
        jars = {"base": DIAG.digest(self.base), "candidate": DIAG.digest(self.candidate)}
        def verify(value, runner="b" * 64):
            return DIAG.verify_diagnostic_guest(self.report, self.schedule, self.identity,
                                                value, 2, jars, runner)
        result = verify(current)
        self.assertEqual(result["measurement_cpu"], 0)
        self.assertEqual(result["diagnostic_cpu"], 2)
        self.assertEqual(result["mode"], "independent_new_guest")
        with self.assertRaisesRegex(ValueError, "independent guest"):
            verify(current, "a" * 64)
        for bad in ({**current, "jdk_file_sha256": {"wrong": "a"}},
                    {**current, "host": {"selected_measurement_cpu": 2, "collector_affinity": [1]}},
                    {**current, "jars": {"base_sha256": "wrong"}}):
            with self.assertRaisesRegex(ValueError, "receipt differs"):
                verify(bad)
        with self.assertRaisesRegex(ValueError, "independent guest"):
            verify(current, "bad")

    def test_only_actual_flags_severity_then_original_case_order(self):
        chosen, omitted = self.select()
        self.assertEqual([c["ordinal"] for c in chosen], [6, 12, 0])
        self.assertEqual(chosen[0]["params"], {})
        self.assertEqual(chosen[2]["unit"], "ops/ms")
        self.assertEqual(omitted, [])

    def test_review_only_and_green(self):
        for r in self.report["cases"]:
            r["qualification"] = "PASS"
        self.report.update(unqualified=0, review_required=0, outcome="PASS", qualification="PASS")
        self.assertEqual(self.select(), ([], []))
        self.report["cases"][4]["qualification"] = DIAG.REVIEW
        self.report.update(review_required=1, outcome=DIAG.REVIEW, qualification=DIAG.REVIEW)
        self.assertEqual([c["ordinal"] for c in self.select()[0]], [24])

    def test_directional_regression_not_reinterpreted(self):
        self.report["cases"][1]["directional_regression"] = True
        self.report.update(regressions=1, outcome="REGRESSION")
        chosen, _ = self.select()
        self.assertEqual([c["ordinal"] for c in chosen], [6, 12, 0])
        self.assertTrue(chosen[0]["directional_regression"])
        self.assertEqual(self.report["outcome"], "REGRESSION")
        # A qualified directional regression needs code analysis, not a
        # measurement-instability diagnosis.
        self.report["cases"][1]["qualification"] = "PASS"
        self.report["unqualified"] = 1
        self.assertEqual([c["ordinal"] for c in self.select()[0]], [12, 0])

    def test_capped_explicit_omitted_roster(self):
        for r in self.report["cases"]:
            r["qualification"] = DIAG.QUALIFICATION
        self.report.update(unqualified=6, review_required=0)
        selected, omitted = self.select()
        self.assertEqual([c["ordinal"] for c in selected], [0, 6, 12, 18])
        self.assertEqual([c["ordinal"] for c in omitted], [24, 30])

    def test_incomplete_duplicate_wrong_shard_or_count_rejected(self):
        original = self.report["cases"].copy()
        self.report["cases"].pop()
        with self.assertRaisesRegex(ValueError, "roster"):
            self.select()
        self.report["cases"].append(self.report["cases"][0])
        with self.assertRaisesRegex(ValueError, "roster"):
            self.select()
        self.report["cases"] = original
        self.report["shard"] = 1
        with self.assertRaisesRegex(ValueError, "verified original"):
            self.select()
        self.report["shard"] = 0
        self.report["unqualified"] = 1
        with self.assertRaisesRegex(ValueError, "counts"):
            self.select()

    def test_changed_jar_and_campaign_rejected(self):
        self.candidate.write_bytes(b"tampered")
        with self.assertRaisesRegex(ValueError, "harness"):
            self.select()
        self.candidate.write_bytes(b"candidate")
        self.report["campaign_sha256"] = "b" * 64
        with self.assertRaisesRegex(ValueError, "verified original"):
            self.select()

    def run_with(self, spawn, output):
        rep, sch, identity = self.files()
        original = DIAG.digest(rep)
        with patch.object(DIAG.os, "sched_getaffinity", return_value={0}), \
                patch.object(DIAG, "java_identity", return_value=(Path("/java"), {}, "actual mock")), \
                patch.object(DIAG, "jdk_hashes", return_value={}), \
                patch.object(DIAG.subprocess, "Popen", side_effect=spawn), \
                patch.object(DIAG, "kill_group"):
            with self.assertRaisesRegex(ValueError, "diagnostic incomplete"):
                DIAG.run(self.base, self.candidate, rep, sch, identity, output, 0)
        self.assertEqual(DIAG.digest(rep), original)
        return json.loads((output / "plan.json").read_text()), json.loads((output / "diagnostic-summary.json").read_text())

    def test_distinct_harness_plan_and_independent_same_byte_forks(self):
        starts = []
        def spawn(argv, **kwargs):
            starts.append(argv)
            return type("Proc", (), {"wait": lambda self, timeout=None: 2})()
        plan, summary = self.run_with(spawn, self.dir / "diagnostic")
        self.assertEqual(len(plan["plan"]), 12)
        self.assertEqual(len(starts), 1)
        self.assertEqual({i["harness"] for i in plan["plan"]}, {"base", "candidate"})
        for item in plan["plan"]:
            self.assertEqual(item["jar_sha256"], self.schedule["jars"][item["harness"] + ".jar"])
        self.assertEqual(len({(i["ordinal"], i["harness"], i["warmup_iterations"]) for i in plan["plan"]}), 12)
        self.assertEqual(summary["entries"][0]["status"], 2)
        self.assertEqual(len(summary["unattempted"]), 11)
        self.assertTrue(summary["gate_unchanged"])
        self.assertFalse(summary["complete"])
        self.assertNotIn("-p", starts[0])

    def test_identical_harness_dedup_and_no_repeat(self):
        self.candidate.write_bytes(b"base")
        self.schedule["jars"]["candidate.jar"] = DIAG.digest(self.candidate)
        self.identity["jars"]["candidate_sha256"] = DIAG.digest(self.candidate)
        self.report["byte_identical_jar_sha256"] = True
        output = self.dir / "diagnostic"
        plan, _ = self.run_with(lambda *a, **k: type("Proc", (), {"wait": lambda self, timeout=None: 2})(), output)
        self.assertEqual(len(plan["plan"]), 6)
        self.assertEqual({i["harness"] for i in plan["plan"]}, {"base"})
        with patch.object(DIAG.os, "sched_getaffinity", return_value={0}):
            with self.assertRaisesRegex(ValueError, "no repeat"):
                DIAG.run(self.base, self.candidate, *self.files(), output, 0)

    def test_original_configuration_no_params_and_multiple_params(self):
        case = self.select()[0][0]
        argv = DIAG.command("java", self.candidate, 2, case, 6, self.dir / "result.json")
        for key, value in (("-f", "2"), ("-wi", "6"), ("-i", "3"), ("-r", "3s"), ("-w", "2s"), ("-t", "1")):
            self.assertEqual(argv[argv.index(key) + 1], value)
        self.assertNotIn("-p", argv)
        self.assertEqual(argv.count("-prof"), 2)
        self.assertIn("gc", argv)
        self.assertIn("comp", argv)
        self.assertIn("-XX:+LogCompilation", argv[argv.index("-jvmArgsAppend") + 1])
        self.assertIn(".jit-%p.xml", argv[argv.index("-jvmArgsAppend") + 1])
        case["params"] = {"z": "2", "a": "1"}
        argv = DIAG.command("java", self.base, 2, case, 2, self.dir / "result.json")
        self.assertEqual(argv[-4:], ["-p", "a=1", "-p", "z=2"])

    def test_bad_results_fail_closed_actual_unit_and_profiler(self):
        result = self.dir / "result.json"
        case = self.select()[0][2]
        row = {"benchmark": case["benchmark"], "params": case["params"], "forks": 2, "threads": 1,
               "jmhVersion": "1.37", "mode": "thrpt",
               "jvmArgs": DIAG.expected_jvm_args(result),
               "warmupIterations": 2, "measurementIterations": 3, "warmupTime": "2 s", "measurementTime": "3 s",
               "primaryMetric": {"scoreUnit": "ops/ms", "rawData": [[1, 2, 3], [1, 2, 3]]},
               "secondaryMetrics": {"gc.alloc.rate.norm": {"scoreUnit": "B/op", "rawData": [[3, 2, 1], [3, 4, 5]]},
                                    "compiler.time.profiled": {"scoreUnit": "ms", "rawData": [[0, 1, 2], [0, 2, 3]]}}}
        result.write_text(json.dumps([row]))
        DIAG.check_result(result, case, 2)
        row["primaryMetric"]["scoreUnit"] = "ops/us"
        result.write_text(json.dumps([row]))
        with self.assertRaisesRegex(ValueError, "fork roster"):
            DIAG.check_result(result, case, 2)
        row["primaryMetric"]["scoreUnit"] = "ops/ms"
        del row["secondaryMetrics"]["compiler.time.profiled"]
        result.write_text(json.dumps([row]))
        with self.assertRaisesRegex(ValueError, "metrics absent"):
            DIAG.check_result(result, case, 2)

    def test_jit_receipts_exact_two_independent_fork_logs(self):
        result = self.dir / "result.json"
        def fixture(pid, body):
            file = self.dir / f"result.jit-pid{pid}.xml"
            file.write_text(body)
            return file
        first = fixture(101, '<hotspot_log process="101"><nmethod/><task><eliminate_allocation/></task></hotspot_log>')
        with self.assertRaisesRegex(ValueError, "one complete compilation log"):
            DIAG.jit_receipts(result, require_complete=True)
        second = fixture(102, '<hotspot_log process="102"><nmethod/><task/><uncommon_trap/></hotspot_log>')
        parsed = DIAG.jit_receipts(result, require_complete=True)
        self.assertEqual([x["pid"] for x in parsed], ["101", "102"])
        self.assertEqual(parsed[0]["sha256"], DIAG.digest(first))
        self.assertEqual(parsed[0]["events"]["eliminate_allocation"], 1)
        self.assertEqual(parsed[1]["events"]["uncommon_trap"], 1)
        second.write_text('<hotspot_log process="101"><nmethod/><task/></hotspot_log>')
        with self.assertRaisesRegex(ValueError, "selected fork PID"):
            DIAG.jit_receipts(result, require_complete=True)
        second.write_text('<hotspot_log process="102"><nmethod/>')
        with self.assertRaisesRegex(ValueError, "incomplete JIT compilation log"):
            DIAG.jit_receipts(result, require_complete=True)
        self.assertEqual(len(DIAG.jit_receipts(result, require_complete=False)), 2)

    def test_actual_jit_log_bound_kills_failed_diagnostic(self):
        result = self.dir / "result.json"
        log = self.dir / "result.jit-pid100.xml"
        log.write_bytes(b"12345")
        class Proc:
            args = ["java"]
            def wait(self, timeout):
                raise subprocess.TimeoutExpired(self.args, timeout)
        with patch.object(DIAG, "MAX_JIT_LOG_BYTES", 4), patch.object(DIAG, "kill_group") as kill:
            proc = Proc()
            self.assertEqual(DIAG.wait_with_jit_bound(proc, result, 5), 125)
            kill.assert_called_once_with(proc)
            self.assertTrue(DIAG.jit_receipts(result, require_complete=False)[0]["oversized"])
        for pid in (101, 102):
            (self.dir / f"result.jit-pid{pid}.xml").write_text("partial")
        with patch.object(DIAG, "kill_group") as kill:
            proc = Proc()
            self.assertEqual(DIAG.wait_with_jit_bound(proc, result, 5), 125)
            kill.assert_called_once_with(proc)

    def test_actual_sigterm_cancels_live_group_and_preserves_partial_evidence(self):
        import threading
        rep, sch, identity = self.files()
        before = DIAG.digest(rep)
        output = self.dir / "cancelled"
        launched = []
        original_popen = subprocess.Popen
        original_handler = signal.signal(signal.SIGTERM, DIAG.cancelled)

        def spawn(argv, **kwargs):
            result = argv[argv.index("-rff") + 1]
            proc = original_popen([sys.executable, "-c",
                                   "import pathlib,sys,time; pathlib.Path(sys.argv[1]).write_text('partial'); "
                                   "print('partial log',flush=True); time.sleep(60)", result], **kwargs)
            launched.append(proc)
            # Signal a genuine running separate process group via the
            # diagnostic parent while its guarded wait owns the process.
            def interrupt():
                import time
                end = time.monotonic() + 5
                while not Path(result).exists() and time.monotonic() < end:
                    time.sleep(0.01)
                os.kill(os.getpid(), signal.SIGTERM)
            timer = threading.Thread(target=interrupt)
            timer.start()
            self.addCleanup(timer.join)
            return proc

        try:
            with patch.object(DIAG.os, "sched_getaffinity", return_value={0}), \
                    patch.object(DIAG, "java_identity", return_value=(Path("/java"), {}, "actual mock")), \
                    patch.object(DIAG, "jdk_hashes", return_value={}), \
                    patch.object(DIAG.subprocess, "Popen", side_effect=spawn):
                with self.assertRaisesRegex(InterruptedError, "cancelled"):
                    DIAG.run(self.base, self.candidate, rep, sch, identity, output, 0)
            self.assertEqual(len(launched), 1)
            self.assertEqual(launched[0].returncode, -signal.SIGKILL)
            self.assertEqual(DIAG.digest(rep), before)
            summary = json.loads((output / "diagnostic-summary.json").read_text())
            self.assertTrue(summary["gate_unchanged"])
            self.assertFalse(summary["complete"])
            entry = summary["entries"][0]
            self.assertEqual(entry["status"], "interrupted")
            stem = f"case-{entry['ordinal']:02d}-{entry['harness']}-w{entry['warmup_iterations']}"
            self.assertEqual(entry["partial_log_sha256"], DIAG.digest(output / (stem + ".log")))
            self.assertEqual(entry["partial_result_sha256"], DIAG.digest(output / (stem + ".json")))
            self.assertEqual(len(summary["unattempted"]), 11)
        finally:
            signal.signal(signal.SIGTERM, original_handler)
            for proc in launched:
                if proc.poll() is None:
                    DIAG.kill_group(proc)

    def test_nonzero_launcher_kills_surviving_child_and_hashes_partial_log(self):
        import time
        rep, sch, identity = self.files()
        output = self.dir / "orphan"
        original_popen = subprocess.Popen
        pidfile = self.dir / "child.pid"
        launched = []

        def spawn(_argv, **kwargs):
            proc = original_popen([sys.executable, "-c",
                "import subprocess,sys,pathlib; child=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); "
                "pathlib.Path(sys.argv[1]).write_text(str(child.pid)); print('failed launcher',flush=True); sys.exit(2)",
                str(pidfile)], **kwargs)
            launched.append(proc)
            return proc

        try:
            with patch.object(DIAG.os, "sched_getaffinity", return_value={0}), \
                    patch.object(DIAG, "java_identity", return_value=(Path("/java"), {}, "actual mock")), \
                    patch.object(DIAG, "jdk_hashes", return_value={}), \
                    patch.object(DIAG.subprocess, "Popen", side_effect=spawn):
                with self.assertRaisesRegex(ValueError, "diagnostic incomplete"):
                    DIAG.run(self.base, self.candidate, rep, sch, identity, output, 0)
            self.assertEqual(len(launched), 1)
            self.assertEqual(launched[0].returncode, 2)
            pid = int(pidfile.read_text())
            stat = Path(f"/proc/{pid}/stat")
            # Reparenting/reaping is the system owner's job. The original
            # launched descendant must no longer execute.
            def stopped():
                try:
                    return stat.read_text().rsplit(")", 1)[1].split()[0] in ("Z", "X")
                except FileNotFoundError:
                    return True
            until = time.monotonic() + 5
            while not stopped() and time.monotonic() < until:
                time.sleep(0.01)
            self.assertTrue(stopped())
            summary = json.loads((output / "diagnostic-summary.json").read_text())
            entry = summary["entries"][0]
            self.assertEqual(entry["status"], 2)
            self.assertEqual(entry["partial_log_sha256"], entry["log_sha256"])
            self.assertFalse(summary["complete"])
            self.assertTrue(summary["gate_unchanged"])
        finally:
            for proc in launched:
                DIAG.kill_group(proc)

    def test_actual_process_group_killed(self):
        proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"], start_new_session=True)
        try:
            DIAG.kill_group(proc)
            self.assertEqual(proc.returncode, -signal.SIGKILL)
            with self.assertRaises(ProcessLookupError):
                os.killpg(proc.pid, 0)
        finally:
            if proc.poll() is None:
                DIAG.kill_group(proc)


if __name__ == "__main__":
    unittest.main()
