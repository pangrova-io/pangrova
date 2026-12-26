"""Runner contract tests. The example measurements are parser inputs only."""
import importlib.util
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import unittest


RUNNER = Path(__file__).with_name("run-s36-qualification.py")
SPEC = importlib.util.spec_from_file_location("s36_runner", RUNNER)
s36 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(s36)


class SoakPlanTest(unittest.TestCase):
    def test_no_request_keeps_the_original_suites_short(self):
        rows = s36.soak_plan(None, None, None, None)
        self.assertEqual([r["status"] for r in rows], ["NOT_REQUESTED", "NOT_REQUESTED"])
        self.assertNotIn(s36.SOAK_ENV, s36.cargo_env())

    def test_common_cli_and_inherited_setting_apply_to_both(self):
        plan = s36.soak_plan("3600", None, None, None)
        self.assertEqual(plan, s36.soak_plan(None, None, None, "3600"))
        for row in plan:
            self.assertEqual(row["requestedSeconds"], 3600)
            self.assertEqual(row["timeoutSeconds"], 5400)
            self.assertEqual(row["status"], "NOT_RUN")

    def test_independent_durations_preserve_both_boundaries_and_skips(self):
        three, five = s36.soak_plan(None, "1", "604800", None)
        self.assertEqual((three["timeoutSeconds"], five["timeoutSeconds"]), (1801, 606600))
        three, five = s36.soak_plan(None, None, "86400", None)
        self.assertEqual(three["status"], "NOT_REQUESTED")
        self.assertEqual(five["requestedSeconds"], 86400)

    def test_invalid_or_ambiguous_settings_never_shorten_a_run(self):
        for value in ("", "0", "-1", "+5", "604801", "3600.0", "1_000", " 1"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                s36.soak_plan(None, None, None, value)
        for settings in (("1", "2", None, None), ("2", None, None, "1"), (None, None, "1", "3")):
            with self.subTest(settings=settings), self.assertRaises(ValueError):
                s36.soak_plan(*settings)

    def test_invalid_cli_fails_before_build(self):
        for args, reason in [
            (["--three-voter-soak-seconds", "0"], "1..604800"),
            (["--voter-soak-seconds", "3600", "--voter-soak-seconds", "1"], "duplicate duration"),
        ]:
            output = subprocess.run(
                [sys.executable, "-B", str(RUNNER), *args],
                env=s36.cargo_env(), text=True, capture_output=True, timeout=10,
            )
            self.assertEqual(output.returncode, 2)
            self.assertIn(reason, output.stderr)


def example(voters, *, soak=True):
    row = next(r for r in s36.soak_plan("60" if soak else None, None, None, None) if r["voters"] == voters)
    prefix = f"S1_{s36.VOTERS[voters][0]}_VOTER_"
    reads, commits = (50, 10) if voters == 3 else (25, 5)
    initial = commits + 2
    stdout = (f'test {row["test"]} ... ok\n'
              "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 3 filtered out; finished in 68.00s\n")
    lines = [f"{prefix}RELEASE_IDENTITY schema=2 sha256=abc version=0.1.0"]
    lines.extend(f"{prefix}MINORITY node={n} mutation=NoQuorum status=NoQuorum" for n in range(voters // 2))
    lines.extend([
        f"{prefix}READINDEX ops={reads} total_s=0.500 ops_per_s={reads * 2}.0 p50_us=1000 p95_us=2000 p99_us=3000",
        f"{prefix}COMMIT_WRITE ops={commits} total_s=0.250 ops_per_s={commits * 4}.0 p50_us=2000 p95_us=4000 p99_us=5000",
        f"{prefix}RESOURCE leader_rss_kib=500 total_disk_bytes=80000",
        f"{prefix}RESOLUTION late_commits=1 missing={voters // 2 - 1}",
        f"{prefix}RESTART killed={voters} leader=1 ready_ms=750 applied=18 verified_acks={initial} verified_ms=900",
    ])
    if soak:
        lines.append(f"{prefix}SOAK_SAMPLE elapsed_s=60 pairs=120 writes=8 rss_kib=1024 disk_bytes=100000")
        interval = ("SOAK requested_s=60 total_s=60.003 writes=8 concurrent_status=8 "
                    "route_status_pairs=120 pairs_per_s=2.0 sample_n=120")
    else:
        interval = ("CONVERGENCE requested_s=1 total_s=1.003 writes=0 concurrent_status=0 "
                    "route_status_pairs=20 pairs_per_s=19.9 sample_n=20")
    lines.append(f"{prefix}{interval} pair_p50_us=4000 pair_p95_us=5000 pair_p99_us=6000 "
                 "rss_start_kib=1000 rss_sample_peak_kib=1024 rss_end_kib=1024 "
                 "disk_start_bytes=90000 disk_sample_peak_bytes=100000 disk_end_bytes=100000")
    if soak:
        lines.append(f"{prefix}RECOVERY killed={voters} leader=0 ready_ms=800 applied=27 "
                     f"verified_acks={initial + 8} verified_ms=950")
    lines.extend(f"{prefix}INVENTORY node={n} members={voters} membership_sha256={'d' * 64} genesis_sha256={'e' * 64} "
                 f"applied=27 committed=26 tail=27 snapshot=none ack_term=4 ack_node=1 ack_index={26 if soak else 17}"
                 for n in range(voters))
    lines.extend(f"{prefix}REPLICA node={n} generation=1 applied=27 last_ack={26 if soak else 17} "
                 f"verified_acks={initial + (8 if soak else 0)} verified_minority={voters // 2}" for n in range(voters))
    row.update(durationSeconds=68, binarySha256="abc", binaryVersion="0.1.0",
               measurements=s36.parse_measurements("\n".join(lines)))
    return row, stdout


class SoakEvidenceTest(unittest.TestCase):
    def test_each_exact_soak_checks_its_own_identity_concurrency_and_second_restart(self):
        for voters in (3, 5):
            row, stdout = example(voters)
            s36.verify_soak(row, stdout)
            self.assertEqual((row["crashRestarts"], row["concurrentStatusReads"]), (2, 8))
            for tag in ("RELEASE_IDENTITY", "RECOVERY", "INVENTORY"):
                missing = [s for s in row["measurements"] if tag not in s]
                with self.subTest(voters=voters, missing=tag), self.assertRaises(ValueError):
                    s36.verify_soak(dict(row, measurements=missing), stdout)
            for old, new in (
                ("schema=2", "schema=1"),
                ("sha256=abc", "sha256=def"),
                ("version=0.1.0", "version=0.1.1"),
                ("concurrent_status=8", "concurrent_status=7"),
                (f"RECOVERY killed={voters}", "RECOVERY killed=1"),
                ("ready_ms=800", "ready_ms=951"),
                ("ready_ms=800 applied=27", "ready_ms=800 applied=25"),
                ("verified_ms=950", "verified_ms=8000"),
                ("verified_acks=20 verified_ms=950" if voters == 3 else "verified_acks=15 verified_ms=950",
                 "verified_acks=7 verified_ms=950"),
            ):
                changed = [s.replace(old, new) for s in row["measurements"]]
                with self.subTest(voters=voters, field=old), self.assertRaises(ValueError):
                    s36.verify_soak(dict(row, measurements=changed), stdout)

    def test_each_replica_requires_exact_roster_entry_and_local_boundaries(self):
        row, stdout = example(5)
        for old, new in (
            ("node=3", "node=1"),
            ("members=5", "members=4"),
            ("membership_sha256=" + "d" * 64, "membership_sha256=" + "a" * 64),
            ("genesis_sha256=" + "e" * 64, "genesis_sha256=" + "a" * 64),
            ("applied=27", "applied=26"),
            ("tail=27", "tail=26"),
            ("committed=26", "committed=28"),
            ("snapshot=none", "snapshot=28"),
            ("ack_term=4", "ack_term=5"),
            ("ack_node=1", "ack_node=2"),
            ("ack_index=26", "ack_index=25"),
        ):
            changed = [s.replace(old, new) if "INVENTORY node=3" in s else s for s in row["measurements"]]
            with self.subTest(field=old), self.assertRaises(ValueError):
                s36.verify_soak(dict(row, measurements=changed), stdout)
        # An optional commit marker may be absent, and only one replica
        # may have selected a local snapshot at its applied boundary.
        row["measurements"] = [s.replace("committed=26", "committed=none").replace("snapshot=none", "snapshot=27")
                               if "INVENTORY node=0" in s else s for s in row["measurements"]]
        s36.verify_soak(row, stdout)

    def test_each_exact_test_requires_its_own_complete_evidence(self):
        for voters in (3, 5):
            row, stdout = example(voters)
            s36.verify_soak(row, stdout)
            self.assertEqual(row["verifiedReplicas"], voters)
            self.assertEqual(row["verifiedAcknowledgements"], 20 if voters == 3 else 15)
            self.assertEqual(row["observedSeconds"], 60.003)

    def test_missing_filtered_duplicate_or_failed_test_is_incomplete(self):
        row, stdout = example(3)
        for text in ("", stdout * 2, stdout + "test result: FAILED", stdout.replace("... ok", "... FAILED"),
                     stdout.replace("1 passed", "0 passed"), stdout.replace(row["test"], "other")):
            with self.subTest(text=text), self.assertRaises(ValueError):
                s36.verify_soak(row, text)

    def test_wrong_duration_missing_writes_and_replica_gaps_fail_closed(self):
        for old, new in (
            ("total_s=60.003", "total_s=59.999"),
            ("total_s=60.003", "total_s=nan"),
            ("total_s=60.003", "total_s=90"),
            ("requested_s=60", "requested_s=5"),
            ("writes=8", "writes=0"),
            ("pairs=120 writes=8", "pairs=121 writes=8"),
            ("rss_kib=1024", "rss_kib=0"),
            ("sample_n=120", "sample_n=121"),
            ("node=4", "node=3"),
            ("applied=27", "applied=25"),
            ("verified_acks=15", "verified_acks=14"),
            ("verified_minority=2", "verified_minority=1"),
            ("missing=1", "missing=0"),
            ("status=NoQuorum", "status=Missing"),
            ("mutation=NoQuorum", "mutation=Actor"),
            ("killed=5", "killed=3"),
            ("SOAK ", "CONVERGENCE "),
            ("writes=8", "writes=8 writes=8"),
        ):
            row, stdout = example(5)
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                row["measurements"] = [s.replace(old, new) for s in row["measurements"]]
                s36.verify_soak(row, stdout)

    def test_wrong_workload_restart_progress_or_timing_is_rejected(self):
        for old, new in (
            ("READINDEX ops=25", "READINDEX ops=50"),
            ("COMMIT_WRITE ops=5", "COMMIT_WRITE ops=10"),
            ("leader_rss_kib=500", "leader_rss_kib=0"),
            ("ops_per_s=50.0", "ops_per_s=51.0"),
            ("leader=1", "leader=5"),
            ("ready_ms=750", "ready_ms=901"),
            ("verified_ms=900", "verified_ms=8000"),
            ("applied=18", "applied=0"),
            ("applied=18", "applied=19"),
            ("generation=1", "generation=0"),
            ("last_ack=26", "last_ack=14"),
            ("pair_p50_us=4000", "pair_p50_us=5999"),
            ("pair_p99_us=6000", "pair_p99_us=100000000"),
            ("pairs_per_s=2.0", "pairs_per_s=inf"),
            ("pairs_per_s=2.0", "pairs_per_s=1.8"),
            ("rss_start_kib=1000", "rss_start_kib=0"),
            ("rss_sample_peak_kib=1024", "rss_sample_peak_kib=1025"),
            ("disk_end_bytes=100000", "disk_end_bytes=100001"),
            ("disk_sample_peak_bytes=100000", "disk_sample_peak_bytes=1000"),
        ):
            row, stdout = example(5)
            with self.subTest(old=old, new=new), self.assertRaises(ValueError):
                row["measurements"] = [s.replace(old, new) for s in row["measurements"]]
                s36.verify_soak(row, stdout)

        # The wrong topology can be internally consistent yet describe a different campaign.
        row, stdout = example(5)
        row["measurements"] = [s.replace("verified_acks=7", "verified_acks=12")
                               .replace("verified_acks=15", "verified_acks=20") for s in row["measurements"]]
        with self.assertRaisesRegex(ValueError, "restart"):
            s36.verify_soak(row, stdout)

    def test_sample_decimation_matches_rust_at_every_buffer_boundary(self):
        for pairs, size in ((4095, 4095), (4096, 4096), (4097, 2049), (8191, 4096),
                            (8192, 2048), (8193, 2049), (16382, 2048), (100000, 3125)):
            row, stdout = example(3)
            rate = pairs / 60.003
            row["measurements"] = [s.replace("route_status_pairs=120", f"route_status_pairs={pairs}")
                                   .replace("pairs_per_s=2.0", f"pairs_per_s={rate:.1f}")
                                   .replace("sample_n=120", f"sample_n={size}") for s in row["measurements"]]
            with self.subTest(pairs=pairs):
                s36.verify_soak(row, stdout)
                row["measurements"] = [s.replace(f"sample_n={size}", f"sample_n={size - 1}")
                                       for s in row["measurements"]]
                with self.assertRaisesRegex(ValueError, "sample count"):
                    s36.verify_soak(row, stdout)

    def test_slow_pairs_may_overrun_the_window_but_must_finish_all_six_writes(self):
        row, stdout = example(5)
        row.update(requestedSeconds=6, durationSeconds=20)
        row["measurements"] = [
            s.replace("requested_s=60 total_s=60.003 writes=8", "requested_s=6 total_s=7.250 writes=6")
            .replace("concurrent_status=8", "concurrent_status=6")
            .replace("ack_index=26", "ack_index=24")
            .replace("verified_acks=15 verified_ms=950", "verified_acks=13 verified_ms=950")
            .replace("route_status_pairs=120 pairs_per_s=2.0 sample_n=120",
                     "route_status_pairs=6 pairs_per_s=0.8 sample_n=6")
            .replace("last_ack=26 verified_acks=15", "last_ack=24 verified_acks=13")
            for s in row["measurements"] if "_SOAK_SAMPLE " not in s
        ]
        s36.verify_soak(row, stdout)
        self.assertEqual(row["observedSeconds"], 7.25)
        self.assertEqual(row["verifiedAcknowledgements"], 13)
        for before, after in (("writes=6", "writes=5"), ("pairs_per_s=0.8", "pairs_per_s=1.0"),
                              ("route_status_pairs=6 pairs_per_s=0.8 sample_n=6",
                               "route_status_pairs=5 pairs_per_s=0.7 sample_n=5")):
            incomplete = [s.replace(before, after) for s in row["measurements"]]
            with self.subTest(after=after), self.assertRaises(ValueError):
                s36.verify_soak(dict(row, measurements=incomplete), stdout)

    def test_long_run_requires_continuing_work_between_endpoints(self):
        row, stdout = example(3)
        row.update(requestedSeconds=240, durationSeconds=250)
        row["measurements"] = [
            line.replace("requested_s=60 total_s=60.003", "requested_s=240 total_s=240.003")
            .replace("route_status_pairs=120 pairs_per_s=2.0 sample_n=120",
                     "route_status_pairs=500 pairs_per_s=2.1 sample_n=500")
            for line in row["measurements"]
        ]
        with self.assertRaisesRegex(ValueError, "missing voter progress"):
            s36.verify_soak(row, stdout)
        sample = next(line for line in row["measurements"] if "_SOAK_SAMPLE " in line)
        row["measurements"].append(sample.replace("elapsed_s=60", "elapsed_s=121"))
        with self.assertRaisesRegex(ValueError, "inconsistent voter progress"):
            s36.verify_soak(row, stdout)
        row["measurements"][-1] = row["measurements"][-1].replace("pairs=120", "pairs=245")
        row["measurements"].append(sample.replace("elapsed_s=60", "elapsed_s=182").replace("pairs=120", "pairs=372"))
        s36.verify_soak(row, stdout)
        self.assertEqual(row["progressSamples"], 3)

    def test_missing_or_repeated_replica_report_is_not_success(self):
        for duplicate in (False, True):
            row, stdout = example(3)
            last = row["measurements"].pop()
            if duplicate:
                row["measurements"].extend([last, last])
            with self.subTest(duplicate=duplicate), self.assertRaises(ValueError):
                s36.verify_soak(row, stdout)


class RegularSuiteEvidenceTest(unittest.TestCase):
    @staticmethod
    def output(tests):
        return ("".join(f"test {name} ... ok\n" for name in sorted(tests))
                + f"test result: ok. {len(tests)} passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; "
                "finished in 24.00s\n")

    def test_no_filtered_ignored_or_wrong_binary_success(self):
        for target, tests, prefix in (("bare_metal", s36.BARE_TESTS, "BARE_METAL"),
                                      ("remote_target", s36.REMOTE_TESTS, "REMOTE_TARGET_OS")):
            measurements = [f"{prefix}_RELEASE_IDENTITY verified=true sha256=abc"]
            if target == "bare_metal":
                for voters in (3, 5):
                    measurements.extend(example(voters, soak=False)[0]["measurements"])
            row = dict(test=f"{target}_process_qualification", binaryVersion="0.1.0",
                       durationSeconds=24, measurements=measurements)
            output = self.output(tests)
            s36.verify_suite(row, output, "abc")
            s36.verify_suite(row, self.output(tests | {"additional_test"}), "abc")
            for text in (self.output(set()), output.replace("0 ignored", "1 ignored"),
                         output.replace("0 filtered", "1 filtered"), output.replace(" ... ok", " ... FAILED"),
                         *(self.output(tests - {test}) for test in tests)):
                with self.subTest(target=target, text=text), self.assertRaises(ValueError):
                    s36.verify_suite(row, text, "abc")
            with self.assertRaisesRegex(ValueError, "release identity"):
                s36.verify_suite(row, output, "def")
            if target == "bare_metal":
                for tag in ("THREE_VOTER_READINDEX", "FIVE_VOTER_RESOURCE", "FIVE_VOTER_REPLICA",
                            "THREE_VOTER_RESTART", "FIVE_VOTER_CONVERGENCE",
                            "FIVE_VOTER_RELEASE_IDENTITY", "THREE_VOTER_INVENTORY"):
                    incomplete = [s for s in measurements if tag not in s]
                    with self.subTest(missing=tag), self.assertRaises(ValueError):
                        s36.verify_suite(dict(row, measurements=incomplete), output, "abc")


class QualificationProcessTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name)
        self.log = self.path / "voter.log"
        self.row = s36.soak_plan(None, "7", None, None)[0]

    def execute(self, body):
        s36.run_process_test(self.row, [sys.executable, "-B", "-c", body], self.path,
                             {**os.environ, s36.SOAK_ENV: "999"}, self.log)

    def test_nonzero_exit_keeps_duration_and_original_failure(self):
        with self.assertRaisesRegex(RuntimeError, "exit=12"):
            self.execute(f"import os,sys; print(os.environ[{s36.SOAK_ENV!r}], file=sys.stderr); sys.exit(12)")
        self.assertEqual(self.row["status"], "FAILED")
        self.assertEqual(self.row["error"].strip(), "7")
        self.assertGreater(self.row["durationSeconds"], 0)
        self.assertIn("7", self.log.read_text())

    def test_failed_launcher_cannot_leave_a_detached_stdout_voter(self):
        import fcntl
        import time

        # The child signals readiness only after acquiring the lock. Its
        # stdout never reaches the runner, so communicate() sees launcher EOF.
        child = ("import fcntl,time; lock=open('voter.lock','w'); "
                 "fcntl.flock(lock,fcntl.LOCK_EX); print('locked',flush=True); time.sleep(5)")
        with self.assertRaisesRegex(RuntimeError, "exit=13"):
            self.execute("import subprocess,sys; "
                         f"p=subprocess.Popen([sys.executable,'-B','-c',{child!r}],stdout=subprocess.PIPE); "
                         "assert p.stdout.readline().strip()==b'locked'; sys.exit(13)")
        deadline = time.monotonic() + 2
        with (self.path / "voter.lock").open() as lock:
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        self.fail("orphan voter holds its private directory lock")
                    time.sleep(0.01)

    def test_zero_exit_without_measurements_is_a_failure(self):
        with self.assertRaisesRegex(RuntimeError, "incomplete evidence"):
            self.execute("print('no tests selected')")
        self.assertEqual(self.row["status"], "FAILED")
        self.assertEqual(self.row["exit"], 0)

    def test_timeout_stops_private_session_and_preserves_partial_output(self):
        self.row["timeoutSeconds"] = 1
        with self.assertRaisesRegex(RuntimeError, "TIMED_OUT"):
            self.execute("import signal,sys,tempfile; print(tempfile.gettempdir(), flush=True); "
                         "print('S1_THREE_VOTER_MINORITY node=0', "
                         "file=sys.stderr, flush=True); signal.pause()")
        self.assertEqual(self.row["exit"], -signal.SIGKILL)
        self.assertEqual(self.row["measurements"], ["S1_THREE_VOTER_MINORITY node=0"])
        self.assertIn(str(self.log.with_suffix(".tmp")), self.log.read_text())

    def test_regular_suite_clears_soak_and_times_out_its_descendants(self):
        self.row = dict(test="bare_metal_process_qualification", timeoutSeconds=1)
        # A descendant holds stdout open until it exits. Killing only the
        # launcher would still allow it to finish and emit the second line.
        child = "import time; print('child started', flush=True); time.sleep(2); print('child survived')"
        with self.assertRaisesRegex(RuntimeError, "TIMED_OUT"):
            self.execute("import os,signal,subprocess,sys; "
                         f"assert {s36.SOAK_ENV!r} not in os.environ; "
                         f"subprocess.Popen([sys.executable, '-B', '-c', {child!r}]); signal.pause()")
        self.assertEqual(self.row["exit"], -signal.SIGKILL)
        self.assertIn("child started", self.log.read_text())
        self.assertNotIn("child survived", self.log.read_text())


if __name__ == "__main__":
    unittest.main()
