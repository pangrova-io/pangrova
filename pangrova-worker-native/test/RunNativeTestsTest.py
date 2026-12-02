import importlib.util
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest


SCRIPT = Path(__file__).parents[1] / "bin/run-native-tests.py"
SPEC = importlib.util.spec_from_file_location("run_native_tests", SCRIPT)
RUNNER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNNER)


class RunNativeTestsTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.pid = self.root / "pid"
        self.child = self.root / "broker.py"
        self.child.write_text(textwrap.dedent("""
            import json, os, signal, socket, struct, sys, time
            from pathlib import Path
            mode, pid, endpoint, ready, database_ready = sys.argv[1:]
            Path(pid).write_text(str(os.getpid()))
            if mode == 'exit':
                sys.exit(17)
            if mode == 'ignore-term':
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
            if mode == 'slow-database':
                time.sleep(2.25)
            if mode == 'waiting-database':
                while True:
                    signal.pause()
            if mode != 'never-database':
                Path(database_ready).touch()
            if mode == 'waiting-authority':
                while True:
                    signal.pause()

            def receive_exact(connection, size):
                data = bytearray()
                while len(data) < size:
                    chunk = connection.recv(size - len(data))
                    if not chunk:
                        raise EOFError("Fixture readiness request ended early")
                    data.extend(chunk)
                return bytes(data)

            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                server.bind(endpoint)
                server.listen()
                if mode != 'never-ready':
                    Path(ready).touch()
                while True:
                    connection, _ = server.accept()
                    with connection:
                        size = struct.unpack('!I', receive_exact(connection, 4))[0]
                        request = json.loads(receive_exact(connection, size))
                        accepted = (mode != 'reject' and request['nonce'] ==
                                    os.environ['PANGROVA_LANCE_FIXTURE_NONCE'])
                        response = json.dumps({'success': accepted, 'catalog': 'fixture'}).encode()
                        connection.sendall(struct.pack('!I', len(response)) + response)
        """))

    def fixture(self, mode="normal", database_timeout=3, authority_timeout=3):
        return RUNNER.fixture(
            [sys.executable, str(self.child), mode, str(self.pid)],
            self.root, self.root / "broker.log", database_timeout=database_timeout,
            authority_timeout=authority_timeout, stop_timeout=0.2)

    def assert_stopped(self):
        with self.assertRaises(ProcessLookupError):
            os.kill(int(self.pid.read_text()), 0)

    def test_live_authenticated_fixture_and_child_exit_code(self):
        with self.fixture() as environment:
            endpoint = Path(environment["PANGROVA_LANCE_FIXTURE_SOCKET"])
            self.assertEqual(stat.S_IMODE(endpoint.parent.stat().st_mode), 0o700)
            self.assertGreaterEqual(len(environment["PANGROVA_LANCE_FIXTURE_NONCE"]), 32)
            code = subprocess.call([sys.executable, "-c", "import sys; sys.exit(7)"],
                                   env=environment)
            self.assertEqual(code, 7)
        self.assertFalse(endpoint.parent.exists())
        self.assert_stopped()

    def test_startup_failure_never_admits_tests(self):
        with self.assertRaisesRegex(RuntimeError, "exited 17"):
            with self.fixture("exit"):
                self.fail("Tests admitted before fixture readiness")
        self.assert_stopped()

    def test_rejected_readiness_stops_fixture(self):
        with self.assertRaisesRegex(RuntimeError, "rejected readiness"):
            with self.fixture("reject"):
                self.fail("Tests admitted after rejected authority handshake")
        self.assert_stopped()

    def test_database_timeout_stops_live_fixture_without_database_ready(self):
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL startup timed out"):
            with self.fixture("never-database", database_timeout=0.8):
                self.fail("Tests admitted without PostgreSQL readiness")
        self.assert_stopped()

    def test_authority_timeout_stops_live_fixture_without_authority_ready(self):
        with self.assertRaisesRegex(RuntimeError, "schema/authority initialization timed out"):
            with self.fixture("never-ready", authority_timeout=0.8):
                self.fail("Tests admitted without fixture authority readiness")
        self.assert_stopped()

    def test_database_and_authority_waits_before_socket_are_distinct(self):
        phases = [
            ("waiting-database", "PostgreSQL startup timed out", {"database_timeout": 0.8}),
            ("waiting-authority", "schema/authority initialization timed out", {"authority_timeout": 0.8}),
        ]
        for mode, expected, timeouts in phases:
            with self.subTest(mode=mode):
                with self.assertRaisesRegex(RuntimeError, expected):
                    with self.fixture(mode, **timeouts):
                        self.fail("Tests admitted before fixture startup completed")
                self.assert_stopped()
                self.pid.unlink()

    def test_authority_budget_starts_after_database_ready(self):
        # The delayed database takes longer than the authority's own deadline.
        # A shared budget would reject an otherwise ready fixture.
        with self.fixture("slow-database", database_timeout=5, authority_timeout=2) as environment:
            self.assertTrue(Path(environment["PANGROVA_LANCE_FIXTURE_SOCKET"]).is_socket())
        self.assert_stopped()

    def test_image_preparation_has_its_own_command_log_and_deadline(self):
        log = self.root / "container-image.log"
        RUNNER.prepare_fixture_image(
            [sys.executable, "-c", "import sys; print(sys.argv[1])"], self.root, log)
        self.assertEqual(log.read_text().strip(), "--prepare-image")
        with self.assertRaisesRegex(RuntimeError, "image preparation exited 17"):
            RUNNER.prepare_fixture_image(
                [sys.executable, "-c", "print('image error'); raise SystemExit(17)"], self.root, log)
        self.assertIn("image error", log.read_text())
        with self.assertRaisesRegex(RuntimeError, "image preparation timed out"):
            RUNNER.prepare_fixture_image(
                [sys.executable, "-c", "import time; time.sleep(2)"], self.root, log, timeout=0.1)

    def test_interrupt_stops_fixture(self):
        with self.assertRaises(KeyboardInterrupt):
            with self.fixture():
                raise KeyboardInterrupt()
        self.assert_stopped()

    def test_unresponsive_shutdown_is_reported_and_process_reaped(self):
        with self.assertRaisesRegex(RuntimeError, "did not shut down cleanly"):
            with self.fixture("ignore-term"):
                pass
        self.assert_stopped()

    def test_passing_and_failing_output_survives_subsequent_real_ctest_discovery(self):
        (self.root / "CTestTestfile.cmake").write_text(
            'add_test(pass-output "' + sys.executable + '" "-c" "print(\\\"passing-diagnostic\\\")")\n'
            'add_test(fail-output "' + sys.executable
            + '" "-c" "print(\\\"failing-diagnostic\\\"); raise SystemExit(3)")\n')
        logs = self.root / "owned"
        logs.mkdir()
        started = time.time_ns()
        result = subprocess.run(["ctest", "--test-dir", str(self.root), "--output-on-failure"],
                                capture_output=True, text=True)
        self.assertNotEqual(result.returncode, 0)
        RUNNER.retain_ctest_log(self.root, logs, started)
        original = (logs / "ctest.log").read_bytes()
        self.assertIn(b"passing-diagnostic", original)
        self.assertIn(b"failing-diagnostic", original)
        subprocess.run(["ctest", "--test-dir", str(self.root), "--show-only=json-v1"],
                       capture_output=True, text=True, check=True)
        self.assertEqual((logs / "ctest.log").read_bytes(), original)
        self.assertNotIn(b"passing-diagnostic",
                         (self.root / "Testing/Temporary/LastTest.log").read_bytes())

    def test_zero_exit_with_recoverable_sanitizer_finding_is_rejected(self):
        diagnostic = "fixture.cc:14:7: runtime error: signed integer overflow"
        (self.root / "CTestTestfile.cmake").write_text(
            f'add_test(recoverable "{sys.executable}" "-c" "print(\\"{diagnostic}\\")")\n')
        logs = self.root / "owned"
        logs.mkdir()
        started = time.time_ns()
        subprocess.run(["ctest", "--test-dir", str(self.root)], capture_output=True, check=True)
        RUNNER.retain_ctest_log(self.root, logs, started)
        with self.assertRaisesRegex(RuntimeError, "Native sanitizer finding.*signed integer overflow"):
            RUNNER.require_clean_sanitizers(logs / "ctest.log")

    def test_clean_per_test_log_is_accepted(self):
        log = self.root / "clean.log"
        log.write_text("[ RUN ] Errors.HandleRuntimeError\n[ OK ] Errors.HandleRuntimeError\n")
        RUNNER.require_clean_sanitizers(log)

    def test_old_per_test_log_cannot_be_attributed_to_a_new_invocation(self):
        source = self.root / "Testing/Temporary/LastTest.log"
        source.parent.mkdir(parents=True)
        source.write_text("previous run")
        logs = self.root / "owned"
        logs.mkdir()
        with self.assertRaisesRegex(RuntimeError, "fresh per-test log"):
            RUNNER.retain_ctest_log(self.root, logs, source.stat().st_mtime_ns + 1)
        self.assertFalse((logs / "ctest.log").exists())


if __name__ == "__main__":
    unittest.main()
