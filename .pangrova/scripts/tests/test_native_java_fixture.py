"""Check the Java fixture preparation entry points without starting CTest."""

import contextlib
import importlib.util
import io
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import textwrap
import unittest
from unittest import mock


ROOT = Path(__file__).resolve().parents[3]
RUNNER = ROOT / "pangrova-worker-native/bin/run-native-tests.py"
MODULE = "pangrova-connector/pangrova-connector-lance"
BROKER = "org/pangrova/connector/lance/LanceManagedSourceFixtureBroker.class"


class NativeJavaFixtureTest(unittest.TestCase):
    def setUp(self):
        fixture = tempfile.TemporaryDirectory(prefix="native java fixture ")
        self.addCleanup(fixture.cleanup)
        self.root = Path(fixture.name)
        self.runner = self.root / "pangrova-worker-native/bin/run-native-tests.py"
        self.runner.parent.mkdir(parents=True)
        shutil.copyfile(RUNNER, self.runner)
        broker = self.root / MODULE / "target/test-classes" / BROKER
        broker.parent.mkdir(parents=True)
        broker.touch()
        self.bin = self.root / "bin"
        self.bin.mkdir()
        self.calls = self.root / "calls"
        self.env = dict(os.environ, PATH=f"{self.bin}{os.pathsep}{os.defpath}",
                        JAVA_HOME=str(self.root), CALLS=str(self.calls))
        self.executable("java", 'echo java >> "$CALLS"; exit 1')

    def executable(self, name, command):
        path = self.bin / name
        path.write_text("#!/bin/sh\n" + command + "\n")
        path.chmod(0o755)

    def run_fixture(self, *arguments):
        return subprocess.run([sys.executable, str(self.runner), *map(str, arguments)],
                              env=self.env, capture_output=True, text=True, timeout=10)

    def test_preparation_runs_maven_without_a_native_build(self):
        self.executable("mvn", """
printf '%s\\n' "$*" >> "$CALLS"
for argument in "$@"; do
    case "$argument" in
        -Dmdep.outputFile=*) printf fixture.jar > "${argument#*=}" ;;
    esac
done
""")
        directory = self.root / "prepared"
        result = self.run_fixture("--prepare-java", directory)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        calls = self.calls.read_text().splitlines()
        self.assertEqual(len(calls), 2)
        self.assertTrue(calls[0].endswith(" install"), calls)
        self.assertTrue(calls[1].endswith(" dependency:build-classpath"), calls)
        self.assertEqual((directory / "classpath.txt").read_text(), "fixture.jar")

    def test_invalid_prepared_classpath_fails_without_rebuilding_or_running_tests(self):
        self.executable("ctest", 'echo ctest >> "$CALLS"; exit 1')
        self.executable("mvn", 'echo maven >> "$CALLS"; exit 1')
        directory = self.root / "prepared"
        directory.mkdir()
        (directory / "classpath.txt").touch()
        build = self.root / "build"
        build.mkdir()
        (build / "CTestTestfile.cmake").touch()
        result = self.run_fixture("--prepared-java", directory, "--build-dir", build)
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        self.assertIn("Prepared Java fixture dependency classpath is empty", result.stderr)
        self.assertFalse(self.calls.exists())


def load_runner():
    spec = importlib.util.spec_from_file_location("native_test_runner", RUNNER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class FixtureSupervisorTest(unittest.TestCase):
    class FakeClock:
        now = 0.0

        def monotonic(self):
            return self.now

        def sleep(self, seconds):
            self.now += seconds

    def wait(self, database_at, ready_at, exit_at=None, database_timeout=2, authority_timeout=2):
        clock = self.FakeClock()
        process = mock.Mock()
        process.poll.side_effect = lambda: 7 if exit_at is not None and clock.now >= exit_at else None
        database_ready = mock.Mock()
        database_ready.is_file.side_effect = lambda: database_at is not None and clock.now >= database_at
        endpoint = mock.Mock()
        endpoint.is_socket.side_effect = lambda: ready_at is not None and clock.now >= ready_at
        ready = mock.Mock()
        ready.is_file.side_effect = endpoint.is_socket.side_effect
        runner = self.runner
        with (mock.patch.object(runner, "time", clock),
              mock.patch.object(runner, "check_ready", self.handshake),
              contextlib.redirect_stdout(io.StringIO())):
            runner.wait_for_fixture(process, endpoint, ready, database_ready, "nonce", "broker.log",
                                    database_timeout, authority_timeout)

    def setUp(self):
        self.runner = load_runner()
        self.handshake = mock.Mock()

    def test_database_and_schema_have_independent_deadlines(self):
        self.wait(database_at=1.5, ready_at=3)
        self.handshake.assert_called_once()

    def test_database_timeout_does_not_accept_a_ready_socket_before_database(self):
        with self.assertRaisesRegex(RuntimeError, "PostgreSQL startup timed out"):
            self.wait(database_at=None, ready_at=0.5)
        self.handshake.assert_not_called()

    def test_schema_timeout_after_database_ready(self):
        with self.assertRaisesRegex(RuntimeError, "schema/authority initialization timed out"):
            self.wait(database_at=1, ready_at=None, authority_timeout=0.5)
        self.handshake.assert_not_called()

    def test_child_exit_in_schema_phase_is_not_reported_as_timeout(self):
        with self.assertRaisesRegex(RuntimeError, "exited 7 during schema/authority initialization"):
            self.wait(database_at=1, ready_at=None, exit_at=1.5)
        self.handshake.assert_not_called()

    def test_handshake_uses_remaining_authority_budget(self):
        clock = self.FakeClock()
        clock.now = 10
        with mock.patch.object(self.runner, "time", clock):
            self.assertAlmostEqual(self.runner.readiness_io_timeout(10.25), 0.25)
            with self.assertRaisesRegex(TimeoutError, "authority readiness handshake timed out"):
                self.runner.readiness_io_timeout(10)

    def test_receive_exact_ordinary_short_reads_stay_within_phase_budget(self):
        clock = self.FakeClock()
        connection = mock.Mock()
        connection.recv.side_effect = [b"ab", b"cd"]
        with mock.patch.object(self.runner, "time", clock):
            self.assertEqual(self.runner.receive_exact(connection, 4, 0.5), b"abcd")
        self.assertEqual(connection.settimeout.call_args_list, [mock.call(0.5), mock.call(0.5)])


class FixtureBrokerProcessTest(unittest.TestCase):
    def setUp(self):
        self.runner = load_runner()
        directory = tempfile.TemporaryDirectory(prefix="native fixture lifecycle ")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.log = self.root / "broker.log"

    def command(self, script):
        return [sys.executable, "-c", textwrap.dedent(script)]

    def test_live_handshake_and_cleanup(self):
        command = self.command("""
            import json, os, socket, struct, sys, time
            from pathlib import Path
            endpoint, ready, database_ready = map(Path, sys.argv[1:])
            database_ready.touch()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as server:
                server.bind(str(endpoint))
                server.listen(1)
                ready.touch()
                with server.accept()[0] as client:
                    with client.makefile("rb") as stream:
                        size = struct.unpack("!I", stream.read(4))[0]
                        request = json.loads(stream.read(size))
                    assert request["operation"] == "catalog"
                    assert request["nonce"] == os.environ["PANGROVA_LANCE_FIXTURE_NONCE"]
                    response = json.dumps({"success": True, "catalog": "test"}).encode()
                    client.sendall(struct.pack("!I", len(response)) + response)
                time.sleep(30)
        """)
        with self.runner.fixture(command, self.root, self.log,
                                 database_timeout=5, authority_timeout=5) as environment:
            endpoint = Path(environment["PANGROVA_LANCE_FIXTURE_SOCKET"])
            self.assertTrue(endpoint.is_socket())
        self.assertFalse(endpoint.exists())

    def test_database_ready_without_schema_is_bounded(self):
        command = self.command("""
            import sys, time
            from pathlib import Path
            Path(sys.argv[3]).touch()
            time.sleep(30)
        """)
        with self.assertRaisesRegex(RuntimeError, "schema/authority initialization timed out"):
            with self.runner.fixture(command, self.root, self.log,
                                     database_timeout=5, authority_timeout=0.5):
                self.fail("fixture did not initialize its catalog authority")


if __name__ == "__main__":
    unittest.main()
