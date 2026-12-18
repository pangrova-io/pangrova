#!/usr/bin/env python3
"""Run CTest with a fresh, process-owned real PostgreSQL/Lance authority."""

import argparse
from contextlib import contextmanager
import importlib.util
import json
import os
import re
from pathlib import Path
import secrets
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time


MODULE = "pangrova-connector/pangrova-connector-lance"
BROKER = "org.pangrova.connector.lance.LanceManagedSourceFixtureBroker"


def load_fixture_module(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@contextmanager
def artifact_s3_fixture(native):
    tls = load_fixture_module(native / "test-tools/oss-range-qualification/loopback_tls.py",
                              "artifact_loopback_tls")
    wire = load_fixture_module(native / "bin/native-artifact-s3-fixture.py", "artifact_s3_wire")

    def configure(service):
        service.artifact_lock = threading.Lock()
        service.artifact_originals = {}
        service.artifact_keys = set()

    with tls.server(wire.VersionedArtifactS3, configure) as (port, ca):
        yield {
            "PANGROVA_NATIVE_TEST_ARTIFACT_S3": f"https://127.0.0.1:{port}",
            "PANGROVA_NATIVE_S3_CA_BUNDLE": ca,
        }


def stop_process_group(process, timeout):
    if process.poll() is not None:
        return True
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        process.wait()
        return True
    try:
        process.wait(timeout=timeout)
        return True
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        return False


def readiness_io_timeout(deadline):
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Lance fixture authority readiness handshake timed out")
    return min(1, remaining)


def receive_exact(connection, size, deadline):
    chunks = bytearray()
    while len(chunks) < size:
        connection.settimeout(readiness_io_timeout(deadline))
        chunk = connection.recv(size - len(chunks))
        if not chunk:
            raise OSError("Fixture closed its readiness response")
        chunks.extend(chunk)
    return bytes(chunks)


def check_ready(endpoint, nonce, deadline):
    """Verify the live authority, without printing its credentials or nonce."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(readiness_io_timeout(deadline))
        connection.connect(str(endpoint))
        request = json.dumps({"operation": "catalog", "nonce": nonce}).encode()
        connection.settimeout(readiness_io_timeout(deadline))
        connection.sendall(struct.pack("!I", len(request)) + request)
        size = struct.unpack("!I", receive_exact(connection, 4, deadline))[0]
        if not 0 < size <= 32 * 1024 * 1024:
            raise RuntimeError("Invalid fixture readiness frame")
        response = json.loads(receive_exact(connection, size, deadline))
        if response.get("success") is not True or not response.get("catalog"):
            raise RuntimeError("Real PostgreSQL/Lance authority rejected readiness")


def prepare_fixture_image(command, workdir, log_file, timeout=300):
    with log_file.open("wb") as output:
        try:
            result = subprocess.run([*command, "--prepare-image"], cwd=workdir,
                                    stdin=subprocess.DEVNULL, stdout=output,
                                    stderr=subprocess.STDOUT, timeout=timeout)
        except subprocess.TimeoutExpired as failure:
            raise RuntimeError(f"Lance fixture image preparation timed out; see {log_file}") from failure
    if result.returncode:
        raise RuntimeError(f"Lance fixture image preparation exited {result.returncode}; see {log_file}")


def wait_for_fixture(process, endpoint, ready, database_ready, nonce, log_file,
                     database_timeout, authority_timeout):
    # A real container may be healthy before its schema and catalog authority
    # have been initialized. These independent phases must not share a budget.
    if database_timeout <= 0 or authority_timeout <= 0:
        raise ValueError("Lance fixture phase timeouts must be positive")
    database_started = False
    phase = "PostgreSQL startup"
    started = time.monotonic()
    deadline = started + database_timeout
    while True:
        now = time.monotonic()
        if now >= deadline:
            raise RuntimeError(f"Lance fixture {phase} timed out; see {log_file}")
        if not database_started and database_ready.is_file():
            print(f"Lance fixture PostgreSQL ready in {now - started:.1f}s", flush=True)
            database_started = True
            phase = "schema/authority initialization"
            started = now
            deadline = now + authority_timeout
        code = process.poll()
        if code is not None:
            raise RuntimeError(f"Lance fixture exited {code} during {phase}; see {log_file}")
        if database_started and endpoint.is_socket() and ready.is_file():
            check_ready(endpoint, nonce, deadline)
            now = time.monotonic()
            if now >= deadline:
                raise RuntimeError(f"Lance fixture {phase} timed out; see {log_file}")
            print(f"Lance fixture schema/authority ready in {now - started:.1f}s", flush=True)
            return
        time.sleep(min(0.1, max(0, deadline - time.monotonic())))


@contextmanager
def fixture(command, workdir, log_file, database_timeout=180, authority_timeout=300, stop_timeout=30):
    # A short Unix socket path also fits macOS's sockaddr_un limit.
    with tempfile.TemporaryDirectory(prefix="pgf-", dir="/tmp") as temporary:
        directory = Path(temporary)
        directory.chmod(0o700)
        endpoint, ready = directory / "s", directory / "ready.json"
        database_ready = directory / "database-ready"
        nonce = secrets.token_hex(32)
        environment = dict(os.environ, PANGROVA_LANCE_FIXTURE_SOCKET=str(endpoint),
                           PANGROVA_LANCE_FIXTURE_NONCE=nonce)
        with log_file.open("wb") as output:
            process = subprocess.Popen(
                [*command, str(endpoint), str(ready), str(database_ready)], cwd=workdir,
                env=environment, stdin=subprocess.DEVNULL,
                stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
            try:
                wait_for_fixture(process, endpoint, ready, database_ready, nonce, log_file,
                                 database_timeout, authority_timeout)
                yield environment
                if process.poll() is not None:
                    raise RuntimeError(f"Lance fixture exited during CTest; see {log_file}")
            finally:
                if not stop_process_group(process, stop_timeout):
                    raise RuntimeError(f"Lance fixture did not shut down cleanly; see {log_file}")


def prepare_java(root, logs):
    classpath = logs / "classpath.txt"
    commands = [
        ["mvn", "-q", "-pl", MODULE, "-am", "-DskipTests",
         f"-Dpangrova.function-contract.python={sys.executable}", "install"],
        ["mvn", "-q", "-pl", MODULE, "-DincludeScope=test",
         f"-Dmdep.outputFile={classpath}", "dependency:build-classpath"],
    ]
    with (logs / "java-build.log").open("wb") as output:
        for command in commands:
            subprocess.run(command, cwd=root, stdout=output,
                           stderr=subprocess.STDOUT, check=True,
                           env=dict(os.environ, PYTHONDONTWRITEBYTECODE="1"))


def java_classpath(root, directory):
    classes = root / MODULE / "target"
    broker = classes / "test-classes" / (BROKER.replace(".", "/") + ".class")
    if not broker.is_file():
        raise RuntimeError(f"Prepared Java fixture is missing the broker class: {broker}")
    classpath = directory / "classpath.txt"
    dependencies = classpath.read_text().strip()
    if not dependencies:
        raise RuntimeError(f"Prepared Java fixture dependency classpath is empty: {classpath}")
    entries = [str(classes / "test-classes"), str(classes / "classes"), dependencies]
    return os.pathsep.join(entries)


def retain_ctest_log(build, logs, started_ns):
    """Keep this invocation's passing-test output before discovery can replace it."""
    source = build / "Testing/Temporary/LastTest.log"
    if not source.is_file() or source.stat().st_mtime_ns < started_ns:
        raise RuntimeError("CTest did not produce a fresh per-test log for this invocation")
    destination = logs / "ctest.log"
    with source.open("rb") as incoming, destination.open("xb") as retained:
        shutil.copyfileobj(incoming, retained)


SANITIZER_DIAGNOSTIC = re.compile(
    rb"^(?:(?:==[0-9]+==)?(?:ERROR|SUMMARY): (?:Address|Leak|UndefinedBehavior|Thread|Memory)Sanitizer"
    rb"|.+:[0-9]+(?::[0-9]+)?: runtime error: )")


def require_clean_sanitizers(log):
    """CTest can succeed after recoverable UBSan findings. Check the retained test output."""
    with log.open("rb") as stream:
        for line in stream:
            if SANITIZER_DIAGNOSTIC.match(line):
                detail = line.decode("utf-8", errors="replace").strip()
                raise RuntimeError(f"Native sanitizer finding: {detail}. Full per-test output: {log}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    if sys.version_info < (3, 10):
        parser.error(
            f"Python 3.10 or later is required (running {sys.version.split()[0]}); "
            "the nested Maven fixture build reuses this interpreter for function contracts")
    native = Path(__file__).resolve().parents[1]
    parser.add_argument("--build-dir", type=Path, default=native / "build")
    preparation = parser.add_mutually_exclusive_group()
    preparation.add_argument("--prepare-java", type=Path, metavar="DIRECTORY",
                             help="Build the Java fixture and write its classpath before building Native tests")
    preparation.add_argument("--prepared-java", type=Path, metavar="DIRECTORY",
                             help="Use a Java fixture prepared earlier in this checkout")
    parser.add_argument("ctest_args", nargs=argparse.REMAINDER,
                        help="CTest options after --, e.g. -- -R IcebergManifestEntryReaderTest")
    arguments = parser.parse_args()
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)
    java = Path(os.environ["JAVA_HOME"]) / "bin/java" if os.environ.get("JAVA_HOME") else shutil.which("java")
    if not java:
        parser.error("JDK 17 must be available")
    if arguments.prepared_java is None and not shutil.which("mvn"):
        parser.error("Maven must be available to prepare the Java fixture")
    build = arguments.build_dir.resolve()
    if arguments.prepare_java is not None:
        logs = arguments.prepare_java.resolve()
    else:
        if not shutil.which("ctest") or not (build / "CTestTestfile.cmake").is_file():
            parser.error(f"Configure and build Native tests and make CTest available: {build}")
        log_root = build / "Testing/LanceFixture"
        log_root.mkdir(parents=True, exist_ok=True)
        logs = Path(tempfile.mkdtemp(prefix="run-", dir=log_root))
    print(f"Native fixture logs: {logs}", flush=True)
    try:
        if arguments.prepare_java is not None:
            logs.mkdir(parents=True)
        if arguments.prepared_java is None:
            prepare_java(native.parent, logs)
        classpath = java_classpath(native.parent, arguments.prepared_java or logs)
        if arguments.prepare_java is not None:
            return 0
        # Use the same Docker API level as the Maven Testcontainers JVMs.
        command = [str(java), "-Dapi.version=1.44", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                   "-cp", classpath, BROKER]
        # A cold macOS Docker image can consume the preparation budget.
        # Keep that work separate from database and authority readiness.
        if sys.platform == "darwin":
            prepare_fixture_image(command, native.parent, logs / "container-image.log")
        # Honor the caller's Docker/Testcontainers endpoint and ASAN_OPTIONS.
        with (fixture(command, native.parent, logs / "broker.log") as environment,
              artifact_s3_fixture(native) as artifact_environment):
            environment.update(artifact_environment)
            options = arguments.ctest_args
            if options[:1] == ["--"]:
                options = options[1:]
            started_ns = time.time_ns()
            process = subprocess.Popen(["ctest", "--test-dir", str(build),
                                        "--output-on-failure", *options],
                                       cwd=native, env=environment, start_new_session=True)
            try:
                code = process.wait()
                try:
                    retain_ctest_log(build, logs, started_ns)
                except (OSError, RuntimeError) as failure:
                    if code == 0:
                        raise
                    # Preserve CTest's failure status even if it could not write evidence.
                    print(f"CTest evidence was not retained: {failure}", file=sys.stderr)
                if code == 0:
                    require_clean_sanitizers(logs / "ctest.log")
                return code if code >= 0 else 128 - code
            finally:
                if not stop_process_group(process, 30):
                    print("CTest process group required forced cleanup", file=sys.stderr)
    except subprocess.CalledProcessError as failure:
        log = logs / "java-build.log"
        try:
            tail = log.read_text(errors="replace").splitlines()[-40:]
            print("Java fixture build failed; last lines of log:\n" + "\n".join(tail), file=sys.stderr)
        except OSError:
            pass
        print(f"Java fixture build failed ({failure.returncode}); see {log}", file=sys.stderr)
        return failure.returncode
    except (OSError, RuntimeError) as failure:
        print(str(failure), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
