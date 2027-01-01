#!/usr/bin/env python3
"""Run Native CTest with a fresh, process-owned versioned artifact S3 fixture."""

import argparse
from contextlib import contextmanager
import importlib.util
import os
import re
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time


MODULE = "pangrova-connector/pangrova-connector-lance"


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

    with tls.server(wire.VersionedArtifactS3, configure, s3=True) as (port, ca):
        yield {
            "PANGROVA_NATIVE_TEST_ARTIFACT_S3": f"https://127.0.0.1:{port}",
            **tls.s3_environment(ca),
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


def prepare_java(root, logs):
    """Prepare the connector test classpath used by the Native catalogue comparison."""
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
    classpath = directory / "classpath.txt"
    dependencies = classpath.read_text().strip()
    if not dependencies:
        raise RuntimeError(f"Prepared Java fixture dependency classpath is empty: {classpath}")
    return dependencies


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
                             help="Prepare the Java connector test classpath before the Native build")
    preparation.add_argument("--prepared-java", type=Path, metavar="DIRECTORY",
                             help="Use a Java connector test classpath prepared earlier in this checkout")
    parser.add_argument("ctest_args", nargs=argparse.REMAINDER,
                        help="CTest options after --, e.g. -- -R IcebergManifestEntryReaderTest")
    arguments = parser.parse_args()
    def terminate(signum, _frame):
        raise SystemExit(128 + signum)
    signal.signal(signal.SIGTERM, terminate)
    if arguments.prepare_java is not None and not shutil.which("mvn"):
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
            prepare_java(native.parent, logs)
            return 0
        if arguments.prepared_java is not None:
            java_classpath(native.parent, arguments.prepared_java)
        with artifact_s3_fixture(native) as artifact_environment:
            environment = dict(os.environ, **artifact_environment)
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
