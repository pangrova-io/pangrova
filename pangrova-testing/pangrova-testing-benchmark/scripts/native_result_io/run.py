#!/usr/bin/env python3
"""Qualify the actual result queue and Puffin range helper, not the full worker binary."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--iceberg-classpath-file", type=Path, required=True,
                        help="Absolute Maven runtime classpath of the project's Iceberg connector")
    parser.add_argument("--cxx", default=os.environ.get("CXX", "c++"))
    parser.add_argument("--java-home", type=Path,
                        default=Path(os.environ["JAVA_HOME"]) if "JAVA_HOME" in os.environ else None)
    args = parser.parse_args()
    import pyarrow
    here = Path(__file__).resolve().parent
    native = here.parents[3] / "pangrova-worker-native"
    libraries = [Path(d) for d in pyarrow.get_library_dirs()]
    if sys.platform != "linux":
        parser.error("This qualification runner requires Linux shared Arrow and Flight libraries.")

    def shared(name):
        for directory in libraries:
            matches = sorted(directory.glob(f"lib{name}.so*"))
            if matches:
                return matches[0]
        parser.error(f"Cannot find lib{name}.so with the active PyArrow installation.")

    with tempfile.TemporaryDirectory(prefix="pangrova-result-io-") as tmp:
        out = Path(tmp)
        compiler = [args.cxx, "-std=c++20", "-O1", "-g", "-Wall", "-Wextra", "-Werror",
                    "-UNDEBUG", "-fsanitize=undefined", "-fno-sanitize-recover=all",
                    "-I", str(native / "src")]
        def run(*command, timeout=120):
            subprocess.run(command, check=True, timeout=timeout)

        run(*compiler, "-isystem", pyarrow.get_include(), here / "FlightCreditLoopback.cpp",
            native / "src/engine/result/ResultPayloadQueue.cpp",
            native / "src/engine/result/ResultBatchCursor.cpp",
            native / "src/engine/result/ResultOwnershipState.cpp", "-pthread",
            *(f"-Wl,-rpath,{p}" for p in libraries), shared("arrow_flight"), shared("arrow"),
            "-o", out / "flight")
        run(out / "flight", timeout=90)
        cp = args.iceberg_classpath_file.read_text().strip()
        java = args.java_home / "bin" if args.java_home else Path()
        run(java / "javac", "-proc:none", "-cp", cp, "-d", out, here / "PuffinReadFixture.java")
        data = out / "dense.puffin"
        expected = out / "sdk-selected.dv"
        location = out / "sdk-offset-length"
        run(java / "java", "-Xmx192m", "-cp", str(out) + os.pathsep + cp,
            "org.pangrova.testing.benchmark.storage.PuffinReadFixture",
            native / "test/engine/delete/fixtures/iceberg-sdk-multiple-dv.puffin",
            data, expected, location)
        run(*compiler, here / "PuffinReadComparison.cpp", "-o", out / "puffin")
        for mode in ("whole", "range"):
            run(out / "puffin", data, location, expected, mode)
    print(f"PASS: independent Linux test; PyArrow native SDK {pyarrow.__version__}. "
          "No packaged Velox worker, S3/OSS, or production throughput claim.")


if __name__ == "__main__":
    main()
