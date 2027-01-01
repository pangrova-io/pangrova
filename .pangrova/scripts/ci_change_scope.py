#!/usr/bin/env python3
"""Select PR validation; pushes and release calls retain full correctness checks."""

import argparse
import json
from pathlib import PurePosixPath
import subprocess
import sys


# Single platform inventory for PR, protected-branch and release validation.
NATIVE_PLATFORMS = [
    {
        "name": "linux-x86_64",
        "runner": "ubuntu-24.04",
        "os": "linux",
        "arch": "x86_64",
        "lib-ext": "so",
        "classifier": "linux-x86_64"
    },
    {
        "name": "linux-aarch_64",
        "runner": "ubuntu-24.04-arm",
        "os": "linux",
        "arch": "aarch64",
        "lib-ext": "so",
        "classifier": "linux-aarch_64"
    },
    {
        "name": "osx-x86_64",
        "runner": "macos-15-intel",
        "os": "osx",
        "arch": "x86_64",
        "lib-ext": "dylib",
        "classifier": "osx-x86_64"
    },
    {
        "name": "osx-aarch_64",
        "runner": "macos-15",
        "os": "osx",
        "arch": "aarch64",
        "lib-ext": "dylib",
        "classifier": "osx-aarch_64"
    }
]


def is_documentation(name):
    # A runtime resource or source package named docs is still a build input.
    if "/src/main/" in f"/{name}" or "/src/test/" in f"/{name}":
        return False
    return (PurePosixPath(name).suffix.lower() in {".md", ".rst", ".adoc"}
            or name.startswith(("docs/", "website/", ".github/ISSUE_TEMPLATE/", ".github/actions/verify-website/"))
            or name in {".github/CODEOWNERS", ".github/dependabot.yml", ".gitignore"})


def needs_website(paths):
    return any(name.startswith(("docs/", "website/", ".github/actions/verify-website/"))
               or name in {".github/workflows/deploy-website.yml", ".github/workflows/ci.yml",
                           ".pangrova/scripts/ci_change_scope.py"} for name in paths)


def needs_lance_sdk(paths):
    """Keep the official SDK and ABI probes on their production and gate inputs."""
    for name in paths:
        if name.startswith(("pangrova-lance/",
                            "pangrova-filesystem/pangrova-filesystem-native/",
                            "pangrova-protocol/src/main/proto/",
                            "pangrova-protocol/src/main/proto-imports/",
                            ".pangrova/scripts/proto-descriptors/",
                            ".github/actions/prepare-proto-toolchain/")):
            return True
        if name in {"pangrova-velox/src/lance/LanceBlobInputLimits.h",
                    "pangrova-velox/src/lance/LanceOrdinaryFileStage.h",
                    "pangrova-velox/src/engine/columnar/FixedVectorArrayProjection.h",
                    "pangrova-velox/src/engine/memory/ArrowBufferOwnership.h",
                    ".pangrova/scripts/proto-descriptor-diff.sh",
                    ".pangrova/scripts/ProtoDescriptorManifest.java",
                    ".github/actions/setup-native-build/install-pinned-rust-toolchain.py",
                    ".github/workflows/lance-sdk-compatibility.yml",
                    ".github/workflows/ci.yml",
                    ".pangrova/scripts/ci_change_scope.py",
                    "pom.xml"}:
            return True
        # Match the original basename.* inputs without traversing subdirectories.
        directory, _, filename = name.rpartition("/")
        if directory == "pangrova-velox/src/lance" and filename.startswith((
                "LanceBlobInputReader.", "LanceBlobInputProjection.", "LanceBlobInputSpool.")):
            return True
        if directory == "pangrova-velox/src/engine/resource" and filename.startswith((
                "VerifiedTabularRangeReader.", "OrderedTabularChunkWriter.",
                "BoundedTabularOutputStream.", "FileContentIdentity.")):
            return True
    return False


def is_qualification_input(name):
    probe = ".pangrova/metastore-v17/qualification/"
    return (name in {".github/workflows/metastore-qualification.yml", probe + "select-scope.sh"}
            or name.startswith((probe + "actual-store/", probe + "advisory/", probe + "g6/", probe + "rust/")))


def is_server_build_input(name):
    probe = ".pangrova/metastore-v17/qualification/"
    return name in {
        ".pangrova/scripts/build-ci-metaserver.sh",
        probe + "actual-store/verify-build-provenance.py",
        probe + "actual-store/verify-r0-lock-subset.py",
        probe + "rust/Cargo.lock",
    } or name.startswith(".github/actions/restore-meta-server/")


def needs_tooling(paths):
    return any(is_qualification_input(name) or name.startswith((".pangrova/scripts/", ".github/workflows/", ".github/actions/",
                                "pangrova-velox/test/PatchFlightTypes", "pangrova-velox/bin/"))
               or name == ".pangrova/setup.sh" for name in paths)


def is_local_policy(name):
    return name.startswith(("config/checkstyle/", "config/spotbugs/")) or name == ".pangrova/modules.yaml"


def is_manual_benchmark(name):
    base = "pangrova-testing/pangrova-testing-benchmark/"
    return name.startswith(base + "src/main/java/org/pangrova/testing/benchmark/jmh/") or (
        name.startswith(base + "scripts/") and "jmh" in name[len(base):])


def needs_runtime(paths):
    for name in paths:
        if is_server_build_input(name):
            return True
        if is_local_policy(name) or is_manual_benchmark(name) or is_qualification_input(name):
            continue
        # The SDK gate also owns documentation and fixtures inside its input trees.
        if needs_lance_sdk([name]):
            return True
        if is_documentation(name):
            continue
        # These tools have their own checks in the lightweight lint job.
        if (name == ".pangrova/setup.sh" or name.startswith(".pangrova/scripts/")) and not name.startswith((
                ".pangrova/scripts/tests/packaged-cli-runtime-test.py",
                ".pangrova/scripts/stage-java-native-test-runtime.sh",
                ".pangrova/scripts/stage-production-regression-native.sh",
                ".pangrova/scripts/prepare-e2e-ai-image.py",
                ".pangrova/scripts/record-feature-acceptance.py",
                ".pangrova/scripts/run-oss-materialized-qualification.sh",
                ".pangrova/scripts/verify-surefire-selection.py",
                ".pangrova/scripts/check-jni-declaration-symmetry.py",
                ".pangrova/scripts/jni-symbol-symmetry.sh",
                ".pangrova/scripts/record-native-capability-capture.py",
                ".pangrova/scripts/verify-iceberg-release.sh",
                ".pangrova/scripts/iceberg-release.sha512",
                ".pangrova/scripts/setup-macos-native-test-docker.",
                ".pangrova/scripts/macos-native-stage.",
                ".pangrova/scripts/linux-asan-stage.sh",
                ".pangrova/scripts/tests/proto-descriptor-semantic-test.sh")):
            continue
        if name in {".github/workflows/deploy-website.yml",
                    ".github/workflows/nightly-operator-fuzzer.yml"}:
            continue
        # Tests, deleted sources, dependencies and unknown inputs all retain
        # the full correctness chain. Do not infer native ABI safety from names.
        return True
    return False


def is_metaserver_rust(name):
    return name.startswith("pangrova-metastore/pangrova-metastore-server/crates/") and name.endswith(".rs")


def needs_native_checks(paths):
    """Select portability and standalone native sanitizer tests by their inputs."""
    for name in paths:
        # Rust service source has no inputs to the standalone Velox matrix.
        # Keep the Linux product runtime and Rust checks for these changes.
        if is_metaserver_rust(name) or is_server_build_input(name) or not needs_runtime([name]):
            continue
        if name.endswith(('/ActualNativeCatalogue.java', '/ActualNativeCatalogueTest.java')):
            return True
        if name.startswith(('pangrova-worker/', 'pangrova-velox/', 'pangrova-lance/',
                            'pangrova-filesystem/pangrova-filesystem-native/',
                            'pangrova-bundle/', 'pangrova-protocol/')):
            return True
        # Other Java leaves do not own JNI. Production-image E2E still verifies
        # their behavior against fresh Linux JNI; unchanged standalone C++ tests
        # need not rerun on three other architectures and two sanitizers.
        if name.startswith('pangrova-') and any(part in name for part in (
                '/src/main/java/', '/src/test/java/', '/src/test/resources/')):
            continue
        return True  # Build inputs, runtime resources and unknown paths.
    return False


def needs_tpc(paths):
    for name in paths:
        if is_local_policy(name) or is_manual_benchmark(name) or is_qualification_input(name) or is_server_build_input(name):
            continue
        path = PurePosixPath(name)
        # Runtime resources can be Markdown, and a source package may be named docs.
        if "/src/main/" in f"/{name}" or path.name == "pom.xml":
            return True
        if is_documentation(name):
            continue
        if name.startswith(("pangrova-testing/pangrova-testing-benchmark/",
                            "pangrova-testing/pangrova-testing-integration-tests/src/test/java/"
                            "org/pangrova/testing/integration/e2e/performance/")):
            return True
        if name in {".pangrova/scripts/ci_change_scope.py",
                    ".pangrova/scripts/verify-iceberg-release.sh",
                    ".pangrova/scripts/iceberg-release.sha512"}:
            return True
        if name == ".pangrova/setup.sh":
            continue
        if name in {".github/workflows/deploy-website.yml",
                    ".github/workflows/nightly-operator-fuzzer.yml"}:
            continue
        if name.startswith(("pangrova-velox/", ".github/",
                            "deploy/", "config/", "etc/", "bin/")):
            return True
        if "src/test" in name or name.startswith(".pangrova/scripts/tests/"):
            continue
        if name.startswith(".pangrova/scripts/"):
            continue
        # Unknown build/runtime inputs are treated conservatively.
        return True
    return False


def needs_python_sdk(paths):
    """Retain SDK contracts on runtime changes and Python-owned inputs.

    Java/Native protocol and server changes can break the public Python client;
    Python docs, packaging metadata and examples must also qualify.
    """
    return needs_runtime(paths) or any(
        name.startswith(("pangrova-client/pangrova-client-python/",
                         "examples/python/", "docs/getting-started/clients/python"))
        or name in {".pangrova/scripts/test-python-sdk.sh",
                    ".pangrova/scripts/run_python_sdk_contracts.py"}
        for name in paths)


def emit_scope(*, runtime, native, tpc, python_sdk, lance_sdk, website, tooling):
    print(f"tooling={str(tooling).lower()}")
    print(f"website={str(website).lower()}")
    print(f"runtime={str(runtime).lower()}")
    print(f"native={str(native).lower()}")
    print(f"tpc={str(tpc).lower()}")
    print(f"python_sdk={str(python_sdk).lower()}")
    print(f"lance_sdk={str(lance_sdk).lower()}")
    print('linux_native=' + json.dumps(NATIVE_PLATFORMS[0], separators=(',', ':')))
    platforms = NATIVE_PLATFORMS[1:] if native else []
    print('native_matrix=' + json.dumps(platforms, separators=(',', ':')))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-ref")
    parser.add_argument("--full", action="store_true",
                        help="Select the complete correctness chain for pushes/releases")
    parser.add_argument("--head-ref", default="HEAD")
    args = parser.parse_args()
    if args.full:
        emit_scope(runtime=True, native=True, tpc=False, python_sdk=True, lance_sdk=True, website=False, tooling=True)
        return 0
    if not args.base_ref:
        parser.error("--base-ref is required unless --full is used")
    try:
        for ref in (args.base_ref, args.head_ref):
            subprocess.run(["git", "rev-parse", "--verify", f"{ref}^{{commit}}"],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        result = subprocess.run(
            ["git", "diff", "--no-renames", "--name-only", "-z",
             f"{args.base_ref}...{args.head_ref}"],
            check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        paths = [name for name in result.stdout.decode("utf-8").split("\0") if name]
    except (subprocess.CalledProcessError, OSError, UnicodeError) as error:
        print(f"Cannot determine CI change scope: {error}", file=sys.stderr)
        return 1
    emit_scope(runtime=needs_runtime(paths), native=needs_native_checks(paths),
               tpc=needs_tpc(paths), python_sdk=needs_python_sdk(paths),
               lance_sdk=needs_lance_sdk(paths), website=needs_website(paths), tooling=needs_tooling(paths))
    return 0


if __name__ == "__main__":
    sys.exit(main())
