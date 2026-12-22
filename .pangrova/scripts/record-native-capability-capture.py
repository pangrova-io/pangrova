#!/usr/bin/env python3
"""Bind an actual Native capability capture to the running CI checkout and runtime."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import xml.etree.ElementTree as ET


HANDSHAKE_CLASS = "org.pangrova.testing.integration.e2e.jni.NativeCapabilityHandshakeE2ETest"
HANDSHAKE_METHOD = "packagedLibraryReturnsMatchingDependencyCompleteDescriptor"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def file_record(path):
    require(path is not None and path.is_file() and path.stat().st_size > 0,
            "capture input must exist and be nonempty")
    with path.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    return {"name": path.name, "sizeBytes": path.stat().st_size, "sha256": checksum}


def handshake_report(path):
    record = file_record(path)
    root = ET.parse(path).getroot()
    require(root.tag == "testsuite" and root.get("name") == HANDSHAKE_CLASS,
            "expected exact packaged Worker handshake suite")
    require(all(root.get(key) == expected for key, expected in
                (("tests", "1"), ("failures", "0"), ("errors", "0"), ("skipped", "0"))),
            "handshake must execute exactly one passing, non-skipped test")
    cases = root.findall("testcase")
    require(len(cases) == 1 and cases[0].get("classname") == HANDSHAKE_CLASS
            and cases[0].get("name") == HANDSHAKE_METHOD
            and not any(cases[0].find(tag) is not None for tag in ("failure", "error", "skipped")),
            "unexpected or unsuccessful handshake test")
    return {**record, "class": HANDSHAKE_CLASS, "method": HANDSHAKE_METHOD,
            "tests": 1, "failures": 0, "errors": 0, "skipped": 0}


def image_provenance(path, source, native, manifest, expected_image):
    record = file_record(path)
    values = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, separator, value = line.partition("=")
        require(separator and key not in values, "invalid production image provenance")
        values[key] = value
    require(set(values) == {"image.id", "source.commit", "classifier", "native.sha256",
                            "bundle.sha256", "manifest.sha256"}, "invalid production image provenance")
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", expected_image or "")
            and values["image.id"] == expected_image
            and values["source.commit"] == source
            and values["classifier"] == "linux-x86_64"
            and values["native.sha256"] == native["sha256"]
            and values["manifest.sha256"] == manifest["sha256"]
            and re.fullmatch(r"[0-9a-f]{64}", values["bundle.sha256"]),
            "packaged Worker provenance differs from the captured native library or CI identity")
    return {**record, "imageId": values["image.id"], "classifier": values["classifier"],
            "bundleSha256": values["bundle.sha256"]}


def require_checkout(checkout, source):
    observed = subprocess.run(["git", "-C", str(checkout), "rev-parse", "HEAD"],
                              check=True, capture_output=True, text=True).stdout.strip()
    require(observed == source, "checkout differs from CI source revision")
    # Native builds generate untracked/ignored binaries. Modified tracked build
    # inputs are not evidence of the recorded commit, regardless of HEAD.
    clean = subprocess.run(["git", "-C", str(checkout), "diff",
                            "--no-ext-diff", "--quiet", "HEAD", "--"], check=False)
    require(clean.returncode == 0, "tracked checkout differs from CI source revision")


def capture_exporter(args, native, checkout, source):
    require(args.inventory.name == "actual-native-catalogue.bin"
            and args.exporter is not None and os.access(args.exporter, os.X_OK)
            and args.test_report is None and args.runtime_manifest is None
            and args.image_provenance is None, "expected current-source function exporter capture")
    require(not os.path.lexists(args.inventory), "function catalogue must be freshly captured")
    exporter = file_record(args.exporter)
    # Accept only stdout of the actual invocation, without modifying it or
    # reading a pre-existing catalogue. Publish only after the process
    # succeeds and both build products still match their recorded digests.
    with tempfile.TemporaryDirectory(prefix=".native-catalogue-", dir=args.inventory.parent) as directory:
        captured = Path(directory) / args.inventory.name
        with captured.open("xb") as output:
            subprocess.run([str(args.exporter.resolve()), "--catalogue"], check=True, stdout=output)
        inventory = file_record(captured)
        require(file_record(args.exporter) == exporter and file_record(args.native_library) == native,
                "Native build products changed during capture")
        require_checkout(checkout, source)
        os.link(captured, args.inventory)
    return inventory, exporter


def capture(args, environment, checkout):
    source = environment.get("GITHUB_SHA", "")
    run = environment.get("GITHUB_RUN_ID", "")
    attempt = environment.get("GITHUB_RUN_ATTEMPT", "")
    require(re.fullmatch(r"[0-9a-f]{40}", source) and re.fullmatch(r"[1-9][0-9]*", run)
            and re.fullmatch(r"[1-9][0-9]*", attempt), "exact CI run identity required")
    require_checkout(checkout, source)
    if os.path.lexists(args.output):
        raise FileExistsError(args.output)
    require(re.fullmatch(r"(linux|osx)-(x86_64|aarch_64|aarch64|arm64)", args.platform),
            "unknown native platform")
    native = file_record(args.native_library)
    result = {"schemaVersion": 1, "kind": args.kind, "sourceRevision": source,
              "runId": run, "runAttempt": attempt, "platform": args.platform,
              "nativeLibrary": native}
    if args.kind == "function-catalogue":
        inventory, exporter = capture_exporter(args, native, checkout, source)
        result.update(producer="pangrova_function_export --catalogue",
                      inventory=inventory,
                      exporter=exporter)
    else:
        require(args.kind == "worker-inventory" and args.platform == "linux-x86_64"
                and args.inventory.name == "actual-native-capability-inventory.bin"
                and args.exporter is None, "expected packaged Worker handshake capture")
        manifest = file_record(args.runtime_manifest)
        result.update(producer="NativeCapabilityHandshakeE2ETest",
                      inventory=file_record(args.inventory),
                      testReport=handshake_report(args.test_report),
                      runtimeManifest=manifest,
                      imageProvenance=image_provenance(
                          args.image_provenance, source, native, manifest,
                          environment.get("PANGROVA_E2E_IMAGE_ID")))
    # Verify the tracked source once more after execution/receipt validation.
    require_checkout(checkout, source)
    # Only selected provenance attributes are retained, never raw test logs,
    # arbitrary process properties, credentials, or environment variables.
    with args.output.open("x", encoding="utf-8") as output:
        json.dump(result, output, sort_keys=True, indent=2)
        output.write("\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kind", required=True, choices=("function-catalogue", "worker-inventory"))
    parser.add_argument("--platform", required=True)
    parser.add_argument("--inventory", required=True, type=Path,
                        help="Fresh exporter output path or existing Worker handshake output")
    parser.add_argument("--native-library", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--exporter", type=Path)
    parser.add_argument("--test-report", type=Path)
    parser.add_argument("--runtime-manifest", type=Path)
    parser.add_argument("--image-provenance", type=Path)
    args = parser.parse_args()
    capture(args, os.environ, Path(__file__).resolve().parents[2])


if __name__ == "__main__":
    main()
