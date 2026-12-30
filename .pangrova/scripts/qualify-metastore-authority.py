#!/usr/bin/env python3
"""Run the original MetaServer fixtures and fail on absent or skipped evidence."""

from pathlib import Path
import hashlib
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
COORDINATOR = "pangrova-server/pangrova-server-coordinator"
BOOTSTRAP = "org.pangrova.server.coordinator.bootstrap."
SUITES = {
    BOOTSTRAP + "MetaDatasetSourceAuthorityTest": (
        "ordinaryMultiSourceMediaPublishesOnlyAfterBothOriginalHoldsAndExactRoot",
        "pagedMultiSourceMediaUsesOriginalMembershipBeforeProofAndPublication",
    ),
    BOOTSTRAP + "MetaDatasetPagedMediaAuthorityTest": (
        "pagedEventTimeCoverageRequiresDistinctOriginalBucketsAcrossPages",
        "historicalSingleSourcePagesRemainExactAcrossTimeAndMultiSourceUpgrade",
    ),
    BOOTSTRAP + "MetaGenerationReaderAuthorityTest": (
        "generatedAnnReaderUsesCurrentRawSourcePermissionAndExactTenant",
    ),
}


def require_report(path, classname, methods, selection):
    suite = ET.parse(path).getroot()
    if suite.tag != "testsuite" or suite.get("name") != classname:
        raise ValueError(f"Wrong JUnit suite: {path}")
    if any(suite.get(key) != "0" for key in ("errors", "failures", "skipped")):
        raise ValueError(f"JUnit suite did not pass completely: {path}")
    cases = suite.findall("testcase")
    if (suite.get("tests") != str(len(methods)) or len(cases) != len(methods)
            or sorted(case.get("name") for case in cases) != sorted(methods)):
        raise ValueError(f"Missing, duplicate or unexpected JUnit cases: {path}")
    for case in cases:
        if (case.get("classname") != classname
                or any(case.find(tag) is not None for tag in ("skipped", "failure", "error"))):
            raise ValueError(f"Nonpassing or unrelated JUnit case: {path}")
    properties = suite.find("properties")
    if properties is None:
        raise ValueError(f"Missing MetaServer test properties: {path}")
    for key, value in selection.items():
        entries = [item.get("value") for item in properties.findall("property") if item.get("name") == key]
        if entries != [value]:
            raise ValueError(f"Missing or inconsistent MetaServer property {key}: {path}")


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main(revision):
    current = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or current != revision:
        raise ValueError("Expected exact checked-out PR commit")
    server = Path(os.environ["META_SERVER_BIN"]).resolve(strict=True)
    if not server.is_file() or not os.access(server, os.X_OK):
        raise ValueError("MetaServer binary must be executable")
    selection = {
        "pangrova.meta.server.bin": str(server),
        "pangrova.meta.qualification.sha": revision,
        "pangrova.meta.qualification.binary": sha256(server),
    }
    reports = ROOT / COORDINATOR / "target/surefire-reports"
    for classname in SUITES:
        (reports / f"TEST-{classname}.xml").unlink(missing_ok=True)
    selector = ",".join(name + "#" + "+".join(methods) for name, methods in SUITES.items())
    subprocess.run(["docker", "info"], cwd=ROOT, check=True)
    # Permit upstream reactor modules without the selectors. Every target case
    # must appear exactly once in a fresh passing report below.
    subprocess.run([
        "mvn", "-B", "-ntp", "-pl", COORDINATOR, "-am", "-Pfull-regression",
        *(f"-D{key}={value}" for key, value in selection.items()),
        "-Dsurefire.failIfNoSpecifiedTests=false", "-DfailIfNoTests=false",
        f"-Dtest={selector}", "package",
    ], cwd=ROOT, check=True)
    if sha256(server) != selection["pangrova.meta.qualification.binary"]:
        raise ValueError("Selected MetaServer changed during qualification")
    for classname, methods in SUITES.items():
        require_report(reports / f"TEST-{classname}.xml", classname, methods, selection)
    print(f"Qualified {sum(map(len, SUITES.values()))} exact MetaServer cases at {current}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: qualify-metastore-authority.py <exact commit SHA>")
    main(sys.argv[1])
