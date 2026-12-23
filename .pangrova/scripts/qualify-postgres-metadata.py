#!/usr/bin/env python3
"""Run the original PostgreSQL-only fixtures and fail on absent or skipped evidence."""

from pathlib import Path
import re
import subprocess
import sys
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parents[2]
AI = "pangrova-metastore/pangrova-metastore-ai-postgresql"
METADATA = "pangrova-metadata/pangrova-metadata-catalog"
SUITES = {
    (AI, "org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetSourceHoldsTest"): (
        "ordinaryMultiSourceMediaPublishesOnlyAfterBothOriginalHoldsAndExactRoot",
        "pagedMultiSourceMediaUsesOriginalMembershipBeforeProofAndPublication",
    ),
    (AI, "org.pangrova.persistence.ai.postgresql.feature.JdbcDatasetPagedMediaDeclarationTest"): (
        "pagedEventTimeCoverageRequiresDistinctOriginalBucketsAcrossPages",
        "historicalSingleSourcePagesRemainExactAcrossTimeAndMultiSourceUpgrade",
    ),
    (METADATA, "org.pangrova.metadata.generation.MetadataGenerationTransactionAuthorityIntegrationTest"): (
        "generatedAnnReaderUsesCurrentRawSourcePermissionAndExactTenant",
    ),
}


def require_report(path, classname, methods):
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
    if properties is None or not any(
            item.get("name") == "pangrova.test.postgres.fixed16" and item.get("value") == "true"
            for item in properties.findall("property")):
        raise ValueError(f"Missing PostgreSQL 16.16 selection: {path}")


def main(revision):
    current = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or current != revision:
        raise ValueError("Expected exact checked-out PR commit")
    # Remove only these exact report files so reused workspaces cannot yield stale green evidence.
    for module, classname in SUITES:
        (ROOT / module / "target/surefire-reports" / f"TEST-{classname}.xml").unlink(missing_ok=True)
    selector = ",".join(
        classname + "#" + "+".join(methods) for (_, classname), methods in SUITES.items()
    )
    subprocess.run(["docker", "info"], cwd=ROOT, check=True)
    # Upstream reactor modules need to permit absent selectors; the exact target XML below does not.
    subprocess.run([
        "mvn", "-B", "-ntp", "-pl", f"{AI},{METADATA}", "-am", "-Pfull-regression",
        "-Dpangrova.test.postgres.fixed16=true",
        "-Dsurefire.failIfNoSpecifiedTests=false", "-DfailIfNoTests=false",
        f"-Dtest={selector}", "package",
    ], cwd=ROOT, check=True)
    for (module, classname), methods in SUITES.items():
        require_report(ROOT / module / "target/surefire-reports" / f"TEST-{classname}.xml", classname, methods)
    print(f"Qualified {sum(map(len, SUITES.values()))} exact PostgreSQL-only cases at {current}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Usage: qualify-postgres-metadata.py <exact commit SHA>")
    main(sys.argv[1])
