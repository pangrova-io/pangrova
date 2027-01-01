"""Check that every isolated selector produced a passing report in this attempt."""
from pathlib import Path
import sys
import xml.etree.ElementTree as ET


def verify(reports, selection, attempt):
    seen = set()
    for selector in selection.split(","):
        owner, _, methods = selector.partition("#")
        if not owner or owner in seen or not attempt:
            raise ValueError(f"Invalid isolated selection: {selector}")
        seen.add(owner)
        matches = list(reports.glob(f"TEST-*.{owner}.xml"))
        if len(matches) != 1:
            raise ValueError(f"Expected one report for {owner}, found {len(matches)}")
        suite = ET.parse(matches[0]).getroot()
        name = suite.get("name")
        tokens = [p.get("value") for p in suite.findall("properties/property[@name='pangrova.acceptance.run']")]
        if f"TEST-{name}.xml" != matches[0].name or tokens != [attempt]:
            raise ValueError(f"Wrong class or run for {owner}")
        cases = suite.findall("testcase")
        if not cases or any(case.get("classname") != name or not case.get("name")
                            or any(case.find(tag) is not None for tag in ("error", "failure", "skipped"))
                            for case in cases):
            raise ValueError(f"Incomplete isolated test run for {owner}")
        if methods:
            actual = sorted(case.get("name").split("(")[0] for case in cases)
            if sorted(methods.split("+")) != actual:
                raise ValueError(f"Expected {selector}, observed {actual}")


if __name__ == "__main__":
    verify(Path("pangrova-testing/pangrova-testing-integration-tests/target/surefire-reports"),
           sys.argv[1], sys.argv[2])
