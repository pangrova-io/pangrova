"""Required Python SDK and acceptance contract discovery."""
import argparse
from pathlib import Path
import unittest


CORE_SUITES = frozenset({
    "test_client.py", "test_flight.py", "test_sql.py",
    "test_dataset_client.py", "test_files.py", "test_stage.py",
})
ACCEPTANCE_SUITES = frozenset({
    "test_multimodal_contract.py", "test_consumer_contract.py",
    "test_file_consumer_contract.py",
})


def require_suites(root, names, label):
    if not names <= {path.name for path in root.glob("test_*.py")}:
        raise SystemExit(f"Required {label} contract suites are missing")
    for name in sorted(names):
        suite = unittest.TestLoader().discover(str(root), pattern=name)
        if not suite.countTestCases():
            raise SystemExit(f"Required {label} contract suite is empty: {name}")


def run(core, acceptance):
    require_suites(core, CORE_SUITES, "SDK")
    require_suites(acceptance, ACCEPTANCE_SUITES, "acceptance fixture")
    suite = unittest.TestLoader().discover(str(core))
    for name in sorted(ACCEPTANCE_SUITES):
        suite.addTests(unittest.TestLoader().discover(str(acceptance), pattern=name))
    if not suite.countTestCases():
        raise SystemExit("No SDK tests discovered")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if not result.wasSuccessful() or result.skipped:
        raise SystemExit("SDK contract tests failed or skipped")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("core", type=Path)
    parser.add_argument("acceptance", type=Path)
    args = parser.parse_args()
    run(args.core, args.acceptance)


if __name__ == "__main__":
    main()
