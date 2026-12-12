"""Required Python SDK and acceptance contract discovery."""
import argparse
from pathlib import Path
import subprocess
import sys
import unittest


CORE_SUITES = frozenset({
    "test_client.py", "test_flight.py", "test_sql.py",
    "test_dataset_client.py", "test_files.py", "test_stage.py",
    "test_external_training_framework_examples.py",
})
FILE_CONSUMER_SUITE = "test_file_consumer_contract.py"
ACCEPTANCE_SUITES = frozenset({
    "test_multimodal_contract.py", "test_consumer_contract.py",
    FILE_CONSUMER_SUITE,
})


def require_suites(root, names, label):
    if not names <= {path.name for path in root.glob("test_*.py")}:
        raise SystemExit(f"Required {label} contract suites are missing")
    for name in sorted(names):
        suite = unittest.TestLoader().discover(str(root), pattern=name)
        if not suite.countTestCases():
            raise SystemExit(f"Required {label} contract suite is empty: {name}")


def run_suite(suite):
    if not suite.countTestCases():
        raise SystemExit("No SDK tests discovered")
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    return result.wasSuccessful() and not result.skipped


def run_file_consumer(acceptance):
    require_suites(acceptance, {FILE_CONSUMER_SUITE}, "acceptance fixture")
    suite = unittest.TestLoader().discover(str(acceptance), pattern=FILE_CONSUMER_SUITE)
    if not run_suite(suite):
        raise SystemExit("FILE consumer contract tests failed or skipped")


def run(core, acceptance):
    # The standalone FILE consumer measures the process-lifetime RSS high
    # water mark. Run its complete fixture in a fresh interpreter before
    # loading any Arrow/Flight fixtures, which include unrelated memory peaks.
    # Preserve the venv and the installed-wheel invocation's isolated mode.
    command = [sys.executable]
    if sys.flags.isolated:
        command.append("-I")
    command.extend([str(Path(__file__).resolve()), str(core), str(acceptance), "--file-consumer-only"])
    file_result = subprocess.run(command, check=False)
    remaining_acceptance = ACCEPTANCE_SUITES - {FILE_CONSUMER_SUITE}
    require_suites(core, CORE_SUITES, "SDK")
    require_suites(acceptance, remaining_acceptance, "acceptance fixture")
    suite = unittest.TestLoader().discover(str(core))
    for name in sorted(remaining_acceptance):
        suite.addTests(unittest.TestLoader().discover(str(acceptance), pattern=name))
    core_passed = run_suite(suite)
    if not core_passed or file_result.returncode != 0:
        raise SystemExit("SDK contract tests failed or skipped")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("core", type=Path)
    parser.add_argument("acceptance", type=Path)
    parser.add_argument("--file-consumer-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.file_consumer_only:
        run_file_consumer(args.acceptance)
    else:
        run(args.core, args.acceptance)


if __name__ == "__main__":
    main()
