"""Required Python SDK and acceptance contract discovery."""
import argparse
from pathlib import Path
import subprocess
import sys
import unittest


TRAINING_CASES_SUITE = "test_multimodal_training_cases.py"
ROBOT_CASE = ("test_multimodal_training_cases.MultimodalTrainingCaseTest."
              "test_lerobot_v3_actual_reader_reopens_two_cameras_across_episode_boundary")
CORE_SUITES = frozenset({
    "test_client.py", "test_flight.py", "test_sql.py",
    "test_dataset_client.py", "test_files.py", "test_stage.py", "test_dataset_locator.py",
    "test_dataset_blob.py",
    "test_integration_contract.py", "test_integration_checkpoint.py", "test_integration_output.py",
    "test_integration_multipart_output.py", "test_stage_receipt_roster.py", "test_torch_integration.py",
    "test_torch_collective.py",
    "test_torch_collective_owner.py",
    "test_torch_collective_network.py",
    "test_storage_acceleration_authority.py", "test_storage_acceleration_mount_preflight.py",
    "test_verified_media_cache.py", "test_verified_media_read_hook.py", "test_replica_media_cache.py",
    "test_external_training_framework_examples.py", TRAINING_CASES_SUITE,
    "test_multimodal_temporal_live.py", "test_multimodal_derivation_plan.py",
    "test_multimodal_typed_snapshot.py",
    "test_multimodal_file_campaign.py", "test_multimodal_file_campaign_faults.py",
    "test_multimodal_ros2_range.py",
    "test_multimodal_dicom_phantom_source.py",
    "test_multimodal_visa_source.py",
    "test_multimodal_fzi_source.py",
    "test_multimodal_retained_case.py",
    "test_multimodal_real_case_replay.py",
    "test_stage_authority.py",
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



def leaf_tests(suite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from leaf_tests(item)
        else:
            yield item


def split_robot_case(suite):
    tests = list(leaf_tests(suite))
    robot = [test for test in tests if test.id() == ROBOT_CASE]
    if len(robot) != 1:
        raise SystemExit("Required isolated LeRobot contract must be discovered exactly once")
    remaining = [test for test in tests if test.id() != ROBOT_CASE]
    return unittest.TestSuite(remaining), unittest.TestSuite(robot)


def run_robot(core):
    require_suites(core, {TRAINING_CASES_SUITE}, "SDK")
    loader = unittest.TestLoader()
    suite = loader.discover(str(core), pattern=TRAINING_CASES_SUITE)
    if loader.errors:
        raise SystemExit("Isolated LeRobot contract module did not load")
    _, robot = split_robot_case(suite)
    if not run_suite(robot):
        raise SystemExit("Isolated LeRobot contract failed or skipped")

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
    # Exactly one contract uses the incompatible official LeRobot environment.
    # It is required and unskipped in the separate Python 3.12 source/wheel invocations.
    suite, _ = split_robot_case(unittest.TestLoader().discover(str(core)))
    for name in sorted(remaining_acceptance):
        suite.addTests(unittest.TestLoader().discover(str(acceptance), pattern=name))
    core_passed = run_suite(suite)
    if not core_passed or file_result.returncode != 0:
        raise SystemExit("SDK contract tests failed or skipped")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("core", type=Path)
    parser.add_argument("acceptance", type=Path)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--file-consumer-only", action="store_true", help=argparse.SUPPRESS)
    modes.add_argument("--robot-only", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.file_consumer_only:
        run_file_consumer(args.acceptance)
    elif args.robot_only:
        run_robot(args.core)
    else:
        run(args.core, args.acceptance)


if __name__ == "__main__":
    main()
