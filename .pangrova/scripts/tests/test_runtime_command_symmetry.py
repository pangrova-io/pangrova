"""A declared runtime command without a Native case is a one-sided contract."""
import importlib.util
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / ".pangrova/scripts/check-runtime-command-symmetry.py"

spec = importlib.util.spec_from_file_location("runtime_command_symmetry", SCRIPT)
symmetry = importlib.util.module_from_spec(spec)
spec.loader.exec_module(symmetry)

PROTO = ("RUNTIME_COMMAND_TYPE_UNSPECIFIED = 0;\n"
         "RUNTIME_COMMAND_TYPE_A = 1;\n"
         "RUNTIME_COMMAND_TYPE_B = 2;\n")
DISPATCH = "switch (type) {\n  case proto::RUNTIME_COMMAND_TYPE_A:\n    break;\n}\n"


class RuntimeCommandSymmetryTest(unittest.TestCase):
    def test_repository_is_symmetric(self):
        self.assertEqual([], symmetry.evaluate(
            symmetry.PROTO.read_text(encoding="utf-8"),
            symmetry.DISPATCHER.read_text(encoding="utf-8")))

    def test_declared_command_without_native_case_fails(self):
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_B is declared but the Native dispatcher has no case"],
            symmetry.evaluate(PROTO, DISPATCH, pending=frozenset()))

    def test_pending_entry_is_accepted(self):
        self.assertEqual([], symmetry.evaluate(
            PROTO, DISPATCH, pending=frozenset({"RUNTIME_COMMAND_TYPE_B"})))

    def test_stale_pending_entry_fails(self):
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_B is declared but the Native dispatcher has no case",
             "RUNTIME_COMMAND_TYPE_A is pending but already has a Native dispatcher case"],
            symmetry.evaluate(PROTO, DISPATCH, pending=frozenset({"RUNTIME_COMMAND_TYPE_A"})))

    def test_undeclared_native_case_fails(self):
        errors = symmetry.evaluate(
            PROTO,
            DISPATCH + "  case proto::RUNTIME_COMMAND_TYPE_C:\n    break;\n",
            pending=frozenset({"RUNTIME_COMMAND_TYPE_B"}))
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_C has a Native dispatcher case but is not declared"], errors)

    def test_pending_entry_must_be_declared(self):
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_B is declared but the Native dispatcher has no case",
             "RUNTIME_COMMAND_TYPE_D is pending but not declared"],
            symmetry.evaluate(PROTO, DISPATCH, pending=frozenset({"RUNTIME_COMMAND_TYPE_D"})))


if __name__ == "__main__":
    unittest.main()
