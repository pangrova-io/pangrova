"""Every runtime command has exactly its owning dispatcher route."""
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
            symmetry.DISPATCHER.read_text(encoding="utf-8"),
            symmetry.HOST_DISPATCHER.read_text(encoding="utf-8"),
            symmetry.HOST_INGRESS.read_text(encoding="utf-8"),
            symmetry.STAGE_CODEC.read_text(encoding="utf-8")))

    def test_retirement_ack_has_complete_host_only_route(self):
        proto = symmetry.PROTO.read_text(encoding="utf-8")
        native = symmetry.DISPATCHER.read_text(encoding="utf-8")
        host = symmetry.HOST_DISPATCHER.read_text(encoding="utf-8")
        ingress = symmetry.HOST_INGRESS.read_text(encoding="utf-8")
        codec = symmetry.STAGE_CODEC.read_text(encoding="utf-8")
        self.assertEqual([], symmetry.evaluate(proto, native, host, ingress, codec))
        # The lifecycle is incomplete without any of its actual owner routes.
        for missing in [("", ingress, codec), (host, "", codec), (host, ingress, "")]:
            self.assertIn(
                f"{symmetry.HOST_RETIREMENT_ACK} has no complete Worker host route",
                symmetry.evaluate(proto, native, *missing))
        self.assertIn(
            f"{symmetry.HOST_RETIREMENT_ACK} must not have a Native dispatcher case",
            symmetry.evaluate(proto, native + f"\ncase proto::{symmetry.HOST_RETIREMENT_ACK}:",
                              host, ingress, codec))

    def test_declared_command_without_native_case_fails(self):
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_B is declared but the Native dispatcher has no case"],
            symmetry.evaluate(PROTO, DISPATCH))

    def test_undeclared_native_case_fails(self):
        self.assertEqual(
            ["RUNTIME_COMMAND_TYPE_B is declared but the Native dispatcher has no case",
             "RUNTIME_COMMAND_TYPE_C has a Native dispatcher case but is not declared"],
            symmetry.evaluate(
                PROTO,
                DISPATCH + "  case proto::RUNTIME_COMMAND_TYPE_C:\n    break;\n"))


if __name__ == "__main__":
    unittest.main()
