"""Input/parser contract tests only; never actual G6 qualification."""
import importlib.util
from pathlib import Path
import unittest

HERE = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("record_g6", HERE / "record-g6.py")
g6 = importlib.util.module_from_spec(spec)
spec.loader.exec_module(g6)

class EvidenceInputTests(unittest.TestCase):
    def test_native_gate_preserves_process_failure_and_rejects_incomplete_evidence(self):
        ok = dict(native_aggregate_exit=0, native_executable_provenance_verified=True,
                  native_original_gate_pass=True, errors=[], g6="NOT_QUALIFIED")
        self.assertEqual(g6.native_exit(ok), 0)
        self.assertEqual(g6.native_exit(dict(ok, native_aggregate_exit=134)), 134)
        for invalid in (dict(native_executable_provenance_verified=False),
                        dict(native_original_gate_pass=False), dict(errors=["invalid receipt"])):
            self.assertNotEqual(g6.native_exit(ok | invalid), 0)

    def test_preserve_all_original_a_ids_and_original_minimum(self):
        rows = g6.map_rows()
        self.assertEqual([row["id"] for row in rows], [f"A{i:02}" for i in range(1, 33)])
        self.assertTrue(all(row["minimum_acceptance"] for row in rows))

    def test_even_complete_native_support_never_qualifies_g6(self):
        rows = g6.map_rows()
        unique = {name for row in rows for name in row["native_partial_tests"]}
        log = "\n".join(f"test {name} ... ok" for name in sorted(unique))
        result = g6.summarize(rows, log, True)
        self.assertTrue(any(row["native_support"] == "VERIFIED_PARTIAL" for row in result))
        self.assertTrue(all(row["g6"] == "MISSING_FULL_CHAIN_EVIDENCE" for row in result))
        self.assertFalse(any(row["native_support"] == "VERIFIED_PARTIAL" for row in g6.summarize(rows, log, False)))

    def test_signed_voters_require_the_cluster_scenario(self):
        rows = g6.map_rows()
        names = [name for row in rows for name in row["native_partial_tests"]
                 if name.endswith("::actual_signed_three_root_voters_ready_restart_before_release")]
        self.assertEqual(len(names), 2)
        self.assertEqual(names[0], names[1])
        name = names[0]
        self.assertTrue(name.startswith("qualification::cluster::"))
        self.assertEqual(g6.one_result(f"test {name} ... ok", name), ["ok"])
        other = name.replace("qualification::cluster::", "other::cluster::")
        self.assertEqual(g6.one_result(f"test {other} ... ok", name), [])

    def test_duplicate_failed_or_missing_native_lines_never_count(self):
        rows = g6.map_rows()
        first = next(row for row in rows if row["native_partial_tests"])
        name = first["native_partial_tests"][0]
        self.assertEqual(g6.one_result(f"test {name} ... ok\ntest {name} ... ok", name), ["ok", "ok"])
        result = g6.summarize(rows, f"test {name} ... FAILED", True)
        self.assertEqual(next(row for row in result if row["id"] == first["id"])["native_support"], "FAILED_OR_MISSING")

if __name__ == "__main__":
    unittest.main()
