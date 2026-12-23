from pathlib import Path
import importlib.util
import os
import tempfile
import unittest
import warnings
from zipfile import ZipFile

spec = importlib.util.spec_from_file_location("recorder", Path(__file__).resolve().parents[3] / "pangrova-testing/pangrova-testing-benchmark/scripts/record-jmh-inputs.py")
assert spec.loader
r = importlib.util.module_from_spec(spec)
spec.loader.exec_module(r)


class ManifestTest(unittest.TestCase):
    def test_same_or_distinct_payloads_and_no_raw_env(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            base, candidate, runtime = (root / name for name in ("before.jar", "after.jar", "jdk"))
            runtime.mkdir()
            (runtime / "release").write_text("synthetic JDK")
            def put(path, rows):
                with ZipFile(path, "w") as archive:
                    for n, v in rows:
                        archive.writestr(n, v)
            put(base, [("X.class", b"base"), ("unchanged", b"same"), ("deleted", b"x")])
            put(candidate, [("unchanged", b"same"), ("X.class", b"next"), ("added", b"new")])
            os.environ["JAVA_TOOL_OPTIONS"] = "must not appear in artifact"
            try:
                result = r.collect(base, candidate, runtime, min(os.sched_getaffinity(0)))
                self.assertNotIn("must not appear", str(result))
                self.assertIn("JAVA_TOOL_OPTIONS", result["environment_variables_present"])
            finally:
                del os.environ["JAVA_TOOL_OPTIONS"]
            self.assertEqual([x["entry"] for x in result["jars"]["different_payloads"]],
                             ["X.class", "added", "deleted"])
            self.assertIsNone(result["jars"]["different_payloads"][1]["base"])
            self.assertIsNone(result["jars"]["different_payloads"][2]["candidate"])
            self.assertIsNone(result["jdk_file_sha256"]["lib/modules"])
            self.assertEqual(r.collect(base, base, runtime, 0)["jars"]["different_payloads"], [])
    def test_duplicates_are_never_silently_collapsed(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t) / "bad.jar"
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", UserWarning)
                with ZipFile(p, "w") as archive:
                    archive.writestr("same", b"one")
                    archive.writestr("same", b"two")
            with self.assertRaisesRegex(ValueError, "duplicate"):
                r.jar_inventory(p)


if __name__ == "__main__":
    unittest.main()
