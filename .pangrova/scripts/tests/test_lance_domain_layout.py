"""Keep the Lance source layout and its existing public/native boundary aligned."""
from collections import Counter
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[3]
LANCE = ROOT / "pangrova-lance"
SOURCE = LANCE / "src"


class LanceDomainLayoutTest(unittest.TestCase):
    def test_source_root_contains_domain_entry_points_not_flat_implementations(self):
        self.assertEqual({path.name for path in SOURCE.glob("*.rs")}, {"lib.rs"})
        crate = (SOURCE / "lib.rs").read_text()
        domains = set(re.findall(r"(?m)^mod (\w+);$", crate))
        self.assertLessEqual(
            {"ffi", "table", "read", "write", "blob", "schema", "storage", "qualification"},
            domains,
        )
        for domain in domains:
            self.assertTrue((SOURCE / domain / "mod.rs").is_file(), domain)
        self.assertFalse(re.search(r"(?m)^pub\s+mod\s", crate))

    def test_header_and_source_describe_one_identical_lance_abi(self):
        header = (LANCE / "include/lance_c_ffi.h").read_text()
        header = re.sub(r"/\*.*?\*/|//[^\n]*", "", header, flags=re.S)
        declared = set(re.findall(r"\b(lance_ffi_\w+)\s*\(", header))
        self.assertGreater(len(declared), 0)
        exports = Counter()
        for source in SOURCE.rglob("*.rs"):
            exports.update(re.findall(
                r'extern\s+"C"\s+fn\s+(lance_ffi_\w+)\b', source.read_text(),
            ))
        self.assertEqual(exports, Counter({symbol: 1 for symbol in declared}))

    def test_explicit_rust_paths_and_ci_selection_are_reachable(self):
        for source in SOURCE.rglob("*.rs"):
            for path in re.findall(r'#\[path\s*=\s*"([^"]+)"\]', source.read_text()):
                self.assertTrue((source.parent / path).is_file(), f"{source}: {path}")
        workflow = (ROOT / ".github/workflows/lance-sdk-compatibility.yml").read_text()
        self.assertNotRegex(workflow, r"\bmodern_\w+::")
        for marker in ("table::snapshot::", "ffi::selected_reader::", "write::preparation::"):
            self.assertIn(marker, workflow)
