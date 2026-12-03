import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

SCANNER = Path(__file__).resolve().parents[1] / "check-native-includes.py"


class NativeIncludeGraphTest(unittest.TestCase):
    def scan(self, files, *options):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, value in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(value)
            return subprocess.run([sys.executable, str(SCANNER), str(root), "--components", *options],
                                  text=True, capture_output=True)

    def test_cycle_in_relative_and_source_root_headers_reports_each_source(self):
        result = self.scan({"a/one.h": '#include "../b/two.h"\n',
                            "b/two.h": '// outside header\n#include <a/one.h>\n'})
        self.assertEqual(1, result.returncode, result.stderr)
        self.assertIn("a/one.h:1 includes b/two.h", result.stderr)
        self.assertIn("b/two.h:2 includes a/one.h", result.stderr)

    def test_engine_cannot_recover_the_command_handle_registry(self):
        result = self.scan({"command/resource/HandleRegistry.h": "",
                            "engine/runner.cpp": '#include "command/resource/HandleRegistry.h"\n'})
        self.assertEqual(1, result.returncode)
        self.assertIn("engine -> command: engine/runner.cpp:1 includes command/resource/HandleRegistry.h", result.stderr)

    def test_forbidden_owner_cannot_leak_through_an_intermediate_header(self):
        for origin, target, bridge in (
                ("engine", "command", "jni"), ("udf", "command", "jni"),
                ("lance", "command", "storage"), ("lance", "jni", "engine"),
                ("lance", "capabilities", "engine")):
            with self.subTest(origin=origin, target=target):
                entry = f"{origin}/runner.cpp"
                intermediate = f"{bridge}/callback.h"
                forbidden = f"{target}/owner.h"
                result = self.scan({
                    entry: f'#include "{intermediate}"\n',
                    intermediate: f'#include "{forbidden}"\n',
                    forbidden: "",
                })
                self.assertEqual(1, result.returncode)
                self.assertIn(f"Forbidden transitive Native dependency {origin} -> {target}:", result.stderr)
                self.assertIn(f"{entry}:1 includes {intermediate}", result.stderr)
                self.assertIn(f"{intermediate}:1 includes {forbidden}", result.stderr)

    def test_jni_implementation_can_assemble_without_exposing_command_headers(self):
        result = self.scan({
            "engine/runner.cpp": '#include "jni/callback.h"\n',
            "udf/impl.cpp": '#include "jni/callback.h"\n',
            "jni/callback.h": "",
            "jni/entry.cpp": '#include "jni/callback.h"\n#include "command/owner.h"\n',
            "command/owner.h": "",
        })
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("4 local edges, 0 cycles", result.stdout)

    def test_lance_cannot_load_command_headers_for_storage_authorization(self):
        result = self.scan({"command/task/Storage.h": "",
                            "lance/control.cpp": '#include <command/task/Storage.h>\n'})
        self.assertEqual(1, result.returncode)
        self.assertIn("lance -> command: lance/control.cpp:1 includes command/task/Storage.h", result.stderr)

    def test_lance_uses_engine_owned_generic_type_contracts(self):
        result = self.scan({"capabilities/type.h": "",
                            "lance/types.cpp": '#include <capabilities/type.h>\n'})
        self.assertEqual(1, result.returncode)
        self.assertIn("lance -> capabilities: lance/types.cpp:1 includes capabilities/type.h", result.stderr)

    def test_jni_assembles_lance_memory_and_udf_error_reporting(self):
        for origin, target in (("lance", "jni"), ("udf", "command")):
            with self.subTest(origin=origin, target=target):
                result = self.scan({target + "/entry.h": "",
                                    origin + "/impl.cpp": f'#include "{target}/entry.h"\n'})
                self.assertEqual(1, result.returncode)
                self.assertIn(f"{origin} -> {target}: {origin}/impl.cpp:1", result.stderr)

    def test_bidirectional_component_calls_with_acyclic_headers(self):
        result = self.scan({"a/api.h": "", "b/api.h": "",
                            "a/source.cpp": '#include "b/api.h"\n',
                            "b/source.cpp": '#include <a/api.h>\n'})
        self.assertEqual(1, result.returncode)
        self.assertIn("New cyclic Native component edge a -> b: a/source.cpp:1", result.stderr)
        self.assertIn("a -> b:", result.stdout)
        self.assertIn("b -> a:", result.stdout)
        self.assertIn("Cyclic source-component groups: 1\n  a, b\n", result.stdout)

    def test_existing_reciprocal_edges_and_new_one_way_edge(self):
        result = self.scan({"engine/api.h": "", "jni/api.h": "", "isolated/api.h": "",
                            "jni/init.cpp": '#include "engine/api.h"\n',
                            "engine/run.cpp": '#include "jni/api.h"\n#include "isolated/api.h"\n'})
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("3 local edges, 0 cycles", result.stdout)

    def test_parsed_artifact_cache_reverse_edges_stay_retired(self):
        for algorithm in ("indexing", "vector"):
            with self.subTest(algorithm=algorithm):
                result = self.scan({
                    "capabilities/api.h": "",
                    algorithm + "/api.h": "",
                    "capabilities/impl.cpp": f'#include "{algorithm}/api.h"\n',
                    algorithm + "/impl.cpp": '#include "capabilities/api.h"\n',
                })
                self.assertEqual(1, result.returncode)
                self.assertIn(
                    f"New cyclic Native component edge {algorithm} -> capabilities:",
                    result.stderr,
                )

    def test_new_edge_inside_existing_component_group(self):
        files = {name + "/api.h": "" for name in ("engine", "jni", "vector")}
        files["engine/run.cpp"] = '#include "jni/api.h"\n#include "vector/api.h"\n'
        files["vector/run.cpp"] = '#include "engine/api.h"\n'
        files["jni/init.cpp"] = '#include "engine/api.h"\n#include "vector/api.h"\n'
        result = self.scan(files)
        self.assertEqual(1, result.returncode)
        self.assertIn("New cyclic Native component edge jni -> vector: jni/init.cpp:2", result.stderr)

    def test_edge_that_is_now_acyclic_must_be_removed_from_the_baseline(self):
        result = self.scan({"engine/api.h": "", "jni/init.cpp": '#include "engine/api.h"\n'},
                           "--verify-component-baseline")
        self.assertEqual(1, result.returncode)
        self.assertIn("Remove resolved cyclic edge from the Native baseline: jni -> engine", result.stderr)

    def test_reports_separate_groups_even_when_one_reaches_another(self):
        files = {name + "/api.h": "" for name in "abcdef"}
        for origin, targets in {"a": "b", "b": "c", "c": "ad", "d": "e", "e": "df"}.items():
            files[origin + "/impl.cpp"] = "".join(f'#include "{t}/api.h"\n' for t in targets)
        result = self.scan(files)
        self.assertEqual(1, result.returncode)
        self.assertIn("Cyclic source-component groups: 2\n  a, b, c\n  d, e\n", result.stdout)

    def test_paths_in_comments_and_raw_strings_are_not_edges(self):
        result = self.scan({"engine/a.cpp": '/*\n#include "a.cpp"\n*/\n'
                            'auto s = R"x(\n#include "a.cpp"\n)x";\n'
                            '#include \\\n "header.h"\n',
                            "engine/header.h": '#include <external/sdk.h>\n'})
        self.assertEqual(0, result.returncode, result.stderr)
        self.assertIn("1 local edges, 0 cycles", result.stdout)

    def test_empty_source_is_an_error(self):
        self.assertNotEqual(0, self.scan({}).returncode)
