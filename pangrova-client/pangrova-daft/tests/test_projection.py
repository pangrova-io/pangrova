import importlib.util
import os
from pathlib import Path
from types import SimpleNamespace
import unittest

if os.environ.get("PANGROVA_INSTALLED_WHEEL_TEST") == "1":
    from pangrova_daft import _projection as mod
else:
    spec = importlib.util.spec_from_file_location(
        "projection", Path(__file__).parents[1] / "src/pangrova_daft/_projection.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)


class ProjectionContract(unittest.TestCase):
    def test_source_order_not_required_columns_order(self):
        fields = ("a", "b", "c")
        self.assertEqual(mod.projected_columns(fields, None), fields)
        self.assertEqual(mod.projected_columns(fields, ["c", "a"]), ("a", "c"))
        self.assertEqual(mod.projected_columns(fields, ["b"]), ("b",))

    def test_empty_unknown_duplicate_and_wrong_type_rejected(self):
        for value in ([], ["c", "secret"], ["a", "a"], [1], "a"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    mod.projected_columns(("a", "c"), value)

    def test_no_silent_predicate_or_limit(self):
        neutral = dict(filters=None, partition_filters=None, limit=None, aggregation=None)
        mod.require_supported_pushdowns(SimpleNamespace(**neutral))
        for field, value in (("filters", object()), ("partition_filters", object()),
                             ("aggregation", object())):
            with self.subTest(field=field):
                with self.assertRaises(NotImplementedError):
                    mod.require_supported_pushdowns(SimpleNamespace(**(neutral | {field: value})))

    def test_native_limit_validation_preserves_source_projection(self):
        neutral = dict(filters=None, partition_filters=None, limit=None, aggregation=None, columns=["a"])
        for limit in (0, 1, (1 << 63)-1):
            self.assertEqual(mod.native_scan_columns(("a", "b"), SimpleNamespace(**(neutral | {"limit": limit}))), ("a",))
        for limit in (True, -1, 2**63, 1.5, "1"):
            with self.assertRaises(ValueError):
                mod.native_scan_columns(("a", "b"), SimpleNamespace(**(neutral | {"limit": limit})))

    def test_residual_native_scan_keeps_only_authorized_predicate_fields(self):
        neutral = dict(filters=None, partition_filters=None, limit=None, aggregation=None, columns=["a"])
        self.assertEqual(mod.native_scan_columns(("a", "b", "c"), SimpleNamespace(**neutral)), ("a",))
        for required, expected in [({"b"}, ("a", "b")), (set(), ("a",))]:
            push = SimpleNamespace(**(neutral | {"filters": object(), "filter_required_column_names": lambda: required}))
            self.assertEqual(mod.native_scan_columns(("a", "b", "c"), push), expected)
        for required in ({"secret"}, {1}, ["b"]):
            push = SimpleNamespace(**(neutral | {"filters": object(), "filter_required_column_names": lambda: required}))
            with self.assertRaises(ValueError):
                mod.native_scan_columns(("a", "b", "c"), push)

    def test_adapter_uses_only_public_pangrova_integration_imports(self):
        import ast
        private_imports = []
        for path in sorted(Path(mod.__file__).resolve().parent.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("pangrova.integrations."):
                    private_imports.append((path.name, node.module))
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        if alias.name.startswith("pangrova.integrations."):
                            private_imports.append((path.name, alias.name))
        self.assertEqual(private_imports, [])


if __name__ == "__main__":
    unittest.main()
