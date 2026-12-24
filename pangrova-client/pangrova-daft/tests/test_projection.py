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
                             ("limit", 0), ("aggregation", object())):
            with self.subTest(field=field):
                with self.assertRaises(NotImplementedError):
                    mod.require_supported_pushdowns(SimpleNamespace(**(neutral | {field: value})))


if __name__ == "__main__":
    unittest.main()
