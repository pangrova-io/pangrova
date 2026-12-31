"""Read-only NumPy representation expected by the retained SQL tensor fixture."""

from dataclasses import replace
from pathlib import Path
import sys
import unittest

import numpy as np
from pangrova.dataset_tensor import DatasetTensorLayout, DatasetVariableTensorLayout

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "acceptance"))
try:
    from fixed_tensor import verify_tensor_layouts, verify_tensor_view
finally:
    sys.path.pop(0)


class FixedTensorQualificationTest(unittest.TestCase):
    def setUp(self):
        self.fixed = DatasetTensorLayout("tensor", "float32", (2, 2), ("height", "width"), "big", "mm", 16)
        self.empty = DatasetTensorLayout("empty_tensor", "uint8", (0,), ("points",), "little", "1", 0)
        self.variable = DatasetVariableTensorLayout("variable_tensor", "tensor_shape", "float32",
                                                   ("height", "width"), "big", "mm")

    def test_original_typed_views(self):
        verify_tensor_layouts((self.empty, self.fixed), (self.variable,))
        payload = memoryview(bytes.fromhex("000000003f800000c020000040500000"))
        verify_tensor_view(self.fixed.view(payload), ">f4")
        verify_tensor_view(self.variable.view(payload, (1, 4)), ">f4")
        verify_tensor_view(self.empty.view(memoryview(b"")), "|u1")

    def test_zero_bytes_do_not_establish_the_declared_dtype_or_unit(self):
        for changes in ({"dtype": "int8"}, {"unit": "m"}, {"axes": ("rows",)}, {"byte_order": "big"}):
            with self.subTest(changes=changes), self.assertRaisesRegex(AssertionError, "SQL layout"):
                verify_tensor_layouts((self.fixed, replace(self.empty, **changes)), (self.variable,))
        wrong = replace(self.empty, dtype="int8").view(memoryview(b""))
        self.assertEqual(wrong.shape, (0,))
        with self.assertRaisesRegex(AssertionError, "dtype"):
            verify_tensor_view(wrong, "|u1")

    def test_equal_float_values_do_not_establish_width_or_endianness(self):
        with self.assertRaisesRegex(AssertionError, "SQL layout"):
            verify_tensor_layouts((self.fixed, self.empty), (replace(self.variable, dtype="float64"),))
        for dtype in ("<f4", ">f8"):
            wrong = np.array([0., 1., -2.5, 3.25], dtype=dtype).reshape(2, 2)
            wrong.flags.writeable = False
            with self.subTest(dtype=dtype), self.assertRaisesRegex(AssertionError, "dtype"):
                verify_tensor_view(wrong, ">f4")
