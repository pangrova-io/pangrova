"""Exact offsets, nulls and ownership of borrowed fixed/variable Dataset tensor cells."""

import gc
import unittest

import numpy as np
import pyarrow as pa

from pangrova.dataset_tensor import DatasetTensorLayout, DatasetVariableTensorLayout, _binary_cell_views


class DatasetTensorBufferTest(unittest.TestCase):
    def test_sliced_binary_and_large_binary_views_retain_original_data(self):
        fixed = DatasetTensorLayout("value", "uint16", (2,), ("x",), "big", "mm", 4)
        variable = DatasetVariableTensorLayout("value", "shape", "uint16", ("x",), "big", "mm")
        for typ in (pa.binary(), pa.large_binary()):
            with self.subTest(typ=typ):
                # Cross both a bitmap-byte boundary and multiple nonzero offsets before the slice.
                original = pa.array([b"xx"] * 7 + [None, b"", b"\0\x01\x01\0", b"tail"], type=typ)
                column = original.slice(7, 3)
                address = original.buffers()[2].address + 14
                sql_null, empty, value = tuple(_binary_cell_views(column))
                self.assertIsNone(sql_null)
                self.assertEqual(variable.view(empty, (0,)).shape, (0,))
                actual = fixed.view(value)
                dynamic = variable.view(value, (2,))
                for tensor in (actual, dynamic):
                    self.assertEqual(tensor.ctypes.data, address)
                    self.assertFalse(tensor.flags.writeable)
                del original, column, value, empty
                gc.collect()
                np.testing.assert_array_equal(actual, [1, 256])
                np.testing.assert_array_equal(dynamic, actual)

    def test_zero_row_and_all_null_batches_do_not_materialize_tensor_values(self):
        for typ in (pa.binary(), pa.large_binary()):
            self.assertEqual(tuple(_binary_cell_views(pa.array([], type=typ))), ())
            self.assertEqual(tuple(_binary_cell_views(pa.array([None] * 3, type=typ))), (None,) * 3)
