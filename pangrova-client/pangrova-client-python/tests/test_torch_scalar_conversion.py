"""Original Arrow scalar validity, independent of any service or model state."""

from types import SimpleNamespace
import unittest

import numpy as np
import pyarrow as pa
import torch

from pangrova.integrations.torch import convert_arrow_batch, numeric_tensors


class TorchScalarConversionTest(unittest.TestCase):
    def convert(self, values, budget=1024):
        batch = pa.record_batch({"value": values})
        manifest = SimpleNamespace(columns=("value",))
        return convert_arrow_batch(batch, manifest, manifest.columns,
                                   output_max_bytes=budget)["value"]

    def test_half_scalar_exact_bits_and_nulls_in_selected_slice(self):
        # Distinct signalling/quiet NaN payloads, signed zero, infinities and
        # subnormals are source values, not missing values. The hidden bytes
        # beneath the null, preceding and succeeding the slice are not output.
        bits = np.array([0x3C00, 0x8000, 0x7C01, 0x7E55, 0x1234, 0x7C00, 0xFC00,
                         0x0001, 0x4000], dtype=np.uint16)
        array = pa.Array.from_buffers(
            pa.float16(), len(bits), [pa.py_buffer(b"\xEF\x01"), pa.py_buffer(bits)],
            null_count=1,
        ).slice(1, 7)
        result = self.convert(array, budget=len(array) * 3)
        self.assertEqual(result["values"].dtype, torch.float16)
        self.assertEqual(result["valid"].dtype, torch.bool)
        self.assertEqual(result["valid"].tolist(), [True, True, True, False, True, True, True])
        np.testing.assert_array_equal(result["values"].numpy().view(np.uint16),
                                      [0x8000, 0x7C01, 0x7E55, 0, 0x7C00, 0xFC00, 0x0001])
        # The returned tensor owns its storage; modifying it cannot change
        # the original Arrow backing array.
        result["values"][0] = 2
        self.assertEqual(int(bits[1]), 0x8000)
        self.assertEqual(int(bits[4]), 0x1234)
        with self.assertRaisesRegex(ValueError, "budget"):
            self.convert(array, budget=len(array) * 3 - 1)

    def test_half_scalar_nonnull_and_empty_batch_agree_with_dense_consumer(self):
        values = pa.array([np.float16(-0.0), np.float16(2.5)], type=pa.float16())
        for array in (values, values.slice(1, 0)):
            with self.subTest(length=len(array)):
                result = self.convert(array)
                dense, = numeric_tensors(pa.record_batch({"value": array}), ("value",))
                self.assertEqual(result["values"].dtype, torch.float16)
                self.assertEqual(result["valid"].tolist(), [True] * len(array))
                np.testing.assert_array_equal(result["values"].numpy().view(np.uint16),
                                              dense.numpy().view(np.uint16))

    def test_other_scalar_dtypes_retain_exact_values_and_null_policy(self):
        for arrow, expected_type, value in ((pa.bool_(), torch.bool, True),
                                            (pa.int64(), torch.int64, 2**60 + 1),
                                            (pa.uint64(), torch.uint64, 2**64 - 1),
                                            (pa.float32(), torch.float32, -0.0),
                                            (pa.float64(), torch.float64, 1.0000000000000002)):
            with self.subTest(arrow=arrow):
                result = self.convert(pa.array([value, None], type=arrow))
                self.assertEqual(result["values"].dtype, expected_type)
                self.assertEqual(result["values"].tolist(), [value, False if arrow == pa.bool_() else 0])
                self.assertEqual(result["valid"].tolist(), [True, False])
                if arrow == pa.float32():
                    self.assertEqual(result["values"].numpy().view(np.uint32).tolist(),
                                     [0x80000000, 0])
