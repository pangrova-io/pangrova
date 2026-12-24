import unittest

import pyarrow as pa

from pangrova_ray.inference import PREDICTION, linear_inference_batch
from pangrova_ray.source import ORDINAL


class InferenceExampleTest(unittest.TestCase):
    def test_real_arrow_exact_sample_identity_and_predictions(self):
        ids = [(1 << 53) + 11, (1 << 53) + 12, (1 << 53) + 13]
        source = pa.table({ORDINAL: pa.array(ids, type=pa.int64()), "feature": [-3.0, 0.0, 4.5]})
        first = linear_inference_batch(source)
        self.assertEqual(first, linear_inference_batch(source))
        self.assertEqual(first[ORDINAL].to_pylist(), ids)
        self.assertEqual(first[PREDICTION].to_pylist(), [-5.0, 1.0, 10.0])
        self.assertFalse(first.schema.field(ORDINAL).nullable)

    def test_no_lossy_ids_or_invalid_features(self):
        for value in (
            pa.table({ORDINAL: [1.0], "feature": [1.0]}),
            pa.table({ORDINAL: pa.array([None], type=pa.int64()), "feature": [1.0]}),
            pa.table({ORDINAL: [1], "feature": pa.array([None], type=pa.float64())}),
            pa.table({ORDINAL: [1], "feature": [float("inf")]}),
            pa.table({ORDINAL: list(range(1025)), "feature": [1.0]*1025}),
        ):
            with self.assertRaises(ValueError):
                linear_inference_batch(value)

if __name__ == "__main__":
    unittest.main()
