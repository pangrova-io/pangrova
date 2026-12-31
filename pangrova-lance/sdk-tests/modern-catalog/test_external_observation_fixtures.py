"""Read real SDK files to check the historical BIGINT fixture's independent oracle."""
import base64
import tempfile
import unittest
from pathlib import Path

import lance
import pyarrow as pa

from external_observation_fixtures import manifest, verify_snapshot


class HistoricalScalarReadTest(unittest.TestCase):
    def check_appended(self, dtype, values, described):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "source.lance"
            lance.write_dataset(pa.table({"id": pa.array(values[:1], type=dtype)}), root,
                                enable_v2_manifest_paths=True)
            ds = lance.write_dataset(pa.table({"id": pa.array(values[1:], type=dtype)}),
                                     root, mode="append")
            data = ["data/" + f.path for frag in ds.get_fragments() for f in frag.data_files()]
            paths = [manifest(2), *data]
            originals = {p: base64.b64encode((root / p).read_bytes()) for p in paths}
            # The reader is given only version 2's manifest and its real SDK data files.
            restore = Path(temporary) / "version2.lance"
            for path in paths:
                target = restore / path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes((root / path).read_bytes())
            verify_snapshot(restore, 2, {"manifest": manifest(2), "paths": paths, "rows": described},
                            originals, ds.schema)

    def test_accepts_historical_bigint_rows(self):
        self.check_appended(pa.int64(), [7, 9], [7, 9])

    def test_rejects_numerically_equal_double_rows(self):
        with self.assertRaisesRegex(AssertionError, "expected original BIGINT"):
            self.check_appended(pa.float64(), [7.0, 9.0], [7, 9])

    def test_rejects_consistent_but_different_bigint_dataset(self):
        with self.assertRaisesRegex(AssertionError, "snapshot description"):
            self.check_appended(pa.int64(), [70, 90], [70, 90])

    def test_rejects_different_sdk_rows_even_with_expected_description(self):
        with self.assertRaisesRegex(AssertionError, "SDK id rows"):
            self.check_appended(pa.int64(), [70, 90], [7, 9])


if __name__ == "__main__":
    unittest.main()
