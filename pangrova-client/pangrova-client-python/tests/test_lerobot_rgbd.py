"""The offline trainer accepts complete and exactly synchronized camera frames."""
from pathlib import Path
import sys
import unittest

import pyarrow as pa

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from lerobot_rgbd import _index, _SCHEMA, _tick
finally:
    sys.path.remove(str(EXAMPLES))


class CameraExportTest(unittest.TestCase):
    manifest = "b" * 64

    def frames(self, *updates):
        schema = _SCHEMA.with_metadata({b"manifest_sha256": self.manifest.encode()})
        file = pa.BufferOutputStream()
        with pa.ipc.new_file(file, schema) as writer:
            for i in (3, 1, 2, 0):
                row = dict(episode="original", time_ns=2**53 + 1 + (i // 2) * 100000000,
                           camera=("front", "wrist")[i % 2], id=i, label="sample", action=1, joint=3,
                           imu=[-1, 0, 1, 2, 3, 4], intrinsics=[3000, 3000, 1000, 1000],
                           height=2, width=2, rgb=bytes([i]) * 12, depth=bytes([255, 255]) * 4)
                if i < len(updates):
                    row.update(updates[i])
                writer.write_batch(pa.RecordBatch.from_pylist([row], schema=schema))
        return pa.ipc.open_file(file.getvalue())

    def test_groups_out_of_order_records_without_rounding_or_depth_loss(self):
        reader = self.frames()
        shape, episodes = _index(reader, self.manifest, 10)
        self.assertEqual(shape, (2, 2))
        samples = episodes["original"]
        self.assertEqual([x[0] for x in samples], [2**53 + 1, 2**53 + 100000001])
        row = _tick(reader, samples[0][1], shape)
        self.assertEqual(row["observation.time_ns"].item(), 2**53 + 1)
        self.assertEqual(row["observation.depth_mm.front"].tolist(), [[65535, 65535]] * 2)
        self.assertEqual(row["observation.images.wrist"][0, 0].tolist(), [1, 1, 1])

    def test_rejects_unpaired_repeated_or_damaged_frames(self):
        for update in (dict(camera="wrist"), dict(camera="unknown"), dict(id=2), dict(episode="other"),
                       dict(depth=b"x"), dict(rgb=b""), dict(width=1), dict(time_ns=2**53)):
            with self.subTest(update=update), self.assertRaises(ValueError):
                _index(self.frames(update), self.manifest, 10)
        with self.assertRaises(ValueError):
            _index(self.frames(), "c" * 64, 10)
        with self.assertRaises(ValueError):
            _index(self.frames(), self.manifest, 20)

    def test_rejects_invalid_nested_telemetry_and_calibration_during_index(self):
        for update in (dict(imu=[None, 0, 1, 2, 3, 4]), dict(intrinsics=[1, 1, None, 0]),
                       dict(intrinsics=[0, 1, 0, 0]), dict(intrinsics=[1, 1, 2000, 0]),
                       dict(intrinsics=[1, 1, 0, -1])):
            with self.subTest(update=update), self.assertRaises(ValueError):
                _index(self.frames(update), self.manifest, 10)

    def test_does_not_silently_select_one_cameras_telemetry(self):
        reader = self.frames(dict(joint=9))
        shape, episodes = _index(reader, self.manifest, 10)
        with self.assertRaisesRegex(ValueError, "telemetry"):
            _tick(reader, episodes["original"][0][1], shape)
