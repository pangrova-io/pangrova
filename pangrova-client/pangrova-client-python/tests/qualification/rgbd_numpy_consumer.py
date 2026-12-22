"""Opt-in external NumPy RGB-D consumer qualification; not a required SDK dependency.

Install NumPy independently in the application environment alongside Pangrova's
Arrow extra, then run this file explicitly. Reuse the real Flight/HTTP/SQLite
checkpoint fixture with NumPy replacing the standard-library consumer.
"""
from pathlib import Path
import sys
import unittest

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
try:
    import test_rgbd_episode_example as example
finally:
    sys.path.pop(0)
sys.path.insert(0, str(example.EXAMPLES))
try:
    from rgbd_episode import numpy_planes
finally:
    sys.path.pop(0)


class NumPyConsumer(example.RGBDEpisodeTest):
    def consumer_planes(self, frame, ordinal):
        rgb, depth = numpy_planes(frame)
        self.assertEqual((rgb.shape, depth.shape), ((1, 2, 3), (1, 2)))
        self.assertEqual((rgb.dtype, depth.dtype), (np.dtype("uint8"), np.dtype("<u2")))
        self.assertFalse(rgb.flags.writeable)
        self.assertFalse(depth.flags.writeable)
        self.assertTrue(np.shares_memory(rgb, np.frombuffer(frame.rgb8, dtype=np.uint8)))
        self.assertTrue(np.shares_memory(depth, np.frombuffer(frame.depth_mm_le, dtype="<u2")))
        self.assertEqual(depth.tolist(), [[5000 + ordinal, 65530 + ordinal]])
        return rgb.tobytes(), depth.tobytes()


if __name__ == "__main__":
    unittest.main(defaultTest="NumPyConsumer.test_explicit_ordinal_partition_resumes_frame_consumption_from_durable_checkpoint")
