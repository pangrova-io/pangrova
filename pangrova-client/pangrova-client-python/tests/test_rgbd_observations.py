"""Validate synchronized observations before a remote FILE read."""

from pathlib import Path
import sys
import unittest

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from rgbd_observations import SENSORS, insert_features, nearest_frames, observation
finally:
    sys.path.remove(str(EXAMPLES))


class ObservationTest(unittest.TestCase):
    def test_rejects_bad_calibration_or_missing_telemetry_before_media_io(self):
        row = dict.fromkeys(SENSORS, 1)
        row.update(camera_id="front", label="stationary", width=8, height=6)
        for key, bad in (("camera_id", ""), ("label", " "), ("joint_millirad", None),
                         ("action_code", True), ("ax_mm_s2", 1.2), ("gx_mrad_s", None),
                         ("fx_mpx", 0), ("cy_mpx", 6000), ("cx_mpx", -1), ("frame_id", -1)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                observation(None, None, {**row, key: bad})

    def test_feature_bounds_reject_invalid_work_before_submission(self):
        table = ("lake", "default", "features")
        valid = (0, 0, 0, 65535)
        with self.assertRaises(ValueError):
            insert_features(None, table, dict.fromkeys(range(257), valid))
        with self.assertRaises(ValueError):
            insert_features(None, table, {True: valid})
        with self.assertRaises(ValueError):
            nearest_frames(None, "lake.default.features", valid, 1)
        for count, values in ((0, valid), (257, valid), (1, (256, 0, 0, 0)), (1, (1, 2, 3, -1))):
            with self.subTest(count=count, values=values), self.assertRaises(ValueError):
                nearest_frames(None, table, values, count)
