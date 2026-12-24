"""Verify a fixed external producer clock/frame declaration using actual Arrow and FILE clients."""
import hashlib
import json
from pathlib import Path
import sys
import tempfile
from threading import Thread
import unittest

from pangrova import Client
from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileLocation, FileSpace
from test_client import coordinator
from test_dataset_client import FixtureRest
from test_seekable_file import SparseRangeFixture

EXAMPLES = Path(__file__).resolve().parents[3] / "examples/python"
sys.path.insert(0, str(EXAMPLES))
try:
    from rgbd_observations import (OBSERVATION_COLUMNS, NORMALIZED_OBSERVATION_COLUMNS,
                                   observation, observations)
    from rgbd_normalization import NormalizationManifest
finally:
    sys.path.remove(str(EXAMPLES))
from test_rgbd_episode_example import DescriptorFlight

BASE = 2**53 + 1
SCOPE = {"episode_id": "arm01", "camera_id": "front", "capture_version": "fixed-recording-v1"}


def mapping():
    common = {**SCOPE, "raw_clock": "device-capture", "clock_correction_version": "offset-v1",
              "aligned_clock": "experiment-ns", "raw_start_ns": -10, "raw_stop_ns": 20}
    clocks = [common | {"clock_segment": "before-reset", "clock_offset_ns": BASE + 10},
              common | {"clock_segment": "after-reset", "clock_offset_ns": BASE + 110},
              common | {"clock_segment": "later-valid-clock", "clock_offset_ns": BASE + 210}]
    calibration = {**SCOPE, "aligned_clock": "experiment-ns", "calibration_version": "cal-v1",
                   "sensor_frame": "front-optical", "sensor_unit": "mm", "sensor_axes": "right,down,forward",
                   "coordinate_frame": "robot-base", "coordinate_unit": "mm",
                   "axes": "right,forward,up", "pose_version": "pose-v1", "transform_version": "tf-v2",
                   "calibration_start_ns": BASE, "calibration_stop_ns": BASE + 200,
                   "transform_start_ns": BASE, "transform_stop_ns": BASE + 120,
                   "width": 1, "height": 1, "intrinsics_mpx": [2000, 2000, 500, 500]}
    return {"contract": "rgbd-producer-normalization-v1", "clocks": clocks, "calibrations": [calibration]}


def declaration(body):
    data = json.dumps(body, sort_keys=True).encode()
    return NormalizationManifest.from_bytes(data, hashlib.sha256(data).hexdigest())


def descriptor(store, index, normalization, payload):
    source = mapping()
    clock = source["clocks"][index]
    calibration = source["calibrations"][0]
    timestamp = -10 + clock["clock_offset_ns"]
    row = dict(zip(OBSERVATION_COLUMNS, (
        "arm01", timestamp, 1, 1, store.location.path, store.version, store.size, store.etag,
        index * 5, hashlib.sha256(payload).hexdigest(), index, "front", "case-frame", 1, -2,
        -1, 0, 1, 2, 3, 4, 2000, 2000, 500, 500))) | {
            **{name: clock[name] for name in ("capture_version", "raw_clock", "clock_segment",
                "clock_correction_version", "clock_offset_ns", "aligned_clock")},
            **{name: calibration[name] for name in ("calibration_version", "sensor_frame", "coordinate_frame",
                "coordinate_unit", "axes", "pose_version", "transform_version")},
            "raw_time_ns": -10, "normalization_sha256": normalization.sha256}
    return {name: row[name] for name in NORMALIZED_OBSERVATION_COLUMNS}


class RGBDNormalizationTest(unittest.TestCase):
    def test_reset_and_exact_raw_time_qualify_existing_ingress_prior_to_media(self):
        source = declaration(mapping())
        scope = FileSpace("stages", "lake", "robot", "recordings")
        location = FileLocation(scope.kind, scope.catalog, scope.schema, scope.space, "raw.rgbd")
        payloads = [b"abc\x01\x00", b"def\x02\x00"]
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "recording"
            path.write_bytes(b"".join(payloads))
            store = SparseRangeFixture(path, location)
            rows = [descriptor(store, i, source, data) for i, data in enumerate(payloads)]
            server = DescriptorFlight(rows)
            thread = Thread(target=server.serve)
            thread.start()
            self.addCleanup(thread.join)
            self.addCleanup(server.shutdown)
            rest = FixtureRest(server)
            self.addCleanup(rest.close)
            rest.manifest["columns"] = list(NORMALIZED_OBSERVATION_COLUMNS)
            rest.manifest["splitRowCounts"] = {"all": 2}
            rest.segments = [(0, 2, 48 << 20)]
            # This test uses the same existing TLS FILE and descriptor fixture
            # as the SDK's other transport acceptance tests.
            import test_rgbd_episode_example as existing
            root = Path(existing.__file__).resolve().parents[3]
            tls_dir = root / "pangrova-testing/pangrova-testing-integration-tests/src/test/resources/shuffle-fixture/tls"
            tls = (str(tls_dir / "localhost-cert.pem"), str(tls_dir / "localhost-key.pem"))
            with rest.client() as client:
                manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
            request = DatasetRangeRequest(manifest, 0, 2, NORMALIZED_OBSERVATION_COLUMNS)
            with store.worker(tls) as origin, coordinator(store.coordinator(origin), tls) as url:
                with Client(url, ca_file=tls[0]) as client:
                    files = FileClient(client, worker_origins=[origin], ca_file=tls[0])
                    with observations(rest.client, files, scope, request, normalization=source) as stream:
                        actual = list(stream)
                    self.assertEqual([sample.frame.timestamp_ns for _, sample in actual], [BASE, BASE + 100])
                    self.assertEqual([sample.normalization.raw_time_ns for _, sample in actual], [-10, -10])
                    self.assertEqual([sample.normalization.clock.clock_segment for _, sample in actual],
                                     ["before-reset", "after-reset"])
                    self.assertEqual([sample.center_feature() for _, sample in actual],
                                     [(97, 98, 99, 1), (100, 101, 102, 2)])
                    self.assertEqual(store.ranges, [(0, 5), (5, 10)])
                    legacy = {name: rows[0][name] for name in OBSERVATION_COLUMNS}
                    self.assertIsNone(observation(files, scope, legacy).normalization)
                    self.assertEqual(store.ranges[-1], (0, 5))
                    calls = len(store.ranges)
                    for change in ({"capture_version": "other"}, {"clock_segment": "unknown"},
                                   {"raw_time_ns": 20}, {"clock_offset_ns": 1}, {"timestamp_ns": BASE + 1},
                                   {"raw_clock": "recorder-wall"}, {"aligned_clock": "other"},
                                   {"sensor_frame": "wrist-optical"}, {"coordinate_frame": "other"},
                                   {"coordinate_unit": "m"}, {"axes": "left,forward,up"},
                                   {"pose_version": "pose-v2"}, {"transform_version": "tf-v3"},
                                   {"fx_mpx": 3000}, {"camera_id": "wrist"},
                                   {"normalization_sha256": "0"*64},
                                   {"clock_segment": "later-valid-clock", "clock_offset_ns": BASE+210,
                                    "timestamp_ns": BASE+200}):
                        with self.subTest(change=change), self.assertRaises(ValueError):
                            observation(files, scope, rows[0] | change, normalization=source)
                    expired_transform = rows[1] | {"raw_time_ns": 10, "timestamp_ns": BASE+120}
                    with self.assertRaisesRegex(ValueError, "validity"):
                        observation(files, scope, expired_transform, normalization=source)
                    incomplete = dict(rows[0])
                    incomplete.pop("raw_clock")
                    with self.assertRaises(ValueError):
                        observation(files, scope, incomplete, normalization=source)
                    with self.assertRaises(ValueError):
                        observation(files, scope, rows[0])
                    with self.assertRaises(ValueError), observations(rest.client, files, scope, request):
                        pass
                    self.assertEqual(len(store.ranges), calls)

    def test_manifest_rejects_untrusted_revision_duplicate_scope_and_invalid_math(self):
        body = mapping()
        data = json.dumps(body).encode()
        with self.assertRaises(ValueError):
            NormalizationManifest.from_bytes(data, "f"*64)
        for change in ({"raw_start_ns": 10, "raw_stop_ns": 10}, {"clock_offset_ns": -(1 << 63)},
                       {"raw_start_ns": 0, "raw_stop_ns": 2, "clock_offset_ns": (1 << 63)-1},
                       {"raw_stop_ns": 1 << 63}, {"clock_offset_ns": True}):
            flawed = mapping()
            flawed["clocks"][0].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                declaration(flawed)
        duplicate = mapping()
        duplicate["clocks"].append(duplicate["clocks"][0])
        with self.assertRaises(ValueError):
            declaration(duplicate)
        for change in ({"calibration_stop_ns": BASE}, {"transform_stop_ns": 1 << 63},
                       {"coordinate_unit": "pixels"}, {"axes": "right,left,up"}, {"sensor_unit": "pixels"},
                       {"sensor_axes": "right,left,front"}):
            flawed = mapping()
            flawed["calibrations"][0].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                declaration(flawed)
        with self.assertRaises(TypeError):
            declaration(mapping()).clocks[("forged",)] = None
