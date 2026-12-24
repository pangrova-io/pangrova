"""Run a two-CPU local Ray Data consumer against the live RGB-D deployment."""

from contextlib import contextmanager
import hashlib
from importlib.metadata import version
import os
from pathlib import Path
import sys
from unittest import TestCase

import pyarrow as pa
import ray
import ray.data

from pangrova.integrations._input import InputSelection, ReadBudget, WorkerClientFactory
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileSpace


class ObservedFileClient(FileClient):
    """Acceptance-only observation of successful original FILE transport contexts."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.observed_origins = set()

    @contextmanager
    def _request(self, grant, resource, method, **kwargs):
        with super()._request(grant, resource, method, **kwargs) as response:
            yield response
        # Full-body qualification is performed separately before the transform
        # publishes its sample and these observations.
        if resource == "object" and method == "GET":
            self.observed_origins.add(grant.origin)


def transform(batch, origins):
    from pangrova_ray import ORDINAL
    from rgbd_observations import observation
    from rgbd_retrieval import connect, verify_sample

    check = TestCase()
    space = FileSpace("stages", "spec_catalog", "default", "landing")
    rows = []
    with connect() as client:
        files = ObservedFileClient(client, worker_origins=origins, allow_insecure=True)
        for row in batch.to_pylist():
            files.observed_origins.clear()
            sample = observation(files, space, row)
            digest = verify_sample(check, sample)
            check.assertTrue(files.observed_origins)
            rows.append({"workerEndpoints": sorted(files.observed_origins), "position": row[ORDINAL], "frame": sample.frame_id,
                         "vector": list(sample.center_feature()), "digest": digest,
                         "consumer": os.getpid()})
    return pa.Table.from_pylist(rows)


def main(origins):
    # This formal fixture's interpreter must contain the independent installed
    # adapter wheel and its exact Ray baseline; a source checkout is not a fallback.
    if version("pangrova-ray") != "0.1.0.dev0" or ray.__version__ != "2.60.1":
        raise RuntimeError("Install the matching pangrova-ray wheel and Ray Data 2.60.1")
    # Only trusted application modules are shared with the two local processes.
    here = Path(__file__).resolve().parent
    modules = [str(here), str(here.parents[2] / "examples/python")]
    sys.path[:0] = modules
    os.environ["PYTHONPATH"] = os.pathsep.join(modules)
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    from pangrova_ray import RayReadPlan, read_dataset
    from rgbd_observations import OBSERVATION_COLUMNS, insert_features, nearest_frames
    from rgbd_retrieval import connect

    check = TestCase()
    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, "spec_catalog", "default", "rgbd_training", 1)
    check.assertEqual(manifest.row_count, 12)
    # Expected exact schema from the independent RgbdEpisodeFixture SQL table declaration.
    strings = {"episode_id", "object_path", "object_version", "object_etag", "frame_sha256",
               "camera_id", "label"}
    bigints = {"timestamp_ns", "object_size", "frame_offset", "frame_id"}
    schema = pa.schema([(name, pa.string() if name in strings else pa.int64() if name in bigints
                         else pa.int32()) for name in OBSERVATION_COLUMNS])
    selected = InputSelection(manifest, "MATERIALIZED", OBSERVATION_COLUMNS,
                              ReadBudget(12, 8 * 1024 * 1024, 16, 2, 180), 0, manifest.row_count)
    plan = RayReadPlan(selected, WorkerClientFactory("rgbd_retrieval", "connect"),
                       schema, logical_shards=2, max_block_bytes=1024 * 1024)
    features, hashes, workers, positions = {}, {}, set(), set()
    expected_origins = {value.rstrip("/") for value in origins.split(",")}
    check.assertEqual(len(expected_origins), 2)
    observed_origins = set()
    ray.init(address="local", num_cpus=2, include_dashboard=False, object_store_memory=96 * 1024 * 1024,
             _node_ip_address="127.0.0.1")
    try:
        data = read_dataset(plan, concurrency=2)
        result = data.map_batches(transform, batch_format="pyarrow", batch_size=3,
                                  fn_kwargs={"origins": origins.split(",")}, concurrency=2)
        for block in result.iter_batches(batch_format="pyarrow", batch_size=3, prefetch_batches=0):
            for row in block.to_pylist():
                check.assertNotIn(row["position"], positions)
                check.assertNotIn(row["frame"], features)
                positions.add(row["position"])
                workers.add(row["consumer"])
                check.assertTrue(row["workerEndpoints"])
                check.assertLessEqual(set(row["workerEndpoints"]), expected_origins)
                observed_origins.update(row["workerEndpoints"])
                features[row["frame"]] = row["vector"]
                hashes[row["frame"]] = row["digest"]
    finally:
        ray.shutdown()
    check.assertEqual(positions, set(range(12)))
    check.assertEqual(set(features), set(range(12)))
    check.assertNotIn(os.getpid(), workers)
    check.assertEqual(len(workers), 2)
    check.assertEqual(observed_origins, expected_origins)
    digest = hashlib.sha256(b"".join(hashes[i] for i in range(12))).hexdigest()
    # Only the driver writes, once, after every replayable task has joined.
    with connect() as client:
        table = ("lance_pilot", "default", "ray_features")
        client.execute_update("CREATE TABLE lance_pilot.default.ray_features "
                              "(frame_id BIGINT, embedding VECTOR(4))")
        insert_features(client, table, features)
        query_id, result = nearest_frames(client, table, (139, 140, 141, 3796), 3)
        check.assertEqual(result, [(7, 0.0), (6, 10.0), (8, 12.0)])
    print(f"Ray RGB-D manifest={manifest.manifest_sha256} digest={digest} frames=12 nearest=7 "
          f"query={query_id} workers={sorted(workers)} workerEndpoints={sorted(observed_origins)} version={ray.__version__}")


if __name__ == "__main__":
    main(*sys.argv[1:])
