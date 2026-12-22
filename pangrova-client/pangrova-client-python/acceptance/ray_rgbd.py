"""Run a two-CPU local Ray Data consumer against the live RGB-D deployment."""

import hashlib
import os
from pathlib import Path
import sys
from unittest import TestCase

import pyarrow as pa
import ray
import ray.data

from pangrova.dataset import DatasetRangeRequest
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.files import FileClient, FileSpace


def transform(batch, origins):
    from ray_dataset import ORDINAL
    from rgbd_observations import observation
    from rgbd_retrieval import connect, verify_sample

    check = TestCase()
    space = FileSpace("stages", "spec_catalog", "default", "landing")
    rows = []
    with connect() as client:
        files = FileClient(client, worker_origins=origins, allow_insecure=True)
        for row in batch.to_pylist():
            sample = observation(files, space, row)
            digest = verify_sample(check, sample)
            rows.append({"position": row[ORDINAL], "frame": sample.frame_id,
                         "vector": list(sample.center_feature()), "digest": digest,
                         "consumer": os.getpid()})
    return pa.Table.from_pylist(rows)


def main(origins):
    # Only trusted application modules are shared with the two local processes.
    here = Path(__file__).resolve().parent
    modules = [str(here), str(here.parents[2] / "examples/python")]
    sys.path[:0] = modules
    os.environ["PYTHONPATH"] = os.pathsep.join(modules)
    os.environ["RAY_USAGE_STATS_ENABLED"] = "0"
    from ray_dataset import datasource
    from rgbd_observations import OBSERVATION_COLUMNS, insert_features, nearest_frames
    from rgbd_retrieval import connect

    check = TestCase()
    with connect() as client:
        manifest = get_materialized_dataset_manifest(client, "spec_catalog", "default", "rgbd_training", 1)
    check.assertEqual(manifest.row_count, 12)
    request = DatasetRangeRequest(manifest, 0, manifest.row_count, OBSERVATION_COLUMNS)
    features, hashes, workers, positions = {}, {}, set(), set()
    ray.init(address="local", num_cpus=2, include_dashboard=False, object_store_memory=96 * 1024 * 1024,
             _node_ip_address="127.0.0.1")
    try:
        data = ray.data.read_datasource(datasource(connect, request, max_block_bytes=1024 * 1024),
                                        override_num_blocks=2, concurrency=2)
        result = data.map_batches(transform, batch_format="pyarrow", batch_size=3,
                                  fn_kwargs={"origins": origins.split(",")}, concurrency=2)
        for block in result.iter_batches(batch_format="pyarrow", batch_size=3, prefetch_batches=0):
            for row in block.to_pylist():
                check.assertNotIn(row["position"], positions)
                check.assertNotIn(row["frame"], features)
                positions.add(row["position"])
                workers.add(row["consumer"])
                features[row["frame"]] = row["vector"]
                hashes[row["frame"]] = row["digest"]
    finally:
        ray.shutdown()
    check.assertEqual(positions, set(range(12)))
    check.assertEqual(set(features), set(range(12)))
    check.assertNotIn(os.getpid(), workers)
    check.assertEqual(len(workers), 2)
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
          f"query={query_id} workers={sorted(workers)} version={ray.__version__}")


if __name__ == "__main__":
    main(*sys.argv[1:])
