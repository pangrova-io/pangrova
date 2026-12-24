"""Fresh-process real Daft Ray runner on original TLS/Flight fixture."""
import sys
import os
from collections import Counter
from pathlib import Path
from threading import Thread

# The installed-wheel caller invokes -I. Only its copied contract/fixture
# directory is added, never a source package checkout.
sys.path.insert(0, str(Path(__file__).resolve().parent))
import daft
import pyarrow as pa
import ray
from pangrova.dataset_client import get_materialized_dataset_manifest
from pangrova.integrations import InputSelection, ReadBudget, WorkerClientFactory
from daft_runtime import digest, run
from test_tls_source import _load_fixture


def main():
    path, flight_type, rest_type = _load_fixture()
    cert, key = path / "tls/localhost-cert.pem", path / "tls/localhost-key.pem"
    flight = flight_type((cert.read_bytes(), key.read_bytes()))
    expected = [(1 << 53) + 1 + i for i in range(7)]
    flight.rows = expected
    thread = Thread(target=flight.serve)
    thread.start()
    rest = rest_type(flight, tls=(str(cert), str(key)))
    try:
        rest.manifest.update(columns=["id"], splitRowCounts={"all": 7}, sourceVersions=[
            {"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
            {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"},
        ])
        rest.segments = [(0, 4, 48 << 20), (4, 7, 48 << 20)]
        rest.read_expiry = rest.retention
        with rest.client("framework-token") as client:
            manifest = get_materialized_dataset_manifest(client, "lake", "training", "samples", 7)
        selected = InputSelection(manifest, "MATERIALIZED", ("id",),
                                  ReadBudget(7, 1024 * 1024, 8, 2, 30), 1, 7)
        factory = WorkerClientFactory("ecosystem_tls_worker", "connect")
        expected_table = pa.table({"id": pa.array(expected[1:], type=pa.int64())})
        try:
            ray.init(num_cpus=4, include_dashboard=False, log_to_driver=False,
                     runtime_env={"env_vars": {
                         "PYTHONPATH": str(Path(__file__).resolve().parent),
                         "PANGROVA_ECOSYSTEM_TEST_ENDPOINT": f"https://localhost:{rest.http.server_port}",
                         "PANGROVA_ECOSYSTEM_TEST_CERT": str(cert),
                         "PANGROVA_ECOSYSTEM_DRIVER_PID": str(os.getpid()),
                     }})
            daft.set_runner_ray(worker_startup_timeout=60)
            if daft.get_or_infer_runner_type() != "ray":
                raise RuntimeError("Daft did not activate its actual Ray runner")
            if run(selected, factory, expected_table, "id", partitions=2) != digest(expected_table):
                raise RuntimeError("Daft distributed exact independent oracle mismatch")
            wrong = pa.table({"id": pa.array([0, *expected[2:]], type=pa.int64())})
            try:
                run(selected, factory, wrong, "id", partitions=2)
            except ValueError as failure:
                if "independent exact fixture values" not in str(failure):
                    raise
            else:
                raise RuntimeError("Changed source oracle was accepted")
        finally:
            ray.shutdown()
        intervals = Counter((event[2]["start"], event[2]["stop"]) for event in rest.events
                            if event[0] == "POST" and event[1] == "/v1/training-datasets/open-range")
        if intervals != Counter({(1, 4): 2, (4, 7): 2}):
            raise RuntimeError(f"Unexpected exact Daft distributed source intervals: {intervals}")
        closed = sum(1 for event in rest.events if event[0] == "DELETE"
                     and event[1].startswith("/v1/training-datasets/reads/"))
        if rest.opened != 4 or closed != rest.opened:
            raise RuntimeError("Daft distributed original read scopes did not close exactly")
        print("Actual local Daft Ray runner: two exact shards, 6 independent BIGINT samples, wrong oracle denied, 4/4 read scopes closed")
    finally:
        rest.close()
        flight.shutdown()
        thread.join()


if __name__ == "__main__":
    main()
