"""Common exact original snapshot fixture for optional framework qualification."""
import hashlib
import struct

import pyarrow as pa
from pangrova.dataset_client import get_snapshot_dataset_manifest
from pangrova.integrations import InputSelection, ReadBudget


def configure_variable_snapshot(flight, rest, dtype):
    """Independent logical bytes: original binary, int32 shape, null and empty."""
    if dtype == "int16":
        payload, shape = struct.pack(">hh", 12, -5), [1, 2]
    elif dtype == "float32":
        # Exact quiet NaN payload, negative zero and positive infinity.
        payload, shape = struct.pack(">III", 0x7FC00021, 0x80000000, 0x7F800000), [1, 3]
    else:
        raise ValueError("Unknown independent original tensor fixture")
    records = ((payload, shape), (None, None), (b"", [0, 3]))
    flight.rows = list(range(3))
    flight.variable_tensors = list(records)
    rest.manifest.update(
        readStrategy="SNAPSHOT", readCapability="SNAPSHOT_SQL",
        orderVersion=None, epoch=None, splitRowCounts=None, generation=None, jobId=None,
        columns=["tensor", "shape"],
        manifestSha256=hashlib.sha256(("fixture:" + dtype).encode()).hexdigest(),
        schemaSha256=hashlib.sha256(("schema:" + dtype).encode()).hexdigest(),
        sourceVersions=[{"sourceId": "lake.raw.events", "format": "PAIMON", "snapshot": "8"},
                        {"sourceId": "media.raw.frames", "format": "LANCE", "snapshot": "7"}],
        variableTensorColumns=[{"column": "tensor", "shapeColumn": "shape", "dtype": dtype,
                                "axes": ["height", "width"], "byteOrder": "big", "unit": "mm"}])
    with rest.client("framework-token") as client:
        manifest = get_snapshot_dataset_manifest(client, "lake", "training", "samples", 7)
    selection = InputSelection(manifest, "SNAPSHOT", manifest.columns,
                               ReadBudget(3, 1024 * 1024, 4, 1, 30))
    schema = pa.schema([("tensor", pa.binary()), ("shape", pa.list_(pa.int32()))])
    expected = pa.Table.from_arrays([pa.array([record[0] for record in records], type=pa.binary()),
                                     pa.array([record[1] for record in records], type=pa.list_(pa.int32()))],
                                    schema=schema)
    return selection, schema, expected
