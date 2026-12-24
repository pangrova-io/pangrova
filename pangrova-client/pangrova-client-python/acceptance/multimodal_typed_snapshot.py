"""Opt-in exact, bounded typed industry sample qualification against a retained SNAPSHOT."""
from __future__ import annotations

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re

from multimodal import connect, verify_deployment
from pangrova.dataset import DatasetSourceVersion
from pangrova.dataset_client import get_snapshot_dataset_manifest, open_snapshot_dataset
from pangrova.dataset_tensor import parse_tensor_layouts, parse_variable_tensor_layouts

_MAX_ORACLE = 64 * 1024 * 1024
_MAX_ROWS = 4096
_REQUIRED = {"sample_id", "time_ns", "detections", "point_cloud", "point_values", "point_shape",
             "audio_pcm", "audio_shape", "audio_start_sample", "audio_stop_sample", "rgb", "depth"}


def _unique_fields(items):
    result = {}
    for key, item in items:
        if key in result:
            raise ValueError("Duplicate original typed-case contract field")
        result[key] = item
    return result


def _digest(value):
    return type(value) is str and re.fullmatch("[0-9a-f]{64}", value) is not None


def read_contract(path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("The source oracle contract must be a regular private file")
    with path.open("rb") as source:
        raw = source.read(32769)
    if len(raw) > 32768:
        raise ValueError("Typed case contract exceeds its metadata budget")
    result = json.loads(raw, object_pairs_hook=_unique_fields)
    if (type(result) is not dict or set(result) != {"dataset", "source", "oracleSha256",
                                                    "fixedTensorColumns", "variableTensorColumns"}
            or not _digest(result["oracleSha256"])):
        raise ValueError("Invalid original typed-case contract")
    key = result["dataset"]
    src = result["source"]
    if (type(key) is not dict or set(key) != {"catalog", "schema", "name", "version",
                                              "manifestSha256", "schemaSha256"}
            or any(type(key[field]) is not str or not key[field] for field in ("catalog", "schema", "name"))
            or type(key["version"]) is not int or key["version"] < 1
            or not _digest(key["manifestSha256"]) or not _digest(key["schemaSha256"])
            or type(src) is not dict or set(src) != {"sourceId", "format", "snapshot"}
            or src["format"] not in ("ICEBERG", "PAIMON", "LANCE")):
        raise ValueError("Invalid original Dataset/source identity")
    DatasetSourceVersion(src["sourceId"], src["format"], src["snapshot"])
    return result


def read_oracle(path, expected_digest):
    """Load the independently trusted, small Arrow IPC file; never use server output as the oracle."""
    import pyarrow as pa

    if path.is_symlink() or not path.is_file() or path.stat().st_size > _MAX_ORACLE:
        raise ValueError("Expected a small regular independent Arrow IPC oracle")
    with path.open("rb") as file:
        raw = file.read(_MAX_ORACLE + 1)
    if not 0 < len(raw) <= _MAX_ORACLE or sha256(raw).hexdigest() != expected_digest:
        raise ValueError("Independent Arrow oracle differs from its source digest")
    batches, rows, size = [], 0, 0
    with pa.ipc.open_file(pa.BufferReader(raw)) as reader:
        for index in range(reader.num_record_batches):
            batch = reader.get_batch(index)
            rows += batch.num_rows
            size += batch.nbytes
            if rows > _MAX_ROWS or size > _MAX_ORACLE:
                raise ValueError("Independent Arrow oracle exceeds its logical row or byte budget")
            batches.append(batch)
        if not rows:
            raise ValueError("The original industry sample oracle is empty")
        return pa.Table.from_batches(batches, schema=reader.schema).combine_chunks()


def _layout_contract(contract, schema):
    from pyarrow import types

    if not _REQUIRED <= set(schema.names) or len(set(schema.names)) != len(schema.names):
        raise ValueError("The exact multimodal oracle requires all typed sample fields")
    for column in ("sample_id", "time_ns", "audio_start_sample", "audio_stop_sample"):
        if not types.is_int64(schema.field(column).type):
            raise ValueError("Sample, timestamp and audio interval use exact signed 64-bit integers")
    detections, points = schema.field("detections").type, schema.field("point_cloud").type
    def list_type(data_type):
        return types.is_list(data_type) or types.is_large_list(data_type)
    if (not list_type(detections) or not types.is_struct(detections.value_type)
            or not list_type(points) or not list_type(points.value_type)
            or not types.is_floating(points.value_type.value_type)):
        raise ValueError("Detection boxes and variable point cloud require original nested Arrow types")
    fields = {field.name: field.type for field in detections.value_type}
    if (not {"time_ns", "bbox"} <= fields.keys() or not types.is_int64(fields["time_ns"])
            or not list_type(fields["bbox"]) or not types.is_floating(fields["bbox"].value_type)):
        raise ValueError("Original detection structures must retain named time and bounding-box fields")
    fixed = parse_tensor_layouts(contract["fixedTensorColumns"], tuple(schema.names))
    variable = parse_variable_tensor_layouts(contract["variableTensorColumns"], tuple(schema.names))
    by_fixed, by_variable = {item.column: item for item in fixed}, {item.column: item for item in variable}
    if (set(by_fixed) != {"rgb", "depth"} or set(by_variable) != {"audio_pcm", "point_values"}
            or by_fixed["rgb"].dtype != "uint8" or by_fixed["rgb"].axes != ("height", "width", "channel")
            or by_fixed["rgb"].shape[-1] != 3 or min(by_fixed["rgb"].shape[:2]) < 1
            or by_fixed["depth"].dtype != "uint16"
            or by_fixed["depth"].axes != ("height", "width")
            or by_fixed["rgb"].shape[:2] != by_fixed["depth"].shape
            or by_variable["audio_pcm"].dtype != "int16" or by_variable["audio_pcm"].axes != ("sample",)
            or by_variable["audio_pcm"].shape_column != "audio_shape"
            or by_variable["point_values"].dtype != "float32" or by_variable["point_values"].axes != ("point", "coordinate")
            or by_variable["point_values"].shape_column != "point_shape"):
        raise ValueError("Original typed sample requires RGB-D, PCM windows and variable point tensor layouts")
    for name in ("rgb", "depth", "audio_pcm", "point_values"):
        data_type = schema.field(name).type
        if not (types.is_binary(data_type) or types.is_large_binary(data_type)):
            raise ValueError("Exact tensor carrier must be an original Arrow binary field")
    for name in ("audio_shape", "point_shape"):
        shape = schema.field(name).type
        if not (list_type(shape) or types.is_fixed_size_list(shape)) or not types.is_int32(shape.value_type):
            raise ValueError("Exact variable tensor shape requires an original int32 list")
    return fixed, variable


def _nested_signature(array):
    """Logical nested validity and relative offsets, excluding inaccessible null-struct children."""
    from pyarrow import types

    valid = array.is_valid().to_pylist()
    if types.is_list(array.type) or types.is_large_list(array.type):
        offsets = array.offsets.to_pylist()
        first = offsets[0]
        children = array.values.slice(first, offsets[-1] - first)
        return valid, tuple(value - first for value in offsets), _nested_signature(children)
    if types.is_fixed_size_list(array.type):
        first = array.offset * array.type.list_size
        return valid, _nested_signature(array.values.slice(first, len(array) * array.type.list_size))
    if types.is_struct(array.type):
        return valid, tuple(tuple(_nested_signature(array.field(column).slice(row, 1))
                                  for row, present in enumerate(valid) if present)
                            for column in range(array.type.num_fields))
    return valid


def _columns(table, row):
    result = {}
    for index, name in enumerate(table.schema.names):
        column = table.column(index)
        if hasattr(column, "num_chunks"):
            column = column.chunk(0) if column.num_chunks == 1 else column.combine_chunks()
        result[name] = column.slice(row, 1)
    return result


def _scalar(columns, name):
    return columns[name][0]


def _tensor_views(columns, wanted, fixed, variable):
    import numpy as np

    for layout in (*fixed, *variable):
        actual = _scalar(columns, layout.column)
        expected = _scalar(wanted, layout.column)
        payload = memoryview(actual.as_buffer()) if actual.is_valid else None
        expected_payload = expected.as_py()
        if layout in variable:
            dimensions = _scalar(columns, layout.shape_column).as_py()
            shape = None if dimensions is None else tuple(dimensions)
            expected_shape = _scalar(wanted, layout.shape_column).as_py()
            view = layout.view(payload, shape)
        else:
            expected_shape = layout.shape
            view = layout.view(payload)
        if expected_payload is None:
            if view is not None:
                raise ValueError("A null media tensor became an array")
            continue
        expected_array = np.frombuffer(expected_payload, dtype=np.dtype(layout.dtype).newbyteorder(
            "<" if layout.byte_order == "little" else ">")).reshape(expected_shape)
        if (view is None or view.flags.writeable or view.shape != expected_array.shape
                or view.dtype != expected_array.dtype or view.tobytes() != expected_array.tobytes()):
            raise ValueError("Original tensor shape, endian bytes, or readonly view changed")
    detections = _scalar(columns, "detections").as_py()
    for item in detections or ():
        if item is not None and item["bbox"] is not None and len(item["bbox"]) != 4:
            raise ValueError("Original detection box must retain its four coordinates")
    point_cloud = _scalar(columns, "point_cloud").as_py()
    if any(point is not None and len(point) != 3 for point in point_cloud or ()):
        raise ValueError("Original nested point cloud must retain XYZ coordinates")
    point_shape = _scalar(columns, "point_shape").as_py()
    audio_shape = _scalar(columns, "audio_shape").as_py()
    start = _scalar(columns, "audio_start_sample").as_py()
    stop = _scalar(columns, "audio_stop_sample").as_py()
    if point_shape is not None and (len(point_shape) != 2 or point_shape[1] != 3):
        raise ValueError("Point tensor must encode an explicit variable number of XYZ rows")
    if ((audio_shape is None) != (start is None and stop is None)
            or audio_shape is not None and (type(start) is not int or type(stop) is not int
                or not 0 <= start <= stop or audio_shape != [stop - start])):
        raise ValueError("PCM tensor shape differs from its exact half-open audio sample window")


def verify_typed_snapshot(factory, contract, expected):
    """Check all columns of each original stable sample together in one authenticated Flight stream."""
    if not 1 <= expected.num_rows <= _MAX_ROWS or expected.nbytes > _MAX_ORACLE:
        raise ValueError("The independent typed sample oracle exceeds its small-case bounds")
    fixed, variable = _layout_contract(contract, expected.schema)
    oracle = {}
    for index in range(expected.num_rows):
        columns = _columns(expected, index)
        sample = _scalar(columns, "sample_id").as_py()
        if type(sample) is not int or sample in oracle:
            raise ValueError("Independent oracle requires unique non-null stable sample IDs")
        _tensor_views(columns, columns, fixed, variable)
        oracle[sample] = columns
    key, source = contract["dataset"], contract["source"]
    identity = tuple(key[name] for name in ("catalog", "schema", "name", "version"))
    seen, observed_bytes = set(), 0
    with factory() as client:
        manifest = get_snapshot_dataset_manifest(client, *identity)
        if (manifest.manifest_sha256 != key["manifestSha256"] or manifest.schema_sha256 != key["schemaSha256"]
                or manifest.columns != tuple(expected.schema.names)
                or manifest.source_versions != (DatasetSourceVersion(source["sourceId"], source["format"], source["snapshot"]),)
                or {item.column: item for item in manifest.tensor_columns} != {item.column: item for item in fixed}
                or {item.column: item for item in manifest.variable_tensor_columns} != {item.column: item for item in variable}):
            raise ValueError("Published original manifest, source or tensor schema differs from independent contract")
        with open_snapshot_dataset(client, manifest, timeout=120) as stream:
            if not stream.schema.equals(expected.schema, check_metadata=True):
                raise ValueError("Arrow schema changed named fields, types, nullability or metadata")
            for batch in stream:
                observed_bytes += batch.nbytes
                if (len(seen) + batch.num_rows > len(oracle) or observed_bytes > _MAX_ORACLE
                        or not batch.schema.equals(expected.schema, check_metadata=True)):
                    raise ValueError("Typed Flight exceeds its original schema or bounded sample roster")
                for index in range(batch.num_rows):
                    columns = _columns(batch, index)
                    sample = _scalar(columns, "sample_id").as_py()
                    if type(sample) is not int or sample not in oracle or sample in seen:
                        raise ValueError("Typed Flight omitted, duplicated or substituted an original sample")
                    wanted = oracle[sample]
                    for name, actual in columns.items():
                        if (not actual.equals(wanted[name])
                                or _nested_signature(actual) != _nested_signature(wanted[name])):
                            raise ValueError("Original sample differs in a typed value, logical offset or validity")
                    _tensor_views(columns, wanted, fixed, variable)
                    seen.add(sample)
            if stream.terminal_status is None or stream.terminal_status.state != "FINISHED":
                raise RuntimeError("Typed Flight snapshot did not reach terminal success")
    if seen != set(oracle):
        raise ValueError("Typed Flight did not cover the independent original sample roster")
    return {"qualification": "live-exact-typed-snapshot-v1", "source": source,
            "dataset": key, "oracleSha256": contract["oracleSha256"], "rows": len(seen),
            "flightLogicalBytes": observed_bytes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("contract", "oracle", "deployment-evidence", "report"):
        parser.add_argument("--" + field, required=True, type=Path)
    args = parser.parse_args()
    if args.report.exists() or args.report.is_symlink():
        parser.error("Use a new private verification report")
    _, deployment = verify_deployment(args.deployment_evidence)
    contract = read_contract(args.contract)
    expected = read_oracle(args.oracle, contract["oracleSha256"])
    result = verify_typed_snapshot(connect, contract, expected)
    result.update(gitRevision=deployment["gitRevision"], imageDigest=deployment["imageDigest"])
    descriptor = os.open(args.report, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(result, output, sort_keys=True)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
    print("Verified exact source-pinned typed snapshot; see the private qualified receipt")


if __name__ == "__main__":
    main()
