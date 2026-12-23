"""Installed-wheel qualification against an independently provisioned retained snapshot."""

import os
import sys

from pangrova import Client
from pangrova.dataset_client import (
    get_snapshot_dataset_manifest,
    iter_dataset_tensor_batches,
    iter_dataset_variable_tensor_batches,
    open_snapshot_dataset,
)


def connect():
    return Client(os.environ["PANGROVA_URL"], allow_insecure=True,
                  username=os.environ["PANGROVA_USERNAME"], password=os.environ["PANGROVA_PASSWORD"],
                  flight_ca_file=os.environ["PANGROVA_FLIGHT_CA"],
                  flight_certificate_file=os.environ["PANGROVA_FLIGHT_CERT"],
                  flight_key_file=os.environ["PANGROVA_FLIGHT_KEY"])


def verify(manifest_sha, source, snapshot, expected_rows="3"):
    expected_rows = int(expected_rows)
    if expected_rows not in (0, 3):
        raise AssertionError("Unexpected fixed tensor acceptance row count")
    source_format = {
        "lake.db.docs": "PAIMON",
        "spec_catalog.default.reference_source": "ICEBERG",
        "dataset_lance.default.reference_source": "LANCE",
    }[source]
    with connect() as client:
        manifest = get_snapshot_dataset_manifest(client, "spec_catalog", "default", "reference_dataset", 1)
    if (manifest.manifest_sha256 != manifest_sha
            or tuple((entry.source_id, entry.format, entry.snapshot) for entry in manifest.source_versions)
            != ((source, source_format, snapshot),)):
        raise AssertionError("Tensor read did not bind the original connector snapshot")
    layouts = {layout.column: layout for layout in manifest.tensor_columns}
    if (list(sorted(layouts)) != ["empty_tensor", "tensor"] or layouts["tensor"].unit != "mm"
            or layouts["tensor"].axes != ("height", "width")):
        raise AssertionError("Tensor unit or axis order changed")
    if expected_rows == 0:
        from pyarrow import types
        with connect() as client:
            with open_snapshot_dataset(client, manifest, timeout=60) as stream:
                schema = stream.schema
                if schema.names != ["id", "tensor", "empty_tensor", "variable_tensor", "tensor_shape"]:
                    raise AssertionError("Empty snapshot lost the exact Arrow field names")
                if not types.is_int64(schema.field("id").type):
                    raise AssertionError("Empty snapshot lost the original id type")
                for name in ("tensor", "empty_tensor", "variable_tensor"):
                    if not (types.is_binary(schema.field(name).type) or types.is_large_binary(schema.field(name).type)):
                        raise AssertionError("Empty snapshot lost an original tensor carrier")
                shape = schema.field("tensor_shape").type
                if not ((types.is_list(shape) or types.is_large_list(shape)) and types.is_int32(shape.value_type)):
                    raise AssertionError("Empty snapshot lost the int32 shape carrier")
                if any(batch.num_rows != 0 for batch in stream) or stream.terminal_status is None:
                    raise AssertionError("Empty snapshot did not reach its original successful Flight EOF")
    observed = []
    with iter_dataset_tensor_batches(connect, manifest, timeout=60) as batches:
        for first, stop, columns in batches:
            if first is not None or stop is not None:
                raise AssertionError("Snapshot falsely advertised ordinal ranges")
            for tensor, empty in zip(columns["tensor"], columns["empty_tensor"], strict=True):
                if tensor is None:
                    if empty is not None:
                        raise AssertionError("SQL NULL became an empty tensor")
                    observed.append(None)
                else:
                    if empty is None or empty.shape != (0,) or tensor.flags.writeable or tensor.shape != (2, 2):
                        raise AssertionError("Tensor view changed shape, empty extent, or ownership")
                    observed.append(tuple(tensor.flat))
    # Row order is unspecified; compare exact data, null count, and absence of the later fourth row.
    expected = [(0.0, 1.0, -2.5, 3.25), (9.0, 0.0, 8.0, 7.0)] if expected_rows else []
    expected_nulls = 1 if expected_rows else 0
    if (len(observed) != expected_rows or observed.count(None) != expected_nulls
            or sorted(row for row in observed if row is not None) != expected):
        raise AssertionError("Native Flight tensor values differ from the original SQL fixtures")
    variable, = manifest.variable_tensor_columns
    if (variable.column, variable.shape_column, variable.axes, variable.unit, variable.byte_order) != (
        "variable_tensor", "tensor_shape", ("height", "width"), "mm", "big",
    ):
        raise AssertionError("Variable tensor declaration differs from the published original")
    variable_values = []
    nulls = 0
    with iter_dataset_variable_tensor_batches(connect, manifest, timeout=60) as batches:
        for columns in batches:
            for tensor in columns["variable_tensor"]:
                if tensor is None:
                    nulls += 1
                else:
                    if tensor.flags.writeable:
                        raise AssertionError("Variable tensor view must be readonly")
                    variable_values.append((tensor.shape, tuple(tensor.flat)))
    expected_variable = [
        ((1, 4), (0.0, 1.0, -2.5, 3.25)),
        ((4, 1), (9.0, 0.0, 8.0, 7.0)),
    ] if expected_rows else []
    if nulls != expected_nulls or sorted(variable_values) != expected_variable:
        raise AssertionError("Variable Native Flight shapes or values differ from the retained SQL rows")
    print(f"Fixed tensor manifest={manifest_sha} rows={expected_rows}")


if __name__ == "__main__":
    verify(*sys.argv[1:])
