"""Shared canonical Arrow-IPC oracle digest for local cross-framework fixtures.

The digest is independent of source batch/chunk framing and preserves the
exact Arrow schema, field metadata, nullability, types, values and row order
(or one explicit unique-key ordering). Importing this module needs only the
standard library; PyArrow is loaded inside the digest function.
"""
from __future__ import annotations

import hashlib

_MAX_ROWS = 1_000_000
_MAX_BYTES = 1024 * 1024 * 1024


def _pyarrow():
    import pyarrow as pa
    return pa


def canonical_table(value, *, schema=None, order_by=None, unique_key=None):
    """Normalize a bounded Table/RecordBatch/batch sequence to one canonical Table."""
    pa = _pyarrow()
    if isinstance(value, pa.Table):
        table = value
    elif isinstance(value, pa.RecordBatch):
        table = pa.Table.from_batches([value], schema=value.schema)
    elif isinstance(value, (list, tuple)):
        batches = list(value)
        if not batches:
            if not isinstance(schema, pa.Schema):
                raise ValueError("Empty oracle batches require an explicit Arrow schema")
            table = pa.Table.from_batches([], schema=schema)
        else:
            if any(not isinstance(batch, pa.RecordBatch) for batch in batches):
                raise TypeError("Canonical Arrow oracle batches must be RecordBatch values")
            table = pa.Table.from_batches(batches)
    else:
        raise TypeError("Canonical Arrow oracle accepts a Table, RecordBatch or batch sequence")
    if schema is not None and (not isinstance(schema, pa.Schema)
                               or not table.schema.equals(schema, check_metadata=True)):
        raise ValueError("Canonical Arrow oracle table schema differs from the expected schema")
    if table.num_rows > _MAX_ROWS or table.get_total_buffer_size() > _MAX_BYTES:
        raise ValueError("Canonical Arrow oracle exceeds its bounded row or byte budget")
    if order_by is not None:
        if type(order_by) is not str or order_by not in table.column_names:
            raise ValueError("Canonical Arrow oracle ordering key is not a selected column")
        if table.column(order_by).null_count:
            raise ValueError("Canonical Arrow oracle ordering key cannot contain nulls")
        table = table.sort_by([(order_by, "ascending")])
    if unique_key is not None:
        if type(unique_key) is not str or unique_key not in table.column_names:
            raise ValueError("Canonical Arrow oracle unique key is not a selected column")
        column = table.column(unique_key)
        if column.null_count:
            raise ValueError("Canonical Arrow oracle unique key cannot contain nulls")
        values = column.to_pylist()
        if len(set(values)) != len(values):
            raise ValueError("Canonical Arrow oracle unique key contains duplicate values")
    return table.combine_chunks()


def canonical_ipc_bytes(value, *, schema=None, order_by=None, unique_key=None):
    """Serialize the canonical table as one Arrow IPC stream without legacy framing."""
    pa = _pyarrow()
    table = canonical_table(value, schema=schema, order_by=order_by, unique_key=unique_key)
    stream = pa.BufferOutputStream()
    with pa.ipc.new_stream(stream, table.schema) as writer:
        writer.write_table(table)
    return stream.getvalue().to_pybytes()


def canonical_ipc_digest(value, *, schema=None, order_by=None, unique_key=None):
    """SHA-256 of the canonical Arrow IPC stream used as the framework oracle."""
    return hashlib.sha256(canonical_ipc_bytes(value, schema=schema, order_by=order_by,
                                              unique_key=unique_key)).hexdigest()
