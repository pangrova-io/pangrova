"""Application-side views of one Flight batch. No model, training dtype or null policy."""

import re

import pyarrow as pa
import pyarrow.compute as pc


def dense_column(batch, name):
    """View native numeric values or a declared Pangrova VECTOR as one dense NumPy batch."""
    field = batch.schema.field(name)
    values = batch.column(name)
    if values.null_count:
        raise ValueError(f"{name}: this dense consumer requires non-null values")
    tags = field.metadata or {}
    extension = tags.get(b"ARROW:extension:name")
    if extension is None and (pa.types.is_integer(values.type) or pa.types.is_floating(values.type)):
        return values.to_numpy(zero_copy_only=True)
    if extension != b"pangrova.vector":
        raise ValueError(f"{name}: expected a numeric scalar or a declared Pangrova VECTOR")
    width = tags.get(b"ARROW:extension:metadata", b"")
    if not re.fullmatch(rb"[1-9][0-9]{0,4}", width) or int(width) > 65535:
        raise ValueError(f"{name}: invalid declared VECTOR dimension")
    width = int(width)
    if not (pa.types.is_list(values.type) or pa.types.is_fixed_size_list(values.type)):
        raise ValueError(f"{name}: invalid VECTOR list storage")
    if values.type.value_type not in (pa.float32(), pa.float64()):
        raise ValueError(f"{name}: VECTOR coordinates must be float32 or float64")
    if pa.types.is_fixed_size_list(values.type):
        lengths_match = values.type.list_size == width
    else:
        lengths_match = not len(values) or pc.all(pc.equal(pc.list_value_length(values), width)).as_py()
    if not lengths_match:
        raise ValueError(f"{name}: VECTOR storage width differs from its declared dimension")
    # flatten() respects the selected parent and child offsets. .values alone
    # may contain coordinates from rows outside this logical input batch.
    coordinates = values.flatten()
    if coordinates.null_count:
        raise ValueError(f"{name}: this dense consumer requires non-null coordinates")
    return coordinates.to_numpy(zero_copy_only=True).reshape(len(values), width)
