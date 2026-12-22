"""Fixed tensor descriptors and readonly views over exact binary Dataset values."""

from __future__ import annotations

from dataclasses import dataclass
from math import prod
from re import fullmatch
from typing import TYPE_CHECKING

from .errors import ProtocolError

if TYPE_CHECKING:
    from numpy import ndarray

_MAX_BYTES = 16 * 1024 * 1024
_WIDTHS = {"int8": 1, "uint8": 1, "int16": 2, "uint16": 2, "int32": 4, "uint32": 4,
           "int64": 8, "uint64": 8, "float16": 2, "float32": 4, "float64": 8}


@dataclass(frozen=True, slots=True)
class DatasetTensorLayout:
    """One C-order array per non-null cell; shape, axes and declared unit are immutable."""

    column: str
    dtype: str
    shape: tuple[int, ...]
    axes: tuple[str, ...]
    byte_order: str
    unit: str
    byte_length: int

    def __post_init__(self):
        if not isinstance(self.column, str) or not self.column.strip():
            raise ValueError("Tensor column must be named")
        if not isinstance(self.dtype, str) or self.dtype not in _WIDTHS or self.byte_order not in ("big", "little"):
            raise ValueError("Invalid tensor element type")
        if (type(self.shape) is not tuple or type(self.axes) is not tuple or len(self.shape) > 8
                or len(self.shape) != len(self.axes)
                or any(type(dim) is not int or not 0 <= dim <= _MAX_BYTES for dim in self.shape)
                or any(not isinstance(axis, str) or fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,31}", axis) is None
                       for axis in self.axes)
                or len(set(self.axes)) != len(self.axes)):
            raise ValueError("Invalid tensor shape or axis order")
        if not isinstance(self.unit, str) or fullmatch(r"[A-Za-z0-9][A-Za-z0-9_./*^%-]{0,31}", self.unit) is None:
            raise ValueError("Invalid tensor unit")
        if (type(self.byte_length) is not int or not 0 <= self.byte_length <= _MAX_BYTES
                or prod(max(1, axis) for axis in self.shape) * _WIDTHS[self.dtype] > _MAX_BYTES
                or self.byte_length != prod(self.shape) * _WIDTHS[self.dtype]):
            raise ValueError("Tensor length differs from shape and element width")

    def view(self, payload: memoryview | None) -> ndarray | None:
        """Return a readonly NumPy C-order view matching the declared byte order, or the original SQL null."""
        if payload is None:
            return None
        if not isinstance(payload, memoryview) or not payload.c_contiguous or payload.nbytes != self.byte_length:
            raise ProtocolError("Tensor value differs from the immutable byte length")
        from numpy import dtype, frombuffer

        endian = "<" if self.byte_order == "little" else ">"
        return frombuffer(payload.toreadonly(), dtype=dtype(self.dtype).newbyteorder(endian)).reshape(self.shape)


def parse_tensor_layouts(wire: object, columns: tuple[str, ...]) -> tuple[DatasetTensorLayout, ...]:
    if wire is None:
        return ()
    if not isinstance(wire, list) or not 1 <= len(wire) <= 32:
        raise ProtocolError("Invalid fixed tensor Dataset metadata")
    result = []
    seen = set()
    for descriptor in wire:
        try:
            if (type(descriptor) is not dict
                    or set(descriptor) != {"column", "dtype", "shape", "axes", "byteOrder", "unit", "byteLength"}
                    or type(descriptor["shape"]) is not list or type(descriptor["axes"]) is not list):
                raise ValueError("Unexpected tensor layout fields")
            layout = DatasetTensorLayout(descriptor["column"], descriptor["dtype"], tuple(descriptor["shape"]),
                                         tuple(descriptor["axes"]), descriptor["byteOrder"], descriptor["unit"],
                                         descriptor["byteLength"])
            if layout.column not in columns or layout.column in seen:
                raise ValueError("Tensor columns must be unique members of the original projection")
        except (TypeError, ValueError) as exc:
            raise ProtocolError("Invalid fixed tensor Dataset metadata") from exc
        seen.add(layout.column)
        result.append(layout)
    return tuple(result)
