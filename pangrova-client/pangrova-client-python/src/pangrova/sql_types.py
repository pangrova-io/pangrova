"""Explicit, immutable SQL ARRAY values for the ordinary client binding API."""

from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation, localcontext
from math import isfinite
import re
import struct
from collections.abc import Callable
from uuid import UUID


_MAX_DECIMAL_PRECISION = 38
_DECIMAL = re.compile(r"(?:DECIMAL|NUMERIC)\(\s*(\d+)\s*,\s*(\d+)\s*\)")
_INTEGER_BITS = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64}
_SCALAR_VALUE_TYPES = {
    "BOOLEAN": bool, "VARCHAR": str, "VARBINARY": bytes,
    "DATE": date, "TIME": time, "TIMESTAMP": datetime, "UUID": UUID,
}
_SCALAR_TYPES = frozenset((*_INTEGER_BITS, "FLOAT", "DOUBLE", *_SCALAR_VALUE_TYPES))
_ALIASES = {"INT": "INTEGER", "REAL": "FLOAT", "DOUBLE PRECISION": "DOUBLE", "STRING": "VARCHAR"}


@dataclass(frozen=True, slots=True)
class _Element:
    sql: str
    child: "_Element | None" = None
    precision: int = 0
    scale: int = 0


def _element_type(type_name: str) -> _Element:
    if type(type_name) is not str:
        raise TypeError("SQL ARRAY element type must be text")
    name = type_name.strip().upper()
    if name.startswith("ARRAY(") and name.endswith(")"):
        child = _element_type(name[6:-1])
        return _Element(f"ARRAY({child.sql})", child)
    decimal = _DECIMAL.fullmatch(name)
    if decimal or name in {"DECIMAL", "NUMERIC"}:
        precision, scale = (map(int, decimal.groups()) if decimal else (_MAX_DECIMAL_PRECISION, 0))
        if not 1 <= precision <= _MAX_DECIMAL_PRECISION or not 0 <= scale <= precision:
            raise ValueError("SQL ARRAY DECIMAL precision or scale is outside the supported type domain")
        return _Element(f"DECIMAL({precision},{scale})", precision=precision, scale=scale)
    name = _ALIASES.get(name, name)
    if name not in _SCALAR_TYPES:
        raise TypeError(f"Unsupported SQL ARRAY element type: {type_name}")
    return _Element(name)


def _exact_decimal(value: object, element: _Element) -> Decimal:
    if type(value) not in {int, Decimal}:
        raise TypeError("SQL ARRAY DECIMAL values require int or Decimal")
    number = Decimal(value)
    if not number.is_finite():
        raise ValueError("Non-finite SQL ARRAY DECIMAL value")
    try:
        with localcontext() as context:
            context.prec = _MAX_DECIMAL_PRECISION
            result = number.quantize(Decimal(1).scaleb(-element.scale))
    except InvalidOperation as failure:
        raise ValueError("SQL ARRAY DECIMAL value exceeds declared precision or scale") from failure
    if result != number or len(result.as_tuple().digits) > element.precision:
        raise ValueError("SQL ARRAY DECIMAL value exceeds declared precision or scale")
    return result


def _floating(value: object, single: bool) -> float:
    if type(value) not in {int, float, Decimal}:
        raise TypeError("SQL ARRAY floating values require a numeric value")
    try:
        number = float(value)
        if single:
            # Preserve the declared FLOAT32 value before rendering a SQL literal.
            number = struct.unpack("!f", struct.pack("!f", number))[0]
    except (OverflowError, ValueError) as failure:
        raise ValueError("SQL ARRAY floating value exceeds its declared range") from failure
    if not isfinite(number):
        raise ValueError("Non-finite SQL ARRAY floating value")
    return number


def _normalize(value: object, element: _Element) -> object:
    if value is None:
        return None
    if element.child is not None:
        if type(value) is SqlArray:
            if value._element != element.child:
                raise TypeError("Nested SQL ARRAY has a different element type")
            return value.values
        return _normalize_values(value, element.child)
    if element.precision:
        return _exact_decimal(value, element)
    if element.sql in _INTEGER_BITS:
        if type(value) is not int:
            raise TypeError("SQL ARRAY integer values require int")
        bits = _INTEGER_BITS[element.sql]
        if not -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
            raise ValueError("SQL ARRAY integer value exceeds its declared range")
        return value
    if element.sql in {"FLOAT", "DOUBLE"}:
        return _floating(value, element.sql == "FLOAT")
    expected = _SCALAR_VALUE_TYPES[element.sql]
    if type(value) is not expected:
        raise TypeError(f"SQL ARRAY {element.sql} values require {expected.__name__}")
    if expected in {time, datetime} and value.utcoffset() is not None:
        raise TypeError("Timezone-aware SQL ARRAY temporal values are not supported by this type")
    return value


def _normalize_values(values: object, element: _Element) -> tuple[object, ...]:
    if type(values) not in {list, tuple}:
        raise TypeError("SQL ARRAY values must be a list or tuple")
    return tuple(_normalize(value, element) for value in values)


def _render_array(values: tuple[object, ...], element: _Element,
                  literal: Callable[[object], str]) -> str:
    if not values:
        return f"CAST(ARRAY[] AS ARRAY({element.sql}))"
    rendered = []
    for value in values:
        if element.child is not None and value is not None:
            rendered.append(_render_array(value, element.child, literal))
        else:
            # Type each cell rather than casting an inferred array. In particular,
            # Calcite must not first pad differing-width CHAR values or lose a NULL's type.
            rendered.append(f"CAST({literal(value)} AS {element.sql})")
    return "ARRAY[" + ",".join(rendered) + "]"


@dataclass(frozen=True, slots=True, init=False)
class SqlArray:
    """An ARRAY parameter with an explicit SQL element type and detached values.

    Use nested ``ARRAY(type)`` declarations for unambiguous null and empty arrays.
    Plain lists are not SQL parameters because their declared element type is unknown.
    """

    element_type: str
    values: tuple[object, ...]
    _element: _Element = field(repr=False)

    def __init__(self, element_type: str, values: list | tuple):
        element = _element_type(element_type)
        object.__setattr__(self, "element_type", element.sql)
        object.__setattr__(self, "values", _normalize_values(values, element))
        object.__setattr__(self, "_element", element)

    def _render(self, literal: Callable[[object], str]) -> str:
        return _render_array(self.values, self._element, literal)
