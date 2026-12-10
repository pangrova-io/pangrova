"""Explicit, immutable SQL ARRAY values for the ordinary client binding API.

The element type is read through the engine's canonical declaration grammar, the same vocabulary a result
schema and ``DESCRIBE`` publish: no vendor aliases and no defaulted parameters. A declaration this client
cannot carry is refused rather than mapped onto a similar-looking type.
"""

from dataclasses import dataclass, field
from datetime import date, datetime, time
from decimal import Decimal, InvalidOperation, localcontext
from math import isfinite
import re
import struct
from collections.abc import Callable
from uuid import UUID


_MAX_DECIMAL_PRECISION = 38
_TEMPORAL_SCALE = 6
_MAX_TEMPORAL_SCALE = 9
_DECIMAL = re.compile(r"DECIMAL\(\s*(\d+)\s*,\s*(\d+)\s*\)")
_TEMPORAL = re.compile(r"(TIME|TIMESTAMP)\(\s*(\d+)\s*\)")
_LENGTH = re.compile(r"(VARCHAR|VARBINARY|CHAR|BINARY)\(\s*(\d+)\s*\)")
_INTEGER_BITS = {"TINYINT": 8, "SMALLINT": 16, "INTEGER": 32, "BIGINT": 64}
# CHAR and BINARY are fixed-width domains the engine always authors with their width; the other length-bearing
# domains admit a bare declaration.
_WIDTH_REQUIRED = frozenset({"CHAR", "BINARY"})
_ADMITTED = ("BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, FLOAT, REAL, DOUBLE, DECIMAL(p,s), VARCHAR[(n)], "
             "CHAR(n), VARBINARY[(n)], BINARY(n), DATE, TIME[(p)], TIMESTAMP[(p)], UUID, ARRAY(<element>)")
_SCALAR_VALUE_TYPES = {
    "BOOLEAN": bool, "VARCHAR": str, "CHAR": str, "VARBINARY": bytes, "BINARY": bytes,
    "DATE": date, "TIME": time, "TIMESTAMP": datetime, "UUID": UUID,
}


@dataclass(frozen=True, slots=True)
class _Element:
    """One declaration, kept as the engine authors it, plus the family its values are checked against."""

    sql: str
    family: str = ""
    child: "_Element | None" = None
    precision: int = 0
    scale: int = 0

    def __post_init__(self):
        if not self.family:
            object.__setattr__(self, "family", self.sql.partition("(")[0])


def _element_type(type_name: str) -> _Element:
    if type(type_name) is not str:
        raise TypeError("SQL ARRAY element type must be text")
    name = type_name.strip().upper()
    if name.startswith("ARRAY(") and name.endswith(")"):
        child = _element_type(name[6:-1])
        return _Element(f"ARRAY({child.sql})", "ARRAY", child)
    if name == "REAL":
        # REAL is the SQL-standard spelling of this engine's 32-bit FLOAT domain, which the engine publishes as
        # FLOAT. The two names denote one column, so the canonical spelling is what reaches the engine.
        return _Element("FLOAT")
    if name.startswith("DECIMAL"):
        decimal = _DECIMAL.fullmatch(name)
        if decimal is None:
            raise ValueError("SQL ARRAY DECIMAL requires its declared precision and scale as DECIMAL(p,s)")
        precision, scale = (int(group) for group in decimal.groups())
        if not 1 <= precision <= _MAX_DECIMAL_PRECISION or not 0 <= scale <= precision:
            raise ValueError("SQL ARRAY DECIMAL precision or scale is outside the supported type domain")
        return _Element(f"DECIMAL({precision},{scale})", "DECIMAL", precision=precision, scale=scale)
    temporal = _TEMPORAL.fullmatch(name)
    if name in {"TIME", "TIMESTAMP"} or temporal:
        root = name if temporal is None else temporal[1]
        scale = _TEMPORAL_SCALE if temporal is None else int(temporal[2])
        if not 0 <= scale <= _MAX_TEMPORAL_SCALE:
            raise ValueError("SQL ARRAY temporal scale is outside the supported type domain")
        return _Element(f"{root}({scale})", root, scale=scale)
    length = _LENGTH.fullmatch(name)
    if length is not None:
        root, declared = length[1], int(length[2])
        if declared < 1:
            raise ValueError(f"SQL ARRAY {root} declares an unusable width")
        if root in _WIDTH_REQUIRED:
            return _Element(f"{root}({declared})", root)
        return _Element(name, root)
    if name in _INTEGER_BITS or name in {"BOOLEAN", "VARCHAR", "VARBINARY", "FLOAT", "DOUBLE", "DATE", "UUID"}:
        return _Element(name)
    raise TypeError(f"Unsupported SQL ARRAY element type: {type_name}. Admitted declarations are: {_ADMITTED}")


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
    if element.family in _INTEGER_BITS:
        if type(value) is not int:
            raise TypeError("SQL ARRAY integer values require int")
        bits = _INTEGER_BITS[element.family]
        if not -(1 << (bits - 1)) <= value < (1 << (bits - 1)):
            raise ValueError("SQL ARRAY integer value exceeds its declared range")
        return value
    if element.family in {"FLOAT", "DOUBLE"}:
        return _floating(value, element.family == "FLOAT")
    expected = _SCALAR_VALUE_TYPES[element.family]
    if type(value) is not expected:
        raise TypeError(f"SQL ARRAY {element.family} values require {expected.__name__}")
    if expected in {time, datetime}:
        if value.utcoffset() is not None:
            raise TypeError("Timezone-aware SQL ARRAY temporal values are not supported by this type")
        _require_declared_microseconds(value, element)
    return value


def _require_declared_microseconds(value, element: _Element) -> None:
    """A value finer than its declared scale would be cast into fewer digits than it carries."""
    fraction = getattr(value, "microsecond", 0)
    if element.scale < _TEMPORAL_SCALE and fraction % 10 ** (_TEMPORAL_SCALE - element.scale):
        raise ValueError(f"SQL ARRAY {element.family} value is finer than the declared element type")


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
