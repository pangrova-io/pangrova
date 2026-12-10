"""Encode positional value parameters using the Pangrova SQL lexer."""

from datetime import date, datetime, time
from decimal import Decimal
from math import isfinite
from uuid import UUID
from collections.abc import Sequence

from .sql_types import SqlArray


# The server's INTEGER literal is signed BIGINT. Its exact DECIMAL contract
# supports up to 38 precision digits, including full-scale fractional values.
_MAX_DECIMAL_PRECISION = 38
_MIN_BIGINT = -(1 << 63)
_MAX_BIGINT = (1 << 63) - 1
_MAX_DECIMAL_INTEGER = 10 ** _MAX_DECIMAL_PRECISION - 1


def _decimal_literal(value: Decimal) -> str:
    if not value.is_finite():
        raise ValueError("Non-finite SQL numeric parameter")
    sign, digits, exponent = value.as_tuple()
    scale = max(0, -exponent)
    integer_digits = 0 if value.is_zero() else max(0, len(digits) + exponent)
    precision = max(1, integer_digits + scale)
    if precision > _MAX_DECIMAL_PRECISION:
        raise ValueError("SQL Decimal parameter exceeds DECIMAL(38) precision or scale")
    # A positive exponent on zero is not part of SQL's nonnegative scale.
    # Normalize unusually large zero exponents without expanding them.
    if value.is_zero() and exponent > _MAX_DECIMAL_PRECISION:
        return "-0E+0" if sign else "0E+0"
    rendered = str(value)
    # A bare integral token goes through Long.parseLong, even if the caller
    # supplied a Decimal. An exponent forces the grammar's exact decimal
    # production while preserving scale zero (unlike appending '.0').
    if "." not in rendered and "E" not in rendered and "e" not in rendered:
        return rendered + "E+0"
    return rendered


def _fraction(value) -> str:
    """The microsecond digits of a temporal value, always written out.

    ``isoformat()`` drops the fraction entirely for a whole second, so the text sent would declare a different
    width than the ``TIME(6)``/``TIMESTAMP(6)`` column it lands in. Python's temporal values carry microseconds
    and nothing finer, so six digits are exact rather than a truncation.
    """
    return f".{value.microsecond:06d}"


def _quoted(value: str) -> str:
    if "\x00" in value:
        raise ValueError("SQL string parameters cannot contain NUL")
    return "'" + value.replace("'", "''") + "'"


def _literal(value: object) -> str:
    # Exact built-in types prevent virtual conversion methods from replacing SQL.
    kind = type(value)
    if value is None:
        return "NULL"
    if kind is SqlArray:
        return value._render(_literal)
    if kind is bool:
        return "TRUE" if value else "FALSE"
    if kind is int:
        if _MIN_BIGINT <= value <= _MAX_BIGINT:
            return str(value)
        if abs(value) > _MAX_DECIMAL_INTEGER:
            raise ValueError("SQL integer parameter exceeds DECIMAL(38,0) precision")
        return str(value) + "E+0"
    if kind is float:
        if not isfinite(value):
            raise ValueError("Non-finite SQL numeric parameter")
        return repr(value)
    if kind is Decimal:
        return _decimal_literal(value)
    if kind is str:
        return _quoted(value)
    if kind is date:
        return "DATE " + _quoted(value.isoformat())
    if kind is time:
        if value.utcoffset() is not None:
            raise TypeError("Timezone-aware time parameters are not supported by the current TIME binding")
        return "TIME " + _quoted(value.strftime("%H:%M:%S") + _fraction(value))
    if kind is datetime:
        if value.utcoffset() is not None:
            raise TypeError("Timezone-aware datetime parameters are not supported by the current timestamp binding")
        return "TIMESTAMP " + _quoted(value.strftime("%Y-%m-%d %H:%M:%S") + _fraction(value))
    if kind is UUID:
        return "UUID " + _quoted(str(value))
    if kind is bytes:
        return "X'" + value.hex() + "'"
    raise TypeError(f"Unsupported SQL parameter type: {kind.__name__}")


def bind_parameters(sql: str, parameters: Sequence[object] = ()) -> str:
    """Replace only unquoted positional markers; reject missing/excess values."""
    if type(sql) is not str or not sql.strip():
        raise ValueError("SQL must be nonempty text")
    if not isinstance(parameters, Sequence) or isinstance(parameters, (str, bytes, bytearray)):
        raise TypeError("SQL parameters must be a positional sequence")
    values = tuple(parameters)
    segments: list[str] = []
    index = marker = 0
    # The canonical lexer recognizes three doubled-delimiter forms, line comments,
    # and non-nested block comments. Backslash is not an escape in this grammar.
    while index < len(sql):
        c = sql[index]
        if sql.startswith("--", index):
            end = index + 2
            while end < len(sql) and sql[end] not in "\r\n":
                end += 1
        elif sql.startswith("/*", index):
            end = sql.find("*/", index + 2)
            if end < 0:
                raise ValueError("Unterminated SQL block comment")
            end += 2
        elif c in "'\"`":
            end = index + 1
            while end < len(sql):
                if sql[end] != c:
                    end += 1
                    continue
                if end + 1 < len(sql) and sql[end + 1] == c:
                    end += 2
                    continue
                end += 1
                break
            else:
                raise ValueError("Unterminated SQL quoted token")
        elif c == "?":
            if marker == len(values):
                raise ValueError(f"SQL parameter {marker + 1} is missing")
            # Spaces make the generated value an independent lexer token, even
            # if the user put a marker directly next to another token.
            segments.append(" " + _literal(values[marker]) + " ")
            marker += 1
            index += 1
            continue
        else:
            end = index + 1
        segments.append(sql[index:end])
        index = end
    if marker != len(values):
        raise ValueError("Too many SQL parameters")
    return "".join(segments)
