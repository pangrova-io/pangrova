"""Encode positional value parameters using the Pangrova SQL lexer."""

from datetime import date, datetime
from decimal import Decimal
from math import isfinite
from uuid import UUID
from collections.abc import Sequence


def _quoted(value: str) -> str:
    if "\x00" in value:
        raise ValueError("SQL string parameters cannot contain NUL")
    return "'" + value.replace("'", "''") + "'"


def _literal(value: object) -> str:
    # Exact built-in types prevent virtual conversion methods from replacing SQL.
    kind = type(value)
    if value is None:
        return "NULL"
    if kind is bool:
        return "TRUE" if value else "FALSE"
    if kind is int:
        return str(value)
    if kind is float:
        if not isfinite(value):
            raise ValueError("Non-finite SQL numeric parameter")
        return repr(value)
    if kind is Decimal:
        if not value.is_finite():
            raise ValueError("Non-finite SQL numeric parameter")
        return str(value)
    if kind is str:
        return _quoted(value)
    if kind is date:
        return "DATE " + _quoted(value.isoformat())
    if kind is datetime:
        if value.utcoffset() is not None:
            raise TypeError("Timezone-aware datetime parameters require an explicit SQL timestamp literal")
        return "TIMESTAMP " + _quoted(value.isoformat(sep=" "))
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
