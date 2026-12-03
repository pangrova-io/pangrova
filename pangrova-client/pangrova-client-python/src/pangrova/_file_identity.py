"""Exact logical FILE identities shared by Stage and FILE SDK contracts."""

from __future__ import annotations

_MAX_IDENTITY_BYTES = 4096


def bounded_identity_text(value: object, *, max_bytes: int = _MAX_IDENTITY_BYTES) -> bool:
    # Java String.isBlank does not classify nonbreaking space characters as blank.
    if (type(value) is not str or not value
            or all(c.isspace() and c not in "\u00a0\u2007\u202f" for c in value)):
        return False
    try:
        return (len(value.encode("utf-8")) <= max_bytes
                and not any(ord(c) <= 31 or 127 <= ord(c) <= 159 for c in value))
    except UnicodeEncodeError:
        return False


def relative_object_path(value: object, *, allow_empty: bool = False) -> bool:
    """Exact normalized object key; empty is only an explicit listing prefix."""
    if type(value) is not str:
        return False
    if allow_empty and value == "":
        return True
    if not bounded_identity_text(value) or value != value.strip(" "):
        return False
    return (not any(c in "%\\?#" for c in value)
            and all(segment not in ("", ".", "..") for segment in value.split("/")))


def file_space_name(value: object) -> bool:
    """A bounded exact identifier, separately encoded as an HTTP path segment."""
    return (type(value) is str and bounded_identity_text(value) and value not in (".", "..")
            and not any(c in "/\\?#" for c in value))
