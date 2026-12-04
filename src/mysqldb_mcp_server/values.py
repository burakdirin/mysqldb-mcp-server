"""How MySQL's values and column types are represented in JSON.

The text protocol sends every value as MySQL formats it, so exact values (DECIMAL, TIME, zero
dates) keep their exact form as strings; only the JSON type is chosen here, by column type.
"""

import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any

from mysql.connector.constants import FieldFlag, FieldType
from mysql.connector.types import DescriptionType

# Integers beyond this lose precision in common JSON parsers.
_MAX_SAFE_INT = 2**53 - 1
# Collation id MySQL reports for binary strings and non-string types.
_BINARY = 63

_INTEGERS = {FieldType.TINY, FieldType.SHORT, FieldType.INT24, FieldType.LONG,
             FieldType.LONGLONG, FieldType.YEAR}  # fmt: skip
_TYPE_NAMES = {
    FieldType.DECIMAL: "DECIMAL",
    FieldType.NEWDECIMAL: "DECIMAL",
    FieldType.TINY: "TINYINT",
    FieldType.SHORT: "SMALLINT",
    FieldType.INT24: "MEDIUMINT",
    FieldType.LONG: "INT",
    FieldType.LONGLONG: "BIGINT",
    FieldType.FLOAT: "FLOAT",
    FieldType.DOUBLE: "DOUBLE",
    FieldType.NULL: "NULL",
    FieldType.TIMESTAMP: "TIMESTAMP",
    FieldType.DATE: "DATE",
    FieldType.NEWDATE: "DATE",
    FieldType.TIME: "TIME",
    FieldType.DATETIME: "DATETIME",
    FieldType.YEAR: "YEAR",
    FieldType.BIT: "BIT",
    FieldType.VECTOR: "VECTOR",
    FieldType.JSON: "JSON",
    FieldType.GEOMETRY: "GEOMETRY",
}
# String types, named by whether they hold text or bytes.
_STRING_NAMES = {
    FieldType.STRING: ("CHAR", "BINARY"),
    FieldType.VAR_STRING: ("VARCHAR", "VARBINARY"),
    FieldType.VARCHAR: ("VARCHAR", "VARBINARY"),
    FieldType.TINY_BLOB: ("TEXT", "BLOB"),
    FieldType.MEDIUM_BLOB: ("TEXT", "BLOB"),
    FieldType.LONG_BLOB: ("TEXT", "BLOB"),
    FieldType.BLOB: ("TEXT", "BLOB"),
}


def type_name(description: DescriptionType) -> str:
    type_code, flags, charset = description[1], description[7], description[8]
    if flags & FieldFlag.ENUM:
        return "ENUM"
    if flags & FieldFlag.SET:
        return "SET"
    if type_code in _STRING_NAMES:
        text, binary = _STRING_NAMES[type_code]
        return binary if charset == _BINARY else text
    name = _TYPE_NAMES.get(type_code, "UNKNOWN")
    unsigned = type_code in _INTEGERS - {FieldType.YEAR} and flags & FieldFlag.UNSIGNED
    return f"{name} UNSIGNED" if unsigned else name


def to_json(value: bytes | None, description: DescriptionType) -> Any:
    """Convert one value as MySQL's text protocol sends it to JSON, by column type."""
    if value is None:
        return None
    if convert := _CONVERTERS.get(description[1]):
        return convert(value)
    if description[8] == _BINARY:  # BINARY, VARBINARY, BLOB, GEOMETRY, VECTOR
        return "0x" + value.hex()
    return value.decode(errors="replace")


def _safe_int(value: int) -> int | str:
    """Keep integers that JSON consumers cannot hold exactly as strings."""
    return value if abs(value) <= _MAX_SAFE_INT else str(value)


def _parse_int(text: str | bytes) -> int | str:
    return _safe_int(int(text))


def _parse_float(text: str) -> float | str:
    """Keep numbers a float cannot represent exactly as strings."""
    value = float(text)
    return value if Decimal(repr(value)) == Decimal(text) else text


def _parse_json(value: bytes) -> Any:
    return json.loads(value, parse_int=_parse_int, parse_float=_parse_float)


# Types not listed are text, or hex if binary.
_CONVERTERS: dict[int, Callable[[bytes], Any]] = {
    **dict.fromkeys(_INTEGERS, _parse_int),
    FieldType.FLOAT: float,
    FieldType.DOUBLE: float,
    FieldType.BIT: lambda value: _safe_int(int.from_bytes(value)),
    FieldType.DECIMAL: bytes.decode,
    FieldType.NEWDECIMAL: bytes.decode,
    FieldType.DATE: bytes.decode,
    FieldType.NEWDATE: bytes.decode,
    FieldType.TIME: bytes.decode,
    # ISO 8601 needs a T between date and time; MySQL accepts both forms back.
    FieldType.DATETIME: lambda value: value.decode().replace(" ", "T", 1),
    FieldType.TIMESTAMP: lambda value: value.decode().replace(" ", "T", 1),
    FieldType.JSON: _parse_json,
}


def json_size(value: Any) -> int:
    """The UTF-8 size of a value in compact JSON, plus one for the separator."""
    return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()) + 1
