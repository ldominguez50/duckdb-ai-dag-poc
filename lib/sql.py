"""Quote configuration values emitted in DuckDB SQL."""

import re


def literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value):
        raise ValueError(f"Invalid identifier: {value!r}")
    return '"' + value + '"'


def qualified_identifier(value: str) -> str:
    """Quote each part of a table name."""
    return ".".join(identifier(part) for part in value.split("."))
