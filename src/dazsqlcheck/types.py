"""Spark SQL type names: from Delta's schema JSON, and compared with each other."""

import re
from typing import Any

# Delta logs and Spark's DDL accept other spellings of these.
_SPELLINGS = {
    "long": "bigint",
    "integer": "int",
    "short": "smallint",
    "byte": "tinyint",
    "real": "float",
    "dec": "decimal",
    "numeric": "decimal",
    "timestamp_ltz": "timestamp",
}
_WORD = re.compile(r"`(?:[^`]|``)*`|[A-Za-z_]\w*|\s+")
_FAMILIES = {
    "tinyint": "integer",
    "smallint": "integer",
    "int": "integer",
    "bigint": "integer",
    "float": "floating",
    "double": "floating",
    "string": "string",
    "varchar": "string",
    "char": "string",
}


def normalise(name: str) -> str:
    """Spell a type as Spark SQL prints it: lower case, ``bigint`` and not ``long``.

    Field names of a struct keep their case, and names in backticks are left alone.
    """

    def spell(match: re.Match[str]) -> str:
        word = match.group()
        if word.isspace():
            return ""
        if word.startswith("`") or name[match.end() :].lstrip().startswith(":"):
            return word
        return _SPELLINGS.get(word.lower(), word.lower())

    result = _WORD.sub(spell, name)
    return "decimal(10,0)" if result == "decimal" else result


def family(name: str) -> str:
    """Group types whose values can be joined without changing what they mean."""
    base = normalise(name).split("(")[0]
    return _FAMILIES.get(base, base if base == "decimal" else normalise(name))


def from_delta(kind: str | dict[str, Any]) -> str:
    """Write a type of Delta's schema JSON as a Spark SQL type."""
    if isinstance(kind, str):
        return normalise(kind)
    match kind["type"]:
        case "array":
            return f"array<{from_delta(kind['elementType'])}>"
        case "map":
            return f"map<{from_delta(kind['keyType'])},{from_delta(kind['valueType'])}>"
        case "struct":
            fields = (f"{field_name(f['name'])}:{from_delta(f['type'])}" for f in kind["fields"])
            return f"struct<{','.join(fields)}>"
        case other:
            raise ValueError(f"unknown Delta type {other!r}")


def field_name(name: str) -> str:
    """Write the name of a struct's field, in backticks if it needs them."""
    return name if re.fullmatch(r"[A-Za-z_]\w*", name) else "`" + name.replace("`", "``") + "`"
