"""Compare what a function gives with a table of the contract."""

from collections.abc import Iterable, Iterator

from dazsqlcheck.model import Table
from dazsqlcheck.plan import Relation
from dazsqlcheck.report import ERROR, WARNING
from dazsqlcheck.results import common
from dazsqlcheck.types import normalise

Difference = tuple[str, str, str]  # a rule, its severity and what is wrong


def differences(
    relation: Relation, table: Table, what: str, *, stored: bool
) -> Iterator[Difference]:
    """What keeps a result from being the table that it should be.

    ``stored`` is for what is written: Delta takes a value of a narrower type, as an int for a
    bigint, and the table keeps its own type.
    """
    given = {output.name.lower(): output for output in relation}
    names = {column.name.lower() for column in table.columns}
    if missing := [c.name for c in table.columns if c.name.lower() not in given]:
        yield (
            "output-schema",
            ERROR,
            f"{what} has no column {_listed(missing)}, which {table.name} declares",
        )
    if extra := [output.name for name, output in given.items() if name not in names]:
        yield (
            "output-schema",
            WARNING,
            f"{what} has {_listed(extra)}, which {table.name} does not declare",
        )
    present = [(c, given[c.name.lower()]) for c in table.columns if c.name.lower() in given]
    for column, output in present:
        if column.type is None:
            continue
        if output.type is None:
            yield (
                "unknown",
                WARNING,
                f"cannot tell the type of {column.name}, which {table.name} declares as "
                f"{column.type}. A cast settles it",
            )
        elif not _same(output.type, column.type, stored):
            yield (
                "output-schema",
                ERROR,
                f"{column.name} is {output.type} in {what}, and {column.type} in {table.name}",
            )
    required = relation.facts.required
    if empty := [c.name for c, o in present if not c.nullable and o.name not in required]:
        yield (
            "unknown",
            WARNING,
            f"cannot tell whether {_listed(empty)} may be NULL in {what}, and {table.name} "
            "declares that it is not",
        )
    for key in table.keys:
        columns = [name.lower() for name in key.columns]
        if all(name in given for name in columns):
            inside = [given[name].name for name in columns]
            if not relation.facts.unique(inside, inside if key.strict else ()):
                yield "output-key", ERROR, repeats(what, key.columns, key.strict)


def repeats(what: str, columns: Iterable[str], strict: bool = True) -> str:
    """Say that a key does not hold."""
    also = ", or with NULL in it" if strict else ""
    return f"{what} may have several rows with one value of {', '.join(columns)}{also}"


def _same(given: str, declared: str, stored: bool) -> bool:
    # Spark finds the fields of a struct without regard to case.
    a, b = (normalise(kind).lower() for kind in (given, declared))
    return a == b or (stored and common(a, b) == b)


def _listed(names: list[str]) -> str:
    return ", ".join(names)
